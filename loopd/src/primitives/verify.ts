import { randomUUID } from "node:crypto";
import type { DatabaseSync } from "node:sqlite";

import {
  LoopdError, optionalBoolean, optionalEnum, optionalNonNegativeInt, optionalObject,
  optionalPositiveInt, optionalString, optionalStringArray,
  requireBoolean, requireEnum, requireNonEmptyString, requireObject,
} from "./errors.ts";
import { assertFreshLedger, assertNoCycleInTx, parseStoredWaitSpec, supersedeTaskInTx } from "./tx_helpers.ts";
import {
  GATE_KINDS, HUMAN_DECISIONS, appendLedgerEvent, canonicalJson, checkIdempotencyReceipt,
  codePointCompare, parseJsonObject, requireGoalExists, sha256Hex, storeIdempotencyReceipt,
  type Clock, type FailureClass, type GateKind, type GoalRecord, type GoalStatus,
  type HumanDecision, type StorageBackend, type TaskRecord, type TaskStatus,
  type VerifierEvaluationRecord, type VerifierGateEvaluation,
  type VerifierGateRecord, type VerifierResultRecord,
} from "./types.ts";

const TERMINAL_TASKS: ReadonlySet<TaskStatus> = new Set(["completed", "failed", "superseded"]);
const TERMINAL_GOALS: ReadonlySet<GoalStatus> = new Set(["completed", "failed", "canceled"]);

interface GateRow { id: string; goal_id: string; name: string; required: number; spec_json: string; created_at_ms: number; kind: GateKind; task_id: string | null; }
interface ResultRow { id: string; gate_id: string; goal_id: string; turn_id: string | null; passed: number; evidence_json: string; created_at_ms: number; }
interface GoalRow { id: string; title: string; spec_json: string; status: GoalStatus; version: number; created_at_ms: number; updated_at_ms: number; wait_spec_json: string | null; max_no_progress_turns: number; no_progress_streak: number; }
interface TaskRow { id: string; goal_id: string; title: string; payload_json: string; status: TaskStatus; owner: string | null; lease_fencing_token: number | null; superseded_by: string | null; version: number; created_at_ms: number; updated_at_ms: number; wait_spec_json: string | null; attempt_count: number; max_attempts: number; not_before_ms: number; last_failure_class: FailureClass | null; }
interface RedirectTaskSpec { id: string | null; title: string | null; payload: Record<string, unknown> | null; depends_on: string[] | null; max_attempts: number | undefined; not_before_ms: number | undefined; }

export interface VerifyDecideHumanResult {
  result: VerifierResultRecord; gate: VerifierGateRecord; goal?: GoalRecord; task?: TaskRecord;
  replacement?: TaskRecord; effect_id: string; request_digest: string; replayed: boolean;
}

const rowToGate = (r: GateRow): VerifierGateRecord => ({
  id: r.id, goal_id: r.goal_id, name: r.name, required: r.required === 1,
  spec: parseJsonObject(r.spec_json), created_at_ms: r.created_at_ms, kind: r.kind ?? "automated", task_id: r.task_id ?? null,
});
const rowToGoal = (r: GoalRow): GoalRecord => ({
  id: r.id, title: r.title, spec: parseJsonObject(r.spec_json), status: r.status, version: r.version,
  created_at_ms: r.created_at_ms, updated_at_ms: r.updated_at_ms, wait_spec: parseStoredWaitSpec(r.wait_spec_json),
  max_no_progress_turns: r.max_no_progress_turns ?? 0, no_progress_streak: r.no_progress_streak ?? 0,
});
const assertOneChange = (changes: number | bigint, label: string, id: string): void => {
  if (Number(changes) !== 1) throw new LoopdError("CONFLICT", `Concurrent modification on ${label} ${id}`, { id });
};
const releaseTaskLease = (db: DatabaseSync, taskId: string, now: number): void => {
  db.prepare("UPDATE leases SET owner = NULL, expires_at_ms = 0, updated_at_ms = ? WHERE resource_key = ? AND owner IS NOT NULL").run(now, `task:${taskId}`);
};

function rowToTask(db: DatabaseSync, r: TaskRow): TaskRecord {
  const deps = (db.prepare("SELECT depends_on_id FROM task_deps WHERE task_id = ?").all(r.id) as unknown as Array<{ depends_on_id: string }>).map((d) => d.depends_on_id).sort(codePointCompare);
  return {
    id: r.id, goal_id: r.goal_id, title: r.title, payload: parseJsonObject(r.payload_json), status: r.status,
    owner: r.owner, lease_fencing_token: r.lease_fencing_token, superseded_by: r.superseded_by, depends_on: deps,
    version: r.version, created_at_ms: r.created_at_ms, updated_at_ms: r.updated_at_ms,
    wait_spec: parseStoredWaitSpec(r.wait_spec_json), attempt_count: r.attempt_count ?? 0,
    max_attempts: r.max_attempts ?? 3, not_before_ms: r.not_before_ms ?? 0, last_failure_class: r.last_failure_class ?? null,
  };
}

function parseRedirectTask(raw: unknown): RedirectTaskSpec | null {
  if (raw === undefined || raw === null) return null;
  const obj = requireObject(raw, "redirect_task");
  return {
    id: optionalString(obj.id, "redirect_task.id"), title: optionalString(obj.title, "redirect_task.title"),
    payload: obj.payload !== undefined && obj.payload !== null ? requireObject(obj.payload, "redirect_task.payload") : null,
    depends_on: obj.depends_on !== undefined && obj.depends_on !== null ? optionalStringArray(obj.depends_on, "redirect_task.depends_on") : null,
    max_attempts: optionalPositiveInt(obj.max_attempts, "redirect_task.max_attempts"),
    not_before_ms: optionalNonNegativeInt(obj.not_before_ms, "redirect_task.not_before_ms"),
  };
}

function insertGoalRedirectTask(db: DatabaseSync, goalId: string, rt: RedirectTaskSpec, now: number): TaskRecord {
  if (rt.title === null) throw new LoopdError("INVALID_ARGUMENT", "redirect_task.title is required to create a redirect task", { field: "redirect_task.title" });
  const newId = rt.id ?? `task_${randomUUID()}`;
  if (db.prepare("SELECT id FROM tasks WHERE id = ?").get(newId)) throw new LoopdError("CONFLICT", `Task already exists: ${newId}`, { id: newId });
  const deps = rt.depends_on ?? [];
  const edges: Array<[string, string]> = [];
  const checkStmt = db.prepare("SELECT id, goal_id FROM tasks WHERE id = ?");
  for (const depId of deps) {
    if (depId === newId) throw new LoopdError("CYCLE_DETECTED", `Task ${newId} cannot depend on itself`, { task_id: newId, cycle: [newId, depId] });
    const ref = checkStmt.get(depId) as { id: string; goal_id: string } | undefined;
    if (!ref) throw new LoopdError("NOT_FOUND", `Dependency task not found: ${depId}`, { task_id: depId });
    if (ref.goal_id !== goalId) throw new LoopdError("INVALID_ARGUMENT", `Dependency task ${depId} belongs to goal ${ref.goal_id}, not ${goalId}`, { task_id: depId });
    edges.push([newId, depId]);
  }
  assertNoCycleInTx(db, edges);
  db.prepare(
    "INSERT INTO tasks (id, goal_id, title, payload_json, status, owner, lease_fencing_token, superseded_by, version, created_at_ms, updated_at_ms, wait_spec_json, attempt_count, max_attempts, not_before_ms, last_failure_class) VALUES (?, ?, ?, ?, 'pending', NULL, NULL, NULL, 1, ?, ?, NULL, 0, ?, ?, NULL)",
  ).run(newId, goalId, rt.title, canonicalJson(rt.payload ?? {}), now, now, rt.max_attempts ?? 3, rt.not_before_ms ?? 0);
  const insertDep = db.prepare("INSERT OR IGNORE INTO task_deps (task_id, depends_on_id) VALUES (?, ?)");
  for (const [from, to] of edges) insertDep.run(from, to);
  appendLedgerEvent(db, { goal_id: goalId, turn_id: null, kind: "task.added", payload: { task_id: newId, title: rt.title, depends_on: [...deps].sort(codePointCompare) }, created_at_ms: now });
  return rowToTask(db, db.prepare("SELECT * FROM tasks WHERE id = ?").get(newId) as unknown as TaskRow);
}

export function evaluateGoalGates(db: DatabaseSync, goalId: string, taskId?: string | null): VerifierEvaluationRecord {
  requireGoalExists(db, goalId);
  const gateRows = taskId !== undefined && taskId !== null
    ? (db.prepare("SELECT * FROM verifier_gates WHERE goal_id = ? AND task_id = ? ORDER BY created_at_ms ASC, id ASC").all(goalId, taskId) as unknown as GateRow[])
    : (db.prepare("SELECT * FROM verifier_gates WHERE goal_id = ? ORDER BY created_at_ms ASC, id ASC").all(goalId) as unknown as GateRow[]);
  const latestStmt = db.prepare("SELECT id, gate_id, goal_id, turn_id, passed, evidence_json, created_at_ms FROM verifier_results WHERE gate_id = ? ORDER BY created_at_ms DESC, rowid DESC LIMIT 1");
  const gates: VerifierGateEvaluation[] = [];
  const missingGates: string[] = [];
  const failedGates: string[] = [];
  let requiredTotal = 0;
  let requiredPassed = 0;

  for (const gate of gateRows) {
    const required = gate.required === 1;
    const latest = latestStmt.get(gate.id) as ResultRow | undefined;
    const status: "passed" | "failed" | "missing" = !latest ? "missing" : latest.passed === 1 ? "passed" : "failed";
    if (required) {
      requiredTotal += 1;
      if (status === "passed") requiredPassed += 1;
      else if (status === "missing") missingGates.push(gate.id);
      else failedGates.push(gate.id);
    }
    gates.push({
      gate_id: gate.id, name: gate.name, required, status,
      latest_result_id: latest ? latest.id : null, latest_passed: latest ? latest.passed === 1 : null,
      latest_recorded_at_ms: latest ? latest.created_at_ms : null, kind: gate.kind ?? "automated", task_id: gate.task_id ?? null,
    });
  }
  return {
    goal_id: goalId, passed: requiredTotal > 0 && missingGates.length === 0 && failedGates.length === 0,
    required_total: requiredTotal, required_passed: requiredPassed, missing_gates: missingGates, failed_gates: failedGates, gates,
  };
}

export function createVerifyHandlers(storage: StorageBackend, clock: Clock) {
  return {
    "verify.register_gate": async (params: Record<string, unknown>): Promise<{ gate: VerifierGateRecord }> => {
      const goalId = requireNonEmptyString(params.goal_id, "goal_id");
      const name = requireNonEmptyString(params.name, "name");
      const id = optionalString(params.id, "id") ?? `gate_${randomUUID()}`;
      const required = optionalBoolean(params.required, "required", true);
      const kind = optionalEnum(params.kind, "kind", GATE_KINDS) ?? "automated";
      const taskId = optionalString(params.task_id, "task_id");
      const ifLedgerSeq = optionalNonNegativeInt(params.if_ledger_seq, "if_ledger_seq");
      const specJson = canonicalJson(optionalObject(params.spec, "spec"));

      const gate = await storage.enqueueWrite((db) => {
        requireGoalExists(db, goalId);
        assertFreshLedger(db, goalId, ifLedgerSeq);
        if (taskId !== null) {
          const task = db.prepare("SELECT id, goal_id FROM tasks WHERE id = ?").get(taskId) as { id: string; goal_id: string } | undefined;
          if (!task) throw new LoopdError("NOT_FOUND", `Task not found: ${taskId}`, { task_id: taskId });
          if (task.goal_id !== goalId) throw new LoopdError("INVALID_ARGUMENT", `Task ${taskId} belongs to goal ${task.goal_id}, not ${goalId}`, { task_id: taskId, goal_id: goalId });
        }
        if (db.prepare("SELECT id FROM verifier_gates WHERE id = ?").get(id)) throw new LoopdError("CONFLICT", `Verifier gate already exists: ${id}`, { id });
        const now = clock();
        db.prepare("INSERT INTO verifier_gates (id, goal_id, name, required, spec_json, created_at_ms, kind, task_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?)")
          .run(id, goalId, name, required ? 1 : 0, specJson, now, kind, taskId);
        appendLedgerEvent(db, { goal_id: goalId, turn_id: null, kind: "verify.gate_registered", payload: { gate_id: id, name, required, kind, task_id: taskId }, created_at_ms: now });
        return { id, goal_id: goalId, name, required, spec: parseJsonObject(specJson), created_at_ms: now, kind, task_id: taskId };
      });
      return { gate };
    },

    "verify.record_result": async (params: Record<string, unknown>): Promise<{ result: VerifierResultRecord }> => {
      const gateId = requireNonEmptyString(params.gate_id, "gate_id");
      const explicitGoalId = optionalString(params.goal_id, "goal_id");
      const turnId = optionalString(params.turn_id, "turn_id");
      const passed = requireBoolean(params.passed, "passed");
      const id = optionalString(params.id, "id") ?? `vres_${randomUUID()}`;
      const ifLedgerSeq = optionalNonNegativeInt(params.if_ledger_seq, "if_ledger_seq");
      const evidenceJson = canonicalJson(optionalObject(params.evidence, "evidence"));

      const result = await storage.enqueueWrite((db) => {
        const gate = db.prepare("SELECT id, goal_id FROM verifier_gates WHERE id = ?").get(gateId) as { id: string; goal_id: string } | undefined;
        if (!gate) throw new LoopdError("NOT_FOUND", `Verifier gate not found: ${gateId}`, { gate_id: gateId });
        if (explicitGoalId !== null && explicitGoalId !== gate.goal_id) throw new LoopdError("INVALID_ARGUMENT", `goal_id ${explicitGoalId} does not match gate goal_id ${gate.goal_id}`, { gate_id: gateId });
        assertFreshLedger(db, gate.goal_id, ifLedgerSeq);
        if (db.prepare("SELECT id FROM verifier_results WHERE id = ?").get(id)) throw new LoopdError("CONFLICT", `Verifier result already exists: ${id}`, { id });
        const now = clock();
        db.prepare("INSERT INTO verifier_results (id, gate_id, goal_id, turn_id, passed, evidence_json, created_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?)")
          .run(id, gateId, gate.goal_id, turnId, passed ? 1 : 0, evidenceJson, now);
        appendLedgerEvent(db, { goal_id: gate.goal_id, turn_id: turnId, kind: "verify.result_recorded", payload: { result_id: id, gate_id: gateId, turn_id: turnId, passed }, created_at_ms: now });
        return { id, gate_id: gateId, goal_id: gate.goal_id, turn_id: turnId, passed, evidence: parseJsonObject(evidenceJson), created_at_ms: now, decision: null, actor: null, note: null, effect_id: null };
      });
      return { result };
    },

    "verify.evaluate": (params: Record<string, unknown>): VerifierEvaluationRecord => {
      const goalId = requireNonEmptyString(params.goal_id, "goal_id");
      const taskId = optionalString(params.task_id, "task_id");
      const strict = optionalBoolean(params.strict ?? params.enforce, "strict", false);
      const evaluation = storage.read((db) => evaluateGoalGates(db, goalId, taskId));
      if (strict && !evaluation.passed) {
        throw new LoopdError("GATE_FAILED", `Verification failed for goal ${goalId}`, {
          goal_id: goalId, required_total: evaluation.required_total, missing_gates: evaluation.missing_gates, failed_gates: evaluation.failed_gates,
        });
      }
      return evaluation;
    },

    "verify.decide_human": async (params: Record<string, unknown>): Promise<VerifyDecideHumanResult> => {
      const gateId = requireNonEmptyString(params.gate_id, "gate_id");
      const decision: HumanDecision = requireEnum(params.decision, "decision", HUMAN_DECISIONS);
      const actor = requireNonEmptyString(params.actor, "actor");
      const note = optionalString(params.note, "note");
      const effectId = requireNonEmptyString(params.effect_id, "effect_id");
      const explicitTaskId = optionalString(params.task_id, "task_id");
      const ifLedgerSeq = optionalNonNegativeInt(params.if_ledger_seq, "if_ledger_seq");
      const rt = parseRedirectTask(params.redirect_task);
      const requestDigest = sha256Hex(canonicalJson({
        op: "verify.decide_human", gate_id: gateId, decision, actor, note, task_id: explicitTaskId,
        redirect_task: rt ? { id: rt.id, title: rt.title, payload: rt.payload, depends_on: rt.depends_on ? [...rt.depends_on].sort(codePointCompare) : null, max_attempts: rt.max_attempts ?? null, not_before_ms: rt.not_before_ms ?? null } : null,
      }));

      return storage.enqueueWrite((db) => {
        const replayed = checkIdempotencyReceipt<VerifyDecideHumanResult>(db, effectId, requestDigest);
        if (replayed) return replayed;

        const gateRow = db.prepare("SELECT * FROM verifier_gates WHERE id = ?").get(gateId) as unknown as GateRow | undefined;
        if (!gateRow) throw new LoopdError("NOT_FOUND", `Verifier gate not found: ${gateId}`, { gate_id: gateId });
        if ((gateRow.kind ?? "automated") !== "human") throw new LoopdError("CONFLICT", `Verifier gate ${gateId} is '${gateRow.kind ?? "automated"}', expected 'human'`, { gate_id: gateId, kind: gateRow.kind ?? "automated" });
        if (explicitTaskId !== null && gateRow.task_id !== null && explicitTaskId !== gateRow.task_id) {
          throw new LoopdError("INVALID_ARGUMENT", `task_id ${explicitTaskId} does not match gate task_id ${gateRow.task_id}`, { gate_id: gateId, task_id: explicitTaskId, gate_task_id: gateRow.task_id });
        }
        assertFreshLedger(db, gateRow.goal_id, ifLedgerSeq);

        const targetTaskId = explicitTaskId ?? gateRow.task_id ?? null;
        let taskRow: TaskRow | undefined;
        if (targetTaskId !== null) {
          taskRow = db.prepare("SELECT * FROM tasks WHERE id = ?").get(targetTaskId) as unknown as TaskRow | undefined;
          if (!taskRow) throw new LoopdError("NOT_FOUND", `Task not found: ${targetTaskId}`, { task_id: targetTaskId });
          if (taskRow.goal_id !== gateRow.goal_id) throw new LoopdError("INVALID_ARGUMENT", `Task ${targetTaskId} belongs to goal ${taskRow.goal_id}, not ${gateRow.goal_id}`, { task_id: targetTaskId, goal_id: gateRow.goal_id });
        }
        const goalRow = db.prepare("SELECT * FROM goals WHERE id = ?").get(gateRow.goal_id) as unknown as GoalRow | undefined;
        if (!goalRow) throw new LoopdError("NOT_FOUND", `Goal not found: ${gateRow.goal_id}`, { goal_id: gateRow.goal_id });

        const now = clock();
        let outGoal: GoalRecord | undefined;
        let outTask: TaskRecord | undefined;
        let replacement: TaskRecord | undefined;
        let rewired: string[] | undefined;

        if (targetTaskId !== null && taskRow) {
          if (decision === "redirect") {
            if (!rt || (rt.title === null && rt.id === null)) throw new LoopdError("INVALID_ARGUMENT", "redirect_task with title or id is required for task-level redirect", { field: "redirect_task" });
            const sup = supersedeTaskInTx(db, { task_id: targetTaskId, new_task_id: rt.id, title: rt.title, payload: rt.payload, depends_on: rt.depends_on, max_attempts: rt.max_attempts, not_before_ms: rt.not_before_ms, rewire_dependents: true, release_lease: true }, now);
            outTask = sup.superseded; replacement = sup.replacement; rewired = sup.rewired_dependents;
          } else {
            if (decision === "approve" && taskRow.status === "waiting_human") {
              assertOneChange(db.prepare("UPDATE tasks SET status = 'pending', owner = NULL, lease_fencing_token = NULL, wait_spec_json = NULL, not_before_ms = 0, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?").run(taskRow.version + 1, now, targetTaskId, taskRow.version).changes, "task", targetTaskId);
              releaseTaskLease(db, targetTaskId, now);
            } else if (decision === "reject" && !TERMINAL_TASKS.has(taskRow.status)) {
              assertOneChange(db.prepare("UPDATE tasks SET status = 'failed', last_failure_class = 'fatal', wait_spec_json = NULL, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?").run(taskRow.version + 1, now, targetTaskId, taskRow.version).changes, "task", targetTaskId);
              releaseTaskLease(db, targetTaskId, now);
            }
            outTask = rowToTask(db, db.prepare("SELECT * FROM tasks WHERE id = ?").get(targetTaskId) as unknown as TaskRow);
          }
        } else {
          if ((decision === "approve" || decision === "redirect") && goalRow.status === "waiting_human") {
            assertOneChange(db.prepare("UPDATE goals SET status = 'active', wait_spec_json = NULL, no_progress_streak = 0, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?").run(goalRow.version + 1, now, goalRow.id, goalRow.version).changes, "goal", goalRow.id);
          } else if (decision === "reject" && !TERMINAL_GOALS.has(goalRow.status)) {
            assertOneChange(db.prepare("UPDATE goals SET status = 'failed', wait_spec_json = NULL, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?").run(goalRow.version + 1, now, goalRow.id, goalRow.version).changes, "goal", goalRow.id);
          }
          if (decision === "redirect" && rt !== null) replacement = insertGoalRedirectTask(db, goalRow.id, rt, now);
          outGoal = rowToGoal(db.prepare("SELECT * FROM goals WHERE id = ?").get(goalRow.id) as unknown as GoalRow);
        }

        const resultId = `vres_${randomUUID()}`;
        const passed = decision === "approve";
        const evidenceJson = canonicalJson({ decision, actor, ...(note !== null ? { note } : {}), ...(targetTaskId !== null ? { task_id: targetTaskId } : {}), ...(replacement ? { replacement_task_id: replacement.id } : {}) });
        db.prepare("INSERT INTO verifier_results (id, gate_id, goal_id, turn_id, passed, evidence_json, created_at_ms, decision, actor, note, effect_id) VALUES (?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?)")
          .run(resultId, gateId, gateRow.goal_id, passed ? 1 : 0, evidenceJson, now, decision, actor, note, effectId);
        appendLedgerEvent(db, {
          goal_id: gateRow.goal_id, turn_id: null, kind: "gate.decided", digest: requestDigest, created_at_ms: now,
          payload: { result_id: resultId, gate_id: gateId, decision, passed, actor, note, effect_id: effectId, task_id: targetTaskId, request_digest: requestDigest, ...(replacement ? { replacement_task_id: replacement.id } : {}), ...(rewired && rewired.length > 0 ? { rewired_dependents: rewired } : {}) },
        });
        const response: VerifyDecideHumanResult = {
          result: { id: resultId, gate_id: gateId, goal_id: gateRow.goal_id, turn_id: null, passed, evidence: parseJsonObject(evidenceJson), created_at_ms: now, decision, actor, note, effect_id: effectId },
          gate: rowToGate(gateRow), ...(outGoal ? { goal: outGoal } : {}), ...(outTask ? { task: outTask } : {}), ...(replacement ? { replacement } : {}),
          effect_id: effectId, request_digest: requestDigest, replayed: false,
        };
        storeIdempotencyReceipt(db, effectId, requestDigest, response, now);
        return response;
      });
    },
  };
}
