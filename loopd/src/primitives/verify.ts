import { randomUUID } from "node:crypto";
import type { DatabaseSync } from "node:sqlite";

import {
  LoopdError, optionalBoolean, optionalEnum, optionalNonNegativeInt, optionalObject,
  optionalPositiveInt, optionalString, optionalStringArray,
  requireBoolean, requireEnum, requireNonEmptyString, requireObject, validateArtifactRefs,
} from "./errors.ts";
import {
  GOAL_TRANSITIONS, assertFreshLedger, assertNoCycleInTx,
  closeActiveTaskTurnsInTx, parseStoredWaitSpec, supersedeTaskInTx,
} from "./tx_helpers.ts";
import {
  GATE_KINDS, HUMAN_DECISIONS, appendLedgerEvent, canonicalJson, checkIdempotencyReceipt,
  codePointCompare, parseJsonObject, requireGoalExists, sha256Hex, storeIdempotencyReceipt,
  type Clock, type FailureClass, type GateKind, type GoalRecord, type GoalStatus,
  type HumanDecision, type StorageBackend, type TaskRecord, type TaskStatus,
  type VerifierEvaluationRecord, type VerifierGateEvaluation,
  type VerifierGateRecord, type VerifierResultRecord,
} from "./types.ts";

const TERMINAL_TASKS: ReadonlySet<TaskStatus> = new Set(["completed", "failed", "superseded"]);

interface GateRow {
  id: string; goal_id: string; name: string; required: number; spec_json: string;
  created_at_ms: number; kind: GateKind; task_id: string | null; require_independent_reviewer: number;
}
interface ResultRow {
  id: string; gate_id: string; goal_id: string; turn_id: string | null; passed: number;
  evidence_json: string; created_at_ms: number; decision: HumanDecision | null;
  actor: string | null; note: string | null; effect_id: string | null;
  subject_sha: string | null; artifact_refs_json: string;
}
interface GoalRow { id: string; title: string; spec_json: string; status: GoalStatus; version: number; created_at_ms: number; updated_at_ms: number; wait_spec_json: string | null; max_no_progress_turns: number; no_progress_streak: number; }
interface TaskRow { id: string; goal_id: string; title: string; payload_json: string; status: TaskStatus; owner: string | null; lease_fencing_token: number | null; superseded_by: string | null; version: number; created_at_ms: number; updated_at_ms: number; wait_spec_json: string | null; attempt_count: number; max_attempts: number; not_before_ms: number; last_failure_class: FailureClass | null; role: string; tags_json: string; }
interface RedirectTaskSpec { id: string | null; title: string | null; payload: Record<string, unknown> | null; depends_on: string[] | null; max_attempts: number | undefined; not_before_ms: number | undefined; }

export interface VerifyDecideHumanResult {
  result: VerifierResultRecord; gate: VerifierGateRecord; goal?: GoalRecord; task?: TaskRecord;
  replacement?: TaskRecord; effect_id: string; request_digest: string; replayed: boolean;
}

function parseStrArr(raw: string | null | undefined): string[] {
  if (!raw) return [];
  try {
    const v: unknown = JSON.parse(raw);
    return Array.isArray(v) ? v.filter((x): x is string => typeof x === "string") : [];
  } catch {
    return [];
  }
}

const rowToGate = (r: GateRow): VerifierGateRecord => ({
  id: r.id, goal_id: r.goal_id, name: r.name, required: r.required === 1,
  spec: parseJsonObject(r.spec_json), created_at_ms: r.created_at_ms, kind: r.kind ?? "automated",
  task_id: r.task_id ?? null,
  require_independent_reviewer: (r.require_independent_reviewer ?? 0) === 1 || (r.kind ?? "automated") === "human",
});
const rowToResult = (r: ResultRow): VerifierResultRecord => ({
  id: r.id, gate_id: r.gate_id, goal_id: r.goal_id, turn_id: r.turn_id,
  passed: r.passed === 1, evidence: parseJsonObject(r.evidence_json), created_at_ms: r.created_at_ms,
  decision: r.decision ?? null, actor: r.actor ?? null, note: r.note ?? null, effect_id: r.effect_id ?? null,
  subject_sha: r.subject_sha ?? null, artifact_refs: parseStrArr(r.artifact_refs_json),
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

function enforceIndependentReviewer(
  db: DatabaseSync, gateId: string, taskId: string, actor: string | null, allowSelfReview: boolean,
): void {
  if (allowSelfReview) return;
  const normalizedActor = actor !== null ? actor.trim() : null;
  const authors = new Set<string>();
  const taskRow = db.prepare("SELECT goal_id, owner FROM tasks WHERE id = ?").get(taskId) as
    | { goal_id: string; owner: string | null }
    | undefined;
  if (taskRow?.owner && taskRow.owner.trim().length > 0) authors.add(taskRow.owner.trim());
  const turnRows = db
    .prepare("SELECT DISTINCT agent_id FROM turns WHERE task_id = ?")
    .all(taskId) as unknown as Array<{ agent_id: string }>;
  for (const tr of turnRows) {
    if (tr.agent_id && tr.agent_id.trim().length > 0) authors.add(tr.agent_id.trim());
  }
  if (taskRow) {
    const ledgerRows = db
      .prepare("SELECT payload_json FROM ledger_events WHERE goal_id = ? AND kind IN ('task.claimed', 'task.completed', 'task.failed', 'task.reclaimed')")
      .all(taskRow.goal_id) as unknown as Array<{ payload_json: string }>;
    for (const lr of ledgerRows) {
      const payload = parseJsonObject(lr.payload_json);
      if (payload.task_id !== taskId) continue;
      if (typeof payload.owner === "string" && payload.owner.trim().length > 0) authors.add(payload.owner.trim());
      if (typeof payload.previous_owner === "string" && payload.previous_owner.trim().length > 0) authors.add(payload.previous_owner.trim());
    }
  }

  if (!normalizedActor || authors.has(normalizedActor)) {
    throw new LoopdError(
      "CONFLICT",
      !normalizedActor
        ? `SELF_REVIEW_FORBIDDEN: gate ${gateId} on task ${taskId} requires an independent reviewer actor`
        : `SELF_REVIEW_FORBIDDEN: actor '${normalizedActor}' cannot self-review task ${taskId} on gate ${gateId}`,
      {
        code_detail: "SELF_REVIEW_FORBIDDEN", gate_id: gateId, task_id: taskId,
        actor: normalizedActor, task_authors: [...authors].sort(codePointCompare),
      },
    );
  }
}

function rowToTask(db: DatabaseSync, r: TaskRow): TaskRecord {
  const deps = (db.prepare("SELECT depends_on_id FROM task_deps WHERE task_id = ?").all(r.id) as unknown as Array<{ depends_on_id: string }>).map((d) => d.depends_on_id).sort(codePointCompare);
  return {
    id: r.id, goal_id: r.goal_id, title: r.title, payload: parseJsonObject(r.payload_json), status: r.status,
    owner: r.owner, lease_fencing_token: r.lease_fencing_token, superseded_by: r.superseded_by, depends_on: deps,
    version: r.version, created_at_ms: r.created_at_ms, updated_at_ms: r.updated_at_ms,
    wait_spec: parseStoredWaitSpec(r.wait_spec_json), attempt_count: r.attempt_count ?? 0,
    max_attempts: r.max_attempts ?? 3, not_before_ms: r.not_before_ms ?? 0, last_failure_class: r.last_failure_class ?? null,
    role: r.role ?? "", tags: parseStrArr(r.tags_json),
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
  const checkStmt = db.prepare("SELECT id, goal_id, status, superseded_by FROM tasks WHERE id = ?");
  for (const depId of deps) {
    if (depId === newId) throw new LoopdError("CYCLE_DETECTED", `Task ${newId} cannot depend on itself`, { task_id: newId, cycle: [newId, depId] });
    const ref = checkStmt.get(depId) as { id: string; goal_id: string; status: TaskStatus; superseded_by: string | null } | undefined;
    if (!ref) throw new LoopdError("NOT_FOUND", `Dependency task not found: ${depId}`, { task_id: depId });
    if (ref.goal_id !== goalId) throw new LoopdError("INVALID_ARGUMENT", `Dependency task ${depId} belongs to goal ${ref.goal_id}, not ${goalId}`, { task_id: depId });
    if (ref.status === "superseded") {
      throw new LoopdError("CONFLICT", `Cannot depend on superseded task ${depId}`, {
        task_id: depId, status: ref.status, superseded_by: ref.superseded_by,
      });
    }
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

export function evaluateGoalGates(
  db: DatabaseSync, goalId: string, taskId?: string | null, expectedSubjectSha?: string | null,
): VerifierEvaluationRecord {
  requireGoalExists(db, goalId);
  const gateRows = taskId !== undefined && taskId !== null
    ? (db.prepare("SELECT * FROM verifier_gates WHERE goal_id = ? AND task_id = ? ORDER BY created_at_ms ASC, id ASC").all(goalId, taskId) as unknown as GateRow[])
    : (db.prepare("SELECT * FROM verifier_gates WHERE goal_id = ? ORDER BY created_at_ms ASC, id ASC").all(goalId) as unknown as GateRow[]);
  const latestStmt = db.prepare(
    "SELECT id, gate_id, goal_id, turn_id, passed, evidence_json, created_at_ms, decision, actor, note, effect_id, subject_sha, artifact_refs_json FROM verifier_results WHERE gate_id = ? ORDER BY rowid DESC LIMIT 1",
  );
  const gates: VerifierGateEvaluation[] = [];
  const missingGates: string[] = [];
  const failedGates: string[] = [];
  const staleGates: string[] = [];
  let requiredTotal = 0;
  let requiredPassed = 0;

  for (const gate of gateRows) {
    const required = gate.required === 1;
    const latest = latestStmt.get(gate.id) as ResultRow | undefined;
    const stale = Boolean(
      expectedSubjectSha !== undefined && expectedSubjectSha !== null && latest && latest.subject_sha !== expectedSubjectSha,
    );
    const status: "passed" | "failed" | "missing" = !latest ? "missing" : (!stale && latest.passed === 1) ? "passed" : "failed";
    if (required) {
      requiredTotal += 1;
      if (status === "passed") requiredPassed += 1;
      else if (status === "missing") missingGates.push(gate.id);
      else {
        failedGates.push(gate.id);
        if (stale) staleGates.push(gate.id);
      }
    }
    gates.push({
      gate_id: gate.id, name: gate.name, required, status,
      latest_result_id: latest ? latest.id : null, latest_passed: latest ? latest.passed === 1 : null,
      latest_recorded_at_ms: latest ? latest.created_at_ms : null, kind: gate.kind ?? "automated",
      task_id: gate.task_id ?? null,
      require_independent_reviewer: (gate.require_independent_reviewer ?? 0) === 1 || (gate.kind ?? "automated") === "human",
      latest_subject_sha: latest ? (latest.subject_sha ?? null) : null,
      stale,
    });
  }
  return {
    goal_id: goalId, passed: requiredTotal > 0 && missingGates.length === 0 && failedGates.length === 0,
    required_total: requiredTotal, required_passed: requiredPassed,
    missing_gates: missingGates, failed_gates: failedGates, stale_gates: staleGates, gates,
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
      const requireIndependent = optionalBoolean(params.require_independent_reviewer, "require_independent_reviewer", kind === "human");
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
        db.prepare("INSERT INTO verifier_gates (id, goal_id, name, required, spec_json, created_at_ms, kind, task_id, require_independent_reviewer) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)")
          .run(id, goalId, name, required ? 1 : 0, specJson, now, kind, taskId, requireIndependent ? 1 : 0);
        appendLedgerEvent(db, {
          goal_id: goalId, turn_id: null, kind: "verify.gate_registered",
          payload: { gate_id: id, name, required, kind, task_id: taskId, require_independent_reviewer: requireIndependent },
          created_at_ms: now,
        });
        return {
          id, goal_id: goalId, name, required, spec: parseJsonObject(specJson), created_at_ms: now,
          kind, task_id: taskId, require_independent_reviewer: requireIndependent,
        };
      });
      return { gate };
    },

    "verify.record_result": async (params: Record<string, unknown>): Promise<{ result: VerifierResultRecord }> => {
      const gateId = requireNonEmptyString(params.gate_id, "gate_id");
      const explicitGoalId = optionalString(params.goal_id, "goal_id");
      const turnId = optionalString(params.turn_id, "turn_id");
      const passed = requireBoolean(params.passed, "passed");
      const id = optionalString(params.id, "id") ?? `vres_${randomUUID()}`;
      const subjectSha = optionalString(params.subject_sha, "subject_sha")?.trim() ?? null;
      const actor = optionalString(params.actor, "actor")?.trim() ?? null;
      const artifactRefs = validateArtifactRefs(params.artifact_refs, "artifact_refs");
      const allowSelfReview = optionalBoolean(params.allow_self_review, "allow_self_review", false);
      const ifLedgerSeq = optionalNonNegativeInt(params.if_ledger_seq, "if_ledger_seq");
      const evidenceJson = canonicalJson(optionalObject(params.evidence, "evidence"));
      const artifactRefsJson = canonicalJson(artifactRefs);

      const result = await storage.enqueueWrite((db) => {
        const gate = db.prepare("SELECT * FROM verifier_gates WHERE id = ?").get(gateId) as unknown as GateRow | undefined;
        if (!gate) throw new LoopdError("NOT_FOUND", `Verifier gate not found: ${gateId}`, { gate_id: gateId });
        if (explicitGoalId !== null && explicitGoalId !== gate.goal_id) throw new LoopdError("INVALID_ARGUMENT", `goal_id ${explicitGoalId} does not match gate goal_id ${gate.goal_id}`, { gate_id: gateId });
        assertFreshLedger(db, gate.goal_id, ifLedgerSeq);
        const needsIndependent = (gate.require_independent_reviewer ?? 0) === 1 || (gate.kind ?? "automated") === "human";
        if (needsIndependent && gate.task_id !== null) {
          enforceIndependentReviewer(db, gateId, gate.task_id, actor, allowSelfReview);
        }
        if (db.prepare("SELECT id FROM verifier_results WHERE id = ?").get(id)) throw new LoopdError("CONFLICT", `Verifier result already exists: ${id}`, { id });
        const now = clock();
        db.prepare(
          "INSERT INTO verifier_results (id, gate_id, goal_id, turn_id, passed, evidence_json, created_at_ms, actor, subject_sha, artifact_refs_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        ).run(id, gateId, gate.goal_id, turnId, passed ? 1 : 0, evidenceJson, now, actor, subjectSha, artifactRefsJson);
        appendLedgerEvent(db, {
          goal_id: gate.goal_id, turn_id: turnId, kind: "verify.result_recorded",
          payload: {
            result_id: id, gate_id: gateId, turn_id: turnId, passed,
            ...(subjectSha !== null ? { subject_sha: subjectSha } : {}),
            ...(actor !== null ? { actor } : {}),
            ...(artifactRefs.length > 0 ? { artifact_refs: artifactRefs } : {}),
          },
          created_at_ms: now,
        });
        return {
          id, gate_id: gateId, goal_id: gate.goal_id, turn_id: turnId, passed,
          evidence: parseJsonObject(evidenceJson), created_at_ms: now,
          decision: null, actor, note: null, effect_id: null,
          subject_sha: subjectSha, artifact_refs: artifactRefs,
        };
      });
      return { result };
    },

    "verify.list_results": (params: Record<string, unknown>): { results: VerifierResultRecord[] } => {
      const goalId = requireNonEmptyString(params.goal_id, "goal_id");
      const gateId = optionalString(params.gate_id, "gate_id");
      const taskId = optionalString(params.task_id, "task_id");
      const limit = Math.min(optionalPositiveInt(params.limit, "limit") ?? 100, 1000);

      const results = storage.read((db) => {
        requireGoalExists(db, goalId);
        const where = ["r.goal_id = ?"];
        const args: Array<string | number> = [goalId];
        if (gateId !== null) { where.push("r.gate_id = ?"); args.push(gateId); }
        if (taskId !== null) { where.push("g.task_id = ?"); args.push(taskId); }
        const sql = taskId !== null
          ? `SELECT r.id, r.gate_id, r.goal_id, r.turn_id, r.passed, r.evidence_json, r.created_at_ms, r.decision, r.actor, r.note, r.effect_id, r.subject_sha, r.artifact_refs_json FROM verifier_results r JOIN verifier_gates g ON g.id = r.gate_id WHERE ${where.join(" AND ")} ORDER BY r.rowid DESC LIMIT ?`
          : `SELECT r.id, r.gate_id, r.goal_id, r.turn_id, r.passed, r.evidence_json, r.created_at_ms, r.decision, r.actor, r.note, r.effect_id, r.subject_sha, r.artifact_refs_json FROM verifier_results r WHERE ${where.join(" AND ")} ORDER BY r.rowid DESC LIMIT ?`;
        return (db.prepare(sql).all(...args, limit) as unknown as ResultRow[]).map(rowToResult);
      });
      return { results };
    },

    "verify.evaluate": (params: Record<string, unknown>): VerifierEvaluationRecord => {
      const goalId = requireNonEmptyString(params.goal_id, "goal_id");
      const taskId = optionalString(params.task_id, "task_id");
      const expectedSubjectSha = optionalString(params.expected_subject_sha, "expected_subject_sha")?.trim() ?? null;
      const strict = optionalBoolean(params.strict ?? params.enforce, "strict", false);
      const evaluation = storage.read((db) => evaluateGoalGates(db, goalId, taskId, expectedSubjectSha));
      if (strict && !evaluation.passed) {
        throw new LoopdError("GATE_FAILED", `Verification failed for goal ${goalId}`, {
          goal_id: goalId, required_total: evaluation.required_total,
          missing_gates: evaluation.missing_gates, failed_gates: evaluation.failed_gates,
          stale_gates: evaluation.stale_gates ?? [],
          ...(expectedSubjectSha !== null ? { expected_subject_sha: expectedSubjectSha } : {}),
        });
      }
      return evaluation;
    },

    "verify.decide_human": async (params: Record<string, unknown>): Promise<VerifyDecideHumanResult> => {
      const gateId = requireNonEmptyString(params.gate_id, "gate_id");
      const decision: HumanDecision = requireEnum(params.decision, "decision", HUMAN_DECISIONS);
      const actor = requireNonEmptyString(params.actor, "actor").trim();
      const note = optionalString(params.note, "note");
      const effectId = requireNonEmptyString(params.effect_id, "effect_id");
      const explicitTaskId = optionalString(params.task_id, "task_id");
      const subjectSha = optionalString(params.subject_sha, "subject_sha")?.trim() ?? null;
      const artifactRefs = validateArtifactRefs(params.artifact_refs, "artifact_refs");
      const allowSelfReview = optionalBoolean(params.allow_self_review, "allow_self_review", false);
      const ifLedgerSeq = optionalNonNegativeInt(params.if_ledger_seq, "if_ledger_seq");
      const rt = parseRedirectTask(params.redirect_task);
      const digestInput: Record<string, unknown> = {
        op: "verify.decide_human", gate_id: gateId, decision, actor, note, task_id: explicitTaskId,
        redirect_task: rt ? { id: rt.id, title: rt.title, payload: rt.payload, depends_on: rt.depends_on ? [...rt.depends_on].sort(codePointCompare) : null, max_attempts: rt.max_attempts ?? null, not_before_ms: rt.not_before_ms ?? null } : null,
      };
      if (subjectSha !== null) digestInput.subject_sha = subjectSha;
      if (artifactRefs.length > 0) digestInput.artifact_refs = artifactRefs;
      if (allowSelfReview) digestInput.allow_self_review = true;
      const requestDigest = sha256Hex(canonicalJson(digestInput));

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
          enforceIndependentReviewer(db, gateId, targetTaskId, actor, allowSelfReview);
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
              if (taskRow.status === "claimed") {
                closeActiveTaskTurnsInTx(db, targetTaskId, taskRow.goal_id, now, {
                  turnStatus: "failed",
                  failureClass: "fatal",
                  progressMade: false,
                  releaseReservations: true,
                  releaseReason: "human_rejected",
                  recordProgress: false,
                  eventKind: "turn.settled",
                });
              }
              assertOneChange(db.prepare("UPDATE tasks SET status = 'failed', owner = NULL, lease_fencing_token = NULL, last_failure_class = 'fatal', wait_spec_json = NULL, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?").run(taskRow.version + 1, now, targetTaskId, taskRow.version).changes, "task", targetTaskId);
              releaseTaskLease(db, targetTaskId, now);
            }
            outTask = rowToTask(db, db.prepare("SELECT * FROM tasks WHERE id = ?").get(targetTaskId) as unknown as TaskRow);
          }
        } else {
          if ((decision === "approve" || decision === "redirect") && goalRow.status === "waiting_human") {
            if (!GOAL_TRANSITIONS[goalRow.status].includes("active")) {
              throw new LoopdError("CONFLICT", `Illegal goal transition from ${goalRow.status} to active`, {
                id: goalRow.id, from_status: goalRow.status, to_status: "active", gate_id: gateId,
              });
            }
            assertOneChange(db.prepare("UPDATE goals SET status = 'active', wait_spec_json = NULL, no_progress_streak = 0, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?").run(goalRow.version + 1, now, goalRow.id, goalRow.version).changes, "goal", goalRow.id);
          } else if (decision === "reject") {
            if (!GOAL_TRANSITIONS[goalRow.status].includes("failed")) {
              throw new LoopdError("CONFLICT", `Illegal goal transition from ${goalRow.status} to failed via human reject`, {
                id: goalRow.id, from_status: goalRow.status, to_status: "failed", gate_id: gateId,
              });
            }
            assertOneChange(db.prepare("UPDATE goals SET status = 'failed', wait_spec_json = NULL, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?").run(goalRow.version + 1, now, goalRow.id, goalRow.version).changes, "goal", goalRow.id);
          }
          if (decision === "redirect" && rt !== null) replacement = insertGoalRedirectTask(db, goalRow.id, rt, now);
          outGoal = rowToGoal(db.prepare("SELECT * FROM goals WHERE id = ?").get(goalRow.id) as unknown as GoalRow);
        }

        const resultId = `vres_${randomUUID()}`;
        const passed = decision === "approve";
        const artifactRefsJson = canonicalJson(artifactRefs);
        const evidenceJson = canonicalJson({
          decision, actor,
          ...(note !== null ? { note } : {}),
          ...(targetTaskId !== null ? { task_id: targetTaskId } : {}),
          ...(subjectSha !== null ? { subject_sha: subjectSha } : {}),
          ...(replacement ? { replacement_task_id: replacement.id } : {}),
        });
        db.prepare(
          "INSERT INTO verifier_results (id, gate_id, goal_id, turn_id, passed, evidence_json, created_at_ms, decision, actor, note, effect_id, subject_sha, artifact_refs_json) VALUES (?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        ).run(resultId, gateId, gateRow.goal_id, passed ? 1 : 0, evidenceJson, now, decision, actor, note, effectId, subjectSha, artifactRefsJson);
        appendLedgerEvent(db, {
          goal_id: gateRow.goal_id, turn_id: null, kind: "gate.decided", digest: requestDigest, created_at_ms: now,
          payload: {
            result_id: resultId, gate_id: gateId, decision, passed, actor, note, effect_id: effectId,
            task_id: targetTaskId, request_digest: requestDigest,
            ...(subjectSha !== null ? { subject_sha: subjectSha } : {}),
            ...(artifactRefs.length > 0 ? { artifact_refs: artifactRefs } : {}),
            ...(replacement ? { replacement_task_id: replacement.id } : {}),
            ...(rewired && rewired.length > 0 ? { rewired_dependents: rewired } : {}),
          },
        });
        const response: VerifyDecideHumanResult = {
          result: {
            id: resultId, gate_id: gateId, goal_id: gateRow.goal_id, turn_id: null, passed,
            evidence: parseJsonObject(evidenceJson), created_at_ms: now, decision, actor, note,
            effect_id: effectId, subject_sha: subjectSha, artifact_refs: artifactRefs,
          },
          gate: rowToGate(gateRow), ...(outGoal ? { goal: outGoal } : {}), ...(outTask ? { task: outTask } : {}), ...(replacement ? { replacement } : {}),
          effect_id: effectId, request_digest: requestDigest, replayed: false,
        };
        storeIdempotencyReceipt(db, effectId, requestDigest, response, now);
        return response;
      });
    },
  };
}
