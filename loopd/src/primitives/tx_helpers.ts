import { randomUUID } from "node:crypto";
import type { DatabaseSync } from "node:sqlite";

import {
  LoopdError, optionalPositiveInt, optionalString,
  requireNonNegativeInt, requireObject, requirePositiveInt,
} from "./errors.ts";
import {
  CIRCUIT_BREAKER_ACTIONS, appendLedgerEvent, canonicalJson, codePointCompare, parseJsonObject,
  type CircuitBreakerAction, type FailureClass, type GoalStatus, type TaskRecord, type TaskStatus, type WaitSpec,
} from "./types.ts";

export interface ReleaseTurnReservationsResult { releasedCount: number; releasedUnits: number; }
export interface RecordTurnProgressResult { streak: number; tripped: boolean; action: CircuitBreakerAction | null; }
export interface SupersedeTaskInTxParams {
  task_id: string; expected_version?: number; rewire_dependents?: boolean;
  new_task_id?: string | null; title?: string | null; payload?: Record<string, unknown> | null;
  depends_on?: readonly string[] | null; max_attempts?: number; not_before_ms?: number;
  require_new?: boolean; release_lease?: boolean; role?: string; tags?: readonly string[];
}
export interface SupersedeTaskInTxResult { superseded: TaskRecord; replacement: TaskRecord; rewired_dependents: string[]; }

interface TxTaskRow {
  id: string; goal_id: string; title: string; payload_json: string; status: TaskStatus;
  owner: string | null; lease_fencing_token: number | null; superseded_by: string | null;
  version: number; created_at_ms: number; updated_at_ms: number; wait_spec_json: string | null;
  attempt_count: number; max_attempts: number; not_before_ms: number; last_failure_class: FailureClass | null;
  role: string; tags_json: string;
}
interface TxGoalBreakerRow {
  id: string; status: GoalStatus; spec_json: string; version: number;
  max_no_progress_turns: number; no_progress_streak: number;
}

/** Rejects mutations with CONFLICT when goal ledger MAX(seq) advanced past ifLedgerSeq. */
export function assertFreshLedger(db: DatabaseSync, goalId: string, ifLedgerSeq: number | undefined): number {
  if (ifLedgerSeq === undefined) return 0;
  const expectedSeq = requireNonNegativeInt(ifLedgerSeq, "if_ledger_seq");
  const row = db
    .prepare("SELECT COALESCE(MAX(seq), 0) AS max_seq FROM ledger_events WHERE goal_id = ?")
    .get(goalId) as { max_seq?: unknown } | undefined;
  const currentSeq = Number(row?.max_seq ?? 0);
  if (currentSeq > expectedSeq) {
    throw new LoopdError(
      "CONFLICT",
      `Stale ledger for goal ${goalId}: expected seq <= ${expectedSeq}, current seq is ${currentSeq}`,
      { goal_id: goalId, expected_seq: expectedSeq, current_seq: currentSeq },
    );
  }
  return currentSeq;
}

/** Validates and normalizes WaitSpec; rejects unconditioned empty waits for waiting_external. */
export function parseWaitSpec(raw: unknown, requiredForExternal = false): WaitSpec | null {
  if (raw === undefined || raw === null) {
    if (requiredForExternal) {
      throw new LoopdError("INVALID_ARGUMENT", "wait_spec is required for waiting_external and must include resume_at_ms, condition, or reason", { field: "wait_spec" });
    }
    return null;
  }
  const obj = requireObject(raw, "wait_spec");
  const resumeAtMs = optionalPositiveInt(obj.resume_at_ms, "wait_spec.resume_at_ms");
  const condition = optionalString(obj.condition, "wait_spec.condition");
  const reason = optionalString(obj.reason, "wait_spec.reason");
  const gateId = optionalString(obj.gate_id, "wait_spec.gate_id");
  const spec: WaitSpec = {};
  if (resumeAtMs !== undefined) spec.resume_at_ms = resumeAtMs;
  if (condition !== null) spec.condition = condition;
  if (reason !== null) spec.reason = reason;
  if (gateId !== null) spec.gate_id = gateId;
  if (requiredForExternal && spec.resume_at_ms === undefined && spec.condition === undefined && spec.reason === undefined) {
    throw new LoopdError("INVALID_ARGUMENT", "waiting_external requires wait_spec with resume_at_ms, condition, or reason", { field: "wait_spec" });
  }
  return !requiredForExternal && Object.keys(spec).length === 0 ? null : spec;
}

export function parseStoredWaitSpec(raw: string | null | undefined): WaitSpec | null {
  if (!raw) return null;
  const obj = parseJsonObject(raw);
  const spec: WaitSpec = {};
  if (typeof obj.resume_at_ms === "number" && Number.isSafeInteger(obj.resume_at_ms) && obj.resume_at_ms > 0) spec.resume_at_ms = obj.resume_at_ms;
  if (typeof obj.condition === "string" && obj.condition.trim().length > 0) spec.condition = obj.condition;
  if (typeof obj.reason === "string" && obj.reason.trim().length > 0) spec.reason = obj.reason;
  if (typeof obj.gate_id === "string" && obj.gate_id.trim().length > 0) spec.gate_id = obj.gate_id;
  return Object.keys(spec).length > 0 ? spec : null;
}

/** Releases all active budget_reservations for turnId, clamps reserved_units >= 0, emits budget.released. */
export function releaseTurnReservations(
  db: DatabaseSync, turnId: string, now: number, reason = "turn_cleanup",
): ReleaseTurnReservationsResult {
  const activeRows = db
    .prepare("SELECT effect_id, goal_id, units FROM budget_reservations WHERE turn_id = ? AND status = 'active' ORDER BY created_at_ms ASC, effect_id ASC")
    .all(turnId) as unknown as Array<{ effect_id: string; goal_id: string; units: number }>;
  if (activeRows.length === 0) return { releasedCount: 0, releasedUnits: 0 };

  db.prepare("UPDATE budget_reservations SET status = 'released', resolved_at_ms = ? WHERE turn_id = ? AND status = 'active'")
    .run(now, turnId);

  const byGoal = new Map<string, { effectIds: string[]; units: number }>();
  let totalUnits = 0;
  for (const row of activeRows) {
    totalUnits += row.units;
    const entry = byGoal.get(row.goal_id);
    if (entry) { entry.effectIds.push(row.effect_id); entry.units += row.units; }
    else byGoal.set(row.goal_id, { effectIds: [row.effect_id], units: row.units });
  }

  const decStmt = db.prepare("UPDATE budgets SET reserved_units = MAX(0, reserved_units - ?), updated_at_ms = ? WHERE goal_id = ?");
  for (const goalId of [...byGoal.keys()].sort(codePointCompare)) {
    const entry = byGoal.get(goalId)!;
    decStmt.run(entry.units, now, goalId);
    appendLedgerEvent(db, {
      goal_id: goalId, turn_id: turnId, kind: "budget.released",
      payload: { effect_ids: entry.effectIds, turn_id: turnId, released_count: entry.effectIds.length, released_units: entry.units, reason },
      created_at_ms: now,
    });
  }
  return { releasedCount: activeRows.length, releasedUnits: totalUnits };
}

/** Updates goals.no_progress_streak and trips circuit breaker atomically when threshold is reached on an active goal. */
export function recordTurnProgress(
  db: DatabaseSync, goalId: string, turnId: string | null, madeProgress: boolean, now: number,
): RecordTurnProgressResult {
  const row = db
    .prepare("SELECT id, status, spec_json, version, max_no_progress_turns, no_progress_streak FROM goals WHERE id = ?")
    .get(goalId) as TxGoalBreakerRow | undefined;
  if (!row) throw new LoopdError("NOT_FOUND", `Goal not found: ${goalId}`, { goal_id: goalId });

  const nextStreak = madeProgress ? 0 : row.no_progress_streak + 1;
  const maxTurns = row.max_no_progress_turns;
  const shouldTrip = !madeProgress && maxTurns > 0 && nextStreak >= maxTurns && row.status === "active";

  if (!shouldTrip) {
    if (nextStreak !== row.no_progress_streak) {
      db.prepare("UPDATE goals SET no_progress_streak = ?, updated_at_ms = ? WHERE id = ?").run(nextStreak, now, goalId);
    }
    return { streak: nextStreak, tripped: false, action: null };
  }

  const rawAction = parseJsonObject(row.spec_json).circuit_breaker_action;
  const action: CircuitBreakerAction =
    typeof rawAction === "string" && CIRCUIT_BREAKER_ACTIONS.includes(rawAction as CircuitBreakerAction)
      ? (rawAction as CircuitBreakerAction) : "waiting_human";
  const waitSpecJson = action === "waiting_human"
    ? canonicalJson({ reason: `circuit_breaker: ${nextStreak} consecutive turns without progress` })
    : null;
  const nextVersion = row.version + 1;
  const res = db
    .prepare("UPDATE goals SET status = ?, wait_spec_json = ?, no_progress_streak = ?, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?")
    .run(action, waitSpecJson, nextStreak, nextVersion, now, goalId, row.version);
  if (Number(res.changes) !== 1) throw new LoopdError("CONFLICT", `Concurrent modification on goal ${goalId}`, { id: goalId });

  appendLedgerEvent(db, {
    goal_id: goalId, turn_id: turnId, kind: "circuit_breaker.tripped",
    payload: { from_status: row.status, to_status: action, action, no_progress_streak: nextStreak, max_no_progress_turns: maxTurns, version: nextVersion },
    created_at_ms: now,
  });
  return { streak: nextStreak, tripped: true, action };
}

/** DFS cycle detector over task_deps + proposed edge additions (minus optional removals). */
export function assertNoCycleInTx(
  db: DatabaseSync, proposedEdges: ReadonlyArray<readonly [string, string]>, removedEdgeKeys?: ReadonlySet<string>,
): void {
  if (proposedEdges.length === 0) return;
  const extraAdj = new Map<string, string[]>();
  for (const [from, to] of proposedEdges) {
    if (from === to) throw new LoopdError("CYCLE_DETECTED", `Task ${from} cannot depend on itself`, { task_id: from, depends_on_id: to, cycle: [from, to] });
    const list = extraAdj.get(from);
    if (list) list.push(to); else extraAdj.set(from, [to]);
  }
  const dbDepsStmt = db.prepare("SELECT depends_on_id FROM task_deps WHERE task_id = ?");
  for (const [startFrom, startTo] of proposedEdges) {
    const visited = new Set<string>();
    const stack: Array<{ node: string; path: string[] }> = [{ node: startTo, path: [startFrom, startTo] }];
    while (stack.length > 0) {
      const { node, path } = stack.pop()!;
      if (node === startFrom) throw new LoopdError("CYCLE_DETECTED", `Dependency cycle detected: ${path.join(" -> ")}`, { cycle: path });
      if (visited.has(node)) continue;
      visited.add(node);
      const dbRows = dbDepsStmt.all(node) as unknown as Array<{ depends_on_id: string }>;
      const neighbors: string[] = [];
      for (const r of dbRows) if (!removedEdgeKeys?.has(`${node}\0${r.depends_on_id}`)) neighbors.push(r.depends_on_id);
      const added = extraAdj.get(node);
      if (added) neighbors.push(...added);
      for (const next of neighbors) {
        if (next === startFrom) throw new LoopdError("CYCLE_DETECTED", `Dependency cycle detected: ${[...path, startFrom].join(" -> ")}`, { cycle: [...path, startFrom] });
        if (!visited.has(next)) stack.push({ node: next, path: [...path, next] });
      }
    }
  }
}

function loadTaskDepsSorted(db: DatabaseSync, taskId: string): string[] {
  return (db.prepare("SELECT depends_on_id FROM task_deps WHERE task_id = ?").all(taskId) as unknown as Array<{ depends_on_id: string }>)
    .map((r) => r.depends_on_id).sort(codePointCompare);
}

function parseTagsJson(raw: string | null | undefined): string[] {
  if (!raw) return [];
  try {
    const parsed: unknown = JSON.parse(raw);
    return Array.isArray(parsed) ? parsed.filter((v): v is string => typeof v === "string") : [];
  } catch {
    return [];
  }
}

function txRowToTask(db: DatabaseSync, row: TxTaskRow): TaskRecord {
  return {
    id: row.id, goal_id: row.goal_id, title: row.title, payload: parseJsonObject(row.payload_json),
    status: row.status, owner: row.owner, lease_fencing_token: row.lease_fencing_token,
    superseded_by: row.superseded_by, depends_on: loadTaskDepsSorted(db, row.id),
    version: row.version, created_at_ms: row.created_at_ms, updated_at_ms: row.updated_at_ms,
    wait_spec: parseStoredWaitSpec(row.wait_spec_json), attempt_count: row.attempt_count ?? 0,
    max_attempts: row.max_attempts ?? 3, not_before_ms: row.not_before_ms ?? 0,
    last_failure_class: row.last_failure_class ?? null,
    role: row.role ?? "", tags: parseTagsJson(row.tags_json),
  };
}

/** Atomic task supersede + DAG cycle check (CYCLE_DETECTED) + dependent rewiring. */
export function supersedeTaskInTx(db: DatabaseSync, params: SupersedeTaskInTxParams, now: number): SupersedeTaskInTxResult {
  const oldRow = db.prepare("SELECT * FROM tasks WHERE id = ?").get(params.task_id) as unknown as TxTaskRow | undefined;
  if (!oldRow) throw new LoopdError("NOT_FOUND", `Task not found: ${params.task_id}`, { id: params.task_id });
  if (params.expected_version !== undefined && oldRow.version !== params.expected_version) {
    throw new LoopdError("CONFLICT", `Task version mismatch for ${params.task_id}: expected ${params.expected_version}, actual ${oldRow.version}`, {
      id: params.task_id, expected_version: params.expected_version, actual_version: oldRow.version,
    });
  }
  if (oldRow.status === "completed" || oldRow.status === "superseded") {
    throw new LoopdError("CONFLICT", `Cannot supersede task ${params.task_id} in status ${oldRow.status}`, { id: params.task_id, status: oldRow.status });
  }

  const replacementId = params.new_task_id ?? `task_${randomUUID()}`;
  if (replacementId === oldRow.id) throw new LoopdError("CYCLE_DETECTED", `Task ${oldRow.id} cannot supersede itself`, { task_id: oldRow.id });

  const existingRepl = db.prepare("SELECT * FROM tasks WHERE id = ?").get(replacementId) as unknown as TxTaskRow | undefined;
  const requestedTitle = params.title ?? null;
  const isLinkingExisting = existingRepl !== undefined && requestedTitle === null && params.require_new !== true;
  if (existingRepl && !isLinkingExisting) throw new LoopdError("CONFLICT", `Replacement task already exists: ${replacementId}`, { id: replacementId });
  if (isLinkingExisting) {
    if (existingRepl.goal_id !== oldRow.goal_id) throw new LoopdError("INVALID_ARGUMENT", `Replacement task ${replacementId} belongs to a different goal`, { task_id: replacementId });
    if (existingRepl.status === "superseded") throw new LoopdError("CONFLICT", `Replacement task ${replacementId} is already superseded`, { task_id: replacementId });
  } else if (requestedTitle === null || requestedTitle.trim().length === 0) {
    throw new LoopdError("INVALID_ARGUMENT", "title is required when creating a replacement task", { field: "title" });
  }

  const maxAttempts = params.max_attempts !== undefined ? requirePositiveInt(params.max_attempts, "max_attempts") : (oldRow.max_attempts ?? 3);
  const notBeforeMs = params.not_before_ms !== undefined ? requireNonNegativeInt(params.not_before_ms, "not_before_ms") : 0;
  const newTaskDeps: string[] = [];
  if (!isLinkingExisting) {
    const seen = new Set<string>();
    for (const depId of params.depends_on ?? loadTaskDepsSorted(db, oldRow.id)) {
      if (!seen.has(depId)) { seen.add(depId); newTaskDeps.push(depId); }
    }
    const checkStmt = db.prepare("SELECT id, goal_id FROM tasks WHERE id = ?");
    for (const depId of newTaskDeps) {
      if (depId === replacementId || depId === oldRow.id) {
        throw new LoopdError("CYCLE_DETECTED", `Replacement task ${replacementId} cannot depend on ${depId}`, { task_id: replacementId, depends_on_id: depId });
      }
      const ref = checkStmt.get(depId) as { id: string; goal_id: string } | undefined;
      if (!ref) throw new LoopdError("NOT_FOUND", `Dependency task not found: ${depId}`, { task_id: depId });
      if (ref.goal_id !== oldRow.goal_id) throw new LoopdError("INVALID_ARGUMENT", `Dependency task ${depId} belongs to different goal`, { task_id: depId });
    }
  }

  const dependents = (params.rewire_dependents ?? true)
    ? (db.prepare("SELECT task_id FROM task_deps WHERE depends_on_id = ?").all(oldRow.id) as unknown as Array<{ task_id: string }>)
        .map((r) => r.task_id).sort(codePointCompare)
    : [];
  const proposedEdges: Array<[string, string]> = [];
  const removedEdges = new Set<string>();
  if (!isLinkingExisting) for (const depId of newTaskDeps) proposedEdges.push([replacementId, depId]);
  for (const dep of dependents) { removedEdges.add(`${dep}\0${oldRow.id}`); proposedEdges.push([dep, replacementId]); }
  assertNoCycleInTx(db, proposedEdges, removedEdges);

  const insertDep = db.prepare("INSERT OR IGNORE INTO task_deps (task_id, depends_on_id) VALUES (?, ?)");
  if (!isLinkingExisting) {
    const newPayloadJson = canonicalJson(params.payload ?? parseJsonObject(oldRow.payload_json));
    const newRole = params.role !== undefined ? params.role : (oldRow.role ?? "");
    const newTagsJson = params.tags !== undefined ? canonicalJson(params.tags) : (oldRow.tags_json ?? "[]");
    db.prepare(
      "INSERT INTO tasks (id, goal_id, title, payload_json, status, owner, lease_fencing_token, superseded_by, version, created_at_ms, updated_at_ms, wait_spec_json, attempt_count, max_attempts, not_before_ms, last_failure_class, role, tags_json) VALUES (?, ?, ?, ?, 'pending', NULL, NULL, NULL, 1, ?, ?, NULL, 0, ?, ?, NULL, ?, ?)",
    ).run(replacementId, oldRow.goal_id, requestedTitle!, newPayloadJson, now, now, maxAttempts, notBeforeMs, newRole, newTagsJson);
    for (const depId of newTaskDeps) insertDep.run(replacementId, depId);
  }
  if (dependents.length > 0) {
    const deleteDep = db.prepare("DELETE FROM task_deps WHERE task_id = ? AND depends_on_id = ?");
    for (const dep of dependents) { insertDep.run(dep, replacementId); deleteDep.run(dep, oldRow.id); }
  }

  const nextVersion = oldRow.version + 1;
  const res = db
    .prepare("UPDATE tasks SET status = 'superseded', superseded_by = ?, wait_spec_json = NULL, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?")
    .run(replacementId, nextVersion, now, oldRow.id, oldRow.version);
  if (Number(res.changes) !== 1) throw new LoopdError("CONFLICT", `Concurrent modification on task ${oldRow.id}`, { id: oldRow.id });
  if (params.release_lease === true) {
    db.prepare("UPDATE leases SET owner = NULL, expires_at_ms = 0, updated_at_ms = ? WHERE resource_key = ? AND owner IS NOT NULL")
      .run(now, `task:${oldRow.id}`);
  }
  appendLedgerEvent(db, {
    goal_id: oldRow.goal_id, turn_id: null, kind: "task.superseded",
    payload: { task_id: oldRow.id, superseded_by: replacementId, rewired_dependents: dependents, version: nextVersion },
    created_at_ms: now,
  });

  return {
    superseded: txRowToTask(db, db.prepare("SELECT * FROM tasks WHERE id = ?").get(oldRow.id) as unknown as TxTaskRow),
    replacement: txRowToTask(db, db.prepare("SELECT * FROM tasks WHERE id = ?").get(replacementId) as unknown as TxTaskRow),
    rewired_dependents: dependents,
  };
}
