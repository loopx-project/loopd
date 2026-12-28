import { randomUUID } from "node:crypto";
import type { DatabaseSync } from "node:sqlite";

import {
  LoopdError, optionalPositiveInt, optionalString,
  requireNonNegativeInt, requireObject, requirePositiveInt,
} from "./errors.ts";
import {
  CIRCUIT_BREAKER_ACTIONS, appendLedgerEvent, canonicalJson, codePointCompare, parseJsonObject, sha256Hex,
  type CandidateManifest, type CircuitBreakerAction, type FailureClass, type GoalStatus,
  type TaskRecord, type TaskStatus, type TurnStatus, type WaitSpec,
} from "./types.ts";

export const GOAL_STATUSES: readonly GoalStatus[] = [
  "draft", "active", "paused", "waiting_external", "waiting_human",
  "verifying", "completed", "failed", "canceled",
];
export const GOAL_TRANSITIONS: Readonly<Record<GoalStatus, readonly GoalStatus[]>> = {
  draft: ["active", "canceled"],
  active: ["paused", "waiting_external", "waiting_human", "verifying", "failed", "canceled"],
  paused: ["active", "waiting_external", "waiting_human", "canceled"],
  waiting_external: ["active", "waiting_human", "paused", "failed", "canceled"],
  waiting_human: ["active", "waiting_external", "paused", "failed", "canceled"],
  verifying: ["completed", "active", "waiting_human", "failed", "canceled"],
  completed: [], failed: [], canceled: [],
};
export const RUNNABLE_GOAL_STATUSES: ReadonlySet<GoalStatus> = new Set(["active"]);
export const RUNNABLE_GOAL_STATUS_SQL = "('active')";
export const isGoalRunnable = (status: GoalStatus): boolean => status === "active";

/** Verifies goal exists and is active (sole execution-admission predicate per Sec 5.5). */
export function assertGoalRunnable(db: DatabaseSync, goalId: string): GoalStatus {
  const row = db.prepare("SELECT status FROM goals WHERE id = ?").get(goalId) as { status: GoalStatus } | undefined;
  if (!row) throw new LoopdError("NOT_FOUND", `Goal not found: ${goalId}`, { goal_id: goalId });
  if (!isGoalRunnable(row.status)) throw new LoopdError("CONFLICT", "GOAL_NOT_RUNNABLE", { reason: "GOAL_NOT_RUNNABLE", goal_id: goalId, status: row.status });
  return row.status;
}

/** Validates goal state transition against GOAL_TRANSITIONS (shared by goal.transition & verify.decide_human). */
export function assertLegalGoalTransition(goalId: string, fromStatus: GoalStatus, toStatus: GoalStatus, extra?: Record<string, unknown>): void {
  if (!GOAL_TRANSITIONS[fromStatus].includes(toStatus)) {
    throw new LoopdError("CONFLICT", "ILLEGAL_GOAL_TRANSITION", { reason: "ILLEGAL_GOAL_TRANSITION", id: goalId, from_status: fromStatus, to_status: toStatus, ...(extra ?? {}) });
  }
}

/** Verifies canonical task:<taskId> lease liveness & fencing token inside a write transaction (Sec 5.1/5.6). */
export function assertTaskLeaseCurrentInTx(
  db: DatabaseSync,
  taskId: string,
  now: number,
  suppliedFencingToken?: number,
  extra?: Record<string, unknown>,
): void {
  const taskRow = db.prepare("SELECT id, owner, lease_fencing_token FROM tasks WHERE id = ?").get(taskId) as
    | { id: string; owner: string | null; lease_fencing_token: number | null } | undefined;
  if (!taskRow) throw new LoopdError("NOT_FOUND", `Task not found: ${taskId}`, { task_id: taskId, ...(extra ?? {}) });
  const resourceKey = `task:${taskId}`;
  const leaseRow = db.prepare("SELECT owner, fencing_token, expires_at_ms FROM leases WHERE resource_key = ?").get(resourceKey) as
    | { owner: string | null; fencing_token: number; expires_at_ms: number } | undefined;

  if (taskRow.lease_fencing_token !== null) {
    if (suppliedFencingToken !== undefined && suppliedFencingToken !== taskRow.lease_fencing_token) {
      throw new LoopdError("LEASE_EXPIRED", "LEASE_NOT_CURRENT", {
        reason: "LEASE_NOT_CURRENT", task_id: taskId, resource_key: resourceKey,
        fencing_token: suppliedFencingToken, expected_fencing_token: taskRow.lease_fencing_token, ...(extra ?? {}),
      });
    }
    if (leaseRow) {
      if (
        leaseRow.owner === null ||
        leaseRow.expires_at_ms <= now ||
        leaseRow.fencing_token !== taskRow.lease_fencing_token ||
        (taskRow.owner !== null && leaseRow.owner !== taskRow.owner)
      ) {
        throw new LoopdError("LEASE_EXPIRED", "LEASE_NOT_CURRENT", {
          reason: "LEASE_NOT_CURRENT", task_id: taskId, resource_key: resourceKey,
          expected_fencing_token: taskRow.lease_fencing_token, current_fencing_token: leaseRow.fencing_token, ...(extra ?? {}),
        });
      }
    }
    return;
  }

  if (suppliedFencingToken !== undefined) {
    throw new LoopdError("LEASE_EXPIRED", "LEASE_NOT_CURRENT", {
      reason: "LEASE_NOT_CURRENT", task_id: taskId, resource_key: resourceKey,
      fencing_token: suppliedFencingToken, expected_fencing_token: null, ...(extra ?? {}),
    });
  }
}

export interface CloseActiveTaskTurnsOptions {
  turnStatus: Extract<TurnStatus, "completed" | "failed" | "canceled" | "handover" | "outcome_unknown">;
  failureClass?: FailureClass | null; progressMade: boolean;
  reservationMode: "release" | "conservative_debit" | "none"; releaseReason: string;
  recordProgress?: boolean; eventKind?: "turn.settled" | "turn.orphaned"; extraEventPayload?: Record<string, unknown>;
}
export interface CloseActiveTaskTurnsResult { closedTurnIds: string[]; releasedReservations: number; }
export interface ExpiredTaskLeaseRef { resource_key: string; owner: string | null; fencing_token: number; }
export interface ReclaimExpiredTaskLeaseResult { reclaimedTaskId: string | null; orphanedTurnIds: string[]; releasedReservations: number; }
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
  role: string; tags_json: string; last_owner?: string | null; last_owner_verified?: number; candidate_json?: string | null;
}
interface TxGoalBreakerRow { id: string; status: GoalStatus; spec_json: string; version: number; max_no_progress_turns: number; no_progress_streak: number; }

/** Rejects mutations with CONFLICT when goal ledger MAX(seq) advanced past ifLedgerSeq. */
export function assertFreshLedger(db: DatabaseSync, goalId: string, ifLedgerSeq: number | undefined): number {
  if (ifLedgerSeq === undefined) return 0;
  const expectedSeq = requireNonNegativeInt(ifLedgerSeq, "if_ledger_seq");
  const row = db.prepare("SELECT COALESCE(MAX(seq), 0) AS max_seq FROM ledger_events WHERE goal_id = ?").get(goalId) as { max_seq?: unknown } | undefined;
  const currentSeq = Number(row?.max_seq ?? 0);
  if (currentSeq > expectedSeq) {
    throw new LoopdError("CONFLICT", `Stale ledger for goal ${goalId}: expected seq <= ${expectedSeq}, current seq is ${currentSeq}`, { goal_id: goalId, expected_seq: expectedSeq, current_seq: currentSeq });
  }
  return currentSeq;
}

/** Validates and normalizes WaitSpec; rejects unconditioned empty waits for waiting_external. */
export function parseWaitSpec(raw: unknown, requiredForExternal = false): WaitSpec | null {
  if (raw === undefined || raw === null) {
    if (requiredForExternal) throw new LoopdError("INVALID_ARGUMENT", "wait_spec is required for waiting_external and must include resume_at_ms, condition, or reason", { field: "wait_spec" });
    return null;
  }
  const obj = requireObject(raw, "wait_spec");
  const resumeAtMs = optionalPositiveInt(obj.resume_at_ms, "wait_spec.resume_at_ms");
  const condition = optionalString(obj.condition, "wait_spec.condition"), reason = optionalString(obj.reason, "wait_spec.reason"), gateId = optionalString(obj.gate_id, "wait_spec.gate_id");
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
export function releaseTurnReservations(db: DatabaseSync, turnId: string, now: number, reason = "turn_cleanup"): ReleaseTurnReservationsResult {
  const activeRows = db.prepare("SELECT effect_id, goal_id, units FROM budget_reservations WHERE turn_id = ? AND status = 'active' ORDER BY created_at_ms ASC, effect_id ASC")
    .all(turnId) as unknown as Array<{ effect_id: string; goal_id: string; units: number }>;
  if (activeRows.length === 0) return { releasedCount: 0, releasedUnits: 0 };
  db.prepare("UPDATE budget_reservations SET status = 'released', resolved_at_ms = ? WHERE turn_id = ? AND status = 'active'").run(now, turnId);
  const byGoal = new Map<string, { effectIds: string[]; units: number }>();
  let totalUnits = 0;
  for (const row of activeRows) {
    totalUnits += row.units;
    const entry = byGoal.get(row.goal_id);
    if (entry) { entry.effectIds.push(row.effect_id); entry.units += row.units; } else byGoal.set(row.goal_id, { effectIds: [row.effect_id], units: row.units });
  }
  const decStmt = db.prepare("UPDATE budgets SET reserved_units = MAX(0, reserved_units - ?), updated_at_ms = ? WHERE goal_id = ?");
  for (const goalId of [...byGoal.keys()].sort(codePointCompare)) {
    const entry = byGoal.get(goalId)!;
    decStmt.run(entry.units, now, goalId);
    appendLedgerEvent(db, { goal_id: goalId, turn_id: turnId, kind: "budget.released", payload: { effect_ids: entry.effectIds, turn_id: turnId, released_count: entry.effectIds.length, released_units: entry.units, reason }, created_at_ms: now });
  }
  return { releasedCount: activeRows.length, releasedUnits: totalUnits };
}

/** Updates goals.no_progress_streak and trips circuit breaker atomically when threshold is reached on an active goal. */
export function recordTurnProgress(db: DatabaseSync, goalId: string, turnId: string | null, madeProgress: boolean, now: number): RecordTurnProgressResult {
  const row = db.prepare("SELECT id, status, spec_json, version, max_no_progress_turns, no_progress_streak FROM goals WHERE id = ?").get(goalId) as TxGoalBreakerRow | undefined;
  if (!row) throw new LoopdError("NOT_FOUND", `Goal not found: ${goalId}`, { goal_id: goalId });
  const nextStreak = madeProgress ? 0 : row.no_progress_streak + 1, maxTurns = row.max_no_progress_turns;
  if (!(!madeProgress && maxTurns > 0 && nextStreak >= maxTurns && row.status === "active")) {
    if (nextStreak !== row.no_progress_streak) db.prepare("UPDATE goals SET no_progress_streak = ?, updated_at_ms = ? WHERE id = ?").run(nextStreak, now, goalId);
    return { streak: nextStreak, tripped: false, action: null };
  }
  const rawAction = parseJsonObject(row.spec_json).circuit_breaker_action;
  const action: CircuitBreakerAction = typeof rawAction === "string" && CIRCUIT_BREAKER_ACTIONS.includes(rawAction as CircuitBreakerAction) ? (rawAction as CircuitBreakerAction) : "waiting_human";
  const waitSpecJson = action === "waiting_human" ? canonicalJson({ reason: `circuit_breaker: ${nextStreak} consecutive turns without progress` }) : null;
  const nextVersion = row.version + 1;
  const res = db.prepare("UPDATE goals SET status = ?, wait_spec_json = ?, no_progress_streak = ?, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?")
    .run(action, waitSpecJson, nextStreak, nextVersion, now, goalId, row.version);
  if (Number(res.changes) !== 1) throw new LoopdError("CONFLICT", `Concurrent modification on goal ${goalId}`, { id: goalId });
  appendLedgerEvent(db, {
    goal_id: goalId, turn_id: turnId, kind: "circuit_breaker.tripped", created_at_ms: now,
    payload: { from_status: row.status, to_status: action, action, no_progress_streak: nextStreak, max_no_progress_turns: maxTurns, version: nextVersion },
  });
  return { streak: nextStreak, tripped: true, action };
}

/** Conservatively charges still-active reservations of an outcome_unknown turn once without double-counting prior spend (Sec 5.2). */
export function settleUnknownTurnReservations(db: DatabaseSync, turnId: string, now: number, reason = "outcome_unknown"): ReleaseTurnReservationsResult {
  const activeRows = db.prepare("SELECT effect_id, goal_id, units FROM budget_reservations WHERE turn_id = ? AND status = 'active' ORDER BY created_at_ms ASC, effect_id ASC")
    .all(turnId) as unknown as Array<{ effect_id: string; goal_id: string; units: number }>;
  if (activeRows.length === 0) return { releasedCount: 0, releasedUnits: 0 };

  const priorSpent = new Map<string, number>(), priorSettled = new Map<string, number>();
  for (const r of db.prepare("SELECT goal_id, COALESCE(SUM(units), 0) AS total FROM budget_entries WHERE turn_id = ? AND voided = 0 GROUP BY goal_id").all(turnId) as unknown as Array<{ goal_id: string; total: number }>) priorSpent.set(r.goal_id, Number(r.total ?? 0));
  for (const r of db.prepare("SELECT goal_id, COALESCE(SUM(units), 0) AS total FROM budget_reservations WHERE turn_id = ? AND status = 'settled' GROUP BY goal_id").all(turnId) as unknown as Array<{ goal_id: string; total: number }>) priorSettled.set(r.goal_id, Number(r.total ?? 0));
  const creditByGoal = new Map<string, number>();
  for (const [g, sp] of priorSpent) { const extra = Math.max(0, sp - (priorSettled.get(g) ?? 0)); if (extra > 0) creditByGoal.set(g, extra); }

  db.prepare("UPDATE budget_reservations SET status = 'settled', resolved_at_ms = ? WHERE turn_id = ? AND status = 'active'").run(now, turnId);
  const updBudget = db.prepare("UPDATE budgets SET spent_units = spent_units + ?, reserved_units = MAX(0, reserved_units - ?), updated_at_ms = ? WHERE goal_id = ?");
  const insEntry = db.prepare("INSERT INTO budget_entries (effect_id, goal_id, turn_id, todo_id, replan_id, effect_ref, units, kind, request_digest, voided, created_at_ms) VALUES (?, ?, ?, NULL, NULL, ?, ?, 'outcome_unknown', ?, 0, ?)");

  let totalUnits = 0;
  for (const row of activeRows) {
    totalUnits += row.units;
    const avail = creditByGoal.get(row.goal_id) ?? 0, used = Math.min(avail, row.units);
    if (used > 0) creditByGoal.set(row.goal_id, avail - used);
    const charge = Math.max(0, row.units - used);
    updBudget.run(charge, row.units, now, row.goal_id);
    if (charge > 0) {
      const entryEff = `unknown:${row.effect_id}`;
      const digest = sha256Hex(canonicalJson({ op: "budget.outcome_unknown", goal_id: row.goal_id, turn_id: turnId, reservation_effect_id: row.effect_id, units: charge, reason }));
      insEntry.run(entryEff, row.goal_id, turnId, entryEff, charge, digest, now);
      appendLedgerEvent(db, {
        goal_id: row.goal_id, turn_id: turnId, kind: "budget.spent", digest, created_at_ms: now,
        payload: { effect_id: entryEff, effect_ref: entryEff, reservation_effect_id: row.effect_id, units: charge, kind: "outcome_unknown", outcome_unknown: true, reason },
      });
    } else {
      appendLedgerEvent(db, {
        goal_id: row.goal_id, turn_id: turnId, kind: "budget.released", created_at_ms: now,
        payload: { effect_ids: [row.effect_id], turn_id: turnId, released_count: 1, released_units: row.units, reason },
      });
    }
  }
  return { releasedCount: activeRows.length, releasedUnits: totalUnits };
}

/** Closes all running/active turns for taskId atomically and resolves their active reservations. */
export function closeActiveTaskTurnsInTx(db: DatabaseSync, taskId: string, goalId: string, now: number, opts: CloseActiveTaskTurnsOptions): CloseActiveTaskTurnsResult {
  const activeTurns = db.prepare("SELECT id, goal_id, agent_id FROM turns WHERE task_id = ? AND status IN ('running', 'active') ORDER BY started_at_ms ASC, id ASC")
    .all(taskId) as unknown as Array<{ id: string; goal_id: string; agent_id: string }>;
  if (activeTurns.length === 0) return { closedTurnIds: [], releasedReservations: 0 };
  const settleStmt = db.prepare("UPDATE turns SET status = ?, failure_class = ?, progress_made = ?, settled_at_ms = ? WHERE id = ? AND status IN ('running', 'active')");
  const closedTurnIds: string[] = [];
  let releasedReservations = 0;
  const failureClass = opts.failureClass ?? null, eventKind = opts.eventKind ?? "turn.settled";
  for (const turn of activeTurns) {
    if (Number(settleStmt.run(opts.turnStatus, failureClass, opts.progressMade ? 1 : 0, now, turn.id).changes) !== 1) continue;
    appendLedgerEvent(db, {
      goal_id: turn.goal_id, turn_id: turn.id, kind: eventKind, created_at_ms: now,
      payload: { turn_id: turn.id, task_id: taskId, agent_id: turn.agent_id, status: opts.turnStatus, failure_class: failureClass, progress_made: opts.progressMade, reason: opts.releaseReason, ...(opts.extraEventPayload ?? {}) },
    });
    if (opts.reservationMode === "release") releasedReservations += releaseTurnReservations(db, turn.id, now, opts.releaseReason).releasedCount;
    else if (opts.reservationMode === "conservative_debit") releasedReservations += settleUnknownTurnReservations(db, turn.id, now, opts.releaseReason).releasedCount;
    if (opts.recordProgress) recordTurnProgress(db, goalId, turn.id, opts.progressMade, now);
    closedTurnIds.push(turn.id);
  }
  return { closedTurnIds, releasedReservations };
}

const computeReclaimBackoffMs = (attemptCount: number, baseMs: number): number =>
  baseMs <= 0 ? 0 : Math.min(300_000, baseMs * (2 ** Math.min(30, Math.max(0, attemptCount - 1))));

/** Shared atomic reclamation helper used by both lease.acquire (on expired overwrite) and lease.sweep_expired (Sec 5.1/5.2). */
export function reclaimExpiredTaskLease(db: DatabaseSync, lease: ExpiredTaskLeaseRef, cutoff: number, baseBackoffMs: number): ReclaimExpiredTaskLeaseResult {
  if (!lease.resource_key.startsWith("task:") || lease.resource_key.length <= 5) return { reclaimedTaskId: null, orphanedTurnIds: [], releasedReservations: 0 };
  const taskId = lease.resource_key.slice(5);
  const task = db.prepare("SELECT id, goal_id, status, owner, lease_fencing_token, version, attempt_count, max_attempts FROM tasks WHERE id = ?").get(taskId) as
    | { id: string; goal_id: string; status: TaskStatus; owner: string | null; lease_fencing_token: number | null; version: number; attempt_count: number; max_attempts: number } | undefined;
  if (!task || task.status !== "claimed" || (lease.owner !== null && task.owner !== lease.owner) || task.lease_fencing_token === null || task.lease_fencing_token !== lease.fencing_token) {
    return { reclaimedTaskId: null, orphanedTurnIds: [], releasedReservations: 0 };
  }
  const closed = closeActiveTaskTurnsInTx(db, taskId, task.goal_id, cutoff, {
    turnStatus: "outcome_unknown", failureClass: "lease_expired", progressMade: false,
    reservationMode: "conservative_debit", releaseReason: "lease_expired", recordProgress: true,
    eventKind: "turn.orphaned", extraEventPayload: { resource_key: lease.resource_key, fencing_token: lease.fencing_token },
  });
  const nextVersion = task.version + 1, exhausted = task.attempt_count >= task.max_attempts;
  const notBeforeMs = exhausted ? 0 : cutoff + computeReclaimBackoffMs(task.attempt_count, baseBackoffMs);
  if (exhausted) {
    db.prepare("UPDATE tasks SET status = 'failed', last_owner = COALESCE(last_owner, owner), owner = NULL, lease_fencing_token = NULL, wait_spec_json = NULL, last_failure_class = 'outcome_unknown', version = ?, updated_at_ms = ? WHERE id = ? AND version = ?")
      .run(nextVersion, cutoff, taskId, task.version);
  } else {
    db.prepare("UPDATE tasks SET status = 'pending', last_owner = COALESCE(last_owner, owner), owner = NULL, lease_fencing_token = NULL, wait_spec_json = NULL, not_before_ms = ?, last_failure_class = 'outcome_unknown', version = ?, updated_at_ms = ? WHERE id = ? AND version = ?")
      .run(notBeforeMs, nextVersion, cutoff, taskId, task.version);
  }
  appendLedgerEvent(db, {
    goal_id: task.goal_id, turn_id: null, kind: "task.reclaimed", created_at_ms: cutoff,
    payload: {
      task_id: taskId, action: exhausted ? "failed" : "requeued", previous_owner: task.owner, fencing_token: lease.fencing_token,
      last_failure_class: "outcome_unknown", ...(exhausted ? {} : { not_before_ms: notBeforeMs }),
      attempt_count: task.attempt_count, max_attempts: task.max_attempts, version: nextVersion,
    },
  });
  return { reclaimedTaskId: taskId, orphanedTurnIds: closed.closedTurnIds, releasedReservations: closed.releasedReservations };
}

/** DFS cycle detector over task_deps + proposed edge additions (minus optional removals). */
export function assertNoCycleInTx(db: DatabaseSync, proposedEdges: ReadonlyArray<readonly [string, string]>, removedEdgeKeys?: ReadonlySet<string>): void {
  if (proposedEdges.length === 0) return;
  const extraAdj = new Map<string, string[]>();
  for (const [from, to] of proposedEdges) {
    if (from === to) throw new LoopdError("CYCLE_DETECTED", `Task ${from} cannot depend on itself`, { task_id: from, depends_on_id: to, cycle: [from, to] });
    const list = extraAdj.get(from);
    if (list) list.push(to); else extraAdj.set(from, [to]);
  }
  const dbDepsStmt = db.prepare("SELECT depends_on_id FROM task_deps WHERE task_id = ?");
  for (const [startFrom, startTo] of proposedEdges) {
    const visited = new Set<string>(), stack: Array<{ node: string; path: string[] }> = [{ node: startTo, path: [startFrom, startTo] }];
    while (stack.length > 0) {
      const { node, path } = stack.pop()!;
      if (node === startFrom) throw new LoopdError("CYCLE_DETECTED", `Dependency cycle detected: ${path.join(" -> ")}`, { cycle: path });
      if (visited.has(node)) continue;
      visited.add(node);
      const neighbors: string[] = [];
      for (const r of dbDepsStmt.all(node) as unknown as Array<{ depends_on_id: string }>) if (!removedEdgeKeys?.has(`${node}\0${r.depends_on_id}`)) neighbors.push(r.depends_on_id);
      const added = extraAdj.get(node);
      if (added) neighbors.push(...added);
      for (const next of neighbors) {
        if (next === startFrom) throw new LoopdError("CYCLE_DETECTED", `Dependency cycle detected: ${[...path, startFrom].join(" -> ")}`, { cycle: [...path, startFrom] });
        if (!visited.has(next)) stack.push({ node: next, path: [...path, next] });
      }
    }
  }
}

const loadTaskDepsSorted = (db: DatabaseSync, taskId: string): string[] =>
  (db.prepare("SELECT depends_on_id FROM task_deps WHERE task_id = ?").all(taskId) as unknown as Array<{ depends_on_id: string }>).map((r) => r.depends_on_id).sort(codePointCompare);
const parseTagsJson = (raw: string | null | undefined): string[] => {
  if (!raw) return [];
  try { const p: unknown = JSON.parse(raw); return Array.isArray(p) ? p.filter((v): v is string => typeof v === "string") : []; } catch { return []; }
};

function txRowToTask(db: DatabaseSync, row: TxTaskRow): TaskRecord {
  const rec: TaskRecord = {
    id: row.id, goal_id: row.goal_id, title: row.title, payload: parseJsonObject(row.payload_json),
    status: row.status, owner: row.owner, lease_fencing_token: row.lease_fencing_token,
    superseded_by: row.superseded_by, depends_on: loadTaskDepsSorted(db, row.id),
    version: row.version, created_at_ms: row.created_at_ms, updated_at_ms: row.updated_at_ms,
    wait_spec: parseStoredWaitSpec(row.wait_spec_json), attempt_count: row.attempt_count ?? 0,
    max_attempts: row.max_attempts ?? 3, not_before_ms: row.not_before_ms ?? 0, last_failure_class: row.last_failure_class ?? null,
    role: row.role ?? "", tags: parseTagsJson(row.tags_json), last_owner: row.last_owner ?? null, last_owner_verified: (row.last_owner_verified ?? 0) === 1,
  };
  if (row.candidate_json) rec.candidate = JSON.parse(row.candidate_json) as CandidateManifest;
  return rec;
}

/** Atomic task supersede + DAG cycle check (CYCLE_DETECTED) + dependent rewiring. */
export function supersedeTaskInTx(db: DatabaseSync, params: SupersedeTaskInTxParams, now: number): SupersedeTaskInTxResult {
  const oldRow = db.prepare("SELECT * FROM tasks WHERE id = ?").get(params.task_id) as unknown as TxTaskRow | undefined;
  if (!oldRow) throw new LoopdError("NOT_FOUND", `Task not found: ${params.task_id}`, { id: params.task_id });
  if (params.expected_version !== undefined && oldRow.version !== params.expected_version) {
    throw new LoopdError("CONFLICT", `Task version mismatch for ${params.task_id}: expected ${params.expected_version}, actual ${oldRow.version}`, { id: params.task_id, expected_version: params.expected_version, actual_version: oldRow.version });
  }
  if (oldRow.status === "completed" || oldRow.status === "superseded") throw new LoopdError("CONFLICT", `Cannot supersede task ${params.task_id} in status ${oldRow.status}`, { id: params.task_id, status: oldRow.status });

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
    for (const depId of params.depends_on ?? loadTaskDepsSorted(db, oldRow.id)) if (!seen.has(depId)) { seen.add(depId); newTaskDeps.push(depId); }
    const checkStmt = db.prepare("SELECT id, goal_id, status, superseded_by FROM tasks WHERE id = ?");
    for (const depId of newTaskDeps) {
      if (depId === replacementId || depId === oldRow.id) throw new LoopdError("CYCLE_DETECTED", `Replacement task ${replacementId} cannot depend on ${depId}`, { task_id: replacementId, depends_on_id: depId });
      const ref = checkStmt.get(depId) as { id: string; goal_id: string; status: TaskStatus; superseded_by: string | null } | undefined;
      if (!ref) throw new LoopdError("NOT_FOUND", `Dependency task not found: ${depId}`, { task_id: depId });
      if (ref.goal_id !== oldRow.goal_id) throw new LoopdError("CONFLICT", "DEPENDENCY_GOAL_MISMATCH", { reason: "DEPENDENCY_GOAL_MISMATCH", dependency_id: depId });
      if (ref.status === "superseded") throw new LoopdError("CONFLICT", "DEPENDENCY_SUPERSEDED", { reason: "DEPENDENCY_SUPERSEDED", dependency_id: depId, superseded_by: ref.superseded_by });
    }
  }

  const dependents = (params.rewire_dependents ?? true)
    ? (db.prepare("SELECT task_id FROM task_deps WHERE depends_on_id = ?").all(oldRow.id) as unknown as Array<{ task_id: string }>).map((r) => r.task_id).sort(codePointCompare) : [];
  const proposedEdges: Array<[string, string]> = [], removedEdges = new Set<string>();
  if (!isLinkingExisting) for (const depId of newTaskDeps) proposedEdges.push([replacementId, depId]);
  for (const dep of dependents) { removedEdges.add(`${dep}\0${oldRow.id}`); proposedEdges.push([dep, replacementId]); }
  assertNoCycleInTx(db, proposedEdges, removedEdges);

  const insertDep = db.prepare("INSERT OR IGNORE INTO task_deps (task_id, depends_on_id) VALUES (?, ?)");
  if (!isLinkingExisting) {
    db.prepare("INSERT INTO tasks (id, goal_id, title, payload_json, status, owner, lease_fencing_token, superseded_by, version, created_at_ms, updated_at_ms, wait_spec_json, attempt_count, max_attempts, not_before_ms, last_failure_class, role, tags_json) VALUES (?, ?, ?, ?, 'pending', NULL, NULL, NULL, 1, ?, ?, NULL, 0, ?, ?, NULL, ?, ?)")
      .run(replacementId, oldRow.goal_id, requestedTitle!, canonicalJson(params.payload ?? parseJsonObject(oldRow.payload_json)), now, now, maxAttempts, notBeforeMs, params.role !== undefined ? params.role : (oldRow.role ?? ""), params.tags !== undefined ? canonicalJson(params.tags) : (oldRow.tags_json ?? "[]"));
    for (const depId of newTaskDeps) insertDep.run(replacementId, depId);
  }
  if (dependents.length > 0) {
    const deleteDep = db.prepare("DELETE FROM task_deps WHERE task_id = ? AND depends_on_id = ?");
    for (const dep of dependents) { insertDep.run(dep, replacementId); deleteDep.run(dep, oldRow.id); }
  }
  closeActiveTaskTurnsInTx(db, oldRow.id, oldRow.goal_id, now, { turnStatus: "failed", failureClass: "task_fail", progressMade: false, reservationMode: "release", releaseReason: "task_superseded", recordProgress: false, eventKind: "turn.settled" });

  const nextVersion = oldRow.version + 1;
  if (Number(db.prepare("UPDATE tasks SET status = 'superseded', superseded_by = ?, last_owner = COALESCE(last_owner, owner), owner = NULL, lease_fencing_token = NULL, wait_spec_json = NULL, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?").run(replacementId, nextVersion, now, oldRow.id, oldRow.version).changes) !== 1) {
    throw new LoopdError("CONFLICT", `Concurrent modification on task ${oldRow.id}`, { id: oldRow.id });
  }
  if (params.release_lease === true || oldRow.status === "claimed") {
    db.prepare("UPDATE leases SET owner = NULL, expires_at_ms = 0, updated_at_ms = ? WHERE resource_key = ? AND owner IS NOT NULL").run(now, `task:${oldRow.id}`);
  }
  appendLedgerEvent(db, { goal_id: oldRow.goal_id, turn_id: null, kind: "task.superseded", payload: { task_id: oldRow.id, superseded_by: replacementId, rewired_dependents: dependents, version: nextVersion }, created_at_ms: now });
  return {
    superseded: txRowToTask(db, db.prepare("SELECT * FROM tasks WHERE id = ?").get(oldRow.id) as unknown as TxTaskRow),
    replacement: txRowToTask(db, db.prepare("SELECT * FROM tasks WHERE id = ?").get(replacementId) as unknown as TxTaskRow),
    rewired_dependents: dependents,
  };
}
