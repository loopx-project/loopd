import { randomUUID } from "node:crypto";
import { isAbsolute } from "node:path";

import { assertPersistedOwnership, resolveBoundPrincipal } from "./auth.ts";
import {
  LoopdError, optionalBoolean, optionalEnum, optionalNonNegativeInt,
  optionalObject, optionalPositiveInt, optionalString, optionalStringArray,
  requireBoolean, requireEnum, requireNonEmptyString,
} from "./errors.ts";
import {
  advanceRunawayState, isRunawayTriggered, parseProgressProbe, parseRunawayState,
} from "./runaway.ts";
import {
  assertFreshLedger, assertGoalRunnable, assertTaskLeaseCurrentInTx, recordTurnProgress, releaseTurnReservations,
  settleUnknownTurnReservations, type RecordTurnProgressResult,
} from "./tx_helpers.ts";
import {
  FAILURE_CLASSES, TRUSTED_LOCAL_CTX, appendLedgerEvent, canonicalJson, checkIdempotencyReceipt,
  parseJsonObject, receiptBindingFromCtx, requireGoalExists, sha256Hex, storeIdempotencyReceipt,
  type Clock, type FailureClass, type LedgerEventRecord, type RpcExecContext, type RunawaySignal,
  type StorageBackend, type TurnRecord, type TurnStatus, type WatchHub, type WatchResult,
} from "./types.ts";
import { LedgerWatchHub, bindWatchHubToStorage } from "./watch.ts";

const SETTLED_TURN_STATUSES: readonly TurnStatus[] = [
  "completed", "failed", "canceled", "handover", "outcome_unknown",
] as const;
const COOPERATIVE_RELEASE_ON_SETTLE: ReadonlySet<TurnStatus> = new Set([
  "failed", "canceled", "handover",
]);
const DEFAULT_WATCH_TIMEOUT_MS = 25_000;
const MAX_WATCH_TIMEOUT_MS = 60_000;
const DEFAULT_WATCH_LIMIT = 200;
const MAX_WATCH_LIMIT = 1_000;

interface TurnRow {
  id: string; goal_id: string; task_id: string | null; agent_id: string; status: TurnStatus;
  effect_id: string | null; result_json: string | null; started_at_ms: number; settled_at_ms: number | null;
  failure_class: FailureClass | null; progress_made: number; runaway_state_json: string | null;
  worktree_path?: string | null;
}
interface LedgerRow {
  seq: number; goal_id: string; turn_id: string | null; kind: string;
  payload_json: string; digest: string; created_at_ms: number;
}

export interface TurnBeginResult {
  turn: TurnRecord;
  effect_id?: string;
  request_digest?: string;
  replayed?: boolean;
}
export interface TurnSettleResult {
  turn: TurnRecord; effect_id: string; request_digest: string; replayed: boolean;
  late_outcome_recorded?: boolean; late_event_seq?: number;
  released_reservations?: { released_count: number; released_units: number };
  circuit_breaker?: RecordTurnProgressResult;
}

function rowToTurn(row: TurnRow): TurnRecord {
  const rec: TurnRecord = {
    id: row.id, goal_id: row.goal_id, task_id: row.task_id, agent_id: row.agent_id,
    status: row.status, effect_id: row.effect_id,
    result: row.result_json !== null ? parseJsonObject(row.result_json) : null,
    started_at_ms: row.started_at_ms, settled_at_ms: row.settled_at_ms,
    failure_class: row.failure_class ?? null, progress_made: (row.progress_made ?? 1) === 1,
  };
  if (row.worktree_path) rec.worktree_path = row.worktree_path;
  return rec;
}

function rowToEvent(row: LedgerRow): LedgerEventRecord {
  return {
    seq: row.seq, goal_id: row.goal_id, turn_id: row.turn_id, kind: row.kind,
    payload: parseJsonObject(row.payload_json), digest: row.digest, created_at_ms: row.created_at_ms,
  };
}

export function createTurnHandlers(storage: StorageBackend, clock: Clock, watchHub?: WatchHub) {
  let activeWatchHub = watchHub;
  if (!activeWatchHub) {
    const localHub = new LedgerWatchHub();
    bindWatchHubToStorage(storage, localHub);
    activeWatchHub = localHub;
  }

  return {
    "turn.begin": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): Promise<TurnBeginResult> => {
      const goalId = requireNonEmptyString(params.goal_id, "goal_id");
      const suppliedAgentId = optionalString(params.agent_id, "agent_id");
      const agentId = resolveBoundPrincipal(ctx, suppliedAgentId, "agent_id", true)!;
      const taskId = optionalString(params.task_id, "task_id");
      const requestedId = optionalString(params.id, "id");
      const id = requestedId ?? `turn_${randomUUID()}`;
      const effectId = optionalString(params.effect_id, "effect_id");
      const fencingToken = optionalPositiveInt(params.fencing_token ?? params.lease_fencing_token, "fencing_token");
      const ifLedgerSeq = optionalNonNegativeInt(params.if_ledger_seq, "if_ledger_seq");
      const digestInput: Record<string, unknown> = { op: "turn.begin", goal_id: goalId, task_id: taskId };
      if (requestedId !== null) digestInput.id = requestedId;
      if (suppliedAgentId !== null) digestInput.agent_id = suppliedAgentId;
      if (fencingToken !== undefined) digestInput.fencing_token = fencingToken;
      const requestDigest = effectId !== null ? sha256Hex(canonicalJson(digestInput)) : null;
      const binding = receiptBindingFromCtx("turn.begin", ctx);

      return storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        if (effectId !== null && requestDigest !== null) {
          const replayed = checkIdempotencyReceipt<TurnBeginResult>(db, effectId, requestDigest, binding);
          if (replayed) return replayed;
        }
        const now = clock();
        assertGoalRunnable(db, goalId);
        assertFreshLedger(db, goalId, ifLedgerSeq);
        if (taskId !== null) {
          const taskRow = db.prepare("SELECT id, goal_id, status, owner FROM tasks WHERE id = ?").get(taskId) as
            | { id: string; goal_id: string; status: string; owner: string | null } | undefined;
          if (!taskRow) throw new LoopdError("NOT_FOUND", `Task not found: ${taskId}`, { task_id: taskId });
          if (taskRow.goal_id !== goalId) {
            throw new LoopdError("INVALID_ARGUMENT", `Task ${taskId} belongs to goal ${taskRow.goal_id}, not ${goalId}`, { task_id: taskId });
          }
          if (ctx.authMode === "enforce") {
            assertPersistedOwnership(ctx, taskRow.status === "claimed" ? taskRow.owner : null, `task:${taskId}`);
          }
          assertTaskLeaseCurrentInTx(db, taskId, now, fencingToken);
        }
        if (db.prepare("SELECT id FROM turns WHERE id = ?").get(id)) {
          throw new LoopdError("CONFLICT", `Turn already exists: ${id}`, { id });
        }

        db.prepare(
          "INSERT INTO turns (id, goal_id, task_id, agent_id, status, effect_id, result_json, started_at_ms, settled_at_ms, failure_class, progress_made) VALUES (?, ?, ?, ?, 'running', NULL, NULL, ?, NULL, NULL, 1)",
        ).run(id, goalId, taskId, agentId, now);
        appendLedgerEvent(db, {
          goal_id: goalId, turn_id: id, kind: "turn.began",
          payload: { task_id: taskId, agent_id: agentId }, created_at_ms: now,
        });
        const turn: TurnRecord = {
          id, goal_id: goalId, task_id: taskId, agent_id: agentId,
          status: "running", effect_id: null, result: null,
          started_at_ms: now, settled_at_ms: null, failure_class: null, progress_made: true,
        };
        const response: TurnBeginResult = { turn };
        if (effectId !== null && requestDigest !== null) {
          response.effect_id = effectId;
          response.request_digest = requestDigest;
          response.replayed = false;
          storeIdempotencyReceipt(db, effectId, requestDigest, response, now, binding);
        }
        return response;
      });
    },

    "turn.record_event": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): Promise<{ event: LedgerEventRecord; runaway_signal: RunawaySignal }> => {
      const explicitGoalId = optionalString(params.goal_id, "goal_id");
      const turnId = optionalString(params.turn_id, "turn_id");
      const kind = requireNonEmptyString(params.kind, "kind");
      const payload = optionalObject(params.payload, "payload");
      const progressProbe = parseProgressProbe(params.progress_probe);
      if (explicitGoalId === null && turnId === null) {
        throw new LoopdError("INVALID_ARGUMENT", "goal_id or turn_id must be provided", { field: "goal_id" });
      }

      return storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        let resolvedGoalId = explicitGoalId;
        let runawaySignal: RunawaySignal = { triggered: false };
        if (turnId !== null) {
          const turn = db.prepare("SELECT id, goal_id, agent_id, status, settled_at_ms, runaway_state_json FROM turns WHERE id = ?").get(turnId) as
            | { id: string; goal_id: string; agent_id: string; status: TurnStatus; settled_at_ms: number | null; runaway_state_json: string | null } | undefined;
          if (!turn) throw new LoopdError("NOT_FOUND", `Turn not found: ${turnId}`, { turn_id: turnId });
          assertPersistedOwnership(ctx, turn.agent_id, `turn:${turnId}`);
          if (resolvedGoalId !== null && resolvedGoalId !== turn.goal_id) {
            throw new LoopdError("INVALID_ARGUMENT", `goal_id ${resolvedGoalId} does not match turn goal_id ${turn.goal_id}`, { turn_id: turnId });
          }
          if (turn.settled_at_ms !== null || (turn.status !== "running" && turn.status !== "active")) {
            throw new LoopdError("CONFLICT", `Cannot record event on settled turn ${turnId}`, { turn_id: turnId, status: turn.status });
          }
          resolvedGoalId = turn.goal_id;
          if (progressProbe !== null) {
            const state = parseRunawayState(turn.runaway_state_json);
            runawaySignal = advanceRunawayState(state, progressProbe);
            db.prepare("UPDATE turns SET runaway_state_json = ? WHERE id = ?").run(canonicalJson(state), turnId);
          }
        } else {
          requireGoalExists(db, resolvedGoalId!);
        }
        const event = appendLedgerEvent(db, { goal_id: resolvedGoalId!, turn_id: turnId, kind, payload, created_at_ms: clock() });
        return { event, runaway_signal: runawaySignal };
      });
    },

    "turn.settle": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): Promise<TurnSettleResult> => {
      const turnId = requireNonEmptyString(params.turn_id ?? params.id, "turn_id");
      const effectId = requireNonEmptyString(params.effect_id, "effect_id");
      const status = params.status === undefined || params.status === null
        ? "completed"
        : requireEnum(params.status, "status", SETTLED_TURN_STATUSES);
      const failureClass = optionalEnum(params.failure_class, "failure_class", FAILURE_CLASSES);
      const explicitProgress = params.progress === undefined || params.progress === null
        ? undefined
        : requireBoolean(params.progress, "progress");
      const lateOutcome = optionalBoolean(params.late_outcome, "late_outcome", false);
      const fencingToken = optionalPositiveInt(params.fencing_token ?? params.lease_fencing_token, "fencing_token");
      const worktreePath = optionalString(params.worktree_path, "worktree_path");
      if (worktreePath !== null && !isAbsolute(worktreePath)) {
        throw new LoopdError("INVALID_ARGUMENT", "worktree_path must be an absolute path", { field: "worktree_path" });
      }
      const result = optionalObject(params.result, "result");
      const ifLedgerSeq = optionalNonNegativeInt(params.if_ledger_seq, "if_ledger_seq");

      const digestInput: Record<string, unknown> = { op: "turn.settle", turn_id: turnId, status, result };
      if (failureClass !== undefined) digestInput.failure_class = failureClass;
      if (explicitProgress !== undefined) digestInput.progress = explicitProgress;
      if (lateOutcome) digestInput.late_outcome = true;
      if (fencingToken !== undefined) digestInput.fencing_token = fencingToken;
      if (worktreePath !== null) digestInput.worktree_path = worktreePath;
      const requestDigest = sha256Hex(canonicalJson(digestInput));
      const resultJson = canonicalJson(result);
      const binding = receiptBindingFromCtx("turn.settle", ctx);

      return storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        // CRITICAL ORDER: verify idempotency receipt BEFORE assertFreshLedger.
        const replayed = checkIdempotencyReceipt<TurnSettleResult>(db, effectId, requestDigest, binding);
        if (replayed) return replayed;

        const turn = db.prepare("SELECT * FROM turns WHERE id = ?").get(turnId) as unknown as TurnRow | undefined;
        if (!turn) throw new LoopdError("NOT_FOUND", `Turn not found: ${turnId}`, { turn_id: turnId });
        assertPersistedOwnership(ctx, turn.agent_id, `turn:${turnId}`);

        const now = clock();
        const isAlreadySettled = turn.settled_at_ms !== null || (turn.status !== "running" && turn.status !== "active");
        if (isAlreadySettled) {
          if (!lateOutcome) {
            throw new LoopdError("CONFLICT", `Turn ${turnId} is already settled (status=${turn.status})`, {
              turn_id: turnId, status: turn.status, existing_effect_id: turn.effect_id,
            });
          }
          // Terminal state is immutable: append turn.late_outcome without modifying turns row.
          const lateEvent = appendLedgerEvent(db, {
            goal_id: turn.goal_id, turn_id: turnId, kind: "turn.late_outcome",
            payload: {
              turn_id: turnId, effect_id: effectId, status, failure_class: failureClass ?? null,
              result: JSON.parse(resultJson) as Record<string, unknown>, original_status: turn.status,
              ...(worktreePath !== null ? { worktree_path: worktreePath } : {}),
            },
            digest: requestDigest, created_at_ms: now,
          });
          const lateResponse: TurnSettleResult = {
            turn: rowToTurn(turn), effect_id: effectId, request_digest: requestDigest,
            replayed: false, late_outcome_recorded: true, late_event_seq: lateEvent.seq,
          };
          storeIdempotencyReceipt(db, effectId, requestDigest, lateResponse, now, binding);
          return lateResponse;
        }

        assertFreshLedger(db, turn.goal_id, ifLedgerSeq);

        if (fencingToken !== undefined && turn.task_id !== null) {
          const taskRow = db.prepare("SELECT lease_fencing_token FROM tasks WHERE id = ?").get(turn.task_id) as
            | { lease_fencing_token: number | null } | undefined;
          if (!taskRow || taskRow.lease_fencing_token !== fencingToken) {
            throw new LoopdError("LEASE_EXPIRED", "LEASE_NOT_CURRENT", {
              reason: "LEASE_NOT_CURRENT", turn_id: turnId, task_id: turn.task_id, fencing_token: fencingToken,
              expected_fencing_token: taskRow?.lease_fencing_token ?? null,
            });
          }
          const leaseRow = db
            .prepare("SELECT owner, fencing_token, expires_at_ms FROM leases WHERE resource_key = ?")
            .get(`task:${turn.task_id}`) as { owner: string | null; fencing_token: number; expires_at_ms: number } | undefined;
          if (leaseRow && (leaseRow.owner === null || leaseRow.expires_at_ms <= now || leaseRow.fencing_token !== fencingToken)) {
            throw new LoopdError("LEASE_EXPIRED", "LEASE_NOT_CURRENT", {
              reason: "LEASE_NOT_CURRENT", turn_id: turnId, task_id: turn.task_id, fencing_token: fencingToken,
              current_fencing_token: leaseRow.fencing_token,
            });
          }
        }

        const runawayTriggered = isRunawayTriggered(turn.runaway_state_json);
        const madeProgress = explicitProgress !== undefined
          ? explicitProgress
          : runawayTriggered
            ? false
            : (status === "completed" || status === "handover");
        const failureClassVal = failureClass ?? null;
        const res = db
          .prepare(
            "UPDATE turns SET status = ?, effect_id = ?, failure_class = ?, progress_made = ?, result_json = ?, worktree_path = ?, settled_at_ms = ? WHERE id = ? AND settled_at_ms IS NULL",
          )
          .run(status, effectId, failureClassVal, madeProgress ? 1 : 0, resultJson, worktreePath, now, turnId);
        if (Number(res.changes) !== 1) throw new LoopdError("CONFLICT", `Concurrent settlement conflict on turn ${turnId}`, { turn_id: turnId });

        // Sec 5.2: Cooperative exit releases unused holds; outcome_unknown conservatively charges unresolved holds.
        const released = status === "outcome_unknown"
          ? settleUnknownTurnReservations(db, turn.id, now, failureClassVal ?? "outcome_unknown")
          : COOPERATIVE_RELEASE_ON_SETTLE.has(status)
            ? releaseTurnReservations(db, turn.id, now, `turn_${status}`)
            : { releasedCount: 0, releasedUnits: 0 };
        const circuitBreaker = recordTurnProgress(db, turn.goal_id, turn.id, madeProgress, now);

        appendLedgerEvent(db, {
          goal_id: turn.goal_id, turn_id: turnId, kind: "turn.settled",
          payload: {
            effect_id: effectId, status, failure_class: failureClassVal, progress_made: madeProgress,
            result: JSON.parse(resultJson) as Record<string, unknown>, request_digest: requestDigest,
            ...(worktreePath !== null ? { worktree_path: worktreePath } : {}),
          },
          digest: requestDigest, created_at_ms: now,
        });

        const settledTurn: TurnRecord = {
          id: turn.id, goal_id: turn.goal_id, task_id: turn.task_id, agent_id: turn.agent_id,
          status, effect_id: effectId, result: parseJsonObject(resultJson),
          started_at_ms: turn.started_at_ms, settled_at_ms: now,
          failure_class: failureClassVal, progress_made: madeProgress,
        };
        if (worktreePath !== null) settledTurn.worktree_path = worktreePath;
        const response: TurnSettleResult = {
          turn: settledTurn,
          effect_id: effectId, request_digest: requestDigest, replayed: false,
          released_reservations: { released_count: released.releasedCount, released_units: released.releasedUnits },
          circuit_breaker: circuitBreaker,
        };
        storeIdempotencyReceipt(db, effectId, requestDigest, response, now, binding);
        return response;
      });
    },

    "turn.recover": (params: Record<string, unknown>): { unsettled_turns: TurnRecord[] } => {
      const goalId = optionalString(params.goal_id, "goal_id");
      const agentId = optionalString(params.agent_id, "agent_id");
      const staleBeforeMs = optionalNonNegativeInt(params.stale_before_ms, "stale_before_ms");

      const unsettledTurns = storage.read((db) => {
        const where = ["settled_at_ms IS NULL", "status IN ('running', 'active')"];
        const args: Array<string | number> = [];
        if (goalId !== null) { where.push("goal_id = ?"); args.push(goalId); }
        if (agentId !== null) { where.push("agent_id = ?"); args.push(agentId); }
        if (staleBeforeMs !== undefined) { where.push("started_at_ms <= ?"); args.push(staleBeforeMs); }
        return (db.prepare(`SELECT * FROM turns WHERE ${where.join(" AND ")} ORDER BY started_at_ms ASC, id ASC`).all(...args) as unknown as TurnRow[])
          .map(rowToTurn);
      });
      return { unsettled_turns: unsettledTurns };
    },

    "turn.ledger": (params: Record<string, unknown>): { events: LedgerEventRecord[]; next_seq: number | null } => {
      const goalId = optionalString(params.goal_id, "goal_id");
      const turnId = optionalString(params.turn_id, "turn_id");
      const kind = optionalString(params.kind, "kind");
      const afterSeq = optionalNonNegativeInt(params.after_seq, "after_seq") ?? 0;
      const limit = Math.min(optionalPositiveInt(params.limit, "limit") ?? 1000, 10_000);

      const events = storage.read((db) => {
        const where = ["seq > ?"];
        const args: Array<string | number> = [afterSeq];
        if (goalId !== null) { where.push("goal_id = ?"); args.push(goalId); }
        if (turnId !== null) { where.push("turn_id = ?"); args.push(turnId); }
        if (kind !== null) { where.push("kind = ?"); args.push(kind); }
        return (
          db.prepare(`SELECT seq, goal_id, turn_id, kind, payload_json, digest, created_at_ms FROM ledger_events WHERE ${where.join(" AND ")} ORDER BY seq ASC LIMIT ?`)
            .all(...args, limit) as unknown as LedgerRow[]
        ).map(rowToEvent);
      });
      return { events, next_seq: events.length > 0 ? events[events.length - 1]!.seq : null };
    },

    "turn.watch": async (params: Record<string, unknown>): Promise<WatchResult> => {
      const goalId = optionalString(params.goal_id, "goal_id");
      const afterSeq = optionalNonNegativeInt(params.after_seq, "after_seq") ?? 0;
      const rawTimeout = optionalNonNegativeInt(params.timeout_ms, "timeout_ms");
      const timeoutMs = rawTimeout === undefined ? DEFAULT_WATCH_TIMEOUT_MS : Math.min(MAX_WATCH_TIMEOUT_MS, rawTimeout);
      const kinds = optionalStringArray(params.kinds, "kinds");
      const rawLimit = optionalPositiveInt(params.limit, "limit");
      const limit = rawLimit === undefined ? DEFAULT_WATCH_LIMIT : Math.min(MAX_WATCH_LIMIT, rawLimit);

      const where = ["seq > ?"];
      const args: Array<string | number> = [afterSeq];
      if (goalId !== null) { where.push("goal_id = ?"); args.push(goalId); }
      if (kinds.length > 0) { where.push(`kind IN (${kinds.map(() => "?").join(", ")})`); args.push(...kinds); }
      const sql = `SELECT seq, goal_id, turn_id, kind, payload_json, digest, created_at_ms FROM ledger_events WHERE ${where.join(" AND ")} ORDER BY seq ASC LIMIT ?`;
      const readLedgerSlice = (): LedgerEventRecord[] =>
        storage.read((db) => (db.prepare(sql).all(...args, limit) as unknown as LedgerRow[]).map(rowToEvent));

      return activeWatchHub.watch(
        { goal_id: goalId, after_seq: afterSeq, timeout_ms: timeoutMs, kinds: kinds.length > 0 ? kinds : undefined, limit },
        readLedgerSlice,
      );
    },
  };
}
