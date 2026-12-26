import { randomUUID } from "node:crypto";

import {
  LoopdError, optionalNonNegativeInt, optionalObject,
  optionalPositiveInt, optionalString, requireNonEmptyString,
} from "./errors.ts";
import {
  appendLedgerEvent, canonicalJson, checkIdempotencyReceipt, parseJsonObject,
  requireGoalExists, sha256Hex, storeIdempotencyReceipt,
  type Clock, type LedgerEventRecord, type StorageBackend, type TurnRecord, type TurnStatus,
  type WatchHub, type WatchResult,
} from "./types.ts";

const SETTLED_TURN_STATUSES: readonly TurnStatus[] = ["completed", "failed", "canceled", "settled", "aborted"];

interface TurnRow {
  id: string; goal_id: string; task_id: string | null; agent_id: string; status: TurnStatus;
  effect_id: string | null; result_json: string | null; started_at_ms: number; settled_at_ms: number | null;
}
interface LedgerRow {
  seq: number; goal_id: string; turn_id: string | null; kind: string;
  payload_json: string; digest: string; created_at_ms: number;
}

export interface TurnSettleResult {
  turn: TurnRecord; effect_id: string; request_digest: string; replayed: boolean;
}

function rowToTurn(row: TurnRow): TurnRecord {
  return {
    id: row.id, goal_id: row.goal_id, task_id: row.task_id, agent_id: row.agent_id,
    status: row.status, effect_id: row.effect_id,
    result: row.result_json !== null ? parseJsonObject(row.result_json) : null,
    started_at_ms: row.started_at_ms, settled_at_ms: row.settled_at_ms,
  };
}

function rowToEvent(row: LedgerRow): LedgerEventRecord {
  return {
    seq: row.seq, goal_id: row.goal_id, turn_id: row.turn_id, kind: row.kind,
    payload: parseJsonObject(row.payload_json), digest: row.digest, created_at_ms: row.created_at_ms,
  };
}

export function createTurnHandlers(storage: StorageBackend, clock: Clock, _watchHub?: WatchHub) {
  return {
    "turn.begin": async (params: Record<string, unknown>): Promise<{ turn: TurnRecord }> => {
      const goalId = requireNonEmptyString(params.goal_id, "goal_id");
      const agentId = requireNonEmptyString(params.agent_id, "agent_id");
      const taskId = optionalString(params.task_id, "task_id");
      const id = optionalString(params.id, "id") ?? `turn_${randomUUID()}`;

      const turn = await storage.enqueueWrite((db) => {
        requireGoalExists(db, goalId);
        if (taskId !== null) {
          const taskRow = db.prepare("SELECT id, goal_id FROM tasks WHERE id = ?").get(taskId) as
            | { id: string; goal_id: string } | undefined;
          if (!taskRow) throw new LoopdError("NOT_FOUND", `Task not found: ${taskId}`, { task_id: taskId });
          if (taskRow.goal_id !== goalId) {
            throw new LoopdError("INVALID_ARGUMENT", `Task ${taskId} belongs to goal ${taskRow.goal_id}, not ${goalId}`, { task_id: taskId });
          }
        }
        if (db.prepare("SELECT id FROM turns WHERE id = ?").get(id)) {
          throw new LoopdError("CONFLICT", `Turn already exists: ${id}`, { id });
        }

        const now = clock();
        db.prepare(
          "INSERT INTO turns (id, goal_id, task_id, agent_id, status, effect_id, result_json, started_at_ms, settled_at_ms) VALUES (?, ?, ?, ?, 'running', NULL, NULL, ?, NULL)",
        ).run(id, goalId, taskId, agentId, now);
        appendLedgerEvent(db, {
          goal_id: goalId, turn_id: id, kind: "turn.began",
          payload: { task_id: taskId, agent_id: agentId }, created_at_ms: now,
        });
        return { id, goal_id: goalId, task_id: taskId, agent_id: agentId, status: "running" as TurnStatus, effect_id: null, result: null, started_at_ms: now, settled_at_ms: null };
      });
      return { turn };
    },

    "turn.record_event": async (params: Record<string, unknown>): Promise<{ event: LedgerEventRecord }> => {
      const explicitGoalId = optionalString(params.goal_id, "goal_id");
      const turnId = optionalString(params.turn_id, "turn_id");
      const kind = requireNonEmptyString(params.kind, "kind");
      const payload = optionalObject(params.payload, "payload");
      if (explicitGoalId === null && turnId === null) {
        throw new LoopdError("INVALID_ARGUMENT", "goal_id or turn_id must be provided", { field: "goal_id" });
      }

      const event = await storage.enqueueWrite((db) => {
        let resolvedGoalId = explicitGoalId;
        if (turnId !== null) {
          const turn = db.prepare("SELECT id, goal_id, status, settled_at_ms FROM turns WHERE id = ?").get(turnId) as
            | { id: string; goal_id: string; status: TurnStatus; settled_at_ms: number | null } | undefined;
          if (!turn) throw new LoopdError("NOT_FOUND", `Turn not found: ${turnId}`, { turn_id: turnId });
          if (resolvedGoalId !== null && resolvedGoalId !== turn.goal_id) {
            throw new LoopdError("INVALID_ARGUMENT", `goal_id ${resolvedGoalId} does not match turn goal_id ${turn.goal_id}`, { turn_id: turnId });
          }
          if (turn.settled_at_ms !== null || (turn.status !== "running" && turn.status !== "active")) {
            throw new LoopdError("CONFLICT", `Cannot record event on settled turn ${turnId}`, { turn_id: turnId, status: turn.status });
          }
          resolvedGoalId = turn.goal_id;
        } else {
          requireGoalExists(db, resolvedGoalId!);
        }
        return appendLedgerEvent(db, { goal_id: resolvedGoalId!, turn_id: turnId, kind, payload, created_at_ms: clock() });
      });
      return { event };
    },

    "turn.settle": async (params: Record<string, unknown>): Promise<TurnSettleResult> => {
      const turnId = requireNonEmptyString(params.turn_id ?? params.id, "turn_id");
      const effectId = requireNonEmptyString(params.effect_id, "effect_id");
      const statusRaw = params.status === undefined || params.status === null ? "completed" : requireNonEmptyString(params.status, "status");
      if (!SETTLED_TURN_STATUSES.includes(statusRaw as TurnStatus)) {
        throw new LoopdError("INVALID_ARGUMENT", `status must be one of: ${SETTLED_TURN_STATUSES.join(", ")}`, { field: "status", value: statusRaw });
      }
      const status = statusRaw as TurnStatus;
      const result = optionalObject(params.result, "result");
      const requestDigest = sha256Hex(canonicalJson({ op: "turn.settle", turn_id: turnId, status, result }));
      const resultJson = canonicalJson(result);

      return storage.enqueueWrite((db) => {
        const replayed = checkIdempotencyReceipt<TurnSettleResult>(db, effectId, requestDigest);
        if (replayed) return replayed;

        const turn = db.prepare("SELECT * FROM turns WHERE id = ?").get(turnId) as unknown as TurnRow | undefined;
        if (!turn) throw new LoopdError("NOT_FOUND", `Turn not found: ${turnId}`, { turn_id: turnId });
        if (turn.settled_at_ms !== null || (turn.status !== "running" && turn.status !== "active")) {
          throw new LoopdError("CONFLICT", `Turn ${turnId} is already settled (status=${turn.status})`, {
            turn_id: turnId, status: turn.status, existing_effect_id: turn.effect_id,
          });
        }

        const now = clock();
        const res = db
          .prepare("UPDATE turns SET status = ?, effect_id = ?, result_json = ?, settled_at_ms = ? WHERE id = ? AND settled_at_ms IS NULL")
          .run(status, effectId, resultJson, now, turnId);
        if (Number(res.changes) !== 1) throw new LoopdError("CONFLICT", `Concurrent settlement conflict on turn ${turnId}`, { turn_id: turnId });

        appendLedgerEvent(db, {
          goal_id: turn.goal_id, turn_id: turnId, kind: "turn.settled",
          payload: { effect_id: effectId, status, result: JSON.parse(resultJson) as Record<string, unknown>, request_digest: requestDigest },
          digest: requestDigest, created_at_ms: now,
        });

        const response: TurnSettleResult = {
          turn: {
            id: turn.id, goal_id: turn.goal_id, task_id: turn.task_id, agent_id: turn.agent_id,
            status, effect_id: effectId, result: parseJsonObject(resultJson),
            started_at_ms: turn.started_at_ms, settled_at_ms: now,
          },
          effect_id: effectId,
          request_digest: requestDigest,
          replayed: false,
        };
        storeIdempotencyReceipt(db, effectId, requestDigest, response, now);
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

    "turn.watch": async (_params: Record<string, unknown>): Promise<WatchResult> => {
      throw new LoopdError("INTERNAL_ERROR", "turn.watch not yet implemented in Wave 1");
    },
  };
}
