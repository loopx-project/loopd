import { randomUUID } from "node:crypto";

import {
  LoopdError, optionalNonNegativeInt, optionalObject,
  optionalPositiveInt, optionalString, requireNonEmptyString,
} from "./errors.ts";
import {
  appendLedgerEvent, canonicalJson, parseJsonObject,
  type Clock, type GoalRecord, type GoalStatus, type StorageBackend,
} from "./types.ts";
import { evaluateGoalGates } from "./verify.ts";

export const GOAL_STATUSES: readonly GoalStatus[] = [
  "draft", "active", "paused", "verifying", "completed", "failed", "canceled",
];

export const GOAL_TRANSITIONS: Readonly<Record<GoalStatus, readonly GoalStatus[]>> = {
  draft: ["active", "canceled"],
  active: ["paused", "verifying", "failed", "canceled"],
  paused: ["active", "canceled"],
  waiting_external: ["active", "waiting_human", "paused", "failed", "canceled"],
  waiting_human: ["active", "waiting_external", "paused", "failed", "canceled"],
  verifying: ["completed", "active", "failed", "canceled"],
  completed: [],
  failed: [],
  canceled: [],
};

interface GoalRow {
  id: string; title: string; spec_json: string; status: GoalStatus;
  version: number; created_at_ms: number; updated_at_ms: number;
}

function rowToGoal(row: GoalRow): GoalRecord {
  return {
    id: row.id, title: row.title, spec: parseJsonObject(row.spec_json), status: row.status,
    version: row.version, created_at_ms: row.created_at_ms, updated_at_ms: row.updated_at_ms,
  };
}

function parseGoalStatus(value: unknown, field: string): GoalStatus {
  const str = requireNonEmptyString(value, field);
  if (!GOAL_STATUSES.includes(str as GoalStatus)) {
    throw new LoopdError("INVALID_ARGUMENT", `${field} must be one of: ${GOAL_STATUSES.join(", ")}`, { field, value: str });
  }
  return str as GoalStatus;
}

export function createGoalHandlers(storage: StorageBackend, clock: Clock) {
  return {
    "goal.create": async (params: Record<string, unknown>): Promise<{ goal: GoalRecord }> => {
      const title = requireNonEmptyString(params.title, "title");
      const id = optionalString(params.id, "id") ?? `goal_${randomUUID()}`;
      const specJson = canonicalJson(optionalObject(params.spec, "spec"));
      const status = params.status === undefined || params.status === null ? "draft" : parseGoalStatus(params.status, "status");
      if (status !== "draft" && status !== "active") {
        throw new LoopdError("INVALID_ARGUMENT", `Initial goal status must be draft or active, got ${status}`, { status });
      }

      const goal = await storage.enqueueWrite((db) => {
        if (db.prepare("SELECT id FROM goals WHERE id = ?").get(id)) {
          throw new LoopdError("CONFLICT", `Goal already exists: ${id}`, { id });
        }
        const now = clock();
        db.prepare("INSERT INTO goals (id, title, spec_json, status, version, created_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, 1, ?, ?)")
          .run(id, title, specJson, status, now, now);
        appendLedgerEvent(db, {
          goal_id: id, turn_id: null, kind: "goal.created",
          payload: { title, status, version: 1 }, created_at_ms: now,
        });
        return { id, title, spec: parseJsonObject(specJson), status, version: 1, created_at_ms: now, updated_at_ms: now };
      });
      return { goal };
    },

    "goal.get": (params: Record<string, unknown>): { goal: GoalRecord } => {
      const id = requireNonEmptyString(params.id ?? params.goal_id, "id");
      const goal = storage.read((db) => {
        const row = db
          .prepare("SELECT id, title, spec_json, status, version, created_at_ms, updated_at_ms FROM goals WHERE id = ?")
          .get(id) as GoalRow | undefined;
        if (!row) throw new LoopdError("NOT_FOUND", `Goal not found: ${id}`, { id });
        return rowToGoal(row);
      });
      return { goal };
    },

    "goal.list": (params: Record<string, unknown>): { goals: GoalRecord[] } => {
      const status = params.status !== undefined && params.status !== null ? parseGoalStatus(params.status, "status") : null;
      const limit = optionalPositiveInt(params.limit, "limit") ?? 200;
      const offset = optionalNonNegativeInt(params.offset, "offset") ?? 0;

      const goals = storage.read((db) => {
        const rows = status !== null
          ? (db.prepare("SELECT id, title, spec_json, status, version, created_at_ms, updated_at_ms FROM goals WHERE status = ? ORDER BY created_at_ms ASC, id ASC LIMIT ? OFFSET ?").all(status, limit, offset) as unknown as GoalRow[])
          : (db.prepare("SELECT id, title, spec_json, status, version, created_at_ms, updated_at_ms FROM goals ORDER BY created_at_ms ASC, id ASC LIMIT ? OFFSET ?").all(limit, offset) as unknown as GoalRow[]);
        return rows.map(rowToGoal);
      });
      return { goals };
    },

    "goal.transition": async (params: Record<string, unknown>): Promise<{ goal: GoalRecord }> => {
      const id = requireNonEmptyString(params.id ?? params.goal_id, "id");
      const toStatus = parseGoalStatus(params.to_status ?? params.status, "to_status");
      const expectedVersion = optionalPositiveInt(params.expected_version, "expected_version");
      const reason = optionalString(params.reason, "reason");

      const goal = await storage.enqueueWrite((db) => {
        const row = db
          .prepare("SELECT id, title, spec_json, status, version, created_at_ms, updated_at_ms FROM goals WHERE id = ?")
          .get(id) as GoalRow | undefined;
        if (!row) throw new LoopdError("NOT_FOUND", `Goal not found: ${id}`, { id });
        if (expectedVersion !== undefined && row.version !== expectedVersion) {
          throw new LoopdError("CONFLICT", `Goal version mismatch for ${id}: expected ${expectedVersion}, actual ${row.version}`, {
            id, expected_version: expectedVersion, actual_version: row.version,
          });
        }
        if (!GOAL_TRANSITIONS[row.status].includes(toStatus)) {
          throw new LoopdError("CONFLICT", `Illegal goal transition from ${row.status} to ${toStatus}`, {
            id, from_status: row.status, to_status: toStatus,
          });
        }
        if (toStatus === "completed") {
          const evalResult = evaluateGoalGates(db, id);
          if (evalResult.required_total > 0 && !evalResult.passed) {
            throw new LoopdError("GATE_FAILED", `Cannot complete goal ${id}: required verifier gates have not passed`, {
              id, missing_gates: evalResult.missing_gates, failed_gates: evalResult.failed_gates,
            });
          }
        }
        const now = clock();
        const nextVersion = row.version + 1;
        const res = db
          .prepare("UPDATE goals SET status = ?, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?")
          .run(toStatus, nextVersion, now, id, row.version);
        if (Number(res.changes) !== 1) throw new LoopdError("CONFLICT", `Concurrent modification on goal ${id}`, { id });
        appendLedgerEvent(db, {
          goal_id: id, turn_id: null, kind: "goal.transitioned",
          payload: { from_status: row.status, to_status: toStatus, version: nextVersion, reason },
          created_at_ms: now,
        });
        return { ...rowToGoal(row), status: toStatus, version: nextVersion, updated_at_ms: now };
      });
      return { goal };
    },
  };
}
