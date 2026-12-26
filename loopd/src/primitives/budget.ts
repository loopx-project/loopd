import type { DatabaseSync } from "node:sqlite";

import { LoopdError, optionalObject, optionalString, requireNonEmptyString, requireNonNegativeInt } from "./errors.ts";
import {
  appendLedgerEvent, canonicalJson, checkIdempotencyReceipt, requireGoalExists,
  sha256Hex, storeIdempotencyReceipt,
  type BudgetEntryRecord, type BudgetStatusRecord, type Clock, type StorageBackend,
} from "./types.ts";

interface BudgetRow { goal_id: string; limit_units: number; spent_units: number; reserved_units: number; updated_at_ms: number; }
interface BudgetEntryRow {
  effect_id: string; goal_id: string; turn_id: string | null; todo_id: string | null; replan_id: string | null;
  effect_ref: string | null; units: number; kind: string; request_digest: string; voided: number; created_at_ms: number;
}

export interface BudgetSpendResult {
  entry: BudgetEntryRecord; budget: BudgetStatusRecord; request_digest: string; replayed: boolean;
}

function rowToBudget(row: BudgetRow): BudgetStatusRecord {
  return {
    goal_id: row.goal_id, limit_units: row.limit_units, spent_units: row.spent_units,
    reserved_units: row.reserved_units,
    remaining_units: Math.max(0, row.limit_units - row.spent_units - row.reserved_units),
    updated_at_ms: row.updated_at_ms,
  };
}

function rowToEntry(row: BudgetEntryRow): BudgetEntryRecord {
  return {
    effect_id: row.effect_id, effect_ref: row.effect_ref ?? row.effect_id,
    goal_id: row.goal_id, turn_id: row.turn_id, todo_id: row.todo_id, replan_id: row.replan_id,
    units: row.units, kind: row.kind, request_digest: row.request_digest,
    voided: row.voided === 1, created_at_ms: row.created_at_ms,
  };
}

function loadBudgetOrThrow(db: DatabaseSync, goalId: string): BudgetRow {
  const row = db
    .prepare("SELECT goal_id, limit_units, spent_units, reserved_units, updated_at_ms FROM budgets WHERE goal_id = ?")
    .get(goalId) as BudgetRow | undefined;
  if (!row) throw new LoopdError("NOT_FOUND", `Budget not configured for goal: ${goalId}`, { goal_id: goalId });
  return row;
}

export function createBudgetHandlers(storage: StorageBackend, clock: Clock) {
  return {
    "budget.configure": async (params: Record<string, unknown>): Promise<{ budget: BudgetStatusRecord }> => {
      const goalId = requireNonEmptyString(params.goal_id, "goal_id");
      const limitUnits = requireNonNegativeInt(params.limit_units, "limit_units");

      const budget = await storage.enqueueWrite((db) => {
        requireGoalExists(db, goalId);
        const now = clock();
        const existing = db
          .prepare("SELECT goal_id, limit_units, spent_units, reserved_units, updated_at_ms FROM budgets WHERE goal_id = ?")
          .get(goalId) as BudgetRow | undefined;

        if (existing) {
          if (limitUnits < existing.spent_units + existing.reserved_units) {
            throw new LoopdError("BUDGET_EXCEEDED", `Cannot set limit_units (${limitUnits}) below spent+reserved (${existing.spent_units + existing.reserved_units})`, {
              goal_id: goalId, limit_units: limitUnits, spent_units: existing.spent_units, reserved_units: existing.reserved_units,
            });
          }
          db.prepare("UPDATE budgets SET limit_units = ?, updated_at_ms = ? WHERE goal_id = ?").run(limitUnits, now, goalId);
          appendLedgerEvent(db, {
            goal_id: goalId, turn_id: null, kind: "budget.configured",
            payload: { limit_units: limitUnits, spent_units: existing.spent_units }, created_at_ms: now,
          });
          return rowToBudget({ ...existing, limit_units: limitUnits, updated_at_ms: now });
        }

        db.prepare("INSERT INTO budgets (goal_id, limit_units, spent_units, reserved_units, updated_at_ms) VALUES (?, ?, 0, 0, ?)")
          .run(goalId, limitUnits, now);
        appendLedgerEvent(db, {
          goal_id: goalId, turn_id: null, kind: "budget.configured",
          payload: { limit_units: limitUnits, spent_units: 0 }, created_at_ms: now,
        });
        return rowToBudget({ goal_id: goalId, limit_units: limitUnits, spent_units: 0, reserved_units: 0, updated_at_ms: now });
      });
      return { budget };
    },

    "budget.admit": (
      params: Record<string, unknown>,
    ): { admitted: boolean; requested_units: number; remaining_units: number; budget: BudgetStatusRecord } => {
      const goalId = requireNonEmptyString(params.goal_id, "goal_id");
      const units = requireNonNegativeInt(params.units, "units");
      const budget = storage.read((db) => rowToBudget(loadBudgetOrThrow(db, goalId)));
      return {
        admitted: budget.spent_units + budget.reserved_units + units <= budget.limit_units,
        requested_units: units,
        remaining_units: budget.remaining_units,
        budget,
      };
    },

    "budget.spend": async (params: Record<string, unknown>): Promise<BudgetSpendResult> => {
      const effectId = requireNonEmptyString(params.effect_id, "effect_id");
      const goalId = requireNonEmptyString(params.goal_id, "goal_id");
      const units = requireNonNegativeInt(params.units, "units");
      const turnId = optionalString(params.turn_id, "turn_id");
      const todoId = optionalString(params.todo_id, "todo_id");
      const replanId = optionalString(params.replan_id, "replan_id");
      const explicitEffectRef = optionalString(params.effect_ref, "effect_ref");
      const kind = optionalString(params.kind, "kind") ?? "spend";
      const metaRaw = params.meta ?? params.metadata;
      const meta = metaRaw !== undefined && metaRaw !== null ? optionalObject(metaRaw, "meta") : undefined;

      // INV-5 symmetry by construction: effect_ref ALWAYS equals effect_id for both todo_id and replan_id.
      if (explicitEffectRef !== null && explicitEffectRef !== effectId) {
        throw new LoopdError("INVALID_ARGUMENT", `effect_ref (${explicitEffectRef}) must match effect_id (${effectId})`, {
          effect_id: effectId, effect_ref: explicitEffectRef,
        });
      }
      const effectRef = effectId;

      const digestInput: Record<string, unknown> = {
        op: "budget.spend", goal_id: goalId, turn_id: turnId, todo_id: todoId,
        replan_id: replanId, effect_ref: effectRef, units, kind,
      };
      if (meta !== undefined) digestInput.meta = meta;
      const requestDigest = sha256Hex(canonicalJson(digestInput));

      return storage.enqueueWrite((db) => {
        const replayed = checkIdempotencyReceipt<BudgetSpendResult>(db, effectId, requestDigest);
        if (replayed) return replayed;

        const budgetRow = loadBudgetOrThrow(db, goalId);
        if (budgetRow.spent_units + budgetRow.reserved_units + units > budgetRow.limit_units) {
          throw new LoopdError("BUDGET_EXCEEDED", `Budget exceeded for goal ${goalId}: spent=${budgetRow.spent_units}, requested=${units}, limit=${budgetRow.limit_units}`, {
            goal_id: goalId, limit_units: budgetRow.limit_units, spent_units: budgetRow.spent_units,
            reserved_units: budgetRow.reserved_units, requested_units: units,
          });
        }

        const now = clock();
        const nextSpent = budgetRow.spent_units + units;
        db.prepare("UPDATE budgets SET spent_units = ?, updated_at_ms = ? WHERE goal_id = ?").run(nextSpent, now, goalId);
        db.prepare(
          "INSERT INTO budget_entries (effect_id, goal_id, turn_id, todo_id, replan_id, effect_ref, units, kind, request_digest, voided, created_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?)",
        ).run(effectId, goalId, turnId, todoId, replanId, effectRef, units, kind, requestDigest, now);

        appendLedgerEvent(db, {
          goal_id: goalId, turn_id: turnId, kind: "budget.spent",
          payload: {
            effect_id: effectId, effect_ref: effectRef, todo_id: todoId, replan_id: replanId,
            units, kind, spent_units: nextSpent, limit_units: budgetRow.limit_units, request_digest: requestDigest,
          },
          digest: requestDigest, created_at_ms: now,
        });

        const response: BudgetSpendResult = {
          entry: {
            effect_id: effectId, effect_ref: effectRef, goal_id: goalId, turn_id: turnId,
            todo_id: todoId, replan_id: replanId, units, kind,
            request_digest: requestDigest, voided: false, created_at_ms: now,
          },
          budget: rowToBudget({ ...budgetRow, spent_units: nextSpent, updated_at_ms: now }),
          request_digest: requestDigest,
          replayed: false,
        };
        storeIdempotencyReceipt(db, effectId, requestDigest, response, now);
        return response;
      });
    },

    "budget.void": async (params: Record<string, unknown>): Promise<{ entry: BudgetEntryRecord; budget: BudgetStatusRecord; voided: true }> => {
      const effectId = requireNonEmptyString(params.effect_id, "effect_id");
      const reason = optionalString(params.reason, "reason");

      return storage.enqueueWrite((db) => {
        const entryRow = db
          .prepare("SELECT effect_id, goal_id, turn_id, todo_id, replan_id, effect_ref, units, kind, request_digest, voided, created_at_ms FROM budget_entries WHERE effect_id = ?")
          .get(effectId) as BudgetEntryRow | undefined;
        if (!entryRow) throw new LoopdError("NOT_FOUND", `Budget entry not found: ${effectId}`, { effect_id: effectId });

        // Atomic single-refund CAS: flips voided 0 -> 1 once only.
        const voidUpdate = db.prepare("UPDATE budget_entries SET voided = 1 WHERE effect_id = ? AND voided = 0").run(effectId);
        if (Number(voidUpdate.changes) !== 1) {
          throw new LoopdError("CONFLICT", `Budget entry ${effectId} is already voided`, { effect_id: effectId });
        }

        const budgetRow = loadBudgetOrThrow(db, entryRow.goal_id);
        const now = clock();
        const nextSpent = Math.max(0, budgetRow.spent_units - entryRow.units);
        db.prepare("UPDATE budgets SET spent_units = ?, updated_at_ms = ? WHERE goal_id = ?").run(nextSpent, now, entryRow.goal_id);

        appendLedgerEvent(db, {
          goal_id: entryRow.goal_id, turn_id: entryRow.turn_id, kind: "budget.voided",
          payload: { effect_id: effectId, effect_ref: entryRow.effect_ref ?? effectId, refunded_units: entryRow.units, spent_units: nextSpent, reason },
          created_at_ms: now,
        });

        return {
          entry: rowToEntry({ ...entryRow, voided: 1 }),
          budget: rowToBudget({ ...budgetRow, spent_units: nextSpent, updated_at_ms: now }),
          voided: true,
        };
      });
    },

    "budget.status": (params: Record<string, unknown>): { budget: BudgetStatusRecord } => {
      const goalId = requireNonEmptyString(params.goal_id, "goal_id");
      return { budget: storage.read((db) => rowToBudget(loadBudgetOrThrow(db, goalId))) };
    },

    "budget.release": async (
      _params: Record<string, unknown>,
    ): Promise<{ released_count: number; released_units: number; budget: BudgetStatusRecord | null }> => {
      throw new LoopdError("INTERNAL_ERROR", "budget.release not yet implemented in Wave 1");
    },
  };
}
