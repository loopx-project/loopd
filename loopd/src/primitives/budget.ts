import type { DatabaseSync } from "node:sqlite";

import { assertPersistedOwnership } from "./auth.ts";
import {
  LoopdError, optionalBoolean, optionalNonNegativeInt, optionalObject, optionalPositiveInt,
  optionalString, requireNonEmptyString, requireNonNegativeInt,
} from "./errors.ts";
import { assertFreshLedger, assertTaskLeaseCurrentInTx, releaseTurnReservations } from "./tx_helpers.ts";
import {
  TRUSTED_LOCAL_CTX, appendLedgerEvent, canonicalJson, checkIdempotencyReceipt, prepareCached,
  receiptBindingFromCtx, requireGoalExists, sha256Hex, storeIdempotencyReceipt,
  type BudgetEntryRecord, type BudgetReservationRecord, type BudgetReservationStatus,
  type BudgetStatusRecord, type Clock, type RpcExecContext, type StorageBackend,
} from "./types.ts";

interface BudgetRow {
  goal_id: string; limit_units: number; spent_units: number; reserved_units: number; updated_at_ms: number;
}
interface BudgetEntryRow {
  effect_id: string; goal_id: string; turn_id: string | null; todo_id: string | null; replan_id: string | null;
  effect_ref: string | null; units: number; kind: string; request_digest: string; voided: number; created_at_ms: number;
}
interface BudgetReservationRow {
  effect_id: string; goal_id: string; turn_id: string | null; units: number;
  status: BudgetReservationStatus; request_digest: string; created_at_ms: number; resolved_at_ms: number | null;
}

export interface BudgetAdmitReadResult {
  admitted: boolean; requested_units: number; remaining_units: number; budget: BudgetStatusRecord;
}
export interface BudgetAdmitReserveResult extends BudgetAdmitReadResult {
  admitted: true; reserved: true; reservation: BudgetReservationRecord;
  effect_id: string; request_digest: string; replayed: boolean;
}
export type BudgetAdmitResult = BudgetAdmitReadResult | BudgetAdmitReserveResult;
export interface BudgetSpendResult {
  entry: BudgetEntryRecord; budget: BudgetStatusRecord; settled_reserved_units: number;
  request_digest: string; replayed: boolean;
}
export interface BudgetReleaseResult {
  released_count: number; released_units: number; already_released?: boolean;
  budget: BudgetStatusRecord | null;
}

const SELECT_BUDGET_SQL = "SELECT goal_id, limit_units, spent_units, reserved_units, updated_at_ms FROM budgets WHERE goal_id = ?";

function rowToBudget(row: BudgetRow): BudgetStatusRecord {
  return {
    goal_id: row.goal_id, limit_units: row.limit_units, spent_units: row.spent_units,
    reserved_units: row.reserved_units,
    remaining_units: Math.max(0, row.limit_units - row.spent_units - row.reserved_units),
    overrun_units: Math.max(0, row.spent_units - row.limit_units),
    over_budget: row.spent_units > row.limit_units,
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
  const row = prepareCached(db, SELECT_BUDGET_SQL).get(goalId) as BudgetRow | undefined;
  if (!row) throw new LoopdError("NOT_FOUND", `Budget not configured for goal: ${goalId}`, { goal_id: goalId });
  return row;
}

function assertWithinBudget(row: BudgetRow, effectiveReserved: number, units: number, settledReserved?: number): void {
  if (units <= row.limit_units - row.spent_units - effectiveReserved) return;
  const details: Record<string, unknown> = {
    goal_id: row.goal_id, limit_units: row.limit_units, spent_units: row.spent_units,
    reserved_units: row.reserved_units, requested_units: units,
  };
  if (settledReserved !== undefined) details.settled_reserved_units = settledReserved;
  throw new LoopdError(
    "BUDGET_EXCEEDED",
    `Budget exceeded for goal ${row.goal_id}: spent=${row.spent_units}, reserved=${effectiveReserved}, requested=${units}, limit=${row.limit_units}`,
    details,
  );
}

function assertTurnOwnershipIfEnforced(db: DatabaseSync, ctx: RpcExecContext, turnId: string | null): void {
  if (ctx.authMode !== "enforce" || turnId === null) return;
  const tRow = prepareCached(db, "SELECT agent_id FROM turns WHERE id = ?").get(turnId) as { agent_id: string } | undefined;
  assertPersistedOwnership(ctx, tRow?.agent_id ?? null, `turn:${turnId}`);
}

export function createBudgetHandlers(storage: StorageBackend, clock: Clock) {
  return {
    "budget.configure": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): Promise<{ budget: BudgetStatusRecord }> => {
      const goalId = requireNonEmptyString(params.goal_id, "goal_id");
      const limitUnits = requireNonNegativeInt(params.limit_units, "limit_units");

      const budget = await storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        requireGoalExists(db, goalId);
        const now = clock();
        const existing = db.prepare(SELECT_BUDGET_SQL).get(goalId) as BudgetRow | undefined;

        if (existing) {
          if (limitUnits < existing.spent_units + existing.reserved_units) {
            throw new LoopdError("BUDGET_EXCEEDED", `Cannot set limit_units (${limitUnits}) below spent+reserved (${existing.spent_units + existing.reserved_units})`, {
              goal_id: goalId, limit_units: limitUnits, spent_units: existing.spent_units, reserved_units: existing.reserved_units,
            });
          }
          db.prepare("UPDATE budgets SET limit_units = ?, updated_at_ms = ? WHERE goal_id = ?").run(limitUnits, now, goalId);
          appendLedgerEvent(db, {
            goal_id: goalId, turn_id: null, kind: "budget.configured",
            payload: { limit_units: limitUnits, spent_units: existing.spent_units, reserved_units: existing.reserved_units },
            created_at_ms: now,
          });
          return rowToBudget({ ...existing, limit_units: limitUnits, updated_at_ms: now });
        }

        db.prepare("INSERT INTO budgets (goal_id, limit_units, spent_units, reserved_units, updated_at_ms) VALUES (?, ?, 0, 0, ?)").run(goalId, limitUnits, now);
        appendLedgerEvent(db, {
          goal_id: goalId, turn_id: null, kind: "budget.configured",
          payload: { limit_units: limitUnits, spent_units: 0, reserved_units: 0 }, created_at_ms: now,
        });
        return rowToBudget({ goal_id: goalId, limit_units: limitUnits, spent_units: 0, reserved_units: 0, updated_at_ms: now });
      });
      return { budget };
    },

    "budget.admit": (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): BudgetAdmitResult | Promise<BudgetAdmitReserveResult> => {
      const goalId = requireNonEmptyString(params.goal_id, "goal_id");
      const units = requireNonNegativeInt(params.units, "units");
      const reserve = optionalBoolean(params.reserve, "reserve", false);

      if (!reserve) {
        const budget = storage.read((db) => rowToBudget(loadBudgetOrThrow(db, goalId)));
        return {
          admitted: units <= budget.limit_units - budget.spent_units - budget.reserved_units,
          requested_units: units, remaining_units: budget.remaining_units, budget,
        };
      }

      const effectId = requireNonEmptyString(params.effect_id, "effect_id");
      const turnId = optionalString(params.turn_id, "turn_id");
      const fencingToken = optionalPositiveInt(params.fencing_token ?? params.lease_fencing_token, "fencing_token");
      const ifLedgerSeq = optionalNonNegativeInt(params.if_ledger_seq, "if_ledger_seq");
      const requestDigest = sha256Hex(canonicalJson({
        op: "budget.admit", goal_id: goalId, turn_id: turnId, units, reserve: true,
        ...(fencingToken !== undefined ? { fencing_token: fencingToken } : {}),
      }));
      const binding = receiptBindingFromCtx("budget.admit", ctx);

      return storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        // Sec 5.6 strict order: 1) receipt lookup, 2) turn exists, 3) goal matches, 4) turn running, 5) ownership & fence, 6) ledger & budget cap, 7) mutate.
        const replayed = checkIdempotencyReceipt<BudgetAdmitReserveResult>(db, effectId, requestDigest, binding);
        if (replayed) return replayed;

        const now = clock();
        if (turnId !== null) {
          const turnRow = prepareCached(
            db,
            "SELECT id, goal_id, task_id, agent_id, status, settled_at_ms FROM turns WHERE id = ?",
          ).get(turnId) as
            | { id: string; goal_id: string; task_id: string | null; agent_id: string; status: string; settled_at_ms: number | null }
            | undefined;
          if (!turnRow) {
            throw new LoopdError("CONFLICT", "TURN_NOT_FOUND", { reason: "TURN_NOT_FOUND", turn_id: turnId });
          }
          if (turnRow.goal_id !== goalId) {
            throw new LoopdError("CONFLICT", "TURN_GOAL_MISMATCH", {
              reason: "TURN_GOAL_MISMATCH", turn_id: turnId, goal_id: goalId, turn_goal_id: turnRow.goal_id,
            });
          }
          if (turnRow.settled_at_ms !== null || turnRow.status !== "running") {
            throw new LoopdError("CONFLICT", "TURN_NOT_RUNNING", {
              reason: "TURN_NOT_RUNNING", turn_id: turnId, status: turnRow.status,
            });
          }
          assertPersistedOwnership(ctx, turnRow.agent_id, `turn:${turnId}`);
          if (turnRow.task_id !== null) {
            assertTaskLeaseCurrentInTx(db, turnRow.task_id, now, fencingToken, { turn_id: turnId });
          }
        }

        assertFreshLedger(db, goalId, ifLedgerSeq);
        const budgetRow = loadBudgetOrThrow(db, goalId);
        assertWithinBudget(budgetRow, budgetRow.reserved_units, units);

        const nextReserved = budgetRow.reserved_units + units;
        prepareCached(db, "INSERT INTO budget_reservations (effect_id, goal_id, turn_id, units, status, request_digest, created_at_ms, resolved_at_ms) VALUES (?, ?, ?, ?, 'active', ?, ?, NULL)")
          .run(effectId, goalId, turnId, units, requestDigest, now);
        prepareCached(db, "UPDATE budgets SET reserved_units = ?, updated_at_ms = ? WHERE goal_id = ?").run(nextReserved, now, goalId);

        appendLedgerEvent(db, {
          goal_id: goalId, turn_id: turnId, kind: "budget.reserved",
          payload: {
            effect_id: effectId, turn_id: turnId, units, reserved_units: nextReserved,
            spent_units: budgetRow.spent_units, limit_units: budgetRow.limit_units, request_digest: requestDigest,
          },
          digest: requestDigest, created_at_ms: now,
        });

        const budget = rowToBudget({ ...budgetRow, reserved_units: nextReserved, updated_at_ms: now });
        const reservation: BudgetReservationRecord = {
          effect_id: effectId, goal_id: goalId, turn_id: turnId, units,
          status: "active", request_digest: requestDigest, created_at_ms: now, resolved_at_ms: null,
        };
        const response: BudgetAdmitReserveResult = {
          admitted: true, reserved: true, requested_units: units, remaining_units: budget.remaining_units,
          reservation, budget, effect_id: effectId, request_digest: requestDigest, replayed: false,
        };
        storeIdempotencyReceipt(db, effectId, requestDigest, response, now, binding);
        return response;
      });
    },

    "budget.spend": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): Promise<BudgetSpendResult> => {
      const effectId = requireNonEmptyString(params.effect_id, "effect_id");
      const goalId = requireNonEmptyString(params.goal_id, "goal_id");
      const units = requireNonNegativeInt(params.units, "units");
      const turnId = optionalString(params.turn_id, "turn_id");
      const todoId = optionalString(params.todo_id, "todo_id");
      const replanId = optionalString(params.replan_id, "replan_id");
      const explicitEffectRef = optionalString(params.effect_ref, "effect_ref");
      const reservationEffectId = optionalString(params.reservation_effect_id, "reservation_effect_id");
      const kind = optionalString(params.kind, "kind") ?? "spend";
      const allowOverrun = optionalBoolean(params.allow_overrun, "allow_overrun", false);
      const metaRaw = params.meta ?? params.metadata;
      const meta = metaRaw !== undefined && metaRaw !== null ? optionalObject(metaRaw, "meta") : undefined;

      // INV-5 symmetry by construction: effect_ref ALWAYS equals effect_id for both todo_id and replan_id.
      if (explicitEffectRef !== null && explicitEffectRef !== effectId) {
        throw new LoopdError("INVALID_ARGUMENT", `effect_ref (${explicitEffectRef}) must match effect_id (${effectId})`, { effect_id: effectId, effect_ref: explicitEffectRef });
      }
      const effectRef = effectId;
      const digestInput: Record<string, unknown> = {
        op: "budget.spend", goal_id: goalId, turn_id: turnId, todo_id: todoId,
        replan_id: replanId, effect_ref: effectRef, units, kind,
      };
      if (allowOverrun) digestInput.allow_overrun = true;
      if (meta !== undefined) digestInput.meta = meta;
      if (reservationEffectId !== null) digestInput.reservation_effect_id = reservationEffectId;
      const requestDigest = sha256Hex(canonicalJson(digestInput));
      const binding = receiptBindingFromCtx("budget.spend", ctx);

      return storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        const replayed = checkIdempotencyReceipt<BudgetSpendResult>(db, effectId, requestDigest, binding);
        if (replayed) return replayed;

        assertTurnOwnershipIfEnforced(db, ctx, turnId);
        const budgetRow = loadBudgetOrThrow(db, goalId);
        let resUnits = 0;
        let settleMode: "none" | "by_effect" | "by_turn" = "none";

        if (reservationEffectId !== null) {
          const resRow = prepareCached(db, "SELECT effect_id, goal_id, turn_id, units, status FROM budget_reservations WHERE effect_id = ?")
            .get(reservationEffectId) as { effect_id: string; goal_id: string; turn_id: string | null; units: number; status: BudgetReservationStatus } | undefined;
          if (!resRow) throw new LoopdError("NOT_FOUND", `Budget reservation not found: ${reservationEffectId}`, { reservation_effect_id: reservationEffectId });
          assertTurnOwnershipIfEnforced(db, ctx, resRow.turn_id);
          if (allowOverrun && ctx.authMode === "enforce" && resRow.turn_id === null) {
            assertPersistedOwnership(ctx, null, `budget_reservation:${reservationEffectId}`);
          }
          if (resRow.goal_id !== goalId || resRow.status !== "active") {
            throw new LoopdError("CONFLICT", `Budget reservation ${reservationEffectId} cannot be settled for goal ${goalId} (status=${resRow.status})`, {
              reservation_effect_id: reservationEffectId, goal_id: goalId, reservation_goal_id: resRow.goal_id, status: resRow.status,
            });
          }
          if (allowOverrun && turnId !== null && resRow.turn_id !== turnId) {
            throw new LoopdError("CONFLICT", `Budget reservation ${reservationEffectId} belongs to turn ${resRow.turn_id ?? "none"}, not ${turnId}`, {
              reason: "RESERVATION_TURN_MISMATCH", reservation_effect_id: reservationEffectId, turn_id: turnId, reservation_turn_id: resRow.turn_id,
            });
          }
          resUnits = resRow.units;
          settleMode = "by_effect";
        } else if (turnId !== null && (allowOverrun || budgetRow.reserved_units > 0)) {
          const activeRows = prepareCached(db, "SELECT units FROM budget_reservations WHERE goal_id = ? AND turn_id = ? AND status = 'active'")
            .all(goalId, turnId) as unknown as Array<{ units: number }>;
          for (const row of activeRows) resUnits += row.units;
          if (activeRows.length > 0) settleMode = "by_turn";
        }

        // CRITICAL NO DOUBLE-COUNT CHECK: subtract reservations being settled before checking cap or overflow.
        const effectiveReserved = Math.max(0, budgetRow.reserved_units - resUnits);
        if (allowOverrun) {
          if (settleMode === "none") {
            throw new LoopdError("CONFLICT", "ACTIVE_RESERVATION_REQUIRED", {
              reason: "ACTIVE_RESERVATION_REQUIRED", goal_id: goalId, turn_id: turnId,
            });
          }
          if (units > Number.MAX_SAFE_INTEGER - budgetRow.spent_units - effectiveReserved) {
            throw new LoopdError("INVALID_ARGUMENT", "Budget total exceeds safe integer range", {
              field: "units", reason: "BUDGET_UNITS_OVERFLOW",
            });
          }
        } else {
          assertWithinBudget(budgetRow, effectiveReserved, units, resUnits);
        }

        const now = clock();
        if (settleMode === "by_effect") {
          const upd = prepareCached(db, "UPDATE budget_reservations SET status = 'settled', resolved_at_ms = ? WHERE effect_id = ? AND status = 'active'").run(now, reservationEffectId);
          if (Number(upd.changes) !== 1) throw new LoopdError("CONFLICT", `Concurrent settlement conflict on reservation ${reservationEffectId}`, { reservation_effect_id: reservationEffectId });
        } else if (settleMode === "by_turn") {
          prepareCached(db, "UPDATE budget_reservations SET status = 'settled', resolved_at_ms = ? WHERE goal_id = ? AND turn_id = ? AND status = 'active'").run(now, goalId, turnId);
        }

        const nextSpent = budgetRow.spent_units + units;
        prepareCached(db, "UPDATE budgets SET spent_units = spent_units + ?, reserved_units = MAX(0, reserved_units - ?), updated_at_ms = ? WHERE goal_id = ?").run(units, resUnits, now, goalId);
        prepareCached(db, "INSERT INTO budget_entries (effect_id, goal_id, turn_id, todo_id, replan_id, effect_ref, units, kind, request_digest, voided, created_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?)")
          .run(effectId, goalId, turnId, todoId, replanId, effectRef, units, kind, requestDigest, now);

        const budget = rowToBudget({ ...budgetRow, spent_units: nextSpent, reserved_units: effectiveReserved, updated_at_ms: now });
        appendLedgerEvent(db, {
          goal_id: goalId, turn_id: turnId, kind: "budget.spent",
          payload: {
            effect_id: effectId, effect_ref: effectRef, todo_id: todoId, replan_id: replanId,
            units, kind, spent_units: nextSpent, reserved_units: effectiveReserved,
            settled_reserved_units: resUnits, limit_units: budgetRow.limit_units,
            allow_overrun: allowOverrun, overrun_units: budget.overrun_units, over_budget: budget.over_budget,
            request_digest: requestDigest,
          },
          digest: requestDigest, created_at_ms: now,
        });

        const response: BudgetSpendResult = {
          entry: {
            effect_id: effectId, effect_ref: effectRef, goal_id: goalId, turn_id: turnId,
            todo_id: todoId, replan_id: replanId, units, kind, request_digest: requestDigest, voided: false, created_at_ms: now,
          },
          budget, settled_reserved_units: resUnits, request_digest: requestDigest, replayed: false,
        };
        storeIdempotencyReceipt(db, effectId, requestDigest, response, now, binding);
        return response;
      });
    },

    "budget.void": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): Promise<{ entry: BudgetEntryRecord; budget: BudgetStatusRecord; voided: true }> => {
      const effectId = requireNonEmptyString(params.effect_id, "effect_id");
      const reason = optionalString(params.reason, "reason");

      return storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        const entryRow = db
          .prepare("SELECT effect_id, goal_id, turn_id, todo_id, replan_id, effect_ref, units, kind, request_digest, voided, created_at_ms FROM budget_entries WHERE effect_id = ?")
          .get(effectId) as BudgetEntryRow | undefined;
        if (!entryRow) throw new LoopdError("NOT_FOUND", `Budget entry not found: ${effectId}`, { effect_id: effectId });

        const voidUpdate = db.prepare("UPDATE budget_entries SET voided = 1 WHERE effect_id = ? AND voided = 0").run(effectId);
        if (Number(voidUpdate.changes) !== 1) throw new LoopdError("CONFLICT", `Budget entry ${effectId} is already voided`, { effect_id: effectId });

        const budgetRow = loadBudgetOrThrow(db, entryRow.goal_id);
        const now = clock();
        const nextSpent = Math.max(0, budgetRow.spent_units - entryRow.units);
        db.prepare("UPDATE budgets SET spent_units = ?, updated_at_ms = ? WHERE goal_id = ?").run(nextSpent, now, entryRow.goal_id);

        appendLedgerEvent(db, {
          goal_id: entryRow.goal_id, turn_id: entryRow.turn_id, kind: "budget.voided",
          payload: { effect_id: effectId, effect_ref: entryRow.effect_ref ?? effectId, refunded_units: entryRow.units, spent_units: nextSpent, reason },
          created_at_ms: now,
        });
        return { entry: rowToEntry({ ...entryRow, voided: 1 }), budget: rowToBudget({ ...budgetRow, spent_units: nextSpent, updated_at_ms: now }), voided: true };
      });
    },

    "budget.status": (params: Record<string, unknown>): { budget: BudgetStatusRecord } => {
      const goalId = requireNonEmptyString(params.goal_id, "goal_id");
      return { budget: storage.read((db) => rowToBudget(loadBudgetOrThrow(db, goalId))) };
    },

    "budget.release": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): Promise<BudgetReleaseResult> => {
      const effectId = optionalString(params.effect_id, "effect_id");
      const turnId = optionalString(params.turn_id, "turn_id");
      const reason = optionalString(params.reason, "reason") ?? "manual_release";
      if (effectId === null && turnId === null) {
        throw new LoopdError("INVALID_ARGUMENT", "effect_id or turn_id must be provided", { field: "effect_id" });
      }

      return storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        const now = clock();
        if (effectId !== null) {
          const row = db
            .prepare("SELECT effect_id, goal_id, turn_id, units, status, request_digest, created_at_ms, resolved_at_ms FROM budget_reservations WHERE effect_id = ?")
            .get(effectId) as BudgetReservationRow | undefined;
          if (!row) throw new LoopdError("NOT_FOUND", `Budget reservation not found: ${effectId}`, { effect_id: effectId });
          assertTurnOwnershipIfEnforced(db, ctx, row.turn_id);
          if (turnId !== null && row.turn_id !== turnId) {
            throw new LoopdError("CONFLICT", `Budget reservation ${effectId} does not belong to turn ${turnId}`, { effect_id: effectId, turn_id: turnId });
          }
          if (row.status === "settled") throw new LoopdError("CONFLICT", `Budget reservation ${effectId} is already settled`, { effect_id: effectId, status: row.status });
          const budgetRow = loadBudgetOrThrow(db, row.goal_id);
          if (row.status === "released") return { released_count: 0, released_units: 0, already_released: true, budget: rowToBudget(budgetRow) };
          const upd = db.prepare("UPDATE budget_reservations SET status = 'released', resolved_at_ms = ? WHERE effect_id = ? AND status = 'active'").run(now, effectId);
          if (Number(upd.changes) !== 1) throw new LoopdError("CONFLICT", `Concurrent release conflict on reservation ${effectId}`, { effect_id: effectId });
          const nextReserved = Math.max(0, budgetRow.reserved_units - row.units);
          db.prepare("UPDATE budgets SET reserved_units = MAX(0, reserved_units - ?), updated_at_ms = ? WHERE goal_id = ?").run(row.units, now, row.goal_id);
          appendLedgerEvent(db, {
            goal_id: row.goal_id, turn_id: row.turn_id, kind: "budget.released",
            payload: { effect_id: effectId, effect_ids: [effectId], turn_id: row.turn_id, released_count: 1, released_units: row.units, reason },
            created_at_ms: now,
          });
          return { released_count: 1, released_units: row.units, budget: rowToBudget({ ...budgetRow, reserved_units: nextReserved, updated_at_ms: now }) };
        }

        assertTurnOwnershipIfEnforced(db, ctx, turnId);
        const goalRow =
          (db.prepare("SELECT goal_id FROM budget_reservations WHERE turn_id = ? ORDER BY created_at_ms ASC LIMIT 1").get(turnId!) as { goal_id: string } | undefined) ??
          (db.prepare("SELECT goal_id FROM turns WHERE id = ?").get(turnId!) as { goal_id: string } | undefined);
        const released = releaseTurnReservations(db, turnId!, now, reason);
        const bRow = goalRow ? (db.prepare(SELECT_BUDGET_SQL).get(goalRow.goal_id) as BudgetRow | undefined) : undefined;
        return { released_count: released.releasedCount, released_units: released.releasedUnits, budget: bRow ? rowToBudget(bRow) : null };
      });
    },
  };
}
