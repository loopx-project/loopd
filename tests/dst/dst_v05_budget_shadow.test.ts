import assert from "node:assert/strict";
import path from "node:path";
import test from "node:test";

import { errorCode, openRealLoopdEngine, runDstTraces, unwrapObj, type RpcCall, type WalEngineLike } from "./rng.ts";
import { safeRmDir, shortTmpDir, spawnDaemon, stopDaemon, UdsRpcClient, type DaemonHandle } from "./uds_harness.ts";
import { VirtualClock } from "./virtual_clock.ts";

type ReservationState = "active" | "settled" | "released";

interface ShadowReservation {
  effectId: string;
  turnId: string | null;
  units: number;
  state: ReservationState;
  signature: string;
  originalResult: Record<string, unknown> | null;
}

interface ShadowSpend {
  effectId: string;
  units: number;
  voided: boolean;
  signature: string;
  originalResult: Record<string, unknown> | null;
}

interface BudgetObservation {
  limit_units: number;
  spent_units: number;
  reserved_units: number;
  remaining_units: number;
  active_reservation_ids?: readonly string[];
  active_entry_count?: number;
}

/**
 * Pure-JS independent Map shadow reference oracle (Gate 0 Sec 6.5).
 * Imports ZERO kernel budget functions, SQL queries, reducers, or daemon projections.
 * Computes every expected value strictly BEFORE observing daemon responses.
 */
class BudgetShadowOracle {
  readonly limit: number;
  readonly reservations = new Map<string, ShadowReservation>();
  readonly spends = new Map<string, ShadowSpend>();
  readonly turnStatus = new Map<string, "running" | "settled">();
  private conservativeDebitSeq = 0;

  // Liveness & coverage counters.
  admittedReserves = 0;
  admittedSpends = 0;
  settledReservations = 0;
  releasedReservations = 0;
  voidedSpends = 0;
  rejectedOverBudget = 0;
  unknownConservativeDebits = 0;
  cooperativeReleases = 0;

  constructor(limit: number) {
    this.limit = limit;
  }

  effectiveSpent(): number {
    let sum = 0;
    for (const s of this.spends.values()) {
      if (!s.voided) sum += s.units;
    }
    return sum;
  }

  outstandingReserved(): number {
    let sum = 0;
    for (const r of this.reservations.values()) {
      if (r.state === "active") sum += r.units;
    }
    return sum;
  }

  available(): number {
    return this.limit - this.effectiveSpent() - this.outstandingReserved();
  }

  canAdmit(units: number, settlingReservedUnits = 0): boolean {
    return this.effectiveSpent() + (this.outstandingReserved() - settlingReservedUnits) + units <= this.limit;
  }

  activeReservationsForTurn(turnId: string): ShadowReservation[] {
    const out: ShadowReservation[] = [];
    for (const r of this.reservations.values()) {
      if (r.state === "active" && r.turnId === turnId) out.push(r);
    }
    return out;
  }

  activeReservationIds(): string[] {
    const out: string[] = [];
    for (const r of this.reservations.values()) {
      if (r.state === "active") out.push(r.effectId);
    }
    return out.sort();
  }

  activeSpendCount(): number {
    let n = 0;
    for (const s of this.spends.values()) {
      if (!s.voided) n += 1;
    }
    return n;
  }

  registerTurn(turnId: string): void {
    this.turnStatus.set(turnId, "running");
  }

  recordReserve(
    effectId: string,
    turnId: string | null,
    units: number,
    signature: string,
    originalResult: Record<string, unknown> | null = null,
  ): void {
    this.reservations.set(effectId, { effectId, turnId, units, state: "active", signature, originalResult });
    this.admittedReserves += 1;
  }

  recordSpend(
    effectId: string,
    units: number,
    signature: string,
    settledIds: readonly string[],
    originalResult: Record<string, unknown> | null = null,
  ): void {
    for (const rid of settledIds) {
      const res = this.reservations.get(rid);
      assert.ok(res && res.state === "active", `oracle: settling non-active reservation ${rid}`);
      res.state = "settled";
      this.settledReservations += 1;
    }
    this.spends.set(effectId, { effectId, units, voided: false, signature, originalResult });
    this.admittedSpends += 1;
  }

  recordReleaseById(effectId: string): number {
    const res = this.reservations.get(effectId);
    if (!res || res.state !== "active") return 0;
    res.state = "released";
    this.releasedReservations += 1;
    return res.units;
  }

  recordCooperativeTurnClose(turnId: string): number {
    this.turnStatus.set(turnId, "settled");
    let released = 0;
    for (const r of this.activeReservationsForTurn(turnId)) {
      r.state = "released";
      this.cooperativeReleases += 1;
      released += r.units;
    }
    return released;
  }

  /**
   * Gate 0 Sec 5.2 conservative accounting for outcome_unknown settlement or expired-lease reclamation:
   * each still-active reservation is removed from reserved capacity and charged once to effective_spent.
   */
  recordOutcomeUnknownTurnClose(turnId: string): number {
    this.turnStatus.set(turnId, "settled");
    let debited = 0;
    for (const r of this.activeReservationsForTurn(turnId)) {
      r.state = "settled";
      const syntheticId = `unknown-debit:${turnId}:${r.effectId}:${++this.conservativeDebitSeq}`;
      this.spends.set(syntheticId, { effectId: syntheticId, units: r.units, voided: false, signature: String(r.units), originalResult: null });
      this.unknownConservativeDebits += 1;
      debited += r.units;
    }
    return debited;
  }

  recordVoid(effectId: string): void {
    const rec = this.spends.get(effectId);
    assert.ok(rec && !rec.voided, `oracle: voiding invalid spend ${effectId}`);
    rec.voided = true;
    this.voidedSpends += 1;
  }

  /** Pure comparison routine used by BOTH positive traces AND all 4 mandatory negative controls. */
  assertMatchesObservation(obs: BudgetObservation, label: string): void {
    const expSpent = this.effectiveSpent();
    const expReserved = this.outstandingReserved();
    const expAvail = this.available();
    assert.ok(expSpent >= 0 && expReserved >= 0 && expAvail >= 0, `${label}: negative shadow invariant`);
    assert.equal(obs.limit_units, this.limit, `${label}: limit mismatch`);
    assert.equal(obs.spent_units, expSpent, `${label}: spent=${obs.spent_units} != oracle=${expSpent}`);
    assert.equal(obs.reserved_units, expReserved, `${label}: reserved=${obs.reserved_units} != oracle=${expReserved}`);
    assert.equal(obs.remaining_units, expAvail, `${label}: available=${obs.remaining_units} != oracle=${expAvail}`);
    if (obs.active_reservation_ids !== undefined) {
      assert.deepEqual([...obs.active_reservation_ids].sort(), this.activeReservationIds(), `${label}: active reservation set mismatch`);
    }
    if (obs.active_entry_count !== undefined) {
      assert.equal(obs.active_entry_count, this.activeSpendCount(), `${label}: active spend cardinality mismatch`);
    }
  }
}

async function observeBudget(call: RpcCall, engine: WalEngineLike, goalId: string): Promise<BudgetObservation> {
  const status = unwrapObj(await call("budget.status", { goal_id: goalId }), "budget");
  const sqlSnap = engine.read((db) => {
    const activeIds = (
      db.prepare("SELECT effect_id FROM budget_reservations WHERE goal_id = ? AND status = 'active' ORDER BY effect_id").all(goalId) as Array<{
        effect_id: string;
      }>
    ).map((r) => r.effect_id);
    const entryCount = (
      db.prepare("SELECT COUNT(*) AS n FROM budget_entries WHERE goal_id = ? AND voided = 0").get(goalId) as { n: number }
    ).n;
    return { activeIds, entryCount };
  });
  return {
    limit_units: Number(status.limit_units),
    spent_units: Number(status.spent_units),
    reserved_units: Number(status.reserved_units),
    remaining_units: Number(status.remaining_units),
    active_reservation_ids: sqlSnap.activeIds,
    active_entry_count: sqlSnap.entryCount,
  };
}

test("DST v0.5 budget_shadow #1: exact concurrent 7+2+2 reserve race + cooperative vs outcome_unknown accounting", async () => {
  const tmpDir = shortTmpDir("ldst-v5-bs1-");
  const clock = new VirtualClock(1_700_500_000_000);
  const { engine, call } = await openRealLoopdEngine(path.join(tmpDir, "bs1.sqlite"), clock.now, {
    flushDelayMs: 0,
    maxBatchSize: 64,
  });

  try {
    const goalId = "g-race";
    const oracle = new BudgetShadowOracle(10);
    await call("goal.create", { id: goalId, title: "Exact reserve race", status: "active" });
    await call("budget.configure", { goal_id: goalId, limit_units: 10 });

    // Reserve 7 -> available 3.
    const r0 = await call("budget.admit", { goal_id: goalId, units: 7, reserve: true, effect_id: "r0" });
    assert.equal(r0.reserved, true);
    oracle.recordReserve("r0", null, 7, "7", r0);
    oracle.assertMatchesObservation(await observeBudget(call, engine, goalId), "after_r0");

    // Two concurrent clients try to reserve 2 -> EXACTLY 1 wins (safety + liveness!).
    const race = await Promise.allSettled([
      call("budget.admit", { goal_id: goalId, units: 2, reserve: true, effect_id: "rA" }),
      call("budget.admit", { goal_id: goalId, units: 2, reserve: true, effect_id: "rB" }),
    ]);
    const winners: Array<{ id: string; res: Record<string, unknown> }> = [];
    const losers: unknown[] = [];
    race.forEach((r, idx) => {
      const id = idx === 0 ? "rA" : "rB";
      if (r.status === "fulfilled") winners.push({ id, res: r.value });
      else losers.push(r.reason);
    });
    assert.equal(winners.length, 1, `expected exactly 1 winner, got ${winners.length}`);
    assert.equal(losers.length, 1);
    assert.equal(errorCode(losers[0]), "BUDGET_EXCEEDED");
    oracle.recordReserve(winners[0]!.id, null, 2, "2", winners[0]!.res);
    oracle.assertMatchesObservation(await observeBudget(call, engine, goalId), "after_race");

    // Settle r0 (reserved 7) with partial spend 5 -> spent=5, reserved=2, available=3.
    const sp0 = await call("budget.spend", { goal_id: goalId, effect_id: "sp0", units: 5, reservation_effect_id: "r0" });
    oracle.recordSpend("sp0", 5, "5", ["r0"], sp0);
    oracle.assertMatchesObservation(await observeBudget(call, engine, goalId), "after_partial_spend");

    // Attempt to reuse settled reservation r0 -> CONFLICT; release winning 2-unit hold twice -> idempotent; void sp0 twice -> CONFLICT!
    await assert.rejects(() => call("budget.release", { effect_id: "r0" }), (e: unknown) => errorCode(e) === "CONFLICT");
    await call("budget.release", { effect_id: winners[0]!.id });
    oracle.recordReleaseById(winners[0]!.id);
    assert.equal((await call("budget.release", { effect_id: winners[0]!.id })).already_released, true);

    await call("budget.void", { effect_id: "sp0", reason: "refund" });
    oracle.recordVoid("sp0");
    await assert.rejects(() => call("budget.void", { effect_id: "sp0" }), (e: unknown) => errorCode(e) === "CONFLICT");
    oracle.assertMatchesObservation(await observeBudget(call, engine, goalId), "after_void");

    // Liveness: full capacity (10) can now be admitted again!
    assert.equal((await call("budget.admit", { goal_id: goalId, units: 10 })).admitted, true);
    const fullCap = await call("budget.admit", { goal_id: goalId, units: 10, reserve: true, effect_id: "r-full" });
    assert.equal(fullCap.reserved, true);
    oracle.recordReserve("r-full", null, 10, "10", fullCap);
    oracle.assertMatchesObservation(await observeBudget(call, engine, goalId), "liveness_full_cap");
  } finally {
    await engine.close();
    safeRmDir(tmpDir);
  }
});

test("DST v0.5 budget_shadow #2: 80-trace randomized admit/spend/release/void/settlement/expiry vs pure Map oracle + liveness", async () => {
  const tmpDir = shortTmpDir("ldst-v5-bs2-");
  const clock = new VirtualClock(1_700_600_000_000);
  const { engine, call } = await openRealLoopdEngine(path.join(tmpDir, "bs2.sqlite"), clock.now, {
    flushDelayMs: 0,
    maxBatchSize: 64,
  });

  const totals = {
    admittedReserves: 0,
    admittedSpends: 0,
    settledReservations: 0,
    releasedReservations: 0,
    voidedSpends: 0,
    rejectedOverBudget: 0,
    cooperativeReleases: 0,
    unknownDebits: 0,
  };

  try {
    await runDstTraces("v05_budget_shadow_80", 80, async (ctx) => {
      clock.advance(10);
      const goalId = `g-bo-${ctx.trace}`;
      const limit = ctx.rng.int(16, 56);
      const oracle = new BudgetShadowOracle(limit);

      await call("goal.create", { id: goalId, title: `Shadow oracle ${ctx.trace}`, status: "active" });
      await call("budget.configure", { goal_id: goalId, limit_units: limit });

      const liveTurns: Array<{ taskId: string; turnId: string; owner: string; token: number; expiresAtMs: number }> = [];
      const settledTurns: string[] = [];
      const spawnLeasedTurn = async (idx: number): Promise<void> => {
        const taskId = `t-${ctx.trace}-${idx}`;
        const turnId = `turn-${ctx.trace}-${idx}`;
        const owner = `w-${idx}`;
        const ttlMs = ctx.rng.int(40, 120);
        await call("task.add", { id: taskId, goal_id: goalId, title: `Task ${idx}`, max_attempts: 3 });
        const lRes = unwrapObj(await call("lease.acquire", { resource_key: `task:${taskId}`, owner, ttl_ms: ttlMs }), "lease");
        const token = Number(lRes.fencing_token);
        await call("task.claim", { id: taskId, owner, fencing_token: token });
        await call("turn.begin", { id: turnId, goal_id: goalId, task_id: taskId, agent_id: owner });
        oracle.registerTurn(turnId);
        liveTurns.push({ taskId, turnId, owner, token, expiresAtMs: Number(lRes.expires_at_ms) });
      };
      await spawnLeasedTurn(1);
      await spawnLeasedTurn(2);
      await spawnLeasedTurn(3);

      let opSeq = 0;
      const allReserveIds: string[] = [];

      for (let step = 0, steps = ctx.rng.int(18, 26); step < steps; step += 1) {
        opSeq += 1;
        const action = ctx.rng.weighted([
          { value: "admit_read", weight: 10 },
          { value: "reserve", weight: 24 },
          { value: "reserve_replay", weight: 8 },
          { value: "spend_standalone", weight: 14 },
          { value: "spend_settle_id", weight: 14 },
          { value: "release_id", weight: 8 },
          { value: "void_spend", weight: 8 },
          { value: "coop_fail_turn", weight: 6 },
          { value: "expire_unknown_sweep", weight: 4 },
          { value: "late_admit_settled", weight: 4 },
        ]);

        if (action === "admit_read") {
          const units = ctx.rng.int(1, limit + 5);
          const expectedAdmit = oracle.canAdmit(units);
          const out = await call("budget.admit", { goal_id: goalId, units });
          assert.equal(out.admitted, expectedAdmit);
          assert.equal(Number(out.remaining_units), oracle.available());
        } else if (action === "reserve") {
          const effId = `res-${ctx.trace}-${opSeq}`;
          const units = ctx.rng.int(1, Math.max(2, Math.ceil(limit * 0.45)));
          const turnRef = liveTurns.length > 0 && ctx.rng.bool(0.7) ? ctx.rng.pick(liveTurns).turnId : null;
          const params: Record<string, unknown> = { goal_id: goalId, units, reserve: true, effect_id: effId };
          if (turnRef) params.turn_id = turnRef;
          const canAdmit = oracle.canAdmit(units);
          ctx.record({ step, action, effId, units, turnRef, canAdmit });

          if (canAdmit) {
            const out = await call("budget.admit", params);
            assert.equal(out.reserved, true);
            assert.equal(out.replayed, false);
            oracle.recordReserve(effId, turnRef, units, `${units}|${turnRef ?? ""}`, out);
            allReserveIds.push(effId);
          } else {
            await assert.rejects(() => call("budget.admit", params), (e: unknown) => errorCode(e) === "BUDGET_EXCEEDED");
            oracle.rejectedOverBudget += 1;
          }
        } else if (action === "reserve_replay" && allReserveIds.length > 0) {
          const effId = ctx.rng.pick(allReserveIds);
          const rec = oracle.reservations.get(effId)!;
          const [uStr, tStr] = rec.signature.split("|");
          const units = Number(uStr);
          const params: Record<string, unknown> = { goal_id: goalId, units, reserve: true, effect_id: effId };
          if (tStr) params.turn_id = tStr;
          const rep = await call("budget.admit", params);
          assert.equal(rep.replayed, true);
          await assert.rejects(() => call("budget.admit", { ...params, units: units + 1 }), (e: unknown) => errorCode(e) === "CONFLICT");
        } else if (action === "spend_standalone") {
          const effId = `sp-${ctx.trace}-${opSeq}`;
          const units = ctx.rng.int(1, Math.max(2, Math.ceil(limit * 0.4)));
          const canAdmit = oracle.canAdmit(units);
          if (canAdmit) {
            const out = await call("budget.spend", { goal_id: goalId, effect_id: effId, units });
            assert.equal(out.replayed, false);
            oracle.recordSpend(effId, units, String(units), [], out);
            assert.equal((await call("budget.spend", { goal_id: goalId, effect_id: effId, units })).replayed, true);
          } else {
            await assert.rejects(
              () => call("budget.spend", { goal_id: goalId, effect_id: effId, units }),
              (e: unknown) => errorCode(e) === "BUDGET_EXCEEDED",
            );
            oracle.rejectedOverBudget += 1;
          }
        } else if (action === "spend_settle_id") {
          const actives = [...oracle.reservations.values()].filter((r) => r.state === "active");
          if (actives.length > 0) {
            const target = ctx.rng.pick(actives);
            const effId = `sps-${ctx.trace}-${opSeq}`;
            const actualUnits = ctx.rng.int(0, target.units + 4);
            const canAdmit = oracle.canAdmit(actualUnits, target.units);
            if (canAdmit) {
              const out = await call("budget.spend", {
                goal_id: goalId,
                effect_id: effId,
                units: actualUnits,
                reservation_effect_id: target.effectId,
              });
              assert.equal(Number(out.settled_reserved_units), target.units);
              oracle.recordSpend(effId, actualUnits, String(actualUnits), [target.effectId], out);
            } else {
              await assert.rejects(
                () => call("budget.spend", { goal_id: goalId, effect_id: effId, units: actualUnits, reservation_effect_id: target.effectId }),
                (e: unknown) => errorCode(e) === "BUDGET_EXCEEDED",
              );
              oracle.rejectedOverBudget += 1;
            }
          }
        } else if (action === "release_id" && allReserveIds.length > 0) {
          const effId = ctx.rng.pick(allReserveIds);
          const rec = oracle.reservations.get(effId)!;
          if (rec.state === "active") {
            const out = await call("budget.release", { effect_id: effId });
            assert.equal(Number(out.released_count), 1);
            oracle.recordReleaseById(effId);
          } else if (rec.state === "released") {
            assert.equal((await call("budget.release", { effect_id: effId })).already_released, true);
          } else {
            await assert.rejects(() => call("budget.release", { effect_id: effId }), (e: unknown) => errorCode(e) === "CONFLICT");
          }
        } else if (action === "void_spend") {
          const explicitSpends = [...oracle.spends.values()].filter((s) => !s.effectId.startsWith("unknown-debit:"));
          if (explicitSpends.length > 0) {
            const rec = ctx.rng.pick(explicitSpends);
            if (!rec.voided) {
              assert.equal((await call("budget.void", { effect_id: rec.effectId })).voided, true);
              oracle.recordVoid(rec.effectId);
            } else {
              await assert.rejects(() => call("budget.void", { effect_id: rec.effectId }), (e: unknown) => errorCode(e) === "CONFLICT");
            }
          }
        } else if (action === "coop_fail_turn" && liveTurns.length > 0) {
          const target = liveTurns.shift()!;
          await call("turn.settle", {
            turn_id: target.turnId,
            effect_id: `coop-fail-${ctx.trace}-${opSeq}`,
            status: "failed",
            failure_class: "retryable",
            fencing_token: target.token,
          });
          oracle.recordCooperativeTurnClose(target.turnId);
          settledTurns.push(target.turnId);
        } else if (action === "expire_unknown_sweep" && liveTurns.length > 0) {
          const target = liveTurns.shift()!;
          clock.set(Math.max(clock.ms, target.expiresAtMs + 1), "expire_unknown");
          await call("lease.sweep_expired", {});
          oracle.recordOutcomeUnknownTurnClose(target.turnId);
          settledTurns.push(target.turnId);
          for (let i = liveTurns.length - 1; i >= 0; i -= 1) {
            if (liveTurns[i]!.expiresAtMs <= clock.ms) {
              oracle.recordOutcomeUnknownTurnClose(liveTurns[i]!.turnId);
              settledTurns.push(liveTurns[i]!.turnId);
              liveTurns.splice(i, 1);
            }
          }
        } else if (action === "late_admit_settled" && settledTurns.length > 0) {
          const settledTid = ctx.rng.pick(settledTurns);
          await assert.rejects(
            () => call("budget.admit", { goal_id: goalId, units: 1, reserve: true, effect_id: `late-${ctx.trace}-${opSeq}`, turn_id: settledTid }),
            (e: unknown) => errorCode(e) === "CONFLICT",
          );
        }

        oracle.assertMatchesObservation(await observeBudget(call, engine, goalId), `trace=${ctx.trace} step=${step} (${action})`);
      }

      // Liveness per trace: release remaining active holds and prove available capacity is actually admittable!
      for (const r of [...oracle.reservations.values()]) {
        if (r.state === "active") {
          await call("budget.release", { effect_id: r.effectId });
          oracle.recordReleaseById(r.effectId);
        }
      }
      if (oracle.available() > 0) {
        const probe = await call("budget.admit", {
          goal_id: goalId,
          units: oracle.available(),
          reserve: true,
          effect_id: `liveness-${ctx.trace}`,
        });
        assert.equal(probe.reserved, true);
        oracle.recordReserve(`liveness-${ctx.trace}`, null, oracle.available(), String(oracle.available()), probe);
      }
      oracle.assertMatchesObservation(await observeBudget(call, engine, goalId), `trace=${ctx.trace} end`);

      totals.admittedReserves += oracle.admittedReserves;
      totals.admittedSpends += oracle.admittedSpends;
      totals.settledReservations += oracle.settledReservations;
      totals.releasedReservations += oracle.releasedReservations;
      totals.voidedSpends += oracle.voidedSpends;
      totals.rejectedOverBudget += oracle.rejectedOverBudget;
      totals.cooperativeReleases += oracle.cooperativeReleases;
      totals.unknownDebits += oracle.unknownConservativeDebits;
    });

    assert.equal(engine.stats().busyErrors, 0);
    assert.ok(totals.admittedReserves > 50, `liveness: admittedReserves=${totals.admittedReserves}`);
    assert.ok(totals.admittedSpends > 40, `liveness: admittedSpends=${totals.admittedSpends}`);
    assert.ok(totals.settledReservations > 15, `liveness: settledReservations=${totals.settledReservations}`);
    assert.ok(totals.releasedReservations > 10, `liveness: releasedReservations=${totals.releasedReservations}`);
    assert.ok(totals.voidedSpends > 15, `liveness: voidedSpends=${totals.voidedSpends}`);
    assert.ok(totals.rejectedOverBudget > 15, `coverage: rejectedOverBudget=${totals.rejectedOverBudget}`);
  } finally {
    await engine.close();
    safeRmDir(tmpDir);
  }
});

test("DST v0.5 budget_shadow #3: daemon restart & replay without rebuilding oracle + ALL 4 mandatory negative controls", async () => {
  const tmpDir = shortTmpDir("ldst-v5-bs3-");
  const sock = path.join(tmpDir, "d.sock");
  const dbPath = path.join(tmpDir, "loopd.sqlite");
  let daemon: DaemonHandle | null = null;

  try {
    daemon = await spawnDaemon(sock, dbPath, ["--sweep-interval-ms", "0"]);
    const oracle = new BudgetShadowOracle(50);
    const goalId = "g-restart-shadow";

    {
      const c = await UdsRpcClient.connect(sock);
      try {
        await c.callOk("goal.create", { id: goalId, title: "Restart shadow", status: "active" });
        await c.callOk("budget.configure", { goal_id: goalId, limit_units: 50 });
        const r1 = await c.callOk("budget.admit", { goal_id: goalId, units: 15, reserve: true, effect_id: "res-1" });
        oracle.recordReserve("res-1", null, 15, "15", r1);
        const r2 = await c.callOk("budget.admit", { goal_id: goalId, units: 10, reserve: true, effect_id: "res-2" });
        oracle.recordReserve("res-2", null, 10, "10", r2);
        const sp1 = await c.callOk("budget.spend", { goal_id: goalId, effect_id: "sp-1", units: 12, reservation_effect_id: "res-1" });
        oracle.recordSpend("sp-1", 12, "12", ["res-1"], sp1);
      } finally {
        c.close();
      }
    }

    // Restart live daemon WITHOUT rebuilding the oracle from daemon output!
    await stopDaemon(sock, daemon);
    daemon = await spawnDaemon(sock, dbPath, ["--sweep-interval-ms", "0"]);

    let goodObs: BudgetObservation;
    {
      const c = await UdsRpcClient.connect(sock);
      try {
        assert.equal((await c.callOk("budget.admit", { goal_id: goalId, units: 10, reserve: true, effect_id: "res-2" })).replayed, true);
        assert.equal((await c.callOk("budget.spend", { goal_id: goalId, effect_id: "sp-1", units: 12, reservation_effect_id: "res-1" })).replayed, true);
        const st = unwrapObj(await c.callOk("budget.status", { goal_id: goalId }), "budget");
        goodObs = {
          limit_units: Number(st.limit_units),
          spent_units: Number(st.spent_units),
          reserved_units: Number(st.reserved_units),
          remaining_units: Number(st.remaining_units),
          active_reservation_ids: ["res-2"],
          active_entry_count: 1,
        };
        oracle.assertMatchesObservation(goodObs, "post_restart_replay");
      } finally {
        c.close();
      }
    }

    // Gate 0 Sec 6.5 ALL 4 mandatory negative controls using the exact same comparison routine!
    // 1. Omitting a release (oracle expects res-2 released, observation still reports reserved=10).
    oracle.recordReleaseById("res-2");
    assert.throws(() => oracle.assertMatchesObservation(goodObs, "neg_omit_release"), /reserved=|active reservation/);

    const postReleaseObs: BudgetObservation = {
      limit_units: 50,
      spent_units: 12,
      reserved_units: 0,
      remaining_units: 38,
      active_reservation_ids: [],
      active_entry_count: 1,
    };
    oracle.assertMatchesObservation(postReleaseObs, "sanity_post_release");

    // 2. Double-applying a spend (+12 extra spend).
    assert.throws(
      () => oracle.assertMatchesObservation({ ...postReleaseObs, spent_units: 24, remaining_units: 26, active_entry_count: 2 }, "neg_double_spend"),
      /spent=/,
    );

    // 3. Expiring the wrong reservation (active set contains res-X instead of res-Y).
    const oracle3 = new BudgetShadowOracle(50);
    oracle3.recordReserve("res-X", null, 10, "10");
    oracle3.recordReserve("res-Y", null, 10, "10");
    oracle3.recordReleaseById("res-X");
    assert.throws(
      () =>
        oracle3.assertMatchesObservation(
          { limit_units: 50, spent_units: 0, reserved_units: 10, remaining_units: 40, active_reservation_ids: ["res-X"] },
          "neg_wrong_expiry",
        ),
      /active reservation set mismatch/,
    );

    // 4. Reporting one extra unit of available capacity.
    assert.throws(
      () => oracle.assertMatchesObservation({ ...postReleaseObs, remaining_units: postReleaseObs.remaining_units + 1 }, "neg_extra_avail"),
      /available=/,
    );
  } finally {
    await stopDaemon(sock, daemon);
    safeRmDir(tmpDir);
  }
});
