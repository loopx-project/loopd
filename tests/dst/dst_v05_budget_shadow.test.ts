import assert from "node:assert/strict";
import path from "node:path";
import type { DatabaseSync } from "node:sqlite";
import test from "node:test";

import { errorCode, openRealLoopdEngine, runDstTraces, unwrapObj, type RpcCall, type WalEngineLike } from "./rng.ts";
import { safeRmDir, shortTmpDir, spawnDaemon, stopDaemon, UdsRpcClient, withRoDb, type DaemonHandle } from "./uds_harness.ts";
import { VirtualClock } from "./virtual_clock.ts";

type ReservationState = "active" | "settled" | "released";
interface ShadowReservation { effectId: string; turnId: string | null; units: number; state: ReservationState; signature: string; originalResult: Record<string, unknown> | null; }
interface ShadowSpend { effectId: string; units: number; voided: boolean; signature: string; originalResult: Record<string, unknown> | null; }
interface BudgetObservation {
  limit_units: number; spent_units: number; reserved_units: number; remaining_units: number;
  active_reservation_ids: readonly string[]; settled_reservation_ids: readonly string[]; released_reservation_ids: readonly string[];
  active_entries: ReadonlyArray<readonly [string, number]>; voided_entry_ids: readonly string[];
}

const stripReplayed = (o: Record<string, unknown>): Record<string, unknown> => { const c = { ...o }; delete c.replayed; return c; };

/** Pure-JS independent Map reference oracle (Sec 6.5; zero kernel imports). */
class BudgetShadowOracle {
  readonly limit: number;
  readonly reservations = new Map<string, ShadowReservation>();
  readonly spends = new Map<string, ShadowSpend>();
  readonly turnStatus = new Map<string, "running" | "settled">();
  admittedReserves = 0; admittedSpends = 0; settledReservations = 0; releasedReservations = 0;
  voidedSpends = 0; rejectedOverBudget = 0; unknownConservativeDebits = 0;
  cooperativeReleases = 0; terminalResRejects = 0; changedPayloadRejects = 0;

  constructor(limit: number) { this.limit = limit; }

  effectiveSpent(): number { let s = 0; for (const x of this.spends.values()) if (!x.voided) s += x.units; return s; }
  outstandingReserved(): number { let s = 0; for (const r of this.reservations.values()) if (r.state === "active") s += r.units; return s; }
  available(): number { return this.limit - this.effectiveSpent() - this.outstandingReserved(); }
  canAdmit(units: number, settlingReservedUnits = 0): boolean { return this.effectiveSpent() + (this.outstandingReserved() - settlingReservedUnits) + units <= this.limit; }
  activeReservationsForTurn(turnId: string): ShadowReservation[] { return [...this.reservations.values()].filter((r) => r.state === "active" && r.turnId === turnId); }
  reservationIdsInState(st: ReservationState): string[] { return [...this.reservations.values()].filter((r) => r.state === st).map((r) => r.effectId).sort(); }
  activeEntryAmounts(): Array<[string, number]> { return [...this.spends.values()].filter((s) => !s.voided).map((s) => [s.effectId, s.units] as [string, number]).sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0)); }
  voidedSpendIds(): string[] { return [...this.spends.values()].filter((s) => s.voided).map((s) => s.effectId).sort(); }

  registerTurn(turnId: string): void { this.turnStatus.set(turnId, "running"); }
  recordReserve(effectId: string, turnId: string | null, units: number, signature: string, originalResult: Record<string, unknown> | null = null): void {
    this.reservations.set(effectId, { effectId, turnId, units, state: "active", signature, originalResult });
    this.admittedReserves += 1;
  }
  recordSpend(effectId: string, units: number, signature: string, settledIds: readonly string[], originalResult: Record<string, unknown> | null = null): void {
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
  recordOutcomeUnknownTurnClose(turnId: string): number {
    this.turnStatus.set(turnId, "settled");
    let debited = 0;
    for (const r of this.activeReservationsForTurn(turnId)) {
      r.state = "settled";
      const entryId = `unknown:${r.effectId}`;
      this.spends.set(entryId, { effectId: entryId, units: r.units, voided: false, signature: String(r.units), originalResult: null });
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
    const expSpent = this.effectiveSpent(), expReserved = this.outstandingReserved(), expAvail = this.available();
    assert.ok(expSpent >= 0 && expReserved >= 0 && expAvail >= 0, `${label}: negative shadow invariant`);
    assert.equal(obs.limit_units, this.limit, `${label}: limit mismatch`);
    assert.equal(obs.spent_units, expSpent, `${label}: spent=${obs.spent_units} != oracle=${expSpent}`);
    assert.equal(obs.reserved_units, expReserved, `${label}: reserved=${obs.reserved_units} != oracle=${expReserved}`);
    assert.equal(obs.remaining_units, expAvail, `${label}: available=${obs.remaining_units} != oracle=${expAvail}`);
    assert.deepEqual([...obs.active_reservation_ids].sort(), this.reservationIdsInState("active"), `${label}: active reservation set mismatch`);
    assert.deepEqual([...obs.settled_reservation_ids].sort(), this.reservationIdsInState("settled"), `${label}: settled reservation set mismatch`);
    assert.deepEqual([...obs.released_reservation_ids].sort(), this.reservationIdsInState("released"), `${label}: released reservation set mismatch`);
    const sortedObs = [...obs.active_entries].map(([k, v]) => [k, v] as [string, number]).sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
    assert.deepEqual(sortedObs, this.activeEntryAmounts(), `${label}: nonvoid effect->amount map mismatch`);
    assert.deepEqual([...obs.voided_entry_ids].sort(), this.voidedSpendIds(), `${label}: voided spend set mismatch`);
  }
}

function queryBudgetTables(db: DatabaseSync, goalId: string) {
  const resRows = db.prepare("SELECT effect_id, status FROM budget_reservations WHERE goal_id = ? ORDER BY effect_id").all(goalId) as Array<{ effect_id: string; status: string }>;
  const active: string[] = [], settled: string[] = [], released: string[] = [];
  for (const r of resRows) {
    if (r.status === "active") active.push(r.effect_id);
    else if (r.status === "settled") settled.push(r.effect_id);
    else if (r.status === "released") released.push(r.effect_id);
    else throw new Error(`unexpected reservation status ${r.status}`);
  }
  const activeEntries = (db.prepare("SELECT effect_id, units FROM budget_entries WHERE goal_id = ? AND voided = 0 ORDER BY effect_id").all(goalId) as Array<{ effect_id: string; units: number }>)
    .map((r) => [r.effect_id, Number(r.units)] as [string, number]);
  const voidedIds = (db.prepare("SELECT effect_id FROM budget_entries WHERE goal_id = ? AND voided = 1 ORDER BY effect_id").all(goalId) as Array<{ effect_id: string }>).map((r) => r.effect_id);
  return { active, settled, released, activeEntries, voidedIds };
}

function buildObs(st: Record<string, unknown>, sql: ReturnType<typeof queryBudgetTables>): BudgetObservation {
  return {
    limit_units: Number(st.limit_units), spent_units: Number(st.spent_units),
    reserved_units: Number(st.reserved_units), remaining_units: Number(st.remaining_units),
    active_reservation_ids: sql.active, settled_reservation_ids: sql.settled,
    released_reservation_ids: sql.released, active_entries: sql.activeEntries, voided_entry_ids: sql.voidedIds,
  };
}
const observeBudget = async (call: RpcCall, engine: WalEngineLike, goalId: string) =>
  buildObs(unwrapObj(await call("budget.status", { goal_id: goalId }), "budget"), engine.read((db) => queryBudgetTables(db, goalId)));
const observeBudgetLive = async (c: UdsRpcClient, dbPath: string, goalId: string) =>
  buildObs(unwrapObj(await c.callOk("budget.status", { goal_id: goalId }), "budget"), withRoDb(dbPath, (db) => queryBudgetTables(db, goalId)));

test("DST v0.5 budget_shadow #1: exact concurrent 7+2+2 reserve race, terminal-res rejection & changed-payload spend", async () => {
  const tmpDir = shortTmpDir("ldst-v5-bs1-"), clock = new VirtualClock(1_700_500_000_000);
  const { engine, call } = await openRealLoopdEngine(path.join(tmpDir, "bs1.sqlite"), clock.now, { flushDelayMs: 0, maxBatchSize: 64 });
  try {
    const goalId = "g-race", oracle = new BudgetShadowOracle(10);
    await call("goal.create", { id: goalId, title: "Exact reserve race", status: "active" });
    await call("budget.configure", { goal_id: goalId, limit_units: 10 });

    const r0 = await call("budget.admit", { goal_id: goalId, units: 7, reserve: true, effect_id: "r0" });
    assert.equal(r0.reserved, true);
    oracle.recordReserve("r0", null, 7, "7", r0);
    oracle.assertMatchesObservation(await observeBudget(call, engine, goalId), "after_r0");

    // Two concurrent 2-unit reserves with 3 available -> EXACTLY 1 wins!
    const race = await Promise.allSettled([
      call("budget.admit", { goal_id: goalId, units: 2, reserve: true, effect_id: "rA" }),
      call("budget.admit", { goal_id: goalId, units: 2, reserve: true, effect_id: "rB" }),
    ]);
    const winners: Array<{ id: string; res: Record<string, unknown> }> = [], losers: unknown[] = [];
    race.forEach((r, idx) => { const id = idx === 0 ? "rA" : "rB"; if (r.status === "fulfilled") winners.push({ id, res: r.value }); else losers.push(r.reason); });
    assert.equal(winners.length, 1);
    assert.equal(losers.length, 1);
    assert.equal(errorCode(losers[0]), "BUDGET_EXCEEDED");
    oracle.recordReserve(winners[0]!.id, null, 2, "2", winners[0]!.res);
    oracle.assertMatchesObservation(await observeBudget(call, engine, goalId), "after_race");

    // Partial spend settles r0; changed-payload spend on sp0 fails CONFLICT; spending settled r0 fails CONFLICT!
    const sp0 = await call("budget.spend", { goal_id: goalId, effect_id: "sp0", units: 5, reservation_effect_id: "r0" });
    oracle.recordSpend("sp0", 5, "5", ["r0"], sp0);
    oracle.assertMatchesObservation(await observeBudget(call, engine, goalId), "after_sp0");

    const sp0Rep = await call("budget.spend", { goal_id: goalId, effect_id: "sp0", units: 5, reservation_effect_id: "r0" });
    assert.equal(sp0Rep.replayed, true);
    assert.deepEqual(stripReplayed(sp0Rep), stripReplayed(sp0));
    oracle.assertMatchesObservation(await observeBudget(call, engine, goalId), "after_sp0_replay");
    await assert.rejects(() => call("budget.spend", { goal_id: goalId, effect_id: "sp0", units: 6, reservation_effect_id: "r0" }), (e: unknown) => errorCode(e) === "CONFLICT");
    oracle.assertMatchesObservation(await observeBudget(call, engine, goalId), "after_sp0_changed_payload");

    await assert.rejects(() => call("budget.spend", { goal_id: goalId, effect_id: "sp-reuse-r0", units: 1, reservation_effect_id: "r0" }), (e: unknown) => errorCode(e) === "CONFLICT");
    oracle.assertMatchesObservation(await observeBudget(call, engine, goalId), "after_spend_settled_res");

    await assert.rejects(() => call("budget.release", { effect_id: "r0" }), (e: unknown) => errorCode(e) === "CONFLICT");
    oracle.assertMatchesObservation(await observeBudget(call, engine, goalId), "after_release_settled_res");

    await call("budget.release", { effect_id: winners[0]!.id });
    oracle.recordReleaseById(winners[0]!.id);
    oracle.assertMatchesObservation(await observeBudget(call, engine, goalId), "after_release_winner");
    assert.equal((await call("budget.release", { effect_id: winners[0]!.id })).already_released, true);
    oracle.assertMatchesObservation(await observeBudget(call, engine, goalId), "after_release_idempotent");
    await assert.rejects(() => call("budget.spend", { goal_id: goalId, effect_id: "sp-reuse-rel", units: 1, reservation_effect_id: winners[0]!.id }), (e: unknown) => errorCode(e) === "CONFLICT");
    oracle.assertMatchesObservation(await observeBudget(call, engine, goalId), "after_spend_released_res");

    await call("budget.void", { effect_id: "sp0", reason: "refund" });
    oracle.recordVoid("sp0");
    oracle.assertMatchesObservation(await observeBudget(call, engine, goalId), "after_void_sp0");
    await assert.rejects(() => call("budget.void", { effect_id: "sp0" }), (e: unknown) => errorCode(e) === "CONFLICT");
    oracle.assertMatchesObservation(await observeBudget(call, engine, goalId), "after_double_void");

    // Liveness: full capacity (10) can now be admitted again (observe unchanged state after advisory admit)!
    assert.equal((await call("budget.admit", { goal_id: goalId, units: 10 })).admitted, true);
    oracle.assertMatchesObservation(await observeBudget(call, engine, goalId), "after_advisory_admit");
    const fullCap = await call("budget.admit", { goal_id: goalId, units: 10, reserve: true, effect_id: "r-full" });
    assert.equal(fullCap.reserved, true);
    oracle.recordReserve("r-full", null, 10, "10", fullCap);
    oracle.assertMatchesObservation(await observeBudget(call, engine, goalId), "liveness_full_cap");
  } finally {
    await engine.close();
    safeRmDir(tmpDir);
  }
});

test("DST v0.5 budget_shadow #2: 80-trace randomized interleavings vs independent Map oracle + per-RPC checks + liveness", async () => {
  const tmpDir = shortTmpDir("ldst-v5-bs2-"), clock = new VirtualClock(1_700_600_000_000);
  const { engine, call } = await openRealLoopdEngine(path.join(tmpDir, "bs2.sqlite"), clock.now, { flushDelayMs: 0, maxBatchSize: 64 });
  const totals = {
    admittedReserves: 0, admittedSpends: 0, settledReservations: 0, releasedReservations: 0,
    voidedSpends: 0, rejectedOverBudget: 0, cooperativeReleases: 0, unknownDebits: 0,
    terminalResRejects: 0, changedPayloadRejects: 0,
  };
  try {
    await runDstTraces("v05_budget_shadow_80", 80, async (ctx) => {
      clock.advance(10);
      const goalId = `g-bo-${ctx.trace}`, limit = ctx.rng.int(18, 56), oracle = new BudgetShadowOracle(limit);
      await call("goal.create", { id: goalId, title: `Shadow ${ctx.trace}`, status: "active" });
      await call("budget.configure", { goal_id: goalId, limit_units: limit });
      const check = async (lbl: string) => oracle.assertMatchesObservation(await observeBudget(call, engine, goalId), `t=${ctx.trace} ${lbl}`);

      const liveTurns: Array<{ taskId: string; turnId: string; owner: string; token: number; expectedExpiryMs: number }> = [];
      const settledTurns: string[] = [], allReserveIds: string[] = [];
      const spawnLeasedTurn = async (idx: number): Promise<void> => {
        const taskId = `t-${ctx.trace}-${idx}`, turnId = `turn-${ctx.trace}-${idx}`, owner = `w-${idx}`, ttlMs = ctx.rng.int(40, 120);
        await call("task.add", { id: taskId, goal_id: goalId, title: `Task ${idx}`, max_attempts: 3 });
        // Compute expected expiry strictly BEFORE dispatching lease.acquire!
        const expectedExpiryMs = clock.ms + ttlMs;
        const lRes = unwrapObj(await call("lease.acquire", { resource_key: `task:${taskId}`, owner, ttl_ms: ttlMs }), "lease");
        assert.equal(Number(lRes.expires_at_ms), expectedExpiryMs, "daemon lease expiry != independent clock + ttl");
        const token = Number(lRes.fencing_token);
        await call("task.claim", { id: taskId, owner, fencing_token: token });
        await call("turn.begin", { id: turnId, goal_id: goalId, task_id: taskId, agent_id: owner });
        oracle.registerTurn(turnId);
        liveTurns.push({ taskId, turnId, owner, token, expectedExpiryMs });
      };
      await spawnLeasedTurn(1);
      await spawnLeasedTurn(2);
      await spawnLeasedTurn(3);

      let opSeq = 0;
      const tryReserveForTurn = async (turnId: string, units: number): Promise<void> => {
        const effId = `res-${ctx.trace}-${++opSeq}`;
        const params = { goal_id: goalId, units, reserve: true, effect_id: effId, turn_id: turnId };
        if (oracle.canAdmit(units)) {
          const out = await call("budget.admit", params);
          assert.equal(out.reserved, true); assert.equal(out.replayed, false);
          oracle.recordReserve(effId, turnId, units, `${units}|${turnId}`, out);
          allReserveIds.push(effId);
        } else {
          await assert.rejects(() => call("budget.admit", params), (e: unknown) => errorCode(e) === "BUDGET_EXCEEDED");
          oracle.rejectedOverBudget += 1;
        }
        await check(`reserve_turn(${opSeq})`);
      };

      for (let step = 0, steps = ctx.rng.int(18, 24); step < steps; step += 1) {
        opSeq += 1;
        const action = ctx.rng.weighted([
          { value: "admit_read", weight: 8 }, { value: "reserve", weight: 22 }, { value: "reserve_replay", weight: 7 },
          { value: "spend_standalone", weight: 12 }, { value: "spend_settle_id", weight: 12 },
          { value: "spend_replay_and_reuse", weight: 7 }, { value: "spend_terminal_res", weight: 6 },
          { value: "release_id", weight: 7 }, { value: "void_spend", weight: 7 },
          { value: "coop_fail_turn", weight: 5 }, { value: "expire_unknown_sweep", weight: 4 }, { value: "late_admit_settled", weight: 3 },
        ]);

        if (action === "admit_read") {
          const units = ctx.rng.int(1, limit + 5);
          const out = await call("budget.admit", { goal_id: goalId, units });
          assert.equal(out.admitted, oracle.canAdmit(units));
          assert.equal(Number(out.remaining_units), oracle.available());
        } else if (action === "reserve") {
          const effId = `res-${ctx.trace}-${opSeq}`, units = ctx.rng.int(1, Math.max(2, Math.ceil(limit * 0.4)));
          const turnRef = liveTurns.length > 0 && ctx.rng.bool(0.75) ? ctx.rng.pick(liveTurns).turnId : null;
          const params: Record<string, unknown> = { goal_id: goalId, units, reserve: true, effect_id: effId };
          if (turnRef) params.turn_id = turnRef;
          if (oracle.canAdmit(units)) {
            const out = await call("budget.admit", params);
            assert.equal(out.reserved, true); assert.equal(out.replayed, false);
            oracle.recordReserve(effId, turnRef, units, `${units}|${turnRef ?? ""}`, out);
            allReserveIds.push(effId);
          } else {
            await assert.rejects(() => call("budget.admit", params), (e: unknown) => errorCode(e) === "BUDGET_EXCEEDED");
            oracle.rejectedOverBudget += 1;
          }
        } else if (action === "reserve_replay" && allReserveIds.length > 0) {
          const rec = oracle.reservations.get(ctx.rng.pick(allReserveIds))!;
          const [uStr, tStr] = rec.signature.split("|");
          const units = Number(uStr), params: Record<string, unknown> = { goal_id: goalId, units, reserve: true, effect_id: rec.effectId };
          if (tStr) params.turn_id = tStr;
          const rep = await call("budget.admit", params);
          assert.equal(rep.replayed, true);
          if (rec.originalResult) assert.deepEqual(stripReplayed(rep), stripReplayed(rec.originalResult));
          await check(`step=${step}:reserve_replay`);
          await assert.rejects(() => call("budget.admit", { ...params, units: units + 1 }), (e: unknown) => errorCode(e) === "CONFLICT");
          oracle.changedPayloadRejects += 1;
        } else if (action === "spend_standalone") {
          const effId = `sp-${ctx.trace}-${opSeq}`, units = ctx.rng.int(1, Math.max(2, Math.ceil(limit * 0.35)));
          if (oracle.canAdmit(units)) {
            const out = await call("budget.spend", { goal_id: goalId, effect_id: effId, units });
            assert.equal(out.replayed, false);
            oracle.recordSpend(effId, units, String(units), [], out);
            await check(`step=${step}:spend_standalone`);
            const rep = await call("budget.spend", { goal_id: goalId, effect_id: effId, units });
            assert.equal(rep.replayed, true);
            assert.deepEqual(stripReplayed(rep), stripReplayed(out));
          } else {
            await assert.rejects(() => call("budget.spend", { goal_id: goalId, effect_id: effId, units }), (e: unknown) => errorCode(e) === "BUDGET_EXCEEDED");
            oracle.rejectedOverBudget += 1;
          }
        } else if (action === "spend_settle_id") {
          const actives = [...oracle.reservations.values()].filter((r) => r.state === "active");
          if (actives.length > 0) {
            const target = ctx.rng.pick(actives), effId = `sps-${ctx.trace}-${opSeq}`, actualUnits = ctx.rng.int(0, target.units + 4);
            if (oracle.canAdmit(actualUnits, target.units)) {
              const out = await call("budget.spend", { goal_id: goalId, effect_id: effId, units: actualUnits, reservation_effect_id: target.effectId });
              assert.equal(Number(out.settled_reserved_units), target.units);
              oracle.recordSpend(effId, actualUnits, `${actualUnits}|${target.effectId}`, [target.effectId], out);
            } else {
              await assert.rejects(() => call("budget.spend", { goal_id: goalId, effect_id: effId, units: actualUnits, reservation_effect_id: target.effectId }), (e: unknown) => errorCode(e) === "BUDGET_EXCEEDED");
              oracle.rejectedOverBudget += 1;
            }
          }
        } else if (action === "spend_replay_and_reuse") {
          const explicit = [...oracle.spends.values()].filter((s) => !s.effectId.startsWith("unknown:"));
          if (explicit.length > 0) {
            const rec = ctx.rng.pick(explicit);
            const [uStr, resRef] = rec.signature.split("|");
            const units = Number(uStr), params: Record<string, unknown> = { goal_id: goalId, effect_id: rec.effectId, units };
            if (resRef) params.reservation_effect_id = resRef;
            const rep = await call("budget.spend", params);
            assert.equal(rep.replayed, true);
            if (rec.originalResult) assert.deepEqual(stripReplayed(rep), stripReplayed(rec.originalResult));
            await check(`step=${step}:spend_replay`);
            await assert.rejects(() => call("budget.spend", { ...params, units: units + 1 }), (e: unknown) => errorCode(e) === "CONFLICT");
            oracle.changedPayloadRejects += 1;
          }
        } else if (action === "spend_terminal_res") {
          const terms = [...oracle.reservations.values()].filter((r) => r.state !== "active");
          if (terms.length > 0) {
            const term = ctx.rng.pick(terms);
            await assert.rejects(
              () => call("budget.spend", { goal_id: goalId, effect_id: `spt-${ctx.trace}-${opSeq}`, units: 1, reservation_effect_id: term.effectId }),
              (e: unknown) => errorCode(e) === "CONFLICT",
            );
            oracle.terminalResRejects += 1;
          }
        } else if (action === "release_id" && allReserveIds.length > 0) {
          const rec = oracle.reservations.get(ctx.rng.pick(allReserveIds))!;
          if (rec.state === "active") {
            assert.equal(Number((await call("budget.release", { effect_id: rec.effectId })).released_count), 1);
            oracle.recordReleaseById(rec.effectId);
          } else if (rec.state === "released") {
            assert.equal((await call("budget.release", { effect_id: rec.effectId })).already_released, true);
          } else {
            await assert.rejects(() => call("budget.release", { effect_id: rec.effectId }), (e: unknown) => errorCode(e) === "CONFLICT");
          }
        } else if (action === "void_spend") {
          const explicit = [...oracle.spends.values()].filter((s) => !s.effectId.startsWith("unknown:"));
          if (explicit.length > 0) {
            const rec = ctx.rng.pick(explicit);
            if (!rec.voided) { assert.equal((await call("budget.void", { effect_id: rec.effectId })).voided, true); oracle.recordVoid(rec.effectId); }
            else { await assert.rejects(() => call("budget.void", { effect_id: rec.effectId }), (e: unknown) => errorCode(e) === "CONFLICT"); }
          }
        } else if (action === "coop_fail_turn" && liveTurns.length > 0) {
          const target = liveTurns.shift()!;
          if (oracle.activeReservationsForTurn(target.turnId).length === 0 && oracle.available() >= 2) await tryReserveForTurn(target.turnId, 2);
          await call("turn.settle", { turn_id: target.turnId, effect_id: `coop-fail-${ctx.trace}-${opSeq}`, status: "failed", failure_class: "retryable", fencing_token: target.token });
          oracle.recordCooperativeTurnClose(target.turnId);
          settledTurns.push(target.turnId);
        } else if (action === "expire_unknown_sweep" && liveTurns.length > 0) {
          const target = liveTurns.shift()!;
          if (oracle.activeReservationsForTurn(target.turnId).length === 0 && oracle.available() >= 2) await tryReserveForTurn(target.turnId, 2);
          clock.set(Math.max(clock.ms, target.expectedExpiryMs + 1), "expire_unknown");
          await call("lease.sweep_expired", {});
          oracle.recordOutcomeUnknownTurnClose(target.turnId);
          settledTurns.push(target.turnId);
          for (let i = liveTurns.length - 1; i >= 0; i -= 1) {
            if (liveTurns[i]!.expectedExpiryMs <= clock.ms) {
              oracle.recordOutcomeUnknownTurnClose(liveTurns[i]!.turnId);
              settledTurns.push(liveTurns[i]!.turnId);
              liveTurns.splice(i, 1);
            }
          }
        } else if (action === "late_admit_settled" && settledTurns.length > 0) {
          await assert.rejects(
            () => call("budget.admit", { goal_id: goalId, units: 1, reserve: true, effect_id: `late-${ctx.trace}-${opSeq}`, turn_id: ctx.rng.pick(settledTurns) }),
            (e: unknown) => errorCode(e) === "CONFLICT",
          );
        }
        await check(`step=${step}(${action})`);
      }

      // Liveness per trace: release remaining holds and prove independently predicted available capacity is admittable!
      for (const r of [...oracle.reservations.values()]) {
        if (r.state === "active") {
          await call("budget.release", { effect_id: r.effectId });
          oracle.recordReleaseById(r.effectId);
          await check(`cleanup_release(${r.effectId})`);
        }
      }
      if (oracle.available() > 0) {
        const avail = oracle.available();
        const probe = await call("budget.admit", { goal_id: goalId, units: avail, reserve: true, effect_id: `liveness-${ctx.trace}` });
        assert.equal(probe.reserved, true);
        oracle.recordReserve(`liveness-${ctx.trace}`, null, avail, String(avail), probe);
        await check("liveness_readmit");
      }

      totals.admittedReserves += oracle.admittedReserves; totals.admittedSpends += oracle.admittedSpends;
      totals.settledReservations += oracle.settledReservations; totals.releasedReservations += oracle.releasedReservations;
      totals.voidedSpends += oracle.voidedSpends; totals.rejectedOverBudget += oracle.rejectedOverBudget;
      totals.cooperativeReleases += oracle.cooperativeReleases; totals.unknownDebits += oracle.unknownConservativeDebits;
      totals.terminalResRejects += oracle.terminalResRejects; totals.changedPayloadRejects += oracle.changedPayloadRejects;
    });

    assert.equal(engine.stats().busyErrors, 0);
    assert.ok(totals.admittedReserves > 50, `admittedReserves=${totals.admittedReserves}`);
    assert.ok(totals.admittedSpends > 40, `admittedSpends=${totals.admittedSpends}`);
    assert.ok(totals.settledReservations > 15, `settledReservations=${totals.settledReservations}`);
    assert.ok(totals.releasedReservations > 10, `releasedReservations=${totals.releasedReservations}`);
    assert.ok(totals.voidedSpends > 15, `voidedSpends=${totals.voidedSpends}`);
    assert.ok(totals.rejectedOverBudget > 15, `rejectedOverBudget=${totals.rejectedOverBudget}`);
    assert.ok(totals.cooperativeReleases >= 10, `cooperativeReleases=${totals.cooperativeReleases}`);
    assert.ok(totals.unknownDebits >= 10, `unknownDebits=${totals.unknownDebits}`);
    assert.ok(totals.terminalResRejects >= 10, `terminalResRejects=${totals.terminalResRejects}`);
    assert.ok(totals.changedPayloadRejects >= 10, `changedPayloadRejects=${totals.changedPayloadRejects}`);
  } finally {
    await engine.close();
    safeRmDir(tmpDir);
  }
});

test("DST v0.5 budget_shadow #3: daemon restart & replay with REAL SQLite observations + ALL 4 mandatory negative controls", async () => {
  const tmpDir = shortTmpDir("ldst-v5-bs3-"), sock = path.join(tmpDir, "d.sock"), dbPath = path.join(tmpDir, "loopd.sqlite");
  let daemon: DaemonHandle | null = null;
  try {
    daemon = await spawnDaemon(sock, dbPath, ["--sweep-interval-ms", "0"]);
    const oracle = new BudgetShadowOracle(50), goalId = "g-restart-shadow";
    {
      const c = await UdsRpcClient.connect(sock);
      try {
        await c.callOk("goal.create", { id: goalId, title: "Restart shadow", status: "active" });
        await c.callOk("budget.configure", { goal_id: goalId, limit_units: 50 });
        const r1 = await c.callOk("budget.admit", { goal_id: goalId, units: 15, reserve: true, effect_id: "res-1" });
        oracle.recordReserve("res-1", null, 15, "15", r1);
        oracle.assertMatchesObservation(await observeBudgetLive(c, dbPath, goalId), "pre_restart_r1");
        const r2 = await c.callOk("budget.admit", { goal_id: goalId, units: 10, reserve: true, effect_id: "res-2" });
        oracle.recordReserve("res-2", null, 10, "10", r2);
        oracle.assertMatchesObservation(await observeBudgetLive(c, dbPath, goalId), "pre_restart_r2");
        const sp1 = await c.callOk("budget.spend", { goal_id: goalId, effect_id: "sp-1", units: 12, reservation_effect_id: "res-1" });
        oracle.recordSpend("sp-1", 12, "12", ["res-1"], sp1);
        oracle.assertMatchesObservation(await observeBudgetLive(c, dbPath, goalId), "pre_restart_sp1");
      } finally { c.close(); }
    }

    // Restart live daemon WITHOUT rebuilding oracle; inspect ACTUAL SQLite rows BEFORE and AFTER each replay!
    await stopDaemon(sock, daemon);
    daemon = await spawnDaemon(sock, dbPath, ["--sweep-interval-ms", "0"]);

    let preReleaseObs: BudgetObservation;
    let postReleaseObs: BudgetObservation;
    {
      const c = await UdsRpcClient.connect(sock);
      try {
        oracle.assertMatchesObservation(await observeBudgetLive(c, dbPath, goalId), "post_restart_before_replay");
        const repR2 = await c.callOk("budget.admit", { goal_id: goalId, units: 10, reserve: true, effect_id: "res-2" });
        assert.equal(repR2.replayed, true);
        assert.deepEqual(stripReplayed(repR2), stripReplayed(oracle.reservations.get("res-2")!.originalResult!));
        oracle.assertMatchesObservation(await observeBudgetLive(c, dbPath, goalId), "post_restart_after_repR2");
        const repSp1 = await c.callOk("budget.spend", { goal_id: goalId, effect_id: "sp-1", units: 12, reservation_effect_id: "res-1" });
        assert.equal(repSp1.replayed, true);
        assert.deepEqual(stripReplayed(repSp1), stripReplayed(oracle.spends.get("sp-1")!.originalResult!));

        preReleaseObs = await observeBudgetLive(c, dbPath, goalId);
        oracle.assertMatchesObservation(preReleaseObs, "post_restart_after_repSp1");

        await c.callOk("budget.release", { effect_id: "res-2" });
        oracle.recordReleaseById("res-2");
        postReleaseObs = await observeBudgetLive(c, dbPath, goalId);
        oracle.assertMatchesObservation(postReleaseObs, "post_release_live");
      } finally { c.close(); }
    }

    // Gate 0 Sec 6.5 ALL 4 mandatory negative controls using the exact same comparison routine on observed snapshots!
    assert.throws(() => oracle.assertMatchesObservation(preReleaseObs, "neg_omit_release"), /reserved=|active reservation/);
    assert.throws(() => oracle.assertMatchesObservation({ ...postReleaseObs, spent_units: postReleaseObs.spent_units + 12, remaining_units: postReleaseObs.remaining_units - 12, active_entries: [...postReleaseObs.active_entries, ["sp-dup", 12]] }, "neg_double_spend"), /spent=/);
    const oracle3 = new BudgetShadowOracle(50);
    oracle3.recordReserve("res-X", null, 10, "10");
    oracle3.recordReserve("res-Y", null, 10, "10");
    oracle3.recordReleaseById("res-X");
    assert.throws(() => oracle3.assertMatchesObservation({
      limit_units: 50, spent_units: 0, reserved_units: 10, remaining_units: 40,
      active_reservation_ids: ["res-X"], settled_reservation_ids: [], released_reservation_ids: ["res-Y"],
      active_entries: [], voided_entry_ids: [],
    }, "neg_wrong_expiry"), /active reservation set mismatch/);
    assert.throws(() => oracle.assertMatchesObservation({ ...postReleaseObs, remaining_units: postReleaseObs.remaining_units + 1 }, "neg_extra_avail"), /available=/);
  } finally {
    await stopDaemon(sock, daemon);
    safeRmDir(tmpDir);
  }
});
