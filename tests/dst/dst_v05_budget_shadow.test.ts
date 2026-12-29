import assert from "node:assert/strict";
import path from "node:path";
import type { DatabaseSync } from "node:sqlite";
import test from "node:test";

import { errorCode, openRealLoopdEngine, runDstTraces, unwrapObj, type RpcCall, type WalEngineLike } from "./rng.ts";
import { safeRmDir, shortTmpDir, spawnDaemon, stopDaemon, UdsRpcClient, withRoDb, type DaemonHandle } from "./uds_harness.ts";
import { VirtualClock } from "./virtual_clock.ts";

type ReservationState = "active" | "settled" | "released";
interface ShadowReservation { effectId: string; turnId: string | null; units: number; state: ReservationState; signature: string; originalResult: Record<string, unknown> | null; createdMs: number; }
interface ShadowSpend { effectId: string; turnId: string | null; units: number; voided: boolean; signature: string; originalResult: Record<string, unknown> | null; }
interface BudgetObservation {
  limit_units: number; spent_units: number; reserved_units: number; remaining_units: number;
  overrun_units: number; over_budget: boolean;
  active_reservation_ids: readonly string[]; settled_reservation_ids: readonly string[]; released_reservation_ids: readonly string[];
  active_entries: ReadonlyArray<readonly [string, number]>; voided_entry_ids: readonly string[];
}

const stripReplayed = (o: Record<string, unknown>): Record<string, unknown> => { const c = { ...o }; delete c.replayed; return c; };
const rejCode = (fn: () => Promise<unknown>, code: string) => assert.rejects(fn, (e: unknown) => errorCode(e) === code);

/** Pure-JS independent Map reference oracle (Sec 6.5; zero kernel imports). */
class BudgetShadowOracle {
  limit: number;
  readonly reservations = new Map<string, ShadowReservation>();
  readonly spends = new Map<string, ShadowSpend>();
  readonly turnStatus = new Map<string, "running" | "settled">();
  admittedReserves = 0; admittedSpends = 0; admittedOverrunSpends = 0; settledReservations = 0; releasedReservations = 0;
  voidedSpends = 0; rejectedOverBudget = 0; rejectedMissingReservation = 0; rejectedDebtAdmissions = 0;
  unknownConservativeDebits = 0; cooperativeReleases = 0; terminalResRejects = 0; changedPayloadRejects = 0;

  constructor(limit: number) { this.limit = limit; }

  effectiveSpent(): number { let s = 0; for (const x of this.spends.values()) if (!x.voided) s += x.units; return s; }
  outstandingReserved(): number { let s = 0; for (const r of this.reservations.values()) if (r.state === "active") s += r.units; return s; }
  rawHeadroom(): number { return this.limit - this.effectiveSpent() - this.outstandingReserved(); }
  available(): number { return Math.max(0, this.rawHeadroom()); }
  overrunUnits(): number { return Math.max(0, this.effectiveSpent() - this.limit); }
  isOverBudget(): boolean { return this.effectiveSpent() > this.limit; }
  canAdmit(units: number, settlingReservedUnits = 0): boolean {
    return units <= this.limit - this.effectiveSpent() - (this.outstandingReserved() - settlingReservedUnits);
  }
  canConfigure(newLimit: number): boolean { return newLimit >= this.effectiveSpent() + this.outstandingReserved(); }
  recordConfigure(newLimit: number): void {
    assert.ok(this.canConfigure(newLimit), `oracle: configure ${newLimit} below commitment`);
    this.limit = newLimit;
  }
  activeReservationsForTurn(turnId: string): ShadowReservation[] { return [...this.reservations.values()].filter((r) => r.state === "active" && r.turnId === turnId); }
  reservationIdsInState(st: ReservationState): string[] { return [...this.reservations.values()].filter((r) => r.state === st).map((r) => r.effectId).sort(); }
  activeEntryAmounts(): Array<[string, number]> { return [...this.spends.values()].filter((s) => !s.voided).map((s) => [s.effectId, s.units] as [string, number]).sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0)); }
  voidedSpendIds(): string[] { return [...this.spends.values()].filter((s) => s.voided).map((s) => s.effectId).sort(); }

  registerTurn(turnId: string): void { this.turnStatus.set(turnId, "running"); }
  recordReserve(effectId: string, turnId: string | null, units: number, signature: string, originalResult: Record<string, unknown> | null = null, createdMs = 0): void {
    this.reservations.set(effectId, { effectId, turnId, units, state: "active", signature, originalResult, createdMs });
    this.admittedReserves += 1;
  }
  recordSpend(effectId: string, units: number, signature: string, settledIds: readonly string[], originalResult: Record<string, unknown> | null = null, turnId: string | null = null): void {
    for (const rid of settledIds) {
      const res = this.reservations.get(rid);
      assert.ok(res && res.state === "active", `oracle: settling non-active reservation ${rid}`);
      res.state = "settled";
      this.settledReservations += 1;
    }
    this.spends.set(effectId, { effectId, turnId, units, voided: false, signature, originalResult });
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
    const actives = this.activeReservationsForTurn(turnId)
      .sort((a, b) => (a.createdMs - b.createdMs) || (a.effectId < b.effectId ? -1 : a.effectId > b.effectId ? 1 : 0));
    if (actives.length === 0) return 0;
    let priorSpent = 0, priorSettled = 0;
    for (const s of this.spends.values()) if (!s.voided && s.turnId === turnId) priorSpent += s.units;
    for (const r of this.reservations.values()) if (r.turnId === turnId && r.state === "settled") priorSettled += r.units;
    let credit = Math.max(0, priorSpent - priorSettled), debited = 0;
    for (const r of actives) {
      r.state = "settled";
      const used = Math.min(credit, r.units);
      credit -= used;
      const charge = Math.max(0, r.units - used);
      if (charge > 0) {
        const entryId = `unknown:${r.effectId}`;
        this.spends.set(entryId, { effectId: entryId, turnId, units: charge, voided: false, signature: String(charge), originalResult: null });
        this.unknownConservativeDebits += 1;
        debited += charge;
      }
    }
    return debited;
  }
  recordVoid(effectId: string): void {
    const rec = this.spends.get(effectId);
    assert.ok(rec && !rec.voided, `oracle: voiding invalid spend ${effectId}`);
    rec.voided = true;
    this.voidedSpends += 1;
  }

  /** Pure comparison routine used by BOTH positive traces AND all mandatory negative controls. */
  assertMatchesObservation(obs: BudgetObservation, label: string): void {
    const expSpent = this.effectiveSpent(), expReserved = this.outstandingReserved(), expAvail = this.available();
    const expOverrun = this.overrunUnits(), expOver = this.isOverBudget();
    assert.ok(expSpent >= 0 && expReserved >= 0 && expAvail >= 0 && expOverrun >= 0, `${label}: negative shadow invariant`);
    assert.equal(obs.limit_units, this.limit, `${label}: limit mismatch`);
    assert.equal(obs.spent_units, expSpent, `${label}: spent=${obs.spent_units} != oracle=${expSpent}`);
    assert.equal(obs.reserved_units, expReserved, `${label}: reserved=${obs.reserved_units} != oracle=${expReserved}`);
    assert.equal(obs.remaining_units, expAvail, `${label}: available=${obs.remaining_units} != oracle=${expAvail}`);
    assert.equal(obs.overrun_units, expOverrun, `${label}: overrun=${obs.overrun_units} != oracle=${expOverrun}`);
    assert.equal(obs.over_budget, expOver, `${label}: over_budget=${obs.over_budget} != oracle=${expOver}`);
    assert.deepEqual([...obs.active_reservation_ids].sort(), this.reservationIdsInState("active"), `${label}: active reservation set mismatch`);
    assert.deepEqual([...obs.settled_reservation_ids].sort(), this.reservationIdsInState("settled"), `${label}: settled reservation set mismatch`);
    assert.deepEqual([...obs.released_reservation_ids].sort(), this.reservationIdsInState("released"), `${label}: released reservation set mismatch`);
    const sortedObs = [...obs.active_entries].map(([k, v]) => [k, v] as [string, number]).sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
    assert.deepEqual(sortedObs, this.activeEntryAmounts(), `${label}: nonvoid effect->amount map mismatch`);
    assert.deepEqual([...obs.voided_entry_ids].sort(), this.voidedSpendIds(), `${label}: voided spend set mismatch`);
  }

  assertAdmissionMatches(obs: { requested_units: number; admitted: boolean }, label: string): void {
    const expected = this.canAdmit(obs.requested_units);
    assert.equal(obs.admitted, expected, `${label}: admission=${obs.admitted} != oracle=${expected} (spent=${this.effectiveSpent()}, reserved=${this.outstandingReserved()}, limit=${this.limit}, req=${obs.requested_units})`);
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
    overrun_units: Number(st.overrun_units), over_budget: Boolean(st.over_budget),
    active_reservation_ids: sql.active, settled_reservation_ids: sql.settled,
    released_reservation_ids: sql.released, active_entries: sql.activeEntries, voided_entry_ids: sql.voidedIds,
  };
}
const observeBudget = async (call: RpcCall, engine: WalEngineLike, goalId: string) =>
  buildObs(unwrapObj(await call("budget.status", { goal_id: goalId }), "budget"), engine.read((db) => queryBudgetTables(db, goalId)));
const observeBudgetLive = async (c: UdsRpcClient, dbPath: string, goalId: string) =>
  buildObs(unwrapObj(await c.callOk("budget.status", { goal_id: goalId }), "budget"), withRoDb(dbPath, (db) => queryBudgetTables(db, goalId)));

async function spawnLeasedTurn(
  call: RpcCall, clock: VirtualClock, o: BudgetShadowOracle, g: string, pfx: string, trace: number, idx: number, ttlMs: number,
) {
  const taskId = `${pfx}t-${trace}-${idx}`, turnId = `${pfx}turn-${trace}-${idx}`, owner = `${pfx}w-${idx}`, expectedExpiryMs = clock.ms + ttlMs;
  await call("task.add", { id: taskId, goal_id: g, title: taskId, max_attempts: 3 });
  const lRes = unwrapObj(await call("lease.acquire", { resource_key: `task:${taskId}`, owner, ttl_ms: ttlMs }), "lease");
  assert.equal(Number(lRes.expires_at_ms), expectedExpiryMs, "daemon lease expiry != independent clock + ttl");
  const token = Number(lRes.fencing_token);
  await call("task.claim", { id: taskId, owner, fencing_token: token });
  await call("turn.begin", { id: turnId, goal_id: g, task_id: taskId, agent_id: owner });
  o.registerTurn(turnId);
  return { taskId, turnId, owner, token, expectedExpiryMs };
}

test("DST v0.5 budget_shadow #1: exact concurrent 7+2+2 reserve race, terminal-res rejection & changed-payload spend", async () => {
  const tmpDir = shortTmpDir("ldst-v5-bs1-"), clock = new VirtualClock(1_700_500_000_000);
  const { engine, call } = await openRealLoopdEngine(path.join(tmpDir, "bs1.sqlite"), clock.now, { flushDelayMs: 0, maxBatchSize: 64 });
  try {
    const g = "g-race", o = new BudgetShadowOracle(10);
    const chk = async (l: string) => o.assertMatchesObservation(await observeBudget(call, engine, g), l);
    const ad = (p: Record<string, unknown>) => call("budget.admit", { goal_id: g, ...p });
    const sp = (p: Record<string, unknown>) => call("budget.spend", { goal_id: g, ...p });
    await call("goal.create", { id: g, title: "Exact reserve race", status: "active" });
    await call("budget.configure", { goal_id: g, limit_units: 10 });

    const r0 = await ad({ units: 7, reserve: true, effect_id: "r0" });
    assert.equal(r0.reserved, true); o.recordReserve("r0", null, 7, "7", r0); await chk("after_r0");

    // Two concurrent 2-unit reserves with 3 available -> EXACTLY 1 wins!
    const race = await Promise.allSettled([ad({ units: 2, reserve: true, effect_id: "rA" }), ad({ units: 2, reserve: true, effect_id: "rB" })]);
    const winners: Array<{ id: string; res: Record<string, unknown> }> = [], losers: unknown[] = [];
    race.forEach((r, i) => { const id = i === 0 ? "rA" : "rB"; if (r.status === "fulfilled") winners.push({ id, res: r.value }); else losers.push(r.reason); });
    assert.equal(winners.length, 1); assert.equal(losers.length, 1); assert.equal(errorCode(losers[0]), "BUDGET_EXCEEDED");
    o.recordReserve(winners[0]!.id, null, 2, "2", winners[0]!.res); await chk("after_race");

    // Partial spend settles r0; changed-payload spend on sp0 fails CONFLICT; spending settled r0 fails CONFLICT!
    const sp0 = await sp({ effect_id: "sp0", units: 5, reservation_effect_id: "r0" });
    o.recordSpend("sp0", 5, "5", ["r0"], sp0); await chk("after_sp0");
    const sp0Rep = await sp({ effect_id: "sp0", units: 5, reservation_effect_id: "r0" });
    assert.equal(sp0Rep.replayed, true); assert.deepEqual(stripReplayed(sp0Rep), stripReplayed(sp0)); await chk("after_sp0_replay");
    await rejCode(() => sp({ effect_id: "sp0", units: 6, reservation_effect_id: "r0" }), "CONFLICT"); await chk("after_sp0_changed");
    await rejCode(() => sp({ effect_id: "sp-reuse-r0", units: 1, reservation_effect_id: "r0" }), "CONFLICT"); await chk("after_spend_settled");
    await rejCode(() => call("budget.release", { effect_id: "r0" }), "CONFLICT"); await chk("after_release_settled");

    await call("budget.release", { effect_id: winners[0]!.id }); o.recordReleaseById(winners[0]!.id); await chk("after_release_winner");
    assert.equal((await call("budget.release", { effect_id: winners[0]!.id })).already_released, true); await chk("after_release_idem");
    await rejCode(() => sp({ effect_id: "sp-reuse-rel", units: 1, reservation_effect_id: winners[0]!.id }), "CONFLICT"); await chk("after_spend_released");

    await call("budget.void", { effect_id: "sp0", reason: "refund" }); o.recordVoid("sp0"); await chk("after_void_sp0");
    await rejCode(() => call("budget.void", { effect_id: "sp0" }), "CONFLICT"); await chk("after_double_void");

    // Liveness: full capacity (10) can now be admitted again (observe unchanged state after advisory admit)!
    assert.equal((await ad({ units: 10 })).admitted, true); await chk("after_advisory_admit");
    const fullCap = await ad({ units: 10, reserve: true, effect_id: "r-full" });
    assert.equal(fullCap.reserved, true); o.recordReserve("r-full", null, 10, "10", fullCap); await chk("liveness_full_cap");
  } finally { await engine.close(); safeRmDir(tmpDir); }
});

test("DST v0.5 budget_shadow #2: 80-trace randomized interleavings vs independent Map oracle + per-RPC checks + liveness", async () => {
  const tmpDir = shortTmpDir("ldst-v5-bs2-"), clock = new VirtualClock(1_700_600_000_000);
  const { engine, call } = await openRealLoopdEngine(path.join(tmpDir, "bs2.sqlite"), clock.now, { flushDelayMs: 0, maxBatchSize: 64 });
  const tot = { rsv: 0, sp: 0, set: 0, rel: 0, v: 0, rej: 0, coop: 0, unk: 0, term: 0, chg: 0 };
  try {
    await runDstTraces("v05_budget_shadow_80", 80, async (ctx) => {
      clock.advance(10);
      const g = `g-bo-${ctx.trace}`, lim = ctx.rng.int(18, 56), o = new BudgetShadowOracle(lim);
      const ad = (p: Record<string, unknown>) => call("budget.admit", { goal_id: g, ...p });
      const sp = (p: Record<string, unknown>) => call("budget.spend", { goal_id: g, ...p });
      await call("goal.create", { id: g, title: g, status: "active" });
      await call("budget.configure", { goal_id: g, limit_units: lim });
      const chk = async (l: string) => o.assertMatchesObservation(await observeBudget(call, engine, g), `t=${ctx.trace} ${l}`);
      const live: Array<{ taskId: string; turnId: string; owner: string; token: number; expectedExpiryMs: number }> = [];
      const settled: string[] = [], allRes: string[] = [];
      for (let i = 1; i <= 3; i += 1) live.push(await spawnLeasedTurn(call, clock, o, g, "", ctx.trace, i, ctx.rng.int(40, 120)));

      let opSeq = 0;
      const tryRes = async (turnId: string, units: number): Promise<void> => {
        const effId = `res-${ctx.trace}-${++opSeq}`, p = { units, reserve: true, effect_id: effId, turn_id: turnId };
        if (o.canAdmit(units)) { const out = await ad(p); assert.equal(out.reserved, true); assert.equal(out.replayed, false); o.recordReserve(effId, turnId, units, `${units}|${turnId}`, out); allRes.push(effId); }
        else { await rejCode(() => ad(p), "BUDGET_EXCEEDED"); o.rejectedOverBudget += 1; }
        await chk(`rsv_t(${opSeq})`);
      };

      for (let step = 0, steps = ctx.rng.int(18, 24); step < steps; step += 1) {
        opSeq += 1;
        const a = ctx.rng.weighted([
          { value: "ad_rd", weight: 8 }, { value: "rsv", weight: 22 }, { value: "rsv_rep", weight: 7 }, { value: "sp_std", weight: 12 },
          { value: "sp_set", weight: 12 }, { value: "sp_rep", weight: 7 }, { value: "sp_term", weight: 6 }, { value: "rel", weight: 7 },
          { value: "void", weight: 7 }, { value: "coop", weight: 5 }, { value: "unk", weight: 4 }, { value: "late", weight: 3 },
        ]);
        if (a === "ad_rd") {
          const u = ctx.rng.int(1, lim + 5), out = await ad({ units: u });
          assert.equal(out.admitted, o.canAdmit(u)); assert.equal(Number(out.remaining_units), o.available());
        } else if (a === "rsv") {
          const eid = `res-${ctx.trace}-${opSeq}`, u = ctx.rng.int(1, Math.max(2, Math.ceil(lim * 0.4)));
          const tRef = live.length > 0 && ctx.rng.bool(0.75) ? ctx.rng.pick(live).turnId : null;
          const p: Record<string, unknown> = { units: u, reserve: true, effect_id: eid, ...(tRef ? { turn_id: tRef } : {}) };
          if (o.canAdmit(u)) { const out = await ad(p); assert.equal(out.reserved, true); assert.equal(out.replayed, false); o.recordReserve(eid, tRef, u, `${u}|${tRef ?? ""}`, out); allRes.push(eid); }
          else { await rejCode(() => ad(p), "BUDGET_EXCEEDED"); o.rejectedOverBudget += 1; }
        } else if (a === "rsv_rep" && allRes.length > 0) {
          const rec = o.reservations.get(ctx.rng.pick(allRes))!, [uS, tS] = rec.signature.split("|"), u = Number(uS);
          const p: Record<string, unknown> = { units: u, reserve: true, effect_id: rec.effectId, ...(tS ? { turn_id: tS } : {}) };
          const rep = await ad(p); assert.equal(rep.replayed, true);
          if (rec.originalResult) assert.deepEqual(stripReplayed(rep), stripReplayed(rec.originalResult));
          await chk(`s=${step}:rsv_rep`);
          await rejCode(() => ad({ ...p, units: u + 1 }), "CONFLICT"); o.changedPayloadRejects += 1;
        } else if (a === "sp_std") {
          const eid = `sp-${ctx.trace}-${opSeq}`, u = ctx.rng.int(1, Math.max(2, Math.ceil(lim * 0.35)));
          if (o.canAdmit(u)) {
            const out = await sp({ effect_id: eid, units: u }); assert.equal(out.replayed, false); o.recordSpend(eid, u, String(u), [], out);
            await chk(`s=${step}:sp_std`);
            const rep = await sp({ effect_id: eid, units: u }); assert.equal(rep.replayed, true); assert.deepEqual(stripReplayed(rep), stripReplayed(out));
          } else { await rejCode(() => sp({ effect_id: eid, units: u }), "BUDGET_EXCEEDED"); o.rejectedOverBudget += 1; }
        } else if (a === "sp_set") {
          const acts = [...o.reservations.values()].filter((r) => r.state === "active");
          if (acts.length > 0) {
            const r = ctx.rng.pick(acts), eid = `sps-${ctx.trace}-${opSeq}`, u = ctx.rng.int(0, r.units + 4);
            if (o.canAdmit(u, r.units)) { const out = await sp({ effect_id: eid, units: u, reservation_effect_id: r.effectId }); assert.equal(Number(out.settled_reserved_units), r.units); o.recordSpend(eid, u, `${u}|${r.effectId}`, [r.effectId], out); }
            else { await rejCode(() => sp({ effect_id: eid, units: u, reservation_effect_id: r.effectId }), "BUDGET_EXCEEDED"); o.rejectedOverBudget += 1; }
          }
        } else if (a === "sp_rep") {
          const ex = [...o.spends.values()].filter((s) => !s.effectId.startsWith("unknown:"));
          if (ex.length > 0) {
            const rec = ctx.rng.pick(ex), [uS, rR] = rec.signature.split("|"), u = Number(uS);
            const p: Record<string, unknown> = { effect_id: rec.effectId, units: u, ...(rR ? { reservation_effect_id: rR } : {}) };
            const rep = await sp(p); assert.equal(rep.replayed, true);
            if (rec.originalResult) assert.deepEqual(stripReplayed(rep), stripReplayed(rec.originalResult));
            await chk(`s=${step}:sp_rep`);
            await rejCode(() => sp({ ...p, units: u + 1 }), "CONFLICT"); o.changedPayloadRejects += 1;
          }
        } else if (a === "sp_term") {
          const terms = [...o.reservations.values()].filter((r) => r.state !== "active");
          if (terms.length > 0) { await rejCode(() => sp({ effect_id: `spt-${ctx.trace}-${opSeq}`, units: 1, reservation_effect_id: ctx.rng.pick(terms).effectId }), "CONFLICT"); o.terminalResRejects += 1; }
        } else if (a === "rel" && allRes.length > 0) {
          const rec = o.reservations.get(ctx.rng.pick(allRes))!;
          if (rec.state === "active") { assert.equal(Number((await call("budget.release", { effect_id: rec.effectId })).released_count), 1); o.recordReleaseById(rec.effectId); }
          else if (rec.state === "released") assert.equal((await call("budget.release", { effect_id: rec.effectId })).already_released, true);
          else await rejCode(() => call("budget.release", { effect_id: rec.effectId }), "CONFLICT");
        } else if (a === "void") {
          const ex = [...o.spends.values()].filter((s) => !s.effectId.startsWith("unknown:"));
          if (ex.length > 0) {
            const rec = ctx.rng.pick(ex);
            if (!rec.voided) { assert.equal((await call("budget.void", { effect_id: rec.effectId })).voided, true); o.recordVoid(rec.effectId); }
            else await rejCode(() => call("budget.void", { effect_id: rec.effectId }), "CONFLICT");
          }
        } else if (a === "coop" && live.length > 0) {
          const t = live.shift()!;
          if (o.activeReservationsForTurn(t.turnId).length === 0 && o.available() >= 2) await tryRes(t.turnId, 2);
          await call("turn.settle", { turn_id: t.turnId, effect_id: `coop-fail-${ctx.trace}-${opSeq}`, status: "failed", failure_class: "retryable", fencing_token: t.token });
          o.recordCooperativeTurnClose(t.turnId); settled.push(t.turnId);
        } else if (a === "unk" && live.length > 0) {
          const t = live.shift()!;
          if (o.activeReservationsForTurn(t.turnId).length === 0 && o.available() >= 2) await tryRes(t.turnId, 2);
          clock.set(Math.max(clock.ms, t.expectedExpiryMs + 1), "expire_unknown");
          await call("lease.sweep_expired", {}); o.recordOutcomeUnknownTurnClose(t.turnId); settled.push(t.turnId);
          for (let i = live.length - 1; i >= 0; i -= 1) if (live[i]!.expectedExpiryMs <= clock.ms) { o.recordOutcomeUnknownTurnClose(live[i]!.turnId); settled.push(live[i]!.turnId); live.splice(i, 1); }
        } else if (a === "late" && settled.length > 0) {
          await rejCode(() => ad({ units: 1, reserve: true, effect_id: `late-${ctx.trace}-${opSeq}`, turn_id: ctx.rng.pick(settled) }), "CONFLICT");
        }
        await chk(`s=${step}(${a})`);
      }

      for (const r of [...o.reservations.values()]) if (r.state === "active") { await call("budget.release", { effect_id: r.effectId }); o.recordReleaseById(r.effectId); await chk(`rel(${r.effectId})`); }
      if (o.available() > 0) {
        const av = o.available(), probe = await ad({ units: av, reserve: true, effect_id: `liveness-${ctx.trace}` });
        assert.equal(probe.reserved, true); o.recordReserve(`liveness-${ctx.trace}`, null, av, String(av), probe); await chk("liveness");
      }
      tot.rsv += o.admittedReserves; tot.sp += o.admittedSpends; tot.set += o.settledReservations; tot.rel += o.releasedReservations;
      tot.v += o.voidedSpends; tot.rej += o.rejectedOverBudget; tot.coop += o.cooperativeReleases; tot.unk += o.unknownConservativeDebits;
      tot.term += o.terminalResRejects; tot.chg += o.changedPayloadRejects;
    });
    assert.equal(engine.stats().busyErrors, 0);
    for (const [k, min] of [["rsv", 51], ["sp", 41], ["set", 16], ["rel", 11], ["v", 16], ["rej", 16], ["coop", 10], ["unk", 10], ["term", 10], ["chg", 10]] as const) {
      assert.ok(tot[k] >= min, `${k}=${tot[k]} < ${min}`);
    }
  } finally { await engine.close(); safeRmDir(tmpDir); }
});

test("DST v0.5 budget_shadow #3: daemon restart & replay with REAL SQLite observations + ALL 4 mandatory negative controls", async () => {
  const tmpDir = shortTmpDir("ldst-v5-bs3-"), sock = path.join(tmpDir, "d.sock"), dbPath = path.join(tmpDir, "loopd.sqlite");
  let daemon: DaemonHandle | null = null;
  try {
    daemon = await spawnDaemon(sock, dbPath, ["--sweep-interval-ms", "0"]);
    const o = new BudgetShadowOracle(50), g = "g-restart-shadow";
    {
      const c = await UdsRpcClient.connect(sock);
      try {
        await c.callOk("goal.create", { id: g, title: g, status: "active" }); await c.callOk("budget.configure", { goal_id: g, limit_units: 50 });
        for (const [id, u] of [["res-1", 15], ["res-2", 10]] as const) {
          o.recordReserve(id, null, u, String(u), await c.callOk("budget.admit", { goal_id: g, units: u, reserve: true, effect_id: id }));
          o.assertMatchesObservation(await observeBudgetLive(c, dbPath, g), `pre_${id}`);
        }
        o.recordSpend("sp-1", 12, "12", ["res-1"], await c.callOk("budget.spend", { goal_id: g, effect_id: "sp-1", units: 12, reservation_effect_id: "res-1" }));
        o.assertMatchesObservation(await observeBudgetLive(c, dbPath, g), "pre_sp1");
      } finally { c.close(); }
    }
    await stopDaemon(sock, daemon); daemon = await spawnDaemon(sock, dbPath, ["--sweep-interval-ms", "0"]);
    let preRel: BudgetObservation, postRel: BudgetObservation;
    {
      const c = await UdsRpcClient.connect(sock);
      try {
        o.assertMatchesObservation(await observeBudgetLive(c, dbPath, g), "post_rst");
        const repR2 = await c.callOk("budget.admit", { goal_id: g, units: 10, reserve: true, effect_id: "res-2" });
        assert.equal(repR2.replayed, true); assert.deepEqual(stripReplayed(repR2), stripReplayed(o.reservations.get("res-2")!.originalResult!));
        o.assertMatchesObservation(await observeBudgetLive(c, dbPath, g), "post_repR2");
        const repSp1 = await c.callOk("budget.spend", { goal_id: g, effect_id: "sp-1", units: 12, reservation_effect_id: "res-1" });
        assert.equal(repSp1.replayed, true); assert.deepEqual(stripReplayed(repSp1), stripReplayed(o.spends.get("sp-1")!.originalResult!));
        preRel = await observeBudgetLive(c, dbPath, g); o.assertMatchesObservation(preRel, "post_repSp1");
        await c.callOk("budget.release", { effect_id: "res-2" }); o.recordReleaseById("res-2");
        postRel = await observeBudgetLive(c, dbPath, g); o.assertMatchesObservation(postRel, "post_rel");
      } finally { c.close(); }
    }
    // Gate 0 Sec 6.5 ALL 4 mandatory negative controls using the exact same comparison routine on observed snapshots!
    assert.throws(() => o.assertMatchesObservation(preRel, "neg_omit_release"), /reserved=|active reservation/);
    assert.throws(() => o.assertMatchesObservation({ ...postRel, spent_units: postRel.spent_units + 12, remaining_units: postRel.remaining_units - 12, active_entries: [...postRel.active_entries, ["sp-dup", 12]] }, "neg_double_spend"), /spent=/);
    const o3 = new BudgetShadowOracle(50); o3.recordReserve("res-X", null, 10, "10"); o3.recordReserve("res-Y", null, 10, "10"); o3.recordReleaseById("res-X");
    assert.throws(() => o3.assertMatchesObservation({ limit_units: 50, spent_units: 0, reserved_units: 10, remaining_units: 40, overrun_units: 0, over_budget: false, active_reservation_ids: ["res-X"], settled_reservation_ids: [], released_reservation_ids: ["res-Y"], active_entries: [], voided_entry_ids: [] }, "neg_wrong_expiry"), /active reservation set mismatch/);
    assert.throws(() => o.assertMatchesObservation({ ...postRel, remaining_units: postRel.remaining_units + 1 }, "neg_extra_avail"), /available=/);
  } finally { await stopDaemon(sock, daemon); safeRmDir(tmpDir); }
});

test("DST v0.5.2 budget_shadow #4: 60-trace monotonic overrun oracle, live restart/replay & all 6 mandatory overrun negative controls", async () => {
  const tmpDir = shortTmpDir("ldst-v52-bs4-"), clock = new VirtualClock(1_700_700_000_000);
  const { engine, call } = await openRealLoopdEngine(path.join(tmpDir, "bs4.sqlite"), clock.now, { flushDelayMs: 0, maxBatchSize: 64 });
  const tot = { ovSp: 0, debtSp: 0, debtAd: 0, zDebtAd: 0, noRes: 0, unkDebt: 0, voidDebt: 0, cfgClr: 0, capDen: 0, flipDen: 0 };
  try {
    await runDstTraces("v052_budget_overrun_60", 60, async (ctx) => {
      clock.advance(10);
      const g = `g-ov-${ctx.trace}`, initLim = ctx.rng.int(16, 48), o = new BudgetShadowOracle(initLim);
      const ad = (p: Record<string, unknown>) => call("budget.admit", { goal_id: g, ...p });
      const sp = (p: Record<string, unknown>) => call("budget.spend", { goal_id: g, ...p });
      await call("goal.create", { id: g, title: g, status: "active" });
      await call("budget.configure", { goal_id: g, limit_units: initLim });
      const chk = async (l: string) => o.assertMatchesObservation(await observeBudget(call, engine, g), `t=${ctx.trace} ${l}`);
      const live: Array<{ turnId: string; token: number; expMs: number }> = [];
      for (let i = 1; i <= 3; i += 1) {
        const lt = await spawnLeasedTurn(call, clock, o, g, "o", ctx.trace, i, ctx.rng.int(40, 120));
        live.push({ turnId: lt.turnId, token: lt.token, expMs: lt.expectedExpiryMs });
      }
      for (let s = 0, n = ctx.rng.int(18, 24); s < n; s += 1) {
        const op = s + 1, act = ctx.rng.weighted([
          { value: "rsv", weight: 22 }, { value: "ad", weight: 12 }, { value: "ov_id", weight: 18 }, { value: "ov_t", weight: 10 },
          { value: "ov_no", weight: 7 }, { value: "cap", weight: 8 }, { value: "rep", weight: 7 }, { value: "void", weight: 7 },
          { value: "rel", weight: 5 }, { value: "unk", weight: 5 }, { value: "cfg", weight: 5 },
        ]);
        if (act === "rsv") {
          const eid = `ro-${ctx.trace}-${op}`, u = ctx.rng.bool(0.18) ? 0 : ctx.rng.int(1, Math.max(2, Math.ceil(o.limit * 0.35)));
          const tRef = live.length > 0 && ctx.rng.bool(0.8) ? ctx.rng.pick(live).turnId : null;
          const p: Record<string, unknown> = { units: u, reserve: true, effect_id: eid, ...(tRef ? { turn_id: tRef } : {}) };
          if (o.canAdmit(u)) { const out = await ad(p); assert.equal(out.reserved, true); o.recordReserve(eid, tRef, u, `${u}|${tRef ?? ""}`, out, clock.ms); }
          else { await rejCode(() => ad(p), "BUDGET_EXCEEDED"); if (o.isOverBudget()) { tot.debtAd += 1; if (u === 0) tot.zDebtAd += 1; } }
        } else if (act === "ad") {
          const u = ctx.rng.bool(0.45) ? 0 : ctx.rng.int(1, o.limit + 10), out = await ad({ units: u });
          o.assertAdmissionMatches({ requested_units: u, admitted: Boolean(out.admitted) }, `t=${ctx.trace} ad(${u})`);
          assert.equal(Number(out.remaining_units), o.available());
          if (o.isOverBudget()) { assert.equal(out.admitted, false); tot.debtAd += 1; if (u === 0) tot.zDebtAd += 1; }
        } else if (act === "ov_id") {
          const acts = [...o.reservations.values()].filter((r) => r.state === "active");
          if (acts.length > 0) {
            const r = ctx.rng.pick(acts), eid = `spo-${ctx.trace}-${op}`, u = ctx.rng.bool(0.65) ? o.limit + ctx.rng.int(5, 60) : ctx.rng.int(0, r.units + 5);
            const tRef = r.turnId && ctx.rng.bool(0.6) ? r.turnId : null;
            const out = await sp({ effect_id: eid, units: u, reservation_effect_id: r.effectId, allow_overrun: true, ...(tRef ? { turn_id: tRef } : {}) });
            assert.equal(Number(out.settled_reserved_units), r.units);
            o.recordSpend(eid, u, `${u}|${r.effectId}|${tRef ?? ""}|1`, [r.effectId], out, tRef);
            tot.ovSp += 1; if (o.isOverBudget()) tot.debtSp += 1;
          }
        } else if (act === "ov_t" && live.length > 0) {
          const t = ctx.rng.pick(live), eid = `spot-${ctx.trace}-${op}`, acts = o.activeReservationsForTurn(t.turnId), u = o.limit + ctx.rng.int(1, 30);
          const p = { effect_id: eid, units: u, turn_id: t.turnId, allow_overrun: true };
          if (acts.length > 0) {
            const out = await sp(p);
            assert.equal(Number(out.settled_reserved_units), acts.reduce((a, r) => a + r.units, 0));
            o.recordSpend(eid, u, `${u}||${t.turnId}|1`, acts.map((r) => r.effectId), out, t.turnId);
            tot.ovSp += 1; if (o.isOverBudget()) tot.debtSp += 1;
          } else { await rejCode(() => sp(p), "CONFLICT"); tot.noRes += 1; }
        } else if (act === "ov_no") {
          await rejCode(() => sp({ effect_id: `spnr-${ctx.trace}-${op}`, units: 1, allow_overrun: true }), "CONFLICT"); tot.noRes += 1;
        } else if (act === "cap") {
          const eid = `spc-${ctx.trace}-${op}`, u = ctx.rng.int(1, o.limit + 15);
          const p: Record<string, unknown> = { effect_id: eid, units: u, ...(ctx.rng.bool(0.5) ? { allow_overrun: false } : {}) };
          if (o.canAdmit(u)) o.recordSpend(eid, u, `${u}|||0`, [], await sp(p));
          else { await rejCode(() => sp(p), "BUDGET_EXCEEDED"); tot.capDen += 1; }
        } else if (act === "rep") {
          const ex = [...o.spends.values()].filter((x) => !x.effectId.startsWith("unknown:"));
          if (ex.length > 0) {
            const rec = ctx.rng.pick(ex), [uS, rR, tR, ovS] = rec.signature.split("|"), wasOv = ovS === "1";
            const p: Record<string, unknown> = { effect_id: rec.effectId, units: Number(uS), ...(rR ? { reservation_effect_id: rR } : {}), ...(tR ? { turn_id: tR } : {}), ...(wasOv ? { allow_overrun: true } : {}) };
            const rep = await sp(p); assert.equal(rep.replayed, true);
            if (rec.originalResult) assert.deepEqual(stripReplayed(rep), stripReplayed(rec.originalResult));
            await chk(`s=${s}:rep`);
            const fl = { ...p }; if (wasOv) delete fl.allow_overrun; else fl.allow_overrun = true;
            await rejCode(() => sp(fl), "CONFLICT"); tot.flipDen += 1;
          }
        } else if (act === "void") {
          const vs = [...o.spends.values()].filter((x) => !x.voided && !x.effectId.startsWith("unknown:"));
          if (vs.length > 0) { const wd = o.isOverBudget(), rec = ctx.rng.pick(vs); await call("budget.void", { effect_id: rec.effectId, reason: "dst" }); o.recordVoid(rec.effectId); if (wd) tot.voidDebt += 1; }
        } else if (act === "rel") {
          const acts = [...o.reservations.values()].filter((r) => r.state === "active");
          if (acts.length > 0 && ctx.rng.bool(0.5)) { const r = ctx.rng.pick(acts); await call("budget.release", { effect_id: r.effectId }); o.recordReleaseById(r.effectId); }
          else if (live.length > 0) { const t = live.shift()!; await call("turn.settle", { turn_id: t.turnId, effect_id: `cf-${ctx.trace}-${op}`, status: "failed", failure_class: "retryable", fencing_token: t.token }); o.recordCooperativeTurnClose(t.turnId); }
        } else if (act === "unk" && live.length > 0) {
          const t = live.shift()!, wd = o.isOverBudget();
          clock.set(Math.max(clock.ms, t.expMs + 1), "expire_ov"); await call("lease.sweep_expired", {});
          if (o.recordOutcomeUnknownTurnClose(t.turnId) > 0 && wd) tot.unkDebt += 1;
          for (let i = live.length - 1; i >= 0; i -= 1) if (live[i]!.expMs <= clock.ms) {
            if (o.recordOutcomeUnknownTurnClose(live[i]!.turnId) > 0 && wd) tot.unkDebt += 1;
            live.splice(i, 1);
          }
        } else if (act === "cfg") {
          const wd = o.isOverBudget(), cur = o.effectiveSpent() + o.outstandingReserved();
          const nl = ctx.rng.bool(0.5) ? cur + ctx.rng.int(0, 20) : Math.max(0, cur - ctx.rng.int(1, 15));
          if (o.canConfigure(nl)) { await call("budget.configure", { goal_id: g, limit_units: nl }); o.recordConfigure(nl); if (wd && !o.isOverBudget()) tot.cfgClr += 1; }
          else await rejCode(() => call("budget.configure", { goal_id: g, limit_units: nl }), "BUDGET_EXCEEDED");
        }
        await chk(`s=${s}(${act})`);
      }
    });
    assert.equal(engine.stats().busyErrors, 0);
    for (const [k, min] of [["ovSp", 40], ["debtSp", 25], ["debtAd", 25], ["zDebtAd", 5], ["noRes", 20], ["voidDebt", 5], ["cfgClr", 5], ["capDen", 10], ["flipDen", 10], ["unkDebt", 2]] as const) {
      assert.ok(tot[k] >= min, `${k}=${tot[k]} < ${min}`);
    }
  } finally { await engine.close(); }

  // Live daemon restart/replay + ALL 6 mandatory Gate 0 §4.3 negative controls on real 1094/150 state.
  const sock = path.join(tmpDir, "d.sock"), dbPath = path.join(tmpDir, "live.sqlite");
  let daemon: DaemonHandle | null = null;
  try {
    daemon = await spawnDaemon(sock, dbPath, ["--sweep-interval-ms", "0"]);
    const g = "g-c4a", o = new BudgetShadowOracle(150);
    let sp1: Record<string, unknown>, sp2: Record<string, unknown>, obs: BudgetObservation;
    {
      const c = await UdsRpcClient.connect(sock);
      try {
        await c.callOk("goal.create", { id: g, title: g, status: "active" });
        await c.callOk("budget.configure", { goal_id: g, limit_units: 150 });
        for (const id of ["r1", "r2"]) o.recordReserve(id, null, 10, "10", await c.callOk("budget.admit", { goal_id: g, units: 10, reserve: true, effect_id: id }));
        o.assertMatchesObservation(await observeBudgetLive(c, dbPath, g), "c4a_ad");
        sp1 = await c.callOk("budget.spend", { goal_id: g, effect_id: "sp1", units: 357, reservation_effect_id: "r1", allow_overrun: true });
        o.recordSpend("sp1", 357, "357|r1||1", ["r1"], sp1);
        o.assertMatchesObservation(await observeBudgetLive(c, dbPath, g), "c4a_sp1");
        sp2 = await c.callOk("budget.spend", { goal_id: g, effect_id: "sp2", units: 737, reservation_effect_id: "r2", allow_overrun: true });
        o.recordSpend("sp2", 737, "737|r2||1", ["r2"], sp2);
        o.assertMatchesObservation(await observeBudgetLive(c, dbPath, g), "c4a_sp2");
      } finally { c.close(); }
    }
    await stopDaemon(sock, daemon); daemon = await spawnDaemon(sock, dbPath, ["--sweep-interval-ms", "0"]);
    {
      const c = await UdsRpcClient.connect(sock);
      try {
        o.assertMatchesObservation(await observeBudgetLive(c, dbPath, g), "c4a_rst");
        for (const [eid, u, rid, orig] of [["sp1", 357, "r1", sp1], ["sp2", 737, "r2", sp2]] as const) {
          const rep = await c.callOk("budget.spend", { goal_id: g, effect_id: eid, units: u, reservation_effect_id: rid, allow_overrun: true });
          assert.equal(rep.replayed, true); assert.deepEqual(stripReplayed(rep), stripReplayed(orig));
        }
        obs = await observeBudgetLive(c, dbPath, g); o.assertMatchesObservation(obs, "c4a_rep");
        o.assertAdmissionMatches({ requested_units: 0, admitted: Boolean((await c.callOk("budget.admit", { goal_id: g, units: 0 })).admitted) }, "c4a_ad0");
        await c.callErr("budget.admit", { goal_id: g, units: 0, reserve: true, effect_id: "rd0" }, "BUDGET_EXCEEDED");
        await c.callErr("budget.admit", { goal_id: g, units: 10, reserve: true, effect_id: "rd10" }, "BUDGET_EXCEEDED");
      } finally { c.close(); }
    }
    // All 6 mandatory §4.3 negative controls: 20 vs 1094, clamp 150, double-count 1114, zero debt, admit in debt, replay new debit.
    assert.throws(() => o.assertMatchesObservation({ ...obs, spent_units: 20, remaining_units: 130, overrun_units: 0, over_budget: false, active_entries: [["sp1", 10], ["sp2", 10]] }, "neg_20"), /spent=20 != oracle=1094/);
    assert.throws(() => o.assertMatchesObservation({ ...obs, spent_units: 150, overrun_units: 0, over_budget: false }, "neg_150"), /spent=150 != oracle=1094/);
    assert.throws(() => o.assertMatchesObservation({ ...obs, spent_units: 1114, overrun_units: 964 }, "neg_1114"), /spent=1114 != oracle=1094/);
    assert.throws(() => o.assertMatchesObservation({ ...obs, overrun_units: 0, over_budget: false }, "neg_0debt"), /overrun=0 != oracle=944/);
    assert.throws(() => o.assertAdmissionMatches({ requested_units: 10, admitted: true }, "neg_ad10"), /admission=true != oracle=false/);
    assert.throws(() => o.assertAdmissionMatches({ requested_units: 0, admitted: true }, "neg_ad0"), /admission=true != oracle=false/);
    assert.throws(() => o.assertMatchesObservation({ ...obs, spent_units: 1451, overrun_units: 1301, active_entries: [...obs.active_entries, ["sp1-dup", 357]] }, "neg_rep"), /spent=1451 != oracle=1094/);
  } finally { await stopDaemon(sock, daemon); safeRmDir(tmpDir); }
});
