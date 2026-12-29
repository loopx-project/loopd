import assert from "node:assert/strict";
import path from "node:path";
import test from "node:test";

import { canonicalJson, sha256Hex, type BudgetSpendResult, type BudgetStatusRecord } from "../src/primitives/index.ts";
import type { BudgetAdmitReadResult, BudgetAdmitReserveResult, BudgetReleaseResult } from "../src/primitives/budget.ts";
import { cleanupTempDir, createWalEnv, makeTempDir } from "./_helpers.ts";

const ADMIN = "b1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90";
const B_KEYS = ["goal_id", "limit_units", "over_budget", "overrun_units", "remaining_units", "reserved_units", "spent_units", "updated_at_ms"];
const SP_KEYS = ["budget", "entry", "replayed", "request_digest", "settled_reserved_units"];
const BOARD_KEYS = ["limit_units", "remaining_units", "reserved_units", "spent_units"];
type Env = ReturnType<typeof createWalEnv>;
type Obj = Record<string, unknown>;

const snapDb = (env: Env) => env.wal.read((db) => ({
  b: db.prepare("SELECT * FROM budgets ORDER BY goal_id").all(),
  r: db.prepare("SELECT * FROM budget_reservations ORDER BY effect_id").all(),
  e: db.prepare("SELECT * FROM budget_entries ORDER BY effect_id").all(),
  l: db.prepare("SELECT * FROM ledger_events ORDER BY seq").all(),
  i: db.prepare("SELECT * FROM idempotency_receipts ORDER BY effect_id").all(),
}));
async function rej(env: Env, _g: string, m: string, p: Obj, c: string, r?: string, tok?: string) {
  const before = snapDb(env);
  const err = await env.err(m, p, c, r, tok);
  assert.deepEqual(snapDb(env), before, `${m} ${c}/${r ?? ""} mutated DB`);
  return err;
}
const chkB = (b: BudgetStatusRecord, s: number, r: number, rem: number, ov: number, ob: boolean) => {
  assert.deepEqual(Object.keys(b).sort(), B_KEYS);
  assert.deepEqual([b.spent_units, b.reserved_units, b.remaining_units, b.overrun_units, b.over_budget], [s, r, rem, ov, ob]);
};
const mkGoal = async (env: Env, id: string, limit: number, turns: string[] = [], tok?: string, adm?: string) => {
  await env.call("goal.create", { id, title: id, status: "active" }, tok);
  await env.call("budget.configure", { goal_id: id, limit_units: limit }, adm ?? tok);
  for (const tid of turns) await env.call("turn.begin", { id: tid, goal_id: id, agent_id: "w1" });
};
const rsv = (env: Env, g: string, u: number, e: string, t?: string, tok?: string) =>
  env.call<BudgetAdmitReserveResult>("budget.admit", { goal_id: g, units: u, reserve: true, effect_id: e, ...(t ? { turn_id: t } : {}) }, tok);
const sp = (env: Env, g: string, eid: string, u: number, ex: Obj = {}, tok?: string) =>
  env.call<BudgetSpendResult>("budget.spend", { goal_id: g, effect_id: eid, units: u, ...ex }, tok);
const ov = (env: Env, g: string, eid: string, u: number, ex: Obj = {}, tok?: string) =>
  sp(env, g, eid, u, { allow_overrun: true, ...ex }, tok);
const rRef = (rid?: string, tid?: string): Obj => ({ ...(rid ? { reservation_effect_id: rid } : {}), ...(tid ? { turn_id: tid } : {}) });

test("v0.5.2 K01-K04: legacy capped, opted-in explicit/turn overrun & reservation eligibility", async () => {
  const env = createWalEnv(100_000);
  const rSp = (g: string, eid: string, u: number, ex: Obj, c: string, r?: string) =>
    rej(env, g, "budget.spend", { goal_id: g, effect_id: eid, units: u, ...ex }, c, r);
  try {
    await mkGoal(env, "g1", 150, ["t1", "t2", "t0", "trel"]);
    await mkGoal(env, "g2", 100, ["tm", "tsib", "td"]);
    for (const [g, u, e, t] of [["g1", 10, "r1", "t1"], ["g1", 10, "r2", "t2"], ["g1", 5, "rrel", "trel"], ["g2", 40, "rsib", "tsib"], ["g1", 5, "rown", undefined]] as const) await rsv(env, g, u, e, t);
    await env.call("budget.release", { effect_id: "rrel" });

    // K01: omitted, null & allow_overrun:false over-cap paths reject atomically.
    for (const f of [{}, { allow_overrun: false }, { allow_overrun: null }]) {
      for (const [e, u, x] of [["k1a", 126, {}], ["k1b", 136, rRef("r1")], ["k1c", 136, rRef(undefined, "t1")]] as const) await rSp("g1", e, u, { ...x, ...f }, "BUDGET_EXCEEDED");
    }

    // K04: eligibility rejections even when units=1 <= limit; isolated wrong-goal/released + dual-selector no-fallback.
    for (const [e, x, c, r] of [
      ["k4-free", {}, "CONFLICT", "ACTIVE_RESERVATION_REQUIRED"], ["k4-nores", rRef(undefined, "t0"), "CONFLICT", "ACTIVE_RESERVATION_REQUIRED"],
      ["k4-relt", rRef(undefined, "trel"), "CONFLICT", "ACTIVE_RESERVATION_REQUIRED"], ["k4-xgt", rRef(undefined, "tsib"), "CONFLICT", "ACTIVE_RESERVATION_REQUIRED"],
      ["k4-miss", rRef("nope", "t1"), "NOT_FOUND"], ["k4-rel-iso", rRef("rrel"), "CONFLICT"], ["k4-xg-iso", rRef("rsib"), "CONFLICT"],
      ["k4-relr", rRef("rrel", "t1"), "CONFLICT"], ["k4-xgr", rRef("rsib", "t1"), "CONFLICT"],
      ["k4-mis", rRef("r1", "t2"), "CONFLICT"], ["k4-own", rRef("rown", "t1"), "CONFLICT"],
    ] as Array<[string, Obj, string, string?]>) await rSp("g1", e, 1, { allow_overrun: true, ...x }, c, r);

    // Trusted-local ownerless hold works; rejected "k4-free" was NOT consumed.
    const spOwn = await ov(env, "g1", "k4-free", 0, rRef("rown"));
    assert.equal(spOwn.settled_reserved_units, 5); chkB(spOwn.budget, 0, 20, 130, 0, false);

    // K02: C4a-shaped explicit settlements (357 + 737 = 1094 on limit 150).
    const sp1 = await ov(env, "g1", "sp1", 357, rRef("r1", "t1"));
    assert.deepEqual(Object.keys(sp1).sort(), SP_KEYS); assert.equal(sp1.settled_reserved_units, 10); assert.equal(sp1.entry.effect_ref, "sp1");
    chkB(sp1.budget, 357, 10, 0, 207, true);
    await rSp("g1", "sp1-dup", 1, { allow_overrun: true, ...rRef("r1") }, "CONFLICT");
    await rSp("g1", "leg-d0", 0, rRef("r2"), "BUDGET_EXCEEDED");
    await rSp("g1", "leg-df", 0, { ...rRef("r2"), allow_overrun: false }, "BUDGET_EXCEEDED");

    const sp2 = await ov(env, "g1", "sp2", 737, rRef("r2"));
    assert.equal(sp2.settled_reserved_units, 10); chkB(sp2.budget, 1094, 0, 0, 944, true);
    const ev2 = (await env.call<{ events: Array<{ payload: Obj }> }>("turn.ledger", { goal_id: "g1", kind: "budget.spent" })).events.find((e) => e.payload.effect_id === "sp2")!.payload;
    assert.deepEqual([ev2.allow_overrun, ev2.overrun_units, ev2.over_budget], [true, 944, true]);

    // K03: dual selectors settle only explicit hold; turn-wide settles multiple holds without double-counting.
    for (const [u, e, t] of [[20, "rm1", "tm"], [30, "rm2", "tm"], [5, "rd1", "td"], [5, "rd2", "td"]] as const) await rsv(env, "g2", u, e, t);
    const spDual = await ov(env, "g2", "spd", 25, rRef("rd1", "td"));
    assert.equal(spDual.settled_reserved_units, 5); chkB(spDual.budget, 25, 95, 0, 0, false);
    await rSp("g2", "spd-nofb", 1, { allow_overrun: true, ...rRef("rd1", "td") }, "CONFLICT");
    const spMulti = await ov(env, "g2", "spm", 160, rRef(undefined, "tm"));
    assert.equal(spMulti.settled_reserved_units, 50); chkB(spMulti.budget, 185, 45, 0, 85, true);
    await rSp("g2", "spm-2", 1, { allow_overrun: true, ...rRef(undefined, "tm") }, "CONFLICT", "ACTIVE_RESERVATION_REQUIRED");
  } finally { await env.wal.close(); }
});

test("v0.5.2 K05: enforced ownership cannot be bypassed via explicit, turn_id, or ownerless hold", async () => {
  const env = createWalEnv(200_000, 0, { adminToken: ADMIN });
  try {
    const w1 = (await env.mint("w1", ["worker"], 60_000)).lease_token, w2 = (await env.mint("w2", ["worker"], 60_000)).lease_token, ig = (await env.mint("ig", ["integrator"], 60_000)).lease_token;
    await mkGoal(env, "ge", 100, [], ig, ADMIN);
    for (const [id, tok] of [["tw1a", w1], ["tw1b", w1], ["tw2", w2]] as const) await env.call("turn.begin", { id, goal_id: "ge" }, tok);
    for (const [e, t, tok] of [["rw1a", "tw1a", w1], ["rw1b", "tw1b", w1], ["rw2", "tw2", w2], ["rown", undefined, w1]] as const) await rsv(env, "ge", 10, e, t, tok);
    for (const [e, x, c, tok] of [
      ["s1", rRef("rw1a"), "PERMISSION_DENIED", w2], ["s2", rRef(undefined, "tw1a"), "PERMISSION_DENIED", w2],
      ["s3", rRef("rw1a", "tw2"), "PERMISSION_DENIED", w2], ["s4", rRef("rw2", "tw1a"), "PERMISSION_DENIED", w2],
      ["s5", rRef("rown"), "PERMISSION_DENIED", w1], ["s6", rRef("rown"), "PERMISSION_DENIED", ADMIN],
      ["s7", rRef("rw1a", "tw1b"), "CONFLICT", w1],
    ] as Array<[string, Obj, string, string]>) await rej(env, "ge", "budget.spend", { goal_id: "ge", effect_id: e, units: 120, allow_overrun: true, ...x }, c, undefined, tok);
    chkB((await ov(env, "ge", "ok1", 120, rRef("rw1a"), w1)).budget, 120, 30, 0, 20, true);
    chkB((await ov(env, "ge", "ok2", 30, rRef(undefined, "tw1b"), w1)).budget, 150, 20, 0, 50, true);
    await rej(env, "ge", "budget.spend", { goal_id: "ge", effect_id: "ok1", units: 120, allow_overrun: true, ...rRef("rw1a") }, "PERMISSION_DENIED", "RECEIPT_PRINCIPAL_MISMATCH", w2);
  } finally { env.router.dispose?.(); await env.wal.close(); }
});

test("v0.5.2 K06-K07: digest compat, reuse conflicts, verbatim v0.5.1 replay & post-restart replay", async () => {
  const dir = makeTempDir("ld-v052-k06-"), dbPath = path.join(dir, "replay.sqlite");
  let env = createWalEnv(300_000, 0, { dbPath });
  try {
    await mkGoal(env, "gr", 150, ["t1", "t2"]);
    const rReuse = (e: string, u: number, x: Obj = {}) => rej(env, "gr", "budget.spend", { goal_id: "gr", effect_id: e, units: u, ...x }, "CONFLICT", "EFFECT_ID_REUSED");
    const l1 = await sp(env, "gr", "eo", 10), l1r = await sp(env, "gr", "eo", 10, { allow_overrun: false }), l1n = await sp(env, "gr", "eo", 10, { allow_overrun: null });
    assert.equal(l1r.replayed, true); assert.equal(l1r.request_digest, l1.request_digest);
    assert.equal(l1n.replayed, true); assert.equal(l1n.request_digest, l1.request_digest);
    await rReuse("eo", 10, { allow_overrun: true });
    const l2 = await sp(env, "gr", "ef", 10, { allow_overrun: false });
    assert.equal((await sp(env, "gr", "ef", 10)).request_digest, l2.request_digest);
    await rReuse("ef", 10, { allow_overrun: true });

    const dig = sha256Hex(canonicalJson({ op: "budget.spend", goal_id: "gr", turn_id: null, todo_id: null, replan_id: null, effect_ref: "ev51", units: 5, kind: "spend" }));
    const oldResp = {
      entry: { effect_id: "ev51", effect_ref: "ev51", goal_id: "gr", turn_id: null, todo_id: null, replan_id: null, units: 5, kind: "spend", request_digest: dig, voided: false, created_at_ms: 299_000 },
      budget: { goal_id: "gr", limit_units: 150, spent_units: 5, reserved_units: 0, remaining_units: 145, updated_at_ms: 299_000 },
      settled_reserved_units: 0, request_digest: dig, replayed: false,
    };
    await env.wal.enqueueWrite((db) => {
      db.prepare("INSERT INTO idempotency_receipts (effect_id,request_digest,response_json,created_at_ms,binding_json) VALUES (?,?,?,?,?)").run("ev51", dig, canonicalJson(oldResp), 299_000, canonicalJson(["budget.spend", null]));
    });
    for (const f of [{}, { allow_overrun: false }, { allow_overrun: null }]) {
      const rep = await env.call<Obj>("budget.spend", { goal_id: "gr", effect_id: "ev51", units: 5, ...f });
      assert.deepEqual(rep, { ...oldResp, replayed: true }); assert.equal("overrun_units" in (rep.budget as Obj), false);
    }

    const a1 = await rsv(env, "gr", 10, "r1", "t1"); await rsv(env, "gr", 10, "r2", "t2");
    const orig = await ov(env, "gr", "sov1", 357, rRef("r1", "t1"));
    await rReuse("sov1", 357, rRef("r1", "t1")); await rReuse("sov1", 357, { ...rRef("r1", "t1"), allow_overrun: false }); await rReuse("sov1", 357, { ...rRef("r1", "t1"), allow_overrun: null });
    assert.equal((await rsv(env, "gr", 10, "r1", "t1")).request_digest, a1.request_digest);
    await ov(env, "gr", "sov2", 737, rRef("r2", "t2"));
    await env.call("turn.settle", { turn_id: "t1", effect_id: "ts1", status: "completed" });
    await env.call("budget.void", { effect_id: "sov1", reason: "audit" });
    await env.call("budget.configure", { goal_id: "gr", limit_units: 2000 });
    const snapPre = snapDb(env);

    await env.wal.close(); env = createWalEnv(301_000, 0, { dbPath });
    assert.deepEqual(await ov(env, "gr", "sov1", 357, rRef("r1", "t1")), { ...orig, replayed: true });
    assert.deepEqual(snapDb(env), snapPre);
  } finally { await env.wal.close(); cleanupTempDir(dir); }
});

test("v0.5.2 K08-K09: zero-unit holds, invalid booleans, safe-int overflow & all §2.1 admission boundaries", async () => {
  const env = createWalEnv(400_000);
  try {
    await mkGoal(env, "gz", 100, ["tz1"]); await rsv(env, "gz", 0, "rz1", "tz1");
    assert.equal((await env.getBudget("gz")).reserved_units, 0);
    chkB((await ov(env, "gz", "sz1", 125, rRef(undefined, "tz1"))).budget, 125, 0, 0, 25, true);
    await rej(env, "gz", "budget.spend", { goal_id: "gz", effect_id: "sz2", units: 1, allow_overrun: true, ...rRef(undefined, "tz1") }, "CONFLICT", "ACTIVE_RESERVATION_REQUIRED");
    await mkGoal(env, "gz0", 0, ["tz2"]); await rsv(env, "gz0", 0, "rz2", "tz2");
    chkB((await ov(env, "gz0", "sz3", 42, rRef("rz2"))).budget, 42, 0, 0, 42, true);
    for (const bad of ["true", "false", 1, 0, {}, []]) await rej(env, "gz", "budget.spend", { goal_id: "gz", effect_id: "badb", units: 1, allow_overrun: bad }, "INVALID_ARGUMENT");

    await mkGoal(env, "go", 100, ["to1", "to2"]); await rsv(env, "go", 10, "ro1", "to1"); await rsv(env, "go", 20, "ro2", "to2");
    const MAX = Number.MAX_SAFE_INTEGER;
    await rej(env, "go", "budget.spend", { goal_id: "go", effect_id: "so1", units: MAX - 19, allow_overrun: true, ...rRef("ro1", "to1") }, "INVALID_ARGUMENT", "BUDGET_UNITS_OVERFLOW");
    assert.equal((await ov(env, "go", "so1", MAX - 20, rRef("ro1", "to1"))).budget.spent_units, MAX - 20);
    await rej(env, "go", "budget.spend", { goal_id: "go", effect_id: "so2", units: 21, allow_overrun: true, ...rRef("ro2", "to2") }, "INVALID_ARGUMENT", "BUDGET_UNITS_OVERFLOW");
    assert.equal((await ov(env, "go", "so2", 20, rRef("ro2", "to2"))).budget.spent_units, MAX);

    await mkGoal(env, "ga", 100, ["ta1", "ta2", "tp"]);
    const rd = (u: number) => env.call<BudgetAdmitReadResult>("budget.admit", { goal_id: "ga", units: u });
    const rAd = (u: number, e: string) => rej(env, "ga", "budget.admit", { goal_id: "ga", turn_id: "tp", units: u, reserve: true, effect_id: e }, "BUDGET_EXCEEDED");
    assert.equal((await rd(100)).admitted, true); assert.equal((await rd(101)).admitted, false); await rAd(101, "ao1");
    await sp(env, "ga", "fill", 100);
    assert.equal((await rd(0)).admitted, true); assert.equal((await rd(1)).admitted, false);
    await rsv(env, "ga", 0, "ae0", "tp"); await rAd(1, "ae1"); await env.call("budget.release", { effect_id: "ae0" });
    await env.call("budget.void", { effect_id: "fill" }); await rsv(env, "ga", 10, "ra1", "ta1"); await rsv(env, "ga", 5, "ra2", "ta2");
    chkB((await ov(env, "ga", "seq", 100, rRef("ra1", "ta1"))).budget, 100, 5, 0, 0, false);
    assert.equal((await rd(0)).admitted, false); assert.equal((await rd(1)).admitted, false); await rAd(0, "asr0"); await rAd(1, "asr1");
    await ov(env, "ga", "sdb", 50, rRef("ra2", "ta2"));
    const rd0 = await rd(0); assert.equal(rd0.admitted, false); assert.equal(rd0.remaining_units, 0);
    assert.equal((await rd(1)).admitted, false);
    chkB(rd0.budget, 150, 0, 0, 50, true); await rAd(0, "ad0"); await rAd(1, "ad1");
  } finally { await env.wal.close(); }
});

test("v0.5.2 K10-K12: debt lifecycle (configure/void/release/coop/unknown/sweep) & exact shapes", async () => {
  const env = createWalEnv(500_000);
  try {
    await env.call("goal.create", { id: "gl", title: "Life", status: "active" });
    chkB((await env.call<{ budget: BudgetStatusRecord }>("budget.configure", { goal_id: "gl", limit_units: 150 })).budget, 0, 0, 150, 0, false);
    for (const id of ["t1", "t2", "t3", "t4"]) await env.call("turn.begin", { id, goal_id: "gl", agent_id: "w1" });
    await env.call("task.add", { id: "tk5", goal_id: "gl", title: "Sweep", max_attempts: 2 });
    await env.startLeasedTurn({ goalId: "gl", taskId: "tk5", turnId: "t5", owner: "w5", ttlMs: 1_000, reserveUnits: 10, reserveEffectId: "r5" });
    chkB((await rsv(env, "gl", 10, "r1", "t1")).budget, 0, 20, 130, 0, false);
    for (const [t, r] of [["t2", "r2"], ["t3", "r3"], ["t4", "r4"]]) await rsv(env, "gl", 10, r, t);

    await mkGoal(env, "gev", 100, ["tev"]); await rsv(env, "gev", 10, "rev1", "tev");
    const spCap = await sp(env, "gev", "sc", 20);
    assert.deepEqual(Object.keys(spCap).sort(), SP_KEYS); chkB(spCap.budget, 20, 10, 70, 0, false);
    const spIn = await ov(env, "gev", "su", 30, rRef("rev1", "tev"));
    chkB(spIn.budget, 50, 0, 50, 0, false);

    const spOver = await ov(env, "gl", "st1", 357, rRef("r1", "t1"));
    assert.deepEqual(Object.keys(spOver).sort(), SP_KEYS); chkB(spOver.budget, 357, 40, 0, 207, true);
    const snap = await env.call<{ budget: Obj }>("board.snapshot", { goal_id: "gl" });
    assert.deepEqual(Object.keys(snap.budget).sort(), BOARD_KEYS);
    assert.deepEqual(snap.budget, { limit_units: 150, spent_units: 357, reserved_units: 40, remaining_units: 0 });

    await rej(env, "gl", "budget.configure", { goal_id: "gl", limit_units: 100 }, "BUDGET_EXCEEDED");
    await rej(env, "gl", "budget.configure", { goal_id: "gl", limit_units: 396 }, "BUDGET_EXCEEDED");
    chkB((await env.call<BudgetReleaseResult>("budget.release", { effect_id: "r2", reason: "cancel" })).budget!, 357, 30, 0, 207, true);
    await env.call("turn.settle", { turn_id: "t3", effect_id: "ts3", status: "failed", failure_class: "retryable" });
    chkB(await env.getBudget("gl"), 357, 20, 0, 207, true);

    await env.call("turn.settle", { turn_id: "t4", effect_id: "ts4", status: "outcome_unknown" });
    chkB(await env.getBudget("gl"), 367, 10, 0, 217, true);
    env.advanceClock(2_000); await env.call("lease.sweep_expired", {}); await env.call("lease.sweep_expired", {});
    chkB(await env.getBudget("gl"), 377, 0, 0, 227, true);

    const rStat = (id: string) => (env.wal.read((db) => db.prepare("SELECT status FROM budget_reservations WHERE effect_id=?").get(id)) as { status: string }).status;
    chkB((await env.call<{ budget: BudgetStatusRecord }>("budget.void", { effect_id: "unknown:r4", reason: "adj" })).budget, 367, 0, 0, 217, true);
    assert.equal(rStat("r4"), "settled");
    chkB((await env.call<{ budget: BudgetStatusRecord }>("budget.void", { effect_id: "st1", reason: "refund" })).budget, 10, 0, 140, 0, false);
    assert.equal(rStat("r1"), "settled");
    assert.equal((await env.call<BudgetAdmitReadResult>("budget.admit", { goal_id: "gl", units: 140 })).admitted, true);

    await env.call("turn.begin", { id: "t6", goal_id: "gl", agent_id: "w1" }); await rsv(env, "gl", 10, "r6", "t6");
    chkB((await ov(env, "gl", "st6", 200, rRef("r6", "t6"))).budget, 210, 0, 0, 60, true);
    chkB((await env.call<{ budget: BudgetStatusRecord }>("budget.configure", { goal_id: "gl", limit_units: 250 })).budget, 210, 0, 40, 0, false);
    await env.call("turn.begin", { id: "t7", goal_id: "gl", agent_id: "w1" }); await rsv(env, "gl", 10, "r7", "t7");
    chkB((await env.call<BudgetReleaseResult>("budget.release", { turn_id: "t7" })).budget!, 210, 0, 40, 0, false);

    const gevAll = (await env.call<{ events: Array<{ payload: Obj }> }>("turn.ledger", { goal_id: "gev", kind: "budget.spent", limit: 50 })).events;
    assert.deepEqual(gevAll.map((e) => e.payload.effect_id), ["sc", "su"]);
    const chkEv = async (g: string, res: BudgetSpendResult, x: [string, number, number, number, number, number, boolean, number, boolean]) => {
      const [eid, units, spent, reserved, settled, limit, allow, overrun, over] = x;
      assert.deepEqual([res.entry.effect_id, res.entry.units, res.budget.spent_units, res.budget.reserved_units, res.settled_reserved_units, res.budget.limit_units, res.budget.overrun_units, res.budget.over_budget], [eid, units, spent, reserved, settled, limit, overrun, over]);
      const evs = (await env.call<{ events: Array<{ payload: Obj }> }>("turn.ledger", { goal_id: g, kind: "budget.spent", limit: 50 })).events.filter((e) => e.payload.effect_id === eid);
      assert.equal(evs.length, 1);
      assert.deepEqual(evs[0]!.payload, {
        effect_id: eid, effect_ref: eid, todo_id: null, replan_id: null, units, kind: "spend",
        spent_units: spent, reserved_units: reserved, settled_reserved_units: settled, limit_units: limit,
        allow_overrun: allow, overrun_units: overrun, over_budget: over, request_digest: res.request_digest,
      });
    };
    await chkEv("gev", spCap, ["sc", 20, 20, 10, 0, 100, false, 0, false]);
    await chkEv("gev", spIn, ["su", 30, 50, 0, 10, 100, true, 0, false]);
    await chkEv("gl", spOver, ["st1", 357, 357, 40, 10, 150, true, 207, true]);
  } finally { await env.wal.close(); }
});
