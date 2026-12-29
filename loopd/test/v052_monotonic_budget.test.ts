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

const snapDb = (env: Env, g: string) => env.wal.read((db) => ({
  b: db.prepare("SELECT goal_id, limit_units, spent_units, reserved_units, updated_at_ms FROM budgets WHERE goal_id = ?").get(g),
  r: db.prepare("SELECT effect_id, goal_id, turn_id, units, status, resolved_at_ms FROM budget_reservations WHERE goal_id = ? ORDER BY effect_id").all(g),
  e: db.prepare("SELECT effect_id, goal_id, turn_id, units, kind, voided FROM budget_entries WHERE goal_id = ? ORDER BY effect_id").all(g),
  l: db.prepare("SELECT COUNT(*) AS n, COALESCE(MAX(seq), 0) AS s FROM ledger_events WHERE goal_id = ?").get(g),
  i: db.prepare("SELECT effect_id, request_digest FROM idempotency_receipts ORDER BY effect_id").all(),
}));

async function rej(env: Env, g: string, m: string, p: Obj, c: string, r?: string, tok?: string) {
  const before = snapDb(env, g);
  const err = await env.err(m, p, c, r, tok);
  assert.deepEqual(snapDb(env, g), before, `${m} ${c}/${r ?? ""} mutated DB`);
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
const sp = (env: Env, g: string, p: Obj, tok?: string) =>
  env.call<BudgetSpendResult>("budget.spend", { goal_id: g, ...p }, tok);

test("v0.5.2 K01-K04: legacy capped preservation, opted-in explicit/turn overrun settlement & reservation eligibility", async () => {
  const env = createWalEnv(100_000);
  const rSp = (g: string, p: Obj, c: string, r?: string) => rej(env, g, "budget.spend", { goal_id: g, ...p }, c, r);
  try {
    await mkGoal(env, "g1", 150, ["t1", "t2", "t0", "trel"]);
    await mkGoal(env, "g2", 100, ["tm", "tsib", "td"]);
    await rsv(env, "g1", 10, "r1", "t1");
    await rsv(env, "g1", 10, "r2", "t2");
    await rsv(env, "g1", 5, "rrel", "trel");
    await env.call("budget.release", { effect_id: "rrel" });
    await rsv(env, "g2", 40, "rsib", "tsib");
    await rsv(env, "g1", 5, "rown");

    // K01: omitted & allow_overrun:false over-cap paths reject atomically.
    for (const f of [{}, { allow_overrun: false }]) {
      for (const p of [{ effect_id: "k1a", units: 126 }, { effect_id: "k1b", reservation_effect_id: "r1", units: 136 }, { effect_id: "k1c", turn_id: "t1", units: 136 }]) {
        await rSp("g1", { ...p, ...f }, "BUDGET_EXCEEDED");
      }
    }

    // K04: eligibility rejections even when units=1 <= limit; never falls back from explicit reservation to turn lookup.
    const k4Cases: Array<[Obj, string, string?]> = [
      [{ effect_id: "k4-free" }, "CONFLICT", "ACTIVE_RESERVATION_REQUIRED"],
      [{ effect_id: "k4-nores", turn_id: "t0" }, "CONFLICT", "ACTIVE_RESERVATION_REQUIRED"],
      [{ effect_id: "k4-relt", turn_id: "trel" }, "CONFLICT", "ACTIVE_RESERVATION_REQUIRED"],
      [{ effect_id: "k4-xgt", turn_id: "tsib" }, "CONFLICT", "ACTIVE_RESERVATION_REQUIRED"],
      [{ effect_id: "k4-miss", reservation_effect_id: "nope", turn_id: "t1" }, "NOT_FOUND"],
      [{ effect_id: "k4-relr", reservation_effect_id: "rrel", turn_id: "t1" }, "CONFLICT"],
      [{ effect_id: "k4-xgr", reservation_effect_id: "rsib", turn_id: "t1" }, "CONFLICT"],
      [{ effect_id: "k4-mis", reservation_effect_id: "r1", turn_id: "t2" }, "CONFLICT"],
      [{ effect_id: "k4-own", reservation_effect_id: "rown", turn_id: "t1" }, "CONFLICT"],
    ];
    for (const [p, c, r] of k4Cases) await rSp("g1", { units: 1, allow_overrun: true, ...p }, c, r);

    // Trusted-local explicit ownerless hold works; rejected effect_id "k4-free" was NOT consumed.
    const spOwn = await sp(env, "g1", { effect_id: "k4-free", reservation_effect_id: "rown", units: 0, allow_overrun: true });
    assert.equal(spOwn.settled_reserved_units, 5);
    chkB(spOwn.budget, 0, 20, 130, 0, false);

    // K02: C4a-shaped explicit settlements (357 + 737 = 1094 on limit 150).
    const sp1 = await sp(env, "g1", { effect_id: "sp1", turn_id: "t1", reservation_effect_id: "r1", units: 357, allow_overrun: true });
    assert.deepEqual(Object.keys(sp1).sort(), SP_KEYS);
    assert.equal(sp1.settled_reserved_units, 10);
    assert.equal(sp1.entry.effect_ref, "sp1");
    chkB(sp1.budget, 357, 10, 0, 207, true);
    await rSp("g1", { effect_id: "sp1-dup", reservation_effect_id: "r1", units: 1, allow_overrun: true }, "CONFLICT");
    await rSp("g1", { effect_id: "leg-d0", reservation_effect_id: "r2", units: 0 }, "BUDGET_EXCEEDED");
    await rSp("g1", { effect_id: "leg-df", reservation_effect_id: "r2", units: 0, allow_overrun: false }, "BUDGET_EXCEEDED");

    const sp2 = await sp(env, "g1", { effect_id: "sp2", reservation_effect_id: "r2", units: 737, allow_overrun: true });
    assert.equal(sp2.settled_reserved_units, 10);
    chkB(sp2.budget, 1094, 0, 0, 944, true);
    const ev2 = (await env.call<{ events: Array<{ payload: Obj }> }>("turn.ledger", { goal_id: "g1", kind: "budget.spent" })).events
      .find((e) => e.payload.effect_id === "sp2")!.payload;
    assert.deepEqual([ev2.allow_overrun, ev2.overrun_units, ev2.over_budget], [true, 944, true]);

    // K03: dual selectors settle only explicit hold; turn-wide settles multiple holds without double-counting.
    for (const [u, e, t] of [[20, "rm1", "tm"], [30, "rm2", "tm"], [5, "rd1", "td"], [5, "rd2", "td"]] as const) await rsv(env, "g2", u, e, t);
    const spDual = await sp(env, "g2", { effect_id: "spd", turn_id: "td", reservation_effect_id: "rd1", units: 25, allow_overrun: true });
    assert.equal(spDual.settled_reserved_units, 5);
    chkB(spDual.budget, 25, 95, 0, 0, false);
    await rSp("g2", { effect_id: "spd-nofb", turn_id: "td", reservation_effect_id: "rd1", units: 1, allow_overrun: true }, "CONFLICT");

    const spMulti = await sp(env, "g2", { effect_id: "spm", turn_id: "tm", units: 160, allow_overrun: true });
    assert.equal(spMulti.settled_reserved_units, 50);
    chkB(spMulti.budget, 185, 45, 0, 85, true);
    await rSp("g2", { effect_id: "spm-2", turn_id: "tm", units: 1, allow_overrun: true }, "CONFLICT", "ACTIVE_RESERVATION_REQUIRED");
  } finally {
    await env.wal.close();
  }
});

test("v0.5.2 K05: enforced ownership cannot be bypassed via explicit reservation, turn_id, or ownerless hold", async () => {
  const env = createWalEnv(200_000, 0, { adminToken: ADMIN });
  try {
    const w1 = (await env.mint("w1", ["worker"], 60_000)).lease_token;
    const w2 = (await env.mint("w2", ["worker"], 60_000)).lease_token;
    const ig = (await env.mint("ig", ["integrator"], 60_000)).lease_token;
    await mkGoal(env, "ge", 100, [], ig, ADMIN);
    for (const [id, tok] of [["tw1a", w1], ["tw1b", w1], ["tw2", w2]] as const) await env.call("turn.begin", { id, goal_id: "ge" }, tok);
    for (const [e, t, tok] of [["rw1a", "tw1a", w1], ["rw1b", "tw1b", w1], ["rw2", "tw2", w2], ["rown", undefined, w1]] as const) await rsv(env, "ge", 10, e, t, tok);

    const bad: Array<[Obj, string, string, string?]> = [
      [{ effect_id: "s1", reservation_effect_id: "rw1a" }, "PERMISSION_DENIED", w2],
      [{ effect_id: "s2", turn_id: "tw1a" }, "PERMISSION_DENIED", w2],
      [{ effect_id: "s3", reservation_effect_id: "rw1a", turn_id: "tw2" }, "PERMISSION_DENIED", w2],
      [{ effect_id: "s4", reservation_effect_id: "rw2", turn_id: "tw1a" }, "PERMISSION_DENIED", w2],
      [{ effect_id: "s5", reservation_effect_id: "rown" }, "PERMISSION_DENIED", w1],
      [{ effect_id: "s6", reservation_effect_id: "rown" }, "PERMISSION_DENIED", ADMIN],
      [{ effect_id: "s7", reservation_effect_id: "rw1a", turn_id: "tw1b" }, "CONFLICT", w1],
    ];
    for (const [p, c, tok, r] of bad) await rej(env, "ge", "budget.spend", { goal_id: "ge", units: 120, allow_overrun: true, ...p }, c, r, tok);

    chkB((await sp(env, "ge", { effect_id: "ok1", reservation_effect_id: "rw1a", units: 120, allow_overrun: true }, w1)).budget, 120, 30, 0, 20, true);
    chkB((await sp(env, "ge", { effect_id: "ok2", turn_id: "tw1b", units: 30, allow_overrun: true }, w1)).budget, 150, 20, 0, 50, true);
    await rej(env, "ge", "budget.spend", { goal_id: "ge", effect_id: "ok1", reservation_effect_id: "rw1a", units: 120, allow_overrun: true }, "PERMISSION_DENIED", "RECEIPT_PRINCIPAL_MISMATCH", w2);
  } finally {
    env.router.dispose?.();
    await env.wal.close();
  }
});

test("v0.5.2 K06-K07: digest compat, reuse conflicts, verbatim v0.5.1 replay & replay after void/reconfigure/restart", async () => {
  const dir = makeTempDir("ld-v052-k06-"), dbPath = path.join(dir, "replay.sqlite");
  let env = createWalEnv(300_000, 0, { dbPath });
  try {
    await mkGoal(env, "gr", 150, ["t1", "t2"]);
    const rReuse = (p: Obj) => rej(env, "gr", "budget.spend", { goal_id: "gr", ...p }, "CONFLICT", "EFFECT_ID_REUSED");

    const l1 = await sp(env, "gr", { effect_id: "eo", units: 10 });
    const l1r = await sp(env, "gr", { effect_id: "eo", units: 10, allow_overrun: false });
    assert.equal(l1r.replayed, true);
    assert.equal(l1r.request_digest, l1.request_digest);
    await rReuse({ effect_id: "eo", units: 10, allow_overrun: true });

    const l2 = await sp(env, "gr", { effect_id: "ef", units: 10, allow_overrun: false });
    assert.equal((await sp(env, "gr", { effect_id: "ef", units: 10 })).request_digest, l2.request_digest);
    await rReuse({ effect_id: "ef", units: 10, allow_overrun: true });

    const dig = sha256Hex(canonicalJson({ op: "budget.spend", goal_id: "gr", turn_id: null, todo_id: null, replan_id: null, effect_ref: "ev51", units: 5, kind: "spend" }));
    const oldResp = {
      entry: { effect_id: "ev51", effect_ref: "ev51", goal_id: "gr", turn_id: null, todo_id: null, replan_id: null, units: 5, kind: "spend", request_digest: dig, voided: false, created_at_ms: 299_000 },
      budget: { goal_id: "gr", limit_units: 150, spent_units: 5, reserved_units: 0, remaining_units: 145, updated_at_ms: 299_000 },
      settled_reserved_units: 0, request_digest: dig, replayed: false,
    };
    await env.wal.enqueueWrite((db) => {
      db.prepare("INSERT INTO idempotency_receipts (effect_id, request_digest, response_json, created_at_ms, binding_json) VALUES (?, ?, ?, ?, ?)")
        .run("ev51", dig, canonicalJson(oldResp), 299_000, canonicalJson(["budget.spend", null]));
    });
    for (const f of [{}, { allow_overrun: false }]) {
      const rep = await env.call<Obj>("budget.spend", { goal_id: "gr", effect_id: "ev51", units: 5, ...f });
      assert.deepEqual(rep, { ...oldResp, replayed: true });
      assert.equal("overrun_units" in (rep.budget as Obj), false);
    }

    const a1 = await rsv(env, "gr", 10, "r1", "t1");
    await rsv(env, "gr", 10, "r2", "t2");
    const ovReq = { effect_id: "sov1", turn_id: "t1", reservation_effect_id: "r1", units: 357 };
    const orig = await sp(env, "gr", { ...ovReq, allow_overrun: true });
    await rReuse(ovReq);
    await rReuse({ ...ovReq, allow_overrun: false });
    assert.equal((await rsv(env, "gr", 10, "r1", "t1")).request_digest, a1.request_digest);

    await sp(env, "gr", { effect_id: "sov2", turn_id: "t2", reservation_effect_id: "r2", units: 737, allow_overrun: true });
    await env.call("turn.settle", { turn_id: "t1", effect_id: "ts1", status: "completed" });
    await env.call("budget.void", { effect_id: "sov1", reason: "audit" });
    await env.call("budget.configure", { goal_id: "gr", limit_units: 2000 });
    const beforeRestart = await env.getBudget("gr");

    await env.wal.close();
    env = createWalEnv(301_000, 0, { dbPath });
    assert.deepEqual(await sp(env, "gr", { ...ovReq, allow_overrun: true }), { ...orig, replayed: true });
    assert.deepEqual(await env.getBudget("gr"), beforeRestart);
  } finally {
    await env.wal.close();
    cleanupTempDir(dir);
  }
});

test("v0.5.2 K08-K09: zero-unit holds, invalid booleans, safe-int overflow & all §2.1 admission boundaries", async () => {
  const env = createWalEnv(400_000);
  try {
    await mkGoal(env, "gz", 100, ["tz1"]);
    await rsv(env, "gz", 0, "rz1", "tz1");
    assert.equal((await env.getBudget("gz")).reserved_units, 0);
    chkB((await sp(env, "gz", { effect_id: "sz1", turn_id: "tz1", units: 125, allow_overrun: true })).budget, 125, 0, 0, 25, true);
    await rej(env, "gz", "budget.spend", { goal_id: "gz", effect_id: "sz2", turn_id: "tz1", units: 1, allow_overrun: true }, "CONFLICT", "ACTIVE_RESERVATION_REQUIRED");

    await mkGoal(env, "gz0", 0, ["tz2"]);
    await rsv(env, "gz0", 0, "rz2", "tz2");
    chkB((await sp(env, "gz0", { effect_id: "sz3", reservation_effect_id: "rz2", units: 42, allow_overrun: true })).budget, 42, 0, 0, 42, true);
    for (const bad of ["true", "false", 1, 0, {}, []]) {
      await rej(env, "gz", "budget.spend", { goal_id: "gz", effect_id: "badb", units: 1, allow_overrun: bad }, "INVALID_ARGUMENT");
    }

    await mkGoal(env, "go", 100, ["to1", "to2"]);
    await rsv(env, "go", 10, "ro1", "to1");
    await rsv(env, "go", 20, "ro2", "to2");
    const MAX = Number.MAX_SAFE_INTEGER;
    await rej(env, "go", "budget.spend", { goal_id: "go", effect_id: "so1", turn_id: "to1", reservation_effect_id: "ro1", units: MAX - 19, allow_overrun: true }, "INVALID_ARGUMENT", "BUDGET_UNITS_OVERFLOW");
    assert.equal((await sp(env, "go", { effect_id: "so1", turn_id: "to1", reservation_effect_id: "ro1", units: MAX - 20, allow_overrun: true })).budget.spent_units, MAX - 20);
    await rej(env, "go", "budget.spend", { goal_id: "go", effect_id: "so2", turn_id: "to2", reservation_effect_id: "ro2", units: 21, allow_overrun: true }, "INVALID_ARGUMENT", "BUDGET_UNITS_OVERFLOW");
    assert.equal((await sp(env, "go", { effect_id: "so2", turn_id: "to2", reservation_effect_id: "ro2", units: 20, allow_overrun: true })).budget.spent_units, MAX);

    await mkGoal(env, "ga", 100, ["ta1", "ta2", "tp"]);
    const rd = (u: number) => env.call<BudgetAdmitReadResult>("budget.admit", { goal_id: "ga", units: u });
    const rAd = (u: number, e: string) => rej(env, "ga", "budget.admit", { goal_id: "ga", turn_id: "tp", units: u, reserve: true, effect_id: e }, "BUDGET_EXCEEDED");

    assert.equal((await rd(100)).admitted, true);
    assert.equal((await rd(101)).admitted, false);
    await rAd(101, "ao1");

    await sp(env, "ga", { effect_id: "fill", units: 100 });
    assert.equal((await rd(0)).admitted, true);
    assert.equal((await rd(1)).admitted, false);
    await rsv(env, "ga", 0, "ae0", "tp");
    await rAd(1, "ae1");
    await env.call("budget.release", { effect_id: "ae0" });

    // S === L, R > 0 (S + R > L, not over_budget): even 0 rejected!
    await env.call("budget.void", { effect_id: "fill" });
    await rsv(env, "ga", 10, "ra1", "ta1");
    await rsv(env, "ga", 5, "ra2", "ta2");
    chkB((await sp(env, "ga", { effect_id: "seq", turn_id: "ta1", reservation_effect_id: "ra1", units: 100, allow_overrun: true })).budget, 100, 5, 0, 0, false);
    assert.equal((await rd(0)).admitted, false);
    await rAd(0, "asr0");
    await rAd(1, "asr1");

    // Actual debt S > L: both 0 and positive rejected.
    await sp(env, "ga", { effect_id: "sdb", turn_id: "ta2", reservation_effect_id: "ra2", units: 50, allow_overrun: true });
    const rd0 = await rd(0);
    assert.equal(rd0.admitted, false);
    assert.equal(rd0.remaining_units, 0);
    chkB(rd0.budget, 150, 0, 0, 50, true);
    await rAd(0, "ad0");
    await rAd(1, "ad1");
  } finally {
    await env.wal.close();
  }
});

test("v0.5.2 K10-K12: debt lifecycle (configure/void/release/coop/unknown/sweep) & exact budget/ledger/board shapes", async () => {
  const env = createWalEnv(500_000);
  try {
    await env.call("goal.create", { id: "gl", title: "Life", status: "active" });
    chkB((await env.call<{ budget: BudgetStatusRecord }>("budget.configure", { goal_id: "gl", limit_units: 150 })).budget, 0, 0, 150, 0, false);
    for (const id of ["t1", "t2", "t3", "t4"]) await env.call("turn.begin", { id, goal_id: "gl", agent_id: "w1" });
    await env.call("task.add", { id: "tk5", goal_id: "gl", title: "Sweep", max_attempts: 2 });
    await env.startLeasedTurn({ goalId: "gl", taskId: "tk5", turnId: "t5", owner: "w5", ttlMs: 1_000, reserveUnits: 10, reserveEffectId: "r5" });
    chkB((await rsv(env, "gl", 10, "r1", "t1")).budget, 0, 20, 130, 0, false);
    for (const [t, r] of [["t2", "r2"], ["t3", "r3"], ["t4", "r4"]]) await rsv(env, "gl", 10, r, t);

    await mkGoal(env, "gev", 100, ["tev"]);
    await rsv(env, "gev", 10, "rev1", "tev");
    const spCap = await sp(env, "gev", { effect_id: "sc", units: 20 });
    assert.deepEqual(Object.keys(spCap).sort(), SP_KEYS);
    chkB(spCap.budget, 20, 10, 70, 0, false);
    chkB((await sp(env, "gev", { effect_id: "su", turn_id: "tev", reservation_effect_id: "rev1", units: 30, allow_overrun: true })).budget, 50, 0, 50, 0, false);

    const spOver = await sp(env, "gl", { effect_id: "st1", turn_id: "t1", reservation_effect_id: "r1", units: 357, allow_overrun: true });
    assert.deepEqual(Object.keys(spOver).sort(), SP_KEYS);
    chkB(spOver.budget, 357, 40, 0, 207, true);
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
    env.advanceClock(2_000);
    await env.call("lease.sweep_expired", {});
    await env.call("lease.sweep_expired", {});
    chkB(await env.getBudget("gl"), 377, 0, 0, 227, true);

    chkB((await env.call<{ budget: BudgetStatusRecord }>("budget.void", { effect_id: "unknown:r4", reason: "adj" })).budget, 367, 0, 0, 217, true);
    assert.equal((env.wal.read((db) => db.prepare("SELECT status FROM budget_reservations WHERE effect_id = 'r4'").get()) as { status: string }).status, "settled");
    chkB((await env.call<{ budget: BudgetStatusRecord }>("budget.void", { effect_id: "st1", reason: "refund" })).budget, 10, 0, 140, 0, false);
    assert.equal((env.wal.read((db) => db.prepare("SELECT status FROM budget_reservations WHERE effect_id = 'r1'").get()) as { status: string }).status, "settled");
    assert.equal((await env.call<BudgetAdmitReadResult>("budget.admit", { goal_id: "gl", units: 140 })).admitted, true);

    await env.call("turn.begin", { id: "t6", goal_id: "gl", agent_id: "w1" });
    await rsv(env, "gl", 10, "r6", "t6");
    chkB((await sp(env, "gl", { effect_id: "st6", turn_id: "t6", reservation_effect_id: "r6", units: 200, allow_overrun: true })).budget, 210, 0, 0, 60, true);
    chkB((await env.call<{ budget: BudgetStatusRecord }>("budget.configure", { goal_id: "gl", limit_units: 250 })).budget, 210, 0, 40, 0, false);
    await env.call("turn.begin", { id: "t7", goal_id: "gl", agent_id: "w1" });
    await rsv(env, "gl", 10, "r7", "t7");
    chkB((await env.call<BudgetReleaseResult>("budget.release", { turn_id: "t7" })).budget!, 210, 0, 40, 0, false);

    const evG = (await env.call<{ events: Array<{ payload: Obj }> }>("turn.ledger", { goal_id: "gev", kind: "budget.spent" })).events;
    assert.deepEqual([evG[0]!.payload.allow_overrun, evG[0]!.payload.overrun_units, evG[0]!.payload.over_budget], [false, 0, false]);
    assert.deepEqual([evG[1]!.payload.allow_overrun, evG[1]!.payload.overrun_units, evG[1]!.payload.over_budget], [true, 0, false]);
    const evL = (await env.call<{ events: Array<{ payload: Obj }> }>("turn.ledger", { goal_id: "gl", kind: "budget.spent" })).events
      .find((e) => e.payload.effect_id === "st1")!.payload;
    assert.deepEqual([evL.allow_overrun, evL.spent_units, evL.reserved_units, evL.settled_reserved_units, evL.limit_units, evL.overrun_units, evL.over_budget], [true, 357, 40, 10, 150, 207, true]);
  } finally {
    await env.wal.close();
  }
});
