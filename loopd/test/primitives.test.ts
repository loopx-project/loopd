import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import { LoopdError, PRIMITIVE_METHODS, canonicalJson, codePointCompare, sha256Hex } from "../src/primitives/index.ts";
import { createTestEnv, expectLoopdError } from "./_helpers.ts";

test("router registers all 42 core methods, validates args, and maps errors cleanly", async () => {
  const { router, db, err } = createTestEnv();
  try {
    assert.equal(PRIMITIVE_METHODS.length, 42);
    assert.equal(router.methods.length, 42);
    for (const m of PRIMITIVE_METHODS) assert.equal(router.has(m), true, `missing method ${m}`);
    assert.equal(router.has("unknown.method"), false);

    const errUnknown = await err("no.such.method", {}, "METHOD_NOT_FOUND");
    assert.equal(errUnknown.toJSON().code, "METHOD_NOT_FOUND");
    await err("", {}, "INVALID_ARGUMENT");
    await expectLoopdError(router.dispatch("goal.list", ["not-an-object"]), "INVALID_ARGUMENT");
  } finally {
    db.close();
  }
});

test("static hygiene: zero forbidden external lock or locale-collation tokens in loopd/src/primitives", () => {
  const primDir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../src/primitives");
  const files = fs.readdirSync(primDir).filter((f) => f.endsWith(".ts"));
  assert.equal(files.length, 15);
  const banned = ["withFileMutation" + "Lock", "fl" + "ock", ".ts-effect." + "lock", "O_" + "EXCL", ".locale" + "Compare("];
  for (const file of files) {
    const content = fs.readFileSync(path.join(primDir, file), "utf8");
    for (const token of banned) assert.equal(content.includes(token), false, `Forbidden token ${token} found in ${file}`);
  }
});

test("goal.{create,get,list,transition}: state machine, expected_version CAS, and ledger audit", async () => {
  const { db, advanceClock, call, err, getGoal } = createTestEnv(10_000);
  try {
    const created = await call<{ goal: { id: string; status: string; version: number; spec: Record<string, unknown> } }>("goal.create", {
      id: "g1", title: "Ship loopd v0.1", spec: { priority: 1, b: 2, a: 1 },
    });
    assert.equal(created.goal.id, "g1");
    assert.equal(created.goal.status, "draft");
    assert.equal(created.goal.version, 1);

    // Duplicate ID and illegal transitions from draft rejected
    await err("goal.create", { id: "g1", title: "dup" }, "CONFLICT");
    for (const bad of ["completed", "verifying", "paused"]) {
      await err("goal.transition", { id: "g1", to_status: bad, expected_version: 1 }, "CONFLICT");
    }

    // Legal chain: draft -> active -> paused -> active -> verifying -> completed
    advanceClock(100);
    const t1 = await call<{ goal: { status: string; version: number } }>("goal.transition", { id: "g1", to_status: "active", expected_version: 1 });
    assert.equal(t1.goal.status, "active");
    assert.equal(t1.goal.version, 2);

    // Stale expected_version and skipping verifying rejected
    await err("goal.transition", { id: "g1", to_status: "paused", expected_version: 1 }, "CONFLICT");
    await err("goal.transition", { id: "g1", to_status: "completed", expected_version: 2 }, "CONFLICT");

    const t2 = await call<{ goal: { status: string; version: number } }>("goal.transition", { id: "g1", to_status: "paused", expected_version: 2 });
    assert.equal(t2.goal.status, "paused");
    assert.equal(t2.goal.version, 3);

    // Cannot jump paused -> verifying
    await err("goal.transition", { id: "g1", to_status: "verifying", expected_version: 3 }, "CONFLICT");

    assert.equal((await call<{ goal: { version: number } }>("goal.transition", { id: "g1", to_status: "active", expected_version: 3 })).goal.version, 4);
    const t4 = await call<{ goal: { status: string; version: number } }>("goal.transition", { id: "g1", to_status: "verifying", expected_version: 4 });
    assert.equal(t4.goal.status, "verifying");
    assert.equal(t4.goal.version, 5);

    const t5 = await call<{ goal: { status: string; version: number } }>("goal.transition", { id: "g1", to_status: "completed", expected_version: 5 });
    assert.equal(t5.goal.status, "completed");
    assert.equal(t5.goal.version, 6);

    // Terminal completed cannot transition further
    await err("goal.transition", { id: "g1", to_status: "active", expected_version: 6 }, "CONFLICT");

    // Verify get + list + ledger events
    const got = await getGoal("g1");
    assert.equal(got.status, "completed");
    assert.equal(got.version, 6);

    await call("goal.create", { id: "g2", title: "Second goal" });
    assert.deepEqual((await call<{ goals: Array<{ id: string }> }>("goal.list", { status: "completed" })).goals.map((g) => g.id), ["g1"]);

    const ledger = await call<{ events: Array<{ kind: string; seq: number }> }>("turn.ledger", { goal_id: "g1" });
    assert.equal(ledger.events.length, 6);
    assert.equal(ledger.events[0]!.kind, "goal.created");
    assert.equal(ledger.events.slice(1).every((e) => e.kind === "goal.transitioned"), true);
    for (let i = 1; i < ledger.events.length; i++) assert.ok(ledger.events[i]!.seq > ledger.events[i - 1]!.seq);
  } finally {
    db.close();
  }
});

test("task.{add,get,list,claim,complete,fail,supersede}: DAG cycles, dep readiness, CAS, and lease fencing", async () => {
  const { db, advanceClock, call, err, getTask } = createTestEnv(50_000);
  try {
    await call("goal.create", { id: "g1", title: "DAG Goal", status: "active" });

    // Self-dependency cycle rejected immediately
    await err("task.add", { id: "self", goal_id: "g1", title: "Self loop", depends_on: ["self"] }, "CYCLE_DETECTED");

    // Build A <- B <- C
    await call("task.add", { id: "A", goal_id: "g1", title: "Task A" });
    await call("task.add", { id: "B", goal_id: "g1", title: "Task B", depends_on: ["A"] });
    await call("task.add", { id: "C", goal_id: "g1", title: "Task C", depends_on: ["B"] });

    // 4-node cycle via blocks (D depends on C and blocks A => A -> D -> C -> B -> A)
    await err("task.add", { id: "D", goal_id: "g1", title: "Cycle D", depends_on: ["C"], blocks: ["A"] }, "CYCLE_DETECTED");
    await err("task.get", { id: "D" }, "NOT_FOUND");

    // Dependency readiness: B cannot be claimed or completed while A is not completed
    await err("task.claim", { id: "B", owner: "agent-1" }, "CONFLICT");
    await err("task.complete", { id: "B", owner: "agent-1" }, "CONFLICT");
    assert.deepEqual((await call<{ tasks: Array<{ id: string }> }>("task.list", { goal_id: "g1", ready_only: true })).tasks.map((t) => t.id), ["A"]);

    // Lease + fencing token enforcement on task A
    assert.equal((await call<{ lease: { fencing_token: number } }>("lease.acquire", { resource_key: "task:A", owner: "agent-1", ttl_ms: 5_000 })).lease.fencing_token, 1);
    await err("task.claim", { id: "A", owner: "agent-2" }, "CONFLICT");

    const claimedA = await call<{ task: { status: string; version: number; lease_fencing_token: number } }>("task.claim", {
      id: "A", owner: "agent-1", fencing_token: 1, expected_version: 1,
    });
    assert.equal(claimedA.task.status, "claimed");
    assert.equal(claimedA.task.version, 2);
    assert.equal(claimedA.task.lease_fencing_token, 1);

    // Completing leased task without or with wrong fencing_token fails with LEASE_EXPIRED
    await err("task.complete", { id: "A", owner: "agent-1" }, "LEASE_EXPIRED");
    await err("task.complete", { id: "A", owner: "agent-1", fencing_token: 99 }, "LEASE_EXPIRED");

    // Lease expires -> agent-1 can no longer complete; agent-2 acquires token 2 and takes over after 5_000ms backoff
    advanceClock(6_000);
    await err("task.complete", { id: "A", owner: "agent-1", fencing_token: 1 }, "LEASE_EXPIRED");

    assert.equal((await call<{ lease: { fencing_token: number } }>("lease.acquire", { resource_key: "task:A", owner: "agent-2", ttl_ms: 10_000 })).lease.fencing_token, 2);
    await err("task.claim", { id: "A", owner: "agent-2", fencing_token: 2 }, "CONFLICT");
    advanceClock(5_000);

    const takeoverA = await call<{ task: { owner: string; lease_fencing_token: number; version: number } }>("task.claim", {
      id: "A", owner: "agent-2", fencing_token: 2,
    });
    assert.equal(takeoverA.task.owner, "agent-2");
    assert.equal(takeoverA.task.lease_fencing_token, 2);
    assert.equal(takeoverA.task.version, 4);

    // Stale CAS version rejected; fresh CAS succeeds
    await err("task.complete", { id: "A", owner: "agent-2", fencing_token: 2, expected_version: 3 }, "CONFLICT");
    const doneA = await call<{ task: { status: string; version: number } }>("task.complete", {
      id: "A", owner: "agent-2", fencing_token: 2, expected_version: 4, result: { ok: true },
    });
    assert.equal(doneA.task.status, "completed");
    assert.equal(doneA.task.version, 5);

    // Fail B, reject cyclic supersede, then supersede B -> B2 (inherits A dep, rewires C -> B2)
    const claimB = await call<{ task: { version: number } }>("task.claim", { id: "B", owner: "agent-1" });
    const failedB = await call<{ task: { status: string; version: number } }>("task.fail", {
      id: "B", owner: "agent-1", expected_version: claimB.task.version, error: { code: "TIMEOUT" },
    });
    assert.equal(failedB.task.status, "failed");

    await err("task.supersede", { id: "B", new_task_id: "B_bad", title: "Cyclic repl", depends_on: ["C"] }, "CYCLE_DETECTED");
    const sup = await call<{ superseded: { status: string; superseded_by: string }; replacement: { id: string; depends_on: string[] } }>("task.supersede", {
      id: "B", new_task_id: "B2", title: "Task B v2", expected_version: failedB.task.version,
    });
    assert.equal(sup.superseded.status, "superseded");
    assert.equal(sup.superseded.superseded_by, "B2");
    assert.equal(sup.replacement.id, "B2");
    assert.deepEqual(sup.replacement.depends_on, ["A"]);
    assert.deepEqual((await getTask("C")).depends_on, ["B2"]);

    // C still blocked until B2 completes
    await err("task.claim", { id: "C", owner: "agent-1" }, "CONFLICT");
    await call("task.claim", { id: "B2", owner: "agent-1" });
    await call("task.complete", { id: "B2", owner: "agent-1" });
    assert.equal((await call<{ task: { status: string } }>("task.claim", { id: "C", owner: "agent-1" })).task.status, "claimed");
  } finally {
    db.close();
  }
});

test("lease.{acquire,renew,release,sweep_expired}: mutual exclusion, monotonic tokens, zero renew leak (INV-9)", async () => {
  const { db, advanceClock, call, err } = createTestEnv(100_000);
  try {
    const a1 = await call<{ lease: { fencing_token: number; expires_at_ms: number } }>("lease.acquire", { resource_key: "res:1", owner: "w1", ttl_ms: 1_000 });
    assert.equal(a1.lease.fencing_token, 1);
    assert.equal(a1.lease.expires_at_ms, 101_000);

    // Strict mutual exclusion (even same owner cannot double-acquire while active)
    await err("lease.acquire", { resource_key: "res:1", owner: "w2", ttl_ms: 1_000 }, "CONFLICT");
    await err("lease.acquire", { resource_key: "res:1", owner: "w1", ttl_ms: 1_000 }, "CONFLICT");

    // 20 consecutive renewals: same token, extended expiry, strictly 1 row (zero lease leak: INV-9)
    for (let i = 0; i < 20; i++) {
      advanceClock(500);
      const r = await call<{ lease: { fencing_token: number; expires_at_ms: number } }>("lease.renew", {
        resource_key: "res:1", owner: "w1", fencing_token: 1, ttl_ms: 1_000,
      });
      assert.equal(r.lease.fencing_token, 1);
      assert.equal(r.lease.expires_at_ms, 100_000 + (i + 1) * 500 + 1_000);
    }
    assert.equal((db.prepare("SELECT COUNT(*) AS cnt FROM leases WHERE resource_key = 'res:1'").get() as { cnt: number }).cnt, 1);

    // Wrong owner / wrong token rejected on renew & release
    await err("lease.renew", { resource_key: "res:1", owner: "w2", fencing_token: 1, ttl_ms: 1_000 }, "CONFLICT");
    await err("lease.release", { resource_key: "res:1", owner: "w2", fencing_token: 1 }, "CONFLICT");
    await err("lease.release", { resource_key: "res:1", owner: "w1", fencing_token: 999 }, "CONFLICT");

    // Valid release -> double release fails -> next acquire gets strictly incremented fencing_token = 2
    const rel = await call<{ released: boolean; resource_key: string; fencing_token: number }>("lease.release", { resource_key: "res:1", owner: "w1", fencing_token: 1 });
    assert.deepEqual(rel, { released: true, resource_key: "res:1", fencing_token: 1 });
    await err("lease.release", { resource_key: "res:1", owner: "w1", fencing_token: 1 }, "LEASE_EXPIRED");
    assert.equal((await call<{ lease: { fencing_token: number } }>("lease.acquire", { resource_key: "res:1", owner: "w2", ttl_ms: 1_000 })).lease.fencing_token, 2);

    // Acquire second resource with longer TTL, then advance clock to expire only res:1
    await call("lease.acquire", { resource_key: "res:2", owner: "w3", ttl_ms: 10_000 });
    advanceClock(1_000);
    await err("lease.renew", { resource_key: "res:1", owner: "w2", fencing_token: 2, ttl_ms: 1_000 }, "LEASE_EXPIRED");

    const swept = await call<{ swept: number; resource_keys: string[] }>("lease.sweep_expired", {});
    assert.equal(swept.swept, 1);
    assert.deepEqual(swept.resource_keys, ["res:1"]);

    // After sweep, next acquire STILL increments monotonically to fencing_token = 3; stale holder rejected
    assert.equal((await call<{ lease: { fencing_token: number } }>("lease.acquire", { resource_key: "res:1", owner: "w4", ttl_ms: 1_000 })).lease.fencing_token, 3);
    await err("lease.renew", { resource_key: "res:1", owner: "w2", fencing_token: 2, ttl_ms: 1_000 }, "CONFLICT");
    await err("lease.release", { resource_key: "res:1", owner: "w2", fencing_token: 2 }, "CONFLICT");
  } finally {
    db.close();
  }
});

test("turn.{begin,record_event,settle,recover,ledger}: idempotent CAS, key-permutation invariance, and safe recovery", async () => {
  const { db, advanceClock, call, err } = createTestEnv(200_000);
  try {
    await call("goal.create", { id: "g1", title: "Turn Goal", status: "active" });
    await call("task.add", { id: "t1", goal_id: "g1", title: "Work" });

    assert.equal((await call<{ turn: { status: string } }>("turn.begin", { id: "turn-1", goal_id: "g1", task_id: "t1", agent_id: "a1" })).turn.status, "running");
    advanceClock(500);
    await call("turn.begin", { id: "turn-2", goal_id: "g1", agent_id: "a2" });

    const ev = await call<{ event: { seq: number; digest: string } }>("turn.record_event", {
      goal_id: "g1", turn_id: "turn-1", kind: "tool.called", payload: { z: 1, a: 2 },
    });
    assert.ok(ev.event.seq > 0);
    assert.equal(ev.event.digest.length, 64);

    // turn.recover safely inspects unsettled turns without mutating
    assert.deepEqual((await call<{ unsettled_turns: Array<{ id: string }> }>("turn.recover", { goal_id: "g1" })).unsettled_turns.map((t) => t.id), ["turn-1", "turn-2"]);
    assert.deepEqual((await call<{ unsettled_turns: Array<{ id: string }> }>("turn.recover", { goal_id: "g1", stale_before_ms: 200_100 })).unsettled_turns.map((t) => t.id), ["turn-1"]);

    // Settle turn-1 with adversarial Unicode/punctuation nested payload
    const res1 = await call<{ turn: { status: string }; request_digest: string; replayed: boolean }>("turn.settle", {
      turn_id: "turn-1", effect_id: "eff-turn-1", status: "completed",
      result: { "a_b": 1, "a-b": 2, ch: { z: "🚀", aa: "中", d: "café" } },
    });
    assert.equal(res1.replayed, false);
    assert.equal(res1.turn.status, "completed");

    const ledgerCountAfterFirst = (await call<{ events: unknown[] }>("turn.ledger", { turn_id: "turn-1" })).events.length;

    // Exact logical replay with completely reversed key order -> identical digest, replayed=true, zero duplicate ledger events!
    const res2 = await call<{ request_digest: string; replayed: boolean }>("turn.settle", {
      turn_id: "turn-1", effect_id: "eff-turn-1", status: "completed",
      result: { ch: { d: "café", aa: "中", z: "🚀" }, "a-b": 2, "a_b": 1 },
    });
    assert.equal(res2.replayed, true);
    assert.equal(res2.request_digest, res1.request_digest);

    const ledgerAfterReplay = await call<{ events: Array<{ seq: number }>; next_seq: number | null }>("turn.ledger", { turn_id: "turn-1" });
    assert.equal(ledgerAfterReplay.events.length, ledgerCountAfterFirst);
    assert.equal(ledgerAfterReplay.next_seq, ledgerAfterReplay.events[ledgerAfterReplay.events.length - 1]!.seq);

    // Conflicting replay, re-settling with new effect_id, and recording late event all fail with CONFLICT
    await err("turn.settle", { turn_id: "turn-1", effect_id: "eff-turn-1", status: "completed", result: { different: true } }, "CONFLICT");
    await err("turn.settle", { turn_id: "turn-1", effect_id: "eff-turn-1-new", status: "completed" }, "CONFLICT");
    await err("turn.record_event", { turn_id: "turn-1", kind: "late.event", payload: {} }, "CONFLICT");

    // turn-1 no longer unsettled; ledger pagination via after_seq works
    assert.deepEqual((await call<{ unsettled_turns: Array<{ id: string }> }>("turn.recover", { goal_id: "g1" })).unsettled_turns.map((t) => t.id), ["turn-2"]);
    const page1 = await call<{ events: Array<{ seq: number }>; next_seq: number }>("turn.ledger", { goal_id: "g1", limit: 2 });
    assert.equal(page1.events.length, 2);
    const page2 = await call<{ events: Array<{ seq: number }> }>("turn.ledger", { goal_id: "g1", after_seq: page1.next_seq, limit: 2 });
    assert.ok(page2.events.length > 0 && page2.events[0]!.seq > page1.next_seq);
  } finally {
    db.close();
  }
});

test("budget.{configure,admit,spend,void,status}: atomic limits, INV-5 effect_ref symmetry, idempotency, single void", async () => {
  const { db, call, err, getBudget } = createTestEnv(300_000);
  try {
    await call("goal.create", { id: "g1", title: "Budget Goal" });

    const cfg = await call<{ budget: { limit_units: number; spent_units: number; remaining_units: number } }>("budget.configure", { goal_id: "g1", limit_units: 100 });
    assert.equal(cfg.budget.limit_units, 100);
    assert.equal(cfg.budget.remaining_units, 100);

    await err("budget.spend", { effect_id: "neg", goal_id: "g1", units: -5 }, "INVALID_ARGUMENT");
    assert.equal((await call<{ admitted: boolean }>("budget.admit", { goal_id: "g1", units: 60 })).admitted, true);
    assert.equal((await call<{ admitted: boolean }>("budget.admit", { goal_id: "g1", units: 101 })).admitted, false);

    // INV-5 symmetry: todo_id and replan_id spends auto-set effect_ref === effect_id
    const todoSpend = await call<{ entry: { effect_id: string; effect_ref: string; todo_id: string }; budget: { spent_units: number }; request_digest: string; replayed: boolean }>("budget.spend", {
      effect_id: "eff-todo-1", goal_id: "g1", todo_id: "todo-42", units: 40, meta: { "a-b": 1, "a_b": 2, ch: "x", d: "y" },
    });
    assert.equal(todoSpend.replayed, false);
    assert.equal(todoSpend.entry.effect_ref, "eff-todo-1");
    assert.equal(todoSpend.entry.todo_id, "todo-42");
    assert.equal(todoSpend.budget.spent_units, 40);

    const replanSpend = await call<{ entry: { effect_id: string; effect_ref: string; replan_id: string }; budget: { spent_units: number } }>("budget.spend", {
      effect_id: "eff-replan-1", goal_id: "g1", replan_id: "replan-7", units: 35,
    });
    assert.equal(replanSpend.entry.effect_ref, "eff-replan-1");
    assert.equal(replanSpend.entry.replan_id, "replan-7");
    assert.equal(replanSpend.budget.spent_units, 75);

    // Mismatched explicit effect_ref rejected
    await err("budget.spend", { effect_id: "eff-bad-ref", effect_ref: "other", goal_id: "g1", units: 1 }, "INVALID_ARGUMENT");

    // Idempotent replay with permuted meta keys -> replayed=true, zero double-debit
    const replay = await call<{ request_digest: string; replayed: boolean }>("budget.spend", {
      effect_id: "eff-todo-1", goal_id: "g1", todo_id: "todo-42", units: 40, meta: { d: "y", ch: "x", "a_b": 2, "a-b": 1 },
    });
    assert.equal(replay.replayed, true);
    assert.equal(replay.request_digest, todoSpend.request_digest);
    assert.equal((await getBudget("g1")).spent_units, 75);

    // Conflicting replay, overspend, and lowering limit below spent_units rejected
    await err("budget.spend", { effect_id: "eff-todo-1", goal_id: "g1", todo_id: "todo-42", units: 41 }, "CONFLICT");
    await err("budget.spend", { effect_id: "eff-over", goal_id: "g1", units: 26 }, "BUDGET_EXCEEDED");
    await err("budget.configure", { goal_id: "g1", limit_units: 70 }, "BUDGET_EXCEEDED");

    // Atomic void refunds ONCE ONLY; second void fails CONFLICT; replay after void stays idempotent
    const v1 = await call<{ voided: boolean; entry: { voided: boolean }; budget: { spent_units: number; remaining_units: number } }>("budget.void", {
      effect_id: "eff-todo-1", reason: "canceled",
    });
    assert.equal(v1.voided, true);
    assert.equal(v1.entry.voided, true);
    assert.equal(v1.budget.spent_units, 35);
    assert.equal(v1.budget.remaining_units, 65);

    await err("budget.void", { effect_id: "eff-todo-1" }, "CONFLICT");
    assert.equal((await getBudget("g1")).spent_units, 35);

    const replayAfterVoid = await call<{ replayed: boolean }>("budget.spend", {
      effect_id: "eff-todo-1", goal_id: "g1", todo_id: "todo-42", units: 40, meta: { "a-b": 1, "a_b": 2, ch: "x", d: "y" },
    });
    assert.equal(replayAfterVoid.replayed, true);
    assert.equal((await getBudget("g1")).spent_units, 35);
  } finally {
    db.close();
  }
});

test("verify.{register_gate,record_result,evaluate}: strictly fail-closed and guards goal completion", async () => {
  const { db, call, err } = createTestEnv(400_000);
  try {
    await call("goal.create", { id: "g1", title: "Verified Goal" });
    await call("goal.transition", { id: "g1", to_status: "active", expected_version: 1 });
    await call("goal.transition", { id: "g1", to_status: "verifying", expected_version: 2 });

    // Zero gates => fail-closed!
    const evalEmpty = await call<{ passed: boolean; required_total: number }>("verify.evaluate", { goal_id: "g1" });
    assert.equal(evalEmpty.passed, false);
    assert.equal(evalEmpty.required_total, 0);
    await err("verify.evaluate", { goal_id: "g1", strict: true }, "GATE_FAILED");

    // Register 2 required gates + 1 optional gate
    await call("verify.register_gate", { id: "gate-ci", goal_id: "g1", name: "CI", required: true });
    await call("verify.register_gate", { id: "gate-dst", goal_id: "g1", name: "DST", required: true });
    await call("verify.register_gate", { id: "gate-opt", goal_id: "g1", name: "Bench", required: false });

    // Goal cannot complete while required gates are missing (GATE_FAILED)
    await err("goal.transition", { id: "g1", to_status: "completed", expected_version: 3 }, "GATE_FAILED");

    // Pass gate-ci only -> still fails closed (gate-dst missing)
    await call("verify.record_result", { gate_id: "gate-ci", passed: true, evidence: { run: 1 } });
    const evalPartial = await call<{ passed: boolean; missing_gates: string[]; failed_gates: string[] }>("verify.evaluate", { goal_id: "g1" });
    assert.equal(evalPartial.passed, false);
    assert.deepEqual(evalPartial.missing_gates, ["gate-dst"]);
    assert.deepEqual(evalPartial.failed_gates, []);

    // Optional gate fails, gate-dst passes -> all required gates latest=passed => passed: true!
    await call("verify.record_result", { gate_id: "gate-opt", passed: false });
    await call("verify.record_result", { gate_id: "gate-dst", passed: true });
    const evalPass = await call<{ passed: boolean; required_total: number; required_passed: number }>("verify.evaluate", { goal_id: "g1" });
    assert.equal(evalPass.passed, true);
    assert.equal(evalPass.required_total, 2);
    assert.equal(evalPass.required_passed, 2);

    // Same-timestamp regression (rowid DESC tie-breaker): gate-ci fails at SAME ms -> fails closed!
    await call("verify.record_result", { gate_id: "gate-ci", passed: false, evidence: { flake: true } });
    const evalRegressed = await call<{ passed: boolean; failed_gates: string[] }>("verify.evaluate", { goal_id: "g1" });
    assert.equal(evalRegressed.passed, false);
    assert.deepEqual(evalRegressed.failed_gates, ["gate-ci"]);
    await err("goal.transition", { id: "g1", to_status: "completed", expected_version: 3 }, "GATE_FAILED");

    // Re-pass gate-ci at same timestamp -> evaluate passes AND goal.transition -> completed succeeds!
    await call("verify.record_result", { gate_id: "gate-ci", passed: true });
    assert.equal((await call<{ passed: boolean }>("verify.evaluate", { goal_id: "g1", strict: true })).passed, true);
    const completed = await call<{ goal: { status: string; version: number } }>("goal.transition", { id: "g1", to_status: "completed", expected_version: 3 });
    assert.equal(completed.goal.status, "completed");
    assert.equal(completed.goal.version, 4);
  } finally {
    db.close();
  }
});

test("canonicalJson & sha256Hex are 100% locale-invariant across C, en_US, cs_CZ, and tr_TR (INV-4)", () => {
  const payload = {
    "a_b": 1, "a-b": 2, ch: 3, d: 4, aa: 5, z: 6, I: 7, i: 8, "café": 9, cafe: 10,
    nested: { "🚀": [1, -0, null, true], "中": "ok" },
  };
  const expectedJson = canonicalJson(payload);
  const expectedHash = sha256Hex(expectedJson);
  assert.equal(codePointCompare("a-b", "a_b") < 0, true);
  assert.equal(codePointCompare("B", "a") < 0, true);

  assert.throws(() => canonicalJson({ x: Number.NaN }), (e: unknown) => e instanceof LoopdError && e.code === "INVALID_ARGUMENT");
  assert.throws(() => canonicalJson({ x: Number.POSITIVE_INFINITY }), (e: unknown) => e instanceof LoopdError && e.code === "INVALID_ARGUMENT");

  const typesUrl = new URL("../src/primitives/types.ts", import.meta.url).href;
  const script = `import { canonicalJson, sha256Hex } from ${JSON.stringify(typesUrl)};
    const p = ${JSON.stringify(payload)};
    process.stdout.write(sha256Hex(canonicalJson(p)));`;

  for (const locale of ["C", "en_US.UTF-8", "cs_CZ.UTF-8", "tr_TR.UTF-8"]) {
    const out = spawnSync(process.execPath, ["--no-warnings", "--experimental-strip-types", "--input-type=module", "-e", script], {
      env: { ...process.env, LC_ALL: locale, LANG: locale },
      encoding: "utf8",
    });
    assert.equal(out.status, 0, `locale ${locale} subprocess failed: ${out.stderr}`);
    assert.equal(out.stdout, expectedHash, `digest diverged under LC_ALL=${locale}`);
  }
});
