import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { fileURLToPath } from "node:url";

import {
  LoopdError,
  PRIMITIVE_METHODS,
  canonicalJson,
  codePointCompare,
  createPrimitivesRouter,
  sha256Hex,
  type StorageBackend,
} from "../src/primitives/index.ts";

/** Exact 11-table SQLite schema contract matching loopd/src/storage/schema.ts. */
const TEST_SCHEMA_DDL = `
CREATE TABLE IF NOT EXISTS goals (
  id TEXT PRIMARY KEY,
  title TEXT NOT NULL,
  spec_json TEXT NOT NULL DEFAULT '{}',
  status TEXT NOT NULL DEFAULT 'draft',
  version INTEGER NOT NULL DEFAULT 1,
  created_at_ms INTEGER NOT NULL,
  updated_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS tasks (
  id TEXT PRIMARY KEY,
  goal_id TEXT NOT NULL,
  title TEXT NOT NULL,
  payload_json TEXT NOT NULL DEFAULT '{}',
  status TEXT NOT NULL DEFAULT 'pending',
  owner TEXT,
  lease_fencing_token INTEGER,
  superseded_by TEXT,
  version INTEGER NOT NULL DEFAULT 1,
  created_at_ms INTEGER NOT NULL,
  updated_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS task_deps (
  task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
  depends_on_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
  PRIMARY KEY (task_id, depends_on_id)
);
CREATE TABLE IF NOT EXISTS leases (
  resource_key TEXT PRIMARY KEY,
  owner TEXT,
  fencing_token INTEGER NOT NULL DEFAULT 0,
  expires_at_ms INTEGER NOT NULL DEFAULT 0,
  updated_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS turns (
  id TEXT PRIMARY KEY,
  goal_id TEXT NOT NULL,
  task_id TEXT,
  agent_id TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'active',
  effect_id TEXT UNIQUE,
  result_json TEXT,
  started_at_ms INTEGER NOT NULL,
  settled_at_ms INTEGER
);
CREATE TABLE IF NOT EXISTS ledger_events (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  goal_id TEXT NOT NULL,
  turn_id TEXT,
  kind TEXT NOT NULL,
  payload_json TEXT NOT NULL DEFAULT '{}',
  digest TEXT NOT NULL,
  created_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS budgets (
  goal_id TEXT PRIMARY KEY,
  limit_units INTEGER NOT NULL,
  spent_units INTEGER NOT NULL DEFAULT 0,
  reserved_units INTEGER NOT NULL DEFAULT 0,
  updated_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS budget_entries (
  effect_id TEXT PRIMARY KEY,
  goal_id TEXT NOT NULL REFERENCES budgets(goal_id) ON DELETE CASCADE,
  turn_id TEXT,
  todo_id TEXT,
  replan_id TEXT,
  effect_ref TEXT,
  units INTEGER NOT NULL,
  kind TEXT NOT NULL,
  request_digest TEXT NOT NULL,
  voided INTEGER NOT NULL DEFAULT 0,
  created_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS verifier_gates (
  id TEXT PRIMARY KEY,
  goal_id TEXT NOT NULL,
  name TEXT NOT NULL,
  required INTEGER NOT NULL DEFAULT 1,
  spec_json TEXT NOT NULL DEFAULT '{}',
  created_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS verifier_results (
  id TEXT PRIMARY KEY,
  gate_id TEXT NOT NULL REFERENCES verifier_gates(id) ON DELETE CASCADE,
  goal_id TEXT NOT NULL,
  turn_id TEXT,
  passed INTEGER NOT NULL,
  evidence_json TEXT NOT NULL DEFAULT '{}',
  created_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS idempotency_receipts (
  effect_id TEXT PRIMARY KEY,
  request_digest TEXT NOT NULL,
  response_json TEXT NOT NULL,
  created_at_ms INTEGER NOT NULL
);
`;

function createTestEnv(initialTimeMs = 1_000_000) {
  const db = new DatabaseSync(":memory:");
  db.exec("PRAGMA foreign_keys = ON;");
  db.exec(TEST_SCHEMA_DDL);

  let nowMs = initialTimeMs;
  let writes = 0;
  let reads = 0;

  const storage: StorageBackend = {
    async enqueueWrite<T>(fn: (d: DatabaseSync) => T): Promise<T> {
      db.exec("SAVEPOINT sp_test");
      try {
        const res = fn(db);
        db.exec("RELEASE sp_test");
        writes += 1;
        return res;
      } catch (err) {
        db.exec("ROLLBACK TO sp_test");
        db.exec("RELEASE sp_test");
        throw err;
      }
    },
    read<T>(fn: (d: DatabaseSync) => T): T {
      reads += 1;
      return fn(db);
    },
    stats() {
      return { opsCommitted: writes, totalReads: reads };
    },
  };

  const clock = () => nowMs;
  const setClock = (t: number) => {
    nowMs = t;
  };
  const advanceClock = (deltaMs: number) => {
    nowMs += deltaMs;
  };
  const router = createPrimitivesRouter(storage, clock);

  return { db, storage, router, clock, setClock, advanceClock };
}

async function expectLoopdError(
  promise: Promise<unknown>,
  expectedCode: string,
): Promise<LoopdError> {
  try {
    await promise;
    assert.fail(`Expected LoopdError(${expectedCode}), but call succeeded`);
  } catch (err) {
    assert.ok(err instanceof LoopdError, `Expected LoopdError, got: ${String(err)}`);
    assert.equal(err.code, expectedCode, `Expected error code ${expectedCode}, got ${err.code}: ${err.message}`);
    return err;
  }
}

test("router registers all 28 core methods, validates args, and maps errors cleanly", async () => {
  const { router, db } = createTestEnv();
  try {
    assert.equal(PRIMITIVE_METHODS.length, 28);
    assert.equal(router.methods.length, 28);
    for (const m of PRIMITIVE_METHODS) {
      assert.equal(router.has(m), true, `missing method ${m}`);
    }
    assert.equal(router.has("unknown.method"), false);

    const errUnknown = await expectLoopdError(router.dispatch("no.such.method", {}), "METHOD_NOT_FOUND");
    assert.equal(errUnknown.toJSON().code, "METHOD_NOT_FOUND");

    await expectLoopdError(router.dispatch("", {}), "INVALID_ARGUMENT");
    await expectLoopdError(router.dispatch("goal.list", ["not-an-object"]), "INVALID_ARGUMENT");
  } finally {
    db.close();
  }
});

test("static hygiene: zero forbidden external lock or locale-collation tokens in loopd/src/primitives", () => {
  const primDir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../src/primitives");
  const files = fs.readdirSync(primDir).filter((f) => f.endsWith(".ts"));
  assert.equal(files.length, 10);
  const banned = [
    "withFileMutation" + "Lock",
    "fl" + "ock",
    ".ts-effect." + "lock",
    "O_" + "EXCL",
    ".locale" + "Compare(",
  ];
  for (const file of files) {
    const content = fs.readFileSync(path.join(primDir, file), "utf8");
    for (const token of banned) {
      assert.equal(content.includes(token), false, `Forbidden token ${token} found in ${file}`);
    }
  }
});

test("goal.{create,get,list,transition}: state machine, expected_version CAS, and ledger audit", async () => {
  const { router, db, advanceClock } = createTestEnv(10_000);
  try {
    const created = (await router.dispatch("goal.create", {
      id: "g1",
      title: "Ship loopd v0.1",
      spec: { priority: 1, b: 2, a: 1 },
    })) as { goal: { id: string; status: string; version: number; spec: Record<string, unknown> } };
    assert.equal(created.goal.id, "g1");
    assert.equal(created.goal.status, "draft");
    assert.equal(created.goal.version, 1);

    // Duplicate ID rejected
    await expectLoopdError(router.dispatch("goal.create", { id: "g1", title: "dup" }), "CONFLICT");

    // Illegal transitions from draft
    await expectLoopdError(router.dispatch("goal.transition", { id: "g1", to_status: "completed", expected_version: 1 }), "CONFLICT");
    await expectLoopdError(router.dispatch("goal.transition", { id: "g1", to_status: "verifying", expected_version: 1 }), "CONFLICT");
    await expectLoopdError(router.dispatch("goal.transition", { id: "g1", to_status: "paused", expected_version: 1 }), "CONFLICT");

    // Legal chain: draft -> active -> paused -> active -> verifying -> completed
    advanceClock(100);
    const t1 = (await router.dispatch("goal.transition", { id: "g1", to_status: "active", expected_version: 1 })) as { goal: { status: string; version: number } };
    assert.equal(t1.goal.status, "active");
    assert.equal(t1.goal.version, 2);

    // Stale expected_version fails with CONFLICT
    await expectLoopdError(router.dispatch("goal.transition", { id: "g1", to_status: "paused", expected_version: 1 }), "CONFLICT");

    // Cannot skip verifying -> completed directly from active
    await expectLoopdError(router.dispatch("goal.transition", { id: "g1", to_status: "completed", expected_version: 2 }), "CONFLICT");

    const t2 = (await router.dispatch("goal.transition", { id: "g1", to_status: "paused", expected_version: 2 })) as { goal: { status: string; version: number } };
    assert.equal(t2.goal.status, "paused");
    assert.equal(t2.goal.version, 3);

    // Cannot jump from paused -> verifying
    await expectLoopdError(router.dispatch("goal.transition", { id: "g1", to_status: "verifying", expected_version: 3 }), "CONFLICT");

    const t3 = (await router.dispatch("goal.transition", { id: "g1", to_status: "active", expected_version: 3 })) as { goal: { status: string; version: number } };
    assert.equal(t3.goal.version, 4);

    const t4 = (await router.dispatch("goal.transition", { id: "g1", to_status: "verifying", expected_version: 4 })) as { goal: { status: string; version: number } };
    assert.equal(t4.goal.status, "verifying");
    assert.equal(t4.goal.version, 5);

    const t5 = (await router.dispatch("goal.transition", { id: "g1", to_status: "completed", expected_version: 5 })) as { goal: { status: string; version: number } };
    assert.equal(t5.goal.status, "completed");
    assert.equal(t5.goal.version, 6);

    // Terminal completed cannot transition further
    await expectLoopdError(router.dispatch("goal.transition", { id: "g1", to_status: "active", expected_version: 6 }), "CONFLICT");

    // Verify get + list + ledger events
    const got = (await router.dispatch("goal.get", { id: "g1" })) as { goal: { status: string; version: number } };
    assert.equal(got.goal.status, "completed");
    assert.equal(got.goal.version, 6);

    await router.dispatch("goal.create", { id: "g2", title: "Second goal" });
    const listCompleted = (await router.dispatch("goal.list", { status: "completed" })) as { goals: Array<{ id: string }> };
    assert.deepEqual(listCompleted.goals.map((g) => g.id), ["g1"]);

    const ledger = (await router.dispatch("turn.ledger", { goal_id: "g1" })) as { events: Array<{ kind: string; seq: number }> };
    assert.equal(ledger.events.length, 6);
    assert.equal(ledger.events[0]!.kind, "goal.created");
    assert.equal(ledger.events.slice(1).every((e) => e.kind === "goal.transitioned"), true);
    for (let i = 1; i < ledger.events.length; i++) {
      assert.ok(ledger.events[i]!.seq > ledger.events[i - 1]!.seq);
    }
  } finally {
    db.close();
  }
});

test("task.{add,get,list,claim,complete,fail,supersede}: DAG cycles, dep readiness, CAS, and lease fencing", async () => {
  const { router, db, advanceClock } = createTestEnv(50_000);
  try {
    await router.dispatch("goal.create", { id: "g1", title: "DAG Goal" });

    // Self-dependency cycle rejected immediately
    await expectLoopdError(
      router.dispatch("task.add", { id: "self", goal_id: "g1", title: "Self loop", depends_on: ["self"] }),
      "CYCLE_DETECTED",
    );

    // Build A <- B <- C
    await router.dispatch("task.add", { id: "A", goal_id: "g1", title: "Task A" });
    await router.dispatch("task.add", { id: "B", goal_id: "g1", title: "Task B", depends_on: ["A"] });
    await router.dispatch("task.add", { id: "C", goal_id: "g1", title: "Task C", depends_on: ["B"] });

    // 4-node cycle via blocks (D depends on C and blocks A => A -> D -> C -> B -> A)
    await expectLoopdError(
      router.dispatch("task.add", { id: "D", goal_id: "g1", title: "Cycle D", depends_on: ["C"], blocks: ["A"] }),
      "CYCLE_DETECTED",
    );
    await expectLoopdError(router.dispatch("task.get", { id: "D" }), "NOT_FOUND");

    // Dependency readiness: B and C cannot be claimed while A is not completed
    await expectLoopdError(router.dispatch("task.claim", { id: "B", owner: "agent-1" }), "CONFLICT");
    await expectLoopdError(router.dispatch("task.complete", { id: "B", owner: "agent-1" }), "CONFLICT");

    const ready1 = (await router.dispatch("task.list", { goal_id: "g1", ready_only: true })) as { tasks: Array<{ id: string }> };
    assert.deepEqual(ready1.tasks.map((t) => t.id), ["A"]);

    // Lease + fencing token enforcement on task A
    const l1 = (await router.dispatch("lease.acquire", { resource_key: "task:A", owner: "agent-1", ttl_ms: 5_000 })) as {
      lease: { fencing_token: number };
    };
    assert.equal(l1.lease.fencing_token, 1);

    // Another owner cannot claim leased task A
    await expectLoopdError(router.dispatch("task.claim", { id: "A", owner: "agent-2" }), "CONFLICT");

    const claimedA = (await router.dispatch("task.claim", {
      id: "A",
      owner: "agent-1",
      fencing_token: 1,
      expected_version: 1,
    })) as { task: { status: string; version: number; lease_fencing_token: number } };
    assert.equal(claimedA.task.status, "claimed");
    assert.equal(claimedA.task.version, 2);
    assert.equal(claimedA.task.lease_fencing_token, 1);

    // Completing leased task without or with wrong fencing_token fails with LEASE_EXPIRED
    await expectLoopdError(router.dispatch("task.complete", { id: "A", owner: "agent-1" }), "LEASE_EXPIRED");
    await expectLoopdError(router.dispatch("task.complete", { id: "A", owner: "agent-1", fencing_token: 99 }), "LEASE_EXPIRED");

    // Lease expires -> agent-1 can no longer complete; agent-2 acquires token 2 and takes over
    advanceClock(6_000);
    await expectLoopdError(router.dispatch("task.complete", { id: "A", owner: "agent-1", fencing_token: 1 }), "LEASE_EXPIRED");

    const l2 = (await router.dispatch("lease.acquire", { resource_key: "task:A", owner: "agent-2", ttl_ms: 5_000 })) as {
      lease: { fencing_token: number };
    };
    assert.equal(l2.lease.fencing_token, 2);

    const takeoverA = (await router.dispatch("task.claim", { id: "A", owner: "agent-2", fencing_token: 2 })) as {
      task: { owner: string; lease_fencing_token: number; version: number };
    };
    assert.equal(takeoverA.task.owner, "agent-2");
    assert.equal(takeoverA.task.lease_fencing_token, 2);
    assert.equal(takeoverA.task.version, 3);

    // Stale CAS version rejected
    await expectLoopdError(
      router.dispatch("task.complete", { id: "A", owner: "agent-2", fencing_token: 2, expected_version: 2 }),
      "CONFLICT",
    );

    const doneA = (await router.dispatch("task.complete", {
      id: "A",
      owner: "agent-2",
      fencing_token: 2,
      expected_version: 3,
      result: { ok: true },
    })) as { task: { status: string; version: number } };
    assert.equal(doneA.task.status, "completed");
    assert.equal(doneA.task.version, 4);

    // Now B is ready! Fail B, then supersede B with B2 (testing cycle rejection + dependent rewiring).
    const claimB = (await router.dispatch("task.claim", { id: "B", owner: "agent-1" })) as { task: { version: number } };
    const failedB = (await router.dispatch("task.fail", {
      id: "B",
      owner: "agent-1",
      expected_version: claimB.task.version,
      error: { code: "TIMEOUT" },
    })) as { task: { status: string; version: number } };
    assert.equal(failedB.task.status, "failed");

    // Superseding B with replacement depending on C (which depends on B) MUST fail with CYCLE_DETECTED
    await expectLoopdError(
      router.dispatch("task.supersede", { id: "B", new_task_id: "B_bad", title: "Cyclic repl", depends_on: ["C"] }),
      "CYCLE_DETECTED",
    );

    // Clean supersede B -> B2 (inherits A dep, rewires C -> B2)
    const sup = (await router.dispatch("task.supersede", {
      id: "B",
      new_task_id: "B2",
      title: "Task B v2",
      expected_version: failedB.task.version,
    })) as { superseded: { status: string; superseded_by: string }; replacement: { id: string; depends_on: string[] } };
    assert.equal(sup.superseded.status, "superseded");
    assert.equal(sup.superseded.superseded_by, "B2");
    assert.equal(sup.replacement.id, "B2");
    assert.deepEqual(sup.replacement.depends_on, ["A"]);

    const taskC = (await router.dispatch("task.get", { id: "C" })) as { task: { depends_on: string[] } };
    assert.deepEqual(taskC.task.depends_on, ["B2"]);

    // C still blocked until B2 completes
    await expectLoopdError(router.dispatch("task.claim", { id: "C", owner: "agent-1" }), "CONFLICT");
    await router.dispatch("task.claim", { id: "B2", owner: "agent-1" });
    await router.dispatch("task.complete", { id: "B2", owner: "agent-1" });

    // Now C succeeds
    const claimedC = (await router.dispatch("task.claim", { id: "C", owner: "agent-1" })) as { task: { status: string } };
    assert.equal(claimedC.task.status, "claimed");
  } finally {
    db.close();
  }
});

test("lease.{acquire,renew,release,sweep_expired}: mutual exclusion, monotonic tokens, zero renew leak (INV-9)", async () => {
  const { router, db, advanceClock } = createTestEnv(100_000);
  try {
    const a1 = (await router.dispatch("lease.acquire", { resource_key: "res:1", owner: "w1", ttl_ms: 1_000 })) as {
      lease: { fencing_token: number; expires_at_ms: number };
    };
    assert.equal(a1.lease.fencing_token, 1);
    assert.equal(a1.lease.expires_at_ms, 101_000);

    // Strict mutual exclusion (even same owner cannot double-acquire while active)
    await expectLoopdError(router.dispatch("lease.acquire", { resource_key: "res:1", owner: "w2", ttl_ms: 1_000 }), "CONFLICT");
    await expectLoopdError(router.dispatch("lease.acquire", { resource_key: "res:1", owner: "w1", ttl_ms: 1_000 }), "CONFLICT");

    // 20 consecutive renewals: same token, extended expiry, strictly 1 row (zero lease leak: INV-9)
    for (let i = 0; i < 20; i++) {
      advanceClock(500);
      const r = (await router.dispatch("lease.renew", {
        resource_key: "res:1",
        owner: "w1",
        fencing_token: 1,
        ttl_ms: 1_000,
      })) as { lease: { fencing_token: number; expires_at_ms: number } };
      assert.equal(r.lease.fencing_token, 1);
      assert.equal(r.lease.expires_at_ms, 100_000 + (i + 1) * 500 + 1_000);
    }
    const rowCount = db.prepare("SELECT COUNT(*) AS cnt FROM leases WHERE resource_key = 'res:1'").get() as { cnt: number };
    assert.equal(rowCount.cnt, 1);

    // Wrong owner / wrong token rejected on renew & release
    await expectLoopdError(
      router.dispatch("lease.renew", { resource_key: "res:1", owner: "w2", fencing_token: 1, ttl_ms: 1_000 }),
      "CONFLICT",
    );
    await expectLoopdError(
      router.dispatch("lease.release", { resource_key: "res:1", owner: "w2", fencing_token: 1 }),
      "CONFLICT",
    );
    await expectLoopdError(
      router.dispatch("lease.release", { resource_key: "res:1", owner: "w1", fencing_token: 999 }),
      "CONFLICT",
    );

    // Valid release -> next acquire gets strictly incremented fencing_token = 2
    const rel = (await router.dispatch("lease.release", { resource_key: "res:1", owner: "w1", fencing_token: 1 })) as {
      released: boolean;
      fencing_token: number;
    };
    assert.equal(rel.released, true);
    assert.equal(rel.fencing_token, 1);

    // Double release fails with LEASE_EXPIRED
    await expectLoopdError(
      router.dispatch("lease.release", { resource_key: "res:1", owner: "w1", fencing_token: 1 }),
      "LEASE_EXPIRED",
    );

    const a2 = (await router.dispatch("lease.acquire", { resource_key: "res:1", owner: "w2", ttl_ms: 1_000 })) as {
      lease: { fencing_token: number };
    };
    assert.equal(a2.lease.fencing_token, 2);

    // Acquire second resource with longer TTL, then advance clock to expire only res:1
    await router.dispatch("lease.acquire", { resource_key: "res:2", owner: "w3", ttl_ms: 10_000 });
    advanceClock(1_000);

    // Expired lease cannot be renewed
    await expectLoopdError(
      router.dispatch("lease.renew", { resource_key: "res:1", owner: "w2", fencing_token: 2, ttl_ms: 1_000 }),
      "LEASE_EXPIRED",
    );

    const swept = (await router.dispatch("lease.sweep_expired", {})) as { swept: number; resource_keys: string[] };
    assert.equal(swept.swept, 1);
    assert.deepEqual(swept.resource_keys, ["res:1"]);

    // After sweep, next acquire STILL increments monotonically to fencing_token = 3!
    const a3 = (await router.dispatch("lease.acquire", { resource_key: "res:1", owner: "w4", ttl_ms: 1_000 })) as {
      lease: { fencing_token: number };
    };
    assert.equal(a3.lease.fencing_token, 3);

    // Stale holder w2 cannot renew or release w4's lease
    await expectLoopdError(
      router.dispatch("lease.renew", { resource_key: "res:1", owner: "w2", fencing_token: 2, ttl_ms: 1_000 }),
      "CONFLICT",
    );
    await expectLoopdError(
      router.dispatch("lease.release", { resource_key: "res:1", owner: "w2", fencing_token: 2 }),
      "CONFLICT",
    );
  } finally {
    db.close();
  }
});

test("turn.{begin,record_event,settle,recover,ledger}: idempotent CAS, key-permutation invariance, and safe recovery", async () => {
  const { router, db, advanceClock } = createTestEnv(200_000);
  try {
    await router.dispatch("goal.create", { id: "g1", title: "Turn Goal" });
    await router.dispatch("task.add", { id: "t1", goal_id: "g1", title: "Work" });

    const b1 = (await router.dispatch("turn.begin", { id: "turn-1", goal_id: "g1", task_id: "t1", agent_id: "a1" })) as {
      turn: { id: string; status: string };
    };
    assert.equal(b1.turn.status, "running");

    advanceClock(500);
    await router.dispatch("turn.begin", { id: "turn-2", goal_id: "g1", agent_id: "a2" });

    const ev = (await router.dispatch("turn.record_event", {
      goal_id: "g1",
      turn_id: "turn-1",
      kind: "tool.called",
      payload: { z: 1, a: 2 },
    })) as { event: { seq: number; digest: string } };
    assert.ok(ev.event.seq > 0);
    assert.equal(ev.event.digest.length, 64);

    // turn.recover safely inspects unsettled turns without mutating
    const recAll = (await router.dispatch("turn.recover", { goal_id: "g1" })) as { unsettled_turns: Array<{ id: string }> };
    assert.deepEqual(recAll.unsettled_turns.map((t) => t.id), ["turn-1", "turn-2"]);

    const recStale = (await router.dispatch("turn.recover", { goal_id: "g1", stale_before_ms: 200_100 })) as {
      unsettled_turns: Array<{ id: string }>;
    };
    assert.deepEqual(recStale.unsettled_turns.map((t) => t.id), ["turn-1"]);

    // Settle turn-1 with adversarial Unicode/punctuation nested payload
    const res1 = (await router.dispatch("turn.settle", {
      turn_id: "turn-1",
      effect_id: "eff-turn-1",
      status: "completed",
      result: { "a_b": 1, "a-b": 2, ch: { z: "🚀", aa: "中", d: "café" } },
    })) as { turn: { status: string }; request_digest: string; replayed: boolean };
    assert.equal(res1.replayed, false);
    assert.equal(res1.turn.status, "completed");

    const ledgerCountAfterFirst = ((await router.dispatch("turn.ledger", { turn_id: "turn-1" })) as { events: unknown[] }).events.length;

    // Exact logical replay with completely reversed key order -> identical digest, replayed=true, zero duplicate ledger events!
    const res2 = (await router.dispatch("turn.settle", {
      turn_id: "turn-1",
      effect_id: "eff-turn-1",
      status: "completed",
      result: { ch: { d: "café", aa: "中", z: "🚀" }, "a-b": 2, "a_b": 1 },
    })) as { request_digest: string; replayed: boolean };
    assert.equal(res2.replayed, true);
    assert.equal(res2.request_digest, res1.request_digest);

    const ledgerAfterReplay = (await router.dispatch("turn.ledger", { turn_id: "turn-1" })) as {
      events: Array<{ seq: number }>;
      next_seq: number | null;
    };
    assert.equal(ledgerAfterReplay.events.length, ledgerCountAfterFirst);
    assert.equal(ledgerAfterReplay.next_seq, ledgerAfterReplay.events[ledgerAfterReplay.events.length - 1]!.seq);

    // Conflicting replay with same effect_id but different result -> CONFLICT
    await expectLoopdError(
      router.dispatch("turn.settle", {
        turn_id: "turn-1",
        effect_id: "eff-turn-1",
        status: "completed",
        result: { different: true },
      }),
      "CONFLICT",
    );

    // Settling already-settled turn with a new effect_id -> CONFLICT
    await expectLoopdError(
      router.dispatch("turn.settle", { turn_id: "turn-1", effect_id: "eff-turn-1-new", status: "completed" }),
      "CONFLICT",
    );

    // Recording event on settled turn -> CONFLICT
    await expectLoopdError(
      router.dispatch("turn.record_event", { turn_id: "turn-1", kind: "late.event", payload: {} }),
      "CONFLICT",
    );

    // turn-1 no longer unsettled in turn.recover
    const recAfter = (await router.dispatch("turn.recover", { goal_id: "g1" })) as { unsettled_turns: Array<{ id: string }> };
    assert.deepEqual(recAfter.unsettled_turns.map((t) => t.id), ["turn-2"]);

    // Ledger pagination via after_seq
    const page1 = (await router.dispatch("turn.ledger", { goal_id: "g1", limit: 2 })) as {
      events: Array<{ seq: number }>;
      next_seq: number;
    };
    assert.equal(page1.events.length, 2);
    const page2 = (await router.dispatch("turn.ledger", { goal_id: "g1", after_seq: page1.next_seq, limit: 2 })) as {
      events: Array<{ seq: number }>;
    };
    assert.ok(page2.events.length > 0);
    assert.ok(page2.events[0]!.seq > page1.next_seq);
  } finally {
    db.close();
  }
});

test("budget.{configure,admit,spend,void,status}: atomic limits, INV-5 effect_ref symmetry, idempotency, single void", async () => {
  const { router, db } = createTestEnv(300_000);
  try {
    await router.dispatch("goal.create", { id: "g1", title: "Budget Goal" });

    const cfg = (await router.dispatch("budget.configure", { goal_id: "g1", limit_units: 100 })) as {
      budget: { limit_units: number; spent_units: number; remaining_units: number };
    };
    assert.equal(cfg.budget.limit_units, 100);
    assert.equal(cfg.budget.remaining_units, 100);

    // Negative units rejected
    await expectLoopdError(
      router.dispatch("budget.spend", { effect_id: "neg", goal_id: "g1", units: -5 }),
      "INVALID_ARGUMENT",
    );

    // Admit check
    const admOk = (await router.dispatch("budget.admit", { goal_id: "g1", units: 60 })) as { admitted: boolean };
    assert.equal(admOk.admitted, true);
    const admNo = (await router.dispatch("budget.admit", { goal_id: "g1", units: 101 })) as { admitted: boolean };
    assert.equal(admNo.admitted, false);

    // INV-5 symmetry: todo_id spend auto-sets effect_ref === effect_id
    const todoSpend = (await router.dispatch("budget.spend", {
      effect_id: "eff-todo-1",
      goal_id: "g1",
      todo_id: "todo-42",
      units: 40,
      meta: { "a-b": 1, "a_b": 2, ch: "x", d: "y" },
    })) as { entry: { effect_id: string; effect_ref: string; todo_id: string }; budget: { spent_units: number }; request_digest: string; replayed: boolean };
    assert.equal(todoSpend.replayed, false);
    assert.equal(todoSpend.entry.effect_ref, "eff-todo-1");
    assert.equal(todoSpend.entry.todo_id, "todo-42");
    assert.equal(todoSpend.budget.spent_units, 40);

    // INV-5 symmetry: replan_id spend ALSO auto-sets effect_ref === effect_id
    const replanSpend = (await router.dispatch("budget.spend", {
      effect_id: "eff-replan-1",
      goal_id: "g1",
      replan_id: "replan-7",
      units: 35,
    })) as { entry: { effect_id: string; effect_ref: string; replan_id: string }; budget: { spent_units: number } };
    assert.equal(replanSpend.entry.effect_ref, "eff-replan-1");
    assert.equal(replanSpend.entry.replan_id, "replan-7");
    assert.equal(replanSpend.budget.spent_units, 75);

    // Mismatched explicit effect_ref rejected
    await expectLoopdError(
      router.dispatch("budget.spend", { effect_id: "eff-bad-ref", effect_ref: "other", goal_id: "g1", units: 1 }),
      "INVALID_ARGUMENT",
    );

    // Idempotent replay with permuted meta keys -> replayed=true, zero double-debit
    const replay = (await router.dispatch("budget.spend", {
      effect_id: "eff-todo-1",
      goal_id: "g1",
      todo_id: "todo-42",
      units: 40,
      meta: { d: "y", ch: "x", "a_b": 2, "a-b": 1 },
    })) as { request_digest: string; replayed: boolean };
    assert.equal(replay.replayed, true);
    assert.equal(replay.request_digest, todoSpend.request_digest);

    const statusAfterReplay = (await router.dispatch("budget.status", { goal_id: "g1" })) as { budget: { spent_units: number } };
    assert.equal(statusAfterReplay.budget.spent_units, 75);

    // Conflicting replay on same effect_id -> CONFLICT
    await expectLoopdError(
      router.dispatch("budget.spend", { effect_id: "eff-todo-1", goal_id: "g1", todo_id: "todo-42", units: 41 }),
      "CONFLICT",
    );

    // Exceeding limit rejected atomically with BUDGET_EXCEEDED
    await expectLoopdError(
      router.dispatch("budget.spend", { effect_id: "eff-over", goal_id: "g1", units: 26 }),
      "BUDGET_EXCEEDED",
    );
    // Lowering limit below spent_units rejected with BUDGET_EXCEEDED
    await expectLoopdError(router.dispatch("budget.configure", { goal_id: "g1", limit_units: 70 }), "BUDGET_EXCEEDED");

    // Atomic void refunds ONCE ONLY
    const v1 = (await router.dispatch("budget.void", { effect_id: "eff-todo-1", reason: "canceled" })) as {
      voided: boolean;
      entry: { voided: boolean };
      budget: { spent_units: number; remaining_units: number };
    };
    assert.equal(v1.voided, true);
    assert.equal(v1.entry.voided, true);
    assert.equal(v1.budget.spent_units, 35);
    assert.equal(v1.budget.remaining_units, 65);

    // Second void MUST fail with CONFLICT and NEVER double-refund
    await expectLoopdError(router.dispatch("budget.void", { effect_id: "eff-todo-1" }), "CONFLICT");
    const statusAfterSecondVoid = (await router.dispatch("budget.status", { goal_id: "g1" })) as { budget: { spent_units: number } };
    assert.equal(statusAfterSecondVoid.budget.spent_units, 35);

    // Replaying spend after void stays idempotent (zero re-debit)
    const replayAfterVoid = (await router.dispatch("budget.spend", {
      effect_id: "eff-todo-1",
      goal_id: "g1",
      todo_id: "todo-42",
      units: 40,
      meta: { "a-b": 1, "a_b": 2, ch: "x", d: "y" },
    })) as { replayed: boolean };
    assert.equal(replayAfterVoid.replayed, true);
    const statusFinal = (await router.dispatch("budget.status", { goal_id: "g1" })) as { budget: { spent_units: number } };
    assert.equal(statusFinal.budget.spent_units, 35);
  } finally {
    db.close();
  }
});

test("verify.{register_gate,record_result,evaluate}: strictly fail-closed and guards goal completion", async () => {
  const { router, db } = createTestEnv(400_000);
  try {
    await router.dispatch("goal.create", { id: "g1", title: "Verified Goal" });
    await router.dispatch("goal.transition", { id: "g1", to_status: "active", expected_version: 1 });
    await router.dispatch("goal.transition", { id: "g1", to_status: "verifying", expected_version: 2 });

    // Zero gates => fail-closed!
    const evalEmpty = (await router.dispatch("verify.evaluate", { goal_id: "g1" })) as { passed: boolean; required_total: number };
    assert.equal(evalEmpty.passed, false);
    assert.equal(evalEmpty.required_total, 0);
    await expectLoopdError(router.dispatch("verify.evaluate", { goal_id: "g1", strict: true }), "GATE_FAILED");

    // Register 2 required gates + 1 optional gate
    await router.dispatch("verify.register_gate", { id: "gate-ci", goal_id: "g1", name: "CI", required: true });
    await router.dispatch("verify.register_gate", { id: "gate-dst", goal_id: "g1", name: "DST", required: true });
    await router.dispatch("verify.register_gate", { id: "gate-opt", goal_id: "g1", name: "Bench", required: false });

    // Goal cannot complete while required gates are missing (GATE_FAILED)
    await expectLoopdError(
      router.dispatch("goal.transition", { id: "g1", to_status: "completed", expected_version: 3 }),
      "GATE_FAILED",
    );

    // Pass gate-ci only -> still fails closed (gate-dst missing)
    await router.dispatch("verify.record_result", { gate_id: "gate-ci", passed: true, evidence: { run: 1 } });
    const evalPartial = (await router.dispatch("verify.evaluate", { goal_id: "g1" })) as {
      passed: boolean;
      missing_gates: string[];
      failed_gates: string[];
    };
    assert.equal(evalPartial.passed, false);
    assert.deepEqual(evalPartial.missing_gates, ["gate-dst"]);
    assert.deepEqual(evalPartial.failed_gates, []);

    // Optional gate fails, gate-dst passes -> all required gates latest=passed => passed: true!
    await router.dispatch("verify.record_result", { gate_id: "gate-opt", passed: false });
    await router.dispatch("verify.record_result", { gate_id: "gate-dst", passed: true });
    const evalPass = (await router.dispatch("verify.evaluate", { goal_id: "g1" })) as {
      passed: boolean;
      required_total: number;
      required_passed: number;
    };
    assert.equal(evalPass.passed, true);
    assert.equal(evalPass.required_total, 2);
    assert.equal(evalPass.required_passed, 2);

    // Same-timestamp regression (rowid DESC tie-breaker): gate-ci fails at SAME ms -> fails closed!
    await router.dispatch("verify.record_result", { gate_id: "gate-ci", passed: false, evidence: { flake: true } });
    const evalRegressed = (await router.dispatch("verify.evaluate", { goal_id: "g1" })) as {
      passed: boolean;
      failed_gates: string[];
    };
    assert.equal(evalRegressed.passed, false);
    assert.deepEqual(evalRegressed.failed_gates, ["gate-ci"]);
    await expectLoopdError(
      router.dispatch("goal.transition", { id: "g1", to_status: "completed", expected_version: 3 }),
      "GATE_FAILED",
    );

    // Re-pass gate-ci at same timestamp -> evaluate passes AND goal.transition -> completed succeeds!
    await router.dispatch("verify.record_result", { gate_id: "gate-ci", passed: true });
    const evalRecovered = (await router.dispatch("verify.evaluate", { goal_id: "g1", strict: true })) as { passed: boolean };
    assert.equal(evalRecovered.passed, true);

    const completed = (await router.dispatch("goal.transition", { id: "g1", to_status: "completed", expected_version: 3 })) as {
      goal: { status: string; version: number };
    };
    assert.equal(completed.goal.status, "completed");
    assert.equal(completed.goal.version, 4);
  } finally {
    db.close();
  }
});

test("canonicalJson & sha256Hex are 100% locale-invariant across C, en_US, cs_CZ, and tr_TR (INV-4)", () => {
  const payload = {
    "a_b": 1,
    "a-b": 2,
    ch: 3,
    d: 4,
    aa: 5,
    z: 6,
    I: 7,
    i: 8,
    "café": 9,
    cafe: 10,
    nested: { "🚀": [1, -0, null, true], "中": "ok" },
  };
  const expectedJson = canonicalJson(payload);
  const expectedHash = sha256Hex(expectedJson);
  assert.equal(codePointCompare("a-b", "a_b") < 0, true);
  assert.equal(codePointCompare("B", "a") < 0, true);

  // Reject non-finite numbers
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
