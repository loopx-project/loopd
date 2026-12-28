import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";

import {
  DEFAULT_MAX_WATCHERS,
  LedgerWatchHub,
  LoopdError,
  appendLedgerEvent,
  assertFreshLedger,
  parseWaitSpec,
  recordTurnProgress,
  releaseTurnReservations,
  supersedeTaskInTx,
  type LedgerEventRecord,
} from "../src/primitives/index.ts";
import { PROTOCOL_VERSION, UdsServer, callUdsRpc } from "../src/server/index.ts";
import { startDaemon } from "../src/server/daemon.ts";
import {
  SCHEMA_TABLES,
  SCHEMA_VERSION,
  WalEngine,
  codePointCompare,
  initSchema,
  migrateSchema,
  sha256Hex,
} from "../src/storage/index.ts";

const V1_SCHEMA_DDL = `
CREATE TABLE goals (
  id TEXT PRIMARY KEY,
  title TEXT NOT NULL,
  spec_json TEXT NOT NULL DEFAULT '{}',
  status TEXT NOT NULL DEFAULT 'draft',
  version INTEGER NOT NULL DEFAULT 1,
  created_at_ms INTEGER NOT NULL,
  updated_at_ms INTEGER NOT NULL
);
CREATE TABLE tasks (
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
CREATE TABLE task_deps (
  task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
  depends_on_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
  PRIMARY KEY (task_id, depends_on_id)
);
CREATE TABLE leases (
  resource_key TEXT PRIMARY KEY,
  owner TEXT,
  fencing_token INTEGER NOT NULL DEFAULT 0,
  expires_at_ms INTEGER NOT NULL DEFAULT 0,
  updated_at_ms INTEGER NOT NULL
);
CREATE TABLE turns (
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
CREATE TABLE ledger_events (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  goal_id TEXT NOT NULL,
  turn_id TEXT,
  kind TEXT NOT NULL,
  payload_json TEXT NOT NULL DEFAULT '{}',
  digest TEXT NOT NULL,
  created_at_ms INTEGER NOT NULL
);
CREATE TABLE budgets (
  goal_id TEXT PRIMARY KEY,
  limit_units INTEGER NOT NULL,
  spent_units INTEGER NOT NULL DEFAULT 0,
  reserved_units INTEGER NOT NULL DEFAULT 0,
  updated_at_ms INTEGER NOT NULL
);
CREATE TABLE budget_entries (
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
CREATE TABLE verifier_gates (
  id TEXT PRIMARY KEY,
  goal_id TEXT NOT NULL,
  name TEXT NOT NULL,
  required INTEGER NOT NULL DEFAULT 1,
  spec_json TEXT NOT NULL DEFAULT '{}',
  created_at_ms INTEGER NOT NULL
);
CREATE TABLE verifier_results (
  id TEXT PRIMARY KEY,
  gate_id TEXT NOT NULL REFERENCES verifier_gates(id) ON DELETE CASCADE,
  goal_id TEXT NOT NULL,
  turn_id TEXT,
  passed INTEGER NOT NULL,
  evidence_json TEXT NOT NULL DEFAULT '{}',
  created_at_ms INTEGER NOT NULL
);
CREATE TABLE idempotency_receipts (
  effect_id TEXT PRIMARY KEY,
  request_digest TEXT NOT NULL,
  response_json TEXT NOT NULL,
  created_at_ms INTEGER NOT NULL
);
`;

function makeTempDir(prefix = "loopd-v02-foundation-"): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

function makeMemoryV2Db(): DatabaseSync {
  const db = new DatabaseSync(":memory:");
  db.exec("PRAGMA foreign_keys = ON;");
  initSchema(db);
  return db;
}

test("schema v5: lossless idempotent upgrade from v0.1 DB matches fresh v5 schema", async () => {
  assert.equal(SCHEMA_VERSION, 5);
  assert.equal(SCHEMA_TABLES.length, 15);

  const dir = makeTempDir();
  const dbPath = path.join(dir, "v1_upgrade.sqlite");
  try {
    // Seed a real v0.1 database on disk with existing rows including legacy turns.status='active'.
    const legacyDb = new DatabaseSync(dbPath);
    legacyDb.exec("PRAGMA foreign_keys = ON;");
    legacyDb.exec(V1_SCHEMA_DDL);
    legacyDb
      .prepare("INSERT INTO goals (id, title, spec_json, status, version, created_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, 2, 100, 200)")
      .run("g1", "Legacy Goal", '{"k":1}', "active");
    legacyDb
      .prepare("INSERT INTO tasks (id, goal_id, title, payload_json, status, version, created_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, 'pending', 1, 100, 100)")
      .run("t1", "g1", "Legacy Task", "{}");
    legacyDb
      .prepare("INSERT INTO turns (id, goal_id, task_id, agent_id, status, started_at_ms) VALUES (?, ?, ?, ?, 'active', 150)")
      .run("turn-active", "g1", "t1", "agent-a");
    legacyDb
      .prepare("INSERT INTO turns (id, goal_id, task_id, agent_id, status, started_at_ms, settled_at_ms) VALUES (?, ?, ?, ?, 'completed', 110, 140)")
      .run("turn-done", "g1", "t1", "agent-a");
    legacyDb
      .prepare("INSERT INTO verifier_gates (id, goal_id, name, required, spec_json, created_at_ms) VALUES (?, ?, ?, 1, '{}', 100)")
      .run("gate-1", "g1", "ci");
    legacyDb.close();

    // Reopen through WalEngine (which invokes initSchema -> migrateSchema).
    const wal = new WalEngine(dbPath);
    try {
      // Idempotent second call inside a write transaction must succeed cleanly.
      await wal.enqueueWrite((db) => {
        initSchema(db);
        migrateSchema(db);
      });

      const upgraded = wal.read((db) => {
        const tables = (
          db.prepare("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name").all() as Array<{ name: string }>
        ).map((r) => r.name);
        const goal = db.prepare("SELECT * FROM goals WHERE id = 'g1'").get() as Record<string, unknown>;
        const task = db.prepare("SELECT * FROM tasks WHERE id = 't1'").get() as Record<string, unknown>;
        const activeTurn = db.prepare("SELECT status, failure_class, progress_made FROM turns WHERE id = 'turn-active'").get() as Record<string, unknown>;
        const doneTurn = db.prepare("SELECT status FROM turns WHERE id = 'turn-done'").get() as Record<string, unknown>;
        const gate = db.prepare("SELECT kind, task_id FROM verifier_gates WHERE id = 'gate-1'").get() as Record<string, unknown>;
        return { tables, goal, task, activeTurn, doneTurn, gate };
      });

      assert.deepEqual(upgraded.tables, [...SCHEMA_TABLES].sort(codePointCompare));
      assert.equal(upgraded.goal["title"], "Legacy Goal");
      assert.equal(upgraded.goal["max_no_progress_turns"], 0);
      assert.equal(upgraded.goal["no_progress_streak"], 0);
      assert.equal(upgraded.goal["wait_spec_json"], null);
      assert.equal(upgraded.task["attempt_count"], 0);
      assert.equal(upgraded.task["max_attempts"], 3);
      assert.equal(upgraded.task["not_before_ms"], 0);
      assert.equal(upgraded.activeTurn["status"], "running");
      assert.equal(upgraded.activeTurn["progress_made"], 1);
      assert.equal(upgraded.doneTurn["status"], "completed");
      assert.equal(upgraded.gate["kind"], "automated");
      assert.equal(upgraded.gate["task_id"], null);

      // Verify exact column-order parity between migrated DB and fresh DB.
      const freshDb = makeMemoryV2Db();
      try {
        for (const table of SCHEMA_TABLES) {
          const freshCols = (freshDb.prepare(`PRAGMA table_info(${table})`).all() as Array<{ name: string }>).map((r) => r.name);
          const migCols = wal.read((db) =>
            (db.prepare(`PRAGMA table_info(${table})`).all() as Array<{ name: string }>).map((r) => r.name),
          );
          assert.deepEqual(migCols, freshCols, `column mismatch on table ${table}`);
        }
      } finally {
        freshDb.close();
      }
    } finally {
      await wal.close();
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("WalEngine.subscribeCommit: fires post-COMMIT with MAX(seq), skips rollbacks, isolates errors, cleans up on close", async () => {
  const wal = new WalEngine(":memory:", { flushDelayMs: 1 });
  const observed: number[] = [];
  let closeCalled = 0;

  const unsubThrowing = wal.subscribeCommit(() => {
    throw new Error("subscriber failure must be isolated");
  });
  const unsubGood = wal.subscribeCommit(
    (maxSeq) => {
      observed.push(maxSeq);
    },
    () => {
      closeCalled += 1;
    },
  );

  // Failed batch must NOT fire commit listeners.
  await assert.rejects(
    () =>
      wal.enqueueWrite(() => {
        throw new Error("intentional rollback");
      }),
    /intentional rollback/,
  );
  assert.deepEqual(observed, []);

  // Committed ledger event fires synchronously with seq=1.
  await wal.enqueueWrite((db) => {
    appendLedgerEvent(db, {
      goal_id: "g1",
      turn_id: null,
      kind: "goal.created",
      payload: { step: 1 },
      created_at_ms: 1000,
    });
  });
  assert.deepEqual(observed, [1]);

  // Second batch fires with seq=2.
  await wal.enqueueWrite((db) => {
    appendLedgerEvent(db, {
      goal_id: "g1",
      turn_id: null,
      kind: "task.added",
      payload: { step: 2 },
      created_at_ms: 1001,
    });
  });
  assert.deepEqual(observed, [1, 2]);

  // Unsubscribe stops further callbacks.
  unsubThrowing();
  unsubGood();
  await wal.enqueueWrite((db) => {
    appendLedgerEvent(db, {
      goal_id: "g1",
      turn_id: null,
      kind: "task.added",
      payload: { step: 3 },
      created_at_ms: 1002,
    });
  });
  assert.deepEqual(observed, [1, 2]);
  assert.equal(closeCalled, 0);

  // Re-subscribe to verify close() invokes onClose once and clears listeners.
  wal.subscribeCommit(
    () => {},
    () => {
      closeCalled += 1;
    },
  );
  await wal.close();
  assert.equal(closeCalled, 1);
});

test("tx_helpers: assertFreshLedger and parseWaitSpec enforce strict invariants", () => {
  const db = makeMemoryV2Db();
  try {
    assert.equal(assertFreshLedger(db, "g1", undefined), 0);
    assert.equal(assertFreshLedger(db, "g1", 0), 0);

    appendLedgerEvent(db, { goal_id: "g1", turn_id: null, kind: "e1", payload: {}, created_at_ms: 10 });
    appendLedgerEvent(db, { goal_id: "g1", turn_id: null, kind: "e2", payload: {}, created_at_ms: 11 });
    appendLedgerEvent(db, { goal_id: "g2", turn_id: null, kind: "e3", payload: {}, created_at_ms: 12 });

    assert.equal(assertFreshLedger(db, "g1", 2), 2);
    assert.equal(assertFreshLedger(db, "g1", 5), 2);
    assert.throws(
      () => assertFreshLedger(db, "g1", 1),
      (err: unknown) =>
        err instanceof LoopdError &&
        err.code === "CONFLICT" &&
        err.details?.["goal_id"] === "g1" &&
        err.details?.["expected_seq"] === 1 &&
        err.details?.["current_seq"] === 2,
    );

    // parseWaitSpec
    assert.equal(parseWaitSpec(undefined, false), null);
    assert.equal(parseWaitSpec({}, false), null);
    assert.deepEqual(parseWaitSpec({ gate_id: "gate-1" }, false), { gate_id: "gate-1" });
    assert.deepEqual(parseWaitSpec({ resume_at_ms: 5000, reason: "cooldown" }, true), {
      resume_at_ms: 5000,
      reason: "cooldown",
    });

    assert.throws(
      () => parseWaitSpec(undefined, true),
      (err: unknown) => err instanceof LoopdError && err.code === "INVALID_ARGUMENT",
    );
    assert.throws(
      () => parseWaitSpec({}, true),
      (err: unknown) => err instanceof LoopdError && err.code === "INVALID_ARGUMENT",
    );
    assert.throws(
      () => parseWaitSpec({ gate_id: "only-gate" }, true),
      (err: unknown) => err instanceof LoopdError && err.code === "INVALID_ARGUMENT",
    );
    assert.throws(
      () => parseWaitSpec({ resume_at_ms: 0 }, true),
      (err: unknown) => err instanceof LoopdError && err.code === "INVALID_ARGUMENT",
    );
  } finally {
    db.close();
  }
});

test("tx_helpers: releaseTurnReservations atomically releases active holds and clamps reserved_units >= 0", () => {
  const db = makeMemoryV2Db();
  try {
    db.prepare("INSERT INTO goals (id, title, status, created_at_ms, updated_at_ms) VALUES ('g1', 'G1', 'active', 1, 1)").run();
    db.prepare("INSERT INTO budgets (goal_id, limit_units, spent_units, reserved_units, updated_at_ms) VALUES ('g1', 100, 10, 45, 1)").run();
    db.prepare(
      "INSERT INTO budget_reservations (effect_id, goal_id, turn_id, units, status, request_digest, created_at_ms) VALUES (?, 'g1', 'turn-1', ?, ?, ?, 1)",
    ).run("res-1", 20, "active", sha256Hex("r1"));
    db.prepare(
      "INSERT INTO budget_reservations (effect_id, goal_id, turn_id, units, status, request_digest, created_at_ms) VALUES (?, 'g1', 'turn-1', ?, ?, ?, 2)",
    ).run("res-2", 25, "active", sha256Hex("r2"));
    db.prepare(
      "INSERT INTO budget_reservations (effect_id, goal_id, turn_id, units, status, request_digest, created_at_ms, resolved_at_ms) VALUES (?, 'g1', 'turn-1', ?, ?, ?, 3, 4)",
    ).run("res-settled", 10, "settled", sha256Hex("r3"));

    const res = releaseTurnReservations(db, "turn-1", 500, "turn_failed");
    assert.deepEqual(res, { releasedCount: 2, releasedUnits: 45 });

    const budget = db.prepare("SELECT reserved_units FROM budgets WHERE goal_id = 'g1'").get() as { reserved_units: number };
    assert.equal(budget.reserved_units, 0);

    const statuses = (
      db
        .prepare("SELECT effect_id, status, resolved_at_ms FROM budget_reservations ORDER BY effect_id")
        .all() as Array<{ effect_id: string; status: string; resolved_at_ms: number | null }>
    ).map((r) => ({ effect_id: r.effect_id, status: r.status, resolved_at_ms: r.resolved_at_ms }));
    assert.deepEqual(statuses, [
      { effect_id: "res-1", status: "released", resolved_at_ms: 500 },
      { effect_id: "res-2", status: "released", resolved_at_ms: 500 },
      { effect_id: "res-settled", status: "settled", resolved_at_ms: 4 },
    ]);

    const events = db.prepare("SELECT kind, payload_json FROM ledger_events WHERE kind = 'budget.released'").all() as Array<{
      kind: string;
      payload_json: string;
    }>;
    assert.equal(events.length, 1);

    // Idempotent second call emits no additional events.
    const second = releaseTurnReservations(db, "turn-1", 600, "turn_failed");
    assert.deepEqual(second, { releasedCount: 0, releasedUnits: 0 });
  } finally {
    db.close();
  }
});

test("tx_helpers: recordTurnProgress tracks streak and trips circuit breaker atomically", () => {
  const db = makeMemoryV2Db();
  try {
    db.prepare(
      "INSERT INTO goals (id, title, spec_json, status, version, created_at_ms, updated_at_ms, max_no_progress_turns, no_progress_streak) VALUES ('g1', 'G1', '{}', 'active', 1, 10, 10, 2, 0)",
    ).run();

    const r1 = recordTurnProgress(db, "g1", "turn-1", false, 20);
    assert.deepEqual(r1, { streak: 1, tripped: false, action: null });
    assert.equal((db.prepare("SELECT version, status FROM goals WHERE id = 'g1'").get() as { version: number; status: string }).version, 1);

    const r2 = recordTurnProgress(db, "g1", "turn-2", true, 30);
    assert.deepEqual(r2, { streak: 0, tripped: false, action: null });

    recordTurnProgress(db, "g1", "turn-3", false, 40);
    const r4 = recordTurnProgress(db, "g1", "turn-4", false, 50);
    assert.deepEqual(r4, { streak: 2, tripped: true, action: "waiting_human" });

    const goal = db
      .prepare("SELECT status, version, no_progress_streak, wait_spec_json FROM goals WHERE id = 'g1'")
      .get() as { status: string; version: number; no_progress_streak: number; wait_spec_json: string | null };
    assert.equal(goal.status, "waiting_human");
    assert.equal(goal.version, 2);
    assert.equal(goal.no_progress_streak, 2);
    assert.ok(goal.wait_spec_json && goal.wait_spec_json.includes("circuit_breaker"));

    const trippedEvents = db
      .prepare("SELECT kind FROM ledger_events WHERE goal_id = 'g1' AND kind = 'circuit_breaker.tripped'")
      .all();
    assert.equal(trippedEvents.length, 1);

    // Further non-progress while already waiting_human does not re-trip.
    const r5 = recordTurnProgress(db, "g1", "turn-5", false, 60);
    assert.deepEqual(r5, { streak: 3, tripped: false, action: null });
  } finally {
    db.close();
  }
});

test("tx_helpers: supersedeTaskInTx rewires dependents, enforces CYCLE_DETECTED, and releases lease", () => {
  const db = makeMemoryV2Db();
  try {
    db.prepare("INSERT INTO goals (id, title, status, created_at_ms, updated_at_ms) VALUES ('g1', 'G1', 'active', 1, 1)").run();
    db.prepare(
      "INSERT INTO tasks (id, goal_id, title, status, wait_spec_json, version, created_at_ms, updated_at_ms) VALUES ('t1', 'g1', 'Old', 'waiting_human', '{\"reason\":\"review\"}', 1, 1, 1)",
    ).run();
    db.prepare(
      "INSERT INTO tasks (id, goal_id, title, status, version, created_at_ms, updated_at_ms) VALUES ('t2', 'g1', 'Downstream', 'pending', 1, 2, 2)",
    ).run();
    db.prepare("INSERT INTO task_deps (task_id, depends_on_id) VALUES ('t2', 't1')").run();
    db.prepare(
      "INSERT INTO leases (resource_key, owner, fencing_token, expires_at_ms, updated_at_ms) VALUES ('task:t1', 'worker-a', 7, 999999, 1)",
    ).run();

    // Attempting to supersede t1 with a replacement depending on downstream t2 would cycle (t2 -> t_new -> t2).
    assert.throws(
      () =>
        supersedeTaskInTx(
          db,
          { task_id: "t1", new_task_id: "t_bad", title: "Cyclic", depends_on: ["t2"], rewire_dependents: true },
          100,
        ),
      (err: unknown) => err instanceof LoopdError && err.code === "CYCLE_DETECTED",
    );

    // Valid redirect supersedes t1, rewires t2 -> t_new, clears wait_spec, releases lease preserving fencing_token=7.
    const out = supersedeTaskInTx(
      db,
      {
        task_id: "t1",
        new_task_id: "t_new",
        title: "Redirected",
        payload: { revised: true },
        depends_on: [],
        rewire_dependents: true,
        release_lease: true,
      },
      200,
    );
    assert.equal(out.superseded.status, "superseded");
    assert.equal(out.superseded.superseded_by, "t_new");
    assert.equal(out.superseded.wait_spec, null);
    assert.equal(out.replacement.id, "t_new");
    assert.equal(out.replacement.status, "pending");
    assert.deepEqual(out.rewired_dependents, ["t2"]);

    const t2Deps = (
      db
        .prepare("SELECT depends_on_id FROM task_deps WHERE task_id = 't2'")
        .all() as Array<{ depends_on_id: string }>
    ).map((r) => r.depends_on_id);
    assert.deepEqual(t2Deps, ["t_new"]);

    const lease = db
      .prepare("SELECT owner, fencing_token, expires_at_ms FROM leases WHERE resource_key = 'task:t1'")
      .get() as { owner: string | null; fencing_token: number; expires_at_ms: number };
    assert.equal(lease.owner, null);
    assert.equal(lease.fencing_token, 7);
    assert.equal(lease.expires_at_ms, 0);
  } finally {
    db.close();
  }
});

test("LedgerWatchHub: zero missed wakeups, MAX(seq) gating, 512 capacity cap, timeout, and abortAll", async () => {
  assert.equal(DEFAULT_MAX_WATCHERS, 512);

  // 1. Immediate return when events exist + timeout_ms=0.
  const hub = new LedgerWatchHub({ maxWaiters: 2 });
  const ev1: LedgerEventRecord = {
    seq: 5,
    goal_id: "g1",
    turn_id: null,
    kind: "task.added",
    payload: {},
    digest: "d",
    created_at_ms: 100,
  };
  const immediate = await hub.watch({ after_seq: 0, timeout_ms: 5000, limit: 10 }, () => [ev1]);
  assert.deepEqual(immediate, { events: [ev1], next_seq: 5, timed_out: false });
  assert.equal(hub.activeCount, 0);

  const zeroTimeout = await hub.watch({ after_seq: 5, timeout_ms: 0, limit: 10 }, () => []);
  assert.deepEqual(zeroTimeout, { events: [], next_seq: null, timed_out: true });
  assert.equal(hub.activeCount, 0);

  // 2. MAX(seq) gating avoids redundant reads and wakes immediately on matching event.
  let readCalls = 0;
  let stored: LedgerEventRecord[] = [];
  const watchPromise = hub.watch({ after_seq: 5, timeout_ms: 5000, limit: 10 }, () => {
    readCalls += 1;
    return stored;
  });
  assert.equal(readCalls, 1);
  assert.equal(hub.activeCount, 1);

  // Commit with maxSeq <= 5 must NOT invoke readFn.
  hub.notifyCommit(5);
  assert.equal(readCalls, 1);

  // Commit on another goal advances maxSeq=6, returns empty, updates lastCheckedSeq=6.
  hub.notifyCommit(6);
  assert.equal(readCalls, 2);
  hub.notifyCommit(6);
  assert.equal(readCalls, 2);

  // Capacity cap test (maxWaiters=2).
  const w2 = hub.watch({ after_seq: 6, timeout_ms: 5000, limit: 10 }, () => []);
  assert.equal(hub.activeCount, 2);
  await assert.rejects(
    () => hub.watch({ after_seq: 6, timeout_ms: 5000, limit: 10 }, () => []),
    (err: unknown) => err instanceof LoopdError && err.code === "UNAVAILABLE",
  );

  // Matching event at seq=7 wakes first waiter cleanly.
  const ev7: LedgerEventRecord = { ...ev1, seq: 7 };
  stored = [ev7];
  hub.notifyCommit(7);
  const woken = await watchPromise;
  assert.deepEqual(woken, { events: [ev7], next_seq: 7, timed_out: false });
  assert.equal(hub.activeCount, 1);

  // 3. abortAll() rejects parked waiter and subsequent watches with UNAVAILABLE.
  hub.abortAll("shutdown");
  assert.equal(hub.activeCount, 0);
  await assert.rejects(
    () => w2,
    (err: unknown) => err instanceof LoopdError && err.code === "UNAVAILABLE",
  );
  await assert.rejects(
    () => hub.watch({ after_seq: 0, timeout_ms: 1000, limit: 10 }, () => []),
    (err: unknown) => err instanceof LoopdError && err.code === "UNAVAILABLE",
  );

  // 4. Timeout path cleans up waiter cleanly.
  const hub2 = new LedgerWatchHub();
  const timedOut = await hub2.watch({ after_seq: 0, timeout_ms: 20, limit: 10 }, () => []);
  assert.deepEqual(timedOut, { events: [], next_seq: null, timed_out: true });
  assert.equal(hub2.activeCount, 0);
});

test("UdsServer & daemon: health exposes schema_version=5 and onShuttingDown aborts parked watchers immediately", async () => {
  const dir = makeTempDir();
  const socketPath = path.join(dir, "loopd.sock");
  const dbPath = path.join(dir, "loopd.sqlite");
  try {
    // 1. Live daemon health check exposes schema_version: 4 and protocol_version: "v1".
    const daemon = await startDaemon({
      socketPath,
      dbPath,
      flushDelayMs: 1,
      maxBatchSize: 64,
      readPoolSize: 2,
      pidPath: `${socketPath}.pid`,
      help: false,
    });
    try {
      const healthResp = await callUdsRpc({ socketPath, method: "system.health", id: "h-v4" });
      assert.equal(healthResp.ok, true);
      if (healthResp.ok) {
        const res = healthResp.result as Record<string, unknown>;
        assert.equal(res["protocol_version"], PROTOCOL_VERSION);
        assert.equal(res["schema_version"], 5);
        assert.equal(res["sweep_interval_ms"], 5000);
      }

      // Live WalEngine -> watchHub commit notification end-to-end.
      const parked = daemon.watchHub.watch({ after_seq: 0, timeout_ms: 5000, limit: 10 }, () =>
        daemon.wal.read((db) =>
          (
            db.prepare("SELECT seq, goal_id, turn_id, kind, payload_json, digest, created_at_ms FROM ledger_events WHERE seq > 0 ORDER BY seq ASC").all() as unknown as Array<{
              seq: number;
              goal_id: string;
              turn_id: string | null;
              kind: string;
              payload_json: string;
              digest: string;
              created_at_ms: number;
            }>
          ).map((r) => ({
            seq: r.seq,
            goal_id: r.goal_id,
            turn_id: r.turn_id,
            kind: r.kind,
            payload: JSON.parse(r.payload_json) as Record<string, unknown>,
            digest: r.digest,
            created_at_ms: r.created_at_ms,
          })),
        ),
      );
      await callUdsRpc({ socketPath, method: "goal.create", params: { id: "g-watch", title: "Watch Me" } });
      const watchResult = await parked;
      assert.equal(watchResult.timed_out, false);
      assert.equal(watchResult.events.length, 1);
      assert.equal(watchResult.events[0]!.kind, "goal.created");
    } finally {
      await daemon.close();
    }

    // 2. Parked watcher over UDS must be aborted BEFORE draining so system.shutdown finishes fast (< 500ms vs 5000ms timeout).
    const fastSocket = path.join(dir, "fast.sock");
    const watchHub = new LedgerWatchHub();
    const server = new UdsServer({
      socketPath: fastSocket,
      dbPath: ":memory:",
      shutdownDrainTimeoutMs: 5000,
      onShuttingDown: () => watchHub.abortAll("Daemon is shutting down"),
      dispatch: async (method) => {
        if (method === "turn.watch") {
          return await watchHub.watch({ after_seq: 0, timeout_ms: 30_000, limit: 10 }, () => []);
        }
        return { ok: true };
      },
    });
    await server.start();

    const watchRpc = callUdsRpc({ socketPath: fastSocket, method: "turn.watch", id: "w1", timeoutMs: 5000 });
    // Wait briefly until watcher is registered.
    const waitStart = Date.now();
    while (watchHub.activeCount === 0 && Date.now() - waitStart < 1000) {
      await new Promise((r) => setTimeout(r, 5));
    }
    assert.equal(watchHub.activeCount, 1);

    const t0 = Date.now();
    const shutdownResp = await callUdsRpc({ socketPath: fastSocket, method: "system.shutdown", id: "sd1", timeoutMs: 5000 });
    const elapsedMs = Date.now() - t0;

    assert.equal(shutdownResp.ok, true);
    assert.ok(elapsedMs < 1000, `system.shutdown stalled (${elapsedMs}ms) waiting for parked turn.watch`);

    const watchResp = await watchRpc;
    assert.equal(watchResp.ok, false);
    if (!watchResp.ok) {
      assert.equal(watchResp.error.code, "UNAVAILABLE");
    }
    await server.waitUntilClosed();
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
