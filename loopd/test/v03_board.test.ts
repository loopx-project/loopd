import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";

import {
  LedgerWatchHub,
  LoopdError,
  PRIMITIVE_METHODS,
  codePointCompare,
  createPrimitivesRouter,
  type BoardMemberRecord,
  type BoardMessageRecord,
} from "../src/primitives/index.ts";
import { PROTOCOL_VERSION, UdsClient, callUdsRpc } from "../src/server/index.ts";
import { startDaemon } from "../src/server/daemon.ts";
import {
  SCHEMA_TABLES,
  SCHEMA_VERSION,
  WalEngine,
  initSchema,
  migrateSchema,
} from "../src/storage/index.ts";

function makeTempDir(prefix = "loopd-v03-board-"): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

function createWalEnv(initialTimeMs = 10_000, flushDelayMs = 0) {
  const wal = new WalEngine(":memory:", { flushDelayMs, maxBatchSize: 64 });
  let now = initialTimeMs;
  const clock = () => now;
  const advanceClock = (ms: number) => { now += ms; };
  const router = createPrimitivesRouter(wal, clock);
  return { wal, router, clock, advanceClock };
}

async function expectErr(promise: Promise<unknown>, code: string): Promise<LoopdError> {
  try {
    await promise;
    assert.fail(`Expected LoopdError(${code}), but succeeded`);
  } catch (err) {
    assert.ok(err instanceof LoopdError, `Expected LoopdError, got ${String(err)}`);
    assert.equal(err.code, code, `Expected ${code}, got ${err.code}: ${err.message}`);
    return err;
  }
}

const V2_DDL_SUBSET = `
CREATE TABLE goals (id TEXT PRIMARY KEY, title TEXT NOT NULL, spec_json TEXT NOT NULL DEFAULT '{}', status TEXT NOT NULL DEFAULT 'draft', version INTEGER NOT NULL DEFAULT 1, created_at_ms INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL, wait_spec_json TEXT, max_no_progress_turns INTEGER NOT NULL DEFAULT 0, no_progress_streak INTEGER NOT NULL DEFAULT 0);
CREATE TABLE tasks (id TEXT PRIMARY KEY, goal_id TEXT NOT NULL, title TEXT NOT NULL, payload_json TEXT NOT NULL DEFAULT '{}', status TEXT NOT NULL DEFAULT 'pending', owner TEXT, lease_fencing_token INTEGER, superseded_by TEXT, version INTEGER NOT NULL DEFAULT 1, created_at_ms INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL, wait_spec_json TEXT, attempt_count INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL DEFAULT 3, not_before_ms INTEGER NOT NULL DEFAULT 0, last_failure_class TEXT);
CREATE TABLE task_deps (task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE, depends_on_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE, PRIMARY KEY (task_id, depends_on_id));
CREATE TABLE leases (resource_key TEXT PRIMARY KEY, owner TEXT, fencing_token INTEGER NOT NULL DEFAULT 0, expires_at_ms INTEGER NOT NULL DEFAULT 0, updated_at_ms INTEGER NOT NULL);
CREATE TABLE turns (id TEXT PRIMARY KEY, goal_id TEXT NOT NULL, task_id TEXT, agent_id TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'running', effect_id TEXT UNIQUE, result_json TEXT, started_at_ms INTEGER NOT NULL, settled_at_ms INTEGER, failure_class TEXT, progress_made INTEGER NOT NULL DEFAULT 1);
CREATE TABLE ledger_events (seq INTEGER PRIMARY KEY AUTOINCREMENT, goal_id TEXT NOT NULL, turn_id TEXT, kind TEXT NOT NULL, payload_json TEXT NOT NULL DEFAULT '{}', digest TEXT NOT NULL, created_at_ms INTEGER NOT NULL);
CREATE TABLE budgets (goal_id TEXT PRIMARY KEY, limit_units INTEGER NOT NULL, spent_units INTEGER NOT NULL DEFAULT 0, reserved_units INTEGER NOT NULL DEFAULT 0, updated_at_ms INTEGER NOT NULL);
CREATE TABLE budget_entries (effect_id TEXT PRIMARY KEY, goal_id TEXT NOT NULL REFERENCES budgets(goal_id) ON DELETE CASCADE, turn_id TEXT, todo_id TEXT, replan_id TEXT, effect_ref TEXT, units INTEGER NOT NULL, kind TEXT NOT NULL, request_digest TEXT NOT NULL, voided INTEGER NOT NULL DEFAULT 0, created_at_ms INTEGER NOT NULL);
CREATE TABLE budget_reservations (effect_id TEXT PRIMARY KEY, goal_id TEXT NOT NULL REFERENCES budgets(goal_id) ON DELETE CASCADE, turn_id TEXT, units INTEGER NOT NULL, status TEXT NOT NULL DEFAULT 'active', request_digest TEXT NOT NULL, created_at_ms INTEGER NOT NULL, resolved_at_ms INTEGER);
CREATE TABLE verifier_gates (id TEXT PRIMARY KEY, goal_id TEXT NOT NULL, name TEXT NOT NULL, required INTEGER NOT NULL DEFAULT 1, spec_json TEXT NOT NULL DEFAULT '{}', created_at_ms INTEGER NOT NULL, kind TEXT NOT NULL DEFAULT 'automated', task_id TEXT);
CREATE TABLE verifier_results (id TEXT PRIMARY KEY, gate_id TEXT NOT NULL REFERENCES verifier_gates(id) ON DELETE CASCADE, goal_id TEXT NOT NULL, turn_id TEXT, passed INTEGER NOT NULL, evidence_json TEXT NOT NULL DEFAULT '{}', created_at_ms INTEGER NOT NULL, decision TEXT, actor TEXT, note TEXT, effect_id TEXT);
CREATE TABLE idempotency_receipts (effect_id TEXT PRIMARY KEY, request_digest TEXT NOT NULL, response_json TEXT NOT NULL, created_at_ms INTEGER NOT NULL);
`;

test("schema v4: lossless v2->v4 migration, 15 tables, 42 primitive RPCs, and SQLite CHECK bounds", async () => {
  assert.equal(SCHEMA_VERSION, 4);
  assert.equal(SCHEMA_TABLES.length, 15);
  assert.equal(PRIMITIVE_METHODS.length, 42);
  for (const m of ["board.register", "board.post", "board.read", "board.watch", "board.snapshot"]) {
    assert.ok((PRIMITIVE_METHODS as readonly string[]).includes(m), `missing ${m}`);
  }

  const dir = makeTempDir();
  const dbPath = path.join(dir, "v2_to_v3.sqlite");
  try {
    const v2 = new DatabaseSync(dbPath);
    v2.exec(V2_DDL_SUBSET);
    v2.prepare("INSERT INTO goals (id, title, status, created_at_ms, updated_at_ms) VALUES ('g-v2', 'Preserved V2 Goal', 'active', 100, 100)").run();
    v2.prepare("INSERT INTO budgets (goal_id, limit_units, spent_units, reserved_units, updated_at_ms) VALUES ('g-v2', 500, 40, 10, 100)").run();
    v2.close();

    const wal = new WalEngine(dbPath);
    try {
      await wal.enqueueWrite((db) => { initSchema(db); migrateSchema(db); });
      const tables = wal.read((db) =>
        (db.prepare("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name").all() as Array<{ name: string }>).map((r) => r.name),
      );
      assert.deepEqual(tables, [...SCHEMA_TABLES].sort(codePointCompare));

      const fresh = new DatabaseSync(":memory:");
      try {
        initSchema(fresh);
        for (const t of SCHEMA_TABLES) {
          const freshCols = (fresh.prepare(`PRAGMA table_info(${t})`).all() as Array<{ name: string }>).map((r) => r.name);
          const migCols = wal.read((db) => (db.prepare(`PRAGMA table_info(${t})`).all() as Array<{ name: string }>).map((r) => r.name));
          assert.deepEqual(migCols, freshCols, `column parity mismatch on ${t}`);
        }
      } finally { fresh.close(); }

      const preserved = wal.read((db) => db.prepare("SELECT title FROM goals WHERE id = 'g-v2'").get() as { title: string });
      assert.equal(preserved.title, "Preserved V2 Goal");

      // SQLite CHECK rejects oversized raw body > 64 KiB directly at DB layer too.
      await assert.rejects(() =>
        wal.enqueueWrite((db) => {
          db.prepare("INSERT INTO board_messages (goal_id, sender, body, created_at_ms) VALUES ('g-v2', 'a1', ?, 1)").run("x".repeat(65_537));
        }),
      );
    } finally { await wal.close(); }
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test("board.register + board.post: validation, if_channel_seq isolation, idempotency precedence, and @mention fail-fast", async () => {
  const { wal, router } = createWalEnv();
  try {
    await router.dispatch("goal.create", { id: "g1", title: "Board Goal", status: "active" });

    // Open posting works when zero members are registered yet.
    const openPost = (await router.dispatch("board.post", {
      goal_id: "g1", sender: "coord", channel: "main", mentions: ["@worker-1", "@all"],
      kind: "brief", artifacts: [`artifact://sha256/${"a".repeat(64)}/kickoff.json`], body: "Kickoff",
    })) as { message: BoardMessageRecord; replayed: boolean };
    assert.equal(openPost.replayed, false);
    assert.equal(openPost.message.seq, 1);
    assert.deepEqual(openPost.message.mentions, ["worker-1", "all"]);

    // Register members including a killed member.
    const regA1 = (await router.dispatch("board.register", {
      goal_id: "g1", agent_id: "a1", role: "worker", channels: ["main", "backend"], mentions_only: true,
    })) as { member: BoardMemberRecord };
    assert.equal(regA1.member.state, "working");
    assert.deepEqual(regA1.member.channels, ["main", "backend"]);

    await router.dispatch("board.register", { goal_id: "g1", agent_id: "a2", role: "reviewer", channels: ["frontend"] });
    await router.dispatch("board.register", { goal_id: "g1", agent_id: "dead-bot", role: "worker", state: "killed" });

    // Invalid names & >64 KiB body rejected.
    await expectErr(router.dispatch("board.register", { goal_id: "g1", agent_id: "bad name!" }), "INVALID_ARGUMENT");
    await expectErr(router.dispatch("board.post", { goal_id: "g1", sender: "a1", channel: "bad/ch", body: "x" }), "INVALID_ARGUMENT");
    await expectErr(router.dispatch("board.post", { goal_id: "g1", sender: "a1", body: "a".repeat(65_537) }), "INVALID_ARGUMENT");
    await expectErr(router.dispatch("board.post", { goal_id: "missing", sender: "a1", body: "hi" }), "NOT_FOUND");

    // Invalid @mention fail-fast: unregistered agent rejected when goal has members; killed ALWAYS rejected.
    const errUnknown = await expectErr(
      router.dispatch("board.post", { goal_id: "g1", sender: "a1", mentions: ["@ghost"], body: "ping ghost" }),
      "INVALID_ARGUMENT",
    );
    assert.deepEqual(errUnknown.details?.invalid_mentions, ["ghost"]);

    const errKilled = await expectErr(
      router.dispatch("board.post", { goal_id: "g1", sender: "a1", mentions: ["dead-bot"], strict_mentions: false, body: "ping dead" }),
      "INVALID_ARGUMENT",
    );
    assert.deepEqual(errKilled.details?.invalid_mentions, ["dead-bot"]);

    // Scoped FreshnessGate (if_channel_seq): sibling channel posts NEVER cause false conflicts.
    const be1 = (await router.dispatch("board.post", {
      goal_id: "g1", sender: "a1", channel: "backend", mentions: ["@a2", "@#backend"], kind: "handoff",
      refs: [1], visibility: "agent_only", body: "backend step 1", if_channel_seq: 0, effect_id: "eff-be-1",
    })) as { message: BoardMessageRecord; replayed: boolean };
    assert.equal(be1.message.seq, 2);
    assert.equal(be1.replayed, false);

    // Post on sibling channel "frontend" advances global board seq to 3, NOT backend's seq!
    const fe1 = (await router.dispatch("board.post", {
      goal_id: "g1", sender: "a2", channel: "frontend", body: "frontend step 1", if_channel_seq: 0,
    })) as { message: BoardMessageRecord };
    assert.equal(fe1.message.seq, 3);

    // Backend post with if_channel_seq=2 succeeds cleanly despite frontend seq=3!
    const be2 = (await router.dispatch("board.post", {
      goal_id: "g1", sender: "a1", channel: "backend", body: "backend step 2", if_channel_seq: 2,
    })) as { message: BoardMessageRecord };
    assert.equal(be2.message.seq, 4);

    // Stale if_channel_seq on backend returns CONFLICT with missed_count.
    const staleErr = await expectErr(
      router.dispatch("board.post", { goal_id: "g1", sender: "a1", channel: "backend", body: "stale", if_channel_seq: 2 }),
      "CONFLICT",
    );
    assert.equal(staleErr.details?.channel, "backend");
    assert.equal(staleErr.details?.expected_seq, 2);
    assert.equal(staleErr.details?.current_seq, 4);
    assert.equal(staleErr.details?.missed_count, 1);

    // Idempotency receipt checked BEFORE if_channel_seq: exact replay succeeds even though backend is now at seq=4!
    const replay = (await router.dispatch("board.post", {
      goal_id: "g1", sender: "a1", channel: "backend", mentions: ["@a2", "@#backend"], kind: "handoff",
      refs: [1], visibility: "agent_only", body: "backend step 1", if_channel_seq: 0, effect_id: "eff-be-1",
    })) as { message: BoardMessageRecord; replayed: boolean };
    assert.equal(replay.replayed, true);
    assert.equal(replay.message.seq, 2);

    // Same effect_id with mutated payload rejected with CONFLICT.
    await expectErr(
      router.dispatch("board.post", {
        goal_id: "g1", sender: "a1", channel: "backend", body: "mutated", effect_id: "eff-be-1",
      }),
      "CONFLICT",
    );

    // board.post does NOT bloat ledger_events with board bodies.
    const ledgerCount = wal.read((db) =>
      Number((db.prepare("SELECT COUNT(*) AS cnt FROM ledger_events WHERE kind = 'board.posted'").get() as { cnt: number }).cnt),
    );
    assert.equal(ledgerCount, 0);
  } finally { await wal.close(); }
});

test("board.read: point-citation seqs, UTF-8 safe body_cut, and Raft shownWholeRows + unread-mention cursor clamping", async () => {
  const { wal, router } = createWalEnv();
  try {
    await router.dispatch("goal.create", { id: "g1", title: "Read Goal", status: "active" });
    await router.dispatch("board.register", { goal_id: "g1", agent_id: "a1", channels: ["main", "backend"] });
    await router.dispatch("board.register", { goal_id: "g1", agent_id: "a2", channels: ["main", "backend"] });

    // seq=1: main update (10 bytes), seq=2: main blocker mentioning @a1 (10 bytes), seq=3: backend update (10 bytes), seq=4: multi-byte UTF-8 body
    await router.dispatch("board.post", { goal_id: "g1", sender: "a2", channel: "main", kind: "update", body: "0123456789" });
    await router.dispatch("board.post", { goal_id: "g1", sender: "a2", channel: "main", kind: "blocker", mentions: ["a1"], body: "ALERT_A1!!" });
    await router.dispatch("board.post", { goal_id: "g1", sender: "a2", channel: "backend", kind: "update", body: "abcdefghij" });
    await router.dispatch("board.post", { goal_id: "g1", sender: "a2", channel: "backend", kind: "update", body: "你好世界😀".repeat(20) });

    // 1. Point-citation seqs=[1, 3] fetches exact rows and NEVER advances cursor.
    const cited = (await router.dispatch("board.read", {
      goal_id: "g1", agent_id: "a1", seqs: [3, 1], advance_cursor: true,
    })) as { messages: BoardMessageRecord[]; head_seq: number; cursor_seq: number; has_more: boolean };
    assert.deepEqual(cited.messages.map((m) => m.seq), [1, 3]);
    assert.equal(cited.head_seq, 4);
    assert.equal(cited.cursor_seq, 0);
    assert.equal(cited.has_more, false);

    // 2. Unread-mention cursor clamping across channel filter: reading only "backend" MUST NOT jump past unread @a1 at seq=2!
    const chOnly = (await router.dispatch("board.read", {
      goal_id: "g1", agent_id: "a1", channel: "backend", after_seq: 0, advance_cursor: true,
    })) as { messages: BoardMessageRecord[]; cursor_seq: number };
    assert.deepEqual(chOnly.messages.map((m) => m.seq), [3, 4]);
    assert.equal(chOnly.cursor_seq, 0, "cursor jumped past unread @a1 mention on main seq=2!");

    // 3. Unread-mention cursor clamping across kind filter: reading only kind="update" advances to seq=1 and stops BEFORE seq=2!
    const kindOnly = (await router.dispatch("board.read", {
      goal_id: "g1", agent_id: "a1", kinds: ["update"], after_seq: 0, advance_cursor: true,
    })) as { messages: BoardMessageRecord[]; cursor_seq: number };
    assert.deepEqual(kindOnly.messages.map((m) => m.seq), [1, 3, 4]);
    assert.equal(kindOnly.cursor_seq, 1, "cursor should advance to 1 and stop before unread blocker @a1 at seq=2");

    // 4. UTF-8 safe truncation + body_cut cursor clamping: max_bytes=35 fits seq=1(10)+seq=2(10)+seq=3(10)=30, cuts seq=4 at 5B!
    const truncated = (await router.dispatch("board.read", {
      goal_id: "g1", agent_id: "a1", after_seq: 0, max_bytes: 35, advance_cursor: true,
    })) as { messages: BoardMessageRecord[]; cursor_seq: number; has_more: boolean };
    assert.deepEqual(truncated.messages.map((m) => m.seq), [1, 2, 3, 4]);
    assert.equal(truncated.messages[0]!.body_cut, false);
    assert.equal(truncated.messages[1]!.body_cut, false);
    assert.equal(truncated.messages[2]!.body_cut, false);
    assert.equal(truncated.messages[3]!.body_cut, true);
    assert.equal(truncated.messages[3]!.body, "你", "UTF-8 truncation split a 3-byte char!");
    assert.equal(truncated.messages[3]!.body.includes("\uFFFD"), false);
    assert.equal(truncated.has_more, true);
    assert.equal(truncated.cursor_seq, 3, "cursor MUST clamp before body_cut row seq=4");

    // 5. Full read of seq=4 advances cursor cleanly to 4.
    const full = (await router.dispatch("board.read", {
      goal_id: "g1", agent_id: "a1", after_seq: 3, advance_cursor: true,
    })) as { messages: BoardMessageRecord[]; cursor_seq: number; has_more: boolean };
    assert.equal(full.messages.length, 1);
    assert.equal(full.messages[0]!.body_cut, false);
    assert.equal(full.has_more, false);
    assert.equal(full.cursor_seq, 4);
  } finally { await wal.close(); }
});

test("board.watch: 20-agent zero-thundering-herd, Park Blocked zero-lost-wakeup, @#channel & timeout", async () => {
  // Part A: Direct LedgerWatchHub 20-agent zero-DB-read proof.
  const hub = new LedgerWatchHub();
  const readCounts = new Array<number>(20).fill(0);
  const wokenAgents: string[] = [];
  const watches: Array<Promise<{ messages: BoardMessageRecord[]; head_seq: number; timed_out: boolean }>> = [];
  let postedMsg: BoardMessageRecord | null = null;

  for (let i = 0; i < 20; i++) {
    const id = `agent-${i}`;
    watches.push(
      hub.watchBoard(
        { goal_id: "g1", agent_id: id, channels: ["main"], after_seq: 0, mentions_only: true, timeout_ms: 5000, limit: 50 },
        () => {
          readCounts[i] += 1;
          return postedMsg && postedMsg.mentions.includes(id) ? [postedMsg] : [];
        },
      ).then((r) => { wokenAgents.push(id); return r; }),
    );
  }
  assert.equal(hub.boardWaiterCount, 20);
  assert.deepEqual(readCounts, new Array<number>(20).fill(1)); // Only initial Park Blocked check.

  postedMsg = {
    seq: 1, goal_id: "g1", channel: "main", sender: "coord", mentions: ["agent-7"],
    kind: "handoff", refs: [], artifacts: [], visibility: "public", body: "only for 7", effect_id: null, created_at_ms: 1,
  };
  hub.notifyBoardCommit([{ type: "board.posted", seq: 1, goal_id: "g1", channel: "main", sender: "coord", mentions: ["agent-7"] }]);

  const res7 = await watches[7]!;
  assert.equal(res7.timed_out, false);
  assert.equal(res7.messages[0]!.seq, 1);
  assert.deepEqual(wokenAgents, ["agent-7"]);
  assert.equal(hub.boardWaiterCount, 19);
  for (let i = 0; i < 20; i++) {
    assert.equal(readCounts[i], i === 7 ? 2 : 1, `agent-${i} had unexpected DB reads (${readCounts[i]})`);
  }
  hub.abortAll("cleanup");
  for (let i = 0; i < 20; i++) {
    if (i !== 7) await expectErr(watches[i]!, "UNAVAILABLE");
  }

  // Part B: End-to-end WalEngine 20-agent watch + all_waiting + Park Blocked same-batch race + @#channel + mentions_only=false.
  const { wal, router } = createWalEnv(50_000, 3);
  try {
    await router.dispatch("goal.create", { id: "g1", title: "Swarm 20", status: "active" });
    for (let i = 0; i < 20; i++) {
      await router.dispatch("board.register", {
        goal_id: "g1", agent_id: `agent-${i}`,
        channels: i === 12 ? ["main", "backend"] : ["main"],
        mentions_only: true,
      });
    }
    await router.dispatch("board.register", { goal_id: "g1", agent_id: "killed-1", state: "killed" });
    await expectErr(router.dispatch("board.watch", { goal_id: "g1", agent_id: "killed-1", timeout_ms: 50 }), "CONFLICT");

    const settled = new Set<number>();
    const liveWatches = Array.from({ length: 20 }, (_, i) =>
      router.dispatch("board.watch", { goal_id: "g1", agent_id: `agent-${i}`, timeout_ms: 5000 }).then((r) => {
        settled.add(i);
        return r as { messages: BoardMessageRecord[]; head_seq: number; timed_out: boolean };
      }),
    );
    await wal.flush();
    await new Promise((r) => setTimeout(r, 15));

    // All 20 live agents are parked -> all_waiting MUST be true!
    const snapParked = (await router.dispatch("board.snapshot", { goal_id: "g1", include_messages: false })) as { all_waiting: boolean };
    assert.equal(snapParked.all_waiting, true);

    const readsBefore = wal.stats().totalReads;
    await router.dispatch("board.post", { goal_id: "g1", sender: "coord", channel: "main", mentions: ["agent-7"], body: "wake 7" });
    const w7 = await liveWatches[7]!;
    assert.equal(w7.timed_out, false);
    assert.equal(w7.messages[0]!.body, "wake 7");
    const readsAfter = wal.stats().totalReads;
    // Only agent-7 runs readMatching + headSeq (<= 4 reads, definitely NOT 20+!).
    assert.ok(readsAfter - readsBefore <= 4, `thundering herd detected: ${readsAfter - readsBefore} reads`);
    assert.deepEqual([...settled], [7]);

    // @#backend mention wakes ONLY agent-12 (subscribed to backend), NOT the remaining 18 on main!
    await router.dispatch("board.post", { goal_id: "g1", sender: "coord", channel: "backend", mentions: ["@#backend"], body: "be alert" });
    const w12 = await liveWatches[12]!;
    assert.equal(w12.messages[0]!.body, "be alert");
    assert.deepEqual([...settled].sort((a, b) => a - b), [7, 12]);

    // Unmentioned post on main wakes ONLY a channel-wide watcher (mentions_only: false), NOT the 18 mentions_only=true agents!
    const listenerWatch = router.dispatch("board.watch", {
      goal_id: "g1", agent_id: "listener", channels: ["main"], after_seq: w12.head_seq, mentions_only: false, timeout_ms: 5000,
    }) as Promise<{ messages: BoardMessageRecord[]; head_seq: number; timed_out: boolean }>;
    await wal.flush();
    await new Promise((r) => setTimeout(r, 10));
    await router.dispatch("board.post", { goal_id: "g1", sender: "coord", channel: "main", body: "broadcast main" });
    const wListener = await listenerWatch;
    assert.equal(wListener.timed_out, false);
    assert.equal(wListener.messages[0]!.body, "broadcast main");
    assert.deepEqual([...settled].sort((a, b) => a - b), [7, 12]);

    // Wake remaining 18 with @all so all promises finish cleanly.
    await router.dispatch("board.post", { goal_id: "g1", sender: "coord", channel: "main", mentions: ["@all"], body: "wrap up" });
    const allRes = await Promise.all(liveWatches);
    assert.equal(allRes.every((r) => !r.timed_out), true);

    // Park Blocked zero-lost-wakeup: watch + post coalesced into the SAME WAL batch!
    const headNow = allRes[0]!.head_seq;
    const [raceWatch, racePost] = await Promise.all([
      router.dispatch("board.watch", { goal_id: "g1", agent_id: "agent-0", after_seq: headNow, timeout_ms: 2000 }),
      router.dispatch("board.post", { goal_id: "g1", sender: "coord", channel: "main", mentions: ["agent-0"], body: "same-batch" }),
    ]) as [{ messages: BoardMessageRecord[]; timed_out: boolean }, { message: BoardMessageRecord }];
    assert.equal(raceWatch.timed_out, false);
    assert.equal(raceWatch.messages.some((m) => m.seq === racePost.message.seq), true);

    // Timeout returns timed_out=true with accurate head_seq.
    const timedOut = (await router.dispatch("board.watch", {
      goal_id: "g1", agent_id: "agent-0", after_seq: racePost.message.seq, timeout_ms: 20,
    })) as { messages: BoardMessageRecord[]; head_seq: number; timed_out: boolean };
    assert.equal(timedOut.timed_out, true);
    assert.equal(timedOut.messages.length, 0);
    assert.equal(timedOut.head_seq, racePost.message.seq);
  } finally { await wal.close(); }
});

test("board.snapshot: complete State-Panel-First view (roster, leases, DAG, budget, all_waiting, unread)", async () => {
  const { wal, router } = createWalEnv(100_000);
  try {
    await router.dispatch("goal.create", { id: "g1", title: "Ship v0.3", status: "active", max_no_progress_turns: 4 });
    await router.dispatch("goal.create", { id: "g-other", title: "Other Goal", status: "active" });

    // Unconfigured budget returns null.
    const emptySnap = (await router.dispatch("board.snapshot", { goal_id: "g1" })) as { budget: unknown; all_waiting: boolean };
    assert.equal(emptySnap.budget, null);
    assert.equal(emptySnap.all_waiting, false);

    await router.dispatch("budget.configure", { goal_id: "g1", limit_units: 1000 });
    await router.dispatch("budget.spend", { goal_id: "g1", effect_id: "sp-1", units: 250, kind: "tokens" });
    await router.dispatch("budget.admit", { goal_id: "g1", units: 100, reserve: true, effect_id: "res-1" });

    await router.dispatch("task.add", { id: "t-done", goal_id: "g1", title: "Done" });
    await router.dispatch("task.complete", { id: "t-done" });
    await router.dispatch("task.add", { id: "t-ready", goal_id: "g1", title: "Ready", depends_on: ["t-done"] });
    await router.dispatch("task.add", { id: "t-blocked", goal_id: "g1", title: "Blocked", depends_on: ["t-ready"] });
    await router.dispatch("task.add", { id: "t-claimed", goal_id: "g1", title: "Claimed" });
    const lease = (await router.dispatch("lease.acquire", { resource_key: "task:t-claimed", owner: "w1", ttl_ms: 60_000 })) as { lease: { fencing_token: number } };
    await router.dispatch("task.claim", { id: "t-claimed", owner: "w1", fencing_token: lease.lease.fencing_token });
    // Lease on another goal must NOT leak into g1's roster!
    await router.dispatch("task.add", { id: "t-other", goal_id: "g-other", title: "Other" });
    await router.dispatch("lease.acquire", { resource_key: "task:t-other", owner: "w1", ttl_ms: 60_000 });

    await router.dispatch("task.add", { id: "t-human", goal_id: "g1", title: "Need Approval" });
    await router.dispatch("task.wait", { id: "t-human", status: "waiting_human", wait_spec: { reason: "approve deploy" } });
    await router.dispatch("task.add", { id: "t-ext", goal_id: "g1", title: "CI Wait" });
    await router.dispatch("task.wait", { id: "t-ext", status: "waiting_external", wait_spec: { condition: "ci_green" } });
    await router.dispatch("task.add", { id: "t-fail", goal_id: "g1", title: "Broken", max_attempts: 1 });
    await router.dispatch("task.fail", { id: "t-fail", failure_class: "fatal" });

    await router.dispatch("board.register", { goal_id: "g1", agent_id: "w1", role: "worker", state: "waiting", channels: ["main"] });
    await router.dispatch("board.register", { goal_id: "g1", agent_id: "w2", role: "reviewer", state: "waiting", channels: ["main"] });
    await router.dispatch("board.register", { goal_id: "g1", agent_id: "w-stop", role: "worker", state: "stopped" });
    await router.dispatch("board.register", { goal_id: "g1", agent_id: "w-kill", role: "worker", state: "killed" });
    await router.dispatch("board.post", { goal_id: "g1", sender: "w2", channel: "main", body: "note 1" });
    await router.dispatch("board.post", { goal_id: "g1", sender: "w2", channel: "main", body: "note 2" });
    await router.dispatch("board.read", { goal_id: "g1", agent_id: "w1", after_seq: 0, limit: 1, advance_cursor: true });
    // Re-park w2 as waiting to test all_waiting=true despite stopped/killed members.
    await router.dispatch("board.register", { goal_id: "g1", agent_id: "w2", state: "waiting" });

    const snap = (await router.dispatch("board.snapshot", { goal_id: "g1", agent_id: "w1" })) as {
      goal: { id: string; status: string; max_no_progress_turns: number };
      board_head_seq: number;
      roster: Array<{ agent_id: string; claimed_task_ids: string[]; active_leases: Array<{ resource_key: string }> }>;
      all_waiting: boolean;
      tasks: {
        counts_by_status: Record<string, number>; ready_ids: string[];
        claimed: Array<{ id: string; owner: string }>;
        waiting_human: Array<{ id: string }>; waiting_external: Array<{ id: string }>; failed_ids: string[];
      };
      budget: { limit_units: number; spent_units: number; reserved_units: number; remaining_units: number };
      unread_messages: BoardMessageRecord[];
    };

    assert.equal(snap.goal.id, "g1");
    assert.equal(snap.goal.max_no_progress_turns, 4);
    assert.equal(snap.board_head_seq, 2);
    assert.equal(snap.all_waiting, true);
    assert.deepEqual(snap.tasks.ready_ids, ["t-ready"]);
    assert.deepEqual(snap.tasks.claimed.map((c) => c.id), ["t-claimed"]);
    assert.deepEqual(snap.tasks.waiting_human.map((t) => t.id), ["t-human"]);
    assert.deepEqual(snap.tasks.waiting_external.map((t) => t.id), ["t-ext"]);
    assert.deepEqual(snap.tasks.failed_ids, ["t-fail"]);
    assert.equal(snap.tasks.counts_by_status.completed, 1);
    assert.deepEqual(snap.budget, { limit_units: 1000, spent_units: 250, reserved_units: 100, remaining_units: 650 });

    const w1 = snap.roster.find((m) => m.agent_id === "w1")!;
    assert.deepEqual(w1.claimed_task_ids, ["t-claimed"]);
    assert.deepEqual(w1.active_leases.map((l) => l.resource_key), ["task:t-claimed"]);
    // w1's cursor is 1, so unread_messages defaults to since_seq=1 -> returns only seq=2.
    assert.deepEqual(snap.unread_messages.map((m) => m.seq), [2]);
  } finally { await wal.close(); }
});

test("daemon UDS: schema_version=4 health and immediate UNAVAILABLE abort of parked board.watch on shutdown", async () => {
  const dir = makeTempDir();
  const socketPath = path.join(dir, "loopd.sock");
  const dbPath = path.join(dir, "loopd.sqlite");
  try {
    const daemon = await startDaemon({
      socketPath, dbPath, flushDelayMs: 1, maxBatchSize: 64, readPoolSize: 2, pidPath: `${socketPath}.pid`, help: false,
    });
    const client = await UdsClient.connect(socketPath, 5000);
    try {
      const health = await callUdsRpc({ socketPath, method: "system.health" });
      assert.equal(health.ok, true);
      if (health.ok) {
        const res = health.result as Record<string, unknown>;
        assert.equal(res["protocol_version"], PROTOCOL_VERSION);
        assert.equal(res["schema_version"], 4);
      }
      await client.call("goal.create", { id: "g-uds", title: "UDS Board", status: "active" });
      await client.call("board.register", { goal_id: "g-uds", agent_id: "a1" });

      // Park board.watch for 10s, then trigger system.shutdown -> MUST abort in < 500ms with UNAVAILABLE!
      const watchPromise = client.call("board.watch", { goal_id: "g-uds", agent_id: "a1", timeout_ms: 10_000 }, 15_000);
      await new Promise((r) => setTimeout(r, 30));
      const t0 = Date.now();
      const shutdownResp = await callUdsRpc({ socketPath, method: "system.shutdown", timeoutMs: 5000 });
      assert.equal(shutdownResp.ok, true);
      const watchResp = await watchPromise;
      const elapsed = Date.now() - t0;
      assert.equal(watchResp.ok, false);
      if (!watchResp.ok) assert.equal(watchResp.error.code, "UNAVAILABLE");
      assert.ok(elapsed < 1000, `board.watch took ${elapsed}ms to abort on shutdown`);
      await daemon.server.waitUntilClosed();
    } finally {
      client.close();
      await daemon.close();
    }
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});
