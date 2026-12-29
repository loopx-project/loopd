import assert from "node:assert/strict";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";

import { LedgerWatchHub, PRIMITIVE_METHODS, type BoardMemberRecord, type BoardMessageRecord } from "../src/primitives/index.ts";
import { PROTOCOL_VERSION, UdsClient, callUdsRpc } from "../src/server/index.ts";
import { startDaemon } from "../src/server/daemon.ts";
import { SCHEMA_TABLES, SCHEMA_VERSION, WalEngine } from "../src/storage/index.ts";
import { V2_SCHEMA_DDL, assertSchemaMigrationParity, cleanupTempDir, createWalEnv, expectErr, makeTempDir } from "./_helpers.ts";

test("schema v5: lossless v2->v5 migration, 15 tables, 42 primitive RPCs, and SQLite CHECK bounds", async () => {
  assert.equal(SCHEMA_VERSION, 5);
  assert.equal(SCHEMA_TABLES.length, 15);
  assert.equal(PRIMITIVE_METHODS.length, 42);
  for (const m of ["board.register", "board.post", "board.read", "board.watch", "board.snapshot"]) {
    assert.ok((PRIMITIVE_METHODS as readonly string[]).includes(m), `missing ${m}`);
  }

  const dir = makeTempDir("loopd-v03-board-");
  const dbPath = path.join(dir, "v2_to_v3.sqlite");
  try {
    const v2 = new DatabaseSync(dbPath);
    v2.exec(V2_SCHEMA_DDL);
    v2.prepare("INSERT INTO goals (id, title, status, created_at_ms, updated_at_ms) VALUES ('g-v2', 'Preserved V2 Goal', 'active', 100, 100)").run();
    v2.prepare("INSERT INTO budgets (goal_id, limit_units, spent_units, reserved_units, updated_at_ms) VALUES ('g-v2', 500, 40, 10, 100)").run();
    v2.close();

    const wal = new WalEngine(dbPath);
    try {
      await assertSchemaMigrationParity(wal);
      const preserved = wal.read((db) => db.prepare("SELECT title FROM goals WHERE id = 'g-v2'").get() as { title: string });
      assert.equal(preserved.title, "Preserved V2 Goal");

      // SQLite CHECK rejects oversized raw body > 64 KiB directly at DB layer too.
      await assert.rejects(() =>
        wal.enqueueWrite((db) => {
          db.prepare("INSERT INTO board_messages (goal_id, sender, body, created_at_ms) VALUES ('g-v2', 'a1', ?, 1)").run("x".repeat(65_537));
        }),
      );
    } finally {
      await wal.close();
    }
  } finally {
    cleanupTempDir(dir);
  }
});

test("board.register + board.post: validation, if_channel_seq isolation, idempotency precedence, and @mention fail-fast", async () => {
  const { wal, call, err } = createWalEnv(10_000);
  try {
    await call("goal.create", { id: "g1", title: "Board Goal", status: "active" });

    // Open posting works when zero members are registered yet.
    const openPost = await call<{ message: BoardMessageRecord; replayed: boolean }>("board.post", {
      goal_id: "g1", sender: "coord", channel: "main", mentions: ["@worker-1", "@all"],
      kind: "brief", artifacts: [`artifact://sha256/${"a".repeat(64)}/kickoff.json`], body: "Kickoff",
    });
    assert.equal(openPost.replayed, false);
    assert.equal(openPost.message.seq, 1);
    assert.deepEqual(openPost.message.mentions, ["worker-1", "all"]);

    // Register members including a killed member.
    const regA1 = await call<{ member: BoardMemberRecord }>("board.register", {
      goal_id: "g1", agent_id: "a1", role: "worker", channels: ["main", "backend"], mentions_only: true,
    });
    assert.equal(regA1.member.state, "working");
    assert.deepEqual(regA1.member.channels, ["main", "backend"]);

    await call("board.register", { goal_id: "g1", agent_id: "a2", role: "reviewer", channels: ["frontend"] });
    await call("board.register", { goal_id: "g1", agent_id: "dead-bot", role: "worker", state: "killed" });

    // Invalid names & >64 KiB body rejected.
    await err("board.register", { goal_id: "g1", agent_id: "bad name!" }, "INVALID_ARGUMENT");
    await err("board.post", { goal_id: "g1", sender: "a1", channel: "bad/ch", body: "x" }, "INVALID_ARGUMENT");
    await err("board.post", { goal_id: "g1", sender: "a1", body: "a".repeat(65_537) }, "INVALID_ARGUMENT");
    await err("board.post", { goal_id: "missing", sender: "a1", body: "hi" }, "NOT_FOUND");

    // Invalid @mention fail-fast: unregistered agent rejected when goal has members; killed ALWAYS rejected.
    const errUnknown = await err("board.post", { goal_id: "g1", sender: "a1", mentions: ["@ghost"], body: "ping ghost" }, "INVALID_ARGUMENT");
    assert.deepEqual(errUnknown.details?.invalid_mentions, ["ghost"]);
    const errKilled = await err("board.post", { goal_id: "g1", sender: "a1", mentions: ["dead-bot"], strict_mentions: false, body: "ping dead" }, "INVALID_ARGUMENT");
    assert.deepEqual(errKilled.details?.invalid_mentions, ["dead-bot"]);

    // Scoped FreshnessGate (if_channel_seq): sibling channel posts NEVER cause false conflicts.
    const be1 = await call<{ message: BoardMessageRecord; replayed: boolean }>("board.post", {
      goal_id: "g1", sender: "a1", channel: "backend", mentions: ["@a2", "@#backend"], kind: "handoff",
      refs: [1], visibility: "agent_only", body: "backend step 1", if_channel_seq: 0, effect_id: "eff-be-1",
    });
    assert.equal(be1.message.seq, 2);
    assert.equal(be1.replayed, false);

    assert.equal((await call<{ message: BoardMessageRecord }>("board.post", { goal_id: "g1", sender: "a2", channel: "frontend", body: "frontend step 1", if_channel_seq: 0 })).message.seq, 3);
    assert.equal((await call<{ message: BoardMessageRecord }>("board.post", { goal_id: "g1", sender: "a1", channel: "backend", body: "backend step 2", if_channel_seq: 2 })).message.seq, 4);

    // Stale if_channel_seq on backend returns CONFLICT with missed_count.
    const staleErr = await err("board.post", { goal_id: "g1", sender: "a1", channel: "backend", body: "stale", if_channel_seq: 2 }, "CONFLICT");
    assert.equal(staleErr.details?.channel, "backend");
    assert.equal(staleErr.details?.expected_seq, 2);
    assert.equal(staleErr.details?.current_seq, 4);
    assert.equal(staleErr.details?.missed_count, 1);

    // Idempotency receipt checked BEFORE if_channel_seq; mutated payload rejected.
    const replay = await call<{ message: BoardMessageRecord; replayed: boolean }>("board.post", {
      goal_id: "g1", sender: "a1", channel: "backend", mentions: ["@a2", "@#backend"], kind: "handoff",
      refs: [1], visibility: "agent_only", body: "backend step 1", if_channel_seq: 0, effect_id: "eff-be-1",
    });
    assert.equal(replay.replayed, true);
    assert.equal(replay.message.seq, 2);
    await err("board.post", { goal_id: "g1", sender: "a1", channel: "backend", body: "mutated", effect_id: "eff-be-1" }, "CONFLICT");

    // board.post does NOT bloat ledger_events with board bodies.
    const ledgerCount = wal.read((db) => Number((db.prepare("SELECT COUNT(*) AS cnt FROM ledger_events WHERE kind = 'board.posted'").get() as { cnt: number }).cnt));
    assert.equal(ledgerCount, 0);
  } finally {
    await wal.close();
  }
});

test("board.read: point-citation seqs, UTF-8 safe body_cut, and Raft shownWholeRows + unread-mention cursor clamping", async () => {
  const { wal, call } = createWalEnv(10_000);
  try {
    await call("goal.create", { id: "g1", title: "Read Goal", status: "active" });
    await call("board.register", { goal_id: "g1", agent_id: "a1", channels: ["main", "backend"] });
    await call("board.register", { goal_id: "g1", agent_id: "a2", channels: ["main", "backend"] });

    await call("board.post", { goal_id: "g1", sender: "a2", channel: "main", kind: "update", body: "0123456789" });
    await call("board.post", { goal_id: "g1", sender: "a2", channel: "main", kind: "blocker", mentions: ["a1"], body: "ALERT_A1!!" });
    await call("board.post", { goal_id: "g1", sender: "a2", channel: "backend", kind: "update", body: "abcdefghij" });
    await call("board.post", { goal_id: "g1", sender: "a2", channel: "backend", kind: "update", body: "你好世界😀".repeat(20) });

    // 1. Point-citation seqs=[1, 3] fetches exact rows and NEVER advances cursor.
    const cited = await call<{ messages: BoardMessageRecord[]; head_seq: number; cursor_seq: number; has_more: boolean }>("board.read", {
      goal_id: "g1", agent_id: "a1", seqs: [3, 1], advance_cursor: true,
    });
    assert.deepEqual(cited.messages.map((m) => m.seq), [1, 3]);
    assert.equal(cited.head_seq, 4);
    assert.equal(cited.cursor_seq, 0);
    assert.equal(cited.has_more, false);

    // 2. Unread-mention cursor clamping across channel filter
    const chOnly = await call<{ messages: BoardMessageRecord[]; cursor_seq: number }>("board.read", {
      goal_id: "g1", agent_id: "a1", channel: "backend", after_seq: 0, advance_cursor: true,
    });
    assert.deepEqual(chOnly.messages.map((m) => m.seq), [3, 4]);
    assert.equal(chOnly.cursor_seq, 0, "cursor jumped past unread @a1 mention on main seq=2!");

    // 3. Unread-mention cursor clamping across kind filter
    const kindOnly = await call<{ messages: BoardMessageRecord[]; cursor_seq: number }>("board.read", {
      goal_id: "g1", agent_id: "a1", kinds: ["update"], after_seq: 0, advance_cursor: true,
    });
    assert.deepEqual(kindOnly.messages.map((m) => m.seq), [1, 3, 4]);
    assert.equal(kindOnly.cursor_seq, 1, "cursor should advance to 1 and stop before unread blocker @a1 at seq=2");

    // 4. UTF-8 safe truncation + body_cut cursor clamping
    const truncated = await call<{ messages: BoardMessageRecord[]; cursor_seq: number; has_more: boolean }>("board.read", {
      goal_id: "g1", agent_id: "a1", after_seq: 0, max_bytes: 35, advance_cursor: true,
    });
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
    const full = await call<{ messages: BoardMessageRecord[]; cursor_seq: number; has_more: boolean }>("board.read", {
      goal_id: "g1", agent_id: "a1", after_seq: 3, advance_cursor: true,
    });
    assert.equal(full.messages.length, 1);
    assert.equal(full.messages[0]!.body_cut, false);
    assert.equal(full.has_more, false);
    assert.equal(full.cursor_seq, 4);
  } finally {
    await wal.close();
  }
});

test("board.watch: 20-agent zero-thundering-herd, Park Blocked zero-lost-wakeup, @#channel & timeout", async () => {
  // Part A: Direct LedgerWatchHub 20-agent zero-DB-read proof.
  const hub = new LedgerWatchHub();
  const readCounts = new Array<number>(20).fill(0);
  const wokenAgents: string[] = [];
  let postedMsg: BoardMessageRecord | null = null;
  const watches = Array.from({ length: 20 }, (_, i) => {
    const id = `agent-${i}`;
    return hub.watchBoard(
      { goal_id: "g1", agent_id: id, channels: ["main"], after_seq: 0, mentions_only: true, timeout_ms: 5000, limit: 50 },
      () => { readCounts[i] += 1; return postedMsg && postedMsg.mentions.includes(id) ? [postedMsg] : []; },
    ).then((r) => { wokenAgents.push(id); return r; });
  });
  assert.equal(hub.boardWaiterCount, 20);
  assert.deepEqual(readCounts, new Array<number>(20).fill(1));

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
  for (let i = 0; i < 20; i++) assert.equal(readCounts[i], i === 7 ? 2 : 1, `agent-${i} had unexpected DB reads (${readCounts[i]})`);
  hub.abortAll("cleanup");
  for (let i = 0; i < 20; i++) {
    if (i !== 7) await expectErr(watches[i]!, "UNAVAILABLE");
  }

  // Part B: End-to-end WalEngine 20-agent watch + all_waiting + Park Blocked same-batch race + @#channel + mentions_only=false.
  const { wal, call, err } = createWalEnv(50_000, 3);
  try {
    await call("goal.create", { id: "g1", title: "Swarm 20", status: "active" });
    for (let i = 0; i < 20; i++) {
      await call("board.register", { goal_id: "g1", agent_id: `agent-${i}`, channels: i === 12 ? ["main", "backend"] : ["main"], mentions_only: true });
    }
    await call("board.register", { goal_id: "g1", agent_id: "killed-1", state: "killed" });
    await err("board.watch", { goal_id: "g1", agent_id: "killed-1", timeout_ms: 50 }, "CONFLICT");

    const settled = new Set<number>();
    const liveWatches = Array.from({ length: 20 }, (_, i) =>
      call<{ messages: BoardMessageRecord[]; head_seq: number; timed_out: boolean }>("board.watch", {
        goal_id: "g1", agent_id: `agent-${i}`, timeout_ms: 5000,
      }).then((r) => { settled.add(i); return r; }),
    );
    await wal.flush();
    await new Promise((r) => setTimeout(r, 15));

    assert.equal((await call<{ all_waiting: boolean }>("board.snapshot", { goal_id: "g1", include_messages: false })).all_waiting, true);

    const readsBefore = wal.stats().totalReads;
    await call("board.post", { goal_id: "g1", sender: "coord", channel: "main", mentions: ["agent-7"], body: "wake 7" });
    const w7 = await liveWatches[7]!;
    assert.equal(w7.timed_out, false);
    assert.equal(w7.messages[0]!.body, "wake 7");
    assert.ok(wal.stats().totalReads - readsBefore <= 4, `thundering herd detected: ${wal.stats().totalReads - readsBefore} reads`);
    assert.deepEqual([...settled], [7]);

    // @#backend wakes ONLY agent-12
    await call("board.post", { goal_id: "g1", sender: "coord", channel: "backend", mentions: ["@#backend"], body: "be alert" });
    const w12 = await liveWatches[12]!;
    assert.equal(w12.messages[0]!.body, "be alert");
    assert.deepEqual([...settled].sort((a, b) => a - b), [7, 12]);

    // Unmentioned post on main wakes ONLY mentions_only=false listener
    const listenerWatch = call<{ messages: BoardMessageRecord[]; head_seq: number; timed_out: boolean }>("board.watch", {
      goal_id: "g1", agent_id: "listener", channels: ["main"], after_seq: w12.head_seq, mentions_only: false, timeout_ms: 5000,
    });
    await wal.flush();
    await new Promise((r) => setTimeout(r, 10));
    await call("board.post", { goal_id: "g1", sender: "coord", channel: "main", body: "broadcast main" });
    const wListener = await listenerWatch;
    assert.equal(wListener.timed_out, false);
    assert.equal(wListener.messages[0]!.body, "broadcast main");
    assert.deepEqual([...settled].sort((a, b) => a - b), [7, 12]);

    // Wake remaining 18 with @all
    await call("board.post", { goal_id: "g1", sender: "coord", channel: "main", mentions: ["@all"], body: "wrap up" });
    const allRes = await Promise.all(liveWatches);
    assert.equal(allRes.every((r) => !r.timed_out), true);

    // Park Blocked zero-lost-wakeup: watch + post coalesced into the SAME WAL batch!
    const headNow = allRes[0]!.head_seq;
    const [raceWatch, racePost] = await Promise.all([
      call<{ messages: BoardMessageRecord[]; timed_out: boolean }>("board.watch", { goal_id: "g1", agent_id: "agent-0", after_seq: headNow, timeout_ms: 2000 }),
      call<{ message: BoardMessageRecord }>("board.post", { goal_id: "g1", sender: "coord", channel: "main", mentions: ["agent-0"], body: "same-batch" }),
    ]);
    assert.equal(raceWatch.timed_out, false);
    assert.equal(raceWatch.messages.some((m) => m.seq === racePost.message.seq), true);

    // Timeout returns timed_out=true with accurate head_seq.
    const timedOut = await call<{ messages: BoardMessageRecord[]; head_seq: number; timed_out: boolean }>("board.watch", {
      goal_id: "g1", agent_id: "agent-0", after_seq: racePost.message.seq, timeout_ms: 20,
    });
    assert.equal(timedOut.timed_out, true);
    assert.equal(timedOut.messages.length, 0);
    assert.equal(timedOut.head_seq, racePost.message.seq);
  } finally {
    await wal.close();
  }
});

test("board.snapshot: complete State-Panel-First view (roster, leases, DAG, budget, all_waiting, unread)", async () => {
  const { wal, call, acquireAndClaim } = createWalEnv(100_000);
  try {
    await call("goal.create", { id: "g1", title: "Ship v0.3", status: "active", max_no_progress_turns: 4 });
    await call("goal.create", { id: "g-other", title: "Other Goal", status: "active" });

    const emptySnap = await call<{ budget: unknown; all_waiting: boolean }>("board.snapshot", { goal_id: "g1" });
    assert.equal(emptySnap.budget, null);
    assert.equal(emptySnap.all_waiting, false);

    await call("budget.configure", { goal_id: "g1", limit_units: 1000 });
    await call("budget.spend", { goal_id: "g1", effect_id: "sp-1", units: 250, kind: "tokens" });
    await call("budget.admit", { goal_id: "g1", units: 100, reserve: true, effect_id: "res-1" });

    await call("task.add", { id: "t-done", goal_id: "g1", title: "Done" });
    await call("task.complete", { id: "t-done" });
    await call("task.add", { id: "t-ready", goal_id: "g1", title: "Ready", depends_on: ["t-done"] });
    await call("task.add", { id: "t-blocked", goal_id: "g1", title: "Blocked", depends_on: ["t-ready"] });
    await call("task.add", { id: "t-claimed", goal_id: "g1", title: "Claimed" });
    await acquireAndClaim("t-claimed", "w1", 60_000);
    await call("task.add", { id: "t-other", goal_id: "g-other", title: "Other" });
    await call("lease.acquire", { resource_key: "task:t-other", owner: "w1", ttl_ms: 60_000 });

    await call("task.add", { id: "t-human", goal_id: "g1", title: "Need Approval" });
    await call("task.wait", { id: "t-human", status: "waiting_human", wait_spec: { reason: "approve deploy" } });
    await call("task.add", { id: "t-ext", goal_id: "g1", title: "CI Wait" });
    await call("task.wait", { id: "t-ext", status: "waiting_external", wait_spec: { condition: "ci_green" } });
    await call("task.add", { id: "t-fail", goal_id: "g1", title: "Broken", max_attempts: 1 });
    await call("task.fail", { id: "t-fail", failure_class: "fatal" });

    await call("board.register", { goal_id: "g1", agent_id: "w1", role: "worker", state: "waiting", channels: ["main"] });
    await call("board.register", { goal_id: "g1", agent_id: "w2", role: "reviewer", state: "waiting", channels: ["main"] });
    await call("board.register", { goal_id: "g1", agent_id: "w-stop", role: "worker", state: "stopped" });
    await call("board.register", { goal_id: "g1", agent_id: "w-kill", role: "worker", state: "killed" });
    await call("board.post", { goal_id: "g1", sender: "w2", channel: "main", body: "note 1" });
    await call("board.post", { goal_id: "g1", sender: "w2", channel: "main", body: "note 2" });
    await call("board.read", { goal_id: "g1", agent_id: "w1", after_seq: 0, limit: 1, advance_cursor: true });
    await call("board.register", { goal_id: "g1", agent_id: "w2", state: "waiting" });

    const snap = await call<{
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
    }>("board.snapshot", { goal_id: "g1", agent_id: "w1" });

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
    assert.deepEqual(snap.unread_messages.map((m) => m.seq), [2]);
  } finally {
    await wal.close();
  }
});

test("daemon UDS: schema_version=5 health and immediate UNAVAILABLE abort of parked board.watch on shutdown", async () => {
  const dir = makeTempDir("loopd-v03-board-");
  const socketPath = path.join(dir, "loopd.sock");
  try {
    const daemon = await startDaemon({
      socketPath, dbPath: path.join(dir, "loopd.sqlite"), flushDelayMs: 1, maxBatchSize: 64, readPoolSize: 2, pidPath: `${socketPath}.pid`, help: false,
    });
    const client = await UdsClient.connect(socketPath, 5000);
    try {
      const health = await callUdsRpc({ socketPath, method: "system.health" });
      assert.equal(health.ok, true);
      if (health.ok) {
        assert.equal((health.result as Record<string, unknown>)["protocol_version"], PROTOCOL_VERSION);
        assert.equal((health.result as Record<string, unknown>)["schema_version"], 5);
      }
      await client.call("goal.create", { id: "g-uds", title: "UDS Board", status: "active" });
      await client.call("board.register", { goal_id: "g-uds", agent_id: "a1" });

      const watchPromise = client.call("board.watch", { goal_id: "g-uds", agent_id: "a1", timeout_ms: 10_000 }, 15_000);
      await new Promise((r) => setTimeout(r, 30));
      const t0 = Date.now();
      assert.equal((await callUdsRpc({ socketPath, method: "system.shutdown", timeoutMs: 5000 })).ok, true);
      const watchResp = await watchPromise;
      assert.equal(watchResp.ok, false);
      if (!watchResp.ok) assert.equal(watchResp.error.code, "UNAVAILABLE");
      assert.ok(Date.now() - t0 < 1000, "board.watch stalled on shutdown");
      await daemon.server.waitUntilClosed();
    } finally {
      client.close();
      await daemon.close();
    }
  } finally {
    cleanupTempDir(dir);
  }
});
