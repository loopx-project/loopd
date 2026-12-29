import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";

import {
  BOOTSTRAP_PRINCIPAL,
  LedgerWatchHub,
  LoopdError,
  createPrimitivesRouter,
  isRunawayTriggered,
  parseRunawayState,
  type AuthLeaseResult,
  type CandidateManifest,
  type GoalRecord,
  type RunawaySignal,
  type TaskRecord,
  type TurnRecord,
  type VerifierEvaluationRecord,
  type VerifierResultRecord,
} from "../src/primitives/index.ts";
import { daemonUsage, parseDaemonArgs, startDaemon } from "../src/server/daemon.ts";
import { UdsServer, callUdsRpc, encodeMessage } from "../src/server/index.ts";
import { SCHEMA_VERSION, WalEngine, initSchema, migrateSchema } from "../src/storage/index.ts";
import { cleanupTempDir, createWalEnv, expectErr, makeTempDir, sendUdsRaw } from "./_helpers.ts";

const ADMIN_TOKEN = "a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90";
const SHA_B = "1".repeat(40), SHA_A = "2".repeat(40), SHA_C = "3".repeat(40), SHA_M = "4".repeat(40), SHA_M2 = "5".repeat(40);
const DIG_A = "a".repeat(64), DIG_C = "c".repeat(64), DIG_M = "d".repeat(64), DIG_M2 = "e".repeat(64);

test("v0.5 P1-01: lease.acquire overwriting expired lease runs same atomic reclamation as sweep_expired", async () => {
  const env = createWalEnv(10_000);
  try {
    await env.call("goal.create", { id: "g1", title: "P1-01 Goal", status: "active", max_no_progress_turns: 2 });
    await env.call("budget.configure", { goal_id: "g1", limit_units: 100 });
    await env.call("task.add", { id: "t-once", goal_id: "g1", title: "Max 1 Attempt", max_attempts: 1 });

    const tok1 = await env.startLeasedTurn({
      goalId: "g1", taskId: "t-once", turnId: "turn-a", owner: "worker-a", ttlMs: 1_000, reserveUnits: 40, reserveEffectId: "res-a",
    });
    assert.equal(tok1, 1);

    env.advanceClock(2_000);
    // Worker B acquires lease BEFORE lease.sweep_expired runs.
    const l2 = await env.call<{ lease: { fencing_token: number } }>("lease.acquire", { resource_key: "task:t-once", owner: "worker-b", ttl_ms: 1_000 });
    assert.equal(l2.lease.fencing_token, 2);

    const taskAfter = await env.getTask("t-once");
    assert.equal(taskAfter.status, "failed");
    assert.equal(taskAfter.owner, null);
    assert.equal(taskAfter.lease_fencing_token, null);
    assert.equal(taskAfter.last_failure_class, "outcome_unknown");

    const turnRow = env.wal.read((db) =>
      db.prepare("SELECT status, failure_class, progress_made, settled_at_ms FROM turns WHERE id = 'turn-a'").get() as {
        status: string; failure_class: string; progress_made: number; settled_at_ms: number | null;
      },
    );
    assert.equal(turnRow.status, "outcome_unknown");
    assert.equal(turnRow.failure_class, "lease_expired");
    assert.equal(turnRow.progress_made, 0);
    assert.ok(turnRow.settled_at_ms !== null);

    // Conservative debit on outcome_unknown: reserved=0, spent=40, remaining=60.
    const budgetAfter = await env.getBudget("g1");
    assert.equal(budgetAfter.reserved_units, 0);
    assert.equal(budgetAfter.spent_units, 40);
    assert.equal(budgetAfter.remaining_units, 60);
    assert.equal((await env.getGoal("g1")).no_progress_streak, 1);

    await env.err("task.claim", { id: "t-once", owner: "worker-b", fencing_token: 2 }, "CONFLICT");
    await env.call("lease.release", { resource_key: "task:t-once", owner: "worker-b", fencing_token: 2 });
  } finally {
    await env.wal.close();
  }
});

test("v0.5 P1-02 & P2-02: task exit claimed closes running turns & reservations; failed clears lease/owner while preserving SELF_REVIEW_FORBIDDEN", async () => {
  const env = createWalEnv(20_000);
  const readTurn = (id: string) => env.wal.read((db) =>
    db.prepare("SELECT status, failure_class, settled_at_ms FROM turns WHERE id = ?").get(id) as {
      status: string; failure_class: string | null; settled_at_ms: number | null;
    },
  );
  try {
    await env.call("goal.create", { id: "g1", title: "P1-02 P2-02 Goal", status: "active" });
    await env.call("budget.configure", { goal_id: "g1", limit_units: 200 });

    // 1. task.wait from claimed closes running turn as failed/task_wait and releases reservation.
    await env.call("task.add", { id: "t-wait", goal_id: "g1", title: "Wait task" });
    await env.startLeasedTurn({ goalId: "g1", taskId: "t-wait", turnId: "turn-wait", owner: "w1", reserveUnits: 30, reserveEffectId: "res-wait" });
    await env.err("lease.release", { resource_key: "task:t-wait", owner: "w1", fencing_token: 1 }, "CONFLICT", "CLAIM_ACTIVE");

    await env.call("task.wait", { id: "t-wait", status: "waiting_human", wait_spec: { reason: "review" }, owner: "w1", fencing_token: 1 });
    const waitTurn = readTurn("turn-wait");
    assert.equal(waitTurn.status, "failed");
    assert.equal(waitTurn.failure_class, "task_wait");
    assert.ok(waitTurn.settled_at_ms !== null);
    assert.equal((await env.getBudget("g1")).reserved_units, 0);

    // 2. task.requeue from claimed closes running turn as failed/task_requeue and releases reservation.
    await env.call("task.add", { id: "t-rq", goal_id: "g1", title: "Requeue task", max_attempts: 3 });
    await env.startLeasedTurn({ goalId: "g1", taskId: "t-rq", turnId: "turn-rq", owner: "w2", reserveUnits: 25, reserveEffectId: "res-rq" });
    await env.call("task.requeue", { id: "t-rq", owner: "w2", fencing_token: 1 });
    const rqTurn = readTurn("turn-rq");
    assert.equal(rqTurn.status, "failed");
    assert.equal(rqTurn.failure_class, "task_requeue");
    assert.ok(rqTurn.settled_at_ms !== null);
    assert.equal((await env.getBudget("g1")).reserved_units, 0);

    // 3. Terminal task.fail clears lease/owner, closes running turn/holds, enables supersede, and keeps SELF_REVIEW_FORBIDDEN.
    await env.call("task.add", { id: "t-fail", goal_id: "g1", title: "Fail then supersede", max_attempts: 1 });
    await env.call("verify.register_gate", { id: "gate-fail", goal_id: "g1", name: "Postmortem review", kind: "automated", task_id: "t-fail", require_independent_reviewer: true });
    await env.startLeasedTurn({ goalId: "g1", taskId: "t-fail", turnId: "turn-fail", owner: "author-alice", reserveUnits: 50, reserveEffectId: "res-fail" });

    await env.err("task.complete", { id: "t-fail", owner: "author-alice", fencing_token: 1 }, "CONFLICT", "RUNNING_TURN");

    const { task: failed } = await env.call<{ task: TaskRecord }>("task.fail", {
      id: "t-fail", owner: "author-alice", fencing_token: 1, failure_class: "fatal", reason: "boom",
    });
    assert.equal(failed.status, "failed");
    assert.equal(failed.owner, null);
    assert.equal(failed.lease_fencing_token, null);
    assert.equal(failed.last_owner, "author-alice");

    const failTurn = readTurn("turn-fail");
    assert.equal(failTurn.status, "failed");
    assert.equal(failTurn.failure_class, "task_fail");
    assert.ok(failTurn.settled_at_ms !== null);
    assert.equal((await env.getBudget("g1")).reserved_units, 0);

    await env.err("verify.record_result", { gate_id: "gate-fail", passed: true, actor: "author-alice" }, "GATE_FAILED", "SELF_REVIEW_FORBIDDEN");

    // Historical author enforced via last_owner even without a turn.
    await env.call("task.add", { id: "t-noturn", goal_id: "g1", title: "No-turn fail" });
    await env.call("verify.register_gate", { id: "gate-noturn", goal_id: "g1", name: "Review no-turn", kind: "automated", task_id: "t-noturn", require_independent_reviewer: true });
    await env.call("task.claim", { id: "t-noturn", owner: "author-bob" });
    await env.call("task.fail", { id: "t-noturn", owner: "author-bob", failure_class: "fatal" });
    await env.err("verify.record_result", { gate_id: "gate-noturn", passed: true, actor: "author-bob" }, "GATE_FAILED", "SELF_REVIEW_FORBIDDEN");

    const sup = await env.call<{ superseded: TaskRecord; replacement: TaskRecord }>("task.supersede", { id: "t-fail", new_task_id: "t-fail-v2", title: "Fixed version" });
    assert.equal(sup.superseded.status, "superseded");
    assert.equal(sup.replacement.id, "t-fail-v2");
  } finally {
    await env.wal.close();
  }
});

test("v0.5 P1-03: task.requeue refuses creating zombie pending task when nextAttempt >= max_attempts", async () => {
  const env = createWalEnv(30_000);
  try {
    await env.call("goal.create", { id: "g1", title: "P1-03 Goal", status: "active" });
    await env.call("task.add", { id: "t1", goal_id: "g1", title: "Single attempt", max_attempts: 1 });
    await env.call("task.claim", { id: "t1", owner: "w1" });

    const err = await env.err("task.requeue", { id: "t1", owner: "w1" }, "CONFLICT", "ATTEMPTS_EXHAUSTED");
    assert.equal(err.message, "ATTEMPTS_EXHAUSTED");
    assert.equal(err.details?.["attempt_count"], 1);
    assert.equal(err.details?.["max_attempts"], 1);
    assert.equal((await env.getTask("t1")).status, "claimed");

    const { task: hand } = await env.call<{ task: TaskRecord }>("task.requeue", { id: "t1", owner: "w1", handover: true });
    assert.equal(hand.status, "pending");
    assert.equal(hand.attempt_count, 0);
  } finally {
    await env.wal.close();
  }
});

test("v0.5 P1-04 & P2-03: dynamic blocks guard, version bump, complete dep recheck, and superseded dep rejection", async () => {
  const env = createWalEnv(40_000);
  try {
    await env.call("goal.create", { id: "g1", title: "P1-04 P2-03 Goal", status: "active" });
    await env.call("task.add", { id: "t-pend", goal_id: "g1", title: "Pending target" });
    await env.call("task.add", { id: "t-claimed", goal_id: "g1", title: "Claimed target" });
    await env.call("task.claim", { id: "t-claimed", owner: "w1" });

    await env.err("task.add", { id: "t-blk-bad", goal_id: "g1", title: "Late blocker", blocks: ["t-claimed"] }, "CONFLICT");

    assert.equal((await env.getTask("t-pend")).version, 1);
    await env.call("task.add", { id: "t-blocker", goal_id: "g1", title: "Blocker", blocks: ["t-pend"] });
    const after = await env.getTask("t-pend");
    assert.equal(after.version, 2);
    assert.deepEqual(after.depends_on, ["t-blocker"]);
    await env.err("task.claim", { id: "t-pend", owner: "w1", expected_version: 1 }, "CONFLICT");

    // task.complete re-verifies dependencies for claimed tasks too.
    await env.call("task.add", { id: "t-unmet", goal_id: "g1", title: "Unmet upstream" });
    await env.wal.enqueueWrite((db) => {
      db.prepare("INSERT INTO task_deps (task_id, depends_on_id) VALUES ('t-claimed', 't-unmet')").run();
    });
    const compErr = await env.err("task.complete", { id: "t-claimed", owner: "w1" }, "CONFLICT");
    assert.deepEqual(compErr.details?.["incomplete_depends_on"], ["t-unmet"]);

    // Reject depends_on pointing to a superseded task and surface superseded_by.
    await env.call("task.add", { id: "t-old", goal_id: "g1", title: "Old task" });
    await env.call("task.supersede", { id: "t-old", new_task_id: "t-new", title: "New task" });
    const supDepErr = await env.err("task.add", { id: "t-child", goal_id: "g1", title: "Child of old", depends_on: ["t-old"] }, "CONFLICT");
    assert.equal(supDepErr.details?.["superseded_by"], "t-new");
  } finally {
    await env.wal.close();
  }
});

test("v0.5 P1-05 & P2-04: goal runnable boundary in write tx & verify.decide_human unified with GOAL_TRANSITIONS", async () => {
  const env = createWalEnv(50_000);
  try {
    await env.call("goal.create", { id: "g1", title: "P1-05 Goal", status: "active" });
    await env.call("task.add", { id: "t1", goal_id: "g1", title: "Work 1" });
    await env.call("task.add", { id: "t2", goal_id: "g1", title: "Work 2" });
    await env.call("verify.register_gate", { id: "gh1", goal_id: "g1", name: "Human", kind: "human" });

    await env.call("task.claim", { id: "t1", owner: "w1" });
    await env.call("turn.begin", { id: "turn-1", goal_id: "g1", task_id: "t1", agent_id: "w1" });
    await env.call("goal.transition", { id: "g1", to_status: "paused" });

    assert.deepEqual((await env.call<{ tasks: TaskRecord[] }>("task.list", { goal_id: "g1", ready_only: true })).tasks, []);
    assert.deepEqual((await env.call<{ tasks: { ready_ids: string[] } }>("board.snapshot", { goal_id: "g1" })).tasks.ready_ids, []);
    await env.err("task.claim", { id: "t2", owner: "w2" }, "CONFLICT");
    await env.err("turn.begin", { id: "turn-2", goal_id: "g1", task_id: "t1", agent_id: "w1" }, "CONFLICT");

    // In-flight work can still settle and complete while paused.
    await env.call("turn.settle", { turn_id: "turn-1", effect_id: "eff-settle-paused", status: "completed" });
    assert.equal((await env.call<{ task: TaskRecord }>("task.complete", { id: "t1", owner: "w1" })).task.status, "completed");

    // verify.decide_human(reject) rejects paused -> failed under GOAL_TRANSITIONS.
    await env.err("verify.decide_human", { gate_id: "gh1", decision: "reject", actor: "human-ops", effect_id: "eff-rej-paused" }, "CONFLICT");
    assert.equal((await env.getGoal("g1")).status, "paused");

    await env.call("goal.transition", { id: "g1", to_status: "waiting_human" });
    const { goal: rejected } = await env.call<{ goal: GoalRecord }>("verify.decide_human", { gate_id: "gh1", decision: "reject", actor: "human-ops", effect_id: "eff-rej-waiting" });
    assert.equal(rejected.status, "failed");

    await env.err("task.claim", { id: "t2", owner: "w2" }, "CONFLICT");
    await env.err("turn.begin", { id: "turn-3", goal_id: "g1", agent_id: "w2" }, "CONFLICT");
  } finally {
    await env.wal.close();
  }
});

test("v0.5 P2-01: late budget.admit(reserve:true) on settled turn is rejected while exact replay succeeds", async () => {
  const env = createWalEnv(60_000);
  try {
    await env.call("goal.create", { id: "g1", title: "P2-01 Goal", status: "active" });
    await env.call("goal.create", { id: "g2", title: "Other Goal", status: "active" });
    await env.call("budget.configure", { goal_id: "g1", limit_units: 100 });
    await env.call("budget.configure", { goal_id: "g2", limit_units: 100 });

    await env.call("turn.begin", { id: "turn-1", goal_id: "g1", agent_id: "w1" });
    const first = await env.call<{ replayed: boolean }>("budget.admit", { goal_id: "g1", turn_id: "turn-1", units: 20, reserve: true, effect_id: "res-before-settle" });
    assert.equal(first.replayed, false);

    await env.err("budget.admit", { goal_id: "g2", turn_id: "turn-1", units: 10, reserve: true, effect_id: "res-wrong-goal" }, "CONFLICT", "TURN_GOAL_MISMATCH");
    await env.err("budget.admit", { goal_id: "g1", turn_id: "no-such-turn", units: 10, reserve: true, effect_id: "res-missing-turn" }, "CONFLICT", "TURN_NOT_FOUND");

    await env.call("turn.settle", { turn_id: "turn-1", effect_id: "eff-s1", status: "failed" });
    await env.err("budget.admit", { goal_id: "g1", turn_id: "turn-1", units: 15, reserve: true, effect_id: "res-late-after-settle" }, "CONFLICT", "TURN_NOT_RUNNING");
    assert.equal((await env.getBudget("g1")).reserved_units, 0);

    const replay = await env.call<{ replayed: boolean }>("budget.admit", { goal_id: "g1", turn_id: "turn-1", units: 20, reserve: true, effect_id: "res-before-settle" });
    assert.equal(replay.replayed, true);
  } finally {
    await env.wal.close();
  }
});

test("v0.5 P3-03 & P2-06: verify latest uses monotonic rowid DESC; runaway separates historical alert from active stall", async () => {
  const env = createWalEnv(100_000);
  try {
    await env.call("goal.create", { id: "g1", title: "Clock & Runaway", status: "active", max_no_progress_turns: 2 });
    await env.call("verify.register_gate", { id: "gate-1", goal_id: "g1", name: "CI", required: true });

    // Wall-clock jumps backward: newer rowid still wins as latest.
    env.setClock(100_000);
    await env.call("verify.record_result", { gate_id: "gate-1", passed: false, subject_sha: "sha-bad" });
    env.setClock(90_000);
    await env.call("verify.record_result", { gate_id: "gate-1", passed: true, subject_sha: "sha-good" });

    const ev = await env.call<VerifierEvaluationRecord>("verify.evaluate", { goal_id: "g1", expected_subject_sha: "sha-good" });
    assert.equal(ev.passed, true);
    assert.equal(ev.gates[0]!.latest_subject_sha, "sha-good");
    const { results } = await env.call<{ results: VerifierResultRecord[] }>("verify.list_results", { goal_id: "g1" });
    assert.equal(results[0]!.subject_sha, "sha-good");
    assert.equal(results[1]!.subject_sha, "sha-bad");

    // Repeated action with advancing cursor never false-triggers.
    await env.call("turn.begin", { id: "t-page", goal_id: "g1", agent_id: "w1" });
    for (let cursor = 1; cursor <= 5; cursor++) {
      const r = await env.call<{ runaway_signal: RunawaySignal }>("turn.record_event", {
        turn_id: "t-page", kind: "step", progress_probe: { action_key: "read_chunk", cursor, state_changed: true },
      });
      assert.equal(r.runaway_signal.triggered, false, `paginated read_chunk cursor=${cursor} false-triggered`);
    }
    assert.equal((await env.call<{ turn: { progress_made: boolean } }>("turn.settle", { turn_id: "t-page", effect_id: "eff-page", status: "completed" })).turn.progress_made, true);

    // { state_changed: true } alone clears active_stall while keeping historical triggered=true.
    await env.call("turn.begin", { id: "t-recover", goal_id: "g1", agent_id: "w1" });
    for (let i = 0; i < 3; i++) await env.call("turn.record_event", { turn_id: "t-recover", kind: "step", progress_probe: { action_key: "retry_cmd" } });
    assert.equal((await env.call<{ runaway_signal: RunawaySignal }>("turn.record_event", { turn_id: "t-recover", kind: "step", progress_probe: { state_changed: true } })).runaway_signal.triggered, false);

    const rawState = env.wal.read((db) =>
      (db.prepare("SELECT runaway_state_json FROM turns WHERE id = 't-recover'").get() as { runaway_state_json: string }).runaway_state_json,
    );
    const parsed = parseRunawayState(rawState);
    assert.equal(parsed.triggered, true);
    assert.equal(parsed.active_stall, false);
    assert.equal(isRunawayTriggered(rawState), false);
    assert.equal((await env.call<{ turn: { progress_made: boolean } }>("turn.settle", { turn_id: "t-recover", effect_id: "eff-rec", status: "completed" })).turn.progress_made, true);

    // { state_changed: true } clears abab_action_cycle; advancing { cursor: 2 } clears polling_repeat.
    await env.call("turn.begin", { id: "t-abab-rec", goal_id: "g1", agent_id: "w1" });
    for (const k of ["a", "b", "a", "b"]) await env.call("turn.record_event", { turn_id: "t-abab-rec", kind: "step", progress_probe: { action_key: k } });
    assert.equal((await env.call<{ runaway_signal: RunawaySignal }>("turn.record_event", { turn_id: "t-abab-rec", kind: "step", progress_probe: { state_changed: true } })).runaway_signal.triggered, false);

    await env.call("turn.begin", { id: "t-poll-rec", goal_id: "g1", agent_id: "w1" });
    for (let i = 0; i < 4; i++) await env.call("turn.record_event", { turn_id: "t-poll-rec", kind: "poll", progress_probe: { polling: true, cursor: 1 } });
    assert.equal((await env.call<{ runaway_signal: RunawaySignal }>("turn.record_event", { turn_id: "t-poll-rec", kind: "poll", progress_probe: { cursor: 2 } })).runaway_signal.triggered, false);
    assert.equal((await env.call<{ turn: { progress_made: boolean } }>("turn.settle", { turn_id: "t-poll-rec", effect_id: "eff-poll-rec", status: "completed" })).turn.progress_made, true);
  } finally {
    await env.wal.close();
  }
});

test("v0.5 Storage, UDS & Watch hardening: allowHalfOpen, async write guard, outer rollback poison, user_version, --sync full, watch errors, sweep stats", async () => {
  const dir = makeTempDir("ld-v05-");
  try {
    // 1. Atomic v4->v5 migration rollback and schema preflight refusals.
    const buildV4Db = (filePath: string): DatabaseSync => {
      const d = new DatabaseSync(filePath);
      initSchema(d);
      d.exec(`
        DROP INDEX idx_verifier_results_effect_id;
        ALTER TABLE goals DROP COLUMN candidate_json;
        ALTER TABLE tasks DROP COLUMN last_owner;
        ALTER TABLE tasks DROP COLUMN last_owner_verified;
        ALTER TABLE tasks DROP COLUMN candidate_json;
        ALTER TABLE turns DROP COLUMN worktree_path;
        ALTER TABLE auth_leases DROP COLUMN issued_enforced;
        ALTER TABLE idempotency_receipts DROP COLUMN binding_json;
        PRAGMA user_version = 0;
      `);
      return d;
    };
    const dbRollback = buildV4Db(path.join(dir, "mig_fail.sqlite"));
    dbRollback.exec(`
      INSERT INTO goals (id, title, status, created_at_ms, updated_at_ms) VALUES ('g1', 'G', 'active', 1, 1);
      INSERT INTO tasks (id, goal_id, title, status, owner, attempt_count, max_attempts, created_at_ms, updated_at_ms) VALUES ('t1', 'g1', 'T', 'pending', 'w1', 3, 3, 1, 1);
      INSERT INTO turns (id, goal_id, task_id, agent_id, status, started_at_ms) VALUES ('turn1', 'g1', 't1', 'w1', 'active', 1);
      INSERT INTO verifier_gates (id, goal_id, name, created_at_ms) VALUES ('gt1', 'g1', 'CI', 1);
      INSERT INTO verifier_results (id, gate_id, goal_id, passed, created_at_ms, effect_id) VALUES ('r1', 'gt1', 'g1', 1, 1, 'dup-eff'), ('r2', 'gt1', 'g1', 1, 2, 'dup-eff');
    `);
    assert.throws(() => migrateSchema(dbRollback), /UNIQUE constraint failed/i);
    assert.equal((dbRollback.prepare("PRAGMA table_info(tasks)").all() as Array<{ name: string }>).some((c) => c.name === "last_owner"), false);
    assert.equal((dbRollback.prepare("SELECT status FROM turns WHERE id = 'turn1'").get() as { status: string }).status, "active");
    assert.equal((dbRollback.prepare("SELECT status FROM tasks WHERE id = 't1'").get() as { status: string }).status, "pending");
    assert.equal((dbRollback.prepare("PRAGMA user_version;").get() as { user_version: number }).user_version, 0);
    dbRollback.close();

    const dbBadV5 = buildV4Db(path.join(dir, "bad_v5.sqlite"));
    dbBadV5.exec(`PRAGMA user_version = ${SCHEMA_VERSION};`);
    assert.throws(() => initSchema(dbBadV5), /Inconsistent database schema.*missing column/i);
    dbBadV5.close();

    for (const [name, sql, re] of [
      ["view_only.sqlite", "CREATE VIEW sqliteReport AS SELECT 1 AS x;", /unrecognized non-empty database/i],
      ["collide.sqlite", "CREATE TABLE goals (id TEXT PRIMARY KEY); CREATE TABLE extra_app (k TEXT);", /unrecognized non-empty database/i],
      ["empty_uv.sqlite", "PRAGMA user_version = 1;", /Inconsistent database schema.*empty database/i],
    ] as const) {
      const d = new DatabaseSync(path.join(dir, name));
      d.exec(sql);
      assert.throws(() => initSchema(d), re);
      d.close();
    }

    const dbMig = new DatabaseSync(path.join(dir, "mig.sqlite"));
    initSchema(dbMig);
    assert.equal((dbMig.prepare("PRAGMA user_version;").get() as { user_version: number }).user_version, SCHEMA_VERSION);
    dbMig.exec(`PRAGMA user_version = ${SCHEMA_VERSION + 1};`);
    assert.throws(() => initSchema(dbMig), /Unsupported database schema user_version/);
    assert.throws(() => migrateSchema(dbMig), /Unsupported database schema user_version/);
    dbMig.close();

    // 2. --sync full/normal & daemon arg parsing.
    const fullWal = new WalEngine(path.join(dir, "full.sqlite"), { synchronous: "full", flushDelayMs: 0 });
    const normWal = new WalEngine(path.join(dir, "norm.sqlite"), { flushDelayMs: 0 });
    try {
      assert.equal(fullWal.stats().synchronous, "FULL");
      assert.equal((await fullWal.enqueueWrite((db) => db.prepare("PRAGMA synchronous;").get() as { synchronous: number })).synchronous, 2);
      assert.equal(normWal.stats().synchronous, "NORMAL");
      assert.equal((await normWal.enqueueWrite((db) => db.prepare("PRAGMA synchronous;").get() as { synchronous: number })).synchronous, 1);
    } finally {
      await fullWal.close();
      await normWal.close();
    }
    assert.throws(() => new WalEngine(":memory:", { synchronous: "off" as "normal" }), /Invalid WalEngine synchronous mode/);
    assert.equal(parseDaemonArgs(["--sync", "full"], { LOOPD_SYNC: "bogus" }).syncMode, "full");
    assert.equal(parseDaemonArgs(["--auth-mode", "trusted_local"], { LOOPD_AUTH_MODE: "bogus" }).authMode, "trusted_local");
    assert.throws(() => parseDaemonArgs([], { LOOPD_SYNC: "" }), /must be 'normal' or 'full'/);
    assert.throws(() => parseDaemonArgs([], { LOOPD_FLUSH_MS: "" }), /LOOPD_FLUSH_MS/);
    assert.equal(parseDaemonArgs([], { LOOPD_SYNC: "full" }).syncMode, "full");
    assert.equal(parseDaemonArgs([], {}).syncMode, "normal");
    assert.throws(() => parseDaemonArgs(["--sync", "off"], {}), /must be 'normal' or 'full'/);
    assert.ok(daemonUsage().includes("--sync"));

    // 3. Async/thenable write guard, read tx cleanup, and outer rollback poisoning semantics.
    const guardWal = new WalEngine(path.join(dir, "guard.sqlite"), { flushDelayMs: 5, maxBatchSize: 16 });
    try {
      const ins = (db: DatabaseSync, id: string) =>
        db.prepare("INSERT INTO goals (id, title, status, created_at_ms, updated_at_ms) VALUES (?, 'T', 'active', 1, 1)").run(id);
      const [badRes, thenRes, goodRes] = await Promise.allSettled([
        guardWal.enqueueWrite((async (db: DatabaseSync) => { ins(db, "g-async"); await Promise.resolve(); return "never"; }) as unknown as (db: DatabaseSync) => string),
        guardWal.enqueueWrite(((db: DatabaseSync) => { ins(db, "g-then"); return { then(res: (v: number) => void) { res(1); } }; }) as unknown as (db: DatabaseSync) => number),
        guardWal.enqueueWrite((db) => { ins(db, "g-sync"); return "ok"; }),
      ]);
      assert.equal(badRes.status, "rejected");
      assert.match(String(badRes.reason), /must be synchronous/);
      assert.equal(thenRes.status, "rejected");
      assert.match(String(thenRes.reason), /must be synchronous/);
      assert.equal(goodRes.status, "fulfilled");
      assert.equal(goodRes.value, "ok");

      assert.equal(guardWal.read((db) => db.prepare("SELECT id FROM goals WHERE id IN ('g-async', 'g-then')").all()).length, 0);
      assert.ok(guardWal.read((db) => db.prepare("SELECT id FROM goals WHERE id = 'g-sync'").get()));
      assert.throws(() => { guardWal.read((db) => { db.exec("BEGIN;"); throw new Error("read-boom"); }); }, /read-boom/);
      assert.equal(guardWal.read((db) => db.isTransaction), false);

      await assert.rejects(() => guardWal.enqueueWrite((db) => {
        const origExec = db.exec.bind(db);
        (db as unknown as { exec: (sql: string) => void }).exec = (sql: string) => {
          if (sql === "COMMIT;") throw new Error("commit-boom");
          if (sql === "ROLLBACK;") {
            origExec("ROLLBACK;");
            (db as unknown as { exec: (sql: string) => void }).exec = origExec;
            throw new Error("cannot rollback - no transaction is active");
          }
          origExec(sql);
        };
        return "ok";
      }), /commit-boom/);
      assert.equal(guardWal.isPoisoned, false);
      assert.equal(await guardWal.enqueueWrite(() => "still-healthy"), "still-healthy");
    } finally {
      await guardWal.close();
    }

    const poisonWal = new WalEngine(path.join(dir, "poison.sqlite"), { flushDelayMs: 0 });
    const stuckWal = new WalEngine(path.join(dir, "stuck.sqlite"), { flushDelayMs: 0 });
    try {
      await assert.rejects(() => poisonWal.enqueueWrite((db) => { db.close(); return "closed-mid-tx"; }));
      assert.equal(poisonWal.isPoisoned, true);
      await assert.rejects(() => poisonWal.enqueueWrite(() => 1));

      await assert.rejects(() => stuckWal.enqueueWrite((db) => {
        const origExec = db.exec.bind(db);
        (db as unknown as { exec: (sql: string) => void }).exec = (sql: string) => {
          if (sql === "COMMIT;") throw new Error("commit-stuck");
          if (sql === "ROLLBACK;") throw new Error("rollback-failed-still-open");
          origExec(sql);
        };
        return "ok";
      }), /poisoned/i);
      assert.equal(stuckWal.isPoisoned, true);
      await assert.rejects(() => stuckWal.enqueueWrite(() => 1));
    } finally {
      await poisonWal.close();
      await stuckWal.close();
    }

    // 4. Authoritative MAX(seq) rollback & WatchHub error normalization.
    const noLedgerWal = new WalEngine(":memory:", { initSchema: false, flushDelayMs: 0 });
    try {
      await noLedgerWal.enqueueWrite((db) => { db.exec("CREATE TABLE kv (k TEXT PRIMARY KEY);"); });
      const seenSeqs: number[] = [];
      noLedgerWal.subscribeCommit((maxSeq) => { seenSeqs.push(maxSeq); });
      await assert.rejects(() => noLedgerWal.enqueueWrite((db) => { db.prepare("INSERT INTO kv (k) VALUES ('a')").run(); }), /no such table: ledger_events/i);
      assert.deepEqual(seenSeqs, []);
      assert.equal(noLedgerWal.read((db) => db.prepare("SELECT COUNT(*) AS n FROM kv").get() as { n: number }).n, 0);
      assert.equal(noLedgerWal.isPoisoned, false);
    } finally {
      await noLedgerWal.close();
    }

    const watchWal = new WalEngine(":memory:", { flushDelayMs: 0 });
    try {
      const hub = new LedgerWatchHub();
      await expectErr(
        hub.watchBoard(
          { goal_id: "g1", agent_id: "a1", channels: ["main"], after_seq: 0, mentions_only: true, timeout_ms: 0, limit: 10 },
          () => [],
          undefined,
          undefined,
          () => { throw new LoopdError("INTERNAL_ERROR", "head-internal"); },
        ),
        "UNAVAILABLE",
      );
      await expectErr(
        hub.watchBoard(
          { goal_id: "g1", agent_id: "a1", channels: ["main"], after_seq: 0, mentions_only: true, timeout_ms: 15, limit: 10 },
          () => [],
          undefined,
          undefined,
          () => { throw new Error("head-boom-timer"); },
        ),
        "UNAVAILABLE",
      );
      assert.equal(hub.boardWaiterCount, 0);
      const standalone = createPrimitivesRouter(watchWal);
      standalone.dispose?.();
      standalone.dispose?.();
    } finally {
      await watchWal.close();
    }

    // 5. UdsServer allowHalfOpen, backpressure drain, and backpressured system.shutdown FIFO drain.
    const halfSock = path.join(dir, "half.sock");
    const bigBlob = "x".repeat(64 * 1024);
    const server = new UdsServer({
      socketPath: halfSock,
      dispatch: async (method, params) => {
        if (method === "echo.big") return { idx: params["idx"], blob: bigBlob };
        await new Promise((r) => setTimeout(r, 25));
        return { echoed: params["val"] };
      },
    });
    await server.start();
    try {
      const r1 = await sendUdsRaw(halfSock, encodeMessage({ id: "half-1", method: "echo.delayed", params: { val: "preserved" } }));
      assert.equal(r1.length, 1);
      assert.equal(r1[0]!.ok, true);
      if (r1[0]!.ok) assert.deepEqual(r1[0]!.result, { echoed: "preserved" });

      let burst = "";
      for (let i = 0; i < 40; i++) burst += encodeMessage({ id: `bp-${i}`, method: "echo.big", params: { idx: i } });
      const bpReplies = await sendUdsRaw(halfSock, burst, { pauseMs: 50 });
      const ids = bpReplies.map((r) => { assert.equal(r.ok, true); return Number((r.result as Record<string, unknown>)["idx"]); });
      assert.deepEqual(ids.sort((a, b) => a - b), Array.from({ length: 40 }, (_, i) => i));

      let shutBurst = "";
      for (let i = 0; i < 40; i++) shutBurst += encodeMessage({ id: `sbp-${i}`, method: "echo.big", params: { idx: i } });
      shutBurst += encodeMessage({ id: "sbp-shut", method: "system.shutdown", params: {} });
      const shutReplies = await sendUdsRaw(halfSock, shutBurst, { pauseMs: 50, halfClose: false });
      let big = 0, shut = false;
      for (const r of shutReplies) {
        assert.equal(r.ok, true);
        if (r.ok && (r.result as Record<string, unknown>)["status"] === "shutting_down") shut = true;
        else if (r.ok) big += 1;
      }
      assert.deepEqual({ big, shut }, { big: 40, shut: true });
      await server.waitUntilClosed();
    } finally {
      await server.close();
    }

    // 6. Daemon stats expose sweep_errors, recovery advancing last_sweep_success_ms, and synchronous=FULL.
    const dSock = path.join(dir, "daemon.sock"), dDb = path.join(dir, "daemon.sqlite");
    const daemon = await startDaemon({
      socketPath: dSock, dbPath: dDb, flushDelayMs: 1, maxBatchSize: 32, readPoolSize: 2,
      sweepIntervalMs: 15, syncMode: "full", pidPath: `${dSock}.pid`, help: false,
    });
    const pollStats = async (pred: (r: Record<string, unknown>) => boolean): Promise<Record<string, unknown>> => {
      for (let i = 0; i < 40; i++) {
        const st = await callUdsRpc({ socketPath: dSock, method: "system.stats" });
        if (st.ok && pred(st.result as Record<string, unknown>)) return st.result as Record<string, unknown>;
        await new Promise((r) => setTimeout(r, 15));
      }
      assert.fail("Timed out polling system.stats predicate");
    };
    try {
      const pre = await pollStats((r) => typeof r["last_sweep_success_ms"] === "number");
      const beforeMs = Number(pre["last_sweep_success_ms"]);
      await daemon.wal.enqueueWrite((db) => { db.exec("ALTER TABLE leases RENAME TO leases_bak;"); });
      const errRes = await pollStats((r) => Number(r["sweep_errors"]) >= 1 && typeof r["last_sweep_error"] === "string");
      assert.ok(Number(errRes["sweep_errors"]) >= 1);
      await daemon.wal.enqueueWrite((db) => { db.exec("ALTER TABLE leases_bak RENAME TO leases;"); });
      const post = await pollStats((r) => Number(r["last_sweep_success_ms"]) > beforeMs && r["last_sweep_error"] === null);
      assert.equal(post["synchronous"], "FULL");
      assert.ok(Number(post["sweep_errors"]) >= 1);
      assert.ok(Number(post["last_sweep_success_ms"]) > beforeMs);
    } finally {
      await daemon.close();
    }
  } finally {
    cleanupTempDir(dir);
  }
});

test("v0.5 Auth Enforcement: bootstrap validation, scope matrix, principal binding, revocation, rotation, receipt isolation & UDS auth", async () => {
  const dir = makeTempDir("ld-auth-");
  try {
    // 1. CLI & startup validation before opening DB/socket.
    assert.throws(() => parseDaemonArgs(["--auth-mode", "enforce"], {}), /64 non-zero lowercase hex/);
    assert.throws(() => parseDaemonArgs(["--auth-mode", "enforce", "--admin-token", "0".repeat(64)], {}), /64 non-zero lowercase hex/);
    assert.throws(() => parseDaemonArgs(["--auth-mode", "enforce", "--admin-token", "A".repeat(64)], {}), /64 non-zero lowercase hex/);
    assert.throws(() => parseDaemonArgs(["--auth-mode", "bogus"], {}), /trusted_local.*enforce/);

    const badSock = path.join(dir, "bad.sock"), badDb = path.join(dir, "bad.sqlite");
    await assert.rejects(() => startDaemon({
      socketPath: badSock, dbPath: badDb, flushDelayMs: 1, maxBatchSize: 16, readPoolSize: 1,
      authMode: "enforce", adminToken: "0".repeat(64), pidPath: undefined, help: false,
    }));
    assert.equal(fs.existsSync(badDb), false);
    assert.equal(fs.existsSync(badSock), false);

    // 2. Enforced router with controlled clock.
    const env = createWalEnv(1_000_000, 0, { dbPath: path.join(dir, "enforced.sqlite"), adminToken: ADMIN_TOKEN });
    try {
      await env.err("goal.list", { auth_token: ADMIN_TOKEN }, "INVALID_ARGUMENT", undefined, ADMIN_TOKEN);
      await env.err("goal.list", { request_digest: "deadbeef" }, "INVALID_ARGUMENT", undefined, ADMIN_TOKEN);
      await env.err("goal.list", {}, "UNAUTHENTICATED", "INVALID_CREDENTIAL");
      await env.err("goal.list", {}, "UNAUTHENTICATED", "INVALID_CREDENTIAL", "loopd_lease_bogus");

      const tlRouter = createPrimitivesRouter(env.wal, env.clock, { authMode: "trusted_local" });
      const tlLease = (await tlRouter.dispatch("auth.lease", { principal: "legacy-w", scopes: ["worker"] })) as AuthLeaseResult;
      await env.err("goal.list", {}, "UNAUTHENTICATED", undefined, tlLease.lease_token);
      tlRouter.dispose?.();

      await env.err("auth.lease", { principal: "w1", scopes: ["worker"], effect_id: "e1" }, "INVALID_ARGUMENT", undefined, ADMIN_TOKEN);
      await env.err("auth.lease", { principal: "w1", scopes: ["admin"] }, "INVALID_ARGUMENT", undefined, ADMIN_TOKEN);
      await env.err("auth.lease", { principal: "w1", scopes: ["worker", "worker"] }, "INVALID_ARGUMENT", undefined, ADMIN_TOKEN);
      await env.err("auth.lease", { principal: "w1", scopes: ["worker"], ttl_ms: 86_400_001 }, "INVALID_ARGUMENT", undefined, ADMIN_TOKEN);
      await env.err("auth.revoke", { principal: "missing-p" }, "NOT_FOUND", undefined, ADMIN_TOKEN);

      const w1 = await env.mint("worker-1", ["worker"], 10_000);
      const w2 = await env.mint("worker-2", ["worker"], 10_000);
      const rev = await env.mint("reviewer-1", ["reviewer", "worker"], 10_000);
      const integ = await env.mint("integrator-1", ["integrator"], 10_000);
      assert.deepEqual(rev.scopes, ["reviewer", "worker"]);

      await env.err("goal.create", { id: "g1", title: "No" }, "PERMISSION_DENIED", "SCOPE_REQUIRED", w1.lease_token);
      await env.err("auth.lease", { principal: "x", scopes: ["worker"] }, "PERMISSION_DENIED", undefined, integ.lease_token);
      await env.err("lease.sweep_expired", {}, "PERMISSION_DENIED", undefined, w1.lease_token);
      await env.err("task.claim", { id: "t1" }, "PERMISSION_DENIED", undefined, integ.lease_token);

      await env.call("goal.create", { id: "g1", title: "Auth Goal", status: "active" }, integ.lease_token);
      await env.call("task.add", { id: "t1", goal_id: "g1", title: "Work 1", max_attempts: 1 }, integ.lease_token);
      await env.call("verify.register_gate", { id: "ga", goal_id: "g1", name: "Auto", kind: "automated", task_id: "t1", require_independent_reviewer: true }, integ.lease_token);
      await env.call("verify.register_gate", { id: "gh", goal_id: "g1", name: "Human", kind: "human", task_id: "t1" }, integ.lease_token);
      await env.call("budget.configure", { goal_id: "g1", limit_units: 100 }, ADMIN_TOKEN);

      await env.err("lease.acquire", { resource_key: "task:t1", owner: "worker-2", ttl_ms: 5_000 }, "PERMISSION_DENIED", "PRINCIPAL_MISMATCH", w1.lease_token);

      const { fencingToken: ft1, lease: l1, task: c1 } = await env.acquireAndClaim("t1", undefined, 5_000, w1.lease_token);
      assert.equal(l1.owner, "worker-1");
      assert.equal(c1.owner, "worker-1");
      assert.equal(c1.last_owner, "worker-1");
      assert.equal(c1.last_owner_verified, true);

      await env.call("turn.begin", { id: "turn-w1", goal_id: "g1", task_id: "t1", effect_id: "eff-tb-1" }, w1.lease_token);
      await env.err("turn.record_event", { turn_id: "turn-w1", kind: "spoof" }, "PERMISSION_DENIED", undefined, w2.lease_token);
      await env.err("budget.admit", { goal_id: "g1", turn_id: "turn-w1", units: 10, reserve: true, effect_id: "eff-ba-spoof" }, "PERMISSION_DENIED", undefined, w2.lease_token);
      await env.err("turn.settle", { turn_id: "turn-w1", effect_id: "eff-ts-spoof", status: "completed" }, "PERMISSION_DENIED", undefined, w2.lease_token);

      await env.err("turn.begin", { id: "turn-w1", goal_id: "g1", task_id: "t1", effect_id: "eff-tb-1" }, "PERMISSION_DENIED", "RECEIPT_PRINCIPAL_MISMATCH", w2.lease_token);
      await env.err("task.complete", { id: "t1", fencing_token: ft1, effect_id: "eff-tb-1" }, "CONFLICT", "EFFECT_ID_REUSED", w1.lease_token);

      // Credential rotation invalidates old token and preserves exact replay.
      const w1Rot = await env.mint("worker-1", ["worker"], 10_000);
      assert.equal(w1Rot.generation, 2);
      await env.err("goal.list", {}, "UNAUTHENTICATED", undefined, w1.lease_token);
      assert.equal((await env.call<{ replayed: boolean }>("turn.begin", { id: "turn-w1", goal_id: "g1", task_id: "t1", effect_id: "eff-tb-1" }, w1Rot.lease_token)).replayed, true);

      await env.call("turn.settle", { turn_id: "turn-w1", effect_id: "eff-s-w1", status: "completed", worktree_path: "/tmp/wt-w1" }, w1Rot.lease_token);
      await env.call("task.complete", { id: "t1", fencing_token: ft1, effect_id: "eff-c-w1" }, w1Rot.lease_token);

      await env.err("verify.record_result", { gate_id: "ga", passed: true }, "PERMISSION_DENIED", undefined, w1Rot.lease_token);
      await env.err("verify.record_result", { gate_id: "gh", passed: true }, "PERMISSION_DENIED", undefined, rev.lease_token);
      const revRes = await env.call<{ result: VerifierResultRecord }>("verify.record_result", { gate_id: "ga", passed: true, effect_id: "eff-vr-1" }, rev.lease_token);
      assert.equal(revRes.result.actor, "reviewer-1");
      assert.deepEqual(revRes.result.evidence["_loopd"], { auth_mode: "enforce" });
      assert.equal((await env.call<{ result: VerifierResultRecord }>("verify.record_result", { gate_id: "gh", passed: true }, ADMIN_TOKEN)).result.actor, BOOTSTRAP_PRINCIPAL);

      await env.err("auth.revoke", { principal: "worker-1", generation: 1 }, "CONFLICT", undefined, ADMIN_TOKEN);
      assert.equal((await env.call<{ generation: number }>("auth.revoke", { principal: "worker-1", generation: 2 }, ADMIN_TOKEN)).generation, 3);
      assert.equal((await env.call<{ generation: number }>("auth.revoke", { principal: "worker-1", generation: 3 }, ADMIN_TOKEN)).generation, 3);
      await env.err("turn.begin", { id: "turn-w1", goal_id: "g1", task_id: "t1", effect_id: "eff-tb-1" }, "UNAUTHENTICATED", undefined, w1Rot.lease_token);

      env.advanceClock(10_000);
      await env.err("goal.list", {}, "UNAUTHENTICATED", undefined, rev.lease_token);
    } finally {
      env.router.dispose?.();
      await env.wal.close();
    }

    // 3. Live UDS daemon under --auth-mode enforce.
    const eSock = path.join(dir, "enf.sock"), eDb = path.join(dir, "enf.sqlite");
    const daemon = await startDaemon({
      socketPath: eSock, dbPath: eDb, flushDelayMs: 1, maxBatchSize: 32, readPoolSize: 2,
      sweepIntervalMs: 0, authMode: "enforce", adminToken: ADMIN_TOKEN, pidPath: `${eSock}.pid`, help: false,
    });
    try {
      const h = await callUdsRpc({ socketPath: eSock, method: "system.health" });
      assert.equal(h.ok, true);
      if (h.ok) {
        const res = h.result as Record<string, unknown>;
        assert.equal(res["schema_version"], 5);
        assert.equal(res["auth_mode"], "enforce");
        assert.equal(res["synchronous"], "NORMAL");
      }
      const noStats = await callUdsRpc({ socketPath: eSock, method: "system.stats" });
      assert.equal(noStats.ok, false);
      if (!noStats.ok) assert.equal(noStats.error.code, "UNAUTHENTICATED");

      assert.equal((await callUdsRpc({ socketPath: eSock, method: "system.stats", authToken: ADMIN_TOKEN })).ok, true);
      const minted = await callUdsRpc({ socketPath: eSock, method: "auth.lease", params: { principal: "u-w1", scopes: ["worker"] }, authToken: ADMIN_TOKEN });
      assert.equal(minted.ok, true);
      const uToken = minted.ok ? (minted.result as AuthLeaseResult).lease_token : "";
      assert.equal((await callUdsRpc({ socketPath: eSock, method: "system.stats", authToken: uToken })).ok, true);
      const workerShutdown = await callUdsRpc({ socketPath: eSock, method: "system.shutdown", authToken: uToken });
      assert.equal(workerShutdown.ok, false);
      if (!workerShutdown.ok) assert.equal(workerShutdown.error.code, "PERMISSION_DENIED");

      assert.equal((await callUdsRpc({ socketPath: eSock, method: "system.shutdown", authToken: ADMIN_TOKEN })).ok, true);
      await daemon.server.waitUntilClosed();
    } finally {
      await daemon.close();
    }
  } finally {
    cleanupTempDir(dir);
  }
});

test("v0.5 Minimal Integrated Candidate Delivery Barrier: non-compositional V(B+A)=1, V(B+C)=1, V(B+A+C)=0, pins, rowid ordering & GOAL_TERMINAL", async () => {
  const env = createWalEnv(500_000, 0, { adminToken: ADMIN_TOKEN });
  try {
    const builderA = await env.mint("builder-a", ["worker", "reviewer"]);
    const builderC = await env.mint("builder-c", ["worker"]);
    const reviewer = await env.mint("verifier-1", ["reviewer"]);
    const integ = await env.mint("integrator-1", ["integrator"]);
    const rec = (gate_id: string, passed: boolean, cand: CandidateManifest, tok = reviewer.lease_token) =>
      env.call<{ result: VerifierResultRecord }>("verify.record_result", {
        gate_id, passed, subject_sha: cand.candidate_sha, candidate: cand, artifact_refs: [`artifact://sha256/${cand.artifact_digest}`],
      }, tok);

    await env.call("goal.create", { id: "gd", title: "Delivery Goal", status: "active" }, integ.lease_token);
    await env.call("task.add", { id: "task-a", goal_id: "gd", title: "Branch A" }, integ.lease_token);
    await env.call("task.add", { id: "task-c", goal_id: "gd", title: "Branch C" }, integ.lease_token);

    await env.err("verify.register_gate", { id: "bad", goal_id: "gd", name: "Bad", scope: "integration" }, "INVALID_ARGUMENT", undefined, integ.lease_token);
    await env.err("verify.record_result", { gate_id: "ga", passed: true, base_sha: SHA_B }, "INVALID_ARGUMENT", undefined, reviewer.lease_token);
    await env.err("verify.record_result", { gate_id: "ga", passed: true, evidence: { _loopd: {} } }, "INVALID_ARGUMENT", undefined, reviewer.lease_token);

    const delivSpec = (scope: "task" | "integration") => ({ delivery: { scope, repo_id: "local/demo", expected_base_sha: SHA_B, verifier_version: "tests-v1" } });
    await env.call("verify.register_gate", { id: "gate-a", goal_id: "gd", task_id: "task-a", name: "Branch A", kind: "automated", required: true, require_independent_reviewer: true, spec: delivSpec("task") }, integ.lease_token);
    await env.call("verify.register_gate", { id: "gate-c", goal_id: "gd", task_id: "task-c", name: "Branch C", kind: "automated", required: true, spec: delivSpec("task") }, integ.lease_token);

    await env.err("verify.register_gate", {
      id: "gate-bad-pin", goal_id: "gd", name: "Wrong Base", kind: "automated",
      spec: { delivery: { scope: "integration", repo_id: "local/demo", expected_base_sha: SHA_A } },
    }, "GATE_FAILED", "BASE_MISMATCH", integ.lease_token);

    const candA: CandidateManifest = { repo_id: "local/demo", base_sha: SHA_B, candidate_sha: SHA_A, artifact_digest: DIG_A, verifier_version: "tests-v1" };
    const candC: CandidateManifest = { repo_id: "local/demo", base_sha: SHA_B, candidate_sha: SHA_C, artifact_digest: DIG_C, verifier_version: "tests-v1" };

    const { fencingToken: fa } = await env.acquireAndClaim("task-a", undefined, 10_000, builderA.lease_token);
    await env.err("task.complete", { id: "task-a", fencing_token: fa }, "GATE_FAILED", "CANDIDATE_REQUIRED", builderA.lease_token);
    await env.err("task.complete", { id: "task-a", fencing_token: fa, candidate: { ...candA, integration_of: [{ task_id: "task-a", candidate_sha: SHA_A }] } }, "INVALID_ARGUMENT", undefined, builderA.lease_token);
    const doneA = await env.call<{ task: TaskRecord; candidate: CandidateManifest }>("task.complete", { id: "task-a", fencing_token: fa, candidate: candA }, builderA.lease_token);
    assert.deepEqual(doneA.candidate, candA);
    assert.deepEqual(doneA.task.candidate, candA);

    const { fencingToken: fc } = await env.acquireAndClaim("task-c", undefined, 10_000, builderC.lease_token);
    await env.call("task.complete", { id: "task-c", fencing_token: fc, candidate: candC }, builderC.lease_token);

    await expectErr(rec("gate-a", true, candA, builderA.lease_token), "GATE_FAILED", "SELF_REVIEW_FORBIDDEN");
    await rec("gate-a", true, candA);
    await rec("gate-c", true, candC);

    const evalA = await env.call<VerifierEvaluationRecord>("verify.evaluate", { goal_id: "gd", task_id: "task-a" }, reviewer.lease_token);
    assert.equal(evalA.passed, true);
    assert.deepEqual(evalA.candidate, candA);

    await env.call("goal.transition", { id: "gd", to_status: "verifying" }, integ.lease_token);
    const candM: CandidateManifest = {
      repo_id: "local/demo", base_sha: SHA_B, candidate_sha: SHA_M, artifact_digest: DIG_M, verifier_version: "tests-v1",
      integration_of: [{ task_id: "task-a", candidate_sha: SHA_A }, { task_id: "task-c", candidate_sha: SHA_C }],
    };

    await env.err("verify.evaluate", { goal_id: "gd", expected_base_sha: SHA_B, expected_subject_sha: SHA_M, candidate: candM, strict: false }, "GATE_FAILED", "INTEGRATION_GATE_REQUIRED", integ.lease_token);
    await env.call("verify.register_gate", { id: "gate-int", goal_id: "gd", name: "Integrated Tests", kind: "automated", required: true, require_independent_reviewer: true, spec: delivSpec("integration") }, integ.lease_token);
    await env.err("verify.evaluate", { goal_id: "gd", expected_base_sha: SHA_B, expected_subject_sha: SHA_M, candidate: candM }, "GATE_FAILED", "RESULT_MISSING", integ.lease_token);
    await env.err("goal.transition", { id: "gd", to_status: "completed" }, "GATE_FAILED", "DELIVERY_INPUT_REQUIRED", integ.lease_token);
    await env.err("verify.evaluate", { goal_id: "gd", expected_base_sha: SHA_B, expected_subject_sha: SHA_M, candidate: { ...candM, integration_of: [{ task_id: "task-a", candidate_sha: SHA_A }] } }, "GATE_FAILED", "INPUTS_MISMATCH", integ.lease_token);

    assert.equal((await rec("gate-int", false, candM)).result.passed, false);
    await env.err("goal.transition", { id: "gd", to_status: "completed", expected_base_sha: SHA_B, expected_subject_sha: SHA_M, candidate: candM }, "GATE_FAILED", "RESULT_FAILED", integ.lease_token);

    // Lower wall-clock negative result still overrides earlier positive via rowid DESC.
    env.setClock(600_000);
    await rec("gate-int", true, candM);
    env.setClock(400_000);
    await rec("gate-int", false, candM);
    await env.err("verify.evaluate", { goal_id: "gd", expected_base_sha: SHA_B, expected_subject_sha: SHA_M, candidate: candM }, "GATE_FAILED", "RESULT_FAILED", integ.lease_token);

    const candM2: CandidateManifest = { ...candM, candidate_sha: SHA_M2, artifact_digest: DIG_M2 };
    await rec("gate-int", true, candM2);
    await env.err("goal.transition", { id: "gd", to_status: "completed", expected_base_sha: SHA_B, expected_subject_sha: SHA_M, candidate: candM }, "GATE_FAILED", "SUBJECT_MISMATCH", integ.lease_token);

    const completed = await env.call<{ goal: GoalRecord; candidate: CandidateManifest }>("goal.transition", {
      id: "gd", to_status: "completed", expected_base_sha: SHA_B, expected_subject_sha: SHA_M2, candidate: candM2,
    }, integ.lease_token);
    assert.equal(completed.goal.status, "completed");
    assert.deepEqual(completed.candidate, candM2);
    assert.deepEqual(completed.goal.candidate, candM2);

    await env.err("task.add", { id: "t-late", goal_id: "gd", title: "Late" }, "CONFLICT", "GOAL_TERMINAL", integ.lease_token);
    await env.err("verify.register_gate", { id: "g-late", goal_id: "gd", name: "Late" }, "CONFLICT", "GOAL_TERMINAL", integ.lease_token);
    await expectErr(rec("gate-int", false, candM2), "CONFLICT", "GOAL_TERMINAL");
  } finally {
    env.router.dispose?.();
    await env.wal.close();
  }
});

test("v0.5 Sec 5.2/5.8/5.9: conservative debit without double-count, worktree_path, Schema v5 repair/refusal & UDS unterminated fragment", async () => {
  const dir = makeTempDir("ld-sec5-");
  try {
    const env = createWalEnv(100_000);
    try {
      await env.call("goal.create", { id: "g1", title: "Debit", status: "active" });
      await env.call("budget.configure", { goal_id: "g1", limit_units: 100 });
      await env.call("turn.begin", { id: "t-u", goal_id: "g1", agent_id: "w1" });
      await env.call("budget.admit", { goal_id: "g1", turn_id: "t-u", units: 40, reserve: true, effect_id: "r1" });
      await env.call("budget.admit", { goal_id: "g1", turn_id: "t-u", units: 30, reserve: true, effect_id: "r2" });
      await env.call("budget.spend", { goal_id: "g1", turn_id: "t-u", reservation_effect_id: "r1", effect_id: "sp1", units: 25 });

      await env.err("turn.settle", { turn_id: "t-u", effect_id: "s-bad", status: "outcome_unknown", worktree_path: "relative/path" }, "INVALID_ARGUMENT");
      const { turn: settled } = await env.call<{ turn: TurnRecord }>("turn.settle", {
        turn_id: "t-u", effect_id: "s-ok", status: "outcome_unknown", failure_class: "preserve_failed", worktree_path: "/abs/wt/run1",
      });
      assert.equal(settled.worktree_path, "/abs/wt/run1");

      // Unlinked prior spend + active hold on outcome_unknown credits prior spend without double-counting.
      await env.call("turn.begin", { id: "t-u2", goal_id: "g1", agent_id: "w1" });
      await env.call("budget.spend", { goal_id: "g1", turn_id: "t-u2", effect_id: "sp-unlinked", units: 15 });
      await env.call("budget.admit", { goal_id: "g1", turn_id: "t-u2", units: 25, reserve: true, effect_id: "r-after" });
      await env.call("turn.settle", { turn_id: "t-u2", effect_id: "s-u2", status: "outcome_unknown" });
      const b2 = await env.getBudget("g1");
      assert.equal(b2.spent_units, 55 + 25);
      assert.equal(b2.reserved_units, 0);
    } finally {
      await env.wal.close();
    }

    const db = new DatabaseSync(path.join(dir, "v4_repair.sqlite"));
    initSchema(db);
    db.prepare("INSERT INTO goals (id, title, status, created_at_ms, updated_at_ms) VALUES ('g1', 'G', 'active', 1, 1)").run();
    db.prepare("INSERT INTO tasks (id, goal_id, title, status, owner, last_owner, attempt_count, max_attempts, version, created_at_ms, updated_at_ms) VALUES ('t-exh', 'g1', 'Exh', 'pending', 'w-old', NULL, 3, 3, 2, 1, 1)").run();
    db.exec("PRAGMA user_version = 4;");
    migrateSchema(db);
    const repaired = db.prepare("SELECT status, owner, last_owner, last_owner_verified, version FROM tasks WHERE id = 't-exh'").get() as {
      status: string; owner: string | null; last_owner: string | null; last_owner_verified: number; version: number;
    };
    assert.deepEqual({ ...repaired }, { status: "failed", owner: null, last_owner: "w-old", last_owner_verified: 0, version: 3 });
    db.close();

    const foreignDb = new DatabaseSync(path.join(dir, "foreign.sqlite"));
    foreignDb.exec("CREATE TABLE unrelated_app (k TEXT PRIMARY KEY);");
    assert.throws(() => initSchema(foreignDb), /unrecognized non-empty database/i);
    assert.throws(() => migrateSchema(foreignDb), /unrecognized non-empty database/i);
    foreignDb.close();

    const fragSock = path.join(dir, "frag.sock");
    let dispatchCount = 0;
    const srv = new UdsServer({ socketPath: fragSock, dispatch: async () => { dispatchCount += 1; return { ok: true }; } });
    await srv.start();
    try {
      await sendUdsRaw(fragSock, JSON.stringify({ id: "unterm-1", method: "task.get", params: {} }));
      assert.equal(dispatchCount, 0);
    } finally {
      await srv.close();
    }
  } finally {
    cleanupTempDir(dir);
  }
});

test("v0.5 Gate 1 S2-1..S2-7 regressions: retroactive delivery, pending exits, lease fencing, digests, exhausted fatal, strict untrimmed inputs & reset_attempts scope", async () => {
  const env = createWalEnv(200_000);
  try {
    // S2-1: Retroactive delivery activation on completed legacy goal.
    await env.call("goal.create", { id: "g-leg", title: "Legacy", status: "active" });
    await env.call("task.add", { id: "t-leg", goal_id: "g-leg", title: "Claimed legacy" });
    await env.call("task.claim", { id: "t-leg", owner: "w1" });
    await env.call("verify.register_gate", { id: "gt-leg", goal_id: "g-leg", name: "Auto" });
    await env.call("verify.record_result", { gate_id: "gt-leg", passed: true });
    await env.call("goal.transition", { id: "g-leg", to_status: "verifying" });
    await env.call("goal.transition", { id: "g-leg", to_status: "completed" });
    const leafCand: CandidateManifest = { repo_id: "local/demo", base_sha: SHA_B, candidate_sha: SHA_A, artifact_digest: DIG_A, verifier_version: "v1" };
    await env.call("verify.register_gate", { id: "gt-opt", goal_id: "g-leg", name: "Opt", required: false, spec: { delivery: { scope: "integration", repo_id: "local/demo", expected_base_sha: SHA_B } } });
    await env.err("verify.register_gate", { id: "gt-late", goal_id: "g-leg", name: "Late", spec: { delivery: { scope: "integration", repo_id: "local/demo", expected_base_sha: SHA_B } } }, "CONFLICT", "GOAL_TERMINAL");
    await env.err("task.complete", { id: "t-leg", owner: "w1", candidate: leafCand }, "CONFLICT", "GOAL_TERMINAL");
    await env.err("verify.record_result", { gate_id: "gt-leg", passed: true, candidate: leafCand }, "CONFLICT", "GOAL_TERMINAL");

    // S2-2: Non-claimed pending/waiting exits close running turns and release holds.
    await env.call("goal.create", { id: "g2", title: "S2", status: "active" });
    await env.call("budget.configure", { goal_id: "g2", limit_units: 200 });
    for (const [tid, mode] of [["tp-wait", "wait"], ["tp-fail", "fail"], ["tp-hum", "hum"], ["tp-rq", "requeue"]] as const) {
      await env.call("task.add", { id: tid, goal_id: "g2", title: tid });
      if (mode === "requeue") await env.call("task.wait", { id: tid, status: "waiting_human" });
      await env.call("turn.begin", { id: `turn-${tid}`, goal_id: "g2", task_id: tid, agent_id: "w1" });
      await env.call("budget.admit", { goal_id: "g2", turn_id: `turn-${tid}`, units: 20, reserve: true, effect_id: `res-${tid}` });
      if (mode === "wait") await env.call("task.wait", { id: tid, status: "waiting_human" });
      else if (mode === "fail") await env.call("task.fail", { id: tid, failure_class: "fatal" });
      else if (mode === "requeue") await env.call("task.requeue", { id: tid });
      else {
        await env.call("verify.register_gate", { id: "gh-p", goal_id: "g2", name: "H", kind: "human", task_id: tid });
        await env.call("verify.decide_human", { gate_id: "gh-p", decision: "reject", actor: "admin-1", effect_id: "eff-hp" });
      }
      const st = env.wal.read((db) => db.prepare("SELECT status, settled_at_ms FROM turns WHERE id = ?").get(`turn-${tid}`) as { status: string; settled_at_ms: number | null });
      assert.equal(st.status, "failed");
      assert.ok(st.settled_at_ms !== null);
    }
    assert.equal((await env.getBudget("g2")).reserved_units, 0);

    // S2-3: Non-canonical lease_resource_key rejected across all task lease ops.
    await env.call("task.add", { id: "t-rk", goal_id: "g2", title: "RK" });
    for (const [m, p] of [
      ["task.claim", { id: "t-rk", owner: "w1", lease_resource_key: "task:other" }],
      ["task.complete", { id: "t-rk", owner: "w1", lease_resource_key: "task:other" }],
      ["task.fail", { id: "t-rk", owner: "w1", lease_resource_key: "task:other" }],
      ["task.wait", { id: "t-rk", status: "waiting_human", lease_resource_key: "task:other" }],
      ["task.requeue", { id: "t-rk", lease_resource_key: "task:other" }],
      ["task.supersede", { id: "t-rk", title: "X", lease_resource_key: "task:other" }],
    ] as const) await env.err(m, p, "INVALID_ARGUMENT");

    // S2-4 & S2-5: Fenced claim, expired/missing lease row, legacy 'active' turn, and digest bindings.
    await env.call("task.add", { id: "t-fence", goal_id: "g2", title: "Fenced", max_attempts: 1 });
    await env.err("task.claim", { id: "t-fence", owner: "w1", fencing_token: 7 }, "LEASE_EXPIRED", "LEASE_NOT_CURRENT");
    await env.acquireAndClaim("t-fence", "w1", 1_000);
    await env.call("turn.begin", { id: "turn-f1", goal_id: "g2", task_id: "t-fence", agent_id: "w1", fencing_token: 1, effect_id: "eff-tb-f" });
    await env.err("turn.begin", { id: "turn-f1", goal_id: "g2", task_id: "t-fence", agent_id: "w1", fencing_token: 2, effect_id: "eff-tb-f" }, "CONFLICT", "EFFECT_ID_REUSED");
    await env.call("budget.admit", { goal_id: "g2", turn_id: "turn-f1", units: 10, reserve: true, fencing_token: 1, effect_id: "eff-ba-f" });
    await env.err("budget.admit", { goal_id: "g2", turn_id: "turn-f1", units: 10, reserve: true, fencing_token: 2, effect_id: "eff-ba-f" }, "CONFLICT", "EFFECT_ID_REUSED");
    assert.equal((await env.call<{ replayed: boolean }>("budget.admit", { goal_id: "g2", turn_id: "turn-f1", units: 10, reserve: true, fencing_token: 1, effect_id: "eff-ba-f", if_ledger_seq: 0 })).replayed, true);

    env.advanceClock(2_000);
    await env.err("turn.begin", { id: "turn-f2", goal_id: "g2", task_id: "t-fence", agent_id: "w1" }, "LEASE_EXPIRED", "LEASE_NOT_CURRENT");
    await env.err("budget.admit", { goal_id: "g2", turn_id: "turn-f1", units: 5, reserve: true, effect_id: "eff-ba-exp" }, "LEASE_EXPIRED", "LEASE_NOT_CURRENT");
    await env.wal.enqueueWrite((db) => { db.prepare("DELETE FROM leases WHERE resource_key = 'task:t-fence'").run(); });
    await env.err("turn.begin", { id: "turn-f3", goal_id: "g2", task_id: "t-fence", agent_id: "w1" }, "LEASE_EXPIRED", "LEASE_NOT_CURRENT");
    await env.err("budget.admit", { goal_id: "g2", turn_id: "turn-f1", units: 5, reserve: true, effect_id: "eff-ba-miss" }, "LEASE_EXPIRED", "LEASE_NOT_CURRENT");
    await env.err("task.complete", { id: "t-fence", owner: "w1", fencing_token: 1 }, "LEASE_EXPIRED", "LEASE_NOT_CURRENT");

    await env.wal.enqueueWrite((db) => { db.prepare("INSERT INTO turns (id, goal_id, agent_id, status, started_at_ms) VALUES ('turn-act', 'g2', 'w1', 'active', 1)").run(); });
    await env.err("budget.admit", { goal_id: "g2", turn_id: "turn-act", units: 5, reserve: true, effect_id: "eff-ba-act" }, "CONFLICT", "TURN_NOT_RUNNING");

    await env.call("verify.register_gate", { id: "gt-id", goal_id: "g2", name: "ID" });
    await env.call("verify.record_result", { id: "vr-1", gate_id: "gt-id", passed: true, effect_id: "eff-vr-id" });
    await env.err("verify.record_result", { id: "vr-2", gate_id: "gt-id", passed: true, effect_id: "eff-vr-id" }, "CONFLICT", "EFFECT_ID_REUSED");

    await env.call("task.add", { id: "t-exfat", goal_id: "g2", title: "Exhausted fatal", max_attempts: 1 });
    await env.call("task.claim", { id: "t-exfat", owner: "w1" });
    await env.call("task.fail", { id: "t-exfat", owner: "w1", failure_class: "fatal" });
    await env.err("task.requeue", { id: "t-exfat" }, "CONFLICT", "ATTEMPTS_EXHAUSTED");
  } finally {
    await env.wal.close();
  }

  // S2-7 & worker reset_attempts=true under enforce mode.
  const eEnv = createWalEnv(300_000, 0, { adminToken: ADMIN_TOKEN });
  try {
    const w = await eEnv.mint("worker-1", ["worker"]);
    const rev = await eEnv.mint("reviewer-1", ["reviewer"]);
    const integ = await eEnv.mint("integrator-1", ["integrator"]);
    await eEnv.call("goal.create", { id: "ge", title: "E", status: "active" }, integ.lease_token);
    await eEnv.call("task.add", { id: "te1", goal_id: "ge", title: "T1", max_attempts: 1 }, integ.lease_token);
    await eEnv.err("verify.register_gate", { id: "g-bad", goal_id: "ge", name: "Bad", repo_id: "local/demo" }, "INVALID_ARGUMENT", undefined, integ.lease_token);
    await eEnv.call("verify.register_gate", {
      id: "g-t1", goal_id: "ge", task_id: "te1", name: "T1", required: true,
      spec: { delivery: { scope: "task", repo_id: "local/demo", expected_base_sha: SHA_B, verifier_version: "v1" } },
    }, integ.lease_token);
    await eEnv.call("verify.register_gate", { id: "g-hum", goal_id: "ge", name: "Hum", kind: "human" }, integ.lease_token);

    const { fencingToken: ft } = await eEnv.acquireAndClaim("te1", undefined, 10_000, w.lease_token);
    await eEnv.err("task.requeue", { id: "te1", reset_attempts: true, fencing_token: ft }, "PERMISSION_DENIED", "SCOPE_REQUIRED", w.lease_token);
    const c1: CandidateManifest = { repo_id: "local/demo", base_sha: SHA_B, candidate_sha: SHA_A, artifact_digest: DIG_A, verifier_version: "v1" };
    await eEnv.call("task.complete", { id: "te1", fencing_token: ft, candidate: c1 }, w.lease_token);

    await eEnv.err("verify.record_result", { gate_id: "g-t1", passed: true, subject_sha: ` ${SHA_A} `, candidate: c1, artifact_refs: [`artifact://sha256/${DIG_A}`] }, "GATE_FAILED", "SUBJECT_MISMATCH", rev.lease_token);
    await eEnv.err("verify.record_result", { gate_id: "g-t1", passed: true, actor: " reviewer-1 ", subject_sha: SHA_A, candidate: c1, artifact_refs: [`artifact://sha256/${DIG_A}`] }, "PERMISSION_DENIED", "PRINCIPAL_MISMATCH", rev.lease_token);
    await eEnv.err("verify.decide_human", { gate_id: "g-hum", decision: "approve", actor: ` ${BOOTSTRAP_PRINCIPAL} `, effect_id: "e-pad-hum" }, "PERMISSION_DENIED", "PRINCIPAL_MISMATCH", ADMIN_TOKEN);
    const cm: CandidateManifest = { ...c1, candidate_sha: SHA_M, artifact_digest: DIG_M, integration_of: [{ task_id: "te1", candidate_sha: SHA_A }] };
    await eEnv.err("verify.evaluate", { goal_id: "ge", expected_base_sha: ` ${SHA_B} `, expected_subject_sha: SHA_M, candidate: cm }, "INVALID_ARGUMENT", undefined, integ.lease_token);
    await eEnv.call("goal.transition", { id: "ge", to_status: "verifying" }, integ.lease_token);
    await eEnv.err("goal.transition", { id: "ge", to_status: "completed", expected_base_sha: SHA_B, expected_subject_sha: ` ${SHA_M} `, candidate: cm }, "INVALID_ARGUMENT", undefined, integ.lease_token);
  } finally {
    eEnv.router.dispose?.();
    await eEnv.wal.close();
  }
});
