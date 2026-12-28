import assert from "node:assert/strict";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";

import {
  LedgerWatchHub,
  LoopdError,
  createPrimitivesRouter,
  isRunawayTriggered,
  parseRunawayState,
  type GoalRecord,
  type RunawaySignal,
  type TaskRecord,
  type VerifierEvaluationRecord,
  type VerifierResultRecord,
} from "../src/primitives/index.ts";
import { daemonUsage, parseDaemonArgs, startDaemon } from "../src/server/daemon.ts";
import {
  NdjsonLineParser,
  UdsServer,
  callUdsRpc,
  encodeMessage,
  parseRpcResponse,
} from "../src/server/index.ts";
import {
  SCHEMA_VERSION,
  WalEngine,
  initSchema,
  migrateSchema,
} from "../src/storage/index.ts";

function makeTempDir(prefix = "ld-v05-"): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

function createWalEnv(initialTimeMs = 100_000, flushDelayMs = 0) {
  const wal = new WalEngine(":memory:", { flushDelayMs, maxBatchSize: 64 });
  let now = initialTimeMs;
  const clock = () => now;
  const advanceClock = (ms: number) => { now += ms; };
  const setClock = (ms: number) => { now = ms; };
  const router = createPrimitivesRouter(wal, clock);
  return { wal, router, clock, advanceClock, setClock };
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

test("v0.5 P1-01: lease.acquire overwriting expired lease runs same atomic reclamation as sweep_expired", async () => {
  const { wal, router, advanceClock } = createWalEnv(10_000);
  try {
    await router.dispatch("goal.create", {
      id: "g1", title: "P1-01 Goal", status: "active", max_no_progress_turns: 2,
    });
    await router.dispatch("budget.configure", { goal_id: "g1", limit_units: 100 });
    await router.dispatch("task.add", { id: "t-once", goal_id: "g1", title: "Max 1 Attempt", max_attempts: 1 });

    // Worker A acquires lease, claims task, starts turn, reserves budget, then crashes until expiry.
    const l1 = (await router.dispatch("lease.acquire", { resource_key: "task:t-once", owner: "worker-a", ttl_ms: 1_000 })) as {
      lease: { fencing_token: number };
    };
    assert.equal(l1.lease.fencing_token, 1);
    await router.dispatch("task.claim", { id: "t-once", owner: "worker-a", fencing_token: 1 });
    await router.dispatch("turn.begin", { id: "turn-a", goal_id: "g1", task_id: "t-once", agent_id: "worker-a" });
    await router.dispatch("budget.admit", {
      goal_id: "g1", turn_id: "turn-a", units: 40, reserve: true, effect_id: "res-a",
    });

    advanceClock(2_000);

    // Worker B acquires lease BEFORE lease.sweep_expired runs!
    const l2 = (await router.dispatch("lease.acquire", { resource_key: "task:t-once", owner: "worker-b", ttl_ms: 1_000 })) as {
      lease: { fencing_token: number };
    };
    assert.equal(l2.lease.fencing_token, 2);

    // Reclamation MUST already have orphaned turn-a, released res-a, incremented breaker streak, and failed exhausted t-once!
    const taskAfter = (await router.dispatch("task.get", { id: "t-once" })) as { task: TaskRecord };
    assert.equal(taskAfter.task.status, "failed");
    assert.equal(taskAfter.task.owner, null);
    assert.equal(taskAfter.task.lease_fencing_token, null);
    assert.equal(taskAfter.task.last_failure_class, "outcome_unknown");

    const turnRow = wal.read((db) =>
      db.prepare("SELECT status, failure_class, progress_made, settled_at_ms FROM turns WHERE id = 'turn-a'").get() as {
        status: string; failure_class: string; progress_made: number; settled_at_ms: number | null;
      },
    );
    assert.equal(turnRow.status, "outcome_unknown");
    assert.equal(turnRow.failure_class, "outcome_unknown");
    assert.equal(turnRow.progress_made, 0);
    assert.ok(turnRow.settled_at_ms !== null);

    const budgetAfter = (await router.dispatch("budget.status", { goal_id: "g1" })) as {
      budget: { reserved_units: number; remaining_units: number };
    };
    assert.equal(budgetAfter.budget.reserved_units, 0);
    assert.equal(budgetAfter.budget.remaining_units, 100);

    const goalAfter = (await router.dispatch("goal.get", { id: "g1" })) as { goal: GoalRecord };
    assert.equal(goalAfter.goal.no_progress_streak, 1);

    // Worker B's claim fails with CONFLICT (exhausted/failed) and releasing lease leaves clean state.
    await expectErr(
      router.dispatch("task.claim", { id: "t-once", owner: "worker-b", fencing_token: 2 }),
      "CONFLICT",
    );
    await router.dispatch("lease.release", { resource_key: "task:t-once", owner: "worker-b", fencing_token: 2 });
  } finally {
    await wal.close();
  }
});

test("v0.5 P1-02 & P2-02: task exit claimed closes running turns & reservations; failed clears lease/owner while preserving SELF_REVIEW_FORBIDDEN", async () => {
  const { wal, router } = createWalEnv(20_000);
  try {
    await router.dispatch("goal.create", { id: "g1", title: "P1-02 P2-02 Goal", status: "active" });
    await router.dispatch("budget.configure", { goal_id: "g1", limit_units: 200 });

    // 1. task.wait from claimed closes running turn as handover and releases active reservation
    await router.dispatch("task.add", { id: "t-wait", goal_id: "g1", title: "Wait task" });
    await router.dispatch("lease.acquire", { resource_key: "task:t-wait", owner: "w1", ttl_ms: 10_000 });
    await router.dispatch("task.claim", { id: "t-wait", owner: "w1", fencing_token: 1 });
    await router.dispatch("turn.begin", { id: "turn-wait", goal_id: "g1", task_id: "t-wait", agent_id: "w1" });
    await router.dispatch("budget.admit", { goal_id: "g1", turn_id: "turn-wait", units: 30, reserve: true, effect_id: "res-wait" });

    await router.dispatch("task.wait", {
      id: "t-wait", status: "waiting_human", wait_spec: { reason: "review" }, owner: "w1", fencing_token: 1,
    });
    const waitTurn = wal.read((db) =>
      db.prepare("SELECT status, settled_at_ms FROM turns WHERE id = 'turn-wait'").get() as { status: string; settled_at_ms: number | null },
    );
    assert.equal(waitTurn.status, "handover");
    assert.ok(waitTurn.settled_at_ms !== null);
    assert.equal(((await router.dispatch("budget.status", { goal_id: "g1" })) as { budget: { reserved_units: number } }).budget.reserved_units, 0);

    // 2. task.requeue from claimed closes running turn and releases reservation
    await router.dispatch("task.add", { id: "t-rq", goal_id: "g1", title: "Requeue task", max_attempts: 3 });
    await router.dispatch("lease.acquire", { resource_key: "task:t-rq", owner: "w2", ttl_ms: 10_000 });
    await router.dispatch("task.claim", { id: "t-rq", owner: "w2", fencing_token: 1 });
    await router.dispatch("turn.begin", { id: "turn-rq", goal_id: "g1", task_id: "t-rq", agent_id: "w2" });
    await router.dispatch("budget.admit", { goal_id: "g1", turn_id: "turn-rq", units: 25, reserve: true, effect_id: "res-rq" });

    await router.dispatch("task.requeue", { id: "t-rq", owner: "w2", fencing_token: 1 });
    const rqTurn = wal.read((db) =>
      db.prepare("SELECT status, settled_at_ms FROM turns WHERE id = 'turn-rq'").get() as { status: string; settled_at_ms: number | null },
    );
    assert.equal(rqTurn.status, "outcome_unknown");
    assert.ok(rqTurn.settled_at_ms !== null);
    assert.equal(((await router.dispatch("budget.status", { goal_id: "g1" })) as { budget: { reserved_units: number } }).budget.reserved_units, 0);

    // 3. P2-02: terminal task.fail clears owner & lease_fencing_token & releases lease, closes running turn/reservations,
    //    allows task.supersede WITHOUT stale fencing failure, AND still enforces SELF_REVIEW_FORBIDDEN for historical author!
    await router.dispatch("task.add", { id: "t-fail", goal_id: "g1", title: "Fail then supersede", max_attempts: 1 });
    await router.dispatch("verify.register_gate", {
      id: "gate-fail", goal_id: "g1", name: "Postmortem review", kind: "automated", task_id: "t-fail",
      require_independent_reviewer: true,
    });
    await router.dispatch("lease.acquire", { resource_key: "task:t-fail", owner: "author-alice", ttl_ms: 10_000 });
    await router.dispatch("task.claim", { id: "t-fail", owner: "author-alice", fencing_token: 1 });
    await router.dispatch("turn.begin", { id: "turn-fail", goal_id: "g1", task_id: "t-fail", agent_id: "author-alice" });
    await router.dispatch("budget.admit", { goal_id: "g1", turn_id: "turn-fail", units: 50, reserve: true, effect_id: "res-fail" });

    const failed = (await router.dispatch("task.fail", {
      id: "t-fail", owner: "author-alice", fencing_token: 1, failure_class: "fatal", reason: "boom",
    })) as { task: TaskRecord };
    assert.equal(failed.task.status, "failed");
    assert.equal(failed.task.owner, null);
    assert.equal(failed.task.lease_fencing_token, null);

    // Running turn & reservation closed atomically
    const failTurn = wal.read((db) =>
      db.prepare("SELECT status, settled_at_ms FROM turns WHERE id = 'turn-fail'").get() as { status: string; settled_at_ms: number | null },
    );
    assert.equal(failTurn.status, "failed");
    assert.ok(failTurn.settled_at_ms !== null);
    assert.equal(((await router.dispatch("budget.status", { goal_id: "g1" })) as { budget: { reserved_units: number } }).budget.reserved_units, 0);

    // SELF_REVIEW_FORBIDDEN STILL blocks historical author even though tasks.owner is now NULL!
    const selfErr = await expectErr(
      router.dispatch("verify.record_result", { gate_id: "gate-fail", passed: true, actor: "author-alice" }),
      "CONFLICT",
    );
    assert.ok(selfErr.message.includes("SELF_REVIEW_FORBIDDEN"));

    // Historical author ALSO enforced even if task never had a turn (via task.claimed/task.failed ledger)!
    await router.dispatch("task.add", { id: "t-noturn", goal_id: "g1", title: "No-turn fail" });
    await router.dispatch("verify.register_gate", {
      id: "gate-noturn", goal_id: "g1", name: "Review no-turn", kind: "automated", task_id: "t-noturn",
      require_independent_reviewer: true,
    });
    await router.dispatch("task.claim", { id: "t-noturn", owner: "author-bob" });
    await router.dispatch("task.fail", { id: "t-noturn", owner: "author-bob", failure_class: "fatal" });
    const selfErrBob = await expectErr(
      router.dispatch("verify.record_result", { gate_id: "gate-noturn", passed: true, actor: "author-bob" }),
      "CONFLICT",
    );
    assert.ok(selfErrBob.message.includes("SELF_REVIEW_FORBIDDEN"));

    // Superseding failed task now succeeds cleanly without stale fencing token failure!
    const sup = (await router.dispatch("task.supersede", {
      id: "t-fail", new_task_id: "t-fail-v2", title: "Fixed version",
    })) as { superseded: TaskRecord; replacement: TaskRecord };
    assert.equal(sup.superseded.status, "superseded");
    assert.equal(sup.replacement.id, "t-fail-v2");
  } finally {
    await wal.close();
  }
});

test("v0.5 P1-03: task.requeue refuses creating zombie pending task when nextAttempt >= max_attempts", async () => {
  const { wal, router } = createWalEnv(30_000);
  try {
    await router.dispatch("goal.create", { id: "g1", title: "P1-03 Goal", status: "active" });
    await router.dispatch("task.add", { id: "t1", goal_id: "g1", title: "Single attempt", max_attempts: 1 });
    await router.dispatch("task.claim", { id: "t1", owner: "w1" });

    // Plain requeue (handover=false, reset_attempts=false, force=false) would leave pending(1/1) -> MUST REJECT!
    const err = await expectErr(
      router.dispatch("task.requeue", { id: "t1", owner: "w1" }),
      "CONFLICT",
    );
    assert.equal(err.details?.["next_attempt_count"], 1);
    assert.equal(err.details?.["max_attempts"], 1);

    // Task remains claimed; handover=true decrements attempt_count to 0 and succeeds!
    const afterReject = (await router.dispatch("task.get", { id: "t1" })) as { task: TaskRecord };
    assert.equal(afterReject.task.status, "claimed");

    const hand = (await router.dispatch("task.requeue", { id: "t1", owner: "w1", handover: true })) as { task: TaskRecord };
    assert.equal(hand.task.status, "pending");
    assert.equal(hand.task.attempt_count, 0);
  } finally {
    await wal.close();
  }
});

test("v0.5 P1-04 & P2-03: dynamic blocks guard, version bump, complete dep recheck, and superseded dep rejection", async () => {
  const { wal, router } = createWalEnv(40_000);
  try {
    await router.dispatch("goal.create", { id: "g1", title: "P1-04 P2-03 Goal", status: "active" });
    await router.dispatch("task.add", { id: "t-pend", goal_id: "g1", title: "Pending target" });
    await router.dispatch("task.add", { id: "t-claimed", goal_id: "g1", title: "Claimed target" });
    await router.dispatch("task.claim", { id: "t-claimed", owner: "w1" });

    // P1-04: Disallow blocks on non-pending (claimed) task
    await expectErr(
      router.dispatch("task.add", { id: "t-blk-bad", goal_id: "g1", title: "Late blocker", blocks: ["t-claimed"] }),
      "CONFLICT",
    );

    // P1-04: blocks on pending task succeeds AND increments target task version (1 -> 2)
    const before = (await router.dispatch("task.get", { id: "t-pend" })) as { task: TaskRecord };
    assert.equal(before.task.version, 1);
    await router.dispatch("task.add", { id: "t-blocker", goal_id: "g1", title: "Blocker", blocks: ["t-pend"] });
    const after = (await router.dispatch("task.get", { id: "t-pend" })) as { task: TaskRecord };
    assert.equal(after.task.version, 2);
    assert.deepEqual(after.task.depends_on, ["t-blocker"]);

    // Stale expected_version=1 on t-pend now fails CAS!
    await expectErr(
      router.dispatch("task.claim", { id: "t-pend", owner: "w1", expected_version: 1 }),
      "CONFLICT",
    );

    // P1-04: task.complete re-verifies dependencies for CLAIMED tasks too (even if dep existed in DB)
    await router.dispatch("task.add", { id: "t-unmet", goal_id: "g1", title: "Unmet upstream" });
    await wal.enqueueWrite((db) => {
      db.prepare("INSERT INTO task_deps (task_id, depends_on_id) VALUES ('t-claimed', 't-unmet')").run();
    });
    const compErr = await expectErr(
      router.dispatch("task.complete", { id: "t-claimed", owner: "w1" }),
      "CONFLICT",
    );
    assert.deepEqual(compErr.details?.["incomplete_depends_on"], ["t-unmet"]);

    // P2-03: Reject depends_on pointing to a superseded task (and surface superseded_by)
    await router.dispatch("task.add", { id: "t-old", goal_id: "g1", title: "Old task" });
    await router.dispatch("task.supersede", { id: "t-old", new_task_id: "t-new", title: "New task" });
    const supDepErr = await expectErr(
      router.dispatch("task.add", { id: "t-child", goal_id: "g1", title: "Child of old", depends_on: ["t-old"] }),
      "CONFLICT",
    );
    assert.equal(supDepErr.details?.["superseded_by"], "t-new");
  } finally {
    await wal.close();
  }
});

test("v0.5 P1-05 & P2-04: goal runnable boundary in write tx & verify.decide_human unified with GOAL_TRANSITIONS", async () => {
  const { wal, router } = createWalEnv(50_000);
  try {
    await router.dispatch("goal.create", { id: "g1", title: "P1-05 Goal", status: "active" });
    await router.dispatch("task.add", { id: "t1", goal_id: "g1", title: "Work 1" });
    await router.dispatch("task.add", { id: "t2", goal_id: "g1", title: "Work 2" });
    await router.dispatch("verify.register_gate", { id: "gh1", goal_id: "g1", name: "Human", kind: "human" });

    // Claim t1 while active, start a turn, then pause goal
    await router.dispatch("task.claim", { id: "t1", owner: "w1" });
    await router.dispatch("turn.begin", { id: "turn-1", goal_id: "g1", task_id: "t1", agent_id: "w1" });
    await router.dispatch("goal.transition", { id: "g1", to_status: "paused" });

    // While paused: ready_only & board.snapshot ready_ids are empty, task.claim & turn.begin rejected!
    const readyPaused = (await router.dispatch("task.list", { goal_id: "g1", ready_only: true })) as { tasks: TaskRecord[] };
    assert.deepEqual(readyPaused.tasks, []);
    const snapPaused = (await router.dispatch("board.snapshot", { goal_id: "g1" })) as { tasks: { ready_ids: string[] } };
    assert.deepEqual(snapPaused.tasks.ready_ids, []);

    await expectErr(router.dispatch("task.claim", { id: "t2", owner: "w2" }), "CONFLICT");
    await expectErr(router.dispatch("turn.begin", { id: "turn-2", goal_id: "g1", task_id: "t1", agent_id: "w1" }), "CONFLICT");

    // In-flight work can STILL settle and complete safely while goal is paused!
    await router.dispatch("turn.settle", { turn_id: "turn-1", effect_id: "eff-settle-paused", status: "completed" });
    const compPaused = (await router.dispatch("task.complete", { id: "t1", owner: "w1" })) as { task: TaskRecord };
    assert.equal(compPaused.task.status, "completed");

    // P2-04: verify.decide_human(reject) MUST reject paused -> failed with CONFLICT (unified with GOAL_TRANSITIONS!)
    await expectErr(
      router.dispatch("verify.decide_human", {
        gate_id: "gh1", decision: "reject", actor: "human-ops", effect_id: "eff-rej-paused",
      }),
      "CONFLICT",
    );
    const goalStillPaused = (await router.dispatch("goal.get", { id: "g1" })) as { goal: GoalRecord };
    assert.equal(goalStillPaused.goal.status, "paused");

    // Resuming to waiting_human -> reject IS legal under GOAL_TRANSITIONS -> transitions to failed!
    await router.dispatch("goal.transition", { id: "g1", to_status: "waiting_human" });
    const rejected = (await router.dispatch("verify.decide_human", {
      gate_id: "gh1", decision: "reject", actor: "human-ops", effect_id: "eff-rej-waiting",
    })) as { goal: GoalRecord };
    assert.equal(rejected.goal.status, "failed");

    // Terminal failed goal blocks new task.claim & turn.begin
    await expectErr(router.dispatch("task.claim", { id: "t2", owner: "w2" }), "CONFLICT");
    await expectErr(router.dispatch("turn.begin", { id: "turn-3", goal_id: "g1", agent_id: "w2" }), "CONFLICT");
  } finally {
    await wal.close();
  }
});

test("v0.5 P2-01: late budget.admit(reserve:true) on settled turn is rejected while exact replay succeeds", async () => {
  const { wal, router } = createWalEnv(60_000);
  try {
    await router.dispatch("goal.create", { id: "g1", title: "P2-01 Goal", status: "active" });
    await router.dispatch("goal.create", { id: "g2", title: "Other Goal", status: "active" });
    await router.dispatch("budget.configure", { goal_id: "g1", limit_units: 100 });
    await router.dispatch("budget.configure", { goal_id: "g2", limit_units: 100 });

    await router.dispatch("turn.begin", { id: "turn-1", goal_id: "g1", agent_id: "w1" });
    const first = (await router.dispatch("budget.admit", {
      goal_id: "g1", turn_id: "turn-1", units: 20, reserve: true, effect_id: "res-before-settle",
    })) as { replayed: boolean };
    assert.equal(first.replayed, false);

    // Cross-goal turn_id rejected
    await expectErr(
      router.dispatch("budget.admit", {
        goal_id: "g2", turn_id: "turn-1", units: 10, reserve: true, effect_id: "res-wrong-goal",
      }),
      "INVALID_ARGUMENT",
    );

    // Settle turn -> releases res-before-settle
    await router.dispatch("turn.settle", { turn_id: "turn-1", effect_id: "eff-s1", status: "failed" });

    // Brand-new late reservation on settled turn MUST fail with CONFLICT
    await expectErr(
      router.dispatch("budget.admit", {
        goal_id: "g1", turn_id: "turn-1", units: 15, reserve: true, effect_id: "res-late-after-settle",
      }),
      "CONFLICT",
    );
    assert.equal(((await router.dispatch("budget.status", { goal_id: "g1" })) as { budget: { reserved_units: number } }).budget.reserved_units, 0);

    // Exact idempotent replay of the pre-settle reservation MUST STILL SUCCEED!
    const replay = (await router.dispatch("budget.admit", {
      goal_id: "g1", turn_id: "turn-1", units: 20, reserve: true, effect_id: "res-before-settle",
    })) as { replayed: boolean };
    assert.equal(replay.replayed, true);
  } finally {
    await wal.close();
  }
});

test("v0.5 P3-03 & P2-06: verify latest uses monotonic rowid DESC; runaway separates historical alert from active stall", async () => {
  const { wal, router, setClock } = createWalEnv(100_000);
  try {
    await router.dispatch("goal.create", { id: "g1", title: "Clock & Runaway", status: "active", max_no_progress_turns: 2 });
    await router.dispatch("verify.register_gate", { id: "gate-1", goal_id: "g1", name: "CI", required: true });

    // P3-03: Wall-clock jumps BACKWARD (100_000 -> 90_000): newer insertion MUST still win as latest!
    setClock(100_000);
    await router.dispatch("verify.record_result", { gate_id: "gate-1", passed: false, subject_sha: "sha-bad" });
    setClock(90_000);
    await router.dispatch("verify.record_result", { gate_id: "gate-1", passed: true, subject_sha: "sha-good" });

    const ev = (await router.dispatch("verify.evaluate", { goal_id: "g1", expected_subject_sha: "sha-good" })) as VerifierEvaluationRecord;
    assert.equal(ev.passed, true);
    assert.equal(ev.gates[0]!.latest_subject_sha, "sha-good");

    const listed = (await router.dispatch("verify.list_results", { goal_id: "g1" })) as { results: VerifierResultRecord[] };
    assert.equal(listed.results[0]!.subject_sha, "sha-good");
    assert.equal(listed.results[1]!.subject_sha, "sha-bad");

    // P2-06 Part 1: Repeated action with advancing cursor (paginated read_chunk) NEVER false-triggers!
    await router.dispatch("turn.begin", { id: "t-page", goal_id: "g1", agent_id: "w1" });
    for (let cursor = 1; cursor <= 5; cursor++) {
      const r = (await router.dispatch("turn.record_event", {
        turn_id: "t-page", kind: "step", progress_probe: { action_key: "read_chunk", cursor, state_changed: true },
      })) as { runaway_signal: RunawaySignal };
      assert.equal(r.runaway_signal.triggered, false, `paginated read_chunk cursor=${cursor} false-triggered`);
    }
    const sPage = (await router.dispatch("turn.settle", {
      turn_id: "t-page", effect_id: "eff-page", status: "completed",
    })) as { turn: { progress_made: boolean } };
    assert.equal(sPage.turn.progress_made, true);

    // P2-06 Part 2: Historical trigger cleared from active_stall when genuine progress follows!
    await router.dispatch("turn.begin", { id: "t-recover", goal_id: "g1", agent_id: "w1" });
    await router.dispatch("turn.record_event", { turn_id: "t-recover", kind: "step", progress_probe: { action_key: "retry_cmd" } });
    await router.dispatch("turn.record_event", { turn_id: "t-recover", kind: "step", progress_probe: { action_key: "retry_cmd" } });
    const trig = (await router.dispatch("turn.record_event", {
      turn_id: "t-recover", kind: "step", progress_probe: { action_key: "retry_cmd" },
    })) as { runaway_signal: RunawaySignal };
    assert.equal(trig.runaway_signal.triggered, true);

    // Now make real progress on a different step -> clears active_stall while keeping historical triggered=true!
    const nextStep = (await router.dispatch("turn.record_event", {
      turn_id: "t-recover", kind: "step", progress_probe: { action_key: "apply_patch", state_changed: true },
    })) as { runaway_signal: RunawaySignal };
    assert.equal(nextStep.runaway_signal.triggered, false);

    const rawState = wal.read((db) =>
      (db.prepare("SELECT runaway_state_json FROM turns WHERE id = 't-recover'").get() as { runaway_state_json: string }).runaway_state_json,
    );
    const parsed = parseRunawayState(rawState);
    assert.equal(parsed.triggered, true, "historical diagnostic alert should remain true");
    assert.equal(parsed.active_stall, false, "active_stall should be cleared by real progress");
    assert.equal(isRunawayTriggered(rawState), false);

    const sRec = (await router.dispatch("turn.settle", {
      turn_id: "t-recover", effect_id: "eff-rec", status: "completed",
    })) as { turn: { progress_made: boolean } };
    assert.equal(sRec.turn.progress_made, true);
  } finally {
    await wal.close();
  }
});

test("v0.5 Storage, UDS & Watch hardening: allowHalfOpen, async write guard, outer rollback poison, user_version, --sync full, watch errors, sweep stats", async () => {
  const dir = makeTempDir();
  try {
    // 1. Schema PRAGMA user_version tracking, atomic rollback on mid-migration failure, and forward-version refusal
    const dbRollback = new DatabaseSync(path.join(dir, "mig_fail.sqlite"));
    // Seed a legacy goals table + incompatible auth_leases table missing (status, expires_at_ms) so V4 index fails AFTER earlier DDL!
    dbRollback.exec("CREATE TABLE goals (id TEXT PRIMARY KEY, title TEXT NOT NULL, spec_json TEXT NOT NULL DEFAULT '{}', status TEXT NOT NULL DEFAULT 'draft', version INTEGER NOT NULL DEFAULT 1, created_at_ms INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL);");
    dbRollback.exec("CREATE TABLE auth_leases (principal TEXT PRIMARY KEY);");
    assert.throws(() => migrateSchema(dbRollback), /no such (table|column)/i);
    // Entire migration MUST have rolled back: budget_reservations/board_members not created, goals not altered, user_version still 0!
    assert.equal(dbRollback.prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'budget_reservations'").get(), undefined);
    assert.equal(dbRollback.prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'board_members'").get(), undefined);
    const goalColsAfterFail = (dbRollback.prepare("PRAGMA table_info(goals)").all() as Array<{ name: string }>).map((r) => r.name);
    assert.equal(goalColsAfterFail.includes("wait_spec_json"), false);
    assert.equal((dbRollback.prepare("PRAGMA user_version;").get() as { user_version: number }).user_version, 0);
    dbRollback.close();

    const dbMig = new DatabaseSync(path.join(dir, "mig.sqlite"));
    initSchema(dbMig);
    const uv = dbMig.prepare("PRAGMA user_version;").get() as { user_version: number };
    assert.equal(uv.user_version, SCHEMA_VERSION);
    dbMig.exec(`PRAGMA user_version = ${SCHEMA_VERSION + 1};`);
    assert.throws(() => initSchema(dbMig), /Unsupported database schema user_version/);
    assert.throws(() => migrateSchema(dbMig), /Unsupported database schema user_version/);
    dbMig.close();

    // 2. WalEngine --sync full sets PRAGMA synchronous = FULL (2), rejects invalid sync mode
    const fullWal = new WalEngine(path.join(dir, "full.sqlite"), { synchronous: "full", flushDelayMs: 0 });
    try {
      assert.equal(fullWal.stats().synchronous, "FULL");
      const rawSync = fullWal.read((db) => db.prepare("PRAGMA synchronous;").get() as { synchronous: number });
      assert.equal(typeof rawSync.synchronous, "number");
    } finally {
      await fullWal.close();
    }
    assert.throws(() => new WalEngine(":memory:", { synchronous: "off" as "normal" }), /Invalid WalEngine synchronous mode/);
    assert.equal(parseDaemonArgs(["--sync", "full"], {}).syncMode, "full");
    assert.equal(parseDaemonArgs([], { LOOPD_SYNC: "full" }).syncMode, "full");
    assert.equal(parseDaemonArgs([], {}).syncMode, "normal");
    assert.throws(() => parseDaemonArgs(["--sync", "off"], {}), /must be 'normal' or 'full'/);
    assert.ok(daemonUsage().includes("--sync"));

    // 3. WalEngine runtime guard rejects async/thenable write callbacks & rolls back SAVEPOINT cleanly without harming siblings
    const guardWal = new WalEngine(path.join(dir, "guard.sqlite"), { flushDelayMs: 5, maxBatchSize: 16 });
    try {
      const [badRes, goodRes] = await Promise.allSettled([
        guardWal.enqueueWrite((async (db: DatabaseSync) => {
          db.prepare("INSERT INTO goals (id, title, status, created_at_ms, updated_at_ms) VALUES ('g-async', 'Should rollback', 'active', 1, 1)").run();
          await Promise.resolve();
          return "never";
        }) as unknown as (db: DatabaseSync) => string),
        guardWal.enqueueWrite((db) => {
          db.prepare("INSERT INTO goals (id, title, status, created_at_ms, updated_at_ms) VALUES ('g-sync', 'Should commit', 'active', 1, 1)").run();
          return "ok";
        }),
      ]);
      assert.equal(badRes.status, "rejected");
      assert.match(String(badRes.reason), /must be synchronous/);
      assert.equal(goodRes.status, "fulfilled");
      assert.equal(goodRes.value, "ok");

      // Confirm g-async was rolled back while g-sync committed!
      assert.equal(guardWal.read((db) => db.prepare("SELECT id FROM goals WHERE id = 'g-async'").get()), undefined);
      assert.ok(guardWal.read((db) => db.prepare("SELECT id FROM goals WHERE id = 'g-sync'").get()));

      // ReadPool cleans up leaked read transaction on owned read-only handle
      assert.throws(() => {
        guardWal.read((db) => {
          db.exec("BEGIN;");
          throw new Error("read-boom");
        });
      }, /read-boom/);
      // Subsequent reads succeed cleanly with no lingering transaction
      assert.equal(guardWal.read((db) => db.isTransaction), false);
    } finally {
      await guardWal.close();
    }

    // 3b. WalEngine poisons broken writer instead of reusing it after corrupted/closed outer transaction
    const poisonWal = new WalEngine(path.join(dir, "poison.sqlite"), { flushDelayMs: 0 });
    try {
      await assert.rejects(
        () => poisonWal.enqueueWrite((db) => {
          db.close();
          return "closed-mid-tx";
        }),
      );
      assert.equal(poisonWal.isPoisoned, true);
      await assert.rejects(() => poisonWal.enqueueWrite(() => 1));
    } finally {
      await poisonWal.close();
    }

    // 4. WalEngine ledger MAX(seq) read error returns unknown (-1) rather than batch count; WatchHub re-reads and wakes!
    const noLedgerWal = new WalEngine(":memory:", { initSchema: false, flushDelayMs: 0 });
    try {
      const seenSeqs: number[] = [];
      noLedgerWal.subscribeCommit((maxSeq) => { seenSeqs.push(maxSeq); });
      await noLedgerWal.enqueueWrite((db) => {
        db.exec("CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY);");
        db.prepare("INSERT INTO kv (k) VALUES ('a')").run();
      });
      // ledger_events table absent -> MAX(seq) query fails -> MUST emit -1 (unknown), NEVER batchesCommitted (1)!
      assert.deepEqual(seenSeqs, [-1]);
    } finally {
      await noLedgerWal.close();
    }

    const watchWal = new WalEngine(":memory:", { flushDelayMs: 0 });
    try {
      const hub = new LedgerWatchHub();
      let events: Array<{ seq: number; goal_id: string; turn_id: string | null; kind: string; payload: Record<string, unknown>; digest: string; created_at_ms: number }> = [];
      const w = hub.watch({ after_seq: 100, timeout_ms: 2_000, limit: 10 }, () => events);
      events = [{ seq: 101, goal_id: "g1", turn_id: null, kind: "x", payload: {}, digest: "d", created_at_ms: 1 }];
      // Unknown seq (-1) MUST trigger re-read instead of skipping because -1 <= 100!
      hub.notifyCommit(-1);
      const res = await w;
      assert.equal(res.timed_out, false);
      assert.equal(res.next_seq, 101);

      // WatchHub board getHeadSeq throwing on immediate / zero-timeout / timer rejects cleanly via #reject
      await assert.rejects(
        () => hub.watchBoard(
          { goal_id: "g1", agent_id: "a1", channels: ["main"], after_seq: 0, mentions_only: true, timeout_ms: 0, limit: 10 },
          () => [],
          undefined,
          undefined,
          () => { throw new Error("head-boom-zero"); },
        ),
        /head-boom-zero/,
      );
      await assert.rejects(
        () => hub.watchBoard(
          { goal_id: "g1", agent_id: "a1", channels: ["main"], after_seq: 0, mentions_only: true, timeout_ms: 15, limit: 10 },
          () => [],
          undefined,
          undefined,
          () => { throw new Error("head-boom-timer"); },
        ),
        /head-boom-timer/,
      );
      assert.equal(hub.boardWaiterCount, 0);

      // Router dispose() cleans up self-owned commit subscription
      const standalone = createPrimitivesRouter(watchWal);
      standalone.dispose?.();
      standalone.dispose?.(); // idempotent
    } finally {
      await watchWal.close();
    }

    // 5. UdsServer allowHalfOpen: client sends request and immediately half-closes (socket.end()) BEFORE async reply completes!
    const halfSock = path.join(dir, "half.sock");
    const server = new UdsServer({
      socketPath: halfSock,
      dispatch: async (_method, params) => {
        await new Promise((r) => setTimeout(r, 30));
        return { echoed: params["val"] };
      },
    });
    await server.start();
    try {
      const reply = await new Promise<Record<string, unknown>>((resolve, reject) => {
        const sock = net.createConnection({ path: halfSock });
        const parser = new NdjsonLineParser();
        let got: Record<string, unknown> | null = null;
        sock.once("connect", () => {
          // Write request AND immediately send FIN (half-close write side) while awaiting response!
          sock.end(encodeMessage({ id: "half-1", method: "echo.delayed", params: { val: "preserved" } }));
        });
        sock.on("data", (chunk: Buffer) => {
          for (const item of parser.push(chunk)) {
            if (item.kind === "line") {
              const resp = parseRpcResponse(item.line);
              assert.equal(resp.ok, true);
              if (resp.ok) got = resp.result as Record<string, unknown>;
            }
          }
        });
        sock.on("end", () => {
          for (const item of parser.flush()) {
            if (item.kind === "line") {
              const resp = parseRpcResponse(item.line);
              if (resp.ok) got = resp.result as Record<string, unknown>;
            }
          }
          if (got) resolve(got);
          else reject(new Error("Received EOF without response on half-open UDS connection"));
        });
        sock.once("error", reject);
      });
      assert.deepEqual(reply, { echoed: "preserved" });
    } finally {
      await server.close();
    }

    // 6. Daemon stats expose sweep_errors, last_sweep_success_ms, and synchronous=FULL
    const dSock = path.join(dir, "daemon.sock");
    const dDb = path.join(dir, "daemon.sqlite");
    const daemon = await startDaemon({
      socketPath: dSock, dbPath: dDb, flushDelayMs: 1, maxBatchSize: 32, readPoolSize: 2,
      sweepIntervalMs: 30, syncMode: "full", pidPath: `${dSock}.pid`, help: false,
    });
    try {
      await new Promise((r) => setTimeout(r, 80));
      const st = await callUdsRpc({ socketPath: dSock, method: "system.stats" });
      assert.equal(st.ok, true);
      if (st.ok) {
        const res = st.result as Record<string, unknown>;
        assert.equal(res["synchronous"], "FULL");
        assert.equal(res["sweep_errors"], 0);
        assert.equal(typeof res["last_sweep_success_ms"], "number");
      }
    } finally {
      await daemon.close();
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
