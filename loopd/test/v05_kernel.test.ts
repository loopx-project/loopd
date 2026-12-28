import assert from "node:assert/strict";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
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
  sha256Hex,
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
    assert.equal(turnRow.failure_class, "lease_expired");
    assert.equal(turnRow.progress_made, 0);
    assert.ok(turnRow.settled_at_ms !== null);

    // Sec 5.2: outcome_unknown conservatively debits unresolved active reservation (reserved=0, spent=40, remaining=60)
    const budgetAfter = (await router.dispatch("budget.status", { goal_id: "g1" })) as {
      budget: { spent_units: number; reserved_units: number; remaining_units: number };
    };
    assert.equal(budgetAfter.budget.reserved_units, 0);
    assert.equal(budgetAfter.budget.spent_units, 40);
    assert.equal(budgetAfter.budget.remaining_units, 60);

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

    // 1. task.wait from claimed closes running turn as failed/task_wait and releases active reservation
    await router.dispatch("task.add", { id: "t-wait", goal_id: "g1", title: "Wait task" });
    await router.dispatch("lease.acquire", { resource_key: "task:t-wait", owner: "w1", ttl_ms: 10_000 });
    await router.dispatch("task.claim", { id: "t-wait", owner: "w1", fencing_token: 1 });
    await router.dispatch("turn.begin", { id: "turn-wait", goal_id: "g1", task_id: "t-wait", agent_id: "w1" });
    await router.dispatch("budget.admit", { goal_id: "g1", turn_id: "turn-wait", units: 30, reserve: true, effect_id: "res-wait" });

    // Sec 5.2: direct lease.release on live matched claim returns CONFLICT/CLAIM_ACTIVE
    const relActiveErr = await expectErr(
      router.dispatch("lease.release", { resource_key: "task:t-wait", owner: "w1", fencing_token: 1 }),
      "CONFLICT",
    );
    assert.equal(relActiveErr.details?.["reason"], "CLAIM_ACTIVE");

    await router.dispatch("task.wait", {
      id: "t-wait", status: "waiting_human", wait_spec: { reason: "review" }, owner: "w1", fencing_token: 1,
    });
    const waitTurn = wal.read((db) =>
      db.prepare("SELECT status, failure_class, settled_at_ms FROM turns WHERE id = 'turn-wait'").get() as { status: string; failure_class: string | null; settled_at_ms: number | null },
    );
    assert.equal(waitTurn.status, "failed");
    assert.equal(waitTurn.failure_class, "task_wait");
    assert.ok(waitTurn.settled_at_ms !== null);
    assert.equal(((await router.dispatch("budget.status", { goal_id: "g1" })) as { budget: { reserved_units: number } }).budget.reserved_units, 0);

    // 2. task.requeue from claimed closes running turn as failed/task_requeue and releases reservation
    await router.dispatch("task.add", { id: "t-rq", goal_id: "g1", title: "Requeue task", max_attempts: 3 });
    await router.dispatch("lease.acquire", { resource_key: "task:t-rq", owner: "w2", ttl_ms: 10_000 });
    await router.dispatch("task.claim", { id: "t-rq", owner: "w2", fencing_token: 1 });
    await router.dispatch("turn.begin", { id: "turn-rq", goal_id: "g1", task_id: "t-rq", agent_id: "w2" });
    await router.dispatch("budget.admit", { goal_id: "g1", turn_id: "turn-rq", units: 25, reserve: true, effect_id: "res-rq" });

    await router.dispatch("task.requeue", { id: "t-rq", owner: "w2", fencing_token: 1 });
    const rqTurn = wal.read((db) =>
      db.prepare("SELECT status, failure_class, settled_at_ms FROM turns WHERE id = 'turn-rq'").get() as { status: string; failure_class: string | null; settled_at_ms: number | null },
    );
    assert.equal(rqTurn.status, "failed");
    assert.equal(rqTurn.failure_class, "task_requeue");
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

    // Sec 5.2: task.complete while a running turn exists returns CONFLICT/RUNNING_TURN!
    const runTurnErr = await expectErr(
      router.dispatch("task.complete", { id: "t-fail", owner: "author-alice", fencing_token: 1 }),
      "CONFLICT",
    );
    assert.equal(runTurnErr.details?.["reason"], "RUNNING_TURN");

    const failed = (await router.dispatch("task.fail", {
      id: "t-fail", owner: "author-alice", fencing_token: 1, failure_class: "fatal", reason: "boom",
    })) as { task: TaskRecord };
    assert.equal(failed.task.status, "failed");
    assert.equal(failed.task.owner, null);
    assert.equal(failed.task.lease_fencing_token, null);
    assert.equal(failed.task.last_owner, "author-alice");

    // Running turn & reservation closed atomically as failed/task_fail
    const failTurn = wal.read((db) =>
      db.prepare("SELECT status, failure_class, settled_at_ms FROM turns WHERE id = 'turn-fail'").get() as { status: string; failure_class: string | null; settled_at_ms: number | null },
    );
    assert.equal(failTurn.status, "failed");
    assert.equal(failTurn.failure_class, "task_fail");
    assert.ok(failTurn.settled_at_ms !== null);
    assert.equal(((await router.dispatch("budget.status", { goal_id: "g1" })) as { budget: { reserved_units: number } }).budget.reserved_units, 0);

    // SELF_REVIEW_FORBIDDEN STILL blocks historical author with GATE_FAILED even though tasks.owner is now NULL!
    const selfErr = await expectErr(
      router.dispatch("verify.record_result", { gate_id: "gate-fail", passed: true, actor: "author-alice" }),
      "GATE_FAILED",
    );
    assert.equal(selfErr.details?.["reason"], "SELF_REVIEW_FORBIDDEN");

    // Historical author ALSO enforced via last_owner even if task never had a turn!
    await router.dispatch("task.add", { id: "t-noturn", goal_id: "g1", title: "No-turn fail" });
    await router.dispatch("verify.register_gate", {
      id: "gate-noturn", goal_id: "g1", name: "Review no-turn", kind: "automated", task_id: "t-noturn",
      require_independent_reviewer: true,
    });
    await router.dispatch("task.claim", { id: "t-noturn", owner: "author-bob" });
    await router.dispatch("task.fail", { id: "t-noturn", owner: "author-bob", failure_class: "fatal" });
    const selfErrBob = await expectErr(
      router.dispatch("verify.record_result", { gate_id: "gate-noturn", passed: true, actor: "author-bob" }),
      "GATE_FAILED",
    );
    assert.equal(selfErrBob.details?.["reason"], "SELF_REVIEW_FORBIDDEN");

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
    assert.equal(err.message, "ATTEMPTS_EXHAUSTED");
    assert.equal(err.details?.["reason"], "ATTEMPTS_EXHAUSTED");
    assert.equal(err.details?.["attempt_count"], 1);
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

    // Cross-goal turn_id rejected with CONFLICT/TURN_GOAL_MISMATCH (Sec 5.6)
    const xGoalErr = await expectErr(
      router.dispatch("budget.admit", {
        goal_id: "g2", turn_id: "turn-1", units: 10, reserve: true, effect_id: "res-wrong-goal",
      }),
      "CONFLICT",
    );
    assert.equal(xGoalErr.details?.["reason"], "TURN_GOAL_MISMATCH");

    // Missing turn_id rejected with CONFLICT/TURN_NOT_FOUND
    const missingErr = await expectErr(
      router.dispatch("budget.admit", {
        goal_id: "g1", turn_id: "no-such-turn", units: 10, reserve: true, effect_id: "res-missing-turn",
      }),
      "CONFLICT",
    );
    assert.equal(missingErr.details?.["reason"], "TURN_NOT_FOUND");

    // Settle turn -> releases res-before-settle
    await router.dispatch("turn.settle", { turn_id: "turn-1", effect_id: "eff-s1", status: "failed" });

    // Brand-new late reservation on settled turn MUST fail with CONFLICT/TURN_NOT_RUNNING
    const lateErr = await expectErr(
      router.dispatch("budget.admit", {
        goal_id: "g1", turn_id: "turn-1", units: 15, reserve: true, effect_id: "res-late-after-settle",
      }),
      "CONFLICT",
    );
    assert.equal(lateErr.details?.["reason"], "TURN_NOT_RUNNING");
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

    // P2-06 Part 2 (S1-4): Explicit { state_changed: true } ALONE clears active_stall & resets repeat streaks while retaining historical triggered=true!
    await router.dispatch("turn.begin", { id: "t-recover", goal_id: "g1", agent_id: "w1" });
    for (let i = 0; i < 3; i++) {
      await router.dispatch("turn.record_event", { turn_id: "t-recover", kind: "step", progress_probe: { action_key: "retry_cmd" } });
    }
    const nextStep = (await router.dispatch("turn.record_event", {
      turn_id: "t-recover", kind: "step", progress_probe: { state_changed: true },
    })) as { runaway_signal: RunawaySignal };
    assert.equal(nextStep.runaway_signal.triggered, false);
    const rawState = wal.read((db) =>
      (db.prepare("SELECT runaway_state_json FROM turns WHERE id = 't-recover'").get() as { runaway_state_json: string }).runaway_state_json,
    );
    const parsed = parseRunawayState(rawState);
    assert.equal(parsed.triggered, true, "historical diagnostic alert should remain true");
    assert.equal(parsed.active_stall, false, "active_stall should be cleared by { state_changed: true } alone");
    assert.equal(isRunawayTriggered(rawState), false);
    const sRec = (await router.dispatch("turn.settle", { turn_id: "t-recover", effect_id: "eff-rec", status: "completed" })) as { turn: { progress_made: boolean } };
    assert.equal(sRec.turn.progress_made, true);

    // S1-4: { state_changed: true } alone clears abab_action_cycle; { cursor: 2 } alone clears polling_repeat!
    await router.dispatch("turn.begin", { id: "t-abab-rec", goal_id: "g1", agent_id: "w1" });
    for (const k of ["a", "b", "a", "b"]) await router.dispatch("turn.record_event", { turn_id: "t-abab-rec", kind: "step", progress_probe: { action_key: k } });
    assert.equal(((await router.dispatch("turn.record_event", { turn_id: "t-abab-rec", kind: "step", progress_probe: { state_changed: true } })) as { runaway_signal: RunawaySignal }).runaway_signal.triggered, false);

    await router.dispatch("turn.begin", { id: "t-poll-rec", goal_id: "g1", agent_id: "w1" });
    for (let i = 0; i < 4; i++) await router.dispatch("turn.record_event", { turn_id: "t-poll-rec", kind: "poll", progress_probe: { polling: true, cursor: 1 } });
    const pollAdv = (await router.dispatch("turn.record_event", { turn_id: "t-poll-rec", kind: "poll", progress_probe: { cursor: 2 } })) as { runaway_signal: RunawaySignal };
    assert.equal(pollAdv.runaway_signal.triggered, false);
    const sPoll = (await router.dispatch("turn.settle", { turn_id: "t-poll-rec", effect_id: "eff-poll-rec", status: "completed" })) as { turn: { progress_made: boolean } };
    assert.equal(sPoll.turn.progress_made, true);
  } finally {
    await wal.close();
  }
});

test("v0.5 Storage, UDS & Watch hardening: allowHalfOpen, async write guard, outer rollback poison, user_version, --sync full, watch errors, sweep stats", async () => {
  const dir = makeTempDir();
  try {
    // 1. S1-1: Authentic v4 DB (15 tables, user_version=0, missing v5 columns) rolls back atomically on late index failure;
    //    view-only, colliding-table foreign DBs, and v4-shaped DB with user_version=5 are all refused!
    const buildV4Db = (filePath: string): DatabaseSync => {
      const d = new DatabaseSync(filePath);
      d.exec(`
        CREATE TABLE goals (id TEXT PRIMARY KEY, title TEXT NOT NULL, spec_json TEXT NOT NULL DEFAULT '{}', status TEXT NOT NULL DEFAULT 'draft', version INTEGER NOT NULL DEFAULT 1, created_at_ms INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL, wait_spec_json TEXT, max_no_progress_turns INTEGER NOT NULL DEFAULT 0, no_progress_streak INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE tasks (id TEXT PRIMARY KEY, goal_id TEXT NOT NULL, title TEXT NOT NULL, payload_json TEXT NOT NULL DEFAULT '{}', status TEXT NOT NULL DEFAULT 'pending', owner TEXT, lease_fencing_token INTEGER, superseded_by TEXT, version INTEGER NOT NULL DEFAULT 1, created_at_ms INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL, wait_spec_json TEXT, attempt_count INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL DEFAULT 3, not_before_ms INTEGER NOT NULL DEFAULT 0, last_failure_class TEXT, role TEXT NOT NULL DEFAULT '', tags_json TEXT NOT NULL DEFAULT '[]');
        CREATE TABLE task_deps (task_id TEXT NOT NULL, depends_on_id TEXT NOT NULL, PRIMARY KEY (task_id, depends_on_id));
        CREATE TABLE leases (resource_key TEXT PRIMARY KEY, owner TEXT, fencing_token INTEGER NOT NULL DEFAULT 0, expires_at_ms INTEGER NOT NULL DEFAULT 0, updated_at_ms INTEGER NOT NULL);
        CREATE TABLE turns (id TEXT PRIMARY KEY, goal_id TEXT NOT NULL, task_id TEXT, agent_id TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'running', effect_id TEXT UNIQUE, result_json TEXT, started_at_ms INTEGER NOT NULL, settled_at_ms INTEGER, failure_class TEXT, progress_made INTEGER NOT NULL DEFAULT 1, runaway_state_json TEXT);
        CREATE TABLE ledger_events (seq INTEGER PRIMARY KEY AUTOINCREMENT, goal_id TEXT NOT NULL, turn_id TEXT, kind TEXT NOT NULL, payload_json TEXT NOT NULL DEFAULT '{}', digest TEXT NOT NULL, created_at_ms INTEGER NOT NULL);
        CREATE TABLE budgets (goal_id TEXT PRIMARY KEY, limit_units INTEGER NOT NULL, spent_units INTEGER NOT NULL DEFAULT 0, reserved_units INTEGER NOT NULL DEFAULT 0, updated_at_ms INTEGER NOT NULL);
        CREATE TABLE budget_entries (effect_id TEXT PRIMARY KEY, goal_id TEXT NOT NULL, turn_id TEXT, todo_id TEXT, replan_id TEXT, effect_ref TEXT, units INTEGER NOT NULL, kind TEXT NOT NULL, request_digest TEXT NOT NULL, voided INTEGER NOT NULL DEFAULT 0, created_at_ms INTEGER NOT NULL);
        CREATE TABLE budget_reservations (effect_id TEXT PRIMARY KEY, goal_id TEXT NOT NULL, turn_id TEXT, units INTEGER NOT NULL, status TEXT NOT NULL DEFAULT 'active', request_digest TEXT NOT NULL, created_at_ms INTEGER NOT NULL, resolved_at_ms INTEGER);
        CREATE TABLE verifier_gates (id TEXT PRIMARY KEY, goal_id TEXT NOT NULL, name TEXT NOT NULL, required INTEGER NOT NULL DEFAULT 1, spec_json TEXT NOT NULL DEFAULT '{}', created_at_ms INTEGER NOT NULL, kind TEXT NOT NULL DEFAULT 'automated', task_id TEXT, require_independent_reviewer INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE verifier_results (id TEXT PRIMARY KEY, gate_id TEXT NOT NULL, goal_id TEXT NOT NULL, turn_id TEXT, passed INTEGER NOT NULL, evidence_json TEXT NOT NULL DEFAULT '{}', created_at_ms INTEGER NOT NULL, decision TEXT, actor TEXT, note TEXT, effect_id TEXT, subject_sha TEXT, artifact_refs_json TEXT NOT NULL DEFAULT '[]');
        CREATE TABLE idempotency_receipts (effect_id TEXT PRIMARY KEY, request_digest TEXT NOT NULL, response_json TEXT NOT NULL, created_at_ms INTEGER NOT NULL);
        CREATE TABLE board_members (goal_id TEXT NOT NULL, agent_id TEXT NOT NULL, role TEXT NOT NULL DEFAULT 'worker', state TEXT NOT NULL DEFAULT 'working', channels_json TEXT NOT NULL DEFAULT '["main"]', parked_since_seq INTEGER, mentions_only INTEGER NOT NULL DEFAULT 1, last_read_seq INTEGER NOT NULL DEFAULT 0, last_post_seq INTEGER NOT NULL DEFAULT 0, updated_at_ms INTEGER NOT NULL, PRIMARY KEY (goal_id, agent_id));
        CREATE TABLE board_messages (seq INTEGER PRIMARY KEY AUTOINCREMENT, goal_id TEXT NOT NULL, channel TEXT NOT NULL DEFAULT 'main', sender TEXT NOT NULL, mentions_json TEXT NOT NULL DEFAULT '[]', kind TEXT NOT NULL DEFAULT 'update', refs_json TEXT NOT NULL DEFAULT '[]', artifacts_json TEXT NOT NULL DEFAULT '[]', visibility TEXT NOT NULL DEFAULT 'public', body TEXT NOT NULL, effect_id TEXT, created_at_ms INTEGER NOT NULL);
        CREATE TABLE auth_leases (principal TEXT PRIMARY KEY, generation INTEGER NOT NULL DEFAULT 1, status TEXT NOT NULL DEFAULT 'active', scopes_json TEXT NOT NULL DEFAULT '[]', lease_token_sha256 TEXT, expires_at_ms INTEGER, updated_at_ms INTEGER NOT NULL);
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
    // Late unique index failure MUST roll back ALL earlier ALTERs & UPDATEs!
    assert.equal((dbRollback.prepare("PRAGMA table_info(tasks)").all() as Array<{ name: string }>).some((c) => c.name === "last_owner"), false);
    assert.equal((dbRollback.prepare("SELECT status FROM turns WHERE id = 'turn1'").get() as { status: string }).status, "active");
    assert.equal((dbRollback.prepare("SELECT status FROM tasks WHERE id = 't1'").get() as { status: string }).status, "pending");
    assert.equal((dbRollback.prepare("PRAGMA user_version;").get() as { user_version: number }).user_version, 0);
    dbRollback.close();

    // v4-shaped DB falsely claiming user_version=5 MUST be refused!
    const dbBadV5 = buildV4Db(path.join(dir, "bad_v5.sqlite"));
    dbBadV5.exec(`PRAGMA user_version = ${SCHEMA_VERSION};`);
    assert.throws(() => initSchema(dbBadV5), /Inconsistent database schema.*missing column/i);
    dbBadV5.close();

    // View-only DB & colliding-table foreign DB & empty DB with user_version>0 MUST be refused!
    const dbView = new DatabaseSync(path.join(dir, "view_only.sqlite"));
    dbView.exec("CREATE VIEW v_only AS SELECT 1 AS x;");
    assert.throws(() => initSchema(dbView), /unrecognized non-empty database/i);
    dbView.close();
    const dbCollide = new DatabaseSync(path.join(dir, "collide.sqlite"));
    dbCollide.exec("CREATE TABLE goals (id TEXT PRIMARY KEY); CREATE TABLE extra_app (k TEXT);");
    assert.throws(() => initSchema(dbCollide), /unrecognized non-empty database/i);
    dbCollide.close();
    const dbEmptyUv = new DatabaseSync(path.join(dir, "empty_uv.sqlite"));
    dbEmptyUv.exec("PRAGMA user_version = 1;");
    assert.throws(() => initSchema(dbEmptyUv), /Inconsistent database schema.*empty database/i);
    dbEmptyUv.close();

    const dbMig = new DatabaseSync(path.join(dir, "mig.sqlite"));
    initSchema(dbMig);
    assert.equal((dbMig.prepare("PRAGMA user_version;").get() as { user_version: number }).user_version, SCHEMA_VERSION);
    dbMig.exec(`PRAGMA user_version = ${SCHEMA_VERSION + 1};`);
    assert.throws(() => initSchema(dbMig), /Unsupported database schema user_version/);
    assert.throws(() => migrateSchema(dbMig), /Unsupported database schema user_version/);
    dbMig.close();

    // 2. WalEngine --sync full sets exact PRAGMA synchronous = 2 on writer (default = 1), rejects invalid/empty env, CLI overrides invalid env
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

    // 3. WalEngine runtime guard rejects async AND custom foreign thenable write callbacks & rolls back SAVEPOINT cleanly
    const guardWal = new WalEngine(path.join(dir, "guard.sqlite"), { flushDelayMs: 5, maxBatchSize: 16 });
    try {
      const [badRes, thenRes, goodRes] = await Promise.allSettled([
        guardWal.enqueueWrite((async (db: DatabaseSync) => {
          db.prepare("INSERT INTO goals (id, title, status, created_at_ms, updated_at_ms) VALUES ('g-async', 'Should rollback', 'active', 1, 1)").run();
          await Promise.resolve();
          return "never";
        }) as unknown as (db: DatabaseSync) => string),
        guardWal.enqueueWrite(((db: DatabaseSync) => {
          db.prepare("INSERT INTO goals (id, title, status, created_at_ms, updated_at_ms) VALUES ('g-then', 'Should rollback', 'active', 1, 1)").run();
          return { then(res: (v: number) => void) { res(1); } };
        }) as unknown as (db: DatabaseSync) => number),
        guardWal.enqueueWrite((db) => {
          db.prepare("INSERT INTO goals (id, title, status, created_at_ms, updated_at_ms) VALUES ('g-sync', 'Should commit', 'active', 1, 1)").run();
          return "ok";
        }),
      ]);
      assert.equal(badRes.status, "rejected");
      assert.match(String(badRes.reason), /must be synchronous/);
      assert.equal(thenRes.status, "rejected");
      assert.match(String(thenRes.reason), /must be synchronous/);
      assert.equal(goodRes.status, "fulfilled");
      assert.equal(goodRes.value, "ok");

      assert.equal(guardWal.read((db) => db.prepare("SELECT id FROM goals WHERE id IN ('g-async', 'g-then')").all()).length, 0);
      assert.ok(guardWal.read((db) => db.prepare("SELECT id FROM goals WHERE id = 'g-sync'").get()));

      // ReadPool cleans up leaked read transaction on owned read-only handle
      assert.throws(() => { guardWal.read((db) => { db.exec("BEGIN;"); throw new Error("read-boom"); }); }, /read-boom/);
      assert.equal(guardWal.read((db) => db.isTransaction), false);

      // S1-3: Outer ROLLBACK throwing after SQLite already closed tx propagates original error WITHOUT poisoning writer!
      await assert.rejects(
        () => guardWal.enqueueWrite((db) => {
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
        }),
        /commit-boom/,
      );
      assert.equal(guardWal.isPoisoned, false, "Writer must NOT be poisoned when SQLite already ended tx cleanly");
      assert.equal(await guardWal.enqueueWrite(() => "still-healthy"), "still-healthy");
    } finally {
      await guardWal.close();
    }

    // 3b. WalEngine poisons broken writer when connection closed OR ROLLBACK fails leaving tx open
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

    // 4. S1-2: Authoritative MAX(seq) failure rolls back batch & rejects (ZERO -1 sentinel or batch-count fallback!)
    const noLedgerWal = new WalEngine(":memory:", { initSchema: false, flushDelayMs: 0 });
    try {
      await noLedgerWal.enqueueWrite((db) => { db.exec("CREATE TABLE kv (k TEXT PRIMARY KEY);"); });
      const seenSeqs: number[] = [];
      noLedgerWal.subscribeCommit((maxSeq) => { seenSeqs.push(maxSeq); });
      await assert.rejects(
        () => noLedgerWal.enqueueWrite((db) => { db.prepare("INSERT INTO kv (k) VALUES ('a')").run(); }),
        /no such table: ledger_events/i,
      );
      assert.deepEqual(seenSeqs, []);
      assert.equal(noLedgerWal.read((db) => db.prepare("SELECT COUNT(*) AS n FROM kv").get() as { n: number }).n, 0);
      assert.equal(noLedgerWal.isPoisoned, false);
    } finally {
      await noLedgerWal.close();
    }

    const watchWal = new WalEngine(":memory:", { flushDelayMs: 0 });
    try {
      const hub = new LedgerWatchHub();
      // S1-5: WatchHub board getHeadSeq throwing raw Error OR non-UNAVAILABLE LoopdError normalizes to LoopdError("UNAVAILABLE")!
      await expectErr(
        hub.watchBoard(
          { goal_id: "g1", agent_id: "a1", channels: ["main"], after_seq: 0, mentions_only: true, timeout_ms: 0, limit: 10 },
          () => [], undefined, undefined, () => { throw new LoopdError("INTERNAL_ERROR", "head-internal"); },
        ),
        "UNAVAILABLE",
      );
      await expectErr(
        hub.watchBoard(
          { goal_id: "g1", agent_id: "a1", channels: ["main"], after_seq: 0, mentions_only: true, timeout_ms: 15, limit: 10 },
          () => [], undefined, undefined, () => { throw new Error("head-boom-timer"); },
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

    // 5. UdsServer allowHalfOpen + S1-6 writable backpressure (large burst queued & drained on slow reader without frame loss!)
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
      const reply = await new Promise<Record<string, unknown>>((resolve, reject) => {
        const sock = net.createConnection({ path: halfSock });
        const parser = new NdjsonLineParser();
        let got: Record<string, unknown> | null = null;
        sock.once("connect", () => sock.end(encodeMessage({ id: "half-1", method: "echo.delayed", params: { val: "preserved" } })));
        sock.on("data", (chunk: Buffer) => {
          for (const item of parser.push(chunk)) if (item.kind === "line") { const r = parseRpcResponse(item.line); assert.equal(r.ok, true); if (r.ok) got = r.result as Record<string, unknown>; }
        });
        sock.on("end", () => { if (got) resolve(got); else reject(new Error("EOF without response")); });
        sock.once("error", reject);
      });
      assert.deepEqual(reply, { echoed: "preserved" });

      // S1-6 backpressure test: pause client reads, send 40 big (~64 KiB) responses + half-close, then resume and verify all 40!
      const receivedIds = await new Promise<number[]>((resolve, reject) => {
        const sock = net.createConnection({ path: halfSock });
        const parser = new NdjsonLineParser();
        const ids: number[] = [];
        sock.once("connect", () => {
          sock.pause();
          let payload = "";
          for (let i = 0; i < 40; i++) payload += encodeMessage({ id: `bp-${i}`, method: "echo.big", params: { idx: i } });
          sock.end(payload);
          setTimeout(() => sock.resume(), 50);
        });
        sock.on("data", (chunk: Buffer) => {
          for (const item of parser.push(chunk)) if (item.kind === "line") {
            const r = parseRpcResponse(item.line);
            assert.equal(r.ok, true);
            if (r.ok) ids.push(Number((r.result as Record<string, unknown>)["idx"]));
          }
        });
        sock.on("end", () => resolve(ids));
        sock.once("error", reject);
      });
      assert.equal(receivedIds.length, 40, `Expected all 40 backpressured frames, got ${receivedIds.length}`);
      assert.deepEqual(receivedIds.sort((a, b) => a - b), Array.from({ length: 40 }, (_, i) => i));
    } finally {
      await server.close();
    }

    // 6. Daemon stats expose sweep_errors (forced real failure + recovery advancing last_sweep_success_ms) & synchronous=FULL
    const dSock = path.join(dir, "daemon.sock");
    const dDb = path.join(dir, "daemon.sqlite");
    const daemon = await startDaemon({
      socketPath: dSock, dbPath: dDb, flushDelayMs: 1, maxBatchSize: 32, readPoolSize: 2,
      sweepIntervalMs: 15, syncMode: "full", pidPath: `${dSock}.pid`, help: false,
    });
    try {
      await daemon.wal.enqueueWrite((db) => { db.exec("ALTER TABLE leases RENAME TO leases_bak;"); });
      await new Promise((r) => setTimeout(r, 50));
      const errStats = await callUdsRpc({ socketPath: dSock, method: "system.stats" });
      assert.equal(errStats.ok, true);
      if (errStats.ok) {
        const res = errStats.result as Record<string, unknown>;
        assert.ok(Number(res["sweep_errors"]) >= 1, `Expected sweep_errors >= 1, got ${String(res["sweep_errors"])}`);
        assert.equal(typeof res["last_sweep_error"], "string");
      }
      await daemon.wal.enqueueWrite((db) => { db.exec("ALTER TABLE leases_bak RENAME TO leases;"); });
      await new Promise((r) => setTimeout(r, 50));
      const okStats = await callUdsRpc({ socketPath: dSock, method: "system.stats" });
      assert.equal(okStats.ok, true);
      if (okStats.ok) {
        const res = okStats.result as Record<string, unknown>;
        assert.equal(res["synchronous"], "FULL");
        assert.ok(Number(res["sweep_errors"]) >= 1);
        assert.equal(typeof res["last_sweep_success_ms"], "number");
        assert.equal(res["last_sweep_error"], null);
      }
    } finally {
      await daemon.close();
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

const ADMIN_TOKEN = "a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90";
const SHA_B = "1111111111111111111111111111111111111111";
const SHA_A = "2222222222222222222222222222222222222222";
const SHA_C = "3333333333333333333333333333333333333333";
const SHA_M = "4444444444444444444444444444444444444444";
const SHA_M2 = "5555555555555555555555555555555555555555";
const DIG_A = "a".repeat(64);
const DIG_C = "c".repeat(64);
const DIG_M = "d".repeat(64);
const DIG_M2 = "e".repeat(64);

test("v0.5 Auth Enforcement: bootstrap validation, scope matrix, principal binding, revocation, rotation, receipt isolation & UDS auth", async () => {
  const dir = makeTempDir("ld-auth-");
  try {
    // 1. CLI & startup validation: invalid/missing/all-zero admin token fails BEFORE opening DB or socket
    assert.throws(() => parseDaemonArgs(["--auth-mode", "enforce"], {}), /64 non-zero lowercase hex/);
    assert.throws(() => parseDaemonArgs(["--auth-mode", "enforce", "--admin-token", "0".repeat(64)], {}), /64 non-zero lowercase hex/);
    assert.throws(() => parseDaemonArgs(["--auth-mode", "enforce", "--admin-token", "A".repeat(64)], {}), /64 non-zero lowercase hex/);
    assert.throws(() => parseDaemonArgs(["--auth-mode", "bogus"], {}), /trusted_local.*enforce/);

    const badSock = path.join(dir, "bad.sock");
    const badDb = path.join(dir, "bad.sqlite");
    await assert.rejects(() =>
      startDaemon({
        socketPath: badSock, dbPath: badDb, flushDelayMs: 1, maxBatchSize: 16, readPoolSize: 1,
        authMode: "enforce", adminToken: "0".repeat(64), pidPath: undefined, help: false,
      }),
    );
    assert.equal(fs.existsSync(badDb), false, "DB must not be created when enforce adminToken is invalid");
    assert.equal(fs.existsSync(badSock), false, "Socket must not be created when enforce adminToken is invalid");

    // 2. Enforced router with controlled clock
    const wal = new WalEngine(path.join(dir, "enforced.sqlite"), { flushDelayMs: 0 });
    let now = 1_000_000;
    const clock = () => now;
    const router = createPrimitivesRouter(wal, clock, {
      authMode: "enforce",
      adminTokenSha256: sha256Hex(ADMIN_TOKEN),
    });
    try {
      // params.auth_token & params.request_digest rejected as INVALID_ARGUMENT
      await expectErr(router.dispatch("goal.list", { auth_token: ADMIN_TOKEN }, ADMIN_TOKEN), "INVALID_ARGUMENT");
      await expectErr(router.dispatch("goal.list", { request_digest: "deadbeef" }, ADMIN_TOKEN), "INVALID_ARGUMENT");

      // Missing/bad credentials -> UNAUTHENTICATED/INVALID_CREDENTIAL (indistinguishable)
      const noCred = await expectErr(router.dispatch("goal.list", {}), "UNAUTHENTICATED");
      assert.equal(noCred.details?.["reason"], "INVALID_CREDENTIAL");
      const badCred = await expectErr(router.dispatch("goal.list", {}, "loopd_lease_bogus"), "UNAUTHENTICATED");
      assert.equal(badCred.details?.["reason"], "INVALID_CREDENTIAL");

      // Trusted-local issued credential (issued_enforced=0) MUST fail under enforce!
      const tlRouter = createPrimitivesRouter(wal, clock, { authMode: "trusted_local" });
      const tlLease = (await tlRouter.dispatch("auth.lease", { principal: "legacy-w", scopes: ["worker"] })) as AuthLeaseResult;
      await expectErr(router.dispatch("goal.list", {}, tlLease.lease_token), "UNAUTHENTICATED");
      tlRouter.dispose?.();

      // Enforced auth.lease validation: rejects effect_id, invalid scopes, duplicate scopes, >24h ttl
      await expectErr(router.dispatch("auth.lease", { principal: "w1", scopes: ["worker"], effect_id: "e1" }, ADMIN_TOKEN), "INVALID_ARGUMENT");
      await expectErr(router.dispatch("auth.lease", { principal: "w1", scopes: ["admin"] }, ADMIN_TOKEN), "INVALID_ARGUMENT");
      await expectErr(router.dispatch("auth.lease", { principal: "w1", scopes: ["worker", "worker"] }, ADMIN_TOKEN), "INVALID_ARGUMENT");
      await expectErr(router.dispatch("auth.lease", { principal: "w1", scopes: ["worker"], ttl_ms: 86_400_001 }, ADMIN_TOKEN), "INVALID_ARGUMENT");
      await expectErr(router.dispatch("auth.revoke", { principal: "missing-p" }, ADMIN_TOKEN), "NOT_FOUND");

      // Mint enforced worker, reviewer, and integrator credentials
      const w1 = (await router.dispatch("auth.lease", { principal: "worker-1", scopes: ["worker"], ttl_ms: 10_000 }, ADMIN_TOKEN)) as AuthLeaseResult;
      const w2 = (await router.dispatch("auth.lease", { principal: "worker-2", scopes: ["worker"], ttl_ms: 10_000 }, ADMIN_TOKEN)) as AuthLeaseResult;
      const rev = (await router.dispatch("auth.lease", { principal: "reviewer-1", scopes: ["reviewer", "worker"], ttl_ms: 10_000 }, ADMIN_TOKEN)) as AuthLeaseResult;
      const integ = (await router.dispatch("auth.lease", { principal: "integrator-1", scopes: ["integrator"], ttl_ms: 10_000 }, ADMIN_TOKEN)) as AuthLeaseResult;
      assert.deepEqual(rev.scopes, ["reviewer", "worker"]);

      // Scope matrix checks
      const scopeErr1 = await expectErr(router.dispatch("goal.create", { id: "g1", title: "No" }, w1.lease_token), "PERMISSION_DENIED");
      assert.equal(scopeErr1.details?.["reason"], "SCOPE_REQUIRED");
      await expectErr(router.dispatch("auth.lease", { principal: "x", scopes: ["worker"] }, integ.lease_token), "PERMISSION_DENIED");
      await expectErr(router.dispatch("lease.sweep_expired", {}, w1.lease_token), "PERMISSION_DENIED");
      await expectErr(router.dispatch("task.claim", { id: "t1" }, integ.lease_token), "PERMISSION_DENIED");

      // Integrator creates goal + tasks + gates
      await router.dispatch("goal.create", { id: "g1", title: "Auth Goal", status: "active" }, integ.lease_token);
      await router.dispatch("task.add", { id: "t1", goal_id: "g1", title: "Work 1", max_attempts: 1 }, integ.lease_token);
      await router.dispatch("verify.register_gate", { id: "ga", goal_id: "g1", name: "Auto", kind: "automated", task_id: "t1", require_independent_reviewer: true }, integ.lease_token);
      await router.dispatch("verify.register_gate", { id: "gh", goal_id: "g1", name: "Human", kind: "human", task_id: "t1" }, integ.lease_token);
      await router.dispatch("budget.configure", { goal_id: "g1", limit_units: 100 }, ADMIN_TOKEN);

      // Principal binding: mismatch rejected, omission stamps server-verified principal
      const mmErr = await expectErr(router.dispatch("lease.acquire", { resource_key: "task:t1", owner: "worker-2", ttl_ms: 5_000 }, w1.lease_token), "PERMISSION_DENIED");
      assert.equal(mmErr.details?.["reason"], "PRINCIPAL_MISMATCH");

      const l1 = (await router.dispatch("lease.acquire", { resource_key: "task:t1", ttl_ms: 5_000 }, w1.lease_token)) as { lease: { owner: string; fencing_token: number } };
      assert.equal(l1.lease.owner, "worker-1");
      const c1 = (await router.dispatch("task.claim", { id: "t1", fencing_token: l1.lease.fencing_token }, w1.lease_token)) as { task: TaskRecord };
      assert.equal(c1.task.owner, "worker-1");
      assert.equal(c1.task.last_owner, "worker-1");
      assert.equal(c1.task.last_owner_verified, true);

      // Persisted ownership: worker-2 knowing task_id/fencing_token/turn_id STILL rejected with PRINCIPAL_MISMATCH!
      await router.dispatch("turn.begin", { id: "turn-w1", goal_id: "g1", task_id: "t1", effect_id: "eff-tb-1" }, w1.lease_token);
      await expectErr(router.dispatch("turn.record_event", { turn_id: "turn-w1", kind: "spoof" }, w2.lease_token), "PERMISSION_DENIED");
      await expectErr(router.dispatch("budget.admit", { goal_id: "g1", turn_id: "turn-w1", units: 10, reserve: true, effect_id: "eff-ba-spoof" }, w2.lease_token), "PERMISSION_DENIED");
      await expectErr(router.dispatch("turn.settle", { turn_id: "turn-w1", effect_id: "eff-ts-spoof", status: "completed" }, w2.lease_token), "PERMISSION_DENIED");

      // Receipt binding: worker-2 replaying worker-1's effect_id -> RECEIPT_PRINCIPAL_MISMATCH; worker-1 reusing across methods -> EFFECT_ID_REUSED
      const recMis = await expectErr(
        router.dispatch("turn.begin", { id: "turn-w1", goal_id: "g1", task_id: "t1", effect_id: "eff-tb-1" }, w2.lease_token),
        "PERMISSION_DENIED",
      );
      assert.equal(recMis.details?.["reason"], "RECEIPT_PRINCIPAL_MISMATCH");
      const effReused = await expectErr(
        router.dispatch("task.complete", { id: "t1", fencing_token: l1.lease.fencing_token, effect_id: "eff-tb-1" }, w1.lease_token),
        "CONFLICT",
      );
      assert.equal(effReused.details?.["reason"], "EFFECT_ID_REUSED");

      // Credential rotation for worker-1 invalidates old token immediately AND preserves exact replay of eff-tb-1!
      const w1Rot = (await router.dispatch("auth.lease", { principal: "worker-1", scopes: ["worker"], ttl_ms: 10_000 }, ADMIN_TOKEN)) as AuthLeaseResult;
      assert.equal(w1Rot.generation, 2);
      await expectErr(router.dispatch("goal.list", {}, w1.lease_token), "UNAUTHENTICATED");
      const replayedBegin = (await router.dispatch("turn.begin", { id: "turn-w1", goal_id: "g1", task_id: "t1", effect_id: "eff-tb-1" }, w1Rot.lease_token)) as { replayed: boolean };
      assert.equal(replayedBegin.replayed, true);

      // Settle turn & complete task; worker cannot reset_attempts=true (admin only); reviewer cannot record human gate (admin only)
      await router.dispatch("turn.settle", { turn_id: "turn-w1", effect_id: "eff-s-w1", status: "completed", worktree_path: "/tmp/wt-w1" }, w1Rot.lease_token);
      await router.dispatch("task.complete", { id: "t1", fencing_token: l1.lease.fencing_token, effect_id: "eff-c-w1" }, w1Rot.lease_token);

      await expectErr(router.dispatch("verify.record_result", { gate_id: "ga", passed: true }, w1Rot.lease_token), "PERMISSION_DENIED");
      await expectErr(router.dispatch("verify.record_result", { gate_id: "gh", passed: true }, rev.lease_token), "PERMISSION_DENIED");
      // Independent reviewer succeeds on automated gate, admin succeeds on human gate
      const revRes = (await router.dispatch("verify.record_result", { gate_id: "ga", passed: true, effect_id: "eff-vr-1" }, rev.lease_token)) as { result: VerifierResultRecord };
      assert.equal(revRes.result.actor, "reviewer-1");
      assert.deepEqual(revRes.result.evidence["_loopd"], { auth_mode: "enforce" });
      const humRes = (await router.dispatch("verify.record_result", { gate_id: "gh", passed: true }, ADMIN_TOKEN)) as { result: VerifierResultRecord };
      assert.equal(humRes.result.actor, BOOTSTRAP_PRINCIPAL);

      // Revocation: wrong generation -> CONFLICT; exact revoke succeeds; re-revoking same gen is idempotent; revoked token fails even on receipt replay!
      await expectErr(router.dispatch("auth.revoke", { principal: "worker-1", generation: 1 }, ADMIN_TOKEN), "CONFLICT");
      const rev1 = (await router.dispatch("auth.revoke", { principal: "worker-1", generation: 2 }, ADMIN_TOKEN)) as { generation: number };
      assert.equal(rev1.generation, 3);
      const revIdem = (await router.dispatch("auth.revoke", { principal: "worker-1", generation: 3 }, ADMIN_TOKEN)) as { generation: number };
      assert.equal(revIdem.generation, 3);
      await expectErr(router.dispatch("turn.begin", { id: "turn-w1", goal_id: "g1", task_id: "t1", effect_id: "eff-tb-1" }, w1Rot.lease_token), "UNAUTHENTICATED");

      // Expiry boundary (expires_at_ms === now -> expired!)
      now += 10_000;
      await expectErr(router.dispatch("goal.list", {}, rev.lease_token), "UNAUTHENTICATED");
    } finally {
      router.dispose?.();
      await wal.close();
    }

    // 3. Live UDS daemon under --auth-mode enforce: system.health public, stats & shutdown protected
    const eSock = path.join(dir, "enf.sock");
    const eDb = path.join(dir, "enf.sqlite");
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

      const okStats = await callUdsRpc({ socketPath: eSock, method: "system.stats", authToken: ADMIN_TOKEN });
      assert.equal(okStats.ok, true);

      const minted = await callUdsRpc({ socketPath: eSock, method: "auth.lease", params: { principal: "u-w1", scopes: ["worker"] }, authToken: ADMIN_TOKEN });
      assert.equal(minted.ok, true);
      const uToken = (minted.ok ? (minted.result as AuthLeaseResult).lease_token : "");
      const workerStats = await callUdsRpc({ socketPath: eSock, method: "system.stats", authToken: uToken });
      assert.equal(workerStats.ok, true);
      const workerShutdown = await callUdsRpc({ socketPath: eSock, method: "system.shutdown", authToken: uToken });
      assert.equal(workerShutdown.ok, false);
      if (!workerShutdown.ok) assert.equal(workerShutdown.error.code, "PERMISSION_DENIED");

      const adminShutdown = await callUdsRpc({ socketPath: eSock, method: "system.shutdown", authToken: ADMIN_TOKEN });
      assert.equal(adminShutdown.ok, true);
      await daemon.server.waitUntilClosed();
    } finally {
      await daemon.close();
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("v0.5 Minimal Integrated Candidate Delivery Barrier: non-compositional V(B+A)=1, V(B+C)=1, V(B+A+C)=0, pins, rowid ordering & GOAL_TERMINAL", async () => {
  const wal = new WalEngine(":memory:", { flushDelayMs: 0 });
  let now = 500_000;
  const clock = () => now;
  const router = createPrimitivesRouter(wal, clock, {
    authMode: "enforce",
    adminTokenSha256: sha256Hex(ADMIN_TOKEN),
  });
  try {
    const builderA = (await router.dispatch("auth.lease", { principal: "builder-a", scopes: ["worker", "reviewer"] }, ADMIN_TOKEN)) as AuthLeaseResult;
    const builderC = (await router.dispatch("auth.lease", { principal: "builder-c", scopes: ["worker"] }, ADMIN_TOKEN)) as AuthLeaseResult;
    const reviewer = (await router.dispatch("auth.lease", { principal: "verifier-1", scopes: ["reviewer"] }, ADMIN_TOKEN)) as AuthLeaseResult;
    const integ = (await router.dispatch("auth.lease", { principal: "integrator-1", scopes: ["integrator"] }, ADMIN_TOKEN)) as AuthLeaseResult;

    await router.dispatch("goal.create", { id: "gd", title: "Delivery Goal", status: "active" }, integ.lease_token);
    await router.dispatch("task.add", { id: "task-a", goal_id: "gd", title: "Branch A" }, integ.lease_token);
    await router.dispatch("task.add", { id: "task-c", goal_id: "gd", title: "Branch C" }, integ.lease_token);

    // Reject flat aliases on register_gate & record_result & evidence._loopd
    await expectErr(router.dispatch("verify.register_gate", { id: "bad", goal_id: "gd", name: "Bad", scope: "integration" }, integ.lease_token), "INVALID_ARGUMENT");
    await expectErr(router.dispatch("verify.record_result", { gate_id: "ga", passed: true, base_sha: SHA_B }, reviewer.lease_token), "INVALID_ARGUMENT");
    await expectErr(router.dispatch("verify.record_result", { gate_id: "ga", passed: true, evidence: { _loopd: {} } }, reviewer.lease_token), "INVALID_ARGUMENT");

    // Register required typed task gates for task-a and task-c (pins repo_id + base_sha)
    await router.dispatch("verify.register_gate", {
      id: "gate-a", goal_id: "gd", task_id: "task-a", name: "Branch A", kind: "automated", required: true, require_independent_reviewer: true,
      spec: { delivery: { scope: "task", repo_id: "local/demo", expected_base_sha: SHA_B, verifier_version: "tests-v1" } },
    }, integ.lease_token);
    await router.dispatch("verify.register_gate", {
      id: "gate-c", goal_id: "gd", task_id: "task-c", name: "Branch C", kind: "automated", required: true,
      spec: { delivery: { scope: "task", repo_id: "local/demo", expected_base_sha: SHA_B, verifier_version: "tests-v1" } },
    }, integ.lease_token);

    // Pin immutability: registering a gate with a different base or repo fails!
    const pinErr = await expectErr(router.dispatch("verify.register_gate", {
      id: "gate-bad-pin", goal_id: "gd", name: "Wrong Base", kind: "automated",
      spec: { delivery: { scope: "integration", repo_id: "local/demo", expected_base_sha: SHA_A } },
    }, integ.lease_token), "GATE_FAILED");
    assert.equal(pinErr.details?.["reason"], "BASE_MISMATCH");

    const candA: CandidateManifest = { repo_id: "local/demo", base_sha: SHA_B, candidate_sha: SHA_A, artifact_digest: DIG_A, verifier_version: "tests-v1" };
    const candC: CandidateManifest = { repo_id: "local/demo", base_sha: SHA_B, candidate_sha: SHA_C, artifact_digest: DIG_C, verifier_version: "tests-v1" };

    // Complete task-a: omitting candidate fails CANDIDATE_REQUIRED; leaf forbids integration_of; valid leaf succeeds
    const la = (await router.dispatch("lease.acquire", { resource_key: "task:task-a", ttl_ms: 10_000 }, builderA.lease_token)) as { lease: { fencing_token: number } };
    await router.dispatch("task.claim", { id: "task-a", fencing_token: la.lease.fencing_token }, builderA.lease_token);
    const reqCandErr = await expectErr(router.dispatch("task.complete", { id: "task-a", fencing_token: la.lease.fencing_token }, builderA.lease_token), "GATE_FAILED");
    assert.equal(reqCandErr.details?.["reason"], "CANDIDATE_REQUIRED");
    await expectErr(router.dispatch("task.complete", { id: "task-a", fencing_token: la.lease.fencing_token, candidate: { ...candA, integration_of: [{ task_id: "task-a", candidate_sha: SHA_A }] } }, builderA.lease_token), "INVALID_ARGUMENT");
    const doneA = (await router.dispatch("task.complete", { id: "task-a", fencing_token: la.lease.fencing_token, candidate: candA }, builderA.lease_token)) as { task: TaskRecord; candidate: CandidateManifest };
    assert.deepEqual(doneA.candidate, candA);
    assert.deepEqual(doneA.task.candidate, candA);

    // Complete task-c
    const lc = (await router.dispatch("lease.acquire", { resource_key: "task:task-c", ttl_ms: 10_000 }, builderC.lease_token)) as { lease: { fencing_token: number } };
    await router.dispatch("task.claim", { id: "task-c", fencing_token: lc.lease.fencing_token }, builderC.lease_token);
    await router.dispatch("task.complete", { id: "task-c", fencing_token: lc.lease.fencing_token, candidate: candC }, builderC.lease_token);

    // Self-review forbidden even though builder-a holds reviewer scope!
    const selfRevErr = await expectErr(router.dispatch("verify.record_result", {
      gate_id: "gate-a", passed: true, subject_sha: SHA_A, candidate: candA, artifact_refs: [`artifact://sha256/${DIG_A}`],
    }, builderA.lease_token), "GATE_FAILED");
    assert.equal(selfRevErr.details?.["reason"], "SELF_REVIEW_FORBIDDEN");

    // Independent verifier records passing branch results V(B+A)=1 and V(B+C)=1
    await router.dispatch("verify.record_result", {
      gate_id: "gate-a", passed: true, subject_sha: SHA_A, candidate: candA, artifact_refs: [`artifact://sha256/${DIG_A}`],
    }, reviewer.lease_token);
    await router.dispatch("verify.record_result", {
      gate_id: "gate-c", passed: true, subject_sha: SHA_C, candidate: candC, artifact_refs: [`artifact://sha256/${DIG_C}`],
    }, reviewer.lease_token);

    // Task-specific evaluation passes for task-a
    const evalA = (await router.dispatch("verify.evaluate", { goal_id: "gd", task_id: "task-a" }, reviewer.lease_token)) as VerifierEvaluationRecord;
    assert.equal(evalA.passed, true);
    assert.deepEqual(evalA.candidate, candA);

    // Enter verifying
    await router.dispatch("goal.transition", { id: "gd", to_status: "verifying" }, integ.lease_token);

    const candM: CandidateManifest = {
      repo_id: "local/demo", base_sha: SHA_B, candidate_sha: SHA_M, artifact_digest: DIG_M, verifier_version: "tests-v1",
      integration_of: [{ task_id: "task-a", candidate_sha: SHA_A }, { task_id: "task-c", candidate_sha: SHA_C }],
    };

    // Without integration gate -> INTEGRATION_GATE_REQUIRED (strict:false CANNOT bypass!)
    const noIntErr = await expectErr(router.dispatch("verify.evaluate", {
      goal_id: "gd", expected_base_sha: SHA_B, expected_subject_sha: SHA_M, candidate: candM, strict: false,
    }, integ.lease_token), "GATE_FAILED");
    assert.equal(noIntErr.details?.["reason"], "INTEGRATION_GATE_REQUIRED");

    // Register required integration gate -> missing result -> RESULT_MISSING
    await router.dispatch("verify.register_gate", {
      id: "gate-int", goal_id: "gd", name: "Integrated Tests", kind: "automated", required: true, require_independent_reviewer: true,
      spec: { delivery: { scope: "integration", repo_id: "local/demo", expected_base_sha: SHA_B, verifier_version: "tests-v1" } },
    }, integ.lease_token);
    const missErr = await expectErr(router.dispatch("verify.evaluate", {
      goal_id: "gd", expected_base_sha: SHA_B, expected_subject_sha: SHA_M, candidate: candM,
    }, integ.lease_token), "GATE_FAILED");
    assert.equal(missErr.details?.["reason"], "RESULT_MISSING");

    // Missing delivery inputs -> DELIVERY_INPUT_REQUIRED; wrong integration_of -> INPUTS_MISMATCH
    const inpReq = await expectErr(router.dispatch("goal.transition", { id: "gd", to_status: "completed" }, integ.lease_token), "GATE_FAILED");
    assert.equal(inpReq.details?.["reason"], "DELIVERY_INPUT_REQUIRED");
    const badInputs = await expectErr(router.dispatch("verify.evaluate", {
      goal_id: "gd", expected_base_sha: SHA_B, expected_subject_sha: SHA_M,
      candidate: { ...candM, integration_of: [{ task_id: "task-a", candidate_sha: SHA_A }] },
    }, integ.lease_token), "GATE_FAILED");
    assert.equal(badInputs.details?.["reason"], "INPUTS_MISMATCH");

    // Non-compositional failure: record V(B+A+C) = 0 -> blocks evaluate AND completion with RESULT_FAILED!
    const failInt = (await router.dispatch("verify.record_result", {
      gate_id: "gate-int", passed: false, subject_sha: SHA_M, candidate: candM, artifact_refs: [`artifact://sha256/${DIG_M}`],
    }, reviewer.lease_token)) as { result: VerifierResultRecord };
    assert.equal(failInt.result.passed, false);
    const blockedErr = await expectErr(router.dispatch("goal.transition", {
      id: "gd", to_status: "completed", expected_base_sha: SHA_B, expected_subject_sha: SHA_M, candidate: candM,
    }, integ.lease_token), "GATE_FAILED");
    assert.equal(blockedErr.details?.["reason"], "RESULT_FAILED");

    // Pass at t=600_000, then negative result at LOWER wall clock t=400_000 -> rowid DESC invalidates prior pass!
    now = 600_000;
    await router.dispatch("verify.record_result", {
      gate_id: "gate-int", passed: true, subject_sha: SHA_M, candidate: candM, artifact_refs: [`artifact://sha256/${DIG_M}`],
    }, reviewer.lease_token);
    now = 400_000;
    await router.dispatch("verify.record_result", {
      gate_id: "gate-int", passed: false, subject_sha: SHA_M, candidate: candM, artifact_refs: [`artifact://sha256/${DIG_M}`],
    }, reviewer.lease_token);
    const rollbackErr = await expectErr(router.dispatch("verify.evaluate", {
      goal_id: "gd", expected_base_sha: SHA_B, expected_subject_sha: SHA_M, candidate: candM,
    }, integ.lease_token), "GATE_FAILED");
    assert.equal(rollbackErr.details?.["reason"], "RESULT_FAILED");

    // Repaired integrated candidate M2 passes verification and completes goal atomically!
    const candM2: CandidateManifest = { ...candM, candidate_sha: SHA_M2, artifact_digest: DIG_M2 };
    await router.dispatch("verify.record_result", {
      gate_id: "gate-int", passed: true, subject_sha: SHA_M2, candidate: candM2, artifact_refs: [`artifact://sha256/${DIG_M2}`],
    }, reviewer.lease_token);
    // Passing M2 cannot authorize M -> SUBJECT_MISMATCH!
    const wrongSubj = await expectErr(router.dispatch("goal.transition", {
      id: "gd", to_status: "completed", expected_base_sha: SHA_B, expected_subject_sha: SHA_M, candidate: candM,
    }, integ.lease_token), "GATE_FAILED");
    assert.equal(wrongSubj.details?.["reason"], "SUBJECT_MISMATCH");

    const completed = (await router.dispatch("goal.transition", {
      id: "gd", to_status: "completed", expected_base_sha: SHA_B, expected_subject_sha: SHA_M2, candidate: candM2,
    }, integ.lease_token)) as { goal: GoalRecord; candidate: CandidateManifest };
    assert.equal(completed.goal.status, "completed");
    assert.deepEqual(completed.candidate, candM2);
    assert.deepEqual(completed.goal.candidate, candM2);

    // Late mutations on completed delivery goal fail with CONFLICT/GOAL_TERMINAL
    const term1 = await expectErr(router.dispatch("task.add", { id: "t-late", goal_id: "gd", title: "Late" }, integ.lease_token), "CONFLICT");
    assert.equal(term1.details?.["reason"], "GOAL_TERMINAL");
    const term2 = await expectErr(router.dispatch("verify.register_gate", { id: "g-late", goal_id: "gd", name: "Late" }, integ.lease_token), "CONFLICT");
    assert.equal(term2.details?.["reason"], "GOAL_TERMINAL");
    const term3 = await expectErr(router.dispatch("verify.record_result", {
      gate_id: "gate-int", passed: false, subject_sha: SHA_M2, candidate: candM2, artifact_refs: [`artifact://sha256/${DIG_M2}`],
    }, reviewer.lease_token), "CONFLICT");
    assert.equal(term3.details?.["reason"], "GOAL_TERMINAL");
  } finally {
    router.dispose?.();
    await wal.close();
  }
});

test("v0.5 Sec 5.2/5.8/5.9: conservative debit without double-count, worktree_path, Schema v5 repair/refusal & UDS unterminated fragment", async () => {
  const dir = makeTempDir("ld-sec5-");
  try {
    // 1. Explicit turn.settle(outcome_unknown) conservative debit does NOT double-count prior spend + persists worktree_path
    const { wal, router } = createWalEnv(100_000);
    try {
      await router.dispatch("goal.create", { id: "g1", title: "Debit", status: "active" });
      await router.dispatch("budget.configure", { goal_id: "g1", limit_units: 100 });
      await router.dispatch("turn.begin", { id: "t-u", goal_id: "g1", agent_id: "w1" });
      await router.dispatch("budget.admit", { goal_id: "g1", turn_id: "t-u", units: 40, reserve: true, effect_id: "r1" });
      // Spend 15 WITHOUT settling r1 (via a separate unlinked spend on same turn? Note budget.spend with turn_id settles active reservations, so test direct reservation_effect_id vs unlinked):
      // Reserve 20 + 30 on same turn, spend 20 via r1, then settle outcome_unknown -> charges ONLY remaining 30 (total spent = 50, NOT 70)!
      await router.dispatch("budget.admit", { goal_id: "g1", turn_id: "t-u", units: 30, reserve: true, effect_id: "r2" });
      await router.dispatch("budget.spend", { goal_id: "g1", turn_id: "t-u", reservation_effect_id: "r1", effect_id: "sp1", units: 25 });

      // Relative worktree_path rejected
      await expectErr(router.dispatch("turn.settle", {
        turn_id: "t-u", effect_id: "s-bad", status: "outcome_unknown", worktree_path: "relative/path",
      }), "INVALID_ARGUMENT");

      const settled = (await router.dispatch("turn.settle", {
        turn_id: "t-u", effect_id: "s-ok", status: "outcome_unknown", failure_class: "preserve_failed", worktree_path: "/abs/wt/run1",
      })) as { turn: TurnRecord };
      assert.equal(settled.turn.worktree_path, "/abs/wt/run1");

      // Unlinked prior spend + active reservation on outcome_unknown: credits prior spend without double-counting!
      await router.dispatch("turn.begin", { id: "t-u2", goal_id: "g1", agent_id: "w1" });
      await router.dispatch("budget.spend", { goal_id: "g1", turn_id: "t-u2", effect_id: "sp-unlinked", units: 15 });
      await router.dispatch("budget.admit", { goal_id: "g1", turn_id: "t-u2", units: 25, reserve: true, effect_id: "r-after" });
      await router.dispatch("turn.settle", { turn_id: "t-u2", effect_id: "s-u2", status: "outcome_unknown" });
      const b2 = (await router.dispatch("budget.status", { goal_id: "g1" })) as { budget: { spent_units: number; reserved_units: number } };
      assert.equal(b2.budget.spent_units, 55 + 25); // 15 unlinked + (25-15)=10 conservative charge = 25 total for t-u2!
      assert.equal(b2.budget.reserved_units, 0);
    } finally {
      await wal.close();
    }

    // 2. Schema v5 migration backfills last_owner (verified=0), repairs exhausted pending tasks, and refuses unrecognized DB
    const migPath = path.join(dir, "v4_repair.sqlite");
    const db = new DatabaseSync(migPath);
    initSchema(db);
    // Simulate a legacy v4 DB (user_version=4) with an exhausted pending task & unbackfilled last_owner
    db.prepare("INSERT INTO goals (id, title, status, created_at_ms, updated_at_ms) VALUES ('g1', 'G', 'active', 1, 1)").run();
    db.prepare("INSERT INTO tasks (id, goal_id, title, status, owner, last_owner, attempt_count, max_attempts, version, created_at_ms, updated_at_ms) VALUES ('t-exh', 'g1', 'Exh', 'pending', 'w-old', NULL, 3, 3, 2, 1, 1)").run();
    db.exec("PRAGMA user_version = 4;");
    migrateSchema(db);
    const repaired = db.prepare("SELECT status, owner, last_owner, last_owner_verified, version FROM tasks WHERE id = 't-exh'").get() as {
      status: string; owner: string | null; last_owner: string | null; last_owner_verified: number; version: number;
    };
    assert.equal(repaired.status, "failed");
    assert.equal(repaired.owner, null);
    assert.equal(repaired.last_owner, "w-old");
    assert.equal(repaired.last_owner_verified, 0);
    assert.equal(repaired.version, 3);
    db.close();

    // Unrecognized non-empty database MUST be refused before mutation!
    const foreignDb = new DatabaseSync(path.join(dir, "foreign.sqlite"));
    foreignDb.exec("CREATE TABLE unrelated_app (k TEXT PRIMARY KEY);");
    assert.throws(() => initSchema(foreignDb), /unrecognized non-empty database/i);
    assert.throws(() => migrateSchema(foreignDb), /unrecognized non-empty database/i);
    foreignDb.close();

    // 3. UDS allowHalfOpen: unterminated trailing fragment MUST NOT be executed!
    const fragSock = path.join(dir, "frag.sock");
    let dispatchCount = 0;
    const srv = new UdsServer({
      socketPath: fragSock,
      dispatch: async () => { dispatchCount += 1; return { ok: true }; },
    });
    await srv.start();
    try {
      await new Promise<void>((resolve, reject) => {
        const sock = net.createConnection({ path: fragSock });
        sock.once("connect", () => {
          // Send valid JSON WITHOUT trailing newline and immediately close write half!
          sock.end(JSON.stringify({ id: "unterm-1", method: "task.get", params: {} }));
        });
        sock.on("data", () => { /* ignore */ });
        sock.once("end", () => resolve());
        sock.once("error", reject);
      });
      assert.equal(dispatchCount, 0, "Unterminated trailing NDJSON fragment must never be executed");
    } finally {
      await srv.close();
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("v0.5 Gate 1 S2-1..S2-7 regressions: retroactive delivery, pending exits, lease fencing, digests, exhausted fatal, strict untrimmed inputs & reset_attempts scope", async () => {
  const { wal, router, advanceClock } = createWalEnv(200_000);
  try {
    // S2-1: Retroactive delivery activation on a completed legacy goal -> CONFLICT/GOAL_TERMINAL
    await router.dispatch("goal.create", { id: "g-leg", title: "Legacy", status: "active" });
    await router.dispatch("task.add", { id: "t-leg", goal_id: "g-leg", title: "Claimed legacy" });
    await router.dispatch("task.claim", { id: "t-leg", owner: "w1" });
    await router.dispatch("verify.register_gate", { id: "gt-leg", goal_id: "g-leg", name: "Auto" });
    await router.dispatch("verify.record_result", { gate_id: "gt-leg", passed: true });
    await router.dispatch("goal.transition", { id: "g-leg", to_status: "verifying" });
    await router.dispatch("goal.transition", { id: "g-leg", to_status: "completed" });
    const leafCand: CandidateManifest = { repo_id: "local/demo", base_sha: SHA_B, candidate_sha: SHA_A, artifact_digest: DIG_A, verifier_version: "v1" };
    assert.equal((await expectErr(router.dispatch("verify.register_gate", { id: "gt-late", goal_id: "g-leg", name: "Late", spec: { delivery: { scope: "integration", repo_id: "local/demo", expected_base_sha: SHA_B } } }), "CONFLICT")).details?.["reason"], "GOAL_TERMINAL");
    assert.equal((await expectErr(router.dispatch("task.complete", { id: "t-leg", owner: "w1", candidate: leafCand }), "CONFLICT")).details?.["reason"], "GOAL_TERMINAL");
    assert.equal((await expectErr(router.dispatch("verify.record_result", { gate_id: "gt-leg", passed: true, candidate: leafCand }), "CONFLICT")).details?.["reason"], "GOAL_TERMINAL");

    // S2-2: Non-claimed pending/waiting task cooperative exits close running turns & release reservations
    await router.dispatch("goal.create", { id: "g2", title: "S2", status: "active" });
    await router.dispatch("budget.configure", { goal_id: "g2", limit_units: 200 });
    for (const [tid, mode] of [["tp-wait", "wait"], ["tp-fail", "fail"], ["tp-hum", "hum"], ["tp-rq", "requeue"]] as const) {
      await router.dispatch("task.add", { id: tid, goal_id: "g2", title: tid });
      if (mode === "requeue") await router.dispatch("task.wait", { id: tid, status: "waiting_human" });
      await router.dispatch("turn.begin", { id: `turn-${tid}`, goal_id: "g2", task_id: tid, agent_id: "w1" });
      await router.dispatch("budget.admit", { goal_id: "g2", turn_id: `turn-${tid}`, units: 20, reserve: true, effect_id: `res-${tid}` });
      if (mode === "wait") await router.dispatch("task.wait", { id: tid, status: "waiting_human" });
      else if (mode === "fail") await router.dispatch("task.fail", { id: tid, failure_class: "fatal" });
      else if (mode === "requeue") await router.dispatch("task.requeue", { id: tid });
      else {
        await router.dispatch("verify.register_gate", { id: "gh-p", goal_id: "g2", name: "H", kind: "human", task_id: tid });
        await router.dispatch("verify.decide_human", { gate_id: "gh-p", decision: "reject", actor: "admin-1", effect_id: "eff-hp" });
      }
      const st = wal.read((db) => db.prepare("SELECT status, settled_at_ms FROM turns WHERE id = ?").get(`turn-${tid}`) as { status: string; settled_at_ms: number | null });
      assert.equal(st.status, "failed");
      assert.ok(st.settled_at_ms !== null);
    }
    assert.equal(((await router.dispatch("budget.status", { goal_id: "g2" })) as { budget: { reserved_units: number } }).budget.reserved_units, 0);

    // S2-3: Non-canonical lease_resource_key rejected across all task lease ops
    await router.dispatch("task.add", { id: "t-rk", goal_id: "g2", title: "RK" });
    for (const [m, p] of [
      ["task.claim", { id: "t-rk", owner: "w1", lease_resource_key: "task:other" }],
      ["task.complete", { id: "t-rk", owner: "w1", lease_resource_key: "task:other" }],
      ["task.fail", { id: "t-rk", owner: "w1", lease_resource_key: "task:other" }],
      ["task.wait", { id: "t-rk", status: "waiting_human", lease_resource_key: "task:other" }],
      ["task.requeue", { id: "t-rk", lease_resource_key: "task:other" }],
      ["task.supersede", { id: "t-rk", title: "X", lease_resource_key: "task:other" }],
    ] as const) {
      await expectErr(router.dispatch(m, p), "INVALID_ARGUMENT");
    }

    // S2-4 & S2-5: Expired unswept task lease rejected on turn.begin & budget.admit (even without fencing_token);
    //              budget.admit rejects legacy 'active' turn status; digests include verify id & fencing_token!
    await router.dispatch("task.add", { id: "t-fence", goal_id: "g2", title: "Fenced", max_attempts: 1 });
    await router.dispatch("lease.acquire", { resource_key: "task:t-fence", owner: "w1", ttl_ms: 1_000 });
    await router.dispatch("task.claim", { id: "t-fence", owner: "w1", fencing_token: 1 });
    await router.dispatch("turn.begin", { id: "turn-f1", goal_id: "g2", task_id: "t-fence", agent_id: "w1", fencing_token: 1, effect_id: "eff-tb-f" });
    assert.equal((await expectErr(router.dispatch("turn.begin", { id: "turn-f1", goal_id: "g2", task_id: "t-fence", agent_id: "w1", fencing_token: 2, effect_id: "eff-tb-f" }), "CONFLICT")).details?.["reason"], "EFFECT_ID_REUSED");
    await router.dispatch("budget.admit", { goal_id: "g2", turn_id: "turn-f1", units: 10, reserve: true, fencing_token: 1, effect_id: "eff-ba-f" });
    assert.equal((await expectErr(router.dispatch("budget.admit", { goal_id: "g2", turn_id: "turn-f1", units: 10, reserve: true, fencing_token: 2, effect_id: "eff-ba-f" }), "CONFLICT")).details?.["reason"], "EFFECT_ID_REUSED");
    // Stale if_ledger_seq with identical fencing_token still replays!
    assert.equal(((await router.dispatch("budget.admit", { goal_id: "g2", turn_id: "turn-f1", units: 10, reserve: true, fencing_token: 1, effect_id: "eff-ba-f", if_ledger_seq: 0 })) as { replayed: boolean }).replayed, true);

    advanceClock(2_000); // Lease expired, NOT swept!
    assert.equal((await expectErr(router.dispatch("turn.begin", { id: "turn-f2", goal_id: "g2", task_id: "t-fence", agent_id: "w1" }), "LEASE_EXPIRED")).details?.["reason"], "LEASE_NOT_CURRENT");
    assert.equal((await expectErr(router.dispatch("budget.admit", { goal_id: "g2", turn_id: "turn-f1", units: 5, reserve: true, effect_id: "eff-ba-exp" }), "LEASE_EXPIRED")).details?.["reason"], "LEASE_NOT_CURRENT");

    // Legacy 'active' turn status rejected by budget.admit
    await wal.enqueueWrite((db) => { db.prepare("INSERT INTO turns (id, goal_id, agent_id, status, started_at_ms) VALUES ('turn-act', 'g2', 'w1', 'active', 1)").run(); });
    assert.equal((await expectErr(router.dispatch("budget.admit", { goal_id: "g2", turn_id: "turn-act", units: 5, reserve: true, effect_id: "eff-ba-act" }), "CONFLICT")).details?.["reason"], "TURN_NOT_RUNNING");

    // S2-5: verify.record_result same effect_id + different caller id -> CONFLICT/EFFECT_ID_REUSED
    await router.dispatch("verify.register_gate", { id: "gt-id", goal_id: "g2", name: "ID" });
    await router.dispatch("verify.record_result", { id: "vr-1", gate_id: "gt-id", passed: true, effect_id: "eff-vr-id" });
    assert.equal((await expectErr(router.dispatch("verify.record_result", { id: "vr-2", gate_id: "gt-id", passed: true, effect_id: "eff-vr-id" }), "CONFLICT")).details?.["reason"], "EFFECT_ID_REUSED");

    // S2-6: Exhausted fatal task.requeue returns CONFLICT/ATTEMPTS_EXHAUSTED before fatal check
    await router.dispatch("task.add", { id: "t-exfat", goal_id: "g2", title: "Exhausted fatal", max_attempts: 1 });
    await router.dispatch("task.claim", { id: "t-exfat", owner: "w1" });
    await router.dispatch("task.fail", { id: "t-exfat", owner: "w1", failure_class: "fatal" });
    assert.equal((await expectErr(router.dispatch("task.requeue", { id: "t-exfat" }), "CONFLICT")).details?.["reason"], "ATTEMPTS_EXHAUSTED");
  } finally {
    await wal.close();
  }

  // S2-7 & worker reset_attempts=true under enforce mode
  const eWal = new WalEngine(":memory:", { flushDelayMs: 0 });
  const eRouter = createPrimitivesRouter(eWal, () => 300_000, { authMode: "enforce", adminTokenSha256: sha256Hex(ADMIN_TOKEN) });
  try {
    const w = (await eRouter.dispatch("auth.lease", { principal: "worker-1", scopes: ["worker"] }, ADMIN_TOKEN)) as AuthLeaseResult;
    const rev = (await eRouter.dispatch("auth.lease", { principal: "reviewer-1", scopes: ["reviewer"] }, ADMIN_TOKEN)) as AuthLeaseResult;
    const integ = (await eRouter.dispatch("auth.lease", { principal: "integrator-1", scopes: ["integrator"] }, ADMIN_TOKEN)) as AuthLeaseResult;
    await eRouter.dispatch("goal.create", { id: "ge", title: "E", status: "active" }, integ.lease_token);
    await eRouter.dispatch("task.add", { id: "te1", goal_id: "ge", title: "T1", max_attempts: 1 }, integ.lease_token);
    // Flat repo_id alias rejected
    await expectErr(eRouter.dispatch("verify.register_gate", { id: "g-bad", goal_id: "ge", name: "Bad", repo_id: "local/demo" }, integ.lease_token), "INVALID_ARGUMENT");
    await eRouter.dispatch("verify.register_gate", {
      id: "g-t1", goal_id: "ge", task_id: "te1", name: "T1", required: true,
      spec: { delivery: { scope: "task", repo_id: "local/demo", expected_base_sha: SHA_B, verifier_version: "v1" } },
    }, integ.lease_token);
    await eRouter.dispatch("verify.register_gate", { id: "g-hum", goal_id: "ge", name: "Hum", kind: "human" }, integ.lease_token);
    const l = (await eRouter.dispatch("lease.acquire", { resource_key: "task:te1", ttl_ms: 10_000 }, w.lease_token)) as { lease: { fencing_token: number } };
    await eRouter.dispatch("task.claim", { id: "te1", fencing_token: l.lease.fencing_token }, w.lease_token);
    // Worker cannot call task.requeue({ reset_attempts: true }) -> PERMISSION_DENIED/SCOPE_REQUIRED
    assert.equal((await expectErr(eRouter.dispatch("task.requeue", { id: "te1", reset_attempts: true, fencing_token: l.lease.fencing_token }, w.lease_token), "PERMISSION_DENIED")).details?.["reason"], "SCOPE_REQUIRED");
    const c1: CandidateManifest = { repo_id: "local/demo", base_sha: SHA_B, candidate_sha: SHA_A, artifact_digest: DIG_A, verifier_version: "v1" };
    await eRouter.dispatch("task.complete", { id: "te1", fencing_token: l.lease.fencing_token, candidate: c1 }, w.lease_token);
    // Untrimmed subject_sha / expected_base_sha / expected_subject_sha / enforced actor all rejected!
    assert.equal((await expectErr(eRouter.dispatch("verify.record_result", { gate_id: "g-t1", passed: true, subject_sha: ` ${SHA_A} `, candidate: c1, artifact_refs: [`artifact://sha256/${DIG_A}`] }, rev.lease_token), "GATE_FAILED")).details?.["reason"], "SUBJECT_MISMATCH");
    assert.equal((await expectErr(eRouter.dispatch("verify.record_result", { gate_id: "g-t1", passed: true, actor: " reviewer-1 ", subject_sha: SHA_A, candidate: c1, artifact_refs: [`artifact://sha256/${DIG_A}`] }, rev.lease_token), "PERMISSION_DENIED")).details?.["reason"], "PRINCIPAL_MISMATCH");
    assert.equal((await expectErr(eRouter.dispatch("verify.decide_human", { gate_id: "g-hum", decision: "approve", actor: ` ${BOOTSTRAP_PRINCIPAL} `, effect_id: "e-pad-hum" }, ADMIN_TOKEN), "PERMISSION_DENIED")).details?.["reason"], "PRINCIPAL_MISMATCH");
    const cm: CandidateManifest = { ...c1, candidate_sha: SHA_M, artifact_digest: DIG_M, integration_of: [{ task_id: "te1", candidate_sha: SHA_A }] };
    await expectErr(eRouter.dispatch("verify.evaluate", { goal_id: "ge", expected_base_sha: ` ${SHA_B} `, expected_subject_sha: SHA_M, candidate: cm }, integ.lease_token), "INVALID_ARGUMENT");
    await eRouter.dispatch("goal.transition", { id: "ge", to_status: "verifying" }, integ.lease_token);
    await expectErr(eRouter.dispatch("goal.transition", { id: "ge", to_status: "completed", expected_base_sha: SHA_B, expected_subject_sha: ` ${SHA_M} `, candidate: cm }, integ.lease_token), "INVALID_ARGUMENT");
  } finally {
    eRouter.dispose?.();
    await eWal.close();
  }
});
