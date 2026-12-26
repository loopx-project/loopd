import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";

import {
  LedgerWatchHub,
  LoopdError,
  createPrimitivesRouter,
  recordTurnProgress,
  type GoalRecord,
  type LedgerEventRecord,
  type StorageBackend,
  type TaskRecord,
  type VerifierEvaluationRecord,
  type VerifierGateRecord,
  type VerifierResultRecord,
} from "../src/primitives/index.ts";
import { WalEngine, initSchema } from "../src/storage/index.ts";

function createTestEnv(initialTimeMs = 1_000_000) {
  const db = new DatabaseSync(":memory:");
  db.exec("PRAGMA foreign_keys = ON;");
  initSchema(db);

  let nowMs = initialTimeMs;
  const storage: StorageBackend = {
    async enqueueWrite<T>(fn: (d: DatabaseSync) => T): Promise<T> {
      db.exec("SAVEPOINT sp_test");
      try {
        const res = fn(db);
        db.exec("RELEASE sp_test");
        return res;
      } catch (err) {
        db.exec("ROLLBACK TO sp_test");
        db.exec("RELEASE sp_test");
        throw err;
      }
    },
    read<T>(fn: (d: DatabaseSync) => T): T {
      return fn(db);
    },
    stats() {
      return {};
    },
  };

  const clock = () => nowMs;
  const advanceClock = (deltaMs: number) => {
    nowMs += deltaMs;
  };
  const router = createPrimitivesRouter(storage, clock);
  return { db, storage, router, clock, advanceClock };
}

async function expectLoopdError(promise: Promise<unknown>, expectedCode: string): Promise<LoopdError> {
  try {
    await promise;
    assert.fail(`Expected LoopdError(${expectedCode}), but call succeeded`);
  } catch (err) {
    assert.ok(err instanceof LoopdError, `Expected LoopdError, got: ${String(err)}`);
    assert.equal(err.code, expectedCode, `Expected ${expectedCode}, got ${err.code}: ${err.message}`);
    return err;
  }
}

function currentGoalSeq(db: DatabaseSync, goalId: string): number {
  const row = db
    .prepare("SELECT COALESCE(MAX(seq), 0) AS max_seq FROM ledger_events WHERE goal_id = ?")
    .get(goalId) as { max_seq: number };
  return Number(row.max_seq);
}

test("goal.create & goal.{get,list,transition}: v0.2 fields, circuit breaker config validation, and 9-state waiting transitions", async () => {
  const { router, db } = createTestEnv(10_000);
  try {
    // Reject invalid circuit_breaker_action and negative max_no_progress_turns
    await expectLoopdError(
      router.dispatch("goal.create", { id: "g-bad-cb", title: "Bad CB", spec: { circuit_breaker_action: "explode" } }),
      "INVALID_ARGUMENT",
    );
    await expectLoopdError(
      router.dispatch("goal.create", { id: "g-bad-max", title: "Bad Max", max_no_progress_turns: -1 }),
      "INVALID_ARGUMENT",
    );
    await expectLoopdError(
      router.dispatch("goal.create", { id: "g-bad-spec-max", title: "Bad Spec Max", spec: { max_no_progress_turns: -2 } }),
      "INVALID_ARGUMENT",
    );
    await expectLoopdError(
      router.dispatch("goal.create", { id: "g-bad-status", title: "Bad Status", status: "waiting_human" }),
      "INVALID_ARGUMENT",
    );

    // Accept max_no_progress_turns from spec and from top-level (top-level overrides spec)
    const c1 = (await router.dispatch("goal.create", {
      id: "g1",
      title: "Spec Configured",
      status: "active",
      spec: { max_no_progress_turns: 3, circuit_breaker_action: "paused" },
    })) as { goal: GoalRecord };
    assert.equal(c1.goal.wait_spec, null);
    assert.equal(c1.goal.max_no_progress_turns, 3);
    assert.equal(c1.goal.no_progress_streak, 0);

    const c2 = (await router.dispatch("goal.create", {
      id: "g2",
      title: "Param Override",
      status: "active",
      max_no_progress_turns: 5,
      spec: { max_no_progress_turns: 2, circuit_breaker_action: "waiting_human" },
    })) as { goal: GoalRecord };
    assert.equal(c2.goal.max_no_progress_turns, 5);

    // Zombie wait rejection: waiting_external requires non-empty wait_spec with resume_at_ms, condition, or reason
    await expectLoopdError(
      router.dispatch("goal.transition", { id: "g1", to_status: "waiting_external" }),
      "INVALID_ARGUMENT",
    );
    await expectLoopdError(
      router.dispatch("goal.transition", { id: "g1", to_status: "waiting_external", wait_spec: {} }),
      "INVALID_ARGUMENT",
    );
    await expectLoopdError(
      router.dispatch("goal.transition", { id: "g1", to_status: "waiting_external", wait_spec: { gate_id: "only-gate" } }),
      "INVALID_ARGUMENT",
    );
    await expectLoopdError(
      router.dispatch("goal.transition", { id: "g1", to_status: "waiting_external", wait_spec: { resume_at_ms: 0 } }),
      "INVALID_ARGUMENT",
    );

    // Valid active -> waiting_external -> waiting_human -> waiting_external -> paused -> waiting_human -> active
    const tExt = (await router.dispatch("goal.transition", {
      id: "g1",
      to_status: "waiting_external",
      wait_spec: { resume_at_ms: 50_000, reason: "rate_limit_cooldown" },
    })) as { goal: GoalRecord };
    assert.equal(tExt.goal.status, "waiting_external");
    assert.deepEqual(tExt.goal.wait_spec, { resume_at_ms: 50_000, reason: "rate_limit_cooldown" });

    // goal.get & goal.list preserve v0.2 fields and filter by waiting_external
    const gotExt = (await router.dispatch("goal.get", { id: "g1" })) as { goal: GoalRecord };
    assert.deepEqual(gotExt.goal.wait_spec, { resume_at_ms: 50_000, reason: "rate_limit_cooldown" });
    assert.equal(gotExt.goal.max_no_progress_turns, 3);

    const listedExt = (await router.dispatch("goal.list", { status: "waiting_external" })) as { goals: GoalRecord[] };
    assert.deepEqual(listedExt.goals.map((g) => g.id), ["g1"]);
    assert.deepEqual(listedExt.goals[0]!.wait_spec, { resume_at_ms: 50_000, reason: "rate_limit_cooldown" });

    // waiting_external -> waiting_human (wait_spec optional)
    const tHuman = (await router.dispatch("goal.transition", {
      id: "g1",
      to_status: "waiting_human",
      wait_spec: { gate_id: "gate-review", reason: "need approval" },
    })) as { goal: GoalRecord };
    assert.equal(tHuman.goal.status, "waiting_human");
    assert.deepEqual(tHuman.goal.wait_spec, { gate_id: "gate-review", reason: "need approval" });

    // waiting_human -> paused clears wait_spec
    const tPaused = (await router.dispatch("goal.transition", { id: "g1", to_status: "paused" })) as { goal: GoalRecord };
    assert.equal(tPaused.goal.status, "paused");
    assert.equal(tPaused.goal.wait_spec, null);

    // paused -> waiting_external (with condition) -> active clears wait_spec
    const tPausedExt = (await router.dispatch("goal.transition", {
      id: "g1",
      to_status: "waiting_external",
      wait_spec: { condition: "pr_merged" },
    })) as { goal: GoalRecord };
    assert.equal(tPausedExt.goal.status, "waiting_external");
    assert.deepEqual(tPausedExt.goal.wait_spec, { condition: "pr_merged" });

    const tActive = (await router.dispatch("goal.transition", { id: "g1", to_status: "active" })) as { goal: GoalRecord };
    assert.equal(tActive.goal.status, "active");
    assert.equal(tActive.goal.wait_spec, null);

    // verifying -> waiting_human (omitted wait_spec allowed) -> waiting_external -> failed
    await router.dispatch("goal.transition", { id: "g1", to_status: "verifying" });
    const tVerHuman = (await router.dispatch("goal.transition", { id: "g1", to_status: "waiting_human" })) as { goal: GoalRecord };
    assert.equal(tVerHuman.goal.status, "waiting_human");
    assert.equal(tVerHuman.goal.wait_spec, null);

    const tHumanExt = (await router.dispatch("goal.transition", {
      id: "g1",
      to_status: "waiting_external",
      wait_spec: { reason: "upstream deploy" },
    })) as { goal: GoalRecord };
    assert.equal(tHumanExt.goal.status, "waiting_external");

    const tFailed = (await router.dispatch("goal.transition", { id: "g1", to_status: "failed" })) as { goal: GoalRecord };
    assert.equal(tFailed.goal.status, "failed");
    assert.equal(tFailed.goal.wait_spec, null);
  } finally {
    db.close();
  }
});

test("goal.transition resets no_progress_streak when waking from waiting_human or paused to active", async () => {
  const { router, db } = createTestEnv(20_000);
  try {
    // 1. Circuit breaker trips into waiting_human
    await router.dispatch("goal.create", {
      id: "g-cb-human",
      title: "Breaker Human",
      status: "active",
      max_no_progress_turns: 2,
      spec: { circuit_breaker_action: "waiting_human" },
    });
    recordTurnProgress(db, "g-cb-human", "turn-1", false, 20_100);
    const tripped = recordTurnProgress(db, "g-cb-human", "turn-2", false, 20_200);
    assert.equal(tripped.tripped, true);
    assert.equal(tripped.action, "waiting_human");

    const beforeWake = (await router.dispatch("goal.get", { id: "g-cb-human" })) as { goal: GoalRecord };
    assert.equal(beforeWake.goal.status, "waiting_human");
    assert.equal(beforeWake.goal.no_progress_streak, 2);
    assert.ok(beforeWake.goal.wait_spec !== null);

    const woken = (await router.dispatch("goal.transition", { id: "g-cb-human", to_status: "active" })) as { goal: GoalRecord };
    assert.equal(woken.goal.status, "active");
    assert.equal(woken.goal.no_progress_streak, 0);
    assert.equal(woken.goal.wait_spec, null);

    // 2. Circuit breaker trips into paused -> wake to active resets streak
    await router.dispatch("goal.create", {
      id: "g-cb-paused",
      title: "Breaker Paused",
      status: "active",
      max_no_progress_turns: 2,
      spec: { circuit_breaker_action: "paused" },
    });
    recordTurnProgress(db, "g-cb-paused", "turn-3", false, 20_300);
    const trippedPaused = recordTurnProgress(db, "g-cb-paused", "turn-4", false, 20_400);
    assert.equal(trippedPaused.tripped, true);
    assert.equal(trippedPaused.action, "paused");

    const wokenPaused = (await router.dispatch("goal.transition", { id: "g-cb-paused", to_status: "active" })) as { goal: GoalRecord };
    assert.equal(wokenPaused.goal.status, "active");
    assert.equal(wokenPaused.goal.no_progress_streak, 0);

    // 3. waiting_external -> active clears wait_spec without wiping unrelated streak
    recordTurnProgress(db, "g-cb-paused", "turn-5", false, 20_500);
    await router.dispatch("goal.transition", {
      id: "g-cb-paused",
      to_status: "waiting_external",
      wait_spec: { reason: "cooldown" },
    });
    const backFromExt = (await router.dispatch("goal.transition", { id: "g-cb-paused", to_status: "active" })) as { goal: GoalRecord };
    assert.equal(backFromExt.goal.status, "active");
    assert.equal(backFromExt.goal.wait_spec, null);
    assert.equal(backFromExt.goal.no_progress_streak, 1);
  } finally {
    db.close();
  }
});

test("if_ledger_seq freshness enforcement on goal.transition, verify.register_gate, and verify.record_result", async () => {
  const { router, db } = createTestEnv(30_000);
  try {
    await router.dispatch("goal.create", { id: "g1", title: "Freshness Goal" });
    const seq1 = currentGoalSeq(db, "g1");

    // Fresh goal.transition succeeds
    await router.dispatch("goal.transition", { id: "g1", to_status: "active", if_ledger_seq: seq1 });
    const seq2 = currentGoalSeq(db, "g1");
    assert.ok(seq2 > seq1);

    // Stale goal.transition fails with CONFLICT
    const errGoal = await expectLoopdError(
      router.dispatch("goal.transition", { id: "g1", to_status: "paused", if_ledger_seq: seq1 }),
      "CONFLICT",
    );
    assert.equal(errGoal.details?.["expected_seq"], seq1);
    assert.equal(errGoal.details?.["current_seq"], seq2);

    // Stale verify.register_gate fails with CONFLICT; fresh succeeds
    await expectLoopdError(
      router.dispatch("verify.register_gate", { id: "gate-1", goal_id: "g1", name: "CI", if_ledger_seq: seq1 }),
      "CONFLICT",
    );
    await router.dispatch("verify.register_gate", { id: "gate-1", goal_id: "g1", name: "CI", if_ledger_seq: seq2 });
    const seq3 = currentGoalSeq(db, "g1");

    // Stale verify.record_result fails with CONFLICT; fresh succeeds and returns v0.2 fields
    await expectLoopdError(
      router.dispatch("verify.record_result", { gate_id: "gate-1", passed: true, if_ledger_seq: seq2 }),
      "CONFLICT",
    );
    const rec = (await router.dispatch("verify.record_result", {
      gate_id: "gate-1",
      passed: true,
      if_ledger_seq: seq3,
    })) as { result: VerifierResultRecord };
    assert.equal(rec.result.passed, true);
    assert.equal(rec.result.decision, null);
    assert.equal(rec.result.actor, null);
    assert.equal(rec.result.note, null);
    assert.equal(rec.result.effect_id, null);
  } finally {
    db.close();
  }
});

test("verify.register_gate & verify.evaluate: kind, task_id validation, task_id filter, and fail-closed human gate on verifying -> completed", async () => {
  const { router, db } = createTestEnv(40_000);
  try {
    await router.dispatch("goal.create", { id: "g1", title: "Gated Goal", status: "active" });
    await router.dispatch("goal.create", { id: "g2", title: "Other Goal", status: "active" });
    await router.dispatch("task.add", { id: "t1", goal_id: "g1", title: "Task 1" });
    await router.dispatch("task.add", { id: "t-other", goal_id: "g2", title: "Other Task" });

    // Invalid kind, missing task_id, cross-goal task_id rejected
    await expectLoopdError(
      router.dispatch("verify.register_gate", { goal_id: "g1", name: "Bad", kind: "robot" }),
      "INVALID_ARGUMENT",
    );
    await expectLoopdError(
      router.dispatch("verify.register_gate", { goal_id: "g1", name: "MissingTask", task_id: "nope" }),
      "NOT_FOUND",
    );
    await expectLoopdError(
      router.dispatch("verify.register_gate", { goal_id: "g1", name: "WrongGoal", task_id: "t-other" }),
      "INVALID_ARGUMENT",
    );

    const gAuto = (await router.dispatch("verify.register_gate", {
      id: "gate-auto",
      goal_id: "g1",
      name: "Unit Tests",
      required: true,
    })) as { gate: VerifierGateRecord };
    assert.equal(gAuto.gate.kind, "automated");
    assert.equal(gAuto.gate.task_id, null);

    const gHumanGoal = (await router.dispatch("verify.register_gate", {
      id: "gate-human-goal",
      goal_id: "g1",
      name: "Release Signoff",
      kind: "human",
      required: true,
    })) as { gate: VerifierGateRecord };
    assert.equal(gHumanGoal.gate.kind, "human");
    assert.equal(gHumanGoal.gate.task_id, null);

    const gHumanTask = (await router.dispatch("verify.register_gate", {
      id: "gate-human-task",
      goal_id: "g1",
      name: "Migration Review",
      kind: "human",
      task_id: "t1",
      required: true,
    })) as { gate: VerifierGateRecord };
    assert.equal(gHumanTask.gate.kind, "human");
    assert.equal(gHumanTask.gate.task_id, "t1");

    // Automated gate passes, but required human gates are still missing -> fail closed
    await router.dispatch("verify.record_result", { gate_id: "gate-auto", passed: true });
    await router.dispatch("goal.transition", { id: "g1", to_status: "verifying" });

    const evalAll = (await router.dispatch("verify.evaluate", { goal_id: "g1" })) as VerifierEvaluationRecord;
    assert.equal(evalAll.passed, false);
    assert.equal(evalAll.required_total, 3);
    assert.equal(evalAll.required_passed, 1);
    assert.deepEqual(evalAll.missing_gates, ["gate-human-goal", "gate-human-task"]);
    assert.equal(evalAll.gates[0]!.kind, "automated");
    assert.equal(evalAll.gates[0]!.task_id, null);
    assert.equal(evalAll.gates[1]!.kind, "human");
    assert.equal(evalAll.gates[2]!.kind, "human");
    assert.equal(evalAll.gates[2]!.task_id, "t1");

    // task_id filter evaluates ONLY gates for t1
    const evalTaskOnly = (await router.dispatch("verify.evaluate", { goal_id: "g1", task_id: "t1" })) as VerifierEvaluationRecord;
    assert.equal(evalTaskOnly.passed, false);
    assert.equal(evalTaskOnly.required_total, 1);
    assert.deepEqual(evalTaskOnly.gates.map((g) => g.gate_id), ["gate-human-task"]);

    // verifying -> completed MUST fail with GATE_FAILED while human gates are missing
    await expectLoopdError(
      router.dispatch("goal.transition", { id: "g1", to_status: "completed" }),
      "GATE_FAILED",
    );

    // Approve task-level human gate -> task-only eval passes, but goal-level eval still blocked by gate-human-goal
    await router.dispatch("verify.decide_human", {
      gate_id: "gate-human-task",
      decision: "approve",
      actor: "dba-alice",
      effect_id: "eff-approve-t1",
    });
    const evalTaskPass = (await router.dispatch("verify.evaluate", {
      goal_id: "g1",
      task_id: "t1",
      strict: true,
    })) as VerifierEvaluationRecord;
    assert.equal(evalTaskPass.passed, true);

    await expectLoopdError(
      router.dispatch("goal.transition", { id: "g1", to_status: "completed" }),
      "GATE_FAILED",
    );

    // Transition verifying -> waiting_human, then approve goal-level human gate (wakes goal to active)
    await router.dispatch("goal.transition", {
      id: "g1",
      to_status: "waiting_human",
      wait_spec: { gate_id: "gate-human-goal", reason: "awaiting release signoff" },
    });
    const decided = (await router.dispatch("verify.decide_human", {
      gate_id: "gate-human-goal",
      decision: "approve",
      actor: "lead-bob",
      note: "ship it",
      effect_id: "eff-approve-goal",
    })) as { goal: GoalRecord; result: VerifierResultRecord };
    assert.equal(decided.goal.status, "active");
    assert.equal(decided.goal.wait_spec, null);
    assert.equal(decided.result.passed, true);
    assert.equal(decided.result.decision, "approve");

    // Now active -> verifying -> completed SUCCEEDS!
    await router.dispatch("goal.transition", { id: "g1", to_status: "verifying" });
    const done = (await router.dispatch("goal.transition", { id: "g1", to_status: "completed" })) as { goal: GoalRecord };
    assert.equal(done.goal.status, "completed");
  } finally {
    db.close();
  }
});

test("verify.decide_human: goal-level approve, reject, redirect (with and without redirect_task) and non-human gate rejection", async () => {
  const { router, db } = createTestEnv(50_000);
  try {
    await router.dispatch("goal.create", {
      id: "g-approve",
      title: "Goal Approve",
      status: "active",
      max_no_progress_turns: 2,
    });
    await router.dispatch("verify.register_gate", { id: "gate-auto", goal_id: "g-approve", name: "Auto", kind: "automated" });
    await router.dispatch("verify.register_gate", { id: "gate-h1", goal_id: "g-approve", name: "Human1", kind: "human" });

    // Non-human gate -> CONFLICT; missing gate -> NOT_FOUND; missing actor/effect_id -> INVALID_ARGUMENT
    await expectLoopdError(
      router.dispatch("verify.decide_human", { gate_id: "gate-auto", decision: "approve", actor: "alice", effect_id: "e0" }),
      "CONFLICT",
    );
    await expectLoopdError(
      router.dispatch("verify.decide_human", { gate_id: "no-gate", decision: "approve", actor: "alice", effect_id: "e0" }),
      "NOT_FOUND",
    );
    await expectLoopdError(
      router.dispatch("verify.decide_human", { gate_id: "gate-h1", decision: "approve", actor: "", effect_id: "e0" }),
      "INVALID_ARGUMENT",
    );
    await expectLoopdError(
      router.dispatch("verify.decide_human", { gate_id: "gate-h1", decision: "approve", actor: "alice", effect_id: "" }),
      "INVALID_ARGUMENT",
    );

    // Trip breaker -> waiting_human with streak=2 -> approve wakes to active and resets streak=0
    recordTurnProgress(db, "g-approve", "t1", false, 50_100);
    recordTurnProgress(db, "g-approve", "t2", false, 50_200);
    const appRes = (await router.dispatch("verify.decide_human", {
      gate_id: "gate-h1",
      decision: "approve",
      actor: "alice",
      note: "keep going",
      effect_id: "eff-g-app",
    })) as { goal: GoalRecord; result: VerifierResultRecord; replayed: boolean };
    assert.equal(appRes.replayed, false);
    assert.equal(appRes.goal.status, "active");
    assert.equal(appRes.goal.wait_spec, null);
    assert.equal(appRes.goal.no_progress_streak, 0);
    assert.equal(appRes.result.actor, "alice");
    assert.equal(appRes.result.note, "keep going");
    assert.equal(appRes.result.effect_id, "eff-g-app");

    // Goal-level reject transitions waiting_human -> failed and clears wait_spec
    await router.dispatch("goal.create", { id: "g-reject", title: "Goal Reject", status: "active" });
    await router.dispatch("verify.register_gate", { id: "gate-h2", goal_id: "g-reject", name: "Human2", kind: "human" });
    await router.dispatch("goal.transition", {
      id: "g-reject",
      to_status: "waiting_human",
      wait_spec: { gate_id: "gate-h2", reason: "risk check" },
    });
    const rejRes = (await router.dispatch("verify.decide_human", {
      gate_id: "gate-h2",
      decision: "reject",
      actor: "sec-ops",
      note: "unsafe",
      effect_id: "eff-g-rej",
    })) as { goal: GoalRecord; result: VerifierResultRecord };
    assert.equal(rejRes.goal.status, "failed");
    assert.equal(rejRes.goal.wait_spec, null);
    assert.equal(rejRes.result.passed, false);
    assert.equal(rejRes.result.decision, "reject");

    // Goal-level redirect wakes waiting_human -> active (reset streak) and inserts new pending task
    await router.dispatch("goal.create", {
      id: "g-redir",
      title: "Goal Redirect",
      status: "active",
      max_no_progress_turns: 1,
    });
    await router.dispatch("task.add", { id: "base-task", goal_id: "g-redir", title: "Base" });
    await router.dispatch("verify.register_gate", { id: "gate-h3", goal_id: "g-redir", name: "Human3", kind: "human" });
    recordTurnProgress(db, "g-redir", "turn-np", false, 50_300);

    const redirRes = (await router.dispatch("verify.decide_human", {
      gate_id: "gate-h3",
      decision: "redirect",
      actor: "architect",
      note: "add fallback task",
      effect_id: "eff-g-redir",
      redirect_task: {
        id: "t-fallback",
        title: "Implement fallback",
        payload: { mode: "safe" },
        depends_on: ["base-task"],
        max_attempts: 5,
        not_before_ms: 55_000,
      },
    })) as { goal: GoalRecord; replacement: TaskRecord; result: VerifierResultRecord };
    assert.equal(redirRes.goal.status, "active");
    assert.equal(redirRes.goal.wait_spec, null);
    assert.equal(redirRes.goal.no_progress_streak, 0);
    assert.equal(redirRes.result.passed, false);
    assert.equal(redirRes.result.decision, "redirect");
    assert.equal(redirRes.replacement.id, "t-fallback");
    assert.equal(redirRes.replacement.status, "pending");
    assert.deepEqual(redirRes.replacement.depends_on, ["base-task"]);
    assert.deepEqual(redirRes.replacement.payload, { mode: "safe" });
    assert.equal(redirRes.replacement.max_attempts, 5);
    assert.equal(redirRes.replacement.not_before_ms, 55_000);

    // Goal-level redirect without redirect_task wakes waiting_human -> active without creating replacement
    await router.dispatch("goal.transition", { id: "g-redir", to_status: "waiting_human" });
    const redirNoTask = (await router.dispatch("verify.decide_human", {
      gate_id: "gate-h3",
      decision: "redirect",
      actor: "architect",
      effect_id: "eff-g-redir-notask",
    })) as { goal: GoalRecord; replacement?: TaskRecord };
    assert.equal(redirNoTask.goal.status, "active");
    assert.equal(redirNoTask.replacement, undefined);

    // Goal-level redirect with redirect_task missing title -> INVALID_ARGUMENT
    await expectLoopdError(
      router.dispatch("verify.decide_human", {
        gate_id: "gate-h3",
        decision: "redirect",
        actor: "architect",
        effect_id: "eff-g-redir-notitle",
        redirect_task: { id: "t-notitle" },
      }),
      "INVALID_ARGUMENT",
    );

    // Approving human gate while goal is already verifying keeps goal in verifying and unlocks verifying -> completed
    await router.dispatch("goal.create", { id: "g-ver-direct", title: "Direct Verify", status: "active" });
    await router.dispatch("verify.register_gate", { id: "gh-direct", goal_id: "g-ver-direct", name: "Signoff", kind: "human", required: true });
    await router.dispatch("goal.transition", { id: "g-ver-direct", to_status: "verifying" });
    await expectLoopdError(router.dispatch("goal.transition", { id: "g-ver-direct", to_status: "completed" }), "GATE_FAILED");
    const directApp = (await router.dispatch("verify.decide_human", {
      gate_id: "gh-direct",
      decision: "approve",
      actor: "lead",
      effect_id: "eff-direct-app",
    })) as { goal: GoalRecord };
    assert.equal(directApp.goal.status, "verifying");
    const directDone = (await router.dispatch("goal.transition", { id: "g-ver-direct", to_status: "completed" })) as { goal: GoalRecord };
    assert.equal(directDone.goal.status, "completed");
  } finally {
    db.close();
  }
});

test("verify.decide_human: task-level approve, reject, and redirect with DAG rewiring, cycle rejection, and lease cleanup", async () => {
  const { router, db } = createTestEnv(60_000);
  try {
    await router.dispatch("goal.create", { id: "g1", title: "Task Human Gates", status: "active" });
    await router.dispatch("task.add", { id: "t-up", goal_id: "g1", title: "Upstream" });
    await router.dispatch("task.add", { id: "t-app", goal_id: "g1", title: "Wait Approve" });
    await router.dispatch("task.add", { id: "t-rej", goal_id: "g1", title: "Wait Reject" });
    await router.dispatch("task.add", { id: "t-red", goal_id: "g1", title: "Wait Redirect", depends_on: ["t-up"] });
    await router.dispatch("task.add", { id: "t-down", goal_id: "g1", title: "Downstream", depends_on: ["t-red"] });

    // Place tasks into waiting_human with active leases (simulating Wave 1 task.wait)
    for (const tid of ["t-app", "t-rej", "t-red"]) {
      await router.dispatch("lease.acquire", { resource_key: `task:${tid}`, owner: "w1", ttl_ms: 30_000 });
      db.prepare("UPDATE tasks SET status = 'waiting_human', owner = 'w1', lease_fencing_token = 1, wait_spec_json = ? WHERE id = ?")
        .run('{"reason":"human check"}', tid);
    }

    await router.dispatch("verify.register_gate", { id: "gh-app", goal_id: "g1", name: "App", kind: "human", task_id: "t-app" });
    await router.dispatch("verify.register_gate", { id: "gh-rej", goal_id: "g1", name: "Rej", kind: "human", task_id: "t-rej" });
    await router.dispatch("verify.register_gate", { id: "gh-red", goal_id: "g1", name: "Red", kind: "human", task_id: "t-red" });

    // 1. Task-level approve: waiting_human -> pending, clears wait_spec, bumps version, releases lease preserving fencing_token
    const appOut = (await router.dispatch("verify.decide_human", {
      gate_id: "gh-app",
      decision: "approve",
      actor: "reviewer",
      effect_id: "eff-t-app",
    })) as { task: TaskRecord; result: VerifierResultRecord };
    assert.equal(appOut.task.status, "pending");
    assert.equal(appOut.task.wait_spec, null);
    assert.equal(appOut.task.owner, null);
    assert.equal(appOut.task.version, 2);
    assert.equal(appOut.result.passed, true);
    const leaseApp = db.prepare("SELECT owner, fencing_token FROM leases WHERE resource_key = 'task:t-app'").get() as {
      owner: string | null;
      fencing_token: number;
    };
    assert.equal(leaseApp.owner, null);
    assert.equal(leaseApp.fencing_token, 1);

    // 2. Task-level reject: transitions to failed with last_failure_class='fatal', clears wait_spec, releases lease
    const rejOut = (await router.dispatch("verify.decide_human", {
      gate_id: "gh-rej",
      decision: "reject",
      actor: "reviewer",
      note: "out of scope",
      effect_id: "eff-t-rej",
    })) as { task: TaskRecord; result: VerifierResultRecord };
    assert.equal(rejOut.task.status, "failed");
    assert.equal(rejOut.task.last_failure_class, "fatal");
    assert.equal(rejOut.task.wait_spec, null);
    assert.equal(rejOut.task.version, 2);
    assert.equal(rejOut.result.passed, false);

    // 3. Task-level redirect: rejects missing redirect_task, rejects cyclic redirect atomically, then supersedes & rewires DAG
    await expectLoopdError(
      router.dispatch("verify.decide_human", { gate_id: "gh-red", decision: "redirect", actor: "reviewer", effect_id: "eff-t-red-missing" }),
      "INVALID_ARGUMENT",
    );
    await expectLoopdError(
      router.dispatch("verify.decide_human", {
        gate_id: "gh-red",
        decision: "redirect",
        actor: "reviewer",
        effect_id: "eff-t-red-cycle",
        redirect_task: { id: "t-cyc", title: "Cycle", depends_on: ["t-down"] },
      }),
      "CYCLE_DETECTED",
    );
    // Cyclic failure rolled back cleanly: no receipt or result stored for eff-t-red-cycle
    assert.equal(db.prepare("SELECT 1 FROM idempotency_receipts WHERE effect_id = 'eff-t-red-cycle'").get(), undefined);
    assert.equal(db.prepare("SELECT 1 FROM verifier_results WHERE effect_id = 'eff-t-red-cycle'").get(), undefined);

    const redOut = (await router.dispatch("verify.decide_human", {
      gate_id: "gh-red",
      decision: "redirect",
      actor: "reviewer",
      note: "split task",
      effect_id: "eff-t-red",
      redirect_task: { id: "t-red-v2", title: "Revised Redirect", payload: { step: 2, a: 1 } },
    })) as { task: TaskRecord; replacement: TaskRecord; result: VerifierResultRecord };
    assert.equal(redOut.task.id, "t-red");
    assert.equal(redOut.task.status, "superseded");
    assert.equal(redOut.task.superseded_by, "t-red-v2");
    assert.equal(redOut.task.wait_spec, null);
    assert.equal(redOut.replacement.id, "t-red-v2");
    assert.equal(redOut.replacement.status, "pending");
    assert.deepEqual(redOut.replacement.depends_on, ["t-up"]);

    // Downstream t-down was atomically rewired from t-red -> t-red-v2
    const tDown = (await router.dispatch("task.get", { id: "t-down" })) as { task: TaskRecord };
    assert.deepEqual(tDown.task.depends_on, ["t-red-v2"]);

    // Lease on superseded task released preserving fencing_token=1
    const leaseRed = db.prepare("SELECT owner, fencing_token FROM leases WHERE resource_key = 'task:t-red'").get() as {
      owner: string | null;
      fencing_token: number;
    };
    assert.equal(leaseRed.owner, null);
    assert.equal(leaseRed.fencing_token, 1);

    // Explicit task_id linking existing replacement task (redirect_task.id without title) + cross-goal/missing task_id errors
    await router.dispatch("goal.create", { id: "g-other", title: "Other", status: "active" });
    await router.dispatch("task.add", { id: "t-other-goal", goal_id: "g-other", title: "Foreign" });
    await router.dispatch("task.add", { id: "t-link-old", goal_id: "g1", title: "Old Link" });
    await router.dispatch("task.add", { id: "t-link-existing", goal_id: "g1", title: "Existing Replacement" });
    await router.dispatch("task.add", { id: "t-link-dep", goal_id: "g1", title: "Link Dep", depends_on: ["t-link-old"] });
    await router.dispatch("verify.register_gate", { id: "gh-generic", goal_id: "g1", name: "Generic Human", kind: "human" });

    await expectLoopdError(
      router.dispatch("verify.decide_human", { gate_id: "gh-generic", task_id: "no-such-task", decision: "approve", actor: "r", effect_id: "e-miss-t" }),
      "NOT_FOUND",
    );
    await expectLoopdError(
      router.dispatch("verify.decide_human", { gate_id: "gh-generic", task_id: "t-other-goal", decision: "approve", actor: "r", effect_id: "e-cross-t" }),
      "INVALID_ARGUMENT",
    );

    const linkOut = (await router.dispatch("verify.decide_human", {
      gate_id: "gh-generic",
      task_id: "t-link-old",
      decision: "redirect",
      actor: "reviewer",
      effect_id: "eff-link-existing",
      redirect_task: { id: "t-link-existing" },
    })) as { task: TaskRecord; replacement: TaskRecord };
    assert.equal(linkOut.task.status, "superseded");
    assert.equal(linkOut.task.superseded_by, "t-link-existing");
    assert.equal(linkOut.replacement.id, "t-link-existing");
    const linkDep = (await router.dispatch("task.get", { id: "t-link-dep" })) as { task: TaskRecord };
    assert.deepEqual(linkDep.task.depends_on, ["t-link-existing"]);

    // Regression: task-bound human gate MUST reject mismatched params.task_id (INVALID_ARGUMENT) and never mutate unrelated task
    await router.dispatch("task.add", { id: "tc-1", goal_id: "g1", title: "Bound Task 1" });
    await router.dispatch("task.add", { id: "tc-2", goal_id: "g1", title: "Unrelated Task 2" });
    await router.dispatch("verify.register_gate", { id: "gh-tc-1", goal_id: "g1", name: "Bound Gate", kind: "human", task_id: "tc-1" });
    const mismatchErr = await expectLoopdError(
      router.dispatch("verify.decide_human", {
        gate_id: "gh-tc-1",
        task_id: "tc-2",
        decision: "reject",
        actor: "reviewer",
        effect_id: "eff-mismatch-tc",
      }),
      "INVALID_ARGUMENT",
    );
    assert.equal(mismatchErr.details?.["task_id"], "tc-2");
    assert.equal(mismatchErr.details?.["gate_task_id"], "tc-1");
    const tc1After = (await router.dispatch("task.get", { id: "tc-1" })) as { task: TaskRecord };
    const tc2After = (await router.dispatch("task.get", { id: "tc-2" })) as { task: TaskRecord };
    assert.equal(tc1After.task.status, "pending");
    assert.equal(tc2After.task.status, "pending");
    assert.equal(db.prepare("SELECT 1 FROM verifier_results WHERE effect_id = 'eff-mismatch-tc'").get(), undefined);
    assert.equal(db.prepare("SELECT 1 FROM idempotency_receipts WHERE effect_id = 'eff-mismatch-tc'").get(), undefined);

    // Passing the matching task_id on a task-bound gate succeeds cleanly
    const matchOut = (await router.dispatch("verify.decide_human", {
      gate_id: "gh-tc-1",
      task_id: "tc-1",
      decision: "reject",
      actor: "reviewer",
      effect_id: "eff-match-tc",
    })) as { task: TaskRecord; result: VerifierResultRecord };
    assert.equal(matchOut.task.id, "tc-1");
    assert.equal(matchOut.task.status, "failed");
    assert.equal(matchOut.task.last_failure_class, "fatal");
    assert.equal(((await router.dispatch("task.get", { id: "tc-2" })) as { task: TaskRecord }).task.status, "pending");
  } finally {
    db.close();
  }
});

test("verify.decide_human: effect_id exact replay, conflict replay, and idempotency precedence over stale if_ledger_seq", async () => {
  const { router, db } = createTestEnv(70_000);
  try {
    await router.dispatch("goal.create", { id: "g1", title: "Idempotency Goal", status: "active" });
    await router.dispatch("task.add", { id: "t1", goal_id: "g1", title: "Task 1" });
    await router.dispatch("verify.register_gate", { id: "gh1", goal_id: "g1", name: "Gate 1", kind: "human" });
    await router.dispatch("goal.transition", {
      id: "g1",
      to_status: "waiting_human",
      wait_spec: { gate_id: "gh1" },
    });

    const seqBefore = currentGoalSeq(db, "g1");

    // First call with fresh if_ledger_seq succeeds and advances ledger seq
    const first = (await router.dispatch("verify.decide_human", {
      gate_id: "gh1",
      decision: "redirect",
      actor: "alice",
      note: "pivot",
      effect_id: "eff-idem-1",
      if_ledger_seq: seqBefore,
      redirect_task: { id: "t-new", title: "New Plan", payload: { b: 2, a: 1, nested: { z: "🚀", aa: "中" } } },
    })) as { result: VerifierResultRecord; replacement: TaskRecord; request_digest: string; replayed: boolean };
    assert.equal(first.replayed, false);
    assert.equal(first.replacement.id, "t-new");

    // Advance ledger even further so seqBefore is definitely stale
    await router.dispatch("task.add", { id: "t-extra", goal_id: "g1", title: "Extra" });
    const seqAfter = currentGoalSeq(db, "g1");
    assert.ok(seqAfter > seqBefore);

    const resultsCountBefore = (db.prepare("SELECT COUNT(*) AS cnt FROM verifier_results WHERE gate_id = 'gh1'").get() as { cnt: number }).cnt;
    const eventsCountBefore = (db.prepare("SELECT COUNT(*) AS cnt FROM ledger_events WHERE kind = 'gate.decided'").get() as { cnt: number }).cnt;

    // Exact replay with STALE if_ledger_seq + permuted nested payload keys MUST SUCCEED with replayed: true!
    const replay = (await router.dispatch("verify.decide_human", {
      gate_id: "gh1",
      decision: "redirect",
      actor: "alice",
      note: "pivot",
      effect_id: "eff-idem-1",
      if_ledger_seq: seqBefore,
      redirect_task: { id: "t-new", title: "New Plan", payload: { nested: { aa: "中", z: "🚀" }, a: 1, b: 2 } },
    })) as { result: VerifierResultRecord; replacement: TaskRecord; request_digest: string; replayed: boolean };
    assert.equal(replay.replayed, true);
    assert.equal(replay.request_digest, first.request_digest);
    assert.equal(replay.result.id, first.result.id);
    assert.equal(replay.replacement.id, "t-new");

    // Zero duplicate verifier_results or gate.decided ledger events
    assert.equal((db.prepare("SELECT COUNT(*) AS cnt FROM verifier_results WHERE gate_id = 'gh1'").get() as { cnt: number }).cnt, resultsCountBefore);
    assert.equal((db.prepare("SELECT COUNT(*) AS cnt FROM ledger_events WHERE kind = 'gate.decided'").get() as { cnt: number }).cnt, eventsCountBefore);

    // Same effect_id with DIFFERENT payload/decision -> CONFLICT (even with stale if_ledger_seq)
    await expectLoopdError(
      router.dispatch("verify.decide_human", {
        gate_id: "gh1",
        decision: "approve",
        actor: "alice",
        note: "pivot",
        effect_id: "eff-idem-1",
        if_ledger_seq: seqBefore,
      }),
      "CONFLICT",
    );

    // Brand-new effect_id with STALE if_ledger_seq -> CONFLICT from assertFreshLedger!
    const errStale = await expectLoopdError(
      router.dispatch("verify.decide_human", {
        gate_id: "gh1",
        decision: "approve",
        actor: "alice",
        effect_id: "eff-new-stale",
        if_ledger_seq: seqBefore,
      }),
      "CONFLICT",
    );
    assert.equal(errStale.details?.["expected_seq"], seqBefore);
    assert.equal(errStale.details?.["current_seq"], seqAfter);
  } finally {
    db.close();
  }
});

test("verify.decide_human emits gate.decided and immediately wakes parked LedgerWatchHub via WalEngine.subscribeCommit", async () => {
  const wal = new WalEngine(":memory:", { flushDelayMs: 1 });
  const watchHub = new LedgerWatchHub();
  wal.subscribeCommit(
    (maxSeq) => watchHub.notifyCommit(maxSeq),
    () => watchHub.abortAll("closed"),
  );
  const router = createPrimitivesRouter(wal, () => 80_000, { watchHub });

  try {
    await router.dispatch("goal.create", { id: "g-watch", title: "Watch Gate", status: "active" });
    await router.dispatch("verify.register_gate", { id: "gh-w", goal_id: "g-watch", name: "Human Watch", kind: "human" });
    await router.dispatch("goal.transition", { id: "g-watch", to_status: "waiting_human", wait_spec: { gate_id: "gh-w" } });

    const beforeEvents = (await router.dispatch("turn.ledger", { goal_id: "g-watch" })) as {
      events: LedgerEventRecord[];
      next_seq: number;
    };
    const afterSeq = beforeEvents.next_seq;

    const parked = watchHub.watch({ goal_id: "g-watch", after_seq: afterSeq, timeout_ms: 5_000, limit: 20 }, () =>
      wal.read((db) =>
        (
          db
            .prepare("SELECT seq, goal_id, turn_id, kind, payload_json, digest, created_at_ms FROM ledger_events WHERE goal_id = ? AND seq > ? ORDER BY seq ASC")
            .all("g-watch", afterSeq) as unknown as Array<{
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
    assert.equal(watchHub.activeCount, 1);

    await router.dispatch("verify.decide_human", {
      gate_id: "gh-w",
      decision: "approve",
      actor: "human-ops",
      effect_id: "eff-watch-1",
    });

    const woken = await parked;
    assert.equal(woken.timed_out, false);
    assert.equal(woken.events.length, 1);
    assert.equal(woken.events[0]!.kind, "gate.decided");
    assert.equal(woken.events[0]!.payload["decision"], "approve");
    assert.equal(woken.events[0]!.payload["actor"], "human-ops");
  } finally {
    await wal.close();
  }
});
