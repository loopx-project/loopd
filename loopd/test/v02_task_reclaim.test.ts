import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";

import {
  LoopdError,
  TASK_STATUSES,
  createPrimitivesRouter,
  sha256Hex,
  type StorageBackend,
  type TaskRecord,
} from "../src/primitives/index.ts";
import type { SweepExpiredResult } from "../src/primitives/lease.ts";
import { initSchema } from "../src/storage/index.ts";

function createTestEnv(initialTimeMs = 1_000_000) {
  const db = new DatabaseSync(":memory:");
  db.exec("PRAGMA foreign_keys = ON;");
  initSchema(db);

  let nowMs = initialTimeMs;
  const storage: StorageBackend = {
    async enqueueWrite<T>(fn: (d: DatabaseSync) => T): Promise<T> {
      db.exec("SAVEPOINT sp_v02_task");
      try {
        const res = fn(db);
        db.exec("RELEASE sp_v02_task");
        return res;
      } catch (err) {
        db.exec("ROLLBACK TO sp_v02_task");
        db.exec("RELEASE sp_v02_task");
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
  const setClock = (t: number) => {
    nowMs = t;
  };
  const advanceClock = (deltaMs: number) => {
    nowMs += deltaMs;
  };
  const router = createPrimitivesRouter(storage, clock);
  return { db, router, clock, setClock, advanceClock };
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

function latestGoalSeq(db: DatabaseSync, goalId: string): number {
  const row = db
    .prepare("SELECT COALESCE(MAX(seq), 0) AS max_seq FROM ledger_events WHERE goal_id = ?")
    .get(goalId) as { max_seq: number };
  return Number(row.max_seq);
}

test("task v0.2 fields, not_before_ms gating in task.list(ready_only) & task.claim, and max_attempts enforcement", async () => {
  const { router, db, setClock } = createTestEnv(10_000);
  try {
    assert.deepEqual(TASK_STATUSES, [
      "pending", "claimed", "waiting_external", "waiting_human", "completed", "failed", "superseded",
    ]);
    await router.dispatch("goal.create", { id: "g1", title: "Gating goal", status: "active" });

    // Validation errors on invalid max_attempts / not_before_ms
    await expectLoopdError(
      router.dispatch("task.add", { id: "bad1", goal_id: "g1", title: "Bad", max_attempts: 0 }),
      "INVALID_ARGUMENT",
    );
    await expectLoopdError(
      router.dispatch("task.add", { id: "bad2", goal_id: "g1", title: "Bad", not_before_ms: -1 }),
      "INVALID_ARGUMENT",
    );

    const addedNow = (await router.dispatch("task.add", { id: "t-now", goal_id: "g1", title: "Immediate" })) as { task: TaskRecord };
    assert.equal(addedNow.task.attempt_count, 0);
    assert.equal(addedNow.task.max_attempts, 3);
    assert.equal(addedNow.task.not_before_ms, 0);
    assert.equal(addedNow.task.wait_spec, null);
    assert.equal(addedNow.task.last_failure_class, null);

    const addedFuture = (await router.dispatch("task.add", {
      id: "t-future",
      goal_id: "g1",
      title: "Delayed",
      max_attempts: 1,
      not_before_ms: 15_000,
    })) as { task: TaskRecord };
    assert.equal(addedFuture.task.max_attempts, 1);
    assert.equal(addedFuture.task.not_before_ms, 15_000);

    // Before not_before_ms: excluded from ready_only and rejected on claim
    const readyBefore = (await router.dispatch("task.list", { goal_id: "g1", ready_only: true })) as { tasks: TaskRecord[] };
    assert.deepEqual(readyBefore.tasks.map((t) => t.id), ["t-now"]);
    const claimEarlyErr = await expectLoopdError(
      router.dispatch("task.claim", { id: "t-future", owner: "w1" }),
      "CONFLICT",
    );
    assert.equal(claimEarlyErr.details?.["not_before_ms"], 15_000);

    // At exact not_before_ms: becomes ready and claimable, incrementing attempt_count
    setClock(15_000);
    const readyAt = (await router.dispatch("task.list", { goal_id: "g1", ready_only: true })) as { tasks: TaskRecord[] };
    assert.deepEqual(readyAt.tasks.map((t) => t.id), ["t-future", "t-now"]);

    await router.dispatch("lease.acquire", { resource_key: "task:t-future", owner: "w1", ttl_ms: 1_000 });
    const claimed = (await router.dispatch("task.claim", {
      id: "t-future",
      owner: "w1",
      fencing_token: 1,
    })) as { task: TaskRecord };
    assert.equal(claimed.task.status, "claimed");
    assert.equal(claimed.task.attempt_count, 1);

    // Even after lease expiry and new token acquisition, attempt_count >= max_attempts (1/1) rejects takeover claim
    setClock(17_000);
    await router.dispatch("lease.acquire", { resource_key: "task:t-future", owner: "w2", ttl_ms: 1_000 });
    const exhaustedErr = await expectLoopdError(
      router.dispatch("task.claim", { id: "t-future", owner: "w2", fencing_token: 2 }),
      "CONFLICT",
    );
    assert.equal(exhaustedErr.details?.["attempt_count"], 1);
    assert.equal(exhaustedErr.details?.["max_attempts"], 1);
  } finally {
    db.close();
  }
});

test("task.fail(auto_requeue): retryable exponential backoff, explicit delay/not_before, fatal/unknown/exhaustion, v0.1 compat", async () => {
  const { router, db, setClock, advanceClock } = createTestEnv(100_000);
  try {
    await router.dispatch("goal.create", { id: "g1", title: "Retry goal", status: "active" });

    // 1. Default auto_requeue=false preserves v0.1 behavior even for retryable
    await router.dispatch("task.add", { id: "t-compat", goal_id: "g1", title: "Compat" });
    await router.dispatch("task.claim", { id: "t-compat", owner: "w1" });
    const compatFail = (await router.dispatch("task.fail", {
      id: "t-compat",
      owner: "w1",
      failure_class: "retryable",
      reason: "transient",
    })) as { task: TaskRecord };
    assert.equal(compatFail.task.status, "failed");
    assert.equal(compatFail.task.last_failure_class, "retryable");

    // 2. Auto-requeue retryable with exponential backoff + lease release preserving monotonic fencing_token + cap at 300s
    await router.dispatch("task.add", { id: "t-retry", goal_id: "g1", title: "Retryable", max_attempts: 8 });
    const expectedBackoffs = [5_000, 10_000, 20_000, 40_000, 80_000, 160_000, 300_000];
    let expectedToken = 0;
    for (let i = 0; i < expectedBackoffs.length; i++) {
      const failTime = 100_000 + i * 500_000;
      setClock(failTime);
      expectedToken += 1;
      const l = (await router.dispatch("lease.acquire", { resource_key: "task:t-retry", owner: "w1", ttl_ms: 10_000 })) as {
        lease: { fencing_token: number };
      };
      assert.equal(l.lease.fencing_token, expectedToken);

      const claimed = (await router.dispatch("task.claim", {
        id: "t-retry",
        owner: "w1",
        fencing_token: expectedToken,
      })) as { task: TaskRecord };
      assert.equal(claimed.task.attempt_count, i + 1);

      const failed = (await router.dispatch("task.fail", {
        id: "t-retry",
        owner: "w1",
        fencing_token: expectedToken,
        failure_class: "retryable",
        auto_requeue: true,
        reason: `429-${i}`,
      })) as { task: TaskRecord };
      assert.equal(failed.task.status, "pending");
      assert.equal(failed.task.owner, null);
      assert.equal(failed.task.lease_fencing_token, null);
      assert.equal(failed.task.last_failure_class, "retryable");
      assert.equal(failed.task.not_before_ms, failTime + expectedBackoffs[i]!);

      // Lease row deactivated while preserving monotonic fencing_token
      const leaseRow = db
        .prepare("SELECT owner, fencing_token, expires_at_ms FROM leases WHERE resource_key = 'task:t-retry'")
        .get() as { owner: string | null; fencing_token: number; expires_at_ms: number };
      assert.equal(leaseRow.owner, null);
      assert.equal(leaseRow.expires_at_ms, 0);
      assert.equal(leaseRow.fencing_token, expectedToken);

      // Cannot claim before backoff expires
      setClock(failTime + expectedBackoffs[i]! - 1);
      await expectLoopdError(router.dispatch("task.claim", { id: "t-retry", owner: "w2" }), "CONFLICT");
      setClock(failTime + expectedBackoffs[i]!);
    }

    // Attempt 8 (attempt_count === max_attempts === 8): exhausted -> transitions to failed!
    const lastClaim = (await router.dispatch("task.claim", { id: "t-retry", owner: "w1" })) as { task: TaskRecord };
    assert.equal(lastClaim.task.attempt_count, 8);
    const exhausted = (await router.dispatch("task.fail", {
      id: "t-retry",
      owner: "w1",
      failure_class: "retryable",
      auto_requeue: true,
    })) as { task: TaskRecord };
    assert.equal(exhausted.task.status, "failed");
    assert.equal(exhausted.task.last_failure_class, "retryable");

    // 3. Explicit delay_ms and explicit not_before_ms precedence
    await router.dispatch("task.add", { id: "t-custom", goal_id: "g1", title: "Custom backoff", max_attempts: 4 });
    await router.dispatch("task.claim", { id: "t-custom", owner: "w1" });
    setClock(5_000_000);
    const withDelay = (await router.dispatch("task.fail", {
      id: "t-custom",
      owner: "w1",
      failure_class: "retryable",
      auto_requeue: true,
      delay_ms: 1_234,
    })) as { task: TaskRecord };
    assert.equal(withDelay.task.status, "pending");
    assert.equal(withDelay.task.not_before_ms, 5_001_234);

    advanceClock(1_234);
    await router.dispatch("task.claim", { id: "t-custom", owner: "w1" });
    const withExplicit = (await router.dispatch("task.fail", {
      id: "t-custom",
      owner: "w1",
      failure_class: "retryable",
      auto_requeue: true,
      delay_ms: 1_000,
      not_before_ms: 9_999_999,
    })) as { task: TaskRecord };
    assert.equal(withExplicit.task.not_before_ms, 9_999_999);

    // 4. Fatal and outcome_unknown NEVER auto-requeue even when attempt_count < max_attempts
    for (const cls of ["fatal", "outcome_unknown"] as const) {
      const tid = `t-${cls}`;
      await router.dispatch("task.add", { id: tid, goal_id: "g1", title: cls, max_attempts: 5 });
      await router.dispatch("task.claim", { id: tid, owner: "w1" });
      const res = (await router.dispatch("task.fail", {
        id: tid,
        owner: "w1",
        failure_class: cls,
        auto_requeue: true,
      })) as { task: TaskRecord };
      assert.equal(res.task.status, "failed");
      assert.equal(res.task.last_failure_class, cls);
    }

    await expectLoopdError(
      router.dispatch("task.fail", { id: "t-custom", failure_class: "bogus" }),
      "INVALID_ARGUMENT",
    );
  } finally {
    db.close();
  }
});

test("task.wait: validation, lease release/keep, and sibling DAG branch independence", async () => {
  const { router, db } = createTestEnv(50_000);
  try {
    await router.dispatch("goal.create", { id: "g1", title: "DAG wait goal", status: "active" });
    await router.dispatch("task.add", { id: "root", goal_id: "g1", title: "Root" });
    await router.dispatch("task.add", { id: "b1", goal_id: "g1", title: "Branch 1 human", depends_on: ["root"] });
    await router.dispatch("task.add", { id: "b1_child", goal_id: "g1", title: "B1 downstream", depends_on: ["b1"] });
    await router.dispatch("task.add", { id: "b2", goal_id: "g1", title: "Branch 2 external", depends_on: ["root"] });
    await router.dispatch("task.add", { id: "b2_child", goal_id: "g1", title: "B2 downstream", depends_on: ["b2"] });
    await router.dispatch("task.add", { id: "b3", goal_id: "g1", title: "Independent sibling", depends_on: ["root"] });

    await router.dispatch("task.claim", { id: "root", owner: "w1" });
    await router.dispatch("task.complete", { id: "root", owner: "w1" });

    // Reject unconditioned zombie waits for waiting_external
    await expectLoopdError(
      router.dispatch("task.wait", { id: "b2", status: "waiting_external" }),
      "INVALID_ARGUMENT",
    );
    await expectLoopdError(
      router.dispatch("task.wait", { id: "b2", status: "waiting_external", wait_spec: {} }),
      "INVALID_ARGUMENT",
    );
    await expectLoopdError(
      router.dispatch("task.wait", { id: "b2", status: "waiting_external", wait_spec: { gate_id: "gate-only" } }),
      "INVALID_ARGUMENT",
    );

    // Move leased claimed b1 -> waiting_human (enforces fencing, releases lease by default preserving token)
    await router.dispatch("lease.acquire", { resource_key: "task:b1", owner: "w1", ttl_ms: 10_000 });
    await router.dispatch("task.claim", { id: "b1", owner: "w1", fencing_token: 1 });
    await expectLoopdError(
      router.dispatch("task.wait", { id: "b1", status: "waiting_human", owner: "w1" }),
      "LEASE_EXPIRED",
    );
    const waitB1 = (await router.dispatch("task.wait", {
      id: "b1",
      status: "waiting_human",
      wait_spec: { gate_id: "gate-h1", reason: "needs sign-off" },
      owner: "w1",
      fencing_token: 1,
    })) as { task: TaskRecord };
    assert.equal(waitB1.task.status, "waiting_human");
    assert.deepEqual(waitB1.task.wait_spec, { gate_id: "gate-h1", reason: "needs sign-off" });
    assert.equal(waitB1.task.owner, null);
    assert.equal(waitB1.task.lease_fencing_token, null);

    const b1Lease = db
      .prepare("SELECT owner, fencing_token, expires_at_ms FROM leases WHERE resource_key = 'task:b1'")
      .get() as { owner: string | null; fencing_token: number; expires_at_ms: number };
    assert.equal(b1Lease.owner, null);
    assert.equal(b1Lease.fencing_token, 1);

    // Move leased claimed b2 -> waiting_external (v0.5 Sec 5.2: claimed exit clears active ownership & releases matching lease)
    await router.dispatch("lease.acquire", { resource_key: "task:b2", owner: "w2", ttl_ms: 10_000 });
    await router.dispatch("task.claim", { id: "b2", owner: "w2", fencing_token: 1 });
    const waitB2 = (await router.dispatch("task.wait", {
      id: "b2",
      status: "waiting_external",
      wait_spec: { resume_at_ms: 70_000, reason: "upstream build" },
      owner: "w2",
      fencing_token: 1,
      release_lease: false,
    })) as { task: TaskRecord };
    assert.equal(waitB2.task.status, "waiting_external");
    assert.equal(waitB2.task.not_before_ms, 70_000);
    assert.equal(waitB2.task.owner, null);
    assert.equal(waitB2.task.lease_fencing_token, null);
    assert.equal(waitB2.task.last_owner, "w2");

    // Sibling DAG independence: b3 MUST stay runnable while b1 is waiting_human & b2 is waiting_external!
    const ready = (await router.dispatch("task.list", { goal_id: "g1", ready_only: true })) as { tasks: TaskRecord[] };
    assert.deepEqual(ready.tasks.map((t) => t.id), ["b3"]);

    // Children of waiting branches stay blocked
    await expectLoopdError(router.dispatch("task.claim", { id: "b1_child", owner: "w3" }), "CONFLICT");
    await expectLoopdError(router.dispatch("task.claim", { id: "b2_child", owner: "w3" }), "CONFLICT");

    // Independent sibling b3 executes cleanly to completion
    await router.dispatch("task.claim", { id: "b3", owner: "w3" });
    const doneB3 = (await router.dispatch("task.complete", { id: "b3", owner: "w3" })) as { task: TaskRecord };
    assert.equal(doneB3.task.status, "completed");

    // Status filter works for waiting_human & waiting_external
    const humanList = (await router.dispatch("task.list", { goal_id: "g1", status: "waiting_human" })) as { tasks: TaskRecord[] };
    assert.deepEqual(humanList.tasks.map((t) => t.id), ["b1"]);
    const extList = (await router.dispatch("task.list", { goal_id: "g1", status: "waiting_external" })) as { tasks: TaskRecord[] };
    assert.deepEqual(extList.tasks.map((t) => t.id), ["b2"]);

    // Cannot wait an already-completed or already-waiting task
    await expectLoopdError(router.dispatch("task.wait", { id: "b3", status: "waiting_human" }), "CONFLICT");
    await expectLoopdError(router.dispatch("task.wait", { id: "b1", status: "waiting_human" }), "CONFLICT");
  } finally {
    db.close();
  }
});

test("task.requeue: handover Slot Refill preserves retry budget, failed/waiting rules, force & reset_attempts", async () => {
  const { router, db, setClock } = createTestEnv(200_000);
  try {
    await router.dispatch("goal.create", { id: "g1", title: "Requeue goal", status: "active" });

    // 1. Handover (Slot Refill) with max_attempts=1 never burns retry budget across repeated handovers
    await router.dispatch("task.add", { id: "t-handover", goal_id: "g1", title: "Long task", max_attempts: 1 });
    for (let round = 1; round <= 3; round++) {
      const lease = (await router.dispatch("lease.acquire", {
        resource_key: "task:t-handover",
        owner: `w${round}`,
        ttl_ms: 5_000,
      })) as { lease: { fencing_token: number } };
      assert.equal(lease.lease.fencing_token, round);

      const claimed = (await router.dispatch("task.claim", {
        id: "t-handover",
        owner: `w${round}`,
        fencing_token: round,
      })) as { task: TaskRecord };
      assert.equal(claimed.task.attempt_count, 1);

      // Missing/stale fencing token rejected without force
      await expectLoopdError(
        router.dispatch("task.requeue", { id: "t-handover", owner: `w${round}`, handover: true }),
        "LEASE_EXPIRED",
      );

      const requeued = (await router.dispatch("task.requeue", {
        id: "t-handover",
        owner: `w${round}`,
        fencing_token: round,
        handover: true,
        reason: "context_limit",
      })) as { task: TaskRecord };
      assert.equal(requeued.task.status, "pending");
      assert.equal(requeued.task.attempt_count, 0);
      assert.equal(requeued.task.owner, null);
      assert.equal(requeued.task.lease_fencing_token, null);
      assert.equal(requeued.task.not_before_ms, 0);
    }

    // Reject requeue on already-pending, completed, or superseded task
    await expectLoopdError(router.dispatch("task.requeue", { id: "t-handover" }), "CONFLICT");
    await router.dispatch("task.claim", { id: "t-handover", owner: "w-final" });
    await router.dispatch("task.complete", { id: "t-handover", owner: "w-final" });
    await expectLoopdError(router.dispatch("task.requeue", { id: "t-handover", force: true }), "CONFLICT");

    // 2. Fatal failed task requires force or reset_attempts
    await router.dispatch("task.add", { id: "t-fatal", goal_id: "g1", title: "Fatal", max_attempts: 3 });
    await router.dispatch("task.claim", { id: "t-fatal", owner: "w1" });
    await router.dispatch("task.fail", { id: "t-fatal", owner: "w1", failure_class: "fatal" });
    await expectLoopdError(router.dispatch("task.requeue", { id: "t-fatal" }), "CONFLICT");

    const forced = (await router.dispatch("task.requeue", { id: "t-fatal", force: true, delay_ms: 2_000 })) as { task: TaskRecord };
    assert.equal(forced.task.status, "pending");
    assert.equal(forced.task.attempt_count, 1);
    assert.equal(forced.task.not_before_ms, 202_000);

    // 3. Exhausted failed task requires force or reset_attempts; reset_attempts=true resets attempt_count=0
    await router.dispatch("task.add", { id: "t-exh", goal_id: "g1", title: "Exhausted", max_attempts: 1 });
    await router.dispatch("task.claim", { id: "t-exh", owner: "w1" });
    await router.dispatch("task.fail", { id: "t-exh", owner: "w1", failure_class: "retryable" });
    await expectLoopdError(router.dispatch("task.requeue", { id: "t-exh" }), "CONFLICT");

    const reset = (await router.dispatch("task.requeue", { id: "t-exh", reset_attempts: true })) as { task: TaskRecord };
    assert.equal(reset.task.status, "pending");
    assert.equal(reset.task.attempt_count, 0);
    const reClaimed = (await router.dispatch("task.claim", { id: "t-exh", owner: "w2" })) as { task: TaskRecord };
    assert.equal(reClaimed.task.attempt_count, 1);

    // 4. Force requeue from leased claimed task bypasses fencing and clears lease
    await router.dispatch("task.add", { id: "t-force", goal_id: "g1", title: "Force claim" });
    await router.dispatch("lease.acquire", { resource_key: "task:t-force", owner: "w1", ttl_ms: 10_000 });
    await router.dispatch("task.claim", { id: "t-force", owner: "w1", fencing_token: 1 });
    const forceReq = (await router.dispatch("task.requeue", { id: "t-force", force: true })) as { task: TaskRecord };
    assert.equal(forceReq.task.status, "pending");
    assert.equal(forceReq.task.owner, null);

    // 5. Requeue from waiting_external clears wait_spec and honors explicit not_before_ms
    setClock(300_000);
    await router.dispatch("task.wait", {
      id: "t-force",
      status: "waiting_external",
      wait_spec: { resume_at_ms: 999_999, condition: "external_ok" },
    });
    const fromWait = (await router.dispatch("task.requeue", {
      id: "t-force",
      not_before_ms: 305_000,
      reason: "manual_override",
    })) as { task: TaskRecord };
    assert.equal(fromWait.task.status, "pending");
    assert.equal(fromWait.task.wait_spec, null);
    assert.equal(fromWait.task.not_before_ms, 305_000);
  } finally {
    db.close();
  }
});

test("lease.sweep_expired: atomic reclamation orphans turns, releases reservations, trips breaker, backoffs then fails", async () => {
  const { router, db, setClock, advanceClock } = createTestEnv(1_000_000);
  try {
    // Goal configured with circuit breaker max_no_progress_turns=2
    await router.dispatch("goal.create", { id: "g1", title: "Reclaim goal" });
    await router.dispatch("goal.transition", { id: "g1", to_status: "active", expected_version: 1 });
    db.prepare("UPDATE goals SET max_no_progress_turns = 2 WHERE id = 'g1'").run();

    await router.dispatch("budget.configure", { goal_id: "g1", limit_units: 100 });
    await router.dispatch("task.add", { id: "t1", goal_id: "g1", title: "Worker task", max_attempts: 2 });

    // Non-task lease and a waiting_external task with kept lease (must NOT be reclaimed!)
    await router.dispatch("lease.acquire", { resource_key: "misc:lock", owner: "w0", ttl_ms: 1_000 });
    await router.dispatch("task.add", { id: "t-wait", goal_id: "g1", title: "Waiting task" });
    await router.dispatch("lease.acquire", { resource_key: "task:t-wait", owner: "w0", ttl_ms: 1_000 });
    await router.dispatch("task.claim", { id: "t-wait", owner: "w0", fencing_token: 1 });
    await router.dispatch("task.wait", {
      id: "t-wait",
      status: "waiting_external",
      wait_spec: { condition: "webhook_received" },
      owner: "w0",
      fencing_token: 1,
      release_lease: false,
    });

    // Attempt 1: acquire lease, claim t1, settle one historical turn, begin an active turn + budget reservation
    await router.dispatch("lease.acquire", { resource_key: "task:t1", owner: "w1", ttl_ms: 2_000 });
    await router.dispatch("task.claim", { id: "t1", owner: "w1", fencing_token: 1 });

    await router.dispatch("turn.begin", { id: "turn-done", goal_id: "g1", task_id: "t1", agent_id: "w1" });
    await router.dispatch("turn.settle", { turn_id: "turn-done", effect_id: "eff-done", status: "completed", result: { ok: true } });

    await router.dispatch("turn.begin", { id: "turn-1", goal_id: "g1", task_id: "t1", agent_id: "w1" });
    db.prepare("UPDATE budgets SET reserved_units = 35 WHERE goal_id = 'g1'").run();
    db.prepare(
      "INSERT INTO budget_reservations (effect_id, goal_id, turn_id, units, status, request_digest, created_at_ms) VALUES (?, 'g1', 'turn-1', 35, 'active', ?, ?)",
    ).run("res-turn-1", sha256Hex("res-turn-1"), 1_000_000);

    // Expire leases and sweep atomically (task:t-wait lease was already atomically released on claimed task.wait per Sec 5.2)
    setClock(1_002_500);
    const sweep1 = (await router.dispatch("lease.sweep_expired", { backoff_ms: 5_000 })) as SweepExpiredResult;
    assert.equal(sweep1.swept, 2);
    assert.deepEqual(sweep1.resource_keys, ["misc:lock", "task:t1"]);
    assert.deepEqual(sweep1.reclaimed_tasks, ["t1"]);
    assert.deepEqual(sweep1.orphaned_turns, ["turn-1"]);
    assert.equal(sweep1.released_reservations, 1);
    assert.deepEqual(sweep1.resumed_tasks, []);
    assert.deepEqual(sweep1.resumed_goals, []);

    // Verify turn-1 orphaned as outcome_unknown/lease_expired & turn-done stayed immutable
    const t1Turn = db
      .prepare("SELECT status, failure_class, progress_made, settled_at_ms FROM turns WHERE id = 'turn-1'")
      .get() as { status: string; failure_class: string; progress_made: number; settled_at_ms: number };
    assert.deepEqual({ ...t1Turn }, {
      status: "outcome_unknown",
      failure_class: "lease_expired",
      progress_made: 0,
      settled_at_ms: 1_002_500,
    });
    const doneTurn = db.prepare("SELECT status FROM turns WHERE id = 'turn-done'").get() as { status: string };
    assert.equal(doneTurn.status, "completed");

    // Verify reservation conservatively debited (settled) & reserved_units restored to 0, spent_units = 35
    const resRow = db.prepare("SELECT status, resolved_at_ms FROM budget_reservations WHERE effect_id = 'res-turn-1'").get() as {
      status: string; resolved_at_ms: number;
    };
    assert.deepEqual({ ...resRow }, { status: "settled", resolved_at_ms: 1_002_500 });
    const budgetRow = db.prepare("SELECT spent_units, reserved_units FROM budgets WHERE goal_id = 'g1'").get() as { spent_units: number; reserved_units: number };
    assert.equal(budgetRow.reserved_units, 0);
    assert.equal(budgetRow.spent_units, 35);

    // Verify task t1 reclaimed to pending with backoff 5_000 & t-wait stayed waiting_external
    const t1After1 = (await router.dispatch("task.get", { id: "t1" })) as { task: TaskRecord };
    assert.equal(t1After1.task.status, "pending");
    assert.equal(t1After1.task.owner, null);
    assert.equal(t1After1.task.lease_fencing_token, null);
    assert.equal(t1After1.task.last_failure_class, "outcome_unknown");
    assert.equal(t1After1.task.not_before_ms, 1_007_500);

    const tWaitAfter = (await router.dispatch("task.get", { id: "t-wait" })) as { task: TaskRecord };
    assert.equal(tWaitAfter.task.status, "waiting_external");

    // Verify goal streak incremented to 1, still active
    const goalAfter1 = db.prepare("SELECT status, no_progress_streak FROM goals WHERE id = 'g1'").get() as {
      status: string; no_progress_streak: number;
    };
    assert.deepEqual({ ...goalAfter1 }, { status: "active", no_progress_streak: 1 });

    // Second sweep at same timestamp is completely idempotent
    const sweepNoop = (await router.dispatch("lease.sweep_expired", {})) as SweepExpiredResult;
    assert.equal(sweepNoop.swept, 0);
    assert.deepEqual(sweepNoop.reclaimed_tasks, []);

    // Cannot claim t1 before backoff elapses
    await expectLoopdError(router.dispatch("task.claim", { id: "t1", owner: "w2" }), "CONFLICT");

    // Attempt 2: advance past backoff, acquire monotonic token=2, claim (attempt 2/2), insert legacy 'active' turn, expire & sweep!
    setClock(1_007_500);
    const l2 = (await router.dispatch("lease.acquire", { resource_key: "task:t1", owner: "w2", ttl_ms: 2_000 })) as {
      lease: { fencing_token: number };
    };
    assert.equal(l2.lease.fencing_token, 2);
    const c2 = (await router.dispatch("task.claim", { id: "t1", owner: "w2", fencing_token: 2 })) as { task: TaskRecord };
    assert.equal(c2.task.attempt_count, 2);

    db.prepare(
      "INSERT INTO turns (id, goal_id, task_id, agent_id, status, started_at_ms) VALUES ('turn-2', 'g1', 't1', 'w2', 'active', ?)",
    ).run(1_007_500);

    advanceClock(2_500);
    const sweep2 = (await router.dispatch("lease.sweep_expired", { backoff_ms: 5_000 })) as SweepExpiredResult;
    assert.equal(sweep2.swept, 1);
    assert.deepEqual(sweep2.reclaimed_tasks, ["t1"]);
    assert.deepEqual(sweep2.orphaned_turns, ["turn-2"]);

    // Exhausted max_attempts (2/2) -> task transitions to failed!
    const t1After2 = (await router.dispatch("task.get", { id: "t1" })) as { task: TaskRecord };
    assert.equal(t1After2.task.status, "failed");
    assert.equal(t1After2.task.last_failure_class, "outcome_unknown");
    assert.equal(t1After2.task.owner, null);
    assert.equal(t1After2.task.lease_fencing_token, null);

    // Circuit breaker tripped on 2nd no-progress orphaned turn!
    const goalAfter2 = db.prepare("SELECT status, no_progress_streak FROM goals WHERE id = 'g1'").get() as {
      status: string; no_progress_streak: number;
    };
    assert.deepEqual({ ...goalAfter2 }, { status: "waiting_human", no_progress_streak: 2 });

    // Verify ledger events emitted
    const ledger = (await router.dispatch("turn.ledger", { goal_id: "g1" })) as {
      events: Array<{ kind: string; payload: Record<string, unknown> }>;
    };
    const kinds = ledger.events.map((e) => e.kind);
    assert.ok(kinds.includes("turn.orphaned"));
    assert.ok(kinds.includes("budget.spent"));
    assert.ok(kinds.includes("circuit_breaker.tripped"));
    const reclaimedEvents = ledger.events.filter((e) => e.kind === "task.reclaimed");
    assert.equal(reclaimedEvents.length, 2);
    assert.equal(reclaimedEvents[0]!.payload["action"], "requeued");
    assert.equal(reclaimedEvents[0]!.payload["not_before_ms"], 1_007_500);
    assert.equal(reclaimedEvents[1]!.payload["action"], "failed");
  } finally {
    db.close();
  }
});

test("lease.sweep_expired: wakes timer-only waiting_external tasks/goals and never auto-wakes condition-gated or waiting_human", async () => {
  const { router, db, setClock } = createTestEnv(500_000);
  try {
    await router.dispatch("goal.create", { id: "g-timer", title: "Timer goal" });
    await router.dispatch("goal.create", { id: "g-cond", title: "Condition goal" });
    await router.dispatch("goal.create", { id: "g-human", title: "Human goal" });

    // Place goals into waiting states directly (goal.ts Wave 1 builder owns goal.transition edges)
    db.prepare("UPDATE goals SET status = 'waiting_external', wait_spec_json = ? WHERE id = 'g-timer'")
      .run(JSON.stringify({ resume_at_ms: 510_000, reason: "quota_cooldown" }));
    db.prepare("UPDATE goals SET status = 'waiting_external', wait_spec_json = ? WHERE id = 'g-cond'")
      .run(JSON.stringify({ resume_at_ms: 510_000, condition: "deploy_verified" }));
    db.prepare("UPDATE goals SET status = 'waiting_human', wait_spec_json = ? WHERE id = 'g-human'")
      .run(JSON.stringify({ resume_at_ms: 510_000, reason: "manual_signoff" }));

    // Tasks under g-timer covering all wait shapes
    await router.dispatch("task.add", { id: "t-timer", goal_id: "g-timer", title: "Timer only" });
    await router.dispatch("task.wait", {
      id: "t-timer",
      status: "waiting_external",
      wait_spec: { resume_at_ms: 510_000, reason: "backoff" },
    });

    await router.dispatch("task.add", { id: "t-cond", goal_id: "g-timer", title: "Timer + condition" });
    await router.dispatch("task.wait", {
      id: "t-cond",
      status: "waiting_external",
      wait_spec: { resume_at_ms: 510_000, condition: "ci_green" },
    });

    await router.dispatch("task.add", { id: "t-reason", goal_id: "g-timer", title: "Reason only" });
    await router.dispatch("task.wait", {
      id: "t-reason",
      status: "waiting_external",
      wait_spec: { reason: "webhook_pending" },
    });

    await router.dispatch("task.add", { id: "t-human", goal_id: "g-timer", title: "Human wait" });
    await router.dispatch("task.wait", {
      id: "t-human",
      status: "waiting_human",
      wait_spec: { resume_at_ms: 510_000, reason: "approval" },
    });

    // 1ms before deadline: nothing wakes
    setClock(509_999);
    const early = (await router.dispatch("lease.sweep_expired", {})) as SweepExpiredResult;
    assert.deepEqual(early.resumed_tasks, []);
    assert.deepEqual(early.resumed_goals, []);

    // At exact deadline (zero expired leases): ONLY timer-only waiting_external task & goal wake!
    setClock(510_000);
    const atDeadline = (await router.dispatch("lease.sweep_expired", {})) as SweepExpiredResult;
    assert.equal(atDeadline.swept, 0);
    assert.deepEqual(atDeadline.resumed_tasks, ["t-timer"]);
    assert.deepEqual(atDeadline.resumed_goals, ["g-timer"]);

    const tTimer = (await router.dispatch("task.get", { id: "t-timer" })) as { task: TaskRecord };
    assert.equal(tTimer.task.status, "pending");
    assert.equal(tTimer.task.wait_spec, null);
    assert.equal(tTimer.task.not_before_ms, 0);

    // Condition-gated, reason-only, and waiting_human tasks remain untouched
    assert.equal(((await router.dispatch("task.get", { id: "t-cond" })) as { task: TaskRecord }).task.status, "waiting_external");
    assert.equal(((await router.dispatch("task.get", { id: "t-reason" })) as { task: TaskRecord }).task.status, "waiting_external");
    assert.equal(((await router.dispatch("task.get", { id: "t-human" })) as { task: TaskRecord }).task.status, "waiting_human");

    // Goals: only g-timer woke to active with cleared wait_spec_json
    const gTimer = db.prepare("SELECT status, wait_spec_json FROM goals WHERE id = 'g-timer'").get() as {
      status: string; wait_spec_json: string | null;
    };
    assert.deepEqual({ ...gTimer }, { status: "active", wait_spec_json: null });
    assert.equal((db.prepare("SELECT status FROM goals WHERE id = 'g-cond'").get() as { status: string }).status, "waiting_external");
    assert.equal((db.prepare("SELECT status FROM goals WHERE id = 'g-human'").get() as { status: string }).status, "waiting_human");

    // Ledger emitted task.resumed and goal.resumed
    const ledger = (await router.dispatch("turn.ledger", { goal_id: "g-timer" })) as { events: Array<{ kind: string }> };
    assert.ok(ledger.events.some((e) => e.kind === "task.resumed"));
    assert.ok(ledger.events.some((e) => e.kind === "goal.resumed"));

    // Resumed task is immediately runnable in task.list(ready_only: true)
    const ready = (await router.dispatch("task.list", { goal_id: "g-timer", ready_only: true })) as { tasks: TaskRecord[] };
    assert.deepEqual(ready.tasks.map((t) => t.id), ["t-timer"]);
  } finally {
    db.close();
  }
});

test("if_ledger_seq freshness gate rejects stale writes across all mutating task RPCs and permits fresh writes", async () => {
  const { router, db } = createTestEnv(800_000);
  try {
    await router.dispatch("goal.create", { id: "g1", title: "Freshness goal", status: "active" });
    const seq1 = latestGoalSeq(db, "g1");
    assert.ok(seq1 >= 1);

    // Advance ledger with another event so seq1 becomes stale
    await router.dispatch("task.add", { id: "t0", goal_id: "g1", title: "Seed" });
    const seq2 = latestGoalSeq(db, "g1");
    assert.ok(seq2 > seq1);

    // 1. task.add: stale rejected, fresh succeeds
    const errAdd = await expectLoopdError(
      router.dispatch("task.add", { id: "t1", goal_id: "g1", title: "T1", if_ledger_seq: seq1 }),
      "CONFLICT",
    );
    assert.equal(errAdd.details?.["expected_seq"], seq1);
    assert.equal(errAdd.details?.["current_seq"], seq2);
    await router.dispatch("task.add", { id: "t1", goal_id: "g1", title: "T1", if_ledger_seq: seq2 });
    await router.dispatch("task.add", { id: "t-down", goal_id: "g1", title: "Downstream", depends_on: ["t1"] });

    // 2. task.claim: stale rejected, fresh succeeds
    const seqBeforeClaim = latestGoalSeq(db, "g1");
    await expectLoopdError(
      router.dispatch("task.claim", { id: "t1", owner: "w1", if_ledger_seq: seqBeforeClaim - 1 }),
      "CONFLICT",
    );
    await router.dispatch("task.claim", { id: "t1", owner: "w1", if_ledger_seq: seqBeforeClaim });

    // 3. task.wait: stale rejected, fresh succeeds
    const seqBeforeWait = latestGoalSeq(db, "g1");
    await expectLoopdError(
      router.dispatch("task.wait", { id: "t1", status: "waiting_human", owner: "w1", if_ledger_seq: seqBeforeWait - 1 }),
      "CONFLICT",
    );
    await router.dispatch("task.wait", { id: "t1", status: "waiting_human", owner: "w1", if_ledger_seq: seqBeforeWait });

    // 4. task.requeue: stale rejected, fresh succeeds
    const seqBeforeReq = latestGoalSeq(db, "g1");
    await expectLoopdError(
      router.dispatch("task.requeue", { id: "t1", if_ledger_seq: seqBeforeReq - 1 }),
      "CONFLICT",
    );
    await router.dispatch("task.requeue", { id: "t1", if_ledger_seq: seqBeforeReq });

    // 5. task.fail: stale rejected, fresh succeeds
    await router.dispatch("task.claim", { id: "t1", owner: "w1" });
    const seqBeforeFail = latestGoalSeq(db, "g1");
    await expectLoopdError(
      router.dispatch("task.fail", { id: "t1", owner: "w1", failure_class: "fatal", if_ledger_seq: seqBeforeFail - 1 }),
      "CONFLICT",
    );
    await router.dispatch("task.fail", { id: "t1", owner: "w1", failure_class: "fatal", if_ledger_seq: seqBeforeFail });

    // 6. task.supersede (delegating to supersedeTaskInTx): stale rejected, fresh rewires dependents & releases lease
    const seqBeforeSup = latestGoalSeq(db, "g1");
    await expectLoopdError(
      router.dispatch("task.supersede", { id: "t1", new_task_id: "t1_v2", title: "T1 v2", if_ledger_seq: seqBeforeSup - 1 }),
      "CONFLICT",
    );
    const sup = (await router.dispatch("task.supersede", {
      id: "t1",
      new_task_id: "t1_v2",
      title: "T1 v2",
      if_ledger_seq: seqBeforeSup,
    })) as { superseded: TaskRecord; replacement: TaskRecord; rewired_dependents: string[] };
    assert.equal(sup.superseded.status, "superseded");
    assert.equal(sup.replacement.id, "t1_v2");
    assert.deepEqual(sup.rewired_dependents, ["t-down"]);

    // 7. task.complete: stale rejected, fresh succeeds
    await router.dispatch("task.claim", { id: "t1_v2", owner: "w2" });
    const seqBeforeDone = latestGoalSeq(db, "g1");
    await expectLoopdError(
      router.dispatch("task.complete", { id: "t1_v2", owner: "w2", if_ledger_seq: seqBeforeDone - 1 }),
      "CONFLICT",
    );
    const done = (await router.dispatch("task.complete", { id: "t1_v2", owner: "w2", if_ledger_seq: seqBeforeDone })) as {
      task: TaskRecord;
    };
    assert.equal(done.task.status, "completed");
  } finally {
    db.close();
  }
});

test("lease.sweep_expired: exponential backoff scaling, backoff_ms=0, explicit now_ms, and task.supersede release_lease", async () => {
  const { router, db, setClock } = createTestEnv(10_000);
  try {
    await router.dispatch("goal.create", { id: "g1", title: "Backoff & supersede goal", status: "active" });
    await router.dispatch("task.add", { id: "t-scale", goal_id: "g1", title: "Scale backoff", max_attempts: 5 });

    // Attempts 1, 2, 3 with base backoff_ms=1_000 -> +1_000, +2_000, +4_000
    const expectedDelays = [1_000, 2_000, 4_000];
    let now = 10_000;
    for (let i = 0; i < expectedDelays.length; i++) {
      setClock(now);
      const token = i + 1;
      await router.dispatch("lease.acquire", { resource_key: "task:t-scale", owner: "w1", ttl_ms: 500 });
      await router.dispatch("task.claim", { id: "t-scale", owner: "w1", fencing_token: token });

      // Use explicit now_ms parameter without advancing clock
      const cutoff = now + 600;
      const sw = (await router.dispatch("lease.sweep_expired", { now_ms: cutoff, backoff_ms: 1_000 })) as SweepExpiredResult;
      assert.deepEqual(sw.reclaimed_tasks, ["t-scale"]);

      const after = (await router.dispatch("task.get", { id: "t-scale" })) as { task: TaskRecord };
      assert.equal(after.task.status, "pending");
      assert.equal(after.task.not_before_ms, cutoff + expectedDelays[i]!);
      now = cutoff + expectedDelays[i]!;
    }

    // Attempt 4 with backoff_ms=0 -> immediate not_before_ms === cutoff (zero NaN/overflow)
    setClock(now);
    await router.dispatch("lease.acquire", { resource_key: "task:t-scale", owner: "w1", ttl_ms: 500 });
    await router.dispatch("task.claim", { id: "t-scale", owner: "w1", fencing_token: 4 });
    const zeroCutoff = now + 600;
    await router.dispatch("lease.sweep_expired", { now_ms: zeroCutoff, backoff_ms: 0 });
    const afterZero = (await router.dispatch("task.get", { id: "t-scale" })) as { task: TaskRecord };
    assert.equal(afterZero.task.status, "pending");
    assert.equal(afterZero.task.not_before_ms, zeroCutoff);

    // task.supersede with release_lease=true enforces fencing & deactivates lease preserving monotonic token
    setClock(zeroCutoff);
    await router.dispatch("task.add", { id: "t-sup", goal_id: "g1", title: "Leased supersede" });
    await router.dispatch("lease.acquire", { resource_key: "task:t-sup", owner: "w1", ttl_ms: 5_000 });
    await router.dispatch("task.claim", { id: "t-sup", owner: "w1", fencing_token: 1 });
    await expectLoopdError(
      router.dispatch("task.supersede", { id: "t-sup", new_task_id: "t-sup2", title: "Replacement", owner: "w1" }),
      "LEASE_EXPIRED",
    );
    const sup = (await router.dispatch("task.supersede", {
      id: "t-sup",
      new_task_id: "t-sup2",
      title: "Replacement",
      owner: "w1",
      fencing_token: 1,
      release_lease: true,
    })) as { superseded: TaskRecord; replacement: TaskRecord };
    assert.equal(sup.superseded.status, "superseded");
    assert.equal(sup.replacement.id, "t-sup2");
    const supLease = db
      .prepare("SELECT owner, fencing_token, expires_at_ms FROM leases WHERE resource_key = 'task:t-sup'")
      .get() as { owner: string | null; fencing_token: number; expires_at_ms: number };
    assert.deepEqual({ ...supLease }, { owner: null, fencing_token: 1, expires_at_ms: 0 });
  } finally {
    db.close();
  }
});

test("review-v02 regressions: ready_only excludes exhausted tasks, cooperative wait & force requeue avoid deadlock, timer-wake clears kept lease", async () => {
  const { router, db, setClock, advanceClock } = createTestEnv(50_000);
  try {
    await router.dispatch("goal.create", { id: "g1", title: "Regression goal", status: "active" });

    // 1a. ready_only excludes any pending task whose attempt_count >= max_attempts (prevents runner spin-loop)
    await router.dispatch("task.add", { id: "t-exh-ready", goal_id: "g1", title: "Exhausted pending", max_attempts: 1 });
    await router.dispatch("task.add", { id: "t-ok-ready", goal_id: "g1", title: "Runnable", max_attempts: 1 });
    db.prepare("UPDATE tasks SET attempt_count = 1 WHERE id = 't-exh-ready'").run();
    const readyList = (await router.dispatch("task.list", { goal_id: "g1", ready_only: true })) as { tasks: TaskRecord[] };
    assert.deepEqual(readyList.tasks.map((t) => t.id), ["t-ok-ready"]);
    await expectLoopdError(router.dispatch("task.claim", { id: "t-exh-ready", owner: "w1" }), "CONFLICT");

    // 1b. Cooperative task.wait from claimed decrements attempt_count so max_attempts=1 resumes cleanly; pending wait preserves attempt_count
    await router.dispatch("task.add", { id: "t-coop-wait", goal_id: "g1", title: "Final attempt wait", max_attempts: 1 });
    const c1 = (await router.dispatch("task.claim", { id: "t-coop-wait", owner: "w1" })) as { task: TaskRecord };
    assert.equal(c1.task.attempt_count, 1);
    const w1 = (await router.dispatch("task.wait", {
      id: "t-coop-wait",
      status: "waiting_human",
      wait_spec: { reason: "review" },
      owner: "w1",
    })) as { task: TaskRecord };
    assert.equal(w1.task.attempt_count, 0);
    await router.dispatch("task.requeue", { id: "t-coop-wait" });
    const readyAfterWait = (await router.dispatch("task.list", { goal_id: "g1", ready_only: true })) as { tasks: TaskRecord[] };
    assert.ok(readyAfterWait.tasks.some((t) => t.id === "t-coop-wait"));
    const c2 = (await router.dispatch("task.claim", { id: "t-coop-wait", owner: "w2" })) as { task: TaskRecord };
    assert.equal(c2.task.status, "claimed");
    assert.equal(c2.task.attempt_count, 1);

    // Waiting from pending leaves attempt_count unchanged (does not underflow or decrement)
    await router.dispatch("task.add", { id: "t-pend-wait", goal_id: "g1", title: "Pending wait", max_attempts: 3 });
    db.prepare("UPDATE tasks SET attempt_count = 1 WHERE id = 't-pend-wait'").run();
    const pw = (await router.dispatch("task.wait", {
      id: "t-pend-wait",
      status: "waiting_external",
      wait_spec: { resume_at_ms: 900_000 },
    })) as { task: TaskRecord };
    assert.equal(pw.task.attempt_count, 1);

    // 1c. v0.5 Sec 5.3: force=true does NOT bypass attempt exhaustion; reset_attempts=true is the sole explicit override!
    await router.dispatch("task.add", { id: "t-force-exh", goal_id: "g1", title: "Force exhausted", max_attempts: 1 });
    await router.dispatch("task.claim", { id: "t-force-exh", owner: "w1" });
    await router.dispatch("task.fail", { id: "t-force-exh", owner: "w1", failure_class: "retryable" });
    await expectLoopdError(router.dispatch("task.requeue", { id: "t-force-exh", force: true }), "CONFLICT");
    const forcedExh = (await router.dispatch("task.requeue", { id: "t-force-exh", reset_attempts: true })) as { task: TaskRecord };
    assert.equal(forcedExh.task.status, "pending");
    assert.equal(forcedExh.task.attempt_count, 0);
    const readyForced = (await router.dispatch("task.list", { goal_id: "g1", ready_only: true })) as { tasks: TaskRecord[] };
    assert.ok(readyForced.tasks.some((t) => t.id === "t-force-exh"));
    const claimedForced = (await router.dispatch("task.claim", { id: "t-force-exh", owner: "w2" })) as { task: TaskRecord };
    assert.equal(claimedForced.task.attempt_count, 1);

    // 2. Claimed task.wait clears owner/token/lease immediately (Sec 5.2), and timer-wake resumes pending cleanly!
    setClock(100_000);
    await router.dispatch("task.add", { id: "tb", goal_id: "g1", title: "Keep lease wait", max_attempts: 1 });
    const lKeep = (await router.dispatch("lease.acquire", { resource_key: "task:tb", owner: "w-keep", ttl_ms: 60_000 })) as {
      lease: { fencing_token: number };
    };
    assert.equal(lKeep.lease.fencing_token, 1);
    await router.dispatch("task.claim", { id: "tb", owner: "w-keep", fencing_token: 1 });
    const waitingTb = (await router.dispatch("task.wait", {
      id: "tb",
      status: "waiting_external",
      wait_spec: { resume_at_ms: 100_050, reason: "short_cooldown" },
      owner: "w-keep",
      fencing_token: 1,
      release_lease: false,
    })) as { task: TaskRecord };
    assert.equal(waitingTb.task.owner, null);
    assert.equal(waitingTb.task.lease_fencing_token, null);
    assert.equal(waitingTb.task.last_owner, "w-keep");
    assert.equal(waitingTb.task.attempt_count, 0);

    // Wake at +50ms (while 60s lease is still live!): owner/token/lease MUST all be cleared while preserving fencing_token=1!
    advanceClock(50);
    const sw = (await router.dispatch("lease.sweep_expired", {})) as SweepExpiredResult;
    assert.equal(sw.swept, 0);
    assert.deepEqual(sw.resumed_tasks, ["tb"]);

    const tbAfter = (await router.dispatch("task.get", { id: "tb" })) as { task: TaskRecord };
    assert.equal(tbAfter.task.status, "pending");
    assert.equal(tbAfter.task.owner, null);
    assert.equal(tbAfter.task.lease_fencing_token, null);
    assert.equal(tbAfter.task.wait_spec, null);
    assert.equal(tbAfter.task.not_before_ms, 0);

    const tbLease = db
      .prepare("SELECT owner, fencing_token, expires_at_ms FROM leases WHERE resource_key = 'task:tb'")
      .get() as { owner: string | null; fencing_token: number; expires_at_ms: number };
    assert.deepEqual({ ...tbLease }, { owner: null, fencing_token: 1, expires_at_ms: 0 });

    // A fresh worker acquires monotonic token=2 and claims tb cleanly!
    const lNext = (await router.dispatch("lease.acquire", { resource_key: "task:tb", owner: "w-next", ttl_ms: 10_000 })) as {
      lease: { fencing_token: number };
    };
    assert.equal(lNext.lease.fencing_token, 2);
    const tbClaimed = (await router.dispatch("task.claim", { id: "tb", owner: "w-next", fencing_token: 2 })) as {
      task: TaskRecord;
    };
    assert.equal(tbClaimed.task.status, "claimed");
    assert.equal(tbClaimed.task.owner, "w-next");
    assert.equal(tbClaimed.task.lease_fencing_token, 2);
    assert.equal(tbClaimed.task.attempt_count, 1);
  } finally {
    db.close();
  }
});
