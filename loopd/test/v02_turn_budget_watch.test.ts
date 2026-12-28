import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";

import {
  LoopdError,
  createPrimitivesRouter,
  type BudgetSpendResult,
  type TurnSettleResult,
} from "../src/primitives/index.ts";
import type { BudgetAdmitReserveResult, BudgetReleaseResult } from "../src/primitives/budget.ts";
import { callUdsRpc } from "../src/server/index.ts";
import { startDaemon } from "../src/server/daemon.ts";
import { WalEngine } from "../src/storage/index.ts";

function makeTempDir(prefix = "loopd-v02-tbw-"): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

async function createWalEnv(initialTimeMs = 1_000_000) {
  const wal = new WalEngine(":memory:", { flushDelayMs: 0, maxBatchSize: 64 });
  let nowMs = initialTimeMs;
  const clock = () => nowMs;
  const advanceClock = (deltaMs: number) => {
    nowMs += deltaMs;
  };
  const router = createPrimitivesRouter(wal, clock);
  return { wal, router, clock, advanceClock };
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

test("turn.watch: instant return, post-COMMIT wakeup, goal/kinds filtering, clamping, timeout, and shutdown UNAVAILABLE", async () => {
  const { wal, router } = await createWalEnv(10_000);
  try {
    await router.dispatch("goal.create", { id: "g1", title: "Watch Goal 1", status: "active" });
    await router.dispatch("goal.create", { id: "g2", title: "Watch Goal 2", status: "active" });

    // 1. Immediate return when events already exist after_seq=0
    const initial = (await router.dispatch("turn.watch", {
      goal_id: "g1", after_seq: 0, timeout_ms: 5_000, limit: 50,
    })) as { events: Array<{ seq: number; kind: string; goal_id: string }>; next_seq: number | null; timed_out: boolean };
    assert.equal(initial.timed_out, false);
    assert.equal(initial.events.length, 1);
    assert.equal(initial.events[0]!.goal_id, "g1");
    assert.equal(initial.events[0]!.kind, "goal.created");
    assert.equal(initial.next_seq, initial.events[0]!.seq);

    // 2. timeout_ms=0 returns immediately with empty result
    const zeroWait = (await router.dispatch("turn.watch", {
      goal_id: "g1", after_seq: initial.next_seq!, timeout_ms: 0,
    })) as { events: unknown[]; next_seq: number | null; timed_out: boolean };
    assert.deepEqual(zeroWait, { events: [], next_seq: null, timed_out: true });

    // 3. Post-COMMIT wakeup with goal_id + kinds filtering (ignores non-matching writes)
    let settledEarly = false;
    const watchPromise = router
      .dispatch("turn.watch", {
        goal_id: "g1",
        after_seq: initial.next_seq!,
        timeout_ms: 5_000,
        kinds: ["turn.settled", "turn.late_outcome"],
        limit: 2000, // clamped to 1000
      })
      .then((res) => {
        settledEarly = true;
        return res as { events: Array<{ seq: number; kind: string; goal_id: string }>; next_seq: number | null; timed_out: boolean };
      });

    // Write on another goal and non-matching kind on g1 MUST NOT wake the watcher
    await router.dispatch("turn.begin", { id: "t-g2", goal_id: "g2", agent_id: "a1" });
    await router.dispatch("turn.settle", { turn_id: "t-g2", effect_id: "eff-g2", status: "completed" });
    await router.dispatch("turn.begin", { id: "t-g1", goal_id: "g1", agent_id: "a1" });
    await new Promise((r) => setTimeout(r, 15));
    assert.equal(settledEarly, false, "watcher woke prematurely on non-matching goal/kind");

    // Matching write on g1 wakes watcher immediately post-COMMIT
    const t0 = Date.now();
    await router.dispatch("turn.settle", { turn_id: "t-g1", effect_id: "eff-g1", status: "completed" });
    const woken = await watchPromise;
    const wakeLatencyMs = Date.now() - t0;
    assert.equal(woken.timed_out, false);
    assert.equal(woken.events.length, 1);
    assert.equal(woken.events[0]!.goal_id, "g1");
    assert.equal(woken.events[0]!.kind, "turn.settled");
    assert.equal(woken.next_seq, woken.events[0]!.seq);
    assert.ok(wakeLatencyMs < 500, `expected sub-ms/fast wakeup, got ${wakeLatencyMs}ms`);

    // 4. Short timeout returns cleanly
    const timedOut = (await router.dispatch("turn.watch", {
      goal_id: "g1", after_seq: woken.next_seq!, timeout_ms: 25,
    })) as { events: unknown[]; next_seq: number | null; timed_out: boolean };
    assert.deepEqual(timedOut, { events: [], next_seq: null, timed_out: true });

    // 5. Validation checks
    await expectLoopdError(router.dispatch("turn.watch", { after_seq: -1 }), "INVALID_ARGUMENT");
    await expectLoopdError(router.dispatch("turn.watch", { after_seq: 0, timeout_ms: -5 }), "INVALID_ARGUMENT");
    await expectLoopdError(router.dispatch("turn.watch", { after_seq: 0, limit: 0 }), "INVALID_ARGUMENT");
    await expectLoopdError(router.dispatch("turn.watch", { after_seq: 0, kinds: [""] }), "INVALID_ARGUMENT");
  } finally {
    await wal.close();
  }

  // 6. Live daemon shutdown aborts parked turn.watch immediately with UNAVAILABLE
  const dir = makeTempDir();
  const socketPath = path.join(dir, "loopd.sock");
  const dbPath = path.join(dir, "loopd.sqlite");
  try {
    const daemon = await startDaemon({
      socketPath, dbPath, flushDelayMs: 1, maxBatchSize: 32, readPoolSize: 2, pidPath: `${socketPath}.pid`, help: false,
    });
    const watchRpc = callUdsRpc({
      socketPath, method: "turn.watch", id: "watch-shutdown",
      params: { after_seq: 0, timeout_ms: 60_000 }, timeoutMs: 5_000,
    });
    const waitStart = Date.now();
    while (daemon.watchHub.activeCount === 0 && Date.now() - waitStart < 1_000) {
      await new Promise((r) => setTimeout(r, 5));
    }
    assert.equal(daemon.watchHub.activeCount, 1);

    const sdStart = Date.now();
    const sdResp = await callUdsRpc({ socketPath, method: "system.shutdown", id: "sd-watch", timeoutMs: 5_000 });
    const sdMs = Date.now() - sdStart;
    assert.equal(sdResp.ok, true);
    assert.ok(sdMs < 1_000, `shutdown stalled (${sdMs}ms) on parked turn.watch`);

    const watchResp = await watchRpc;
    assert.equal(watchResp.ok, false);
    if (!watchResp.ok) assert.equal(watchResp.error.code, "UNAVAILABLE");
    await daemon.server.waitUntilClosed();
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("turn.settle: late_outcome non-clobbering, replay, handover, fencing, freshness precedence, and circuit breaker", async () => {
  const { wal, router, advanceClock } = await createWalEnv(50_000);
  try {
    await router.dispatch("goal.create", { id: "g-cb", title: "Breaker Goal", status: "active" });
    // Configure max_no_progress_turns=2 directly in Schema v2 (goal.create extension belongs to v02-goal-verify)
    await wal.enqueueWrite((db) => {
      db.prepare("UPDATE goals SET max_no_progress_turns = 2 WHERE id = 'g-cb'").run();
    });
    await router.dispatch("budget.configure", { goal_id: "g-cb", limit_units: 100 });
    await router.dispatch("task.add", { id: "task-1", goal_id: "g-cb", title: "Task 1" });

    // Acquire lease + claim task-1 with fencing_token=1
    const lease = (await router.dispatch("lease.acquire", { resource_key: "task:task-1", owner: "worker-1", ttl_ms: 10_000 })) as {
      lease: { fencing_token: number };
    };
    assert.equal(lease.lease.fencing_token, 1);
    await router.dispatch("task.claim", { id: "task-1", owner: "worker-1", fencing_token: 1 });

    const ledgerNow = (await router.dispatch("turn.ledger", { goal_id: "g-cb" })) as { next_seq: number };

    // turn.begin enforces if_ledger_seq freshness
    await expectLoopdError(
      router.dispatch("turn.begin", { id: "turn-stale", goal_id: "g-cb", agent_id: "worker-1", if_ledger_seq: 0 }),
      "CONFLICT",
    );
    const began = (await router.dispatch("turn.begin", {
      id: "turn-1", goal_id: "g-cb", task_id: "task-1", agent_id: "worker-1", if_ledger_seq: ledgerNow.next_seq,
    })) as { turn: { status: string; failure_class: string | null; progress_made: boolean } };
    assert.equal(began.turn.status, "running");
    assert.equal(began.turn.failure_class, null);
    assert.equal(began.turn.progress_made, true);

    // turn.recover recognizes both 'running' and legacy 'active' rows
    await wal.enqueueWrite((db) => {
      db.prepare(
        "INSERT INTO turns (id, goal_id, task_id, agent_id, status, started_at_ms, failure_class, progress_made) VALUES ('turn-legacy', 'g-cb', NULL, 'worker-old', 'active', 49000, NULL, 1)",
      ).run();
    });
    const recovered = (await router.dispatch("turn.recover", { goal_id: "g-cb" })) as {
      unsettled_turns: Array<{ id: string; status: string; failure_class: string | null; progress_made: boolean }>;
    };
    assert.deepEqual(recovered.unsettled_turns.map((t) => t.id), ["turn-legacy", "turn-1"]);
    assert.equal(recovered.unsettled_turns[0]!.progress_made, true);
    assert.equal(recovered.unsettled_turns[0]!.failure_class, null);

    // Fencing check on turn.settle rejects wrong fencing_token with LEASE_EXPIRED
    await expectLoopdError(
      router.dispatch("turn.settle", {
        turn_id: "turn-1", effect_id: "eff-bad-fence", status: "completed", fencing_token: 99,
      }),
      "LEASE_EXPIRED",
    );

    // Reserve budget on turn-1, then settle as 'handover' -> progress=true, auto-releases reservation
    await router.dispatch("budget.admit", {
      goal_id: "g-cb", units: 25, reserve: true, effect_id: "res-handover", turn_id: "turn-1",
    });
    const seqBeforeSettle = ((await router.dispatch("turn.ledger", { goal_id: "g-cb" })) as { next_seq: number }).next_seq;
    const handover = (await router.dispatch("turn.settle", {
      turn_id: "turn-1", effect_id: "eff-handover", status: "handover",
      fencing_token: 1, if_ledger_seq: seqBeforeSettle, result: { checkpoint: "50%" },
    })) as TurnSettleResult;
    assert.equal(handover.replayed, false);
    assert.equal(handover.turn.status, "handover");
    assert.equal(handover.turn.progress_made, true);
    assert.deepEqual(handover.released_reservations, { released_count: 1, released_units: 25 });
    assert.deepEqual(handover.circuit_breaker, { streak: 0, tripped: false, action: null });

    const budgetAfterHandover = (await router.dispatch("budget.status", { goal_id: "g-cb" })) as {
      budget: { reserved_units: number; remaining_units: number };
    };
    assert.equal(budgetAfterHandover.budget.reserved_units, 0);
    assert.equal(budgetAfterHandover.budget.remaining_units, 100);

    // CRITICAL ORDER: Replay of eff-handover with now-STALE if_ledger_seq MUST succeed (idempotency before freshness)!
    const replayHandover = (await router.dispatch("turn.settle", {
      turn_id: "turn-1", effect_id: "eff-handover", status: "handover",
      fencing_token: 1, if_ledger_seq: seqBeforeSettle, result: { checkpoint: "50%" },
    })) as TurnSettleResult;
    assert.equal(replayHandover.replayed, true);
    assert.equal(replayHandover.request_digest, handover.request_digest);

    // Settling already-settled turn-1 WITHOUT late_outcome -> CONFLICT
    await expectLoopdError(
      router.dispatch("turn.settle", { turn_id: "turn-1", effect_id: "eff-clobber", status: "failed" }),
      "CONFLICT",
    );

    // Late-outcome path: DOES NOT clobber terminal turns row; records immutable turn.late_outcome event
    advanceClock(100);
    const late1 = (await router.dispatch("turn.settle", {
      turn_id: "turn-1", effect_id: "eff-late-1", status: "completed",
      failure_class: "retryable", late_outcome: true, result: { b: 2, a: 1 },
    })) as TurnSettleResult;
    assert.equal(late1.replayed, false);
    assert.equal(late1.late_outcome_recorded, true);
    assert.ok(typeof late1.late_event_seq === "number" && late1.late_event_seq > 0);
    // Original terminal state preserved immutably!
    assert.equal(late1.turn.status, "handover");
    assert.equal(late1.turn.effect_id, "eff-handover");
    assert.deepEqual(late1.turn.result, { checkpoint: "50%" });

    // Confirm directly in SQLite that turns row was NOT mutated
    const dbTurn = wal.read((db) =>
      db.prepare("SELECT status, effect_id, result_json FROM turns WHERE id = 'turn-1'").get() as {
        status: string; effect_id: string; result_json: string;
      },
    );
    assert.equal(dbTurn.status, "handover");
    assert.equal(dbTurn.effect_id, "eff-handover");
    assert.equal(dbTurn.result_json, '{"checkpoint":"50%"}');

    // Replay of late_outcome with permuted result keys -> idempotent, zero duplicate turn.late_outcome events
    const lateReplay = (await router.dispatch("turn.settle", {
      turn_id: "turn-1", effect_id: "eff-late-1", status: "completed",
      failure_class: "retryable", late_outcome: true, result: { a: 1, b: 2 },
    })) as TurnSettleResult;
    assert.equal(lateReplay.replayed, true);
    assert.equal(lateReplay.late_outcome_recorded, true);
    assert.equal(lateReplay.late_event_seq, late1.late_event_seq);

    const lateEvents = (await router.dispatch("turn.ledger", {
      goal_id: "g-cb", turn_id: "turn-1", kind: "turn.late_outcome",
    })) as { events: Array<{ seq: number; payload: Record<string, unknown> }> };
    assert.equal(lateEvents.events.length, 1);
    assert.equal(lateEvents.events[0]!.payload["original_status"], "handover");
    assert.equal(lateEvents.events[0]!.payload["status"], "completed");
    assert.equal(lateEvents.events[0]!.payload["failure_class"], "retryable");

    // Conflicting late_outcome replay on same effect_id -> CONFLICT
    await expectLoopdError(
      router.dispatch("turn.settle", {
        turn_id: "turn-1", effect_id: "eff-late-1", status: "failed", late_outcome: true,
      }),
      "CONFLICT",
    );

    // Circuit breaker trip on max_no_progress_turns=2:
    // Turn A fails (streak -> 1, not tripped)
    await router.dispatch("turn.begin", { id: "turn-np-1", goal_id: "g-cb", agent_id: "worker-1" });
    const np1 = (await router.dispatch("turn.settle", {
      turn_id: "turn-np-1", effect_id: "eff-np-1", status: "failed", failure_class: "retryable",
    })) as TurnSettleResult;
    assert.equal(np1.turn.progress_made, false);
    assert.equal(np1.turn.failure_class, "retryable");
    assert.deepEqual(np1.circuit_breaker, { streak: 1, tripped: false, action: null });

    // Turn B fails (streak -> 2 === max_no_progress_turns -> trips breaker -> goal waiting_human!)
    await router.dispatch("turn.begin", { id: "turn-np-2", goal_id: "g-cb", agent_id: "worker-1" });
    const np2 = (await router.dispatch("turn.settle", {
      turn_id: "turn-np-2", effect_id: "eff-np-2", status: "outcome_unknown", failure_class: "outcome_unknown",
    })) as TurnSettleResult;
    assert.equal(np2.turn.status, "outcome_unknown");
    assert.equal(np2.turn.progress_made, false);
    assert.deepEqual(np2.circuit_breaker, { streak: 2, tripped: true, action: "waiting_human" });

    const goalRow = wal.read((db) =>
      db.prepare("SELECT status, no_progress_streak FROM goals WHERE id = 'g-cb'").get() as {
        status: string; no_progress_streak: number;
      },
    );
    assert.equal(goalRow.status, "waiting_human");
    assert.equal(goalRow.no_progress_streak, 2);

    const trippedEvents = (await router.dispatch("turn.ledger", {
      goal_id: "g-cb", kind: "circuit_breaker.tripped",
    })) as { events: unknown[] };
    assert.equal(trippedEvents.events.length, 1);

    // While tripped in waiting_human, turn.begin is rejected (P1-05 goal runnable boundary)
    await expectLoopdError(
      router.dispatch("turn.begin", { id: "turn-while-waiting", goal_id: "g-cb", agent_id: "worker-1" }),
      "CONFLICT",
    );

    // Resume goal to active before testing subsequent turns
    await router.dispatch("goal.transition", { id: "g-cb", to_status: "active" });

    // Stale if_ledger_seq on a fresh settle fails with CONFLICT
    await router.dispatch("turn.begin", { id: "turn-fresh", goal_id: "g-cb", agent_id: "worker-1" });
    await expectLoopdError(
      router.dispatch("turn.settle", {
        turn_id: "turn-fresh", effect_id: "eff-stale-settle", status: "completed", if_ledger_seq: 1,
      }),
      "CONFLICT",
    );

    // Invalid status and failure_class rejected with INVALID_ARGUMENT
    await expectLoopdError(
      router.dispatch("turn.settle", { turn_id: "turn-fresh", effect_id: "eff-bad-st", status: "running" }),
      "INVALID_ARGUMENT",
    );
    await expectLoopdError(
      router.dispatch("turn.settle", { turn_id: "turn-fresh", effect_id: "eff-bad-fc", status: "failed", failure_class: "unknown_kind" }),
      "INVALID_ARGUMENT",
    );

    // Explicit progress override: progress:true on failed resets streak; progress:false on completed increments streak
    const failWithProg = (await router.dispatch("turn.settle", {
      turn_id: "turn-fresh", effect_id: "eff-fail-prog", status: "failed", failure_class: "retryable", progress: true,
    })) as TurnSettleResult;
    assert.equal(failWithProg.turn.progress_made, true);
    assert.deepEqual(failWithProg.circuit_breaker, { streak: 0, tripped: false, action: null });

    await router.dispatch("turn.begin", { id: "turn-comp-np", goal_id: "g-cb", agent_id: "worker-1" });
    const compNoProg = (await router.dispatch("turn.settle", {
      turn_id: "turn-comp-np", effect_id: "eff-comp-np", status: "completed", progress: false,
    })) as TurnSettleResult;
    assert.equal(compNoProg.turn.progress_made, false);
    assert.deepEqual(compNoProg.circuit_breaker, { streak: 1, tripped: false, action: null });

    // status='canceled' auto-releases reservations (and trips breaker at streak=2 -> resume to active before turn-exp)
    await router.dispatch("turn.begin", { id: "turn-canc", goal_id: "g-cb", agent_id: "worker-1" });
    await router.dispatch("budget.admit", { goal_id: "g-cb", units: 15, reserve: true, effect_id: "res-canc", turn_id: "turn-canc" });
    const canc = (await router.dispatch("turn.settle", {
      turn_id: "turn-canc", effect_id: "eff-canc", status: "canceled",
    })) as TurnSettleResult;
    assert.deepEqual(canc.released_reservations, { released_count: 1, released_units: 15 });
    await router.dispatch("goal.transition", { id: "g-cb", to_status: "active" });

    // Expired lease fencing check rejects with LEASE_EXPIRED
    await router.dispatch("turn.begin", { id: "turn-exp", goal_id: "g-cb", task_id: "task-1", agent_id: "worker-1" });
    advanceClock(20_000);
    await expectLoopdError(
      router.dispatch("turn.settle", {
        turn_id: "turn-exp", effect_id: "eff-exp-fence", status: "completed", fencing_token: 1,
      }),
      "LEASE_EXPIRED",
    );
  } finally {
    await wal.close();
  }
});

test("budget.admit(reserve:true): concurrent overspend prevention, idempotency, and configure floor", async () => {
  const { wal, router } = await createWalEnv(100_000);
  try {
    await router.dispatch("goal.create", { id: "g-conc", title: "Concurrent Budget", status: "active" });
    await router.dispatch("budget.configure", { goal_id: "g-conc", limit_units: 100 });

    // reserve:true without effect_id rejected
    await expectLoopdError(
      router.dispatch("budget.admit", { goal_id: "g-conc", units: 10, reserve: true }),
      "INVALID_ARGUMENT",
    );

    // 20 parallel callers each trying to reserve 15 units against limit=100 -> strictly 6 succeed (90 <= 100)!
    for (let i = 0; i < 20; i++) {
      await router.dispatch("turn.begin", { id: `turn-conc-${i}`, goal_id: "g-conc", agent_id: `w-${i}` });
    }
    const contenders = Array.from({ length: 20 }, (_, i) =>
      router.dispatch("budget.admit", {
        goal_id: "g-conc", units: 15, reserve: true, effect_id: `res-conc-${i}`, turn_id: `turn-conc-${i}`,
      }),
    );
    const settled = await Promise.allSettled(contenders);
    const successes = settled.filter((s): s is PromiseFulfilledResult<unknown> => s.status === "fulfilled");
    const failures = settled.filter((s): s is PromiseRejectedResult => s.status === "rejected");

    assert.equal(successes.length, 6, `expected exactly 6 admitted reservations, got ${successes.length}`);
    assert.equal(failures.length, 14);
    for (const f of failures) {
      assert.ok(f.reason instanceof LoopdError && f.reason.code === "BUDGET_EXCEEDED");
    }

    const status = (await router.dispatch("budget.status", { goal_id: "g-conc" })) as {
      budget: { limit_units: number; spent_units: number; reserved_units: number; remaining_units: number };
    };
    assert.equal(status.budget.spent_units, 0);
    assert.equal(status.budget.reserved_units, 90);
    assert.equal(status.budget.remaining_units, 10);

    // Read-only admit sees reserved_units accurately
    const readOk = (await router.dispatch("budget.admit", { goal_id: "g-conc", units: 10 })) as {
      admitted: boolean; remaining_units: number;
    };
    assert.equal(readOk.admitted, true);
    assert.equal(readOk.remaining_units, 10);
    const readNo = (await router.dispatch("budget.admit", { goal_id: "g-conc", units: 11 })) as { admitted: boolean };
    assert.equal(readNo.admitted, false);

    // budget.configure rejects limit_units < spent_units + reserved_units
    await expectLoopdError(
      router.dispatch("budget.configure", { goal_id: "g-conc", limit_units: 89 }),
      "BUDGET_EXCEEDED",
    );

    // Idempotent replay of an admitted reservation returns replayed=true without re-reserving
    const firstOk = successes[0]!.value as BudgetAdmitReserveResult;
    assert.equal(firstOk.reserved, true);
    assert.equal(firstOk.replayed, false);
    const replay = (await router.dispatch("budget.admit", {
      goal_id: "g-conc", units: 15, reserve: true,
      effect_id: firstOk.effect_id, turn_id: firstOk.reservation.turn_id,
    })) as BudgetAdmitReserveResult;
    assert.equal(replay.replayed, true);
    assert.equal(replay.request_digest, firstOk.request_digest);

    // Conflicting digest on same reservation effect_id -> CONFLICT
    await expectLoopdError(
      router.dispatch("budget.admit", {
        goal_id: "g-conc", units: 16, reserve: true,
        effect_id: firstOk.effect_id, turn_id: firstOk.reservation.turn_id,
      }),
      "CONFLICT",
    );

    // Reserved total unchanged after replay & conflict
    const statusFinal = (await router.dispatch("budget.status", { goal_id: "g-conc" })) as {
      budget: { reserved_units: number };
    };
    assert.equal(statusFinal.budget.reserved_units, 90);
  } finally {
    await wal.close();
  }
});

test("budget.spend, budget.release, and auto-release on turn.settle(failed): zero double-counting", async () => {
  const { wal, router } = await createWalEnv(200_000);
  try {
    await router.dispatch("goal.create", { id: "g-b", title: "Spend & Release", status: "active" });
    await router.dispatch("goal.create", { id: "g-other", title: "Other Goal", status: "active" });
    await router.dispatch("budget.configure", { goal_id: "g-b", limit_units: 100 });
    await router.dispatch("budget.configure", { goal_id: "g-other", limit_units: 100 });
    for (const [id, gid] of [["turn-1", "g-b"], ["turn-2", "g-b"], ["t-multi", "g-other"], ["t-other", "g-other"], ["t-rel", "g-other"]]) {
      await router.dispatch("turn.begin", { id, goal_id: gid, agent_id: "a1" });
    }

    // Case 1: actual < reserved (reserve 80, spend 50 -> spent=50, reserved=0, remaining=50)
    await router.dispatch("budget.admit", {
      goal_id: "g-b", units: 80, reserve: true, effect_id: "res-1", turn_id: "turn-1",
    });
    const sp1 = (await router.dispatch("budget.spend", {
      goal_id: "g-b", effect_id: "spend-1", reservation_effect_id: "res-1",
      turn_id: "turn-1", todo_id: "todo-1", units: 50,
    })) as BudgetSpendResult;
    assert.equal(sp1.replayed, false);
    assert.equal(sp1.settled_reserved_units, 80);
    assert.equal(sp1.entry.effect_ref, "spend-1");
    assert.equal(sp1.budget.spent_units, 50);
    assert.equal(sp1.budget.reserved_units, 0);
    assert.equal(sp1.budget.remaining_units, 50);

    // Settling an already-settled reservation fails with CONFLICT; releasing it also fails with CONFLICT!
    await expectLoopdError(
      router.dispatch("budget.spend", { goal_id: "g-b", effect_id: "spend-dup", reservation_effect_id: "res-1", units: 1 }),
      "CONFLICT",
    );
    await expectLoopdError(router.dispatch("budget.release", { effect_id: "res-1" }), "CONFLICT");

    // Case 2: actual > reserved within limit (remaining 50: reserve 30, spend 45 -> no double-count!)
    await router.dispatch("budget.admit", {
      goal_id: "g-b", units: 30, reserve: true, effect_id: "res-2", turn_id: "turn-2",
    });
    // Attempting spend exceeding total limit (50 + 55 > 100) rolls back cleanly, leaving res-2 active!
    await expectLoopdError(
      router.dispatch("budget.spend", {
        goal_id: "g-b", effect_id: "spend-over", reservation_effect_id: "res-2", units: 55,
      }),
      "BUDGET_EXCEEDED",
    );
    const sp2 = (await router.dispatch("budget.spend", {
      goal_id: "g-b", effect_id: "spend-2", reservation_effect_id: "res-2",
      replan_id: "replan-2", units: 45,
    })) as BudgetSpendResult;
    assert.equal(sp2.settled_reserved_units, 30);
    assert.equal(sp2.entry.effect_ref, "spend-2");
    assert.equal(sp2.budget.spent_units, 95);
    assert.equal(sp2.budget.reserved_units, 0);
    assert.equal(sp2.budget.remaining_units, 5);

    // Replaying spend-2 returns replayed=true without double-debiting
    const sp2Replay = (await router.dispatch("budget.spend", {
      goal_id: "g-b", effect_id: "spend-2", reservation_effect_id: "res-2",
      replan_id: "replan-2", units: 45,
    })) as BudgetSpendResult;
    assert.equal(sp2Replay.replayed, true);
    assert.equal(sp2Replay.settled_reserved_units, 30);

    // Case 3: budget.spend via turn_id settles ALL active reservations for that turn without double-counting
    await router.dispatch("budget.configure", { goal_id: "g-other", limit_units: 100 });
    await router.dispatch("budget.admit", { goal_id: "g-other", units: 20, reserve: true, effect_id: "ro-1", turn_id: "t-multi" });
    await router.dispatch("budget.admit", { goal_id: "g-other", units: 30, reserve: true, effect_id: "ro-2", turn_id: "t-multi" });
    await router.dispatch("budget.admit", { goal_id: "g-other", units: 40, reserve: true, effect_id: "ro-other", turn_id: "t-other" });

    // Cross-goal reservation_effect_id -> CONFLICT; missing -> NOT_FOUND
    await expectLoopdError(
      router.dispatch("budget.spend", { goal_id: "g-b", effect_id: "sp-xgoal", reservation_effect_id: "ro-1", units: 1 }),
      "CONFLICT",
    );
    await expectLoopdError(
      router.dispatch("budget.spend", { goal_id: "g-b", effect_id: "sp-missing", reservation_effect_id: "no-such-res", units: 1 }),
      "NOT_FOUND",
    );

    // t-multi holds 50, t-other holds 40; t-multi spending 60 leaves t-other's 40 protected (60+40=100 OK, 61+40 fails)
    await expectLoopdError(
      router.dispatch("budget.spend", { goal_id: "g-other", effect_id: "sp-steal", turn_id: "t-multi", units: 61 }),
      "BUDGET_EXCEEDED",
    );
    const spMulti = (await router.dispatch("budget.spend", {
      goal_id: "g-other", effect_id: "sp-multi", turn_id: "t-multi", units: 60,
    })) as BudgetSpendResult;
    assert.equal(spMulti.settled_reserved_units, 50);
    assert.equal(spMulti.budget.spent_units, 60);
    assert.equal(spMulti.budget.reserved_units, 40);
    assert.equal(spMulti.budget.remaining_units, 0);

    // Case 4: budget.release validation, idempotency, and by-turn release
    await expectLoopdError(router.dispatch("budget.release", {}), "INVALID_ARGUMENT");
    await expectLoopdError(router.dispatch("budget.release", { effect_id: "no-such" }), "NOT_FOUND");

    const rel1 = (await router.dispatch("budget.release", { effect_id: "ro-other", reason: "canceled" })) as BudgetReleaseResult;
    assert.equal(rel1.released_count, 1);
    assert.equal(rel1.released_units, 40);
    assert.equal(rel1.budget?.reserved_units, 0);
    assert.equal(rel1.budget?.remaining_units, 40);

    // Second release is idempotent (already_released: true), and spending a released reservation fails CONFLICT
    const rel2 = (await router.dispatch("budget.release", { effect_id: "ro-other" })) as BudgetReleaseResult;
    assert.equal(rel2.released_count, 0);
    assert.equal(rel2.released_units, 0);
    assert.equal(rel2.already_released, true);
    assert.equal(rel2.budget?.reserved_units, 0);
    await expectLoopdError(
      router.dispatch("budget.spend", { goal_id: "g-other", effect_id: "sp-released", reservation_effect_id: "ro-other", units: 1 }),
      "CONFLICT",
    );

    // Release by turn_id releases active holds & stays idempotent
    await router.dispatch("budget.admit", { goal_id: "g-other", units: 15, reserve: true, effect_id: "rt-1", turn_id: "t-rel" });
    await router.dispatch("budget.admit", { goal_id: "g-other", units: 10, reserve: true, effect_id: "rt-2", turn_id: "t-rel" });
    const relTurn = (await router.dispatch("budget.release", { turn_id: "t-rel", reason: "aborted" })) as BudgetReleaseResult;
    assert.equal(relTurn.released_count, 2);
    assert.equal(relTurn.released_units, 25);
    assert.equal(relTurn.budget?.reserved_units, 0);
    const relTurnAgain = (await router.dispatch("budget.release", { turn_id: "t-rel" })) as BudgetReleaseResult;
    assert.equal(relTurnAgain.released_count, 0);
    assert.equal(relTurnAgain.released_units, 0);
    assert.equal(relTurnAgain.budget?.reserved_units, 0);

    // Case 5: Auto-release on turn.settle(failed) vs preserving hold on turn.settle(completed)
    await router.dispatch("turn.begin", { id: "turn-fail", goal_id: "g-other", agent_id: "a1" });
    await router.dispatch("budget.admit", {
      goal_id: "g-other", units: 35, reserve: true, effect_id: "res-fail", turn_id: "turn-fail",
    });
    const failedSettle = (await router.dispatch("turn.settle", {
      turn_id: "turn-fail", effect_id: "eff-fail", status: "failed", failure_class: "fatal",
    })) as TurnSettleResult;
    assert.deepEqual(failedSettle.released_reservations, { released_count: 1, released_units: 35 });

    const bAfterFail = (await router.dispatch("budget.status", { goal_id: "g-other" })) as {
      budget: { reserved_units: number; remaining_units: number };
    };
    assert.equal(bAfterFail.budget.reserved_units, 0);
    assert.equal(bAfterFail.budget.remaining_units, 40);

    // Settling a turn as 'completed' does NOT auto-release so post-settle budget.spend can settle cleanly
    await router.dispatch("turn.begin", { id: "turn-ok", goal_id: "g-other", agent_id: "a1" });
    await router.dispatch("budget.admit", {
      goal_id: "g-other", units: 20, reserve: true, effect_id: "res-ok", turn_id: "turn-ok",
    });
    const okSettle = (await router.dispatch("turn.settle", {
      turn_id: "turn-ok", effect_id: "eff-ok", status: "completed",
    })) as TurnSettleResult;
    assert.deepEqual(okSettle.released_reservations, { released_count: 0, released_units: 0 });
    const spAfterOk = (await router.dispatch("budget.spend", {
      goal_id: "g-other", effect_id: "spend-after-ok", reservation_effect_id: "res-ok", units: 18,
    })) as BudgetSpendResult;
    assert.equal(spAfterOk.settled_reserved_units, 20);
    assert.equal(spAfterOk.budget.spent_units, 78);
    assert.equal(spAfterOk.budget.reserved_units, 0);
    assert.equal(spAfterOk.budget.remaining_units, 22);
  } finally {
    await wal.close();
  }
});
