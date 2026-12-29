import assert from "node:assert/strict";
import path from "node:path";
import test from "node:test";

import { LoopdError, type BudgetSpendResult, type TurnSettleResult } from "../src/primitives/index.ts";
import type { BudgetAdmitReserveResult, BudgetReleaseResult } from "../src/primitives/budget.ts";
import { callUdsRpc } from "../src/server/index.ts";
import { startDaemon } from "../src/server/daemon.ts";
import { cleanupTempDir, createWalEnv, makeTempDir } from "./_helpers.ts";

test("turn.watch: instant return, post-COMMIT wakeup, goal/kinds filtering, clamping, timeout, and shutdown UNAVAILABLE", async () => {
  const { wal, call, err } = createWalEnv(10_000);
  try {
    await call("goal.create", { id: "g1", title: "Watch Goal 1", status: "active" });
    await call("goal.create", { id: "g2", title: "Watch Goal 2", status: "active" });

    // 1. Immediate return when events already exist after_seq=0
    const initial = await call<{ events: Array<{ seq: number; kind: string; goal_id: string }>; next_seq: number | null; timed_out: boolean }>("turn.watch", {
      goal_id: "g1", after_seq: 0, timeout_ms: 5_000, limit: 50,
    });
    assert.equal(initial.timed_out, false);
    assert.equal(initial.events.length, 1);
    assert.equal(initial.events[0]!.goal_id, "g1");
    assert.equal(initial.events[0]!.kind, "goal.created");
    assert.equal(initial.next_seq, initial.events[0]!.seq);

    // 2. timeout_ms=0 returns immediately with empty result
    assert.deepEqual(
      await call("turn.watch", { goal_id: "g1", after_seq: initial.next_seq!, timeout_ms: 0 }),
      { events: [], next_seq: null, timed_out: true },
    );

    // 3. Post-COMMIT wakeup with goal_id + kinds filtering (ignores non-matching writes)
    let settledEarly = false;
    const watchPromise = call<{ events: Array<{ seq: number; kind: string; goal_id: string }>; next_seq: number | null; timed_out: boolean }>("turn.watch", {
      goal_id: "g1", after_seq: initial.next_seq!, timeout_ms: 5_000, kinds: ["turn.settled", "turn.late_outcome"], limit: 2000,
    }).then((res) => {
      settledEarly = true;
      return res;
    });

    await call("turn.begin", { id: "t-g2", goal_id: "g2", agent_id: "a1" });
    await call("turn.settle", { turn_id: "t-g2", effect_id: "eff-g2", status: "completed" });
    await call("turn.begin", { id: "t-g1", goal_id: "g1", agent_id: "a1" });
    await new Promise((r) => setTimeout(r, 15));
    assert.equal(settledEarly, false, "watcher woke prematurely on non-matching goal/kind");

    const t0 = Date.now();
    await call("turn.settle", { turn_id: "t-g1", effect_id: "eff-g1", status: "completed" });
    const woken = await watchPromise;
    const wakeLatencyMs = Date.now() - t0;
    assert.equal(woken.timed_out, false);
    assert.equal(woken.events.length, 1);
    assert.equal(woken.events[0]!.goal_id, "g1");
    assert.equal(woken.events[0]!.kind, "turn.settled");
    assert.equal(woken.next_seq, woken.events[0]!.seq);
    assert.ok(wakeLatencyMs < 500, `expected sub-ms/fast wakeup, got ${wakeLatencyMs}ms`);

    // 4. Short timeout returns cleanly
    assert.deepEqual(
      await call("turn.watch", { goal_id: "g1", after_seq: woken.next_seq!, timeout_ms: 25 }),
      { events: [], next_seq: null, timed_out: true },
    );

    // 5. Validation checks
    await err("turn.watch", { after_seq: -1 }, "INVALID_ARGUMENT");
    await err("turn.watch", { after_seq: 0, timeout_ms: -5 }, "INVALID_ARGUMENT");
    await err("turn.watch", { after_seq: 0, limit: 0 }, "INVALID_ARGUMENT");
    await err("turn.watch", { after_seq: 0, kinds: [""] }, "INVALID_ARGUMENT");
  } finally {
    await wal.close();
  }

  // 6. Live daemon shutdown aborts parked turn.watch immediately with UNAVAILABLE
  const dir = makeTempDir("loopd-v02-tbw-");
  const socketPath = path.join(dir, "loopd.sock");
  try {
    const daemon = await startDaemon({
      socketPath, dbPath: path.join(dir, "loopd.sqlite"), flushDelayMs: 1, maxBatchSize: 32, readPoolSize: 2, pidPath: `${socketPath}.pid`, help: false,
    });
    const watchRpc = callUdsRpc({ socketPath, method: "turn.watch", id: "watch-shutdown", params: { after_seq: 0, timeout_ms: 60_000 }, timeoutMs: 5_000 });
    for (const deadline = Date.now() + 1_000; daemon.watchHub.activeCount === 0 && Date.now() < deadline; ) {
      await new Promise((r) => setTimeout(r, 5));
    }
    assert.equal(daemon.watchHub.activeCount, 1);

    const sdStart = Date.now();
    const sdResp = await callUdsRpc({ socketPath, method: "system.shutdown", id: "sd-watch", timeoutMs: 5_000 });
    assert.equal(sdResp.ok, true);
    assert.ok(Date.now() - sdStart < 1_000, "shutdown stalled on parked turn.watch");

    const watchResp = await watchRpc;
    assert.equal(watchResp.ok, false);
    if (!watchResp.ok) assert.equal(watchResp.error.code, "UNAVAILABLE");
    await daemon.server.waitUntilClosed();
  } finally {
    cleanupTempDir(dir);
  }
});

test("turn.settle: late_outcome non-clobbering, replay, handover, fencing, freshness precedence, and circuit breaker", async () => {
  const { wal, advanceClock, call, err, getBudget, acquireAndClaim } = createWalEnv(50_000);
  try {
    await call("goal.create", { id: "g-cb", title: "Breaker Goal", status: "active" });
    await wal.enqueueWrite((db) => { db.prepare("UPDATE goals SET max_no_progress_turns = 2 WHERE id = 'g-cb'").run(); });
    await call("budget.configure", { goal_id: "g-cb", limit_units: 100 });
    await call("task.add", { id: "task-1", goal_id: "g-cb", title: "Task 1" });

    const { fencingToken } = await acquireAndClaim("task-1", "worker-1");
    assert.equal(fencingToken, 1);
    const ledgerNow = await call<{ next_seq: number }>("turn.ledger", { goal_id: "g-cb" });

    // turn.begin enforces if_ledger_seq freshness
    await err("turn.begin", { id: "turn-stale", goal_id: "g-cb", agent_id: "worker-1", if_ledger_seq: 0 }, "CONFLICT");
    const began = await call<{ turn: { status: string; failure_class: string | null; progress_made: boolean } }>("turn.begin", {
      id: "turn-1", goal_id: "g-cb", task_id: "task-1", agent_id: "worker-1", if_ledger_seq: ledgerNow.next_seq,
    });
    assert.equal(began.turn.status, "running");
    assert.equal(began.turn.failure_class, null);
    assert.equal(began.turn.progress_made, true);

    // turn.recover recognizes both 'running' and legacy 'active' rows
    await wal.enqueueWrite((db) => {
      db.prepare("INSERT INTO turns (id, goal_id, task_id, agent_id, status, started_at_ms, failure_class, progress_made) VALUES ('turn-legacy', 'g-cb', NULL, 'worker-old', 'active', 49000, NULL, 1)").run();
    });
    const recovered = await call<{ unsettled_turns: Array<{ id: string; status: string; failure_class: string | null; progress_made: boolean }> }>("turn.recover", { goal_id: "g-cb" });
    assert.deepEqual(recovered.unsettled_turns.map((t) => t.id), ["turn-legacy", "turn-1"]);
    assert.equal(recovered.unsettled_turns[0]!.progress_made, true);
    assert.equal(recovered.unsettled_turns[0]!.failure_class, null);

    // Fencing check on turn.settle rejects wrong fencing_token with LEASE_EXPIRED
    await err("turn.settle", { turn_id: "turn-1", effect_id: "eff-bad-fence", status: "completed", fencing_token: 99 }, "LEASE_EXPIRED");

    // Reserve budget on turn-1, then settle as 'handover' -> progress=true, auto-releases reservation
    await call("budget.admit", { goal_id: "g-cb", units: 25, reserve: true, effect_id: "res-handover", turn_id: "turn-1" });
    const seqBeforeSettle = (await call<{ next_seq: number }>("turn.ledger", { goal_id: "g-cb" })).next_seq;
    const handover = await call<TurnSettleResult>("turn.settle", {
      turn_id: "turn-1", effect_id: "eff-handover", status: "handover",
      fencing_token: 1, if_ledger_seq: seqBeforeSettle, result: { checkpoint: "50%" },
    });
    assert.equal(handover.replayed, false);
    assert.equal(handover.turn.status, "handover");
    assert.equal(handover.turn.progress_made, true);
    assert.deepEqual(handover.released_reservations, { released_count: 1, released_units: 25 });
    assert.deepEqual(handover.circuit_breaker, { streak: 0, tripped: false, action: null });

    const budgetAfterHandover = await getBudget("g-cb");
    assert.equal(budgetAfterHandover.reserved_units, 0);
    assert.equal(budgetAfterHandover.remaining_units, 100);

    // CRITICAL ORDER: Replay of eff-handover with now-STALE if_ledger_seq MUST succeed (idempotency before freshness)!
    const replayHandover = await call<TurnSettleResult>("turn.settle", {
      turn_id: "turn-1", effect_id: "eff-handover", status: "handover",
      fencing_token: 1, if_ledger_seq: seqBeforeSettle, result: { checkpoint: "50%" },
    });
    assert.equal(replayHandover.replayed, true);
    assert.equal(replayHandover.request_digest, handover.request_digest);

    // Settling already-settled turn-1 WITHOUT late_outcome -> CONFLICT
    await err("turn.settle", { turn_id: "turn-1", effect_id: "eff-clobber", status: "failed" }, "CONFLICT");

    // Late-outcome path: DOES NOT clobber terminal turns row; records immutable turn.late_outcome event
    advanceClock(100);
    const late1 = await call<TurnSettleResult>("turn.settle", {
      turn_id: "turn-1", effect_id: "eff-late-1", status: "completed", failure_class: "retryable", late_outcome: true, result: { b: 2, a: 1 },
    });
    assert.equal(late1.replayed, false);
    assert.equal(late1.late_outcome_recorded, true);
    assert.ok(typeof late1.late_event_seq === "number" && late1.late_event_seq > 0);
    assert.equal(late1.turn.status, "handover");
    assert.equal(late1.turn.effect_id, "eff-handover");
    assert.deepEqual(late1.turn.result, { checkpoint: "50%" });

    const dbTurn = wal.read((db) => db.prepare("SELECT status, effect_id, result_json FROM turns WHERE id = 'turn-1'").get() as {
      status: string; effect_id: string; result_json: string;
    });
    assert.deepEqual({ ...dbTurn }, { status: "handover", effect_id: "eff-handover", result_json: '{"checkpoint":"50%"}' });

    // Replay of late_outcome with permuted result keys -> idempotent, zero duplicate turn.late_outcome events
    const lateReplay = await call<TurnSettleResult>("turn.settle", {
      turn_id: "turn-1", effect_id: "eff-late-1", status: "completed", failure_class: "retryable", late_outcome: true, result: { a: 1, b: 2 },
    });
    assert.equal(lateReplay.replayed, true);
    assert.equal(lateReplay.late_outcome_recorded, true);
    assert.equal(lateReplay.late_event_seq, late1.late_event_seq);

    const lateEvents = await call<{ events: Array<{ seq: number; payload: Record<string, unknown> }> }>("turn.ledger", {
      goal_id: "g-cb", turn_id: "turn-1", kind: "turn.late_outcome",
    });
    assert.equal(lateEvents.events.length, 1);
    assert.equal(lateEvents.events[0]!.payload["original_status"], "handover");
    assert.equal(lateEvents.events[0]!.payload["status"], "completed");
    assert.equal(lateEvents.events[0]!.payload["failure_class"], "retryable");

    // Conflicting late_outcome replay on same effect_id -> CONFLICT
    await err("turn.settle", { turn_id: "turn-1", effect_id: "eff-late-1", status: "failed", late_outcome: true }, "CONFLICT");

    // Circuit breaker trip on max_no_progress_turns=2
    await call("turn.begin", { id: "turn-np-1", goal_id: "g-cb", agent_id: "worker-1" });
    const np1 = await call<TurnSettleResult>("turn.settle", { turn_id: "turn-np-1", effect_id: "eff-np-1", status: "failed", failure_class: "retryable" });
    assert.equal(np1.turn.progress_made, false);
    assert.equal(np1.turn.failure_class, "retryable");
    assert.deepEqual(np1.circuit_breaker, { streak: 1, tripped: false, action: null });

    await call("turn.begin", { id: "turn-np-2", goal_id: "g-cb", agent_id: "worker-1" });
    const np2 = await call<TurnSettleResult>("turn.settle", { turn_id: "turn-np-2", effect_id: "eff-np-2", status: "outcome_unknown", failure_class: "outcome_unknown" });
    assert.equal(np2.turn.status, "outcome_unknown");
    assert.equal(np2.turn.progress_made, false);
    assert.deepEqual(np2.circuit_breaker, { streak: 2, tripped: true, action: "waiting_human" });

    const goalRow = wal.read((db) => db.prepare("SELECT status, no_progress_streak FROM goals WHERE id = 'g-cb'").get() as {
      status: string; no_progress_streak: number;
    });
    assert.deepEqual({ ...goalRow }, { status: "waiting_human", no_progress_streak: 2 });
    assert.equal((await call<{ events: unknown[] }>("turn.ledger", { goal_id: "g-cb", kind: "circuit_breaker.tripped" })).events.length, 1);

    // While tripped in waiting_human, turn.begin is rejected (P1-05 goal runnable boundary)
    await err("turn.begin", { id: "turn-while-waiting", goal_id: "g-cb", agent_id: "worker-1" }, "CONFLICT");
    await call("goal.transition", { id: "g-cb", to_status: "active" });

    // Stale if_ledger_seq and invalid status/failure_class rejected
    await call("turn.begin", { id: "turn-fresh", goal_id: "g-cb", agent_id: "worker-1" });
    await err("turn.settle", { turn_id: "turn-fresh", effect_id: "eff-stale-settle", status: "completed", if_ledger_seq: 1 }, "CONFLICT");
    await err("turn.settle", { turn_id: "turn-fresh", effect_id: "eff-bad-st", status: "running" }, "INVALID_ARGUMENT");
    await err("turn.settle", { turn_id: "turn-fresh", effect_id: "eff-bad-fc", status: "failed", failure_class: "unknown_kind" }, "INVALID_ARGUMENT");

    // Explicit progress overrides
    const failWithProg = await call<TurnSettleResult>("turn.settle", { turn_id: "turn-fresh", effect_id: "eff-fail-prog", status: "failed", failure_class: "retryable", progress: true });
    assert.equal(failWithProg.turn.progress_made, true);
    assert.deepEqual(failWithProg.circuit_breaker, { streak: 0, tripped: false, action: null });

    await call("turn.begin", { id: "turn-comp-np", goal_id: "g-cb", agent_id: "worker-1" });
    const compNoProg = await call<TurnSettleResult>("turn.settle", { turn_id: "turn-comp-np", effect_id: "eff-comp-np", status: "completed", progress: false });
    assert.equal(compNoProg.turn.progress_made, false);
    assert.deepEqual(compNoProg.circuit_breaker, { streak: 1, tripped: false, action: null });

    // status='canceled' auto-releases reservations
    await call("turn.begin", { id: "turn-canc", goal_id: "g-cb", agent_id: "worker-1" });
    await call("budget.admit", { goal_id: "g-cb", units: 15, reserve: true, effect_id: "res-canc", turn_id: "turn-canc" });
    const canc = await call<TurnSettleResult>("turn.settle", { turn_id: "turn-canc", effect_id: "eff-canc", status: "canceled" });
    assert.deepEqual(canc.released_reservations, { released_count: 1, released_units: 15 });
    await call("goal.transition", { id: "g-cb", to_status: "active" });

    // Expired lease fencing check rejects with LEASE_EXPIRED
    await call("turn.begin", { id: "turn-exp", goal_id: "g-cb", task_id: "task-1", agent_id: "worker-1" });
    advanceClock(20_000);
    await err("turn.settle", { turn_id: "turn-exp", effect_id: "eff-exp-fence", status: "completed", fencing_token: 1 }, "LEASE_EXPIRED");
  } finally {
    await wal.close();
  }
});

test("budget.admit(reserve:true): concurrent overspend prevention, idempotency, and configure floor", async () => {
  const { wal, call, err, getBudget } = createWalEnv(100_000);
  try {
    await call("goal.create", { id: "g-conc", title: "Concurrent Budget", status: "active" });
    await call("budget.configure", { goal_id: "g-conc", limit_units: 100 });
    await err("budget.admit", { goal_id: "g-conc", units: 10, reserve: true }, "INVALID_ARGUMENT");

    // 20 parallel callers each trying to reserve 15 units against limit=100 -> strictly 6 succeed (90 <= 100)!
    for (let i = 0; i < 20; i++) await call("turn.begin", { id: `turn-conc-${i}`, goal_id: "g-conc", agent_id: `w-${i}` });
    const settled = await Promise.allSettled(
      Array.from({ length: 20 }, (_, i) =>
        call<BudgetAdmitReserveResult>("budget.admit", { goal_id: "g-conc", units: 15, reserve: true, effect_id: `res-conc-${i}`, turn_id: `turn-conc-${i}` }),
      ),
    );
    const successes = settled.filter((s): s is PromiseFulfilledResult<BudgetAdmitReserveResult> => s.status === "fulfilled");
    const failures = settled.filter((s): s is PromiseRejectedResult => s.status === "rejected");

    assert.equal(successes.length, 6, `expected exactly 6 admitted reservations, got ${successes.length}`);
    assert.equal(failures.length, 14);
    for (const f of failures) assert.ok(f.reason instanceof LoopdError && f.reason.code === "BUDGET_EXCEEDED");

    const status = await getBudget("g-conc");
    assert.equal(status.spent_units, 0);
    assert.equal(status.reserved_units, 90);
    assert.equal(status.remaining_units, 10);

    // Read-only admit sees reserved_units accurately; configure rejects limit < spent + reserved
    const readOk = await call<{ admitted: boolean; remaining_units: number }>("budget.admit", { goal_id: "g-conc", units: 10 });
    assert.equal(readOk.admitted, true);
    assert.equal(readOk.remaining_units, 10);
    assert.equal((await call<{ admitted: boolean }>("budget.admit", { goal_id: "g-conc", units: 11 })).admitted, false);
    await err("budget.configure", { goal_id: "g-conc", limit_units: 89 }, "BUDGET_EXCEEDED");

    // Idempotent replay and conflict check
    const firstOk = successes[0]!.value as BudgetAdmitReserveResult;
    assert.equal(firstOk.reserved, true);
    assert.equal(firstOk.replayed, false);
    const replay = await call<BudgetAdmitReserveResult>("budget.admit", {
      goal_id: "g-conc", units: 15, reserve: true, effect_id: firstOk.effect_id, turn_id: firstOk.reservation.turn_id,
    });
    assert.equal(replay.replayed, true);
    assert.equal(replay.request_digest, firstOk.request_digest);

    await err("budget.admit", { goal_id: "g-conc", units: 16, reserve: true, effect_id: firstOk.effect_id, turn_id: firstOk.reservation.turn_id }, "CONFLICT");
    assert.equal((await getBudget("g-conc")).reserved_units, 90);
  } finally {
    await wal.close();
  }
});

test("budget.spend, budget.release, and auto-release on turn.settle(failed): zero double-counting", async () => {
  const { wal, call, err, getBudget } = createWalEnv(200_000);
  try {
    await call("goal.create", { id: "g-b", title: "Spend & Release", status: "active" });
    await call("goal.create", { id: "g-other", title: "Other Goal", status: "active" });
    await call("budget.configure", { goal_id: "g-b", limit_units: 100 });
    await call("budget.configure", { goal_id: "g-other", limit_units: 100 });
    for (const [id, gid] of [["turn-1", "g-b"], ["turn-2", "g-b"], ["t-multi", "g-other"], ["t-other", "g-other"], ["t-rel", "g-other"]]) {
      await call("turn.begin", { id, goal_id: gid, agent_id: "a1" });
    }

    // Case 1: actual < reserved (reserve 80, spend 50 -> spent=50, reserved=0, remaining=50)
    await call("budget.admit", { goal_id: "g-b", units: 80, reserve: true, effect_id: "res-1", turn_id: "turn-1" });
    const sp1 = await call<BudgetSpendResult>("budget.spend", {
      goal_id: "g-b", effect_id: "spend-1", reservation_effect_id: "res-1", turn_id: "turn-1", todo_id: "todo-1", units: 50,
    });
    assert.equal(sp1.replayed, false);
    assert.equal(sp1.settled_reserved_units, 80);
    assert.equal(sp1.entry.effect_ref, "spend-1");
    assert.equal(sp1.budget.spent_units, 50);
    assert.equal(sp1.budget.reserved_units, 0);
    assert.equal(sp1.budget.remaining_units, 50);

    await err("budget.spend", { goal_id: "g-b", effect_id: "spend-dup", reservation_effect_id: "res-1", units: 1 }, "CONFLICT");
    await err("budget.release", { effect_id: "res-1" }, "CONFLICT");

    // Case 2: actual > reserved within limit (remaining 50: reserve 30, spend 45 -> no double-count!)
    await call("budget.admit", { goal_id: "g-b", units: 30, reserve: true, effect_id: "res-2", turn_id: "turn-2" });
    await err("budget.spend", { goal_id: "g-b", effect_id: "spend-over", reservation_effect_id: "res-2", units: 55 }, "BUDGET_EXCEEDED");
    const sp2 = await call<BudgetSpendResult>("budget.spend", {
      goal_id: "g-b", effect_id: "spend-2", reservation_effect_id: "res-2", replan_id: "replan-2", units: 45,
    });
    assert.equal(sp2.settled_reserved_units, 30);
    assert.equal(sp2.entry.effect_ref, "spend-2");
    assert.equal(sp2.budget.spent_units, 95);
    assert.equal(sp2.budget.reserved_units, 0);
    assert.equal(sp2.budget.remaining_units, 5);

    const sp2Replay = await call<BudgetSpendResult>("budget.spend", {
      goal_id: "g-b", effect_id: "spend-2", reservation_effect_id: "res-2", replan_id: "replan-2", units: 45,
    });
    assert.equal(sp2Replay.replayed, true);
    assert.equal(sp2Replay.settled_reserved_units, 30);

    // Case 3: budget.spend via turn_id settles ALL active reservations for that turn without double-counting
    await call("budget.configure", { goal_id: "g-other", limit_units: 100 });
    await call("budget.admit", { goal_id: "g-other", units: 20, reserve: true, effect_id: "ro-1", turn_id: "t-multi" });
    await call("budget.admit", { goal_id: "g-other", units: 30, reserve: true, effect_id: "ro-2", turn_id: "t-multi" });
    await call("budget.admit", { goal_id: "g-other", units: 40, reserve: true, effect_id: "ro-other", turn_id: "t-other" });

    await err("budget.spend", { goal_id: "g-b", effect_id: "sp-xgoal", reservation_effect_id: "ro-1", units: 1 }, "CONFLICT");
    await err("budget.spend", { goal_id: "g-b", effect_id: "sp-missing", reservation_effect_id: "no-such-res", units: 1 }, "NOT_FOUND");
    await err("budget.spend", { goal_id: "g-other", effect_id: "sp-steal", turn_id: "t-multi", units: 61 }, "BUDGET_EXCEEDED");

    const spMulti = await call<BudgetSpendResult>("budget.spend", { goal_id: "g-other", effect_id: "sp-multi", turn_id: "t-multi", units: 60 });
    assert.equal(spMulti.settled_reserved_units, 50);
    assert.equal(spMulti.budget.spent_units, 60);
    assert.equal(spMulti.budget.reserved_units, 40);
    assert.equal(spMulti.budget.remaining_units, 0);

    // Case 4: budget.release validation, idempotency, and by-turn release
    await err("budget.release", {}, "INVALID_ARGUMENT");
    await err("budget.release", { effect_id: "no-such" }, "NOT_FOUND");

    const rel1 = await call<BudgetReleaseResult>("budget.release", { effect_id: "ro-other", reason: "canceled" });
    assert.equal(rel1.released_count, 1);
    assert.equal(rel1.released_units, 40);
    assert.equal(rel1.budget?.reserved_units, 0);
    assert.equal(rel1.budget?.remaining_units, 40);

    const rel2 = await call<BudgetReleaseResult>("budget.release", { effect_id: "ro-other" });
    assert.equal(rel2.released_count, 0);
    assert.equal(rel2.released_units, 0);
    assert.equal(rel2.already_released, true);
    assert.equal(rel2.budget?.reserved_units, 0);
    await err("budget.spend", { goal_id: "g-other", effect_id: "sp-released", reservation_effect_id: "ro-other", units: 1 }, "CONFLICT");

    await call("budget.admit", { goal_id: "g-other", units: 15, reserve: true, effect_id: "rt-1", turn_id: "t-rel" });
    await call("budget.admit", { goal_id: "g-other", units: 10, reserve: true, effect_id: "rt-2", turn_id: "t-rel" });
    const relTurn = await call<BudgetReleaseResult>("budget.release", { turn_id: "t-rel", reason: "aborted" });
    assert.equal(relTurn.released_count, 2);
    assert.equal(relTurn.released_units, 25);
    assert.equal(relTurn.budget?.reserved_units, 0);
    const relTurnAgain = await call<BudgetReleaseResult>("budget.release", { turn_id: "t-rel" });
    assert.equal(relTurnAgain.released_count, 0);
    assert.equal(relTurnAgain.released_units, 0);
    assert.equal(relTurnAgain.budget?.reserved_units, 0);

    // Case 5: Auto-release on turn.settle(failed) vs preserving hold on turn.settle(completed)
    await call("turn.begin", { id: "turn-fail", goal_id: "g-other", agent_id: "a1" });
    await call("budget.admit", { goal_id: "g-other", units: 35, reserve: true, effect_id: "res-fail", turn_id: "turn-fail" });
    const failedSettle = await call<TurnSettleResult>("turn.settle", { turn_id: "turn-fail", effect_id: "eff-fail", status: "failed", failure_class: "fatal" });
    assert.deepEqual(failedSettle.released_reservations, { released_count: 1, released_units: 35 });

    const bAfterFail = await getBudget("g-other");
    assert.equal(bAfterFail.reserved_units, 0);
    assert.equal(bAfterFail.remaining_units, 40);

    await call("turn.begin", { id: "turn-ok", goal_id: "g-other", agent_id: "a1" });
    await call("budget.admit", { goal_id: "g-other", units: 20, reserve: true, effect_id: "res-ok", turn_id: "turn-ok" });
    const okSettle = await call<TurnSettleResult>("turn.settle", { turn_id: "turn-ok", effect_id: "eff-ok", status: "completed" });
    assert.deepEqual(okSettle.released_reservations, { released_count: 0, released_units: 0 });
    const spAfterOk = await call<BudgetSpendResult>("budget.spend", {
      goal_id: "g-other", effect_id: "spend-after-ok", reservation_effect_id: "res-ok", units: 18,
    });
    assert.equal(spAfterOk.settled_reserved_units, 20);
    assert.equal(spAfterOk.budget.spent_units, 78);
    assert.equal(spAfterOk.budget.reserved_units, 0);
    assert.equal(spAfterOk.budget.remaining_units, 22);
  } finally {
    await wal.close();
  }
});
