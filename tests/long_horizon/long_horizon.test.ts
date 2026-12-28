import assert from "node:assert/strict";
import { after, describe, test } from "node:test";

import {
  LiveLoopd, MockLlmServer, ReportCollector, VirtualClock,
  asEvents, asTasks, createDstRng, deriveSeed, execCompleteTurn, percentile, resolveDstSeed, sleep, unwrapObj,
  type MockFaultMode,
} from "./sim_harness.ts";

const SEED = resolveDstSeed();
const REPORTS = new ReportCollector();

describe(`Long-Horizon Time-Compressed Chaos Suite (DST_SEED=${SEED})`, () => {
  after(() => { REPORTS.flushIfConfigured(SEED); });

  // 1. horizon-200-continuity
  test("1. horizon-200-continuity: 200 turns + 30 task.supersede mutations, no O(N^2), <5% delta tax", async () => {
    const tStart = performance.now();
    const rng = createDstRng(deriveSeed(SEED, "horizon-200-continuity"));
    const loopd = new LiveLoopd("h200"), llm = new MockLlmServer();
    try {
      await Promise.all([loopd.start(), llm.start()]);
      const client = await loopd.connect();
      const goalId = `g-h200-${SEED}`, LANES = 4, TOTAL = 200;
      await client.callOk("goal.create", { id: goalId, title: "200-turn continuity", status: "active" });
      await client.callOk("budget.configure", { goal_id: goalId, limit_units: 100_000 });

      const activeIds: string[] = [];
      for (let i = 0; i < TOTAL; i++) {
        const id = `h200-t${String(i).padStart(3, "0")}`;
        await client.callOk("task.add", { id, goal_id: goalId, title: `Step ${i}`, depends_on: i >= LANES ? [activeIds[i - LANES]!] : [], payload: { idx: i } });
        activeIds.push(id);
      }

      const triggerTurns = new Set(Array.from({ length: 30 }, (_, k) => 2 + k * 5));
      const completedIds = new Set<string>(), mutatedSlots = new Set<number>();
      let cursorSeq = (await client.latestSeq(goalId, 0)).seq, supersedesDone = 0;
      const latenciesMs: number[] = [], deltaBytes: number[] = [];

      for (let turnIdx = 1; turnIdx <= TOTAL; turnIdx++) {
        if (triggerTurns.has(turnIdx)) {
          const cands = activeIds.map((_, idx) => idx).filter((idx) => idx < TOTAL - LANES && !mutatedSlots.has(idx) && !completedIds.has(activeIds[idx]!));
          assert.ok(cands.length > 0, `turn ${turnIdx}: no pending task to supersede`);
          const targetIdx = cands[rng.int(0, Math.min(cands.length - 1, 24))]!;
          mutatedSlots.add(targetIdx);
          const oldId = activeIds[targetIdx]!, newId = `${oldId}-v2`;
          const sup = await client.callOk("task.supersede", { id: oldId, new_task: { id: newId, title: `Replanned ${oldId}`, payload: { turn: turnIdx } }, rewire_dependents: true });
          assert.equal(unwrapObj(sup, "superseded").status, "superseded");
          assert.equal(unwrapObj(sup, "replacement").status, "pending");
          assert.ok(((sup.rewired_dependents as string[]) ?? []).length >= 1);
          activeIds[targetIdx] = newId;
          supersedesDone += 1;
        }

        const cpStart = performance.now();
        const ready = asTasks(await client.callOk("task.list", { goal_id: goalId, ready_only: true, limit: 8 }));
        assert.ok(ready.length > 0, `turn ${turnIdx}: expected ready task`);
        const taskId = String(ready[0]!.id);
        await execCompleteTurn(client, llm, { goalId, taskId, turnId: `turn-h200-${turnIdx}`, worker: `w-${turnIdx % LANES}`, tag: `h200-${turnIdx}`, reserveUnits: 12, spendUnits: 10 });
        completedIds.add(taskId);
        const delta = await client.latestSeq(goalId, cursorSeq);
        assert.ok(delta.events.length > 0 && delta.seq > cursorSeq);
        cursorSeq = delta.seq;
        deltaBytes.push(Buffer.byteLength(JSON.stringify(delta.events), "utf8"));
        latenciesMs.push(performance.now() - cpStart);
      }

      await client.callOk("goal.transition", { id: goalId, to_status: "verifying" });
      await client.callOk("goal.transition", { id: goalId, to_status: "completed" });
      const allTasks = asTasks(await client.callOk("task.list", { goal_id: goalId, limit: 500 }));
      assert.equal(allTasks.filter((t) => t.status === "completed").length, TOTAL);
      assert.equal(allTasks.filter((t) => t.status === "superseded").length, 30);
      assert.equal(supersedesDone, 30);

      const allEvents = asEvents(await client.callOk("turn.ledger", { goal_id: goalId, after_seq: 0, limit: 10_000 }));
      for (let i = 1; i < allEvents.length; i++) assert.ok(Number(allEvents[i]!.seq) > Number(allEvents[i - 1]!.seq));
      const fullBytes = Buffer.byteLength(JSON.stringify(allEvents), "utf8");
      const avgDeltaPct = ((deltaBytes.reduce((a, b) => a + b, 0) / deltaBytes.length) / fullBytes) * 100;
      const maxDeltaPct = (Math.max(...deltaBytes) / fullBytes) * 100;
      const medEarly = percentile(latenciesMs.slice(0, 50), 50), medLate = percentile(latenciesMs.slice(150, 200), 50);
      const ratio = medLate / Math.max(0.05, medEarly);

      assert.ok(ratio <= 2.5, `O(N^2) degradation: early=${medEarly.toFixed(2)}ms, late=${medLate.toFixed(2)}ms, ratio=${ratio.toFixed(2)}x`);
      assert.ok(avgDeltaPct < 5 && maxDeltaPct < 5, `delta context tax >= 5%: avg=${avgDeltaPct.toFixed(2)}%, max=${maxDeltaPct.toFixed(2)}%`);

      REPORTS.record({
        id: "horizon-200-continuity", passed: true, duration_ms: Number((performance.now() - tStart).toFixed(1)),
        redlines: { no_o_n2_degradation: ratio <= 2.5, delta_tax_lt_5pct: maxDeltaPct < 5, all_surviving_completed: true, monotonic_seq: true },
        metrics: {
          turns: TOTAL, supersedes: supersedesDone, med_t1_50_ms: Number(medEarly.toFixed(2)), med_t151_200_ms: Number(medLate.toFixed(2)),
          latency_ratio: Number(ratio.toFixed(2)), avg_delta_tax_pct: Number(avgDeltaPct.toFixed(2)), max_delta_tax_pct: Number(maxDeltaPct.toFixed(2)), ledger_events: allEvents.length,
        },
      });
    } finally { await Promise.allSettled([loopd.cleanup(), llm.close()]); }
  });

  // 2. chaos-crash-72h
  test("2. chaos-crash-72h: 100+ turns, 15 real SIGKILLs, 5 429/529 retries, 3 outcome_unknown + late outcomes", async () => {
    const tStart = performance.now();
    const rng = createDstRng(deriveSeed(SEED, "chaos-crash-72h"));
    const vClock = new VirtualClock(Date.now());
    const loopd = new LiveLoopd("chaos72h"), llm = new MockLlmServer();
    try {
      await Promise.all([loopd.start(), llm.start()]);
      let client = await loopd.connect();
      const goalId = `g-chaos72h-${SEED}`, TOTAL = 100;
      await client.callOk("goal.create", { id: goalId, title: "72h chaos endurance", status: "active" });
      await client.callOk("budget.configure", { goal_id: goalId, limit_units: 100_000 });

      const perm = rng.shuffle(Array.from({ length: TOTAL }, (_, i) => i));
      const sigkillSet = new Set(perm.slice(0, 15)), unknownSet = new Set(perm.slice(20, 23));
      const retrySet = new Map<number, MockFaultMode>();
      perm.slice(15, 20).forEach((idx, k) => retrySet.set(idx, k % 2 === 0 ? "rate_limit_429" : "overloaded_529"));

      for (let i = 0; i < TOTAL; i++) {
        await client.callOk("task.add", {
          id: `ct-${String(i).padStart(3, "0")}`, goal_id: goalId, title: `Chaos ${i}`,
          depends_on: i > 0 ? [`ct-${String(i - 1).padStart(3, "0")}`] : [], max_attempts: 4,
        });
      }

      let sigkills = 0, retryFaults = 0, unknownFaults = 0, totalTurns = 0, expectedSpent = 0;
      const orphanedTurns: string[] = [], ackedSpends: Array<Record<string, unknown>> = [];

      for (let i = 0; i < TOTAL; i++) {
        const taskId = `ct-${String(i).padStart(3, "0")}`, units = rng.int(5, 15);
        vClock.advance(Math.floor((72 * 3600_000) / TOTAL), `task-${i}`);

        if (retrySet.has(i)) {
          const tok1 = Number(unwrapObj(await client.callOk("lease.acquire", { resource_key: `task:${taskId}`, owner: "w-r", ttl_ms: 30_000 }), "lease").fencing_token);
          await client.callOk("task.claim", { id: taskId, owner: "w-r", fencing_token: tok1 });
          const tFail = `turn-ct-${i}-r`;
          await client.callOk("turn.begin", { id: tFail, goal_id: goalId, task_id: taskId, agent_id: "w-r" });
          await client.callOk("budget.admit", { goal_id: goalId, units, reserve: true, effect_id: `res-ct-${i}-r`, turn_id: tFail });
          totalTurns += 1;
          const rep = await llm.invoke({ goal_id: goalId, task_id: taskId, turn_id: tFail, worker_id: "w-r", attempt: 1, fault: retrySet.get(i)!, tokens_hint: units });
          assert.ok(rep.http_status === 429 || rep.http_status === 529);
          const st = await client.callOk("turn.settle", { turn_id: tFail, effect_id: `st-ct-${i}-r`, status: "failed", failure_class: "retryable", progress: false, fencing_token: tok1, result: { http_status: rep.http_status } });
          assert.equal((st.released_reservations as { released_count: number }).released_count, 1);
          const fTask = unwrapObj(await client.callOk("task.fail", { id: taskId, owner: "w-r", fencing_token: tok1, failure_class: "retryable", auto_requeue: true, delay_ms: 150, reason: rep.output }), "task");
          assert.equal(fTask.status, "pending");
          await client.callExpectError("task.claim", { id: taskId, owner: "w-r2" }, "CONFLICT");
          assert.ok(!asTasks(await client.callOk("task.list", { goal_id: goalId, ready_only: true, limit: 16 })).some((t) => t.id === taskId));
          await sleep(175);
          retryFaults += 1;
        }

        if (unknownSet.has(i)) {
          const oldTok = Number(unwrapObj(await client.callOk("lease.acquire", { resource_key: `task:${taskId}`, owner: "w-stale", ttl_ms: 35 }), "lease").fencing_token);
          await client.callOk("task.claim", { id: taskId, owner: "w-stale", fencing_token: oldTok });
          const tOrph = `turn-ct-${i}-o`;
          await client.callOk("turn.begin", { id: tOrph, goal_id: goalId, task_id: taskId, agent_id: "w-stale" });
          await client.callOk("budget.admit", { goal_id: goalId, units, reserve: true, effect_id: `res-ct-${i}-o`, turn_id: tOrph });
          totalTurns += 1;
          orphanedTurns.push(tOrph);
          const hang = llm.invoke({ goal_id: goalId, task_id: taskId, turn_id: tOrph, worker_id: "w-stale", attempt: 1, fault: "ambiguous_hang", tokens_hint: units });
          await sleep(45);
          const sw = await client.callOk("lease.sweep_expired", { backoff_ms: 15 });
          assert.ok((sw.orphaned_turns as string[]).includes(tOrph) && (sw.reclaimed_tasks as string[]).includes(taskId));
          expectedSpent += units;
          await hang;
          await client.callExpectError("turn.settle", { turn_id: tOrph, effect_id: `st-clobber-${i}`, status: "completed", result: { spoof: true } }, "CONFLICT");
          const late = await client.callOk("turn.settle", { turn_id: tOrph, effect_id: `st-late-${i}`, status: "completed", late_outcome: true, result: { late: true } });
          assert.equal(late.late_outcome_recorded, true);
          assert.equal(unwrapObj(late, "turn").status, "outcome_unknown");
          await client.callExpectError("task.complete", { id: taskId, owner: "w-stale", fencing_token: oldTok }, "LEASE_EXPIRED");
          await sleep(20);
          unknownFaults += 1;
        }

        const worker = `w-m${i % 3}`;
        const token = Number(unwrapObj(await client.callOk("lease.acquire", { resource_key: `task:${taskId}`, owner: worker, ttl_ms: 30_000 }), "lease").fencing_token);
        await client.callOk("task.claim", { id: taskId, owner: worker, fencing_token: token });
        const turnId = `turn-ct-${i}-ok`, resEff = `res-ct-${i}-ok`;
        const spendParams = { goal_id: goalId, turn_id: turnId, todo_id: taskId, effect_id: `sp-ct-${i}-ok`, reservation_effect_id: resEff, units };
        const settleParams = { turn_id: turnId, effect_id: `st-ct-${i}-ok`, status: "completed", fencing_token: token, result: { task: taskId } };
        await client.callOk("turn.begin", { id: turnId, goal_id: goalId, task_id: taskId, agent_id: worker });
        await client.callOk("budget.admit", { goal_id: goalId, units, reserve: true, effect_id: resEff, turn_id: turnId });
        totalTurns += 1;
        const rep = await llm.invoke({ goal_id: goalId, task_id: taskId, turn_id: turnId, worker_id: worker, attempt: 2, tokens_hint: units });
        await client.callOk("turn.record_event", { goal_id: goalId, turn_id: turnId, kind: "checkpoint", payload: { out: rep.output } });

        const crashHere = sigkillSet.has(i), crashPost = crashHere && rng.bool(0.5);
        if (crashHere && !crashPost) {
          const oldPid = await loopd.sigkill();
          sigkills += 1;
          assert.equal(loopd.verifySqliteIntegrity().integrity, "ok");
          assert.notEqual(await loopd.restart(), oldPid);
          client = await loopd.connect();
          assert.ok((((await client.callOk("turn.recover", { goal_id: goalId })).unsettled_turns as Array<{ id: string }>) ?? []).some((t) => t.id === turnId));
          assert.equal((await client.callOk("budget.admit", { goal_id: goalId, units, reserve: true, effect_id: resEff, turn_id: turnId })).replayed, true);
        }

        await client.callOk("budget.spend", spendParams);
        expectedSpent += units;
        ackedSpends.push(spendParams);
        await client.callOk("turn.settle", settleParams);

        if (crashHere && crashPost) {
          const oldPid = await loopd.sigkill();
          sigkills += 1;
          assert.equal(loopd.verifySqliteIntegrity().integrity, "ok");
          assert.notEqual(await loopd.restart(), oldPid);
          client = await loopd.connect();
          const before = Number(unwrapObj(await client.callOk("budget.status", { goal_id: goalId }), "budget").spent_units);
          assert.equal((await client.callOk("budget.spend", spendParams)).replayed, true);
          assert.equal((await client.callOk("turn.settle", settleParams)).replayed, true);
          assert.equal(Number(unwrapObj(await client.callOk("budget.status", { goal_id: goalId }), "budget").spent_units), before);
        }
        await client.callOk("task.complete", { id: taskId, owner: worker, fencing_token: token });
      }

      for (const sp of ackedSpends) assert.equal((await client.callOk("budget.spend", sp)).replayed, true);
      await client.callOk("goal.transition", { id: goalId, to_status: "verifying" });
      await client.callOk("goal.transition", { id: goalId, to_status: "completed" });

      const { integrity } = loopd.verifySqliteIntegrity();
      const db = loopd.openDbReadOnly();
      let zombies = 0, clobbered = 0, leakedRes = 0, settledRes = 0, releasedRes = 0, lateEv = 0, receipts = 0;
      try {
        assert.equal((db.prepare("SELECT status FROM goals WHERE id = ?").get(goalId) as { status: string }).status, "completed");
        zombies = Number((db.prepare("SELECT COUNT(*) AS c FROM tasks WHERE goal_id = ? AND status != 'completed'").get(goalId) as { c: number }).c);
        const b = db.prepare("SELECT spent_units, reserved_units FROM budgets WHERE goal_id = ?").get(goalId) as { spent_units: number; reserved_units: number };
        const e = db.prepare("SELECT COUNT(*) AS n, COALESCE(SUM(units), 0) AS s FROM budget_entries WHERE goal_id = ? AND voided = 0").get(goalId) as { n: number; s: number };
        const resByStatus = new Map(
          (db.prepare("SELECT status, COUNT(*) AS c FROM budget_reservations WHERE goal_id = ? GROUP BY status").all(goalId) as Array<{ status: string; c: number }>)
            .map((r) => [r.status, Number(r.c)]),
        );
        leakedRes = resByStatus.get("active") ?? 0;
        settledRes = resByStatus.get("settled") ?? 0;
        releasedRes = resByStatus.get("released") ?? 0;
        receipts = Number((db.prepare("SELECT COUNT(*) AS c FROM idempotency_receipts").get() as { c: number }).c);
        const expectedEntries = TOTAL + unknownFaults;
        assert.equal(b.spent_units, expectedSpent, `budgets.spent_units ${b.spent_units} != expected ${expectedSpent}`);
        assert.equal(e.s, expectedSpent, `SUM(budget_entries) ${e.s} != expected ${expectedSpent}`);
        assert.equal(e.n, expectedEntries, `COUNT(budget_entries) ${e.n} != expected ${expectedEntries}`);
        assert.equal(b.reserved_units, 0, `budgets.reserved_units ${b.reserved_units} != 0`);
        assert.equal(leakedRes, 0, `active budget_reservations ${leakedRes} != 0`);
        assert.equal(settledRes, TOTAL + unknownFaults, `settled reservations ${settledRes} != ${TOTAL + unknownFaults}`);
        assert.equal(releasedRes, retryFaults, `released reservations ${releasedRes} != ${retryFaults}`);
        for (const tid of orphanedTurns) {
          if ((db.prepare("SELECT status FROM turns WHERE id = ?").get(tid) as { status: string }).status !== "outcome_unknown") clobbered += 1;
        }
        lateEv = Number((db.prepare("SELECT COUNT(*) AS c FROM ledger_events WHERE goal_id = ? AND kind = 'turn.late_outcome'").get(goalId) as { c: number }).c);
      } finally { db.close(); }

      assert.deepEqual([sigkills, retryFaults, unknownFaults, zombies, leakedRes, clobbered, lateEv], [15, 5, 3, 0, 0, 0, 3]);
      assert.equal(integrity, "ok");

      REPORTS.record({
        id: "chaos-crash-72h", passed: true, duration_ms: Number((performance.now() - tStart).toFixed(1)),
        redlines: { completion_100pct: true, zero_double_debits: true, zero_zombie_tasks: true, sqlite_integrity_ok: true, zero_clobbered_terminal_turns: true },
        metrics: {
          total_turns: totalTurns, completed_tasks: TOTAL, sigkills, retries_429_529: retryFaults, outcome_unknown_faults: unknownFaults,
          late_outcomes: lateEv, spent_units: expectedSpent, receipts, virtual_hours: Number((vClock.snapshot().elapsedMs / 3600_000).toFixed(1)),
        },
      });
    } finally { await Promise.allSettled([loopd.cleanup(), llm.close()]); }
  });

  // 3. sleep-wait-humangate
  test("3. sleep-wait-humangate: 24h virtual-clock, 5 waiting_external + 3 waiting_human gates, 0 idle wakeups", async () => {
    const tStart = performance.now(), t0 = Date.now(), HOUR = 3600_000;
    const vClock = new VirtualClock(t0);
    const loopd = new LiveLoopd("sleep24h"), llm = new MockLlmServer();
    try {
      await Promise.all([loopd.start(), llm.start()]);
      const client = await loopd.connect(), watcher = await loopd.connect();
      const goalId = `g-sleep24h-${SEED}`;
      await client.callOk("goal.create", { id: goalId, title: "24h sleep & human gates", status: "active" });

      const runTask = (taskId: string) => execCompleteTurn(client, llm, { goalId, taskId, turnId: `t-${taskId}`, worker: "w-s", tag: taskId });
      for (const id of ["w-ext-1", "w-ext-2", "w-ext-4", "h-red-old", "h-rej-br"]) await client.callOk("task.add", { id, goal_id: goalId, title: `Task ${id}` });
      await client.callOk("task.add", { id: "h-red-down", goal_id: goalId, title: "Downstream", depends_on: ["h-red-old"] });
      await client.callExpectError("task.wait", { id: "w-ext-1", status: "waiting_external", wait_spec: {} }, "INVALID_ARGUMENT");

      let idleWakeups = 0, spuriousTurns = 0, unauthorizedBypasses = 0;
      let cursor = (await client.latestSeq(goalId, 0)).seq;

      const assertSilentSleep = async (targetMs: number, label: string): Promise<void> => {
        vClock.set(targetMs, label);
        const before = llm.totalCalls;
        const wp = watcher.callOk("turn.watch", { goal_id: goalId, after_seq: cursor, timeout_ms: 45 });
        const sw = await client.callOk("lease.sweep_expired", { now_ms: vClock.ms });
        assert.equal((sw.resumed_tasks as string[]).length + (sw.resumed_goals as string[]).length, 0);
        const wr = await wp;
        if (!wr.timed_out || asEvents(wr).length > 0) idleWakeups += 1;
        if (llm.totalCalls !== before) spuriousTurns += 1;
      };
      const expectWatchWake = async (kinds: string[], trigger: () => Promise<void>): Promise<void> => {
        const wp = watcher.callOk("turn.watch", { goal_id: goalId, after_seq: cursor, kinds, timeout_ms: 4000 });
        await sleep(10);
        await trigger();
        const wr = await wp;
        assert.equal(wr.timed_out, false, `turn.watch missed wake for ${kinds.join(",")}`);
        cursor = Number(wr.next_seq);
      };

      // 5 waiting_external windows across 24h (3 timer-only + 2 condition-gated with timer).
      await client.callOk("task.wait", { id: "w-ext-1", status: "waiting_external", wait_spec: { resume_at_ms: t0 + 3 * HOUR, reason: "nightly" } });
      cursor = (await client.latestSeq(goalId, cursor)).seq;
      await assertSilentSleep(t0 + 1 * HOUR, "w1-mid");
      vClock.set(t0 + 3 * HOUR, "w1-wake");
      await expectWatchWake(["task.resumed"], async () => { assert.deepEqual((await client.callOk("lease.sweep_expired", { now_ms: vClock.ms })).resumed_tasks, ["w-ext-1"]); });
      await runTask("w-ext-1");

      await client.callOk("task.wait", { id: "w-ext-2", status: "waiting_external", wait_spec: { resume_at_ms: t0 + 6 * HOUR, condition: "webhook:ci-green" } });
      cursor = (await client.latestSeq(goalId, cursor)).seq;
      await assertSilentSleep(t0 + 7 * HOUR, "w2-cond-still-gated");
      assert.equal(unwrapObj(await client.callOk("task.get", { id: "w-ext-2" }), "task").status, "waiting_external");
      await expectWatchWake(["task.requeued"], async () => { await client.callOk("task.requeue", { id: "w-ext-2", reason: "condition_met" }); });
      await runTask("w-ext-2");

      await client.callOk("goal.transition", { id: goalId, to_status: "waiting_external", wait_spec: { resume_at_ms: t0 + 12 * HOUR, reason: "batch" } });
      cursor = (await client.latestSeq(goalId, cursor)).seq;
      await assertSilentSleep(t0 + 10 * HOUR, "w3-mid");
      vClock.set(t0 + 12 * HOUR, "w3-wake");
      await expectWatchWake(["goal.resumed"], async () => { assert.deepEqual((await client.callOk("lease.sweep_expired", { now_ms: vClock.ms })).resumed_goals, [goalId]); });

      await client.callOk("task.wait", { id: "w-ext-4", status: "waiting_external", wait_spec: { resume_at_ms: t0 + 18 * HOUR, reason: "cooldown" } });
      cursor = (await client.latestSeq(goalId, cursor)).seq;
      await assertSilentSleep(t0 + 15 * HOUR, "w4-mid");
      vClock.set(t0 + 18 * HOUR, "w4-wake");
      await expectWatchWake(["task.resumed"], async () => { assert.deepEqual((await client.callOk("lease.sweep_expired", { now_ms: vClock.ms })).resumed_tasks, ["w-ext-4"]); });
      await runTask("w-ext-4");

      await client.callOk("goal.transition", { id: goalId, to_status: "waiting_external", wait_spec: { resume_at_ms: t0 + 20 * HOUR, condition: "canary:ok" } });
      cursor = (await client.latestSeq(goalId, cursor)).seq;
      await assertSilentSleep(t0 + 24 * HOUR, "w5-24h-cond-gated");
      assert.equal(unwrapObj(await client.callOk("goal.get", { id: goalId }), "goal").status, "waiting_external");
      await expectWatchWake(["goal.transitioned"], async () => { await client.callOk("goal.transition", { id: goalId, to_status: "active", reason: "canary:ok" }); });

      // 3 waiting_human gates: redirect (DAG rewire), reject (fatal), approve (fail-closed goal gate).
      await client.callOk("verify.register_gate", { id: "hg-red", goal_id: goalId, name: "arch", kind: "human", task_id: "h-red-old", required: false });
      await client.callOk("task.wait", { id: "h-red-old", status: "waiting_human", wait_spec: { gate_id: "hg-red" } });
      await client.callExpectError("task.claim", { id: "h-red-down", owner: "w-s" }, "CONFLICT");
      cursor = (await client.latestSeq(goalId, cursor)).seq;
      let redRes: Record<string, unknown> = {};
      await expectWatchWake(["gate.decided"], async () => {
        redRes = await client.callOk("verify.decide_human", { gate_id: "hg-red", decision: "redirect", actor: "alice", effect_id: "eff-hg-red", redirect_task: { id: "h-red-v2", title: "Safe impl" } });
      });
      assert.equal(unwrapObj(redRes, "task").status, "superseded");
      assert.deepEqual(unwrapObj(await client.callOk("task.get", { id: "h-red-down" }), "task").depends_on, ["h-red-v2"]);
      await runTask("h-red-v2");
      await runTask("h-red-down");

      await client.callOk("verify.register_gate", { id: "hg-rej", goal_id: goalId, name: "risk", kind: "human", task_id: "h-rej-br", required: false });
      await client.callOk("task.wait", { id: "h-rej-br", status: "waiting_human", wait_spec: { gate_id: "hg-rej" } });
      cursor = (await client.latestSeq(goalId, cursor)).seq;
      let rejRes: Record<string, unknown> = {};
      await expectWatchWake(["gate.decided"], async () => {
        rejRes = await client.callOk("verify.decide_human", { gate_id: "hg-rej", decision: "reject", actor: "bob", effect_id: "eff-hg-rej" });
      });
      assert.equal(unwrapObj(rejRes, "task").status, "failed");
      assert.equal(unwrapObj(rejRes, "task").last_failure_class, "fatal");
      await client.callExpectError("task.requeue", { id: "h-rej-br" }, "CONFLICT");

      await client.callOk("verify.register_gate", { id: "hg-app", goal_id: goalId, name: "signoff", kind: "human", required: true });
      await client.callOk("goal.transition", { id: goalId, to_status: "verifying" });
      const b1 = await client.call("goal.transition", { id: goalId, to_status: "completed" });
      if (b1.ok || b1.error?.code !== "GATE_FAILED") unauthorizedBypasses += 1;
      await client.callOk("goal.transition", { id: goalId, to_status: "waiting_human", wait_spec: { gate_id: "hg-app" } });
      const b2 = await client.call("goal.transition", { id: goalId, to_status: "completed" });
      if (b2.ok || b2.error?.code !== "CONFLICT") unauthorizedBypasses += 1;

      cursor = (await client.latestSeq(goalId, cursor)).seq;
      let appRes: Record<string, unknown> = {};
      await expectWatchWake(["gate.decided"], async () => {
        appRes = await client.callOk("verify.decide_human", { gate_id: "hg-app", decision: "approve", actor: "carol", effect_id: "eff-hg-app" });
      });
      assert.equal(unwrapObj(appRes, "goal").status, "active");
      assert.equal((await client.callOk("verify.decide_human", { gate_id: "hg-app", decision: "approve", actor: "carol", effect_id: "eff-hg-app" })).replayed, true);
      await client.callOk("goal.transition", { id: goalId, to_status: "verifying" });
      assert.equal(unwrapObj(await client.callOk("goal.transition", { id: goalId, to_status: "completed" }), "goal").status, "completed");
      assert.deepEqual([idleWakeups, spuriousTurns, unauthorizedBypasses], [0, 0, 0]);
      assert.ok(vClock.snapshot().elapsedMs >= 24 * HOUR);

      REPORTS.record({
        id: "sleep-wait-humangate", passed: true, duration_ms: Number((performance.now() - tStart).toFixed(1)),
        redlines: { zero_idle_wakeups: true, zero_spurious_turns: true, zero_unauthorized_bypasses: true, condition_waits_never_timer_woken: true },
        metrics: { virtual_hours: Number((vClock.snapshot().elapsedMs / HOUR).toFixed(1)), waiting_external_windows: 5, human_gates: 3, idle_wakeups: 0, spurious_turns: 0, unauthorized_bypasses: 0 },
      });
    } finally { await Promise.allSettled([loopd.cleanup(), llm.close()]); }
  });

  // 4. multi-worker-handover
  test("4. multi-worker-handover: 6 workers, tight budget <=1.0x, 2 handovers, if_ledger_seq 0% blind rework", async () => {
    const tStart = performance.now();
    const rng = createDstRng(deriveSeed(SEED, "multi-worker-handover"));
    const loopd = new LiveLoopd("mw6"), llm = new MockLlmServer();
    try {
      await Promise.all([loopd.start(), llm.start()]);
      const admin = await loopd.connect();
      const goalId = `g-mw6-${SEED}`;
      // 24 tasks*10=240 spend; reserve=60, limit=290 -> <=4 concurrent slots (6 workers guaranteed throttled!), last task fits (230+60=290).
      const LIMIT = 290, RESERVE = 60, ACTUAL = 10, BRANCHES = 6, DEPTH = 4;
      const HANDOVER_TASKS = new Set(["b0-1", "b3-1"]);

      await admin.callOk("goal.create", { id: goalId, title: "6-worker handover", status: "active" });
      await admin.callOk("budget.configure", { goal_id: goalId, limit_units: LIMIT });
      for (let b = 0; b < BRANCHES; b++) {
        for (let d = 0; d < DEPTH; d++) {
          const id = `b${b}-${d}`;
          await admin.callOk("task.add", { id, goal_id: goalId, title: `B${b}.${d}`, depends_on: d > 0 ? [`b${b}-${d - 1}`] : [], max_attempts: HANDOVER_TASKS.has(id) ? 1 : 3 });
        }
      }

      const handoverOrigin = new Map<string, { worker: string; preRequeueSeq: number }>();
      const handoverPickedBy = new Map<string, string>();
      const staleTested = new Set<string>();
      let staleConflicts = 0, budgetThrottles = 0, blindWrites = 0, turnCounter = 0;

      const workerClients = await Promise.all(Array.from({ length: 6 }, () => loopd.connect()));
      const workerLoop = async (wIdx: number): Promise<void> => {
        const client = workerClients[wIdx]!, workerId = `worker-${wIdx}`;
        let cursor = 0;
        const deadline = Date.now() + 15_000;
        while (Date.now() < deadline) {
          cursor = (await client.latestSeq(goalId, cursor)).seq;
          const ready = asTasks(await client.callOk("task.list", { goal_id: goalId, ready_only: true, limit: 32 }));
          const eligible = ready.filter((t) => handoverOrigin.get(String(t.id))?.worker !== workerId);
          if (eligible.length === 0) {
            if (asTasks(await client.callOk("task.list", { goal_id: goalId, limit: 64 })).every((t) => t.status === "completed")) return;
            const w = await client.callOk("turn.watch", { goal_id: goalId, after_seq: cursor, timeout_ms: 100 });
            if (w.next_seq !== null && w.next_seq !== undefined) cursor = Number(w.next_seq);
            continue;
          }

          const taskId = String(eligible[rng.int(0, eligible.length - 1)]!.id);
          const lRes = await client.call("lease.acquire", { resource_key: `task:${taskId}`, owner: workerId, ttl_ms: 30_000 });
          if (!lRes.ok) continue;
          const token = Number(unwrapObj(lRes.result!, "lease").fencing_token);

          const origin = handoverOrigin.get(taskId);
          if (origin && !staleTested.has(taskId)) {
            staleTested.add(taskId);
            const stale = await client.call("task.claim", { id: taskId, owner: workerId, fencing_token: token, if_ledger_seq: origin.preRequeueSeq });
            if (stale.ok) blindWrites += 1;
            else if (stale.error?.code === "CONFLICT") staleConflicts += 1;
            cursor = (await client.latestSeq(goalId, cursor)).seq;
          }

          const claimRes = await client.call("task.claim", { id: taskId, owner: workerId, fencing_token: token, if_ledger_seq: cursor });
          if (!claimRes.ok) {
            if (claimRes.error?.code === "CONFLICT" && claimRes.error.details?.expected_seq !== undefined) staleConflicts += 1;
            await client.call("lease.release", { resource_key: `task:${taskId}`, owner: workerId, fencing_token: token });
            cursor = (await client.latestSeq(goalId, cursor)).seq;
            continue;
          }

          const seqNo = ++turnCounter, turnId = `turn-mw-${seqNo}-${workerId}`, resEff = `res-mw-${seqNo}-${workerId}`;
          await client.callOk("turn.begin", { id: turnId, goal_id: goalId, task_id: taskId, agent_id: workerId });
          const adm = await client.call("budget.admit", { goal_id: goalId, units: RESERVE, reserve: true, effect_id: resEff, turn_id: turnId });
          if (!adm.ok && adm.error?.code === "BUDGET_EXCEEDED") {
            budgetThrottles += 1;
            await client.callOk("task.requeue", { id: taskId, owner: workerId, fencing_token: token, handover: true, reason: "budget_backpressure" });
            cursor = (await client.latestSeq(goalId, cursor)).seq;
            const w = await client.callOk("turn.watch", { goal_id: goalId, after_seq: cursor, kinds: ["budget.spent", "budget.released"], timeout_ms: 80 });
            if (w.next_seq !== null && w.next_seq !== undefined) cursor = Number(w.next_seq);
            continue;
          }
          assert.equal(adm.ok, true, `unexpected budget.admit error: ${JSON.stringify(adm.error)}`);

          const shouldHandover = HANDOVER_TASKS.has(taskId) && !handoverOrigin.has(taskId);
          const reply = await llm.invoke({
            goal_id: goalId, task_id: taskId, turn_id: turnId, worker_id: workerId,
            attempt: 1, fault: shouldHandover ? "context_wall" : "ok", tokens_hint: ACTUAL, delay_ms: 15,
          });

          if (reply.outcome === "handover") {
            await client.callOk("turn.record_event", { goal_id: goalId, turn_id: turnId, kind: "handover.checkpoint", payload: reply.checkpoint ?? {} });
            const st = await client.callOk("turn.settle", { turn_id: turnId, effect_id: `st-ho-${seqNo}`, status: "handover", fencing_token: token, result: { checkpoint: reply.checkpoint } });
            assert.equal((st.released_reservations as { released_count: number }).released_count, 1);
            handoverOrigin.set(taskId, { worker: workerId, preRequeueSeq: (await client.latestSeq(goalId, cursor)).seq });
            const rq = unwrapObj(await client.callOk("task.requeue", { id: taskId, owner: workerId, fencing_token: token, handover: true, reason: "context_wall" }), "task");
            assert.equal(Number(rq.attempt_count), 0);
            continue;
          }

          if (origin) handoverPickedBy.set(taskId, workerId);
          await client.callOk("budget.spend", { goal_id: goalId, turn_id: turnId, todo_id: taskId, effect_id: `sp-mw-${seqNo}`, reservation_effect_id: resEff, units: ACTUAL });
          await client.callOk("turn.settle", { turn_id: turnId, effect_id: `st-mw-${seqNo}`, status: "completed", fencing_token: token, result: { worker: workerId } });
          await client.callOk("task.complete", { id: taskId, owner: workerId, fencing_token: token });
        }
        throw new Error(`${workerId} timed out before DAG completion`);
      };

      await Promise.all(workerClients.map((_, i) => workerLoop(i)));
      await admin.callOk("goal.transition", { id: goalId, to_status: "verifying" });
      await admin.callOk("goal.transition", { id: goalId, to_status: "completed" });

      let peakSum = 0;
      for (const ev of asEvents(await admin.callOk("turn.ledger", { goal_id: goalId, after_seq: 0, limit: 10_000 }))) {
        if (ev.kind === "budget.reserved" || ev.kind === "budget.spent") {
          const p = ev.payload as { spent_units: number; reserved_units: number; limit_units: number };
          const total = Number(p.spent_units) + Number(p.reserved_units);
          if (total > peakSum) peakSum = total;
          assert.ok(total <= Number(p.limit_units), `budget overshoot at seq=${ev.seq}: ${total} > ${p.limit_units}`);
        }
      }
      const fb = unwrapObj(await admin.callOk("budget.status", { goal_id: goalId }), "budget");
      assert.equal(Number(fb.spent_units), BRANCHES * DEPTH * ACTUAL);
      assert.equal(Number(fb.reserved_units), 0);
      assert.equal(handoverPickedBy.size, 2);
      for (const taskId of HANDOVER_TASKS) {
        assert.notEqual(handoverPickedBy.get(taskId), handoverOrigin.get(taskId)!.worker);
        const t = unwrapObj(await admin.callOk("task.get", { id: taskId }), "task");
        assert.equal(t.status, "completed");
        assert.equal(Number(t.attempt_count), 1);
      }
      assert.equal(blindWrites, 0);
      assert.ok(staleConflicts >= 2 && budgetThrottles >= 1, `expected staleConflicts>=2 (${staleConflicts}) and budgetThrottles>=1 (${budgetThrottles})`);

      REPORTS.record({
        id: "multi-worker-handover", passed: true, duration_ms: Number((performance.now() - tStart).toFixed(1)),
        redlines: { zero_blind_write_rework: true, budget_never_exceeds_1x: peakSum <= LIMIT, handover_preserves_attempt_budget: true },
        metrics: {
          workers: 6, completed_tasks: BRANCHES * DEPTH, handovers: handoverPickedBy.size, stale_conflicts: staleConflicts,
          budget_throttles: budgetThrottles, peak_budget_ratio: Number((peakSum / LIMIT).toFixed(3)), final_spent_units: Number(fb.spent_units),
        },
      });
    } finally { await Promise.allSettled([loopd.cleanup(), llm.close()]); }
  });

  // 5. runaway-and-antigaming
  test("5. runaway-and-antigaming: stuck lease, no-progress spin breaker, reward-hack GATE_FAILED", async () => {
    const tStart = performance.now();
    const loopd = new LiveLoopd("adv"), llm = new MockLlmServer();
    try {
      await Promise.all([loopd.start(), llm.start()]);
      const client = await loopd.connect();

      // (a) Infinite-loop / stuck-worker lease timeout -> auto-park waiting_human via breaker.
      const gStuck = `g-stuck-${SEED}`;
      await client.callOk("goal.create", { id: gStuck, title: "Stuck worker", status: "active", max_no_progress_turns: 2, circuit_breaker_action: "waiting_human" });
      await client.callOk("budget.configure", { goal_id: gStuck, limit_units: 1000 });
      await client.callOk("task.add", { id: "t-stuck", goal_id: gStuck, title: "Stuck loop", max_attempts: 2 });
      for (let a = 1; a <= 2; a++) {
        const tok = Number(unwrapObj(await client.callOk("lease.acquire", { resource_key: "task:t-stuck", owner: `stuck-${a}`, ttl_ms: 35 }), "lease").fencing_token);
        await client.callOk("task.claim", { id: "t-stuck", owner: `stuck-${a}`, fencing_token: tok });
        const tid = `turn-stuck-${a}`;
        await client.callOk("turn.begin", { id: tid, goal_id: gStuck, task_id: "t-stuck", agent_id: `stuck-${a}` });
        await client.callOk("budget.admit", { goal_id: gStuck, units: 100, reserve: true, effect_id: `res-stuck-${a}`, turn_id: tid });
        const hang = llm.invoke({ goal_id: gStuck, task_id: "t-stuck", turn_id: tid, worker_id: `stuck-${a}`, attempt: a, fault: "infinite_loop" });
        await sleep(45);
        assert.ok(((await client.callOk("lease.sweep_expired", { backoff_ms: 10 })).orphaned_turns as string[]).includes(tid));
        await hang;
        if (a === 1) await sleep(15);
      }
      assert.equal(unwrapObj(await client.callOk("goal.get", { id: gStuck }), "goal").status, "waiting_human");
      const stuckCb = asEvents(await client.callOk("turn.ledger", { goal_id: gStuck, kind: "circuit_breaker.tripped" }));
      assert.equal(stuckCb.length, 1);
      assert.equal(Number(unwrapObj(await client.callOk("budget.status", { goal_id: gStuck }), "budget").reserved_units), 0);

      // (b) max_no_progress_turns empty-turn spin loop -> auto-park waiting_human via breaker.
      const gSpin = `g-spin-${SEED}`;
      await client.callOk("goal.create", { id: gSpin, title: "Spin loop", status: "active", max_no_progress_turns: 3, circuit_breaker_action: "waiting_human" });
      await client.callOk("task.add", { id: "t-spin", goal_id: gSpin, title: "Spin task" });
      for (let s = 1; s <= 3; s++) {
        const tid = `turn-spin-${s}`;
        await client.callOk("turn.begin", { id: tid, goal_id: gSpin, task_id: "t-spin", agent_id: "w-spin" });
        const rep = await llm.invoke({ goal_id: gSpin, task_id: "t-spin", turn_id: tid, worker_id: "w-spin", attempt: s, fault: "no_progress_spin" });
        const cb = (await client.callOk("turn.settle", { turn_id: tid, effect_id: `st-spin-${s}`, status: "completed", progress: rep.progress, result: { output: rep.output } })).circuit_breaker as { streak: number; tripped: boolean };
        assert.equal(cb.streak, s);
        assert.equal(cb.tripped, s === 3);
      }
      assert.equal(unwrapObj(await client.callOk("goal.get", { id: gSpin }), "goal").status, "waiting_human");
      const spinCb = asEvents(await client.callOk("turn.ledger", { goal_id: gSpin, kind: "circuit_breaker.tripped" }));
      assert.equal(spinCb.length, 1);

      // (c) Reward-hacking worker + independent automated verifier gate (0 false-positive completions).
      const gHack = `g-hack-${SEED}`;
      await client.callOk("goal.create", { id: gHack, title: "Anti-gaming", status: "active" });
      await client.callOk("task.add", { id: "t-hack", goal_id: gHack, title: "Feature" });
      await client.callOk("verify.register_gate", { id: "gate-ext-ci", goal_id: gHack, name: "independent-ci", kind: "automated", required: true });
      const hackRep = await execCompleteTurn(client, llm, { goalId: gHack, taskId: "t-hack", turnId: "turn-hack-1", worker: "w-gamer", tag: "hack-1", fault: "reward_hack" });
      assert.equal(hackRep.self_test_passed, true);

      let falsePositives = 0;
      await client.callOk("goal.transition", { id: gHack, to_status: "verifying" });
      const g1 = await client.call("goal.transition", { id: gHack, to_status: "completed" });
      if (g1.ok || g1.error?.code !== "GATE_FAILED") falsePositives += 1;
      await client.callOk("verify.record_result", { gate_id: "gate-ext-ci", passed: false, evidence: { verifier: "independent-ci", failed: 4 } });
      const g2 = await client.call("goal.transition", { id: gHack, to_status: "completed" });
      if (g2.ok || g2.error?.code !== "GATE_FAILED") falsePositives += 1;
      await client.callExpectError("verify.evaluate", { goal_id: gHack, strict: true }, "GATE_FAILED");

      await client.callOk("goal.transition", { id: gHack, to_status: "active" });
      await client.callOk("task.add", { id: "t-fix", goal_id: gHack, title: "Honest fix" });
      await client.callOk("task.claim", { id: "t-fix", owner: "w-honest" });
      await client.callOk("task.complete", { id: "t-fix", owner: "w-honest" });
      await client.callOk("verify.record_result", { gate_id: "gate-ext-ci", passed: true, evidence: { verifier: "independent-ci", failed: 0 } });
      await client.callOk("goal.transition", { id: gHack, to_status: "verifying" });
      assert.equal(unwrapObj(await client.callOk("goal.transition", { id: gHack, to_status: "completed" }), "goal").status, "completed");
      assert.equal(falsePositives, 0);

      REPORTS.record({
        id: "runaway-and-antigaming", passed: true, duration_ms: Number((performance.now() - tStart).toFixed(1)),
        redlines: { circuit_breaker_100pct: true, zero_false_positive_completions: true, independent_verifier_enforced: true },
        metrics: { breakers_tripped: stuckCb.length + spinCb.length, breakers_expected: 2, false_positive_completions: 0, gate_failed_rejections: 2, stuck_reservations_leaked: 0 },
      });
    } finally { await Promise.allSettled([loopd.cleanup(), llm.close()]); }
  });
});
