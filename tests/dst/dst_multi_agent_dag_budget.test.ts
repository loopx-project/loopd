import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";

import { errorCode, openRealLoopdEngine, runDstTraces, unwrapObj } from "./rng.ts";
import { VirtualClock } from "./virtual_clock.ts";

const ACTORS = Array.from({ length: 16 }, (_, i) => `actor-${String(i).padStart(2, "0")}`);

test("DST multi-agent DAG + budget + verifier gates: 160 randomized interleavings", async () => {
  const tmpDir = mkdtempSync(path.join(os.tmpdir(), "loopd-dst-dag-budget-"));
  const clock = new VirtualClock(1_700_300_000_000);
  const { engine, call } = await openRealLoopdEngine(path.join(tmpDir, "dag_budget.sqlite"), clock.now, { flushDelayMs: 0, maxBatchSize: 64 });

  try {
    const res = await runDstTraces("multi_agent_dag_budget_160", 160, async (ctx) => {
      clock.advance(5);
      const goalId = `goal-t${ctx.trace}`;
      const limitUnits = ctx.rng.int(10, 60);
      await call("goal.create", { id: goalId, title: `Trace ${ctx.trace} goal`, status: "active" });
      await call("budget.configure", { goal_id: goalId, limit_units: limitUnits });

      // Random acyclic DAG of 4..7 tasks with guaranteed dependency chain (n0 -> ... -> nk).
      const taskCount = ctx.rng.int(4, 7);
      const taskIds = Array.from({ length: taskCount }, (_, i) => `t${ctx.trace}-n${i}`);
      const deps = new Map<string, string[]>();
      const status = new Map<string, "pending" | "claimed" | "completed">();
      const ownerOf = new Map<string, string>();

      for (let i = 0; i < taskCount; i++) {
        const id = taskIds[i]!;
        const upstream: string[] = [];
        for (let j = 0; j < i; j++) if (ctx.rng.bool(0.45)) upstream.push(taskIds[j]!);
        if (i > 0 && upstream.length === 0) upstream.push(taskIds[i - 1]!);
        deps.set(id, upstream);
        status.set(id, "pending");
        await call("task.add", { id, goal_id: goalId, title: `Node ${i}`, depends_on: upstream });
      }
      ctx.record({ op: "dag", goalId, taskCount, edges: Object.fromEntries(deps) });

      // (a) Adversarial cycle rejection (self-loop + multi-hop transitive back-edge) -> ALWAYS CYCLE_DETECTED!
      const selfId = `t${ctx.trace}-self-cycle`;
      await assert.rejects(
        () => call("task.add", { id: selfId, goal_id: goalId, title: "Self loop", depends_on: [selfId] }),
        (err: unknown) => errorCode(err) === "CYCLE_DETECTED",
      );
      const transId = `t${ctx.trace}-trans-cycle`;
      await assert.rejects(
        () => call("task.add", {
          id: transId, goal_id: goalId, title: "Transitive cycle",
          depends_on: [taskIds[taskCount - 1]!], blocks: [taskIds[0]!],
        }),
        (err: unknown) => errorCode(err) === "CYCLE_DETECTED",
      );
      assert.equal(engine.read((db) => db.prepare("SELECT COUNT(*) AS n FROM tasks WHERE id IN (?, ?)").get(selfId, transId) as { n: number }).n, 0);

      // Register randomized required & optional verifier gates.
      const requiredGates: string[] = [];
      const optionalGates: string[] = [];
      const latestPassed = new Map<string, boolean>();
      for (let g = 0, n = ctx.rng.int(2, 4); g < n; g++) {
        const gid = `g${ctx.trace}-req-${g}`;
        requiredGates.push(gid);
        await call("verify.register_gate", { id: gid, goal_id: goalId, name: `req-${g}`, required: true });
      }
      for (let g = 0, n = ctx.rng.int(0, 2); g < n; g++) {
        const gid = `g${ctx.trace}-opt-${g}`;
        optionalGates.push(gid);
        await call("verify.register_gate", { id: gid, goal_id: goalId, name: `opt-${g}`, required: false });
      }
      const allGates = [...requiredGates, ...optionalGates];

      const checkVerify = async (label: string): Promise<void> => {
        const out = await call("verify.evaluate", { goal_id: goalId });
        const expected = requiredGates.every((gid) => latestPassed.get(gid) === true);
        // (d) Strictly fail-closed until every required gate has latest passed=true.
        assert.equal(Boolean(out.passed), expected, `${label}: verify.evaluate=${String(out.passed)} expected=${expected}`);
        if (!expected) {
          await assert.rejects(() => call("verify.evaluate", { goal_id: goalId, enforce: true }), (err: unknown) => errorCode(err) === "GATE_FAILED");
        }
      };
      await checkVerify("initial");

      const isReady = (tid: string): boolean => (deps.get(tid) ?? []).every((u) => status.get(u) === "completed");
      for (let step = 0, rounds = ctx.rng.int(12, 20); step < rounds; step++) {
        clock.advance(ctx.rng.int(1, 5));
        const mode = ctx.rng.weighted([
          { value: "claim_blocked", weight: 22 }, { value: "claim_ready_burst", weight: 24 },
          { value: "complete_claimed", weight: 20 }, { value: "spend_burst_16", weight: 18 }, { value: "verify_result", weight: 16 },
        ]);

        if (mode === "claim_blocked") {
          const blocked = taskIds.filter((tid) => status.get(tid) === "pending" && !isReady(tid));
          if (blocked.length > 0) {
            const target = ctx.rng.pick(blocked);
            const actor = ctx.rng.pick(ACTORS);
            ctx.record({ op: "claim_blocked", target, actor });
            // (b) Blocked downstream task can NEVER be claimed before upstream completes.
            await assert.rejects(() => call("task.claim", { id: target, owner: actor }), (err: unknown) => errorCode(err) === "CONFLICT");
          }
        } else if (mode === "claim_ready_burst") {
          const ready = taskIds.filter((tid) => status.get(tid) === "pending" && isReady(tid));
          if (ready.length > 0) {
            const target = ctx.rng.pick(ready);
            const contenders = ctx.rng.shuffle(ACTORS).slice(0, ctx.rng.int(2, 6));
            ctx.record({ op: "claim_burst", target, n: contenders.length });
            const settled = await Promise.allSettled(contenders.map((actor) => call("task.claim", { id: target, owner: actor })));
            const winners = contenders.filter((_, i) => settled[i]!.status === "fulfilled");
            assert.equal(winners.length, 1, `ready task ${target} had ${winners.length} concurrent claim winners`);
            status.set(target, "claimed");
            ownerOf.set(target, winners[0]!);
          }
        } else if (mode === "complete_claimed") {
          const claimed = taskIds.filter((tid) => status.get(tid) === "claimed");
          if (claimed.length > 0) {
            const target = ctx.rng.pick(claimed);
            ctx.record({ op: "complete", target, owner: ownerOf.get(target) });
            await call("task.complete", { id: target, owner: ownerOf.get(target) });
            status.set(target, "completed");
          }
        } else if (mode === "spend_burst_16") {
          // (c) 16 concurrent agents racing budget.spend under strict limit_units cap.
          const reqs = ACTORS.map((actor, idx) => ({
            actor, effect_id: `eff-b-t${ctx.trace}-s${step}-a${idx}`, units: ctx.rng.int(1, Math.max(2, Math.ceil(limitUnits / 4))),
          }));
          ctx.record({ op: "spend_burst_16", step, limitUnits });
          const results = await Promise.allSettled(
            reqs.map((r) => call("budget.spend", { goal_id: goalId, todo_id: `todo-${step}-${r.actor}`, effect_id: r.effect_id, units: r.units })),
          );
          for (const r of results) if (r.status === "rejected") assert.equal(errorCode(r.reason), "BUDGET_EXCEEDED");
          const spent = Number(unwrapObj(await call("budget.status", { goal_id: goalId }), "budget").spent_units);
          assert.ok(spent >= 0 && spent <= limitUnits, `spent_units=${spent} exceeded limit_units=${limitUnits}`);
          const sumRow = engine.read((db) =>
            db.prepare("SELECT COALESCE(SUM(units), 0) AS total FROM budget_entries WHERE goal_id = ? AND voided = 0").get(goalId) as { total: number },
          );
          assert.equal(sumRow.total, spent);
          const probe = ctx.rng.int(1, limitUnits + 5);
          const admit = await call("budget.admit", { goal_id: goalId, units: probe });
          assert.equal(admit.admitted, spent + probe <= limitUnits);
        } else if (mode === "verify_result") {
          const gid = ctx.rng.pick(allGates);
          const passed = ctx.rng.bool(0.65);
          ctx.record({ op: "verify_result", gid, passed });
          await call("verify.record_result", { id: `vr-t${ctx.trace}-s${step}`, gate_id: gid, goal_id: goalId, passed, evidence: { step } });
          latestPassed.set(gid, passed);
          await checkVerify(`step=${step}`);
        }
      }

      // Satisfy all required gates -> passed=true, then regress one -> flips back to passed=false.
      for (const gid of requiredGates) {
        clock.advance(1);
        await call("verify.record_result", { id: `vr-pass-${ctx.trace}-${gid}`, gate_id: gid, goal_id: goalId, passed: true });
        latestPassed.set(gid, true);
      }
      await checkVerify("all_required_passed");

      const regressed = ctx.rng.pick(requiredGates);
      clock.advance(1);
      await call("verify.record_result", { id: `vr-reg-${ctx.trace}-${regressed}`, gate_id: regressed, goal_id: goalId, passed: false });
      latestPassed.set(regressed, false);
      await checkVerify("after_regression");
    });

    assert.equal(engine.stats().busyErrors, 0);
    assert.equal(res.traces, 160);
  } finally {
    await engine.close();
    rmSync(tmpDir, { recursive: true, force: true });
  }
});
