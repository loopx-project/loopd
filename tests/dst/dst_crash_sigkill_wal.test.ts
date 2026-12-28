import assert from "node:assert/strict";
import { existsSync, statSync } from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";

import { createDstRng, failCounterexample, resolveDstSeed, unwrapObj } from "./rng.ts";
import { killProcessStrict, safeRmDir, shortTmpDir, sleep, spawnDaemon, UdsRpcClient, waitForExitBounded, type DaemonExit, type DaemonHandle } from "./uds_harness.ts";

test("DST real SIGKILL crash-injection: 5 crash-restart cycles over UDS + SQLite WAL", async () => {
  const seed = resolveDstSeed();
  const rng = createDstRng(seed);
  const tmpDir = shortTmpDir("ldst-kill-");
  const socketPath = path.join(tmpDir, "d.sock");
  const dbPath = path.join(tmpDir, "loopd.sqlite");

  const ackedGoals = new Set<string>();
  const ackedTasks = new Set<string>();
  const ackedSpends: Array<{ params: Record<string, unknown>; units: number }> = [];
  const ackedSettles: Array<Record<string, unknown>> = [];
  const history: unknown[] = [];
  let daemon: DaemonHandle | null = null;
  const openClients: UdsRpcClient[] = [];
  const closeClients = (): void => { while (openClients.length > 0) openClients.pop()?.close(); };

  try {
    const goalId = `goal-sigkill-${seed}`;
    daemon = await spawnDaemon(socketPath, dbPath);
    {
      const setup = await UdsRpcClient.connect(socketPath);
      openClients.push(setup);
      await setup.callOk("goal.create", { id: goalId, title: "SIGKILL durability target", status: "active", spec: { seed } });
      ackedGoals.add(goalId);
      await setup.callOk("budget.configure", { goal_id: goalId, limit_units: 100_000 });
      closeClients();
    }

    for (let cycle = 1; cycle <= 5; cycle++) {
      history.push({ cycle, event: "start", pid: daemon.pid });
      const clients = await Promise.all(Array.from({ length: 4 }, () => UdsRpcClient.connect(socketPath)));
      openClients.push(...clients);

      // Phase A: concurrent guaranteed ACKed writes across goal/task/turn/budget.
      await Promise.all(
        Array.from({ length: 8 }, (_, idx) => (async () => {
          const c = clients[idx % clients.length]!;
          const taskId = `task-c${cycle}-g${idx}`;
          const turnId = `turn-c${cycle}-g${idx}`;
          const units = rng.int(1, 7);
          await c.callOk("task.add", { id: taskId, goal_id: goalId, title: `Task ${cycle}.${idx}`, payload: { cycle, idx } });
          ackedTasks.add(taskId);
          await c.callOk("turn.begin", { id: turnId, goal_id: goalId, task_id: taskId, agent_id: `agent-${idx}` });
          await c.callOk("turn.record_event", { goal_id: goalId, turn_id: turnId, kind: "checkpoint", payload: { cycle, idx } });
          const settleParams = { turn_id: turnId, effect_id: `eff-settle-c${cycle}-g${idx}`, status: "completed", result: { ok: true, cycle, idx, nonce: rng.int(1, 99999) } };
          await c.callOk("turn.settle", settleParams);
          ackedSettles.push(settleParams);
          const spendParams = { goal_id: goalId, turn_id: turnId, todo_id: taskId, effect_id: `eff-spend-c${cycle}-g${idx}`, units };
          await c.callOk("budget.spend", spendParams);
          ackedSpends.push({ params: spendParams, units });
        })()),
      );

      // Phase B: concurrent mid-burst writes interrupted by REAL OS SIGKILL!
      const inflight = Array.from({ length: 12 }, (_, idx) => (async () => {
        const c = clients[idx % clients.length]!;
        const taskId = `task-c${cycle}-f${idx}`;
        const units = rng.int(1, 5);
        const tRes = await c.call("task.add", { id: taskId, goal_id: goalId, title: `Inflight ${cycle}.${idx}` });
        if (tRes.ok) ackedTasks.add(taskId);
        const spendParams = { goal_id: goalId, todo_id: taskId, effect_id: `eff-inflight-c${cycle}-f${idx}`, units };
        const sRes = await c.call("budget.spend", spendParams);
        if (sRes.ok) ackedSpends.push({ params: spendParams, units });
      })().catch(() => {}));

      await sleep(rng.int(1, 8));
      const killedPid = daemon.pid;
      process.kill(killedPid, "SIGKILL");
      const exited: DaemonExit = await daemon.exitPromise;
      await Promise.allSettled(inflight);
      closeClients();

      assert.equal(exited.signal, "SIGKILL", `cycle=${cycle}: expected SIGKILL, got ${JSON.stringify(exited)}`);
      assert.ok(existsSync(socketPath), `cycle=${cycle}: stale socket missing after SIGKILL`);
      history.push({ cycle, event: "killed", killedPid, tasks: ackedTasks.size, spends: ackedSpends.length });

      // (c) PRAGMA integrity_check === "ok" + atomic zero-torn-transaction check immediately post-SIGKILL.
      const roDb = new DatabaseSync(dbPath, { readOnly: true });
      try {
        assert.equal((roDb.prepare("PRAGMA integrity_check").get() as { integrity_check: string }).integrity_check, "ok");
        assert.equal((roDb.prepare("PRAGMA journal_mode").get() as { journal_mode: string }).journal_mode.toLowerCase(), "wal");
        const bRow = roDb.prepare("SELECT spent_units FROM budgets WHERE goal_id = ?").get(goalId) as { spent_units: number };
        const eSum = roDb.prepare("SELECT COALESCE(SUM(units), 0) AS total FROM budget_entries WHERE goal_id = ? AND voided = 0").get(goalId) as { total: number };
        assert.equal(bRow.spent_units, eSum.total, `cycle=${cycle}: torn transaction between budgets (${bRow.spent_units}) and budget_entries (${eSum.total})`);
      } finally { roDb.close(); }

      // (a) Restart loopd on exact same DB + stale socket path -> auto-recovers cleanly.
      daemon = await spawnDaemon(socketPath, dbPath);
      assert.notEqual(daemon.pid, killedPid);
      assert.equal(statSync(socketPath).mode & 0o777, 0o600);

      const vc = await UdsRpcClient.connect(socketPath);
      openClients.push(vc);

      // (b) 100% of ACKed writes survive.
      for (const gId of ackedGoals) assert.equal(unwrapObj(await vc.callOk("goal.get", { id: gId }), "goal").id, gId);
      for (const tId of ackedTasks) assert.equal(unwrapObj(await vc.callOk("task.get", { id: tId }), "task").id, tId);
      const beforeSpent = Number(unwrapObj(await vc.callOk("budget.status", { goal_id: goalId }), "budget").spent_units);
      const minExpected = ackedSpends.reduce((acc, s) => acc + s.units, 0);
      assert.ok(beforeSpent >= minExpected, `cycle=${cycle}: lost ACKed spend (${beforeSpent} < ${minExpected})`);

      // (d) Replaying ALL ACKed effect_ids is 100% idempotent with ZERO double-debit!
      for (const sp of ackedSettles) assert.equal((await vc.callOk("turn.settle", sp)).replayed, true);
      for (const sp of ackedSpends) assert.equal((await vc.callOk("budget.spend", sp.params)).replayed, true);
      const afterSpent = Number(unwrapObj(await vc.callOk("budget.status", { goal_id: goalId }), "budget").spent_units);
      assert.equal(afterSpent, beforeSpent, `cycle=${cycle}: double-debit on effect_id replay`);
      closeClients();
    }

    if (daemon) {
      const bye = await UdsRpcClient.connect(socketPath);
      try { await bye.call("system.shutdown"); } catch {} finally { bye.close(); }
      await Promise.race([daemon.exitPromise, sleep(2000)]);
    }
  } catch (cause) {
    failCounterexample({
      suite: "crash_sigkill_wal_5cycles", seed, trace: 1, totalTraces: 1, traceSeed: seed, history,
      detail: { ackedTasks: ackedTasks.size, ackedSpends: ackedSpends.length, ackedSettles: ackedSettles.length },
      cause,
    });
  } finally {
    closeClients();
    if (daemon && daemon.child.exitCode === null && daemon.child.signalCode === null) {
      killProcessStrict(daemon.pid, "SIGKILL");
      await waitForExitBounded(daemon.exitPromise, 5000, "sigkill-wal daemon");
    }
    safeRmDir(tmpDir);
  }
});
