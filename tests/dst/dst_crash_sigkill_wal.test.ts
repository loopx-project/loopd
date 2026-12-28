import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { existsSync, mkdtempSync, rmSync, statSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { fileURLToPath } from "node:url";

import { createDstRng, failCounterexample, resolveDstSeed, unwrapObj } from "./rng.ts";

interface RpcResponse {
  id: string | null;
  ok: boolean;
  result?: Record<string, unknown>;
  error?: { code: string; message: string; details?: Record<string, unknown> };
}
interface DaemonExit { code: number | null; signal: NodeJS.Signals | null; }
interface DaemonHandle { child: ChildProcess; pid: number; stderr: string[]; exitPromise: Promise<DaemonExit>; }

class UdsRpcClient {
  private readonly socket: net.Socket;
  private buffer = "";
  private nextId = 1;
  private readonly pending = new Map<string, { resolve: (r: RpcResponse) => void; reject: (e: Error) => void }>();
  private closed = false;

  private constructor(socket: net.Socket) {
    this.socket = socket;
    socket.setEncoding("utf8");
    socket.on("data", (chunk: string) => {
      this.buffer += chunk;
      for (let nl = this.buffer.indexOf("\n"); nl !== -1; nl = this.buffer.indexOf("\n")) {
        const line = this.buffer.slice(0, nl).trim();
        this.buffer = this.buffer.slice(nl + 1);
        if (!line) continue;
        const msg = JSON.parse(line) as RpcResponse;
        if (msg.id && this.pending.has(msg.id)) {
          const entry = this.pending.get(msg.id)!;
          this.pending.delete(msg.id);
          entry.resolve(msg);
        }
      }
    });
    const failAll = (err: Error): void => {
      this.closed = true;
      for (const [, p] of this.pending) p.reject(err);
      this.pending.clear();
    };
    socket.on("error", failAll);
    socket.on("close", () => failAll(new Error("UDS socket closed")));
  }

  static connect(socketPath: string): Promise<UdsRpcClient> {
    return new Promise((resolve, reject) => {
      const sock = net.createConnection(socketPath);
      const onErr = (err: Error): void => { sock.destroy(); reject(err); };
      sock.once("error", onErr);
      sock.once("connect", () => { sock.off("error", onErr); resolve(new UdsRpcClient(sock)); });
    });
  }

  call(method: string, params: Record<string, unknown> = {}, timeoutMs = 4000): Promise<RpcResponse> {
    if (this.closed) return Promise.reject(new Error("UDS client closed"));
    const id = `req-${this.nextId++}`;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => { this.pending.delete(id); reject(new Error(`RPC timeout (${timeoutMs}ms): ${method}`)); }, timeoutMs);
      this.pending.set(id, {
        resolve: (res) => { clearTimeout(timer); resolve(res); },
        reject: (err) => { clearTimeout(timer); reject(err); },
      });
      this.socket.write(`${JSON.stringify({ id, method, params })}\n`);
    });
  }

  async callOk(method: string, params: Record<string, unknown> = {}): Promise<Record<string, unknown>> {
    const res = await this.call(method, params);
    if (!res.ok) throw new Error(`RPC ${method} failed: ${JSON.stringify(res.error)}`);
    return res.result ?? {};
  }

  close(): void { this.closed = true; this.socket.destroy(); }
}

const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

async function spawnDaemon(socketPath: string, dbPath: string): Promise<DaemonHandle> {
  const entry = fileURLToPath(new URL("../../loopd/dist/server/daemon.js", import.meta.url));
  assert.ok(existsSync(entry), `compiled loopd daemon missing at ${entry}`);
  const child = spawn(
    process.execPath,
    [entry, "--socket", socketPath, "--db", dbPath, "--flush-ms", "1", "--max-batch", "32", "--no-pid-file"],
    { stdio: ["ignore", "pipe", "pipe"], env: { ...process.env } },
  );
  const stderr: string[] = [];
  child.stderr?.setEncoding("utf8");
  child.stderr?.on("data", (chunk: string) => stderr.push(chunk));
  const exitPromise = new Promise<DaemonExit>((resolve) => { child.once("exit", (code, signal) => resolve({ code, signal })); });

  const deadline = Date.now() + 8000;
  let ready = false;
  while (Date.now() < deadline) {
    if (child.exitCode !== null || child.signalCode !== null) {
      throw new Error(`loopd exited prematurely (${child.exitCode}/${child.signalCode}): ${stderr.join("")}`);
    }
    try {
      const client = await UdsRpcClient.connect(socketPath);
      try {
        const health = await client.callOk("system.health");
        if (health.status === "ok" && Number(health.pid) === child.pid) { ready = true; break; }
      } finally { client.close(); }
    } catch { await sleep(25); }
  }
  assert.ok(ready, `loopd failed system.health on ${socketPath}: ${stderr.join("")}`);
  return { child, pid: child.pid!, stderr, exitPromise };
}

test("DST real SIGKILL crash-injection: 5 crash-restart cycles over UDS + SQLite WAL", async () => {
  const seed = resolveDstSeed();
  const rng = createDstRng(seed);
  const tmpBase = os.tmpdir().length <= 64 ? os.tmpdir() : "/tmp";
  const tmpDir = mkdtempSync(path.join(tmpBase, "ldst-kill-"));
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
      try { process.kill(daemon.pid, "SIGKILL"); } catch {}
      await daemon.exitPromise;
    }
    rmSync(tmpDir, { recursive: true, force: true });
  }
});
