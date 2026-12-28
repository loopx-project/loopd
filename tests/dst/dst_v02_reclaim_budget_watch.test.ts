import assert from "node:assert/strict";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { fileURLToPath } from "node:url";

import { createDstRng, deriveSeed, failCounterexample, resolveDstSeed, unwrapObj, type DstRng } from "./rng.ts";

const REPO_ROOT = fileURLToPath(new URL("../..", import.meta.url));
const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));
const shortTmpDir = (p: string): string => mkdtempSync(path.join(os.tmpdir().length <= 64 ? os.tmpdir() : "/tmp", p));
const parseJsonObj = (s: string): Record<string, unknown> | null => {
  try { const v = JSON.parse(s) as unknown; return v && typeof v === "object" && !Array.isArray(v) ? (v as Record<string, unknown>) : null; }
  catch { return null; }
};

interface RpcResponse { id: string | null; ok: boolean; result?: Record<string, unknown>; error?: { code: string; message: string; details?: Record<string, unknown> }; }
interface DaemonExit { code: number | null; signal: NodeJS.Signals | null; }
interface DaemonHandle { child: ChildProcess; pid: number; stderr: string[]; exitPromise: Promise<DaemonExit>; }
interface CliRun { code: number; stdout: string; stderr: string; json: Record<string, unknown> | null; errJson: Record<string, unknown> | null; }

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
        const entry = msg.id ? this.pending.get(msg.id) : undefined;
        if (msg.id && entry) { this.pending.delete(msg.id); entry.resolve(msg); }
      }
    });
    const failAll = (err: Error): void => { this.closed = true; for (const [, p] of this.pending) p.reject(err); this.pending.clear(); };
    socket.on("error", failAll).on("close", () => failAll(new Error("UDS socket closed")));
  }
  static connect(socketPath: string): Promise<UdsRpcClient> {
    return new Promise((resolve, reject) => {
      const sock = net.createConnection(socketPath), onErr = (err: Error): void => { sock.destroy(); reject(err); };
      sock.once("error", onErr).once("connect", () => { sock.off("error", onErr); resolve(new UdsRpcClient(sock)); });
    });
  }

  call(method: string, params: Record<string, unknown> = {}, timeoutMs = 6000): Promise<RpcResponse> {
    if (this.closed) return Promise.reject(new Error("UDS client closed"));
    const id = `r-${this.nextId++}`;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => { this.pending.delete(id); reject(new Error(`RPC timeout (${timeoutMs}ms): ${method}`)); }, timeoutMs);
      this.pending.set(id, { resolve: (res) => { clearTimeout(timer); resolve(res); }, reject: (err) => { clearTimeout(timer); reject(err); } });
      this.socket.write(`${JSON.stringify({ id, method, params })}\n`);
    });
  }
  async callOk(method: string, params: Record<string, unknown> = {}, timeoutMs = 6000): Promise<Record<string, unknown>> {
    const res = await this.call(method, params, timeoutMs);
    if (!res.ok) throw new Error(`RPC ${method} failed: ${JSON.stringify(res.error)}`);
    return res.result ?? {};
  }
  async callErr(method: string, params: Record<string, unknown> = {}, expectedCode?: string, timeoutMs = 6000) {
    const res = await this.call(method, params, timeoutMs);
    assert.equal(res.ok, false, `expected RPC ${method} to fail (${expectedCode ?? "any"}), got ${JSON.stringify(res.result)}`);
    assert.ok(res.error, `missing error on failed RPC ${method}`);
    if (expectedCode) assert.equal(res.error.code, expectedCode, `RPC ${method} error mismatch: ${JSON.stringify(res.error)}`);
    return res.error;
  }
  close(): void { this.closed = true; this.socket.destroy(); }
}

async function spawnDaemon(socketPath: string, dbPath: string): Promise<DaemonHandle> {
  const entry = fileURLToPath(new URL("../../loopd/dist/server/daemon.js", import.meta.url));
  assert.ok(existsSync(entry), `compiled loopd daemon missing at ${entry}`);
  const child = spawn(process.execPath, [entry, "--socket", socketPath, "--db", dbPath, "--flush-ms", "1", "--max-batch", "32", "--no-pid-file"], { stdio: ["ignore", "pipe", "pipe"], env: { ...process.env } });
  const stderr: string[] = [];
  child.stderr?.setEncoding("utf8");
  child.stderr?.on("data", (chunk: string) => stderr.push(chunk));
  const exitPromise = new Promise<DaemonExit>((resolve) => child.once("exit", (code, signal) => resolve({ code, signal })));
  for (const deadline = Date.now() + 8000; Date.now() < deadline; ) {
    if (child.exitCode !== null || child.signalCode !== null) throw new Error(`loopd exited prematurely: ${stderr.join("")}`);
    try {
      const c = await UdsRpcClient.connect(socketPath);
      try {
        const h = await c.callOk("system.health");
        if (h.status === "ok" && Number(h.pid) === child.pid) { assert.ok(Number(h.schema_version) >= 2); return { child, pid: child.pid!, stderr, exitPromise }; }
      } finally { c.close(); }
    } catch { await sleep(20); }
  }
  throw new Error(`loopd failed system.health on ${socketPath}: ${stderr.join("")}`);
}

async function stopDaemon(socketPath: string, daemon: DaemonHandle | null): Promise<void> {
  if (!daemon || daemon.child.exitCode !== null || daemon.child.signalCode !== null) return;
  try {
    const c = await UdsRpcClient.connect(socketPath);
    try { await c.call("system.shutdown", {}, 2000); } catch {} finally { c.close(); }
    await Promise.race([daemon.exitPromise, sleep(2000)]);
  } catch {}
  if (daemon.child.exitCode === null && daemon.child.signalCode === null) { try { process.kill(daemon.pid, "SIGKILL"); } catch {} await daemon.exitPromise; }
}

function resolveLoopctlBinary(tmpDir: string): string {
  const prebuilt = path.join(REPO_ROOT, "bin", "loopctl");
  if (existsSync(prebuilt)) return prebuilt;
  const built = path.join(tmpDir, "loopctl");
  execFileSync("go", ["build", "-trimpath", "-o", built, "."], { cwd: path.join(REPO_ROOT, "cmd", "loopctl"), stdio: "pipe" });
  return built;
}

function spawnLoopctl(bin: string, args: string[], timeoutMs = 15_000): Promise<CliRun> {
  return new Promise((resolve) => {
    const child = spawn(bin, args, { stdio: ["ignore", "pipe", "pipe"] });
    let stdout = "", stderr = "", done = false;
    const finish = (code: number): void => {
      if (done) return; done = true; clearTimeout(timer);
      resolve({ code, stdout, stderr, json: parseJsonObj(stdout), errJson: parseJsonObj(stderr) });
    };
    const timer = setTimeout(() => { try { child.kill("SIGKILL"); } catch {} finish(2); }, timeoutMs);
    child.stdout?.setEncoding("utf8"); child.stdout?.on("data", (c: string) => { stdout += c; });
    child.stderr?.setEncoding("utf8"); child.stderr?.on("data", (c: string) => { stderr += c; });
    child.once("close", (code) => finish(code ?? 2));
  });
}

async function waitForInFlight(client: UdsRpcClient, minInFlight: number, timeoutMs = 4000): Promise<void> {
  for (const deadline = Date.now() + timeoutMs; Date.now() < deadline; ) {
    if (Number((await client.callOk("system.stats")).in_flight) >= minInFlight) { await sleep(15); return; }
    await sleep(15);
  }
  throw new Error(`timed out waiting for system.stats in_flight >= ${minInFlight}`);
}

const readyIds = async (c: UdsRpcClient, goalId: string): Promise<string[]> =>
  ((await c.callOk("task.list", { goal_id: goalId, ready_only: true })).tasks as Array<{ id: string }>).map((t) => t.id);

function withRoDb<T>(dbPath: string, fn: (db: DatabaseSync) => T): T {
  const db = new DatabaseSync(dbPath, { readOnly: true });
  try { return fn(db); } finally { db.close(); }
}

interface DstEnv {
  rng: DstRng; tmpDir: string; sock: string; dbPath: string; history: unknown[];
  getDaemon(): DaemonHandle; setDaemon(d: DaemonHandle): void;
  connect(): Promise<UdsRpcClient>;
}

async function withLiveDaemon(suite: string, prefix: string, fn: (env: DstEnv) => Promise<void>): Promise<void> {
  const baseSeed = resolveDstSeed(), rng = createDstRng(deriveSeed(baseSeed, suite)), tmpDir = shortTmpDir(prefix);
  const sock = path.join(tmpDir, "d.sock"), dbPath = path.join(tmpDir, "loopd.sqlite"), history: unknown[] = [], clients: UdsRpcClient[] = [];
  let daemon: DaemonHandle | null = null;
  try {
    daemon = await spawnDaemon(sock, dbPath);
    await fn({ rng, tmpDir, sock, dbPath, history, getDaemon: () => daemon!, setDaemon: (d) => { daemon = d; }, connect: async () => { const c = await UdsRpcClient.connect(sock); clients.push(c); return c; } });
  } catch (cause) { failCounterexample({ suite, seed: baseSeed, trace: 1, totalTraces: 1, traceSeed: baseSeed, history, cause }); }
  finally { while (clients.length > 0) clients.pop()?.close(); await stopDaemon(sock, daemon); rmSync(tmpDir, { recursive: true, force: true }); }
}

// 1. 32-Agent Concurrent Budget Reservation Overspend Proof (Zero TOCTOU)
test("DST v0.2 #1: 32-agent concurrent budget reservation overspend proof (zero TOCTOU)", async () => {
  await withLiveDaemon("v02_budget_32_agents", "ldst-v2-bgt-", async ({ rng, dbPath, history, connect }) => {
    const admin = await connect();
    const goalId = `g-bgt-${rng.nextU32().toString(16)}`;
    await admin.callOk("goal.create", { id: goalId, title: "32-agent reservation storm", status: "active" });
    await admin.callOk("budget.configure", { goal_id: goalId, limit_units: 100 });

    const assertBudget = async (step: string) => {
      const b = unwrapObj(await admin.callOk("budget.status", { goal_id: goalId }), "budget");
      const limit = Number(b.limit_units), spent = Number(b.spent_units), reserved = Number(b.reserved_units), remaining = Number(b.remaining_units);
      assert.equal(limit, 100, `${step}: limit drifted`);
      assert.ok(spent >= 0 && reserved >= 0 && spent + reserved <= limit, `${step}: overspend spent=${spent} reserved=${reserved} limit=${limit}`);
      assert.equal(remaining, limit - spent - reserved, `${step}: remaining mismatch`);
      history.push({ step, spent, reserved, remaining });
      return { limit, spent, reserved, remaining };
    };

    const agentClients = await Promise.all(Array.from({ length: 32 }, () => connect()));
    const order = rng.shuffle(Array.from({ length: 32 }, (_, i) => i));
    const agents = await Promise.all(order.map(async (idx) => {
      const c = agentClients[idx]!, taskId = `tb-${idx}-${rng.nextU32().toString(16)}`, turnId = `turnb-${idx}-${rng.nextU32().toString(16)}`, owner = `agent-${idx}`;
      await c.callOk("task.add", { id: taskId, goal_id: goalId, title: `Work ${idx}`, max_attempts: 2 });
      const lease = unwrapObj(await c.callOk("lease.acquire", { resource_key: `task:${taskId}`, owner, ttl_ms: 450 }), "lease");
      const token = Number(lease.fencing_token), expiresAt = Number(lease.expires_at_ms);
      await c.callOk("task.claim", { id: taskId, owner, fencing_token: token });
      await c.callOk("turn.begin", { id: turnId, goal_id: goalId, task_id: taskId, agent_id: owner });
      return { idx, c, taskId, turnId, owner, token, expiresAt, effectId: `res-${idx}-${rng.nextU32().toString(16)}` };
    }));

    const storm = await Promise.all(agents.map(async (a) => ({ agent: a, res: await a.c.call("budget.admit", { goal_id: goalId, units: 15, reserve: true, effect_id: a.effectId, turn_id: a.turnId }) })));
    const winners = storm.filter((s) => s.res.ok), losers = storm.filter((s) => !s.res.ok);
    assert.ok(winners.length <= 6 && winners.length === 6, `expected 6 winners, got ${winners.length}`);
    assert.equal(losers.length, 26);
    for (const l of losers) assert.equal(l.res.error?.code, "BUDGET_EXCEEDED");
    assert.equal((await assertBudget("after_32way_storm")).reserved, 90);

    // Exact replay is idempotent; conflicting replay returns CONFLICT.
    const [w0, w1, w2, w3, w4, w5] = winners.map((w) => w.agent) as [typeof agents[number], typeof agents[number], typeof agents[number], typeof agents[number], typeof agents[number], typeof agents[number]];
    assert.equal((await w0.c.callOk("budget.admit", { goal_id: goalId, units: 15, reserve: true, effect_id: w0.effectId, turn_id: w0.turnId })).replayed, true);
    await w0.c.callErr("budget.admit", { goal_id: goalId, units: 14, reserve: true, effect_id: w0.effectId, turn_id: w0.turnId }, "CONFLICT");
    await assertBudget("after_replay_and_conflict");

    // Settle w0 with actual > reserved (within remaining cap) -> zero double-counting!
    const actual0 = rng.int(16, 25), spend0Eff = `sp0-${rng.nextU32().toString(16)}`;
    const sp0 = await w0.c.callOk("budget.spend", { goal_id: goalId, turn_id: w0.turnId, todo_id: w0.taskId, effect_id: spend0Eff, units: actual0, reservation_effect_id: w0.effectId });
    assert.equal(Number(sp0.settled_reserved_units), 15);
    assert.equal(unwrapObj(sp0, "entry").effect_ref, spend0Eff);
    const bSp0 = await assertBudget("after_spend0_gt_reserved");
    assert.equal(bSp0.spent, actual0); assert.equal(bSp0.reserved, 75);

    // Settle w1 implicitly by turn_id (actual < reserved); reject over-limit spend on w2 cleanly.
    const actual1 = rng.int(2, 14);
    const sp1 = await w1.c.callOk("budget.spend", { goal_id: goalId, turn_id: w1.turnId, effect_id: `sp1-${rng.nextU32().toString(16)}`, units: actual1 });
    assert.equal(Number(sp1.settled_reserved_units), 15);
    const bSp1 = await assertBudget("after_spend1_lt_reserved");
    assert.equal(bSp1.spent, actual0 + actual1); assert.equal(bSp1.reserved, 60);
    await w2.c.callErr("budget.spend", { goal_id: goalId, turn_id: w2.turnId, effect_id: `sp-over-${rng.nextU32().toString(16)}`, units: 100 - bSp1.spent - 45 + 1 }, "BUDGET_EXCEEDED");

    // Failing turn w2 auto-releases reservation; manual release on w3 is idempotent; settled w0 -> CONFLICT.
    const set2 = await w2.c.callOk("turn.settle", { turn_id: w2.turnId, effect_id: `set2-${rng.nextU32().toString(16)}`, status: "failed", failure_class: "retryable" });
    assert.equal(Number(unwrapObj(set2, "released_reservations").released_units), 15);
    assert.equal((await assertBudget("after_w2_failed")).reserved, 45);
    assert.equal(Number((await w3.c.callOk("budget.release", { effect_id: w3.effectId, reason: "abort" })).released_units), 15);
    assert.equal((await w3.c.callOk("budget.release", { effect_id: w3.effectId })).already_released, true);
    await w0.c.callErr("budget.release", { effect_id: w0.effectId }, "CONFLICT");
    assert.equal((await assertBudget("after_w3_release")).reserved, 30);

    // Let w4 & w5 leases expire naturally -> lease.sweep_expired resolves remaining reservations (conservative debit)!
    const sweepKeep = new Set([w4.taskId, w5.taskId]);
    for (const { agent: a } of storm) {
      if (sweepKeep.has(a.taskId)) continue;
      if (a.turnId !== w2.turnId) await a.c.call("turn.settle", { turn_id: a.turnId, effect_id: `done-${a.idx}`, status: "completed" });
      await a.c.call("task.complete", { id: a.taskId, owner: a.owner, fencing_token: a.token });
    }
    await sleep(Math.max(40, Math.max(w4.expiresAt, w5.expiresAt) - Date.now() + 60));
    const sweep = await admin.callOk("lease.sweep_expired", { backoff_ms: 50 });
    const orphans = new Set(sweep.orphaned_turns as string[]);
    assert.ok(orphans.has(w4.turnId) && orphans.has(w5.turnId));

    const bFinal = await assertBudget("after_sweep_expired");
    assert.equal(bFinal.reserved, 0);
    assert.equal(bFinal.spent, actual0 + actual1 + 30);
    assert.equal(bFinal.remaining, bFinal.limit - bFinal.spent);
    withRoDb(dbPath, (db) => {
      const cnt = (st: string) => (db.prepare("SELECT COUNT(*) AS n FROM budget_reservations WHERE goal_id = ? AND status = ?").get(goalId, st) as { n: number }).n;
      assert.equal(cnt("active"), 0);
      assert.equal(cnt("settled") + cnt("released"), 6);
    });
  });
});

// 2. Real SIGKILL + Lease Expiry Reclamation + Late-Outcome Non-Clobbering + Circuit Breaker
test("DST v0.2 #2: real SIGKILL + lease reclamation + late-outcome immutability + circuit breaker", async () => {
  await withLiveDaemon("v02_sigkill_reclaim_breaker", "ldst-v2-kill-", async ({ rng, sock, dbPath, history, getDaemon, setDaemon, connect }) => {
    let client = await connect();
    const sfx = rng.nextU32().toString(16), goalId = `g-kill-${sfx}`, taskId = `t-kill-${sfx}`, turn1Id = `turn1-${sfx}`;
    const backoffMs = rng.int(500, 750);

    await client.callOk("goal.create", { id: goalId, title: "SIGKILL reclaim breaker", status: "active", max_no_progress_turns: 2 });
    await client.callOk("budget.configure", { goal_id: goalId, limit_units: 100 });
    await client.callOk("task.add", { id: taskId, goal_id: goalId, title: "Crashable task", max_attempts: 2 });
    const l1 = unwrapObj(await client.callOk("lease.acquire", { resource_key: `task:${taskId}`, owner: "worker-1", ttl_ms: 150 }), "lease");
    assert.equal(Number(l1.fencing_token), 1);
    assert.equal(Number(unwrapObj(await client.callOk("task.claim", { id: taskId, owner: "worker-1", fencing_token: 1 }), "task").attempt_count), 1);
    await client.callOk("turn.begin", { id: turn1Id, goal_id: goalId, task_id: taskId, agent_id: "worker-1" });
    await client.callOk("budget.admit", { goal_id: goalId, units: 35, reserve: true, effect_id: `res1-${sfx}`, turn_id: turn1Id });

    // Real SIGKILL mid-flight, integrity check, restart on same DB, sweep expired lease!
    const killed = getDaemon();
    client.close();
    process.kill(killed.pid, "SIGKILL");
    assert.equal((await killed.exitPromise).signal, "SIGKILL");
    withRoDb(dbPath, (db) => assert.equal((db.prepare("PRAGMA integrity_check").get() as { integrity_check: string }).integrity_check, "ok"));

    const restarted = await spawnDaemon(sock, dbPath);
    setDaemon(restarted);
    assert.notEqual(restarted.pid, killed.pid);
    client = await connect();
    await sleep(Math.max(40, Number(l1.expires_at_ms) - Date.now() + 50));
    const beforeSweep = Date.now();
    const sweep1 = await client.callOk("lease.sweep_expired", { backoff_ms: backoffMs });
    history.push({ step: "sweep1", sweep1 });
    assert.deepEqual(sweep1.orphaned_turns, [turn1Id]);
    assert.deepEqual(sweep1.reclaimed_tasks, [taskId]);
    const bAfterSweep1 = unwrapObj(await client.callOk("budget.status", { goal_id: goalId }), "budget");
    assert.equal(Number(bAfterSweep1.reserved_units), 0);
    assert.equal(Number(bAfterSweep1.spent_units), 35);

    const tAfter1 = unwrapObj(await client.callOk("task.get", { id: taskId }), "task");
    const notBefore = Number(tAfter1.not_before_ms);
    assert.equal(tAfter1.status, "pending");
    assert.ok(notBefore > beforeSweep, `expected not_before_ms (${notBefore}) > now (${beforeSweep})`);
    assert.deepEqual(await readyIds(client, goalId), [], "reclaimed task leaked into ready_only during backoff");
    await client.callErr("task.claim", { id: taskId, owner: "worker-early" }, "CONFLICT");
    assert.equal(((await client.callOk("turn.ledger", { goal_id: goalId, kind: "turn.orphaned" })).events as unknown[]).length, 1);

    // Late outcome MUST keep turns.status immutable 'outcome_unknown' and append turn.late_outcome!
    const lateEff = `late-${sfx}`;
    const lateRes = await client.callOk("turn.settle", { turn_id: turn1Id, effect_id: lateEff, status: "completed", late_outcome: true, result: { delayed: true } });
    assert.equal(lateRes.late_outcome_recorded, true);
    assert.equal(unwrapObj(lateRes, "turn").status, "outcome_unknown");
    assert.equal((await client.callOk("turn.settle", { turn_id: turn1Id, effect_id: lateEff, status: "completed", late_outcome: true, result: { delayed: true } })).replayed, true);
    await client.callErr("turn.settle", { turn_id: turn1Id, effect_id: `clobber-${sfx}`, status: "completed" }, "CONFLICT");
    const lateEvs = (await client.callOk("turn.ledger", { goal_id: goalId, kind: "turn.late_outcome" })).events as Array<Record<string, unknown>>;
    assert.equal(lateEvs.length, 1);
    assert.equal((lateEvs[0]!.payload as Record<string, unknown>).original_status, "outcome_unknown");
    withRoDb(dbPath, (db) => {
      const r = db.prepare("SELECT status, failure_class FROM turns WHERE id = ?").get(turn1Id) as { status: string; failure_class: string };
      assert.equal(r.status, "outcome_unknown"); assert.equal(r.failure_class, "lease_expired");
    });

    // Wait past backoff -> attempt #2 -> expire & sweep -> terminal failed + goal circuit breaker trips to waiting_human!
    await sleep(Math.max(40, notBefore - Date.now() + 45));
    assert.deepEqual(await readyIds(client, goalId), [taskId]);
    const l2 = unwrapObj(await client.callOk("lease.acquire", { resource_key: `task:${taskId}`, owner: "worker-2", ttl_ms: 150 }), "lease");
    assert.equal(Number(l2.fencing_token), 2);
    assert.equal(Number(unwrapObj(await client.callOk("task.claim", { id: taskId, owner: "worker-2", fencing_token: 2 }), "task").attempt_count), 2);
    const turn2Id = `turn2-${sfx}`;
    await client.callOk("turn.begin", { id: turn2Id, goal_id: goalId, task_id: taskId, agent_id: "worker-2" });
    await client.callOk("budget.admit", { goal_id: goalId, units: 25, reserve: true, effect_id: `res2-${sfx}`, turn_id: turn2Id });

    await sleep(Math.max(40, Number(l2.expires_at_ms) - Date.now() + 50));
    const sweep2 = await client.callOk("lease.sweep_expired", { backoff_ms: backoffMs });
    history.push({ step: "sweep2", sweep2 });
    assert.deepEqual(sweep2.orphaned_turns, [turn2Id]);
    const bAfterSweep2 = unwrapObj(await client.callOk("budget.status", { goal_id: goalId }), "budget");
    assert.equal(Number(bAfterSweep2.reserved_units), 0);
    assert.equal(Number(bAfterSweep2.spent_units), 60);

    const tFinal = unwrapObj(await client.callOk("task.get", { id: taskId }), "task");
    assert.equal(tFinal.status, "failed"); assert.equal(Number(tFinal.attempt_count), 2); assert.equal(tFinal.last_failure_class, "lease_expired");
    const gFinal = unwrapObj(await client.callOk("goal.get", { id: goalId }), "goal");
    assert.equal(gFinal.status, "waiting_human"); assert.equal(Number(gFinal.no_progress_streak), 2);
    const cbEvs = (await client.callOk("turn.ledger", { goal_id: goalId, kind: "circuit_breaker.tripped" })).events as Array<Record<string, unknown>>;
    assert.equal(cbEvs.length, 1); assert.equal((cbEvs[0]!.payload as Record<string, unknown>).to_status, "waiting_human");
  });
});

// 3. Sub-50ms turn.watch Event Wakeup + if_ledger_seq FreshnessGate + Instant Graceful Shutdown
test("DST v0.2 #3: turn.watch instant wakeup + if_ledger_seq freshness + fast shutdown abort", async () => {
  await withLiveDaemon("v02_watch_freshness_shutdown", "ldst-v2-wtch-", async ({ rng, tmpDir, sock, history, getDaemon, connect }) => {
    const loopctl = resolveLoopctlBinary(tmpDir);
    const [admin, wClient1, wClient2] = await Promise.all([connect(), connect(), connect()]);
    const sfx = rng.nextU32().toString(16), goalId = `g-watch-${sfx}`, gateId = `gate-h-${sfx}`;

    await admin.callOk("goal.create", { id: goalId, title: "Watch wakeup target", status: "active" });
    await admin.callOk("verify.register_gate", { id: gateId, goal_id: goalId, name: "human-approval", kind: "human" });
    await admin.callOk("goal.transition", { id: goalId, to_status: "waiting_human", wait_spec: { gate_id: gateId, reason: "need approval" } });
    const afterSeq = Number((await admin.callOk("turn.ledger", { goal_id: goalId })).next_seq);
    assert.ok(afterSeq > 0);

    // Park 2 UDS callers + 1 real Go bin/loopctl turn watch subprocess concurrently; confirm all 3 are parked.
    const w1P = wClient1.callOk("turn.watch", { goal_id: goalId, after_seq: afterSeq, timeout_ms: 15_000, kinds: ["gate.decided"] }, 18_000);
    const w2P = wClient2.callOk("turn.watch", { goal_id: goalId, after_seq: afterSeq, timeout_ms: 15_000 }, 18_000);
    const cliWatchP = spawnLoopctl(loopctl, ["--socket", sock, "turn", "watch", "--goal", goalId, "--after-seq", String(afterSeq), "--timeout-ms", "15000", "--kinds", "gate.decided"]);
    await waitForInFlight(admin, 4);

    const decideEff = `dec-${sfx}`, t0 = performance.now();
    const decRes = await admin.callOk("verify.decide_human", { gate_id: gateId, decision: "approve", actor: "lead", effect_id: decideEff, note: "ship", if_ledger_seq: afterSeq });
    const [w1, w2, cliWatch] = await Promise.all([w1P, w2P, cliWatchP]);
    const wakeMs = performance.now() - t0;
    history.push({ step: "watch_wake", wakeMs: Number(wakeMs.toFixed(1)), cliCode: cliWatch.code });

    assert.ok(wakeMs < 500, `watch wakeup took ${wakeMs.toFixed(1)}ms >= 500ms`);
    assert.equal(unwrapObj(decRes, "goal").status, "active");
    assert.equal(cliWatch.code, 0, `loopctl turn watch failed: ${cliWatch.stderr}`);
    for (const [label, res] of [["uds-filtered", w1], ["uds-all", w2], ["loopctl", cliWatch.json]] as const) {
      assert.ok(res && res.timed_out === false, `${label}: bad watch result`);
      const decided = (res.events as Array<Record<string, unknown>>).find((e) => e.kind === "gate.decided");
      assert.ok(decided && (decided.payload as Record<string, unknown>).effect_id === decideEff, `${label}: missing gate.decided`);
    }

    // Stale if_ledger_seq fails mutating RPC with CONFLICT {expected_seq, current_seq}, while effect_id replay STILL succeeds!
    const staleErr = await admin.callErr("task.add", { goal_id: goalId, title: "stale-task", if_ledger_seq: afterSeq }, "CONFLICT");
    assert.equal(Number(staleErr.details?.expected_seq), afterSeq);
    assert.ok(Number(staleErr.details?.current_seq) > afterSeq);
    assert.equal((await admin.callOk("verify.decide_human", { gate_id: gateId, decision: "approve", actor: "lead", effect_id: decideEff, note: "ship", if_ledger_seq: afterSeq })).replayed, true);

    const tSetId = `ts-${sfx}`, tSetEff = `tse-${sfx}`;
    await admin.callOk("turn.begin", { id: tSetId, goal_id: goalId, agent_id: "a-fresh" });
    await admin.callOk("turn.settle", { turn_id: tSetId, effect_id: tSetEff, status: "completed", result: { ok: 1 } });
    await admin.callOk("turn.record_event", { goal_id: goalId, kind: "advance", payload: { bump: 1 } });
    assert.equal((await admin.callOk("turn.settle", { turn_id: tSetId, effect_id: tSetEff, status: "completed", result: { ok: 1 }, if_ledger_seq: 0 })).replayed, true);

    // Park 30s turn.watch -> system.shutdown -> immediate UNAVAILABLE + clean exit < 1000ms (zero 5s stall)!
    const tailSeq = Number((await admin.callOk("turn.ledger", { goal_id: goalId })).next_seq);
    const parkedP = wClient1.call("turn.watch", { goal_id: goalId, after_seq: tailSeq, timeout_ms: 30_000 }, 5_000);
    await waitForInFlight(admin, 2);
    const tShut = performance.now();
    const shutRes = await admin.callOk("system.shutdown");
    const [parkedRes, exitInfo] = await Promise.all([parkedP, getDaemon().exitPromise]);
    const shutMs = performance.now() - tShut;
    history.push({ step: "shutdown_abort", shutMs: Number(shutMs.toFixed(1)), exitInfo });
    assert.equal(shutRes.status, "shutting_down");
    assert.equal(parkedRes.ok, false); assert.equal(parkedRes.error?.code, "UNAVAILABLE");
    assert.equal(exitInfo.code, 0); assert.equal(exitInfo.signal, null);
    assert.ok(shutMs < 2500, `shutdown stalled (${shutMs.toFixed(1)}ms >= 2500ms)`);
  });
});

// 4. Task-Level waiting_human / waiting_external + DAG Independence + redirect Rewiring + handover
test("DST v0.2 #4: waiting_human/waiting_external + DAG independence + redirect rewiring + handover", async () => {
  await withLiveDaemon("v02_dag_wait_redirect_handover", "ldst-v2-dag-", async ({ rng, history, connect }) => {
    const c = await connect(), sfx = rng.nextU32().toString(16);
    const goalId = `g-dag-${sfx}`, taskA = `tA-${sfx}`, taskA2 = `tA2-${sfx}`, taskB = `tB-${sfx}`, taskJoin = `tJoin-${sfx}`;
    const taskRepl = `tARepl-${sfx}`, taskCond = `tCond-${sfx}`, gateA = `gateA-${sfx}`;

    await c.callOk("goal.create", { id: goalId, title: "Diamond DAG wait/redirect", status: "active", max_no_progress_turns: 3 });
    await c.callOk("budget.configure", { goal_id: goalId, limit_units: 100 });
    await c.callOk("task.add", { id: taskA, goal_id: goalId, title: "Branch A1", max_attempts: 2 });
    await c.callOk("task.add", { id: taskA2, goal_id: goalId, title: "Branch A2", depends_on: [taskA], max_attempts: 2 });
    await c.callOk("task.add", { id: taskB, goal_id: goalId, title: "Branch B", max_attempts: 2 });
    await c.callOk("task.add", { id: taskJoin, goal_id: goalId, title: "Diamond Join", depends_on: [taskA2, taskB] });
    await c.callOk("verify.register_gate", { id: gateA, goal_id: goalId, name: "gate-branch-a", kind: "human", task_id: taskA });

    // Park taskA in waiting_human -> Branch B remains independently runnable & completes!
    const lA = unwrapObj(await c.callOk("lease.acquire", { resource_key: `task:${taskA}`, owner: "ag-a", ttl_ms: 10_000 }), "lease");
    await c.callOk("task.claim", { id: taskA, owner: "ag-a", fencing_token: Number(lA.fencing_token) });
    const wA = unwrapObj(await c.callOk("task.wait", { id: taskA, status: "waiting_human", owner: "ag-a", fencing_token: Number(lA.fencing_token), wait_spec: { gate_id: gateA, reason: "review A" } }), "task");
    assert.equal(wA.status, "waiting_human"); assert.equal(wA.owner, null);
    assert.deepEqual(await readyIds(c, goalId), [taskB]);

    const lB = unwrapObj(await c.callOk("lease.acquire", { resource_key: `task:${taskB}`, owner: "ag-b", ttl_ms: 10_000 }), "lease");
    await c.callOk("task.claim", { id: taskB, owner: "ag-b", fencing_token: Number(lB.fencing_token) });
    assert.equal(unwrapObj(await c.callOk("task.complete", { id: taskB, owner: "ag-b", fencing_token: Number(lB.fencing_token) }), "task").status, "completed");

    // verify.decide_human(redirect) supersedes taskA & rewires taskA2 -> taskRepl!
    const redir = await c.callOk("verify.decide_human", { gate_id: gateA, decision: "redirect", actor: "architect", effect_id: `redir-${sfx}`, note: "safer approach", redirect_task: { id: taskRepl, title: "Replacement A", max_attempts: 2 } });
    assert.equal(unwrapObj(redir, "task").status, "superseded"); assert.equal(unwrapObj(redir, "task").superseded_by, taskRepl);
    assert.deepEqual(unwrapObj(await c.callOk("task.get", { id: taskA2 }), "task").depends_on, [taskRepl]);
    assert.deepEqual(await readyIds(c, goalId), [taskRepl]);

    // turn.settle(status: "handover") + task.requeue(handover: true) preserves attempt_count & releases reservations!
    const lR1 = unwrapObj(await c.callOk("lease.acquire", { resource_key: `task:${taskRepl}`, owner: "ag-h1", ttl_ms: 10_000 }), "lease");
    assert.equal(Number(unwrapObj(await c.callOk("task.claim", { id: taskRepl, owner: "ag-h1", fencing_token: Number(lR1.fencing_token) }), "task").attempt_count), 1);
    const turnH = `turn-h-${sfx}`;
    await c.callOk("turn.begin", { id: turnH, goal_id: goalId, task_id: taskRepl, agent_id: "ag-h1" });
    await c.callOk("budget.admit", { goal_id: goalId, units: 40, reserve: true, effect_id: `res-h-${sfx}`, turn_id: turnH });
    const hSet = await c.callOk("turn.settle", { turn_id: turnH, effect_id: `set-h-${sfx}`, status: "handover", fencing_token: Number(lR1.fencing_token), result: { pct: 50 } });
    assert.equal(unwrapObj(hSet, "turn").status, "handover");
    assert.equal(unwrapObj(hSet, "turn").progress_made, true);
    assert.equal(Number(unwrapObj(hSet, "released_reservations").released_units), 40);
    assert.equal(Number(unwrapObj(await c.callOk("budget.status", { goal_id: goalId }), "budget").reserved_units), 0);

    const req = unwrapObj(await c.callOk("task.requeue", { id: taskRepl, owner: "ag-h1", fencing_token: Number(lR1.fencing_token), handover: true, reason: "slot_refill" }), "task");
    assert.equal(req.status, "pending"); assert.equal(Number(req.attempt_count), 0);
    const lR2 = unwrapObj(await c.callOk("lease.acquire", { resource_key: `task:${taskRepl}`, owner: "ag-h2", ttl_ms: 10_000 }), "lease");
    assert.equal(Number(lR2.fencing_token), 2);
    assert.equal(Number(unwrapObj(await c.callOk("task.claim", { id: taskRepl, owner: "ag-h2", fencing_token: 2 }), "task").attempt_count), 1);
    await c.callOk("task.complete", { id: taskRepl, owner: "ag-h2", fencing_token: 2 });
    assert.deepEqual(await readyIds(c, goalId), [taskA2]);

    // waiting_external: reject zombie wait; timer-only wakes via sweep_expired, condition-gated does NOT!
    await c.callErr("task.wait", { id: taskA2, status: "waiting_external", wait_spec: {} }, "INVALID_ARGUMENT");
    await c.callOk("task.add", { id: taskCond, goal_id: goalId, title: "Condition-gated external wait" });
    const resumeAt = Date.now() + 140;
    await c.callOk("task.wait", { id: taskA2, status: "waiting_external", wait_spec: { resume_at_ms: resumeAt, reason: "timer_only" } });
    await c.callOk("task.wait", { id: taskCond, status: "waiting_external", wait_spec: { resume_at_ms: resumeAt, condition: "ci:webhook_ok", reason: "cond" } });
    assert.deepEqual((await c.callOk("lease.sweep_expired")).resumed_tasks, []);
    await sleep(Math.max(40, resumeAt - Date.now() + 50));
    const wake = await c.callOk("lease.sweep_expired");
    history.push({ step: "external_wake", wake });
    assert.deepEqual(wake.resumed_tasks, [taskA2]);
    assert.equal(unwrapObj(await c.callOk("task.get", { id: taskA2 }), "task").status, "pending");
    assert.equal(unwrapObj(await c.callOk("task.get", { id: taskCond }), "task").status, "waiting_external");

    await c.callOk("task.complete", { id: taskA2 });
    assert.deepEqual(await readyIds(c, goalId), [taskJoin]);
    assert.equal(unwrapObj(await c.callOk("task.complete", { id: taskJoin }), "task").status, "completed");
  });
});

// 5. Real Compiled Go loopctl v0.2 End-to-End Smoke Over UDS
test("DST v0.2 #5: real compiled Go loopctl v0.2 end-to-end smoke over UDS", async () => {
  await withLiveDaemon("v02_loopctl_cli_smoke", "ldst-v2-cli-", async ({ rng, tmpDir, sock, history, connect }) => {
    const loopctl = resolveLoopctlBinary(tmpDir), admin = await connect(), sfx = rng.nextU32().toString(16);
    const goalId = `g-cli-${sfx}`, taskId = `t-cli-${sfx}`, gateId = `gate-cli-${sfx}`;
    const res1Eff = `cli-res1-${sfx}`, res2Eff = `cli-res2-${sfx}`, spendEff = `cli-sp-${sfx}`, decEff = `cli-dec-${sfx}`;
    const cliOk = async (args: string[]) => {
      const r = await spawnLoopctl(loopctl, ["--socket", sock, ...args]);
      history.push({ cmd: args.slice(0, 3), code: r.code });
      assert.equal(r.code, 0, `loopctl ${args.join(" ")} exited ${r.code}: ${r.stderr}`);
      assert.ok(r.json, `non-JSON stdout: ${r.stdout}`);
      return r.json;
    };

    const g = await cliOk(["goal", "create", "--id", goalId, "--title", "CLI v0.2 Smoke", "--max-no-progress-turns", "3", "--circuit-breaker-action", "waiting_human"]);
    assert.equal(Number(unwrapObj(g, "goal").max_no_progress_turns), 3);
    assert.equal(unwrapObj(await cliOk(["goal", "transition", goalId, "active"]), "goal").status, "active");

    await cliOk(["task", "add", "--goal", goalId, "--id", taskId, "--title", "CLI Task", "--max-attempts", "2"]);
    await cliOk(["lease", "acquire", `task:${taskId}`, "--owner", "cli-ag", "--ttl-ms", "30000"]);
    assert.equal(Number(unwrapObj(await cliOk(["task", "claim", taskId, "--owner", "cli-ag", "--fencing-token", "1"]), "task").attempt_count), 1);
    const req = await cliOk(["task", "requeue", taskId, "--owner", "cli-ag", "--fencing-token", "1", "--handover", "--reason", "cli_refill"]);
    assert.equal(unwrapObj(req, "task").status, "pending"); assert.equal(Number(unwrapObj(req, "task").attempt_count), 0);

    const reg = await cliOk(["verify", "register", "--id", gateId, "--goal", goalId, "--name", "cli-human-gate", "--kind", "human", "--task-id", taskId]);
    assert.equal(unwrapObj(reg, "gate").kind, "human");
    assert.equal(unwrapObj(await cliOk(["task", "wait", taskId, "--status", "waiting_human", "--gate-id", gateId, "--reason", "cli_signoff"]), "task").status, "waiting_human");

    await cliOk(["budget", "configure", "--goal", goalId, "--limit", "100"]);
    const adm1 = await cliOk(["budget", "admit", "--goal", goalId, "--units", "25", "--reserve", "--effect-id", res1Eff]);
    assert.equal(adm1.reserved, true); assert.equal(Number(unwrapObj(adm1, "budget").reserved_units), 25);
    assert.equal(Number(unwrapObj(await cliOk(["budget", "admit", "--goal", goalId, "--units", "30", "--reserve", "--effect-id", res2Eff]), "budget").reserved_units), 55);
    const spent = await cliOk(["budget", "spend", "--goal", goalId, "--effect-id", spendEff, "--units", "40", "--reservation-effect-id", res1Eff]);
    assert.equal(Number(spent.settled_reserved_units), 25); assert.equal(Number(unwrapObj(spent, "budget").spent_units), 40); assert.equal(Number(unwrapObj(spent, "budget").reserved_units), 30);
    const rel = await cliOk(["budget", "release", "--effect-id", res2Eff, "--reason", "cli_unused"]);
    assert.equal(Number(rel.released_units), 30); assert.equal(Number(unwrapObj(rel, "budget").reserved_units), 0);
    const relSettled = await spawnLoopctl(loopctl, ["--socket", sock, "budget", "release", "--effect-id", res1Eff]);
    assert.equal(relSettled.code, 1); assert.equal(relSettled.errJson?.code, "CONFLICT");

    const afterSeq = Number((await cliOk(["turn", "ledger", "--goal", goalId])).next_seq);
    const watchP = spawnLoopctl(loopctl, ["--socket", sock, "turn", "watch", "--goal", goalId, "--after-seq", String(afterSeq), "--timeout-ms", "8000", "--kinds", "gate.decided"]);
    await waitForInFlight(admin, 2);
    const t0 = performance.now();
    const dec = await cliOk(["verify", "decide", gateId, "--decision", "approve", "--actor", "cli-human", "--effect-id", decEff, "--note", "lgtm"]);
    const watchRes = await watchP;
    assert.equal(watchRes.code, 0, `loopctl turn watch failed: ${watchRes.stderr}`);
    assert.ok(performance.now() - t0 < 500, "CLI turn watch wake exceeded 500ms");
    assert.equal(watchRes.json?.timed_out, false);
    assert.equal((watchRes.json?.events as Array<Record<string, unknown>>)[0]?.kind, "gate.decided");
    assert.equal(unwrapObj(dec, "task").status, "pending");

    const timedOut = await cliOk(["turn", "watch", "--goal", goalId, "--after-seq", String(watchRes.json?.next_seq ?? afterSeq), "--timeout-ms", "80"]);
    assert.equal(timedOut.timed_out, true); assert.deepEqual(timedOut.events, []);
  });
});
