import assert from "node:assert/strict";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { createHash } from "node:crypto";
import { existsSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { fileURLToPath } from "node:url";

import { createDstRng, deriveSeed, failCounterexample, resolveDstSeed, unwrapObj, type DstRng } from "./rng.ts";

const REPO_ROOT = fileURLToPath(new URL("../..", import.meta.url));
const ARTIFACT_URI_RE = /^artifact:\/\/sha256\/([0-9a-f]{64})(?:\/([A-Za-z0-9._-]+))?$/;
const LEASE_TOKEN_RE = /^loopd_lease_[0-9a-f]+$/;
const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));
const shortTmpDir = (p: string): string => mkdtempSync(path.join(os.tmpdir().length <= 64 ? os.tmpdir() : "/tmp", p));
const sha256Hex = (data: string | Buffer): string => createHash("sha256").update(data).digest("hex");
const parseJsonObj = (s: string): Record<string, unknown> | null => {
  try {
    const v = JSON.parse(s) as unknown;
    return v && typeof v === "object" && !Array.isArray(v) ? (v as Record<string, unknown>) : null;
  } catch {
    return null;
  }
};

interface RpcResp {
  id: string | null;
  ok: boolean;
  result?: Record<string, unknown>;
  error?: { code: string; message: string; details?: Record<string, unknown> };
}
interface DaemonHandle {
  child: ChildProcess;
  pid: number;
  exitPromise: Promise<{ code: number | null; signal: NodeJS.Signals | null }>;
}
interface ProcRun {
  code: number;
  stdout: string;
  stderr: string;
  json: Record<string, unknown> | null;
  finishedAtMs: number;
}
interface BoardMsg {
  seq: number;
  channel: string;
  sender: string;
  mentions: string[];
  kind: string;
  artifacts: string[];
  visibility: string;
  body: string;
  created_at_ms: number;
}
interface RosterEntry {
  agent_id: string;
  state: string;
  parked_since_seq: number | null;
  last_read_seq: number;
}
interface RunawaySignal {
  triggered: boolean;
  kind?: string;
  streak?: number;
}

class UdsRpcClient {
  private readonly socket: net.Socket;
  private buf = "";
  private nextId = 1;
  private readonly pending = new Map<string, { resolve: (r: RpcResp) => void; reject: (e: Error) => void }>();
  private closed = false;

  private constructor(socket: net.Socket) {
    this.socket = socket;
    socket.setEncoding("utf8");
    socket.on("data", (chunk: string) => {
      this.buf += chunk;
      for (let nl = this.buf.indexOf("\n"); nl !== -1; nl = this.buf.indexOf("\n")) {
        const line = this.buf.slice(0, nl).trim();
        this.buf = this.buf.slice(nl + 1);
        if (!line) continue;
        const msg = JSON.parse(line) as RpcResp;
        const entry = msg.id ? this.pending.get(msg.id) : undefined;
        if (msg.id && entry) {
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
    socket.on("error", failAll).on("close", () => failAll(new Error("UDS socket closed")));
  }

  static connect(socketPath: string): Promise<UdsRpcClient> {
    return new Promise((resolve, reject) => {
      const sock = net.createConnection(socketPath);
      const onErr = (err: Error): void => { sock.destroy(); reject(err); };
      sock.once("error", onErr).once("connect", () => { sock.off("error", onErr); resolve(new UdsRpcClient(sock)); });
    });
  }

  call(method: string, params: Record<string, unknown> = {}, timeoutMs = 8000): Promise<RpcResp> {
    if (this.closed) return Promise.reject(new Error("UDS client closed"));
    const id = `r-${this.nextId++}`;
    return new Promise((resolve, reject) => {
      const t = setTimeout(() => {
        this.pending.delete(id);
        reject(new Error(`RPC timeout (${timeoutMs}ms): ${method}`));
      }, timeoutMs);
      this.pending.set(id, {
        resolve: (r) => { clearTimeout(t); resolve(r); },
        reject: (e) => { clearTimeout(t); reject(e); },
      });
      this.socket.write(`${JSON.stringify({ id, method, params })}\n`);
    });
  }

  async callOk(method: string, params: Record<string, unknown> = {}, timeoutMs = 8000): Promise<Record<string, unknown>> {
    const res = await this.call(method, params, timeoutMs);
    if (!res.ok) throw new Error(`RPC ${method} failed: ${JSON.stringify(res.error)}`);
    return res.result ?? {};
  }

  async callErr(method: string, params: Record<string, unknown> = {}, expectedCode?: string, timeoutMs = 8000) {
    const res = await this.call(method, params, timeoutMs);
    assert.equal(res.ok, false, `expected RPC ${method} to fail (${expectedCode ?? "any"}), got ${JSON.stringify(res.result)}`);
    assert.ok(res.error, `missing error on failed RPC ${method}`);
    if (expectedCode) assert.equal(res.error.code, expectedCode, `RPC ${method} error mismatch: ${JSON.stringify(res.error)}`);
    return res.error;
  }

  close(): void {
    this.closed = true;
    this.socket.destroy();
  }
}

async function spawnDaemon(socketPath: string, dbPath: string, extraArgs: string[] = []): Promise<DaemonHandle> {
  const entry = fileURLToPath(new URL("../../loopd/dist/server/daemon.js", import.meta.url));
  assert.ok(existsSync(entry), `compiled loopd daemon missing at ${entry}`);
  const child = spawn(
    process.execPath,
    [entry, "--socket", socketPath, "--db", dbPath, "--flush-ms", "1", "--max-batch", "32", "--no-pid-file", ...extraArgs],
    { stdio: ["ignore", "pipe", "pipe"], env: { ...process.env } },
  );
  const stderr: string[] = [];
  child.stderr?.setEncoding("utf8");
  child.stderr?.on("data", (c: string) => stderr.push(c));
  const exitPromise = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((r) =>
    child.once("exit", (code, signal) => r({ code, signal })),
  );
  for (const deadline = Date.now() + 8000; Date.now() < deadline; ) {
    if (child.exitCode !== null || child.signalCode !== null) {
      throw new Error(`loopd exited prematurely: ${stderr.join("")}`);
    }
    try {
      const c = await UdsRpcClient.connect(socketPath);
      try {
        const h = await c.callOk("system.health");
        if (h.status === "ok" && Number(h.pid) === child.pid) {
          assert.ok(Number(h.schema_version) >= 4, `expected schema_version >= 4, got ${JSON.stringify(h)}`);
          return { child, pid: child.pid!, exitPromise };
        }
      } finally {
        c.close();
      }
    } catch {
      await sleep(20);
    }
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
  if (daemon.child.exitCode === null && daemon.child.signalCode === null) {
    try { process.kill(daemon.pid, "SIGKILL"); } catch {}
    await daemon.exitPromise;
  }
}

function resolveGoBin(tmpDir: string, name: string, subdir: string): string {
  const prebuilt = path.join(REPO_ROOT, "bin", name);
  if (existsSync(prebuilt)) return prebuilt;
  const built = path.join(tmpDir, name);
  execFileSync("go", ["build", "-trimpath", "-o", built, "."], { cwd: path.join(REPO_ROOT, subdir), stdio: "pipe" });
  return built;
}

function spawnProc(bin: string, args: string[], timeoutMs = 15_000): Promise<ProcRun> {
  return new Promise((resolve) => {
    const child = spawn(bin, args, { stdio: ["ignore", "pipe", "pipe"] });
    let stdout = "", stderr = "", done = false;
    const finish = (code: number): void => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      resolve({ code, stdout, stderr, json: parseJsonObj(stdout), finishedAtMs: Date.now() });
    };
    const timer = setTimeout(() => { try { child.kill("SIGKILL"); } catch {} finish(2); }, timeoutMs);
    child.stdout?.setEncoding("utf8");
    child.stdout?.on("data", (c: string) => { stdout += c; });
    child.stderr?.setEncoding("utf8");
    child.stderr?.on("data", (c: string) => { stderr += c; });
    child.once("close", (code) => finish(code ?? 2));
  });
}

async function waitUntil(pred: () => Promise<boolean>, desc: string, timeoutMs = 6000): Promise<void> {
  for (const deadline = Date.now() + timeoutMs; Date.now() < deadline; ) {
    if (await pred()) { await sleep(15); return; }
    await sleep(20);
  }
  throw new Error(`timed out waiting for ${desc}`);
}

const withRoDb = <T>(dbPath: string, fn: (db: DatabaseSync) => T): T => {
  const db = new DatabaseSync(dbPath, { readOnly: true });
  try { return fn(db); } finally { db.close(); }
};

function findFilesRecursive(dir: string, filename: string): string[] {
  const out: string[] = [];
  if (!existsSync(dir)) return out;
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) out.push(...findFilesRecursive(full, filename));
    else if (entry.isFile() && entry.name === filename) out.push(full);
  }
  return out;
}

interface DstEnv {
  rng: DstRng;
  tmpDir: string;
  sock: string;
  dbPath: string;
  history: unknown[];
  getDaemon(): DaemonHandle;
  connect(): Promise<UdsRpcClient>;
}

async function withLiveDaemon(
  suite: string,
  prefix: string,
  extraArgs: string[],
  fn: (env: DstEnv) => Promise<void>,
): Promise<void> {
  const baseSeed = resolveDstSeed();
  const rng = createDstRng(deriveSeed(baseSeed, suite));
  const tmpDir = shortTmpDir(prefix);
  const sock = path.join(tmpDir, "d.sock");
  const dbPath = path.join(tmpDir, "loopd.sqlite");
  const history: unknown[] = [];
  const clients: UdsRpcClient[] = [];
  let daemon: DaemonHandle | null = null;
  try {
    daemon = await spawnDaemon(sock, dbPath, extraArgs);
    await fn({
      rng,
      tmpDir,
      sock,
      dbPath,
      history,
      getDaemon: () => daemon!,
      connect: async () => {
        const c = await UdsRpcClient.connect(sock);
        clients.push(c);
        return c;
      },
    });
  } catch (cause) {
    failCounterexample({ suite, seed: baseSeed, trace: 1, totalTraces: 1, traceSeed: baseSeed, history, cause });
  } finally {
    while (clients.length > 0) clients.pop()?.close();
    await stopDaemon(sock, daemon);
    rmSync(tmpDir, { recursive: true, force: true });
  }
}

// 1. Built-in --sweep-interval-ms automatic lease reclamation after real worker SIGKILL
test("DST v0.4 #1: built-in --sweep-interval-ms 150 reclaims expired lease after real worker SIGKILL", async () => {
  await withLiveDaemon("v04_builtin_sweep_sigkill", "ldst-v4-swp-", ["--sweep-interval-ms", "150"], async ({ rng, sock, history, getDaemon, connect }) => {
    const admin = await connect();
    const sfx = rng.nextU32().toString(16);
    const goalId = `g-swp-${sfx}`;
    const taskId = `t-swp-${sfx}`;

    const health = await admin.callOk("system.health");
    assert.ok(Number(health.schema_version) >= 4);
    assert.equal(Number(health.sweep_interval_ms), 150);

    await admin.callOk("goal.create", { id: goalId, title: "Auto-sweep SIGKILL worker", status: "active" });
    await admin.callOk("task.add", { id: taskId, goal_id: goalId, title: "Orphaned worker task", max_attempts: 3 });

    // Spawn a real OS worker process that leases, claims, begins a turn, and then gets SIGKILLed.
    const workerCode = `
      const net = require("node:net");
      const [sock, goalId, taskId, owner, ttlRaw] = process.argv.slice(1);
      const ttl = Number(ttlRaw);
      const s = net.createConnection(sock);
      s.setEncoding("utf8");
      let buf = "", id = 1;
      const pending = new Map();
      s.on("data", (c) => {
        buf += c;
        for (let nl = buf.indexOf("\\n"); nl !== -1; nl = buf.indexOf("\\n")) {
          const line = buf.slice(0, nl).trim();
          buf = buf.slice(nl + 1);
          if (!line) continue;
          const m = JSON.parse(line);
          const p = pending.get(m.id);
          if (p) { pending.delete(m.id); p(m); }
        }
      });
      const rpc = (method, params) => new Promise((res) => {
        const rid = "w-" + (id++);
        pending.set(rid, res);
        s.write(JSON.stringify({ id: rid, method, params }) + "\\n");
      });
      s.once("connect", async () => {
        const l = await rpc("lease.acquire", { resource_key: "task:" + taskId, owner, ttl_ms: ttl });
        const tok = l.result.lease.fencing_token;
        await rpc("task.claim", { id: taskId, owner, fencing_token: tok });
        const t = await rpc("turn.begin", { goal_id: goalId, task_id: taskId, agent_id: owner });
        process.stdout.write(JSON.stringify({ fencing_token: tok, turn_id: t.result.turn.id }) + "\\n");
        setInterval(() => {}, 1000);
      });
    `;
    const worker = spawn(process.execPath, ["-e", workerCode, sock, goalId, taskId, "worker-doomed", "350"], {
      stdio: ["ignore", "pipe", "pipe"],
    });
    const workerExit = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((r) =>
      worker.once("exit", (code, signal) => r({ code, signal })),
    );
    let workerInfo: { fencing_token: number; turn_id: string };
    try {
      workerInfo = await new Promise((resolve, reject) => {
        let out = "";
        let err = "";
        const timer = setTimeout(() => reject(new Error(`worker init timeout: ${err}`)), 5000);
        worker.stderr?.setEncoding("utf8");
        worker.stderr?.on("data", (c: string) => { err += c; });
        worker.stdout?.setEncoding("utf8");
        worker.stdout?.on("data", (c: string) => {
          out += c;
          const nl = out.indexOf("\n");
          if (nl !== -1) {
            clearTimeout(timer);
            resolve(JSON.parse(out.slice(0, nl)) as { fencing_token: number; turn_id: string });
          }
        });
      });

      assert.equal(unwrapObj(await admin.callOk("task.get", { id: taskId }), "task").status, "claimed");

      // Send REAL OS SIGKILL to worker; make ZERO manual lease.sweep_expired calls!
      process.kill(worker.pid!, "SIGKILL");
      const exited = await workerExit;
      assert.equal(exited.signal, "SIGKILL");
      history.push({ step: "worker_sigkilled", pid: worker.pid, workerInfo });

      await waitUntil(async () => {
        const t = unwrapObj(await admin.callOk("task.get", { id: taskId }), "task");
        return t.status === "pending" && t.owner === null;
      }, "daemon built-in --sweep-interval-ms to auto-reclaim task", 4000);

      const reclaimedTask = unwrapObj(await admin.callOk("task.get", { id: taskId }), "task");
      assert.equal(reclaimedTask.status, "pending");
      assert.equal(reclaimedTask.owner, null);
      assert.equal(reclaimedTask.lease_fencing_token, null);
      assert.equal(Number(reclaimedTask.attempt_count), 1);

      const rec = await admin.callOk("turn.recover", { goal_id: goalId });
      assert.equal((rec.unsettled_turns as unknown[]).length, 0, "orphaned turn must be settled by auto-sweep");

      const ledger = (await admin.callOk("turn.ledger", { goal_id: goalId })).events as Array<{ kind: string; turn_id: string | null }>;
      assert.ok(ledger.some((e) => e.kind === "turn.orphaned" && e.turn_id === workerInfo.turn_id), "missing turn.orphaned event");
      assert.ok(ledger.some((e) => e.kind === "task.reclaimed"), "missing task.reclaimed event");

      // Next lease acquire must advance fencing_token strictly monotonically.
      const nextLease = unwrapObj(await admin.callOk("lease.acquire", { resource_key: `task:${taskId}`, owner: "worker-rescue", ttl_ms: 5000 }), "lease");
      assert.equal(Number(nextLease.fencing_token), workerInfo.fencing_token + 1);

      // Clean shutdown must clear the sweep timer and exit promptly (< 1000ms).
      const tShut = performance.now();
      await admin.callOk("system.shutdown");
      const dExit = await getDaemon().exitPromise;
      const shutMs = performance.now() - tShut;
      history.push({ step: "sweep_daemon_shutdown", shutMs: Number(shutMs.toFixed(1)), dExit });
      assert.equal(dExit.code, 0);
      assert.equal(dExit.signal, null);
      assert.ok(shutMs < 1000, `daemon shutdown with active sweep timer took ${shutMs.toFixed(1)}ms >= 1000ms`);
    } finally {
      if (worker.exitCode === null && worker.signalCode === null) {
        try { process.kill(worker.pid!, "SIGKILL"); } catch {}
        await workerExit;
      }
    }
  });
});

// 2. Role/Tag Routing + Multi-Worker loop-runner --workers 3 + Durable Branches & Artifact Bundles
test("DST v0.4 #2: role/tag routing + loop-runner --workers 3 durable loopd-work/* branches & artifact://sha256 bundles", async () => {
  await withLiveDaemon("v04_role_routing_workers3", "ldst-v4-wrk-", ["--sweep-interval-ms", "0"], async ({ rng, tmpDir, sock, history, connect }) => {
    const runnerBin = resolveGoBin(tmpDir, "loop-runner", path.join("cmd", "loop-runner"));
    const admin = await connect();
    const sfx = rng.nextU32().toString(16);
    const goalId = `g-wrk-${sfx}`;
    const workRepo = path.join(tmpDir, "workrepo");
    const artifactDir = path.join(tmpDir, "artifacts");

    // Initialize clean local git repository for worktree preservation verification.
    execFileSync("git", ["init", "-q", workRepo]);
    execFileSync("git", ["-C", workRepo, "config", "user.name", "dst-test"]);
    execFileSync("git", ["-C", workRepo, "config", "user.email", "dst@loopd.local"]);
    execFileSync("git", ["-C", workRepo, "config", "commit.gpgsign", "false"]);
    writeFileSync(path.join(workRepo, "README.txt"), "baseline\n");
    execFileSync("git", ["-C", workRepo, "add", "README.txt"]);
    execFileSync("git", ["-C", workRepo, "commit", "-q", "-m", "initial baseline"]);
    const baseSha = execFileSync("git", ["-C", workRepo, "rev-parse", "HEAD"], { encoding: "utf8" }).trim();

    await admin.callOk("goal.create", { id: goalId, title: "Multi-worker v0.4 routing", status: "active" });
    const builderTaskIds = [`t-b1-${sfx}`, `t-b2-${sfx}`, `t-b3-${sfx}`];
    const reviewerTaskId = `t-rev-${sfx}`;
    for (const id of builderTaskIds) {
      await admin.callOk("task.add", { id, goal_id: goalId, title: `Build ${id}`, role: "builder", tags: ["backend", "v04"] });
    }
    await admin.callOk("task.add", { id: reviewerTaskId, goal_id: goalId, title: "Independent review", role: "reviewer", tags: ["audit"] });

    // Kernel role/tag filtering & mismatch enforcement.
    const builderList = (await admin.callOk("task.list", { goal_id: goalId, ready_only: true, role: "builder", tag: "backend" })).tasks as Array<{ id: string }>;
    assert.deepEqual(builderList.map((t) => t.id).sort(), [...builderTaskIds].sort());
    const revList = (await admin.callOk("task.list", { goal_id: goalId, ready_only: true, role: "reviewer", tag: "audit" })).tasks as Array<{ id: string }>;
    assert.deepEqual(revList.map((t) => t.id), [reviewerTaskId]);
    await admin.callErr("task.claim", { id: reviewerTaskId, owner: "impostor-builder", role: "builder" }, "CONFLICT");

    // Board artifact URI validation rejects malformed artifact:// URIs fail-closed.
    await admin.callErr("board.post", { goal_id: goalId, sender: "coord", body: "bad artifact", artifacts: ["artifact://sha256/not64hex"] }, "INVALID_ARGUMENT");

    // Spawn compiled Go loop-runner with --workers 3, role/tag filter, durable branch preservation, and artifact dir.
    const runnerProc = spawn(
      runnerBin,
      [
        "--socket", sock, "--goal", goalId, "--owner", "pool", "--workers", "3",
        "--role-filter", "builder", "--tag-filter", "backend",
        "--repo", workRepo, "--artifact-dir", artifactDir,
        "--board", "--channel", "main", "--watch-timeout-ms", "500",
        "--adapter", "cmd",
        "--cmd-template", `printf 'edit-%s\\n' "$LOOP_TASK_ID" > "work_\${LOOP_TASK_ID}.txt" && printf 'built %s\\n' "$LOOP_TASK_ID"`,
      ],
      { stdio: ["ignore", "pipe", "pipe"] },
    );
    let runnerStderr = "";
    runnerProc.stderr?.setEncoding("utf8");
    runnerProc.stderr?.on("data", (c: string) => { runnerStderr += c; });
    const runnerExit = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((r) =>
      runnerProc.once("exit", (code, signal) => r({ code, signal })),
    );

    try {
      await waitUntil(async () => {
        const tasks = (await admin.callOk("task.list", { goal_id: goalId })).tasks as Array<{ id: string; status: string }>;
        if (!builderTaskIds.every((id) => tasks.find((t) => t.id === id)?.status === "completed")) return false;
        const msgs = (await admin.callOk("board.read", { goal_id: goalId, channel: "main", kinds: ["done"], limit: 50 })).messages as BoardMsg[];
        return msgs.filter((m) => m.sender.startsWith("pool")).length >= 3;
      }, `all 3 builder tasks completed & posted done (runner stderr: ${runnerStderr.slice(-300)})`, 15_000);

      // Reviewer task must remain untouched by builder pool!
      const revTask = unwrapObj(await admin.callOk("task.get", { id: reviewerTaskId }), "task");
      assert.equal(revTask.status, "pending", "builder pool must never claim reviewer task");

      runnerProc.kill("SIGTERM");
      await Promise.race([runnerExit, sleep(5000)]);
      assert.ok(runnerProc.exitCode !== null || runnerProc.signalCode !== null, "loop-runner --workers 3 failed to drain on SIGTERM");
    } finally {
      if (runnerProc.exitCode === null && runnerProc.signalCode === null) {
        try { runnerProc.kill("SIGKILL"); } catch {}
        await runnerExit;
      }
    }

    // Verify private refs/loopd/recovery/* preserve every worker edit (and ZERO shared loopd-work/* branches mutated!).
    const sharedRefs = execFileSync("git", ["-C", workRepo, "for-each-ref", "--format=%(refname)", "refs/heads/loopd-work/"], { encoding: "utf8" }).trim();
    assert.equal(sharedRefs, "", `v0.5 runner must never create shared refs/heads/loopd-work/*: ${sharedRefs}`);
    const recoveryRefs = execFileSync("git", ["-C", workRepo, "for-each-ref", "--format=%(refname) %(objectname)", "refs/loopd/recovery/"], { encoding: "utf8" })
      .trim()
      .split("\n")
      .filter(Boolean);
    assert.equal(recoveryRefs.length, 3, `expected 3 private recovery refs, got ${JSON.stringify(recoveryRefs)}`);

    const taskShas = new Map<string, string>();
    for (const id of builderTaskIds) {
      const taskRec = unwrapObj(await admin.callOk("task.get", { id }), "task");
      const ledgerEvs = (await admin.callOk("turn.ledger", { goal_id: goalId, kind: "task.completed", limit: 50 })).events as Array<{ payload?: { task_id?: string; result?: { subject_sha?: string; artifact_refs?: string[] } } }>;
      const compEv = ledgerEvs.find((e) => e.payload?.task_id === id);
      const subjectSha = String(compEv?.payload?.result?.subject_sha ?? "");
      assert.match(subjectSha, /^[0-9a-f]{40,64}$/, `missing subject_sha for task ${id} (task=${JSON.stringify(taskRec)})`);
      assert.notEqual(subjectSha, baseSha, `task ${id} did not advance past baseSha`);
      const content = execFileSync("git", ["-C", workRepo, "show", `${subjectSha}:work_${id}.txt`], { encoding: "utf8" }).trim();
      assert.equal(content, `edit-${id}`, `lost or corrupted edit at ${subjectSha}`);
      taskShas.set(id, subjectSha);

      const artRefs = compEv?.payload?.result?.artifact_refs ?? [];
      assert.equal(artRefs.length, 1, `expected 1 canonical artifact URI for ${id}, got ${JSON.stringify(artRefs)}`);
      const m = /^artifact:\/\/sha256\/([0-9a-f]{64})$/.exec(artRefs[0]!);
      assert.ok(m, `expected canonical artifact://sha256/<64hex>, got ${artRefs[0]}`);
      const digest = m[1]!;
      const bundleDir = path.join(artifactDir, "sha256", digest);
      const manifestRaw = readFileSync(path.join(bundleDir, "manifest.json"));
      const diffRaw = readFileSync(path.join(bundleDir, "diff.patch"));
      assert.equal(sha256Hex(manifestRaw), digest, `manifest.json SHA-256 mismatch for ${id}`);
      const manifest = JSON.parse(manifestRaw.toString("utf8")) as Record<string, unknown>;
      assert.equal(manifest.candidate_sha, subjectSha);
      assert.equal(manifest.diff_sha256, sha256Hex(diffRaw));
      assert.equal(manifest.diff_bytes, diffRaw.byteLength);
      assert.ok(diffRaw.toString("utf8").includes(`edit-${id}`), `diff.patch missing edit-${id}`);
    }
    history.push({ step: "bundles_checked", tasks: taskShas.size, recoveryRefs: recoveryRefs.length });
  });
});

// 3. Anti-Self-Review (SELF_REVIEW_FORBIDDEN) + verify.list_results + Stale expected_subject_sha (GATE_FAILED)
test("DST v0.4 #3: anti-self-review SELF_REVIEW_FORBIDDEN + verify.list_results + stale expected_subject_sha GATE_FAILED", async () => {
  await withLiveDaemon("v04_verify_anti_self_review", "ldst-v4-ver-", ["--sweep-interval-ms", "0"], async ({ rng, history, connect }) => {
    const c = await connect();
    const sfx = rng.nextU32().toString(16);
    const goalId = `g-ver-${sfx}`;
    const taskId = `t-ver-${sfx}`;
    const autoGateId = `gate-auto-${sfx}`;
    const humanGateId = `gate-human-${sfx}`;
    const shaV1 = "a".repeat(40);
    const shaV2 = "b".repeat(40);
    const artUri = `artifact://sha256/${"1".repeat(64)}/manifest.json`;

    await c.callOk("goal.create", { id: goalId, title: "Anti-self-review & SHA freshness", status: "active" });
    await c.callOk("task.add", { id: taskId, goal_id: goalId, title: "Builder authored change", role: "builder" });
    const lease = unwrapObj(await c.callOk("lease.acquire", { resource_key: `task:${taskId}`, owner: "builder-alice", ttl_ms: 10_000 }), "lease");
    const tok = Number(lease.fencing_token);
    await c.callOk("task.claim", { id: taskId, owner: "builder-alice", fencing_token: tok, role: "builder" });
    const turn = unwrapObj(await c.callOk("turn.begin", { goal_id: goalId, task_id: taskId, agent_id: "builder-alice" }), "turn");
    await c.callOk("turn.settle", { turn_id: turn.id, effect_id: `eff-settle-${sfx}`, status: "completed", fencing_token: tok });
    await c.callOk("task.complete", { id: taskId, owner: "builder-alice", fencing_token: tok });

    await c.callOk("verify.register_gate", {
      id: autoGateId, goal_id: goalId, name: "independent-ci", kind: "automated",
      task_id: taskId, required: true, require_independent_reviewer: true,
    });
    await c.callOk("verify.register_gate", {
      id: humanGateId, goal_id: goalId, name: "human-signoff", kind: "human",
      task_id: taskId, required: true,
    });

    // Self-review & missing actor rejected fail-closed with GATE_FAILED / SELF_REVIEW_FORBIDDEN.
    const noActorErr = await c.callErr("verify.record_result", { gate_id: autoGateId, passed: true, subject_sha: shaV1 }, "GATE_FAILED");
    assert.match(noActorErr.message, /SELF_REVIEW_FORBIDDEN/);
    const selfAutoErr = await c.callErr("verify.record_result", { gate_id: autoGateId, passed: true, actor: "builder-alice", subject_sha: shaV1 }, "GATE_FAILED");
    assert.match(selfAutoErr.message, /SELF_REVIEW_FORBIDDEN/);
    const selfHumanErr = await c.callErr("verify.decide_human", {
      gate_id: humanGateId, decision: "approve", actor: "builder-alice", effect_id: `eff-self-h-${sfx}`, subject_sha: shaV1,
    }, "GATE_FAILED");
    assert.match(selfHumanErr.message, /SELF_REVIEW_FORBIDDEN/);

    // Malformed artifact_refs rejected with INVALID_ARGUMENT.
    await c.callErr("verify.record_result", {
      gate_id: autoGateId, passed: true, actor: "reviewer-bob", subject_sha: shaV1, artifact_refs: ["artifact://sha256/short"],
    }, "INVALID_ARGUMENT");

    // Independent reviewer records results bound to shaV1.
    await c.callOk("verify.record_result", {
      gate_id: autoGateId, passed: true, actor: "reviewer-bob", subject_sha: shaV1,
      artifact_refs: [artUri], evidence: { checks: "pass-v1" },
    });
    await c.callOk("verify.decide_human", {
      gate_id: humanGateId, decision: "approve", actor: "reviewer-bob",
      effect_id: `eff-bob-h1-${sfx}`, subject_sha: shaV1, note: "LGTM v1",
    });

    // verify.evaluate passes for shaV1, marks stale & rejects GATE_FAILED for shaV2!
    const evalV1 = await c.callOk("verify.evaluate", { goal_id: goalId, expected_subject_sha: shaV1, strict: true });
    assert.equal(evalV1.passed, true);

    const evalStale = await c.callOk("verify.evaluate", { goal_id: goalId, expected_subject_sha: shaV2, strict: false });
    assert.equal(evalStale.passed, false);
    const staleGates = evalStale.gates as Array<{ gate_id: string; stale?: boolean }>;
    assert.ok(staleGates.every((g) => g.stale === true), `expected stale:true on all gates, got ${JSON.stringify(staleGates)}`);
    await c.callErr("verify.evaluate", { goal_id: goalId, expected_subject_sha: shaV2, strict: true }, "GATE_FAILED");

    // Re-verify on shaV2 -> strict evaluation now passes.
    await c.callOk("verify.record_result", {
      gate_id: autoGateId, passed: true, actor: "reviewer-bob", subject_sha: shaV2,
      artifact_refs: [artUri], evidence: { checks: "pass-v2" },
    });
    await c.callOk("verify.decide_human", {
      gate_id: humanGateId, decision: "approve", actor: "reviewer-bob",
      effect_id: `eff-bob-h2-${sfx}`, subject_sha: shaV2, note: "LGTM v2",
    });
    const evalV2 = await c.callOk("verify.evaluate", { goal_id: goalId, expected_subject_sha: shaV2, strict: true });
    assert.equal(evalV2.passed, true);

    // verify.list_results returns append-only history newest-first with full metadata.
    const autoHist = (await c.callOk("verify.list_results", { goal_id: goalId, gate_id: autoGateId })).results as Array<Record<string, unknown>>;
    history.push({ step: "list_results", autoCount: autoHist.length });
    assert.equal(autoHist.length, 2);
    assert.equal(autoHist[0]!.subject_sha, shaV2);
    assert.equal(autoHist[1]!.subject_sha, shaV1);
    assert.equal(autoHist[0]!.actor, "reviewer-bob");
    assert.deepEqual(autoHist[0]!.artifact_refs, [artUri]);
    assert.equal(autoHist[0]!.passed, true);
    assert.ok(Number(autoHist[0]!.created_at_ms) >= Number(autoHist[1]!.created_at_ms));

    const taskHist = (await c.callOk("verify.list_results", { goal_id: goalId, task_id: taskId, limit: 2 })).results as Array<Record<string, unknown>>;
    assert.equal(taskHist.length, 2);
  });
});

// 4. Board Server-Side visibility_filter: "human" Hiding agent_only / quiet_for_people
test("DST v0.4 #4: board server-side visibility_filter='human' hides agent_only/quiet_for_people and never wakes human watchers", async () => {
  await withLiveDaemon("v04_board_visibility_human", "ldst-v4-vis-", ["--sweep-interval-ms", "0"], async ({ rng, history, connect }) => {
    const [admin, humanC, agentC] = await Promise.all([connect(), connect(), connect()]);
    const sfx = rng.nextU32().toString(16);
    const goalId = `g-vis-${sfx}`;

    await admin.callOk("goal.create", { id: goalId, title: "Server-side visibility filter", status: "active" });
    await admin.callOk("board.register", { goal_id: goalId, agent_id: "human-op", role: "human", channels: ["main"], mentions_only: false });
    await admin.callOk("board.register", { goal_id: goalId, agent_id: "agent-1", role: "worker", channels: ["main"], mentions_only: false });

    let humanWoke = false;
    const humanWatch = humanC
      .callOk("board.watch", {
        goal_id: goalId, agent_id: "human-op", channels: ["main"], after_seq: 0,
        mentions_only: false, visibility_filter: "human", timeout_ms: 15_000,
      }, 18_000)
      .then((res) => { humanWoke = true; return res; });
    const agentWatch = agentC.callOk("board.watch", {
      goal_id: goalId, agent_id: "agent-1", channels: ["main"], after_seq: 0,
      mentions_only: false, visibility_filter: "all", timeout_ms: 15_000,
    }, 18_000);

    await waitUntil(async () => {
      const roster = (await admin.callOk("board.snapshot", { goal_id: goalId, include_messages: false })).roster as RosterEntry[];
      return roster.find((r) => r.agent_id === "human-op")?.state === "waiting" &&
        roster.find((r) => r.agent_id === "agent-1")?.state === "waiting";
    }, "human-op and agent-1 parked on board.watch");

    // Post agent_only and quiet_for_people even WITH @human-op & @all mentions -> human watcher MUST NOT wake!
    const mAgent = unwrapObj(await admin.callOk("board.post", {
      goal_id: goalId, sender: "worker-x", channel: "main", mentions: ["@human-op", "@all"],
      visibility: "agent_only", body: "internal agent scratch",
    }), "message");
    const agentRes = await agentWatch;
    assert.equal(agentRes.timed_out, false);
    assert.ok((agentRes.messages as BoardMsg[]).some((m) => m.seq === Number(mAgent.seq)));

    const mQuiet = unwrapObj(await admin.callOk("board.post", {
      goal_id: goalId, sender: "worker-x", channel: "main", mentions: ["@human-op", "@all"],
      visibility: "quiet_for_people", body: "routine heartbeat",
    }), "message");
    await sleep(160);
    assert.equal(humanWoke, false, "visibility_filter='human' watcher spuriously woke on agent_only/quiet_for_people");

    // Public post wakes human watcher immediately (< 500ms) and delivers ONLY the public message.
    const tPub = performance.now();
    const mPub = unwrapObj(await admin.callOk("board.post", {
      goal_id: goalId, sender: "worker-x", channel: "main", mentions: ["@human-op"],
      visibility: "public", body: "ready for human review",
    }), "message");
    const humanRes = await humanWatch;
    const wakeMs = performance.now() - tPub;
    history.push({ step: "human_public_wake", wakeMs: Number(wakeMs.toFixed(1)), pubSeq: mPub.seq });
    assert.equal(humanRes.timed_out, false);
    assert.ok(wakeMs < 500, `human watcher wake took ${wakeMs.toFixed(1)}ms >= 500ms`);
    const wokeMsgs = humanRes.messages as BoardMsg[];
    assert.deepEqual(wokeMsgs.map((m) => m.seq), [Number(mPub.seq)]);
    assert.equal(wokeMsgs[0]!.visibility, "public");

    // Server-side visibility_filter="human" on board.read and board.snapshot hides private posts.
    const humanRead = (await admin.callOk("board.read", { goal_id: goalId, visibility_filter: "human" })).messages as BoardMsg[];
    assert.deepEqual(humanRead.map((m) => m.seq), [Number(mPub.seq)]);
    const allRead = (await admin.callOk("board.read", { goal_id: goalId, visibility_filter: "all" })).messages as BoardMsg[];
    assert.deepEqual(allRead.map((m) => m.seq), [Number(mAgent.seq), Number(mQuiet.seq), Number(mPub.seq)]);

    const humanSnap = (await admin.callOk("board.snapshot", {
      goal_id: goalId, visibility_filter: "human", include_messages: true, since_seq: 0,
    })).unread_messages as BoardMsg[];
    assert.deepEqual(humanSnap.map((m) => m.seq), [Number(mPub.seq)]);
  });
});

// 5. 3-RPC auth.{status,lease,revoke} Monotonic Generation Fencing & Zero Plaintext Secret Echo
test("DST v0.4 #5: auth.{status,lease,revoke} monotonic generation fencing + zero plaintext secret storage/echo", async () => {
  await withLiveDaemon("v04_auth_lease_fencing", "ldst-v4-aut-", ["--sweep-interval-ms", "0"], async ({ rng, tmpDir, sock, dbPath, history, connect }) => {
    const loopctl = resolveGoBin(tmpDir, "loopctl", path.join("cmd", "loopctl"));
    const c = await connect();
    const principal = `svc-agent-${rng.nextU32().toString(16)}`;

    // Bounds validation on ttl_ms (<= 3,600,000) and min_validity_ms (<= 300,000).
    await c.callErr("auth.lease", { principal, ttl_ms: 3_600_001 }, "INVALID_ARGUMENT");
    await c.callErr("auth.lease", { principal, min_validity_ms: 300_001 }, "INVALID_ARGUMENT");

    // Mint CSPRNG opaque token.
    const lease1 = await c.callOk("auth.lease", { principal, scopes: ["repo:read", "verify:write"], ttl_ms: 120_000 });
    const token1 = String(lease1.lease_token ?? "");
    const gen1 = Number(lease1.generation);
    assert.match(token1, LEASE_TOKEN_RE, `unexpected lease_token format: ${token1}`);
    assert.ok(gen1 >= 1);
    assert.ok(Number(lease1.expires_at_ms) > Date.now());
    assert.deepEqual(lease1.scopes, ["repo:read", "verify:write"]);

    // auth.status NEVER echoes plaintext lease_token.
    const st1 = await c.callOk("auth.status", { principal });
    assert.equal(st1.status, "active");
    assert.equal(Number(st1.generation), gen1);
    assert.equal("lease_token" in st1, false, "auth.status must never return lease_token");
    assert.ok(!JSON.stringify(st1).includes(token1), "auth.status leaked plaintext token");

    // SQLite stores SHA-256 hash only; zero plaintext token anywhere in auth_leases or ledger_events.
    withRoDb(dbPath, (db) => {
      const row = db.prepare("SELECT status, generation, lease_token_sha256 FROM auth_leases WHERE principal = ?").get(principal) as {
        status: string; generation: number; lease_token_sha256: string | null;
      };
      assert.equal(row.status, "active");
      assert.equal(row.generation, gen1);
      assert.equal(row.lease_token_sha256, sha256Hex(token1));
      const leaked = db.prepare("SELECT COUNT(*) AS n FROM ledger_events WHERE payload_json LIKE ?").get(`%${token1}%`) as { n: number };
      assert.equal(leaked.n, 0, "plaintext auth lease_token leaked into ledger_events");
    });

    // Generation-fenced revoke: wrong generation -> CONFLICT; exact generation -> revokes & increments generation.
    await c.callErr("auth.revoke", { principal, generation: gen1 + 7 }, "CONFLICT");
    const rev = await c.callOk("auth.revoke", { principal, generation: gen1 });
    const gen2 = Number(rev.generation);
    assert.equal(rev.revoked, true);
    assert.ok(gen2 > gen1, `revoke must increment generation (${gen1} -> ${gen2})`);

    const stRev = await c.callOk("auth.status", { principal });
    assert.equal(stRev.status, "revoked");
    assert.equal(Number(stRev.generation), gen2);
    withRoDb(dbPath, (db) => {
      const row = db.prepare("SELECT lease_token_sha256 FROM auth_leases WHERE principal = ?").get(principal) as { lease_token_sha256: string | null };
      assert.equal(row.lease_token_sha256, null, "revoked lease must clear token hash");
    });
    // Stale generation revoke fails with CONFLICT.
    await c.callErr("auth.revoke", { principal, generation: gen1 }, "CONFLICT");

    // Re-lease mints distinct CSPRNG token with monotonic generation >= gen2.
    const lease2 = await c.callOk("auth.lease", { principal, scopes: ["repo:read"], ttl_ms: 60_000 });
    const token2 = String(lease2.lease_token ?? "");
    assert.match(token2, LEASE_TOKEN_RE);
    assert.notEqual(token2, token1);
    assert.ok(Number(lease2.generation) >= gen2);

    // End-to-end check via compiled Go bin/loopctl auth {lease,status,revoke}.
    const cliPrincipal = `cli-agent-${rng.nextU32().toString(16)}`;
    const ctlLease = await spawnProc(loopctl, ["--socket", sock, "auth", "lease", "--principal", cliPrincipal, "--scopes", "repo:read", "--ttl-ms", "60000"]);
    assert.equal(ctlLease.code, 0, `loopctl auth lease failed: ${ctlLease.stderr}`);
    const cliGen = Number(ctlLease.json?.generation);
    const cliTok = String(ctlLease.json?.lease_token ?? "");
    assert.match(cliTok, LEASE_TOKEN_RE);

    const ctlStatus = await spawnProc(loopctl, ["--socket", sock, "auth", "status", "--principal", cliPrincipal]);
    assert.equal(ctlStatus.code, 0, `loopctl auth status failed: ${ctlStatus.stderr}`);
    assert.equal(ctlStatus.json?.status, "active");
    assert.ok(!ctlStatus.stdout.includes(cliTok), "loopctl auth status leaked plaintext token");

    const ctlRevoke = await spawnProc(loopctl, ["--socket", sock, "auth", "revoke", "--principal", cliPrincipal, "--generation", String(cliGen)]);
    assert.equal(ctlRevoke.code, 0, `loopctl auth revoke failed: ${ctlRevoke.stderr}`);
    assert.equal(ctlRevoke.json?.revoked, true);
    history.push({ step: "auth_complete", gen1, gen2, cliGen });
  });
});

// 6. 6-Signal RunawayGuard Tripping max_no_progress_turns Circuit Breaker Cleanly
test("DST v0.4 #6: 6-signal RunawayGuard (abab_action_cycle, exact_action_repeat, polling_repeat, etc.) trips circuit breaker", async () => {
  await withLiveDaemon("v04_runaway_guard_breaker", "ldst-v4-run-", ["--sweep-interval-ms", "0"], async ({ rng, history, connect }) => {
    const c = await connect();
    const sfx = rng.nextU32().toString(16);
    const goalId = `g-run-${sfx}`;

    await c.callOk("goal.create", {
      id: goalId, title: "6-signal RunawayGuard breaker", status: "active",
      max_no_progress_turns: 3, circuit_breaker_action: "waiting_human",
    });

    // Turn 1: abab_action_cycle (A -> B -> A -> B) forces progress=false on settle -> streak 1/3.
    const t1 = String(unwrapObj(await c.callOk("turn.begin", { goal_id: goalId, agent_id: "bot-1" }), "turn").id);
    let sig1: RunawaySignal = { triggered: false };
    for (const action_key of ["edit_a", "edit_b", "edit_a", "edit_b"]) {
      const ev = await c.callOk("turn.record_event", {
        turn_id: t1, kind: "tool.call", progress_probe: { action_key, state_changed: false },
      });
      sig1 = (ev.runaway_signal as RunawaySignal) ?? { triggered: false };
    }
    assert.equal(sig1.triggered, true, `expected abab_action_cycle trigger, got ${JSON.stringify(sig1)}`);
    assert.equal(sig1.kind, "abab_action_cycle");
    const s1 = await c.callOk("turn.settle", { turn_id: t1, effect_id: `eff-r1-${sfx}`, status: "completed" });
    assert.equal(unwrapObj(s1, "turn").progress_made, false, "triggered RunawayGuard must force progress_made=false");
    assert.equal(Number(unwrapObj(await c.callOk("goal.get", { id: goalId }), "goal").no_progress_streak), 1);

    // Turn 2: exact_action_repeat (>= 3) forces progress=false on settle -> streak 2/3.
    const t2 = String(unwrapObj(await c.callOk("turn.begin", { goal_id: goalId, agent_id: "bot-1" }), "turn").id);
    let sig2: RunawaySignal = { triggered: false };
    for (let i = 0; i < 3; i += 1) {
      const ev = await c.callOk("turn.record_event", {
        turn_id: t2, kind: "tool.call", progress_probe: { action_key: "run_lint_again", state_changed: false },
      });
      sig2 = (ev.runaway_signal as RunawaySignal) ?? { triggered: false };
    }
    assert.equal(sig2.triggered, true, `expected exact_action_repeat trigger, got ${JSON.stringify(sig2)}`);
    assert.equal(sig2.kind, "exact_action_repeat");
    const s2 = await c.callOk("turn.settle", { turn_id: t2, effect_id: `eff-r2-${sfx}`, status: "completed" });
    assert.equal(unwrapObj(s2, "turn").progress_made, false);
    assert.equal(Number(unwrapObj(await c.callOk("goal.get", { id: goalId }), "goal").no_progress_streak), 2);

    // Turn 3: polling_repeat (>= 4 without cursor advance) trips circuit breaker -> goal waiting_human!
    const t3 = String(unwrapObj(await c.callOk("turn.begin", { goal_id: goalId, agent_id: "bot-1" }), "turn").id);
    // Advancing cursors must NOT trigger polling_repeat.
    for (const [idx, cursor] of [[1, 10], [2, 20]] as const) {
      const adv = await c.callOk("turn.record_event", {
        turn_id: t3, kind: "poll", progress_probe: { action_key: `poll-adv-${idx}`, polling: true, cursor, state_changed: true },
      });
      assert.equal((adv.runaway_signal as RunawaySignal | undefined)?.triggered ?? false, false, "advancing cursor must not trigger polling_repeat");
    }
    // Stagnant cursor polling triggers polling_repeat (>= 4 without cursor advance).
    let sig3: RunawaySignal = { triggered: false };
    let stagnantCount = 0;
    for (let i = 1; i <= 5; i += 1) {
      stagnantCount = i;
      const ev = await c.callOk("turn.record_event", {
        turn_id: t3, kind: "poll", progress_probe: { action_key: `poll-stag-${i}`, polling: true, cursor: 20, state_changed: false },
      });
      sig3 = (ev.runaway_signal as RunawaySignal) ?? { triggered: false };
      if (sig3.triggered) break;
    }
    history.push({ step: "polling_repeat", stagnantCount, sig3 });
    assert.equal(sig3.triggered, true, `expected polling_repeat trigger, got ${JSON.stringify(sig3)}`);
    assert.equal(sig3.kind, "polling_repeat");

    const s3 = await c.callOk("turn.settle", { turn_id: t3, effect_id: `eff-r3-${sfx}`, status: "completed" });
    assert.equal(unwrapObj(s3, "turn").progress_made, false);
    const trippedGoal = unwrapObj(await c.callOk("goal.get", { id: goalId }), "goal");
    assert.equal(trippedGoal.status, "waiting_human", `expected circuit breaker waiting_human, got ${trippedGoal.status}`);
    assert.equal(Number(trippedGoal.no_progress_streak), 3);
    const events = (await c.callOk("turn.ledger", { goal_id: goalId })).events as Array<{ kind: string }>;
    assert.ok(events.some((e) => e.kind === "circuit_breaker.tripped"), "missing circuit_breaker.tripped event");

    // Verify remaining 3 signals of the 6-signal RunawayGuard on a second goal.
    const g2 = `g-run2-${sfx}`;
    await c.callOk("goal.create", { id: g2, title: "Remaining 3 runaway signals", status: "active" });

    // Signal 4: exact_result_repeat (>= 3)
    const tr = String(unwrapObj(await c.callOk("turn.begin", { goal_id: g2, agent_id: "bot-2" }), "turn").id);
    let sigRes: RunawaySignal = { triggered: false };
    for (let i = 1; i <= 3; i += 1) {
      const ev = await c.callOk("turn.record_event", {
        turn_id: tr, kind: "step", progress_probe: { action_key: `act-${i}`, result_key: "identical-output", state_changed: false },
      });
      sigRes = (ev.runaway_signal as RunawaySignal) ?? { triggered: false };
    }
    assert.equal(sigRes.triggered, true);
    assert.equal(sigRes.kind, "exact_result_repeat");

    // Signal 5: same_error_family (>= 3)
    const te = String(unwrapObj(await c.callOk("turn.begin", { goal_id: g2, agent_id: "bot-2" }), "turn").id);
    let sigErr: RunawaySignal = { triggered: false };
    for (let i = 1; i <= 3; i += 1) {
      const ev = await c.callOk("turn.record_event", {
        turn_id: te, kind: "step", progress_probe: { action_key: `eact-${i}`, result_key: `eres-${i}`, error_family: "ECONNREFUSED", state_changed: false },
      });
      sigErr = (ev.runaway_signal as RunawaySignal) ?? { triggered: false };
    }
    assert.equal(sigErr.triggered, true);
    assert.equal(sigErr.kind, "same_error_family");

    // Signal 6: unchanged_progress_repeat (>= 4 with state_changed===false && artifact_changed===false)
    const tu = String(unwrapObj(await c.callOk("turn.begin", { goal_id: g2, agent_id: "bot-2" }), "turn").id);
    let sigUnch: RunawaySignal = { triggered: false };
    for (let i = 1; i <= 4; i += 1) {
      const ev = await c.callOk("turn.record_event", {
        turn_id: tu, kind: "step",
        progress_probe: { action_key: `uact-${i}`, result_key: `ures-${i}`, state_changed: false, artifact_changed: false },
      });
      sigUnch = (ev.runaway_signal as RunawaySignal) ?? { triggered: false };
    }
    assert.equal(sigUnch.triggered, true);
    assert.equal(sigUnch.kind, "unchanged_progress_repeat");
  });
});
