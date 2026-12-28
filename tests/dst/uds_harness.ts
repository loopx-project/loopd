import assert from "node:assert/strict";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { createHash } from "node:crypto";
import { existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { fileURLToPath } from "node:url";

import { createDstRng, deriveSeed, failCounterexample, resolveDstSeed, type DstRng } from "./rng.ts";

export const REPO_ROOT = fileURLToPath(new URL("../..", import.meta.url));
export const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));
export const shortTmpDir = (prefix: string): string =>
  mkdtempSync(path.join(os.tmpdir().length <= 64 ? os.tmpdir() : "/tmp", prefix));
export const sha256Hex = (data: string | Buffer): string => createHash("sha256").update(data).digest("hex");

export function parseJsonObj(raw: string): Record<string, unknown> | null {
  try {
    const val = JSON.parse(raw) as unknown;
    return val && typeof val === "object" && !Array.isArray(val) ? (val as Record<string, unknown>) : null;
  } catch {
    return null;
  }
}

export interface RpcError { code: string; message: string; details?: Record<string, unknown>; }
export interface RpcResponse { id: string | null; ok: boolean; result?: Record<string, unknown>; error?: RpcError; }
export interface DaemonExit { code: number | null; signal: NodeJS.Signals | null; }
export interface DaemonHandle { child: ChildProcess; pid: number; stderr: string[]; exitPromise: Promise<DaemonExit>; }
export interface UdsClientOptions { authToken?: string; connectTimeoutMs?: number; }
export interface ProcRun {
  code: number | null;
  signal: NodeJS.Signals | null;
  timedOut: boolean;
  spawnError: string | null;
  stdout: string;
  stderr: string;
  json: Record<string, unknown> | null;
  errJson: Record<string, unknown> | null;
  finishedAtMs: number;
}

export function killProcessStrict(pid: number, sig: NodeJS.Signals = "SIGKILL"): void {
  try {
    process.kill(pid, sig);
  } catch (err) {
    if ((err as NodeJS.ErrnoException)?.code !== "ESRCH") throw err;
  }
}

export async function waitForExitBounded(exitPromise: Promise<DaemonExit>, timeoutMs = 5000, label = "child"): Promise<DaemonExit> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      exitPromise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(`timed out waiting ${timeoutMs}ms for ${label} exit`)), timeoutMs);
      }),
    ]);
  } finally {
    if (timer) clearTimeout(timer);
  }
}

export function assertAppExit(run: ProcRun, expected?: number | ((code: number) => boolean), label = "process"): number {
  assert.equal(run.spawnError, null, `${label}: spawn error: ${run.spawnError}`);
  assert.equal(run.timedOut, false, `${label}: process timed out; stderr=${run.stderr}`);
  assert.equal(run.signal, null, `${label}: killed by signal ${run.signal}; stderr=${run.stderr}`);
  assert.equal(typeof run.code, "number", `${label}: missing numeric exit code; stderr=${run.stderr}`);
  const code = run.code as number;
  if (typeof expected === "number") {
    assert.equal(code, expected, `${label}: expected exit ${expected}, got ${code}; stderr=${run.stderr}`);
  } else if (typeof expected === "function") {
    assert.ok(expected(code), `${label}: unexpected exit code ${code}; stderr=${run.stderr}`);
  }
  return code;
}

export class UdsRpcClient {
  private readonly socket: net.Socket;
  private readonly authToken: string | undefined;
  private buffer = "";
  private nextId = 1;
  private readonly pending = new Map<string, { resolve: (r: RpcResponse) => void; reject: (e: Error) => void }>();
  private closed = false;

  private constructor(socket: net.Socket, opts?: UdsClientOptions) {
    this.socket = socket;
    this.authToken = opts?.authToken;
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

  static connect(socketPath: string, opts?: UdsClientOptions): Promise<UdsRpcClient> {
    const connectTimeoutMs = opts?.connectTimeoutMs ?? 5000;
    return new Promise((resolve, reject) => {
      const sock = net.createConnection(socketPath);
      let settled = false;
      const timer = setTimeout(() => {
        if (settled) return;
        settled = true;
        sock.destroy();
        reject(new Error(`UDS connect timeout (${connectTimeoutMs}ms): ${socketPath}`));
      }, connectTimeoutMs);
      const onErr = (err: Error): void => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        sock.destroy();
        reject(err);
      };
      sock.once("error", onErr);
      sock.once("connect", () => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        sock.off("error", onErr);
        resolve(new UdsRpcClient(sock, opts));
      });
    });
  }

  call(method: string, params: Record<string, unknown> = {}, timeoutMs = 8000, authTokenOverride?: string): Promise<RpcResponse> {
    if (this.closed) return Promise.reject(new Error("UDS client closed"));
    const id = `r-${this.nextId++}`;
    const token = authTokenOverride ?? this.authToken;
    const frame: Record<string, unknown> = { id, method, params };
    if (token !== undefined) frame.auth_token = token;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new Error(`RPC timeout (${timeoutMs}ms): ${method}`));
      }, timeoutMs);
      this.pending.set(id, {
        resolve: (res) => { clearTimeout(timer); resolve(res); },
        reject: (err) => { clearTimeout(timer); reject(err); },
      });
      this.socket.write(`${JSON.stringify(frame)}\n`);
    });
  }

  async callOk(method: string, params: Record<string, unknown> = {}, timeoutMs = 8000, authTokenOverride?: string): Promise<Record<string, unknown>> {
    const res = await this.call(method, params, timeoutMs, authTokenOverride);
    if (!res.ok) throw new Error(`RPC ${method} failed: ${JSON.stringify(res.error)}`);
    return res.result ?? {};
  }

  async callErr(method: string, params: Record<string, unknown> = {}, expectedCode?: string, timeoutMs = 8000, authTokenOverride?: string): Promise<RpcError> {
    const res = await this.call(method, params, timeoutMs, authTokenOverride);
    assert.equal(res.ok, false, `expected RPC ${method} to fail (${expectedCode ?? "any"}), got ${JSON.stringify(res.result)}`);
    assert.ok(res.error, `missing error object on failed RPC ${method}`);
    if (expectedCode) assert.equal(res.error.code, expectedCode, `RPC ${method} error mismatch: ${JSON.stringify(res.error)}`);
    return res.error;
  }

  close(): void { this.closed = true; this.socket.destroy(); }
}

export async function spawnDaemon(
  socketPath: string,
  dbPath: string,
  extraArgs: string[] = [],
  envOverride: Record<string, string> = {},
): Promise<DaemonHandle> {
  const entry = fileURLToPath(new URL("../../loopd/dist/server/daemon.js", import.meta.url));
  assert.ok(existsSync(entry), `compiled loopd daemon missing at ${entry}`);
  const child = spawn(
    process.execPath,
    [entry, "--socket", socketPath, "--db", dbPath, "--flush-ms", "1", "--max-batch", "32", "--no-pid-file", ...extraArgs],
    { stdio: ["ignore", "pipe", "pipe"], env: { ...process.env, ...envOverride } },
  );
  const stderr: string[] = [];
  child.stderr?.setEncoding("utf8");
  child.stderr?.on("data", (chunk: string) => stderr.push(chunk));
  const exitPromise = new Promise<DaemonExit>((resolve) => {
    child.once("exit", (code, signal) => resolve({ code, signal }));
  });

  const deadline = Date.now() + 8000;
  try {
    while (Date.now() < deadline) {
      if (child.exitCode !== null || child.signalCode !== null) {
        throw new Error(`loopd exited prematurely (${child.exitCode}/${child.signalCode}): ${stderr.join("")}`);
      }
      try {
        const client = await UdsRpcClient.connect(socketPath, { connectTimeoutMs: 500 });
        try {
          const health = await client.callOk("system.health", {}, 1500);
          if (health.status === "ok" && Number(health.pid) === child.pid) {
            return { child, pid: child.pid!, stderr, exitPromise };
          }
        } finally {
          client.close();
        }
      } catch {
        await sleep(20);
      }
    }
    throw new Error(`loopd failed system.health on ${socketPath}: ${stderr.join("")}`);
  } catch (err) {
    if (child.pid && child.exitCode === null && child.signalCode === null) {
      killProcessStrict(child.pid, "SIGKILL");
      try {
        await waitForExitBounded(exitPromise, 3000, "failed-start loopd");
      } catch (reapErr) {
        throw new AggregateError([err, reapErr], `loopd startup failed and child reap failed: ${String(reapErr)}`);
      }
    }
    throw err;
  }
}

export async function stopDaemon(socketPath: string, daemon: DaemonHandle | null, authToken?: string): Promise<void> {
  if (!daemon || daemon.child.exitCode !== null || daemon.child.signalCode !== null) return;
  try {
    const client = await UdsRpcClient.connect(socketPath, { authToken, connectTimeoutMs: 1000 });
    try { await client.call("system.shutdown", {}, 2000); } catch {} finally { client.close(); }
    await Promise.race([daemon.exitPromise, sleep(2000)]);
  } catch {}
  if (daemon.child.exitCode === null && daemon.child.signalCode === null) {
    killProcessStrict(daemon.pid, "SIGKILL");
    await waitForExitBounded(daemon.exitPromise, 5000, "loopd");
  }
}

let sessionBuildDir: string | null = null;
const compiledBins = new Map<string, string>();

/** Always compiles Go binaries from current worktree source into a process-scoped temp dir (never reuses stale bin/). */
export function resolveGoBin(_tmpDir: string, name: string, subdir: string): string {
  const key = `${subdir}::${name}`;
  const cached = compiledBins.get(key);
  if (cached && existsSync(cached)) return cached;
  if (!sessionBuildDir) {
    sessionBuildDir = shortTmpDir("ldst-gobin-");
    const dirToClean = sessionBuildDir;
    process.once("exit", () => { try { rmSync(dirToClean, { recursive: true, force: true }); } catch {} });
  }
  const built = path.join(sessionBuildDir, name);
  execFileSync("go", ["build", "-trimpath", "-o", built, "."], {
    cwd: path.join(REPO_ROOT, subdir),
    stdio: "pipe",
    timeout: 60_000,
  });
  compiledBins.set(key, built);
  return built;
}

export function spawnProc(
  bin: string,
  args: string[],
  optsOrTimeout: number | { cwd?: string; env?: NodeJS.ProcessEnv; timeoutMs?: number } = {},
): Promise<ProcRun> {
  const opts = typeof optsOrTimeout === "number" ? { timeoutMs: optsOrTimeout } : optsOrTimeout;
  const timeoutMs = opts.timeoutMs ?? 20_000;
  return new Promise((resolve, reject) => {
    const child = spawn(bin, args, { cwd: opts.cwd, env: opts.env ?? process.env, stdio: ["ignore", "pipe", "pipe"] });
    let stdout = "", stderr = "", done = false, timedOut = false, spawnError: string | null = null;
    let reapTimer: ReturnType<typeof setTimeout> | undefined;
    const finish = (code: number | null, signal: NodeJS.Signals | null): void => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      if (reapTimer) clearTimeout(reapTimer);
      resolve({ code, signal, timedOut, spawnError, stdout, stderr, json: parseJsonObj(stdout), errJson: parseJsonObj(stderr), finishedAtMs: Date.now() });
    };
    const fail = (err: Error): void => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      if (reapTimer) clearTimeout(reapTimer);
      reject(err);
    };
    const timer = setTimeout(() => {
      timedOut = true;
      try {
        if (child.pid) killProcessStrict(child.pid, "SIGKILL");
      } catch (kErr) {
        fail(kErr instanceof Error ? kErr : new Error(String(kErr)));
        return;
      }
      reapTimer = setTimeout(() => fail(new Error(`timed-out process (${bin}) failed to close after SIGKILL`)), 2000);
    }, timeoutMs);
    child.stdout?.setEncoding("utf8");
    child.stdout?.on("data", (c: string) => { stdout += c; });
    child.stderr?.setEncoding("utf8");
    child.stderr?.on("data", (c: string) => { stderr += c; });
    child.once("error", (err) => { spawnError = String(err); stderr += spawnError; finish(null, null); });
    child.once("close", (code, signal) => finish(code, signal));
  });
}

export function git(repoDir: string, args: string[]): string {
  return execFileSync("git", ["-C", repoDir, ...args], { encoding: "utf8", stdio: ["ignore", "pipe", "pipe"], timeout: 20_000 }).trim();
}

export function initGitRepo(repoDir: string, initFile = "app.txt", content = "base-v1\n"): string {
  mkdirSync(repoDir, { recursive: true });
  execFileSync("git", ["init", "-q", "-b", "main", repoDir], { timeout: 20_000 });
  git(repoDir, ["config", "user.name", "dst-test"]);
  git(repoDir, ["config", "user.email", "dst@loopd.local"]);
  git(repoDir, ["config", "commit.gpgsign", "false"]);
  writeFileSync(path.join(repoDir, initFile), content);
  git(repoDir, ["add", initFile]);
  git(repoDir, ["commit", "-q", "-m", "initial base"]);
  return git(repoDir, ["rev-parse", "HEAD"]);
}

export function withRoDb<T>(dbPath: string, fn: (db: DatabaseSync) => T): T {
  const db = new DatabaseSync(dbPath, { readOnly: true });
  try { return fn(db); } finally { db.close(); }
}

export function safeRmDir(dir: string): void { rmSync(dir, { recursive: true, force: true }); }

export async function waitUntil(pred: () => Promise<boolean>, desc: string, timeoutMs = 6000): Promise<void> {
  for (const deadline = Date.now() + timeoutMs; Date.now() < deadline; ) {
    if (await pred()) { await sleep(15); return; }
    await sleep(20);
  }
  throw new Error(`timed out waiting for ${desc}`);
}

export interface DstEnv {
  rng: DstRng;
  tmpDir: string;
  sock: string;
  dbPath: string;
  history: unknown[];
  getDaemon(): DaemonHandle;
  setDaemon(d: DaemonHandle): void;
  connect(): Promise<UdsRpcClient>;
}

export async function withLiveDaemon(
  suite: string,
  prefix: string,
  fn: (env: DstEnv) => Promise<void>,
  extraArgs: string[] = [],
): Promise<void> {
  const baseSeed = resolveDstSeed(), rng = createDstRng(deriveSeed(baseSeed, suite)), tmpDir = shortTmpDir(prefix);
  const sock = path.join(tmpDir, "d.sock"), dbPath = path.join(tmpDir, "loopd.sqlite"), history: unknown[] = [], clients: UdsRpcClient[] = [];
  let daemon: DaemonHandle | null = null;
  try {
    daemon = await spawnDaemon(sock, dbPath, extraArgs);
    await fn({
      rng, tmpDir, sock, dbPath, history,
      getDaemon: () => daemon!,
      setDaemon: (d) => { daemon = d; },
      connect: async () => { const c = await UdsRpcClient.connect(sock); clients.push(c); return c; },
    });
  } catch (cause) {
    failCounterexample({ suite, seed: baseSeed, trace: 1, totalTraces: 1, traceSeed: baseSeed, history, cause });
  } finally {
    while (clients.length > 0) clients.pop()?.close();
    await stopDaemon(sock, daemon);
    safeRmDir(tmpDir);
  }
}
