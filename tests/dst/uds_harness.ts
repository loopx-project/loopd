import assert from "node:assert/strict";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { createHash } from "node:crypto";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { fileURLToPath } from "node:url";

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

export interface RpcError {
  code: string;
  message: string;
  details?: Record<string, unknown>;
}

export interface RpcResponse {
  id: string | null;
  ok: boolean;
  result?: Record<string, unknown>;
  error?: RpcError;
}

export interface DaemonExit {
  code: number | null;
  signal: NodeJS.Signals | null;
}

export interface DaemonHandle {
  child: ChildProcess;
  pid: number;
  stderr: string[];
  exitPromise: Promise<DaemonExit>;
}

export interface ProcRun {
  code: number;
  stdout: string;
  stderr: string;
  json: Record<string, unknown> | null;
  finishedAtMs: number;
}

export interface UdsClientOptions {
  authToken?: string;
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
    return new Promise((resolve, reject) => {
      const sock = net.createConnection(socketPath);
      const onErr = (err: Error): void => {
        sock.destroy();
        reject(err);
      };
      sock.once("error", onErr);
      sock.once("connect", () => {
        sock.off("error", onErr);
        resolve(new UdsRpcClient(sock, opts));
      });
    });
  }

  call(
    method: string,
    params: Record<string, unknown> = {},
    timeoutMs = 8000,
    authTokenOverride?: string,
  ): Promise<RpcResponse> {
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
        resolve: (res) => {
          clearTimeout(timer);
          resolve(res);
        },
        reject: (err) => {
          clearTimeout(timer);
          reject(err);
        },
      });
      this.socket.write(`${JSON.stringify(frame)}\n`);
    });
  }

  async callOk(
    method: string,
    params: Record<string, unknown> = {},
    timeoutMs = 8000,
    authTokenOverride?: string,
  ): Promise<Record<string, unknown>> {
    const res = await this.call(method, params, timeoutMs, authTokenOverride);
    if (!res.ok) throw new Error(`RPC ${method} failed: ${JSON.stringify(res.error)}`);
    return res.result ?? {};
  }

  async callErr(
    method: string,
    params: Record<string, unknown> = {},
    expectedCode?: string,
    timeoutMs = 8000,
    authTokenOverride?: string,
  ): Promise<RpcError> {
    const res = await this.call(method, params, timeoutMs, authTokenOverride);
    assert.equal(
      res.ok,
      false,
      `expected RPC ${method} to fail (${expectedCode ?? "any"}), got ${JSON.stringify(res.result)}`,
    );
    assert.ok(res.error, `missing error object on failed RPC ${method}`);
    if (expectedCode) {
      assert.equal(res.error.code, expectedCode, `RPC ${method} error mismatch: ${JSON.stringify(res.error)}`);
    }
    return res.error;
  }

  close(): void {
    this.closed = true;
    this.socket.destroy();
  }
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
  while (Date.now() < deadline) {
    if (child.exitCode !== null || child.signalCode !== null) {
      throw new Error(`loopd exited prematurely (${child.exitCode}/${child.signalCode}): ${stderr.join("")}`);
    }
    try {
      const client = await UdsRpcClient.connect(socketPath);
      try {
        const health = await client.callOk("system.health");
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
}

export async function stopDaemon(
  socketPath: string,
  daemon: DaemonHandle | null,
  authToken?: string,
): Promise<void> {
  if (!daemon || daemon.child.exitCode !== null || daemon.child.signalCode !== null) return;
  try {
    const client = await UdsRpcClient.connect(socketPath, authToken ? { authToken } : undefined);
    try {
      await client.call("system.shutdown", {}, 2000);
    } catch {
      // fallback to SIGKILL below
    } finally {
      client.close();
    }
    await Promise.race([daemon.exitPromise, sleep(2000)]);
  } catch {
    // ignore
  }
  if (daemon.child.exitCode === null && daemon.child.signalCode === null) {
    try {
      process.kill(daemon.pid, "SIGKILL");
    } catch {
      // ignore
    }
    await daemon.exitPromise;
  }
}

export function resolveGoBin(tmpDir: string, name: string, subdir: string): string {
  const prebuilt = path.join(REPO_ROOT, "bin", name);
  if (existsSync(prebuilt)) return prebuilt;
  const built = path.join(tmpDir, name);
  execFileSync("go", ["build", "-trimpath", "-o", built, "."], {
    cwd: path.join(REPO_ROOT, subdir),
    stdio: "pipe",
  });
  return built;
}

export function spawnProc(
  bin: string,
  args: string[],
  opts: { cwd?: string; env?: NodeJS.ProcessEnv; timeoutMs?: number } = {},
): Promise<ProcRun> {
  const timeoutMs = opts.timeoutMs ?? 20_000;
  return new Promise((resolve) => {
    const child = spawn(bin, args, {
      cwd: opts.cwd,
      env: opts.env ?? process.env,
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    let done = false;
    const finish = (code: number): void => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      resolve({ code, stdout, stderr, json: parseJsonObj(stdout), finishedAtMs: Date.now() });
    };
    const timer = setTimeout(() => {
      try {
        child.kill("SIGKILL");
      } catch {
        // ignore
      }
      finish(124);
    }, timeoutMs);
    child.stdout?.setEncoding("utf8");
    child.stdout?.on("data", (c: string) => {
      stdout += c;
    });
    child.stderr?.setEncoding("utf8");
    child.stderr?.on("data", (c: string) => {
      stderr += c;
    });
    child.once("error", (err) => {
      stderr += String(err);
      finish(2);
    });
    child.once("close", (code) => finish(code ?? 2));
  });
}

export function withRoDb<T>(dbPath: string, fn: (db: DatabaseSync) => T): T {
  const db = new DatabaseSync(dbPath, { readOnly: true });
  try {
    return fn(db);
  } finally {
    db.close();
  }
}

export function safeRmDir(dir: string): void {
  rmSync(dir, { recursive: true, force: true });
}
