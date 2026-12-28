#!/usr/bin/env node
/**
 * scripts/bench_loopd.mjs — Reproducible loopd Benchmark & CI Latency Gate
 *
 * Pure Node 24 ESM, zero external npm dependencies, zero in-repo legacy dependencies.
 *
 * Benchmark 1 — End-to-End CLI Cold-Start & Warm UDS Latency:
 *   - Compiled Go `bin/loopctl` over Unix Domain Socket (25 cold runs each = 100 total):
 *       `loopctl health`, `loopctl goal create`, `loopctl task add`, `loopctl lease acquire`
 *   - Pre-compiled Node `loopd/dist/server/cli_fallback.js` over UDS
 *   - Warm persistent UDS RPC (1,000 sequential `goal.get` / `task.add` / `lease.acquire`)
 *   - Compared against frozen `loopx@09706894` (2026-12-26) reference baseline by default,
 *     or live legacy CLI measurements when `--legacy-repo <path>` is explicitly provided.
 *
 * Benchmark 2 — Multi-Agent Concurrent Write Contention (16, 32, 64 agents x 20 ops):
 *   - Live `loopd` Single-Writer SQLite WAL Group Commit (`task.add` + `budget.spend` +
 *     `lease.acquire` mixed workload across simultaneous UDS clients, 0 `SQLITE_BUSY`)
 *   - Compared against frozen `loopx@09706894` `O_EXCL` baseline by default, or live
 *     `withFileMutationLock` + SQLite `DELETE`/`FULL` from `--legacy-repo <path>`.
 *
 * Usage:
 *   node scripts/bench_loopd.mjs [--markdown] [--json] [--ci-gate] [--legacy-repo <path>] [--self-test]
 */

import { spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { existsSync, mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { open, readFile, rename, rm, stat } from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { performance } from "node:perf_hooks";
import { DatabaseSync } from "node:sqlite";
import { fileURLToPath, pathToFileURL } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(__dirname, "..");

const frozenCliCmd = (name, p50, p95, p99, count = 25) =>
  Object.freeze({
    name,
    status: "reference",
    stats: Object.freeze({
      count, errors: 0, min_ms: null, p50_ms: p50, p95_ms: p95, p99_ms: p99, mean_ms: null, max_ms: null,
    }),
  });

const frozenContentionTier = (agents, opsPerSec, p95, opsPerAgent = 20) => {
  const planned = agents * opsPerAgent;
  return Object.freeze({
    mode: "frozen_reference",
    ref: "loopx@09706894",
    agents,
    ops_per_agent: opsPerAgent,
    planned_ops: planned,
    completed_ops: planned,
    capped: false,
    wall_ms: null,
    ops_per_sec: opsPerSec,
    lock_timeouts: 0,
    busy_errors: 0,
    other_errors: 0,
    latency: Object.freeze({
      count: planned, errors: 0, min_ms: null, p50_ms: null, p95_ms: p95, p99_ms: null, mean_ms: null, max_ms: null,
    }),
  });
};

/**
 * Frozen reference baseline recorded live on 2026-12-26 against `loopx@09706894`
 * (Linux x64, 4 vCPU AMD EPYC 7K62, Node v24.23.0, Python 3.12.3).
 */
export const FROZEN_LEGACY_BASELINE = Object.freeze({
  source: "frozen_reference",
  ref: "loopx@09706894",
  recorded_at: "2026-12-26",
  environment: "Linux x64, 4 vCPU AMD EPYC 7K62, Node v24.23.0, Python 3.12.3",
  cli: Object.freeze({
    runs: 25,
    commands: Object.freeze({
      help: frozenCliCmd("loopx --help", 77.49, 84.86, 95.71),
      doctor_json: frozenCliCmd("loopx doctor --format json", 243.53, 259.97, 264.95),
      todo_add: frozenCliCmd("loopx todo add (stateful)", 331.04, 353.13, 355.33),
    }),
  }),
  contention: Object.freeze({
    ops_per_agent: 20,
    lock_implementation:
      "frozen reference: loopx@09706894 O_EXCL 25ms-poll + claim fsync + SQLite DELETE/FULL (2026-12-26)",
    tiers: Object.freeze({
      16: frozenContentionTier(16, 72.5, 819.06),
      32: frozenContentionTier(32, 69.2, 1876.53),
      64: frozenContentionTier(64, 71.0, 4420.4),
    }),
  }),
});

const DEFAULT_CONFIG = {
  format: "markdown",
  ciGate: false,
  selfTest: false,
  legacyRepo: null,
  runs: 25,
  warmOps: 1000,
  agents: [16, 32, 64],
  opsPerAgent: 20,
  baselineCapMs: 20_000,
  p95LimitMs: 15.0,
  flushMs: 2,
  maxBatch: 64,
  daemonPath: path.join(REPO_ROOT, "loopd", "dist", "server", "daemon.js"),
  loopctlPath: path.join(REPO_ROOT, "bin", "loopctl"),
  cliFallbackPath: path.join(REPO_ROOT, "loopd", "dist", "server", "cli_fallback.js"),
  pythonBin: null,
};

function printUsage(stream = process.stdout) {
  stream.write(
    [
      "Usage: node scripts/bench_loopd.mjs [options]",
      "",
      "Options:",
      "  --markdown              Render GitHub-Flavored Markdown tables (default)",
      "  --json                  Render machine-readable JSON report to stdout",
      "  --ci-gate               Exit non-zero if loopctl UDS P95 >= 15 ms or busyErrors > 0",
      "  --legacy-repo <path>    Optional external legacy checkout for live CLI & O_EXCL runs",
      "  --runs <n>              Cold-start CLI iterations per command (default: 25)",
      "  --warm-ops <n>          Warm persistent UDS sequential RPC count (default: 1000)",
      "  --agents <csv>          Contention concurrency tiers (default: 16,32,64)",
      "  --ops-per-agent <n>     Writes per concurrent agent (default: 20)",
      "  --baseline-cap-ms <n>   Safety cap in ms for live legacy O_EXCL tier (default: 20000)",
      "  --p95-limit-ms <n>      CI gate P95 threshold in ms (default: 15)",
      "  --flush-ms <n>          loopd WAL group-commit flush window in ms (default: 2)",
      "  --max-batch <n>         loopd WAL max batch size (default: 64)",
      "  --daemon <path>         Path to compiled loopd/dist/server/daemon.js",
      "  --loopctl <path>        Path to compiled Go bin/loopctl binary",
      "  --cli-fallback <path>   Path to compiled loopd/dist/server/cli_fallback.js",
      "  --python <path>         Python executable for --legacy-repo CLI runs",
      "  --self-test             Run standalone harness self-test (mock UDS + stats + gate)",
      "  -h, --help              Show this help",
      "",
    ].join("\n"),
  );
}

function parsePositiveInt(raw, flagName) {
  const value = Number.parseInt(raw, 10);
  if (!Number.isFinite(value) || value <= 0 || String(value) !== String(raw).trim()) {
    throw new Error(`Invalid positive integer for ${flagName}: ${raw}`);
  }
  return value;
}

function parsePositiveFloat(raw, flagName) {
  const value = Number.parseFloat(raw);
  if (!Number.isFinite(value) || value <= 0) {
    throw new Error(`Invalid positive number for ${flagName}: ${raw}`);
  }
  return value;
}

export function parseArgs(argv) {
  const cfg = { ...DEFAULT_CONFIG, agents: [...DEFAULT_CONFIG.agents] };
  let explicitFormat = null;
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    const nextValue = () => {
      if (i + 1 >= argv.length) throw new Error(`Missing value for ${arg}`);
      i += 1;
      return argv[i];
    };
    switch (arg) {
      case "--json": explicitFormat = "json"; break;
      case "--markdown": explicitFormat = "markdown"; break;
      case "--ci-gate": cfg.ciGate = true; break;
      case "--self-test": cfg.selfTest = true; break;
      case "--legacy-repo": cfg.legacyRepo = path.resolve(nextValue()); break;
      case "--skip-legacy": cfg.legacyRepo = null; break;
      case "--runs": cfg.runs = parsePositiveInt(nextValue(), arg); break;
      case "--warm-ops": cfg.warmOps = parsePositiveInt(nextValue(), arg); break;
      case "--agents": {
        const parsed = nextValue().split(",").map((p) => parsePositiveInt(p.trim(), arg));
        if (parsed.length === 0) throw new Error("--agents requires at least one concurrency tier");
        cfg.agents = parsed;
        break;
      }
      case "--ops-per-agent": cfg.opsPerAgent = parsePositiveInt(nextValue(), arg); break;
      case "--baseline-cap-ms": cfg.baselineCapMs = parsePositiveInt(nextValue(), arg); break;
      case "--p95-limit-ms": cfg.p95LimitMs = parsePositiveFloat(nextValue(), arg); break;
      case "--flush-ms": cfg.flushMs = parsePositiveInt(nextValue(), arg); break;
      case "--max-batch": cfg.maxBatch = parsePositiveInt(nextValue(), arg); break;
      case "--daemon": cfg.daemonPath = path.resolve(nextValue()); break;
      case "--loopctl": cfg.loopctlPath = path.resolve(nextValue()); break;
      case "--cli-fallback": cfg.cliFallbackPath = path.resolve(nextValue()); break;
      case "--python": cfg.pythonBin = nextValue(); break;
      case "-h":
      case "--help": cfg.help = true; break;
      default: throw new Error(`Unknown option: ${arg}`);
    }
  }
  if (explicitFormat) cfg.format = explicitFormat;
  return cfg;
}

// ---------------------------------------------------------------------------
// High-resolution timing & conservative nearest-rank latency statistics
// ---------------------------------------------------------------------------

const hrNowMs = (startNs) => Number(process.hrtime.bigint() - startNs) / 1e6;
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function roundNum(value, decimals = 3) {
  if (value === null || value === undefined || !Number.isFinite(value)) return null;
  const factor = 10 ** decimals;
  return Math.round(value * factor) / factor;
}

export function nearestRankPercentile(sorted, p) {
  if (sorted.length === 0) return null;
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
  return sorted[idx];
}

export function summarizeLatencies(samplesMs, errors = 0) {
  if (samplesMs.length === 0) {
    return { count: 0, errors, min_ms: null, p50_ms: null, p95_ms: null, p99_ms: null, mean_ms: null, max_ms: null };
  }
  const sorted = [...samplesMs].sort((a, b) => a - b);
  let sum = 0;
  for (const v of sorted) sum += v;
  return {
    count: sorted.length,
    errors,
    min_ms: roundNum(sorted[0], 3),
    p50_ms: roundNum(nearestRankPercentile(sorted, 50), 3),
    p95_ms: roundNum(nearestRankPercentile(sorted, 95), 3),
    p99_ms: roundNum(nearestRankPercentile(sorted, 99), 3),
    mean_ms: roundNum(sum / sorted.length, 3),
    max_ms: roundNum(sorted[sorted.length - 1], 3),
  };
}

function computeSpeedup(numerator, denominator) {
  if (numerator === null || denominator === null || !Number.isFinite(numerator) || !Number.isFinite(denominator) || denominator <= 0) {
    return null;
  }
  return roundNum(numerator / denominator, 2);
}

// ---------------------------------------------------------------------------
// Temp Workspace, AF_UNIX-safe Socket Paths & Subprocess Runner
// ---------------------------------------------------------------------------

class TempTracker {
  constructor() {
    this.dirs = [];
  }

  makeDir(prefix = "lb-") {
    const base = process.env.TMPDIR || os.tmpdir();
    mkdirSync(base, { recursive: true });
    const dir = mkdtempSync(path.join(base, prefix));
    this.dirs.push(dir);
    return dir;
  }

  makeSocketPath(dir, filename = "d.sock") {
    const candidate = path.join(dir, filename);
    if (Buffer.byteLength(candidate, "utf8") <= 96) return candidate;
    const shortDir = mkdtempSync(path.join("/tmp", "lb-"));
    this.dirs.push(shortDir);
    return path.join(shortDir, filename);
  }

  cleanup() {
    for (let i = this.dirs.length - 1; i >= 0; i -= 1) {
      try { rmSync(this.dirs[i], { recursive: true, force: true }); } catch { /* best-effort */ }
    }
    this.dirs = [];
  }
}

function runProcess(command, args, options = {}) {
  const { cwd = REPO_ROOT, env = process.env, timeoutMs = 15_000 } = options;
  return new Promise((resolve) => {
    const startNs = process.hrtime.bigint();
    const child = spawn(command, args, { cwd, env, stdio: ["ignore", "pipe", "pipe"] });
    const stdoutChunks = [];
    const stderrChunks = [];
    let settled = false;
    let timedOut = false;

    const timer = setTimeout(() => {
      timedOut = true;
      try { child.kill("SIGKILL"); } catch { /* already exited */ }
    }, timeoutMs);

    child.stdout.on("data", (chunk) => stdoutChunks.push(chunk));
    child.stderr.on("data", (chunk) => stderrChunks.push(chunk));

    const finish = (code, signal, error = null) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      const stderr = Buffer.concat(stderrChunks).toString("utf8");
      resolve({
        code,
        signal,
        timedOut,
        durationMs: hrNowMs(startNs),
        stdout: Buffer.concat(stdoutChunks).toString("utf8"),
        stderr: error ? `${stderr}${error.message}` : stderr,
        error,
      });
    };

    child.on("error", (err) => finish(-1, null, err));
    child.on("close", (code, signal) => finish(code, signal, null));
  });
}

// ---------------------------------------------------------------------------
// Persistent NDJSON-over-UDS RPC Client
// ---------------------------------------------------------------------------

export class RpcCallError extends Error {
  constructor(code, message, details = null) {
    super(`${code}: ${message}`);
    this.name = "RpcCallError";
    this.code = code;
    this.details = details;
  }
}

export class UdsRpcClient {
  constructor(socketPath) {
    this.socketPath = socketPath;
    this.socket = null;
    this.buffer = "";
    this.nextId = 1;
    this.pending = new Map();
    this.closed = false;
  }

  connect(timeoutMs = 5_000) {
    return new Promise((resolve, reject) => {
      const sock = net.createConnection(this.socketPath);
      let connected = false;
      const timer = setTimeout(() => {
        if (!connected) {
          sock.destroy();
          reject(new Error(`Timed out connecting to UDS ${this.socketPath}`));
        }
      }, timeoutMs);

      sock.setEncoding("utf8");
      sock.once("connect", () => {
        connected = true;
        clearTimeout(timer);
        this.socket = sock;
        resolve();
      });
      sock.on("data", (chunk) => {
        this.buffer += chunk;
        let idx = this.buffer.indexOf("\n");
        while (idx !== -1) {
          const line = this.buffer.slice(0, idx).trim();
          this.buffer = this.buffer.slice(idx + 1);
          if (line.length > 0) this.#handleLine(line);
          idx = this.buffer.indexOf("\n");
        }
      });
      sock.on("error", (err) => {
        clearTimeout(timer);
        if (!connected) reject(err);
        else this.#rejectAll(err);
      });
      sock.on("close", () => {
        this.closed = true;
        this.#rejectAll(new Error("UDS connection closed"));
      });
    });
  }

  #handleLine(line) {
    let msg;
    try { msg = JSON.parse(line); } catch { return; }
    const id = msg?.id;
    if (id === undefined || id === null) return;
    const entry = this.pending.get(String(id));
    if (!entry) return;
    this.pending.delete(String(id));
    clearTimeout(entry.timer);
    if (msg.ok) entry.resolve(msg.result);
    else {
      const e = msg.error ?? {};
      entry.reject(new RpcCallError(e.code ?? "RPC_ERROR", e.message ?? "Unknown RPC error", e.details ?? null));
    }
  }

  #rejectAll(err) {
    for (const [id, entry] of this.pending.entries()) {
      clearTimeout(entry.timer);
      entry.reject(err);
      this.pending.delete(id);
    }
  }

  call(method, params = {}, timeoutMs = 10_000) {
    if (!this.socket || this.closed) return Promise.reject(new Error("UDS client is not connected"));
    const id = `r-${this.nextId++}`;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new Error(`RPC ${method} (${id}) timed out after ${timeoutMs}ms`));
      }, timeoutMs);
      this.pending.set(id, { resolve, reject, timer });
      this.socket.write(`${JSON.stringify({ id, method, params })}\n`, (err) => {
        if (err) {
          clearTimeout(timer);
          this.pending.delete(id);
          reject(err);
        }
      });
    });
  }

  close() {
    this.closed = true;
    this.#rejectAll(new Error("UDS client closed"));
    if (this.socket) {
      try { this.socket.end(); this.socket.destroy(); } catch { /* ignore */ }
      this.socket = null;
    }
  }
}

async function singleUdsCall(socketPath, method, params = {}, timeoutMs = 5_000) {
  const client = new UdsRpcClient(socketPath);
  try {
    await client.connect(timeoutMs);
    return await client.call(method, params, timeoutMs);
  } finally {
    client.close();
  }
}

// ---------------------------------------------------------------------------
// Live loopd Daemon Lifecycle Manager
// ---------------------------------------------------------------------------

const ACTIVE_DAEMONS = new Set();

async function startLoopdDaemon({ daemonPath, socketPath, dbPath, flushMs, maxBatch }) {
  const args = [daemonPath, "--socket", socketPath, "--db", dbPath, "--flush-ms", String(flushMs), "--max-batch", String(maxBatch)];
  const child = spawn(process.execPath, args, {
    cwd: REPO_ROOT,
    env: { ...process.env, LOOPD_SOCKET: socketPath, LOOPD_DB: dbPath },
    stdio: ["ignore", "pipe", "pipe"],
  });

  const stderrLines = [];
  const stdoutLines = [];
  const collect = (buf, chunk) => {
    buf.push(chunk.toString("utf8"));
    if (buf.length > 40) buf.shift();
  };
  child.stderr.on("data", (c) => collect(stderrLines, c));
  child.stdout.on("data", (c) => collect(stdoutLines, c));

  let exited = false;
  let exitInfo = { code: null, signal: null };
  const exitPromise = new Promise((resolve) => {
    child.once("exit", (code, signal) => {
      exited = true;
      exitInfo = { code, signal };
      resolve(exitInfo);
    });
  });

  const handle = {
    child, socketPath, dbPath,
    async stop() {
      ACTIVE_DAEMONS.delete(handle);
      if (exited) return;
      try { await singleUdsCall(socketPath, "system.shutdown", {}, 2_000); } catch { /* fallback */ }
      const waitExit = (ms) => Promise.race([exitPromise.then(() => true), sleep(ms).then(() => false)]);
      if (!(await waitExit(2_000)) && !exited) {
        try { child.kill("SIGTERM"); } catch { /* ignore */ }
        if (!(await waitExit(2_000)) && !exited) {
          try { child.kill("SIGKILL"); } catch { /* ignore */ }
          await exitPromise;
        }
      }
    },
  };
  ACTIVE_DAEMONS.add(handle);

  const deadline = performance.now() + 10_000;
  while (performance.now() < deadline) {
    if (exited) {
      ACTIVE_DAEMONS.delete(handle);
      throw new Error(`loopd exited early (code=${exitInfo.code}, signal=${exitInfo.signal}): ${stderrLines.join("") || stdoutLines.join("")}`);
    }
    if (existsSync(socketPath)) {
      try {
        const health = await singleUdsCall(socketPath, "system.health", {}, 1_000);
        if (health && (health.status === "ok" || health.ok === true || health.pid)) return handle;
      } catch { /* daemon still binding */ }
    }
    await sleep(15);
  }

  await handle.stop();
  throw new Error(`Timed out waiting for loopd on ${socketPath}. stderr: ${stderrLines.join("")}`);
}

function extractStorageStats(systemStats) {
  const s = systemStats ?? {};
  const wal = s.storage ?? s.wal ?? s;
  const pick = (...keys) => {
    for (const k of keys) {
      if (wal?.[k] !== undefined && wal[k] !== null) return wal[k];
      if (s?.[k] !== undefined && s[k] !== null) return s[k];
    }
    return null;
  };
  return {
    batches_committed: pick("batchesCommitted", "batches_committed"),
    ops_committed: pick("opsCommitted", "ops_committed"),
    ops_failed: pick("opsFailed", "ops_failed"),
    avg_batch_size: roundNum(pick("avgBatchSize", "avg_batch_size"), 2),
    max_batch_size: pick("maxBatchSize", "max_batch_size"),
    busy_errors: pick("busyErrors", "busy_errors") ?? 0,
    wal_mode: pick("walMode", "wal_mode"),
    synchronous: pick("synchronous"),
    read_pool_size: pick("readPoolSize", "read_pool_size"),
  };
}

function isBusyRpcError(err) {
  if (!err) return false;
  const text = `${err.code ?? ""} ${err.message ?? ""}`.toUpperCase();
  return text.includes("SQLITE_BUSY") || text.includes("DATABASE IS LOCKED");
}

// ---------------------------------------------------------------------------
// Optional External `--legacy-repo` Helpers (Never loaded from this repository)
// ---------------------------------------------------------------------------

async function fallbackWithFileMutationLock(targetPath, operation, timeoutMs = 5_000) {
  const lockPath = `${targetPath}.ts-effect.lock`;
  const token = randomUUID();
  const payload = JSON.stringify({ pid: process.pid, token, host: os.hostname().slice(0, 64) || "unknown" });
  const deadline = Date.now() + timeoutMs;

  let acquired = false;
  while (!acquired) {
    try {
      const handle = await open(lockPath, "wx", 0o600);
      try { await handle.writeFile(payload, "utf8"); } finally { await handle.close(); }
      acquired = true;
    } catch (err) {
      if (err?.code !== "EEXIST") throw err;
      if (Date.now() >= deadline) {
        const timeoutErr = new Error("Timed out waiting for mutation lock");
        timeoutErr.name = "EffectRuntimeLockTimeoutError";
        throw timeoutErr;
      }
      await sleep(Math.min(25, Math.max(1, deadline - Date.now())));
    }
  }

  try {
    return await operation();
  } finally {
    const claimPath = `${lockPath}.claim.${createHash("sha256").update(token, "utf8").digest("hex")}`;
    const retiredPath = `${lockPath}.released.${randomUUID()}`;
    let claimed = false;
    try {
      const claimHandle = await open(claimPath, "wx", 0o600);
      try {
        await claimHandle.writeFile(payload, "utf8");
        await claimHandle.sync();
        claimed = true;
      } finally {
        await claimHandle.close();
      }
      const raw = await readFile(lockPath, "utf8").catch(() => "");
      if (raw && JSON.parse(raw)?.token === token) {
        await rename(lockPath, retiredPath).catch(() => {});
        await rm(retiredPath, { force: true }).catch(() => {});
      }
    } catch {
      await stat(lockPath).catch(() => null);
    } finally {
      if (claimed) await rm(claimPath, { force: true }).catch(() => {});
    }
  }
}

async function loadLegacyMutationLock(legacyRepo) {
  if (legacyRepo) {
    const lockModulePath = path.join(legacyRepo, "loopx", "control_plane", "effect_runtime_io.ts");
    if (existsSync(lockModulePath)) {
      try {
        const mod = await import(pathToFileURL(lockModulePath).href);
        if (typeof mod.withFileMutationLock === "function") {
          return {
            withFileMutationLock: mod.withFileMutationLock,
            source: `${lockModulePath} (live withFileMutationLock)`,
          };
        }
      } catch { /* fall through to inline O_EXCL fallback */ }
    }
  }
  return { withFileMutationLock: fallbackWithFileMutationLock, source: "inline faithful O_EXCL 25ms-poll + claim fsync" };
}

async function detectLegacyLoopx(legacyRepo, explicitPython) {
  const cliEntry = path.join(legacyRepo, "loopx", "cli.py");
  if (!existsSync(cliEntry)) {
    return { available: false, reason: `legacy CLI entry missing under ${legacyRepo}` };
  }
  const candidates = [];
  if (explicitPython) candidates.push(explicitPython);
  if (process.env.LOOPX_PYTHON) candidates.push(process.env.LOOPX_PYTHON);
  const repoVenvPython = path.join(legacyRepo, ".venv", "bin", "python");
  if (existsSync(repoVenvPython)) candidates.push(repoVenvPython);
  candidates.push("python3", "python");

  const nodeDir = path.dirname(process.execPath);
  const env = {
    ...process.env,
    PATH: process.env.PATH ? `${nodeDir}${path.delimiter}${process.env.PATH}` : nodeDir,
    PYTHONPATH: legacyRepo,
    LOOPX_NODE_BIN: process.env.LOOPX_NODE_BIN || process.execPath,
  };

  for (const py of candidates) {
    for (const modName of ["loopx", "loopx.cli"]) {
      const probe = await runProcess(py, ["-m", modName, "--version"], { cwd: legacyRepo, env, timeoutMs: 10_000 });
      if (probe.code === 0 && probe.stdout.trim().length > 0) {
        return { available: true, pythonBin: py, moduleName: modName, version: probe.stdout.trim(), env, cwd: legacyRepo };
      }
    }
  }
  return { available: false, reason: `No runnable Python environment found for legacy checkout at ${legacyRepo}` };
}

// ---------------------------------------------------------------------------
// Benchmark 1: End-to-End CLI Cold-Start Latency & Warm UDS RPC
// ---------------------------------------------------------------------------

async function measureCliCommand({ name, command, argsForRun, runs, cwd = REPO_ROOT, env = process.env, validate = (r) => r.code === 0 }) {
  const warmup = await runProcess(command, argsForRun(-1), { cwd, env });
  if (!validate(warmup)) {
    return {
      name,
      status: "skipped",
      reason: `Warmup failed (code=${warmup.code}): ${(warmup.stderr || warmup.stdout).trim().slice(0, 180)}`,
      stats: summarizeLatencies([], 1),
    };
  }

  const samples = [];
  let errors = 0;
  for (let i = 0; i < runs; i += 1) {
    const res = await runProcess(command, argsForRun(i), { cwd, env });
    if (validate(res)) samples.push(res.durationMs);
    else errors += 1;
  }
  return { name, status: errors === 0 ? "ok" : "error", stats: summarizeLatencies(samples, errors), samples };
}

async function resolveLegacyCliBaseline(cfg, tracker) {
  if (!cfg.legacyRepo) {
    return {
      status: "reference",
      mode: "frozen_reference",
      ref: FROZEN_LEGACY_BASELINE.ref,
      recorded_at: FROZEN_LEGACY_BASELINE.recorded_at,
      environment: FROZEN_LEGACY_BASELINE.environment,
      commands: FROZEN_LEGACY_BASELINE.cli.commands,
    };
  }

  const detected = await detectLegacyLoopx(cfg.legacyRepo, cfg.pythonBin);
  if (!detected.available) {
    return { status: "skipped", mode: "live_legacy_repo", legacy_repo: cfg.legacyRepo, reason: detected.reason, commands: {} };
  }

  const workDir = tracker.makeDir("lb-leg-");
  const rtDir = path.join(workDir, "rt");
  const knowDir = path.join(workDir, "know");
  const regPath = path.join(workDir, "reg.json");
  mkdirSync(rtDir, { recursive: true });
  mkdirSync(knowDir, { recursive: true });

  const { pythonBin: py, moduleName: mod, env, cwd } = detected;
  const baseArgs = ["-m", mod, "--runtime-root", rtDir, "--registry", regPath, "--format", "json"];
  const commands = {};

  commands.help = await measureCliCommand({ name: "loopx --help", command: py, argsForRun: () => ["-m", mod, "--help"], runs: cfg.runs, cwd, env });
  commands.todo_help = await measureCliCommand({ name: "loopx todo --help", command: py, argsForRun: () => ["-m", mod, "todo", "--help"], runs: cfg.runs, cwd, env });
  commands.doctor_json = await measureCliCommand({
    name: "loopx doctor --format json",
    command: py,
    argsForRun: () => [...baseArgs, "doctor"],
    runs: cfg.runs,
    cwd,
    env,
    validate: (res) => {
      if (res.code !== 0 && res.code !== 1) return false;
      try { const p = JSON.parse(res.stdout); return typeof p === "object" && p !== null && "python" in p; } catch { return false; }
    },
  });

  const seed = await runProcess(
    py,
    [
      ...baseArgs, "project", "register", "--project-id", "bench-proj", "--project-kind", "work",
      "--knowledge-root", knowDir, "--goal-id", "bench-goal", "--objective", "Benchmark goal",
      "--acceptance", "benchmark passes", "--next-effect", "add bench todos", "--stop-condition", "benchmark done",
    ],
    { cwd, env },
  );
  let seedOk = false;
  if (seed.code === 0) {
    try { seedOk = JSON.parse(seed.stdout)?.ok === true; } catch { seedOk = false; }
  }

  if (seedOk) {
    commands.todo_add = await measureCliCommand({
      name: "loopx todo add (stateful)",
      command: py,
      argsForRun: (i) => [...baseArgs, "todo", "add", "--goal-id", "bench-goal", "--role", "agent", "--text", `bench legacy todo ${i}`],
      runs: cfg.runs,
      cwd,
      env,
      validate: (res) => {
        if (res.code !== 0) return false;
        try { return JSON.parse(res.stdout)?.ok === true; } catch { return false; }
      },
    });
  } else {
    commands.todo_add = {
      name: "loopx todo add (stateful)",
      status: "skipped",
      reason: `Could not seed temp goal via project register (code=${seed.code})`,
      stats: summarizeLatencies([], 0),
    };
  }

  for (const entry of Object.values(commands)) delete entry.samples;
  return { status: "ok", mode: "live_legacy_repo", legacy_repo: cfg.legacyRepo, python_bin: py, module: mod, version: detected.version, commands };
}

function buildLoopctlBenchCommands(socketPath, goalId) {
  return [
    { key: "health", name: "loopctl health", argsForRun: () => ["--socket", socketPath, "health"] },
    { key: "goal_create", name: "loopctl goal create", argsForRun: (i) => ["--socket", socketPath, "goal", "create", "--title", `Bench Goal ${i}`] },
    { key: "task_add", name: "loopctl task add", argsForRun: (i) => ["--socket", socketPath, "task", "add", "--goal-id", goalId, "--title", `Bench Task ${i}`] },
    { key: "lease_acquire", name: "loopctl lease acquire", argsForRun: (i) => ["--socket", socketPath, "lease", "acquire", "--resource", `bench:res:${i}`, "--owner", "bench-cli", "--ttl-ms", "30000"] },
  ];
}

async function runWarmUdsBenchmark(socketPath, goalId, warmOps) {
  const client = new UdsRpcClient(socketPath);
  await client.connect(5_000);
  try {
    for (let w = 0; w < 10; w += 1) await client.call("goal.get", { id: goalId });

    const allSamples = [];
    const byMethod = { "goal.get": [], "task.add": [], "lease.acquire": [] };
    let errors = 0;
    let busyErrors = 0;

    const totalStartNs = process.hrtime.bigint();
    for (let i = 0; i < warmOps; i += 1) {
      const kind = i % 3;
      const t0 = process.hrtime.bigint();
      try {
        const method = kind === 0 ? "goal.get" : kind === 1 ? "task.add" : "lease.acquire";
        const params =
          kind === 0 ? { id: goalId }
          : kind === 1 ? { goal_id: goalId, title: `warm-task-${i}` }
          : { resource_key: `warm:lease:${i}`, owner: "warm-bench", ttl_ms: 30_000 };
        await client.call(method, params);
        const dt = hrNowMs(t0);
        allSamples.push(dt);
        byMethod[method].push(dt);
      } catch (err) {
        errors += 1;
        if (isBusyRpcError(err)) busyErrors += 1;
      }
    }
    const wallMs = hrNowMs(totalStartNs);

    return {
      status: errors === 0 ? "ok" : "error",
      ops: warmOps,
      wall_ms: roundNum(wallMs, 2),
      ops_per_sec: roundNum(allSamples.length / (wallMs / 1000), 1),
      busy_errors: busyErrors,
      combined: summarizeLatencies(allSamples, errors),
      by_method: {
        "goal.get": summarizeLatencies(byMethod["goal.get"], 0),
        "task.add": summarizeLatencies(byMethod["task.add"], 0),
        "lease.acquire": summarizeLatencies(byMethod["lease.acquire"], 0),
      },
    };
  } finally {
    client.close();
  }
}

async function runBenchmark1(cfg, tracker) {
  const legacy = await resolveLegacyCliBaseline(cfg, tracker);

  if (!existsSync(cfg.daemonPath)) {
    const reason = `Compiled daemon missing at ${cfg.daemonPath}`;
    return {
      runs_per_command: cfg.runs,
      warm_ops: cfg.warmOps,
      baseline_mode: legacy.mode,
      legacy_loopx: legacy,
      loopctl_go: { status: "skipped", reason, commands: {} },
      cli_fallback_node: { status: "skipped", reason, commands: {} },
      warm_uds: { status: "skipped", reason },
      daemon_stats: null,
      speedups: {},
    };
  }

  const workDir = tracker.makeDir("lb-b1-");
  const dbPath = path.join(workDir, "b1.sqlite");
  const socketPath = tracker.makeSocketPath(workDir, "b1.sock");
  const daemon = await startLoopdDaemon({ daemonPath: cfg.daemonPath, socketPath, dbPath, flushMs: cfg.flushMs, maxBatch: cfg.maxBatch });

  try {
    const seededGoal = await singleUdsCall(socketPath, "goal.create", { title: "Benchmark 1 Seed Goal" });
    const goalId = seededGoal?.id ?? seededGoal?.goal?.id;
    if (typeof goalId !== "string" || goalId.length === 0) {
      throw new Error(`Unexpected goal.create response (missing id): ${JSON.stringify(seededGoal)}`);
    }

    const validateJsonExitZero = (r) => {
      if (r.code !== 0 || r.stdout.trim().length === 0) return false;
      try { JSON.parse(r.stdout); return true; } catch { return false; }
    };
    const udsEnv = { ...process.env, LOOPD_SOCKET: socketPath };

    let loopctlResult;
    if (!existsSync(cfg.loopctlPath)) {
      loopctlResult = { status: "skipped", reason: `Compiled Go binary missing at ${cfg.loopctlPath}`, commands: {}, aggregate: summarizeLatencies([], 0) };
    } else {
      const commands = {};
      const aggregateSamples = [];
      let totalErrors = 0;
      for (const spec of buildLoopctlBenchCommands(socketPath, goalId)) {
        const res = await measureCliCommand({ name: spec.name, command: cfg.loopctlPath, argsForRun: spec.argsForRun, runs: cfg.runs, env: udsEnv, validate: validateJsonExitZero });
        if (res.samples) {
          for (const s of res.samples) aggregateSamples.push(s);
          delete res.samples;
        }
        totalErrors += res.stats.errors;
        commands[spec.key] = res;
      }
      const anySkipped = Object.values(commands).some((c) => c.status === "skipped");
      loopctlResult = { status: totalErrors === 0 && !anySkipped ? "ok" : "error", binary: cfg.loopctlPath, commands, aggregate: summarizeLatencies(aggregateSamples, totalErrors) };
    }

    let fallbackResult;
    if (!existsSync(cfg.cliFallbackPath)) {
      fallbackResult = { status: "skipped", reason: `Pre-compiled cli_fallback.js missing at ${cfg.cliFallbackPath}`, commands: {} };
    } else {
      const commands = {
        health: await measureCliCommand({
          name: "cli_fallback system.health",
          command: process.execPath,
          argsForRun: () => [cfg.cliFallbackPath, "--socket", socketPath, "system.health", "{}"],
          runs: cfg.runs,
          env: udsEnv,
          validate: validateJsonExitZero,
        }),
        task_add: await measureCliCommand({
          name: "cli_fallback task.add",
          command: process.execPath,
          argsForRun: (i) => [cfg.cliFallbackPath, "--socket", socketPath, "task.add", JSON.stringify({ goal_id: goalId, title: `Fallback Task ${i}` })],
          runs: cfg.runs,
          env: udsEnv,
          validate: validateJsonExitZero,
        }),
      };
      delete commands.health.samples;
      delete commands.task_add.samples;
      fallbackResult = { status: commands.health.status === "ok" && commands.task_add.status === "ok" ? "ok" : "error", script: cfg.cliFallbackPath, commands };
    }

    const warmUds = await runWarmUdsBenchmark(socketPath, goalId, cfg.warmOps);
    const daemonStats = extractStorageStats(await singleUdsCall(socketPath, "system.stats", {}));

    const legHelpP95 = legacy.commands?.help?.stats?.p95_ms ?? null;
    const legTodoAddP95 = legacy.commands?.todo_add?.stats?.p95_ms ?? null;
    const legRepP95 = legTodoAddP95 ?? legHelpP95;

    return {
      runs_per_command: cfg.runs,
      warm_ops: cfg.warmOps,
      baseline_mode: legacy.mode,
      legacy_loopx: legacy,
      loopctl_go: loopctlResult,
      cli_fallback_node: fallbackResult,
      warm_uds: warmUds,
      daemon_stats: daemonStats,
      speedups: {
        baseline_mode: legacy.mode,
        legacy_help_vs_loopctl_health_p95: computeSpeedup(legHelpP95, loopctlResult.commands?.health?.stats?.p95_ms ?? null),
        legacy_todo_add_vs_loopctl_task_add_p95: computeSpeedup(legTodoAddP95, loopctlResult.commands?.task_add?.stats?.p95_ms ?? null),
        legacy_vs_loopctl_all_p95: computeSpeedup(legRepP95, loopctlResult.aggregate?.p95_ms ?? null),
        legacy_vs_warm_uds_p95: computeSpeedup(legRepP95, warmUds.combined?.p95_ms ?? null),
        legacy_vs_warm_uds_read_p95: computeSpeedup(legRepP95, warmUds.by_method?.["goal.get"]?.p95_ms ?? null),
      },
    };
  } finally {
    await daemon.stop();
  }
}

// ---------------------------------------------------------------------------
// Benchmark 2: Multi-Agent Concurrent Write Contention (16 / 32 / 64 agents)
// ---------------------------------------------------------------------------

function initLegacyContentionDb(dbPath) {
  const db = new DatabaseSync(dbPath);
  db.exec(`
    PRAGMA journal_mode = DELETE;
    PRAGMA synchronous = FULL;
    CREATE TABLE bench_tasks (id TEXT PRIMARY KEY, goal_id TEXT NOT NULL, title TEXT NOT NULL, created_at_ms INTEGER NOT NULL);
    CREATE TABLE bench_budgets (goal_id TEXT PRIMARY KEY, limit_units INTEGER NOT NULL, spent_units INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL);
    CREATE TABLE bench_budget_entries (effect_id TEXT PRIMARY KEY, goal_id TEXT NOT NULL, units INTEGER NOT NULL, created_at_ms INTEGER NOT NULL);
    CREATE TABLE bench_leases (resource_key TEXT PRIMARY KEY, owner TEXT NOT NULL, fencing_token INTEGER NOT NULL, expires_at_ms INTEGER NOT NULL);
    INSERT INTO bench_budgets (goal_id, limit_units, spent_units, updated_at_ms) VALUES ('bench-goal', 10000000, 0, ${Date.now()});
  `);
  db.close();
}

export async function runLegacyContentionTier({ agents, opsPerAgent, capMs, tracker, lockProvider }) {
  const workDir = tracker.makeDir(`lb-old-${agents}-`);
  const dbPath = path.join(workDir, "legacy.sqlite");
  initLegacyContentionDb(dbPath);

  const plannedOps = agents * opsPerAgent;
  const latencies = [];
  let completedOps = 0;
  let lockTimeouts = 0;
  let busyErrors = 0;
  let otherErrors = 0;
  let capped = false;

  const startNs = process.hrtime.bigint();
  const deadlineMs = performance.now() + capMs;

  await Promise.all(
    Array.from({ length: agents }, async (_, agentIdx) => {
      const db = new DatabaseSync(dbPath);
      db.exec("PRAGMA synchronous = FULL; PRAGMA busy_timeout = 5000;");
      const insertTask = db.prepare("INSERT INTO bench_tasks (id, goal_id, title, created_at_ms) VALUES (?, ?, ?, ?)");
      const debitBudget = db.prepare("UPDATE bench_budgets SET spent_units = spent_units + ?, updated_at_ms = ? WHERE goal_id = ?");
      const insertEntry = db.prepare("INSERT INTO bench_budget_entries (effect_id, goal_id, units, created_at_ms) VALUES (?, ?, ?, ?)");
      const upsertLease = db.prepare(
        "INSERT INTO bench_leases (resource_key, owner, fencing_token, expires_at_ms) VALUES (?, ?, 1, ?) ON CONFLICT(resource_key) DO UPDATE SET owner = excluded.owner, fencing_token = bench_leases.fencing_token + 1, expires_at_ms = excluded.expires_at_ms",
      );

      try {
        for (let opIdx = 0; opIdx < opsPerAgent; opIdx += 1) {
          const remainingMs = deadlineMs - performance.now();
          if (remainingMs <= 50) { capped = true; break; }
          const opStartNs = process.hrtime.bigint();
          const kind = opIdx % 3;
          try {
            await lockProvider.withFileMutationLock(
              dbPath,
              async () => {
                const now = Date.now();
                db.exec("BEGIN IMMEDIATE");
                try {
                  if (kind === 0) insertTask.run(`t-${agentIdx}-${opIdx}`, "bench-goal", `Legacy Task ${agentIdx}:${opIdx}`, now);
                  else if (kind === 1) {
                    debitBudget.run(1, now, "bench-goal");
                    insertEntry.run(`eff-${agentIdx}-${opIdx}`, "bench-goal", 1, now);
                  } else upsertLease.run(`res-${agentIdx}-${opIdx}`, `agent-${agentIdx}`, now + 30_000);
                  db.exec("COMMIT");
                } catch (txErr) {
                  try { db.exec("ROLLBACK"); } catch { /* ignore */ }
                  throw txErr;
                }
              },
              Math.max(50, Math.floor(remainingMs)),
            );
            latencies.push(hrNowMs(opStartNs));
            completedOps += 1;
          } catch (err) {
            if (err?.name === "EffectRuntimeLockTimeoutError") {
              lockTimeouts += 1;
              if (performance.now() >= deadlineMs - 50) { capped = true; break; }
            } else if (isBusyRpcError(err)) busyErrors += 1;
            else otherErrors += 1;
          }
        }
      } finally {
        db.close();
      }
    }),
  );

  const wallMs = hrNowMs(startNs);
  return {
    mode: "live_legacy_repo",
    agents,
    ops_per_agent: opsPerAgent,
    planned_ops: plannedOps,
    completed_ops: completedOps,
    capped,
    cap_ms: capMs,
    lock_implementation: lockProvider.source,
    wall_ms: roundNum(wallMs, 2),
    ops_per_sec: roundNum(completedOps / (wallMs / 1000), 1),
    lock_timeouts: lockTimeouts,
    busy_errors: busyErrors,
    other_errors: otherErrors,
    latency: summarizeLatencies(latencies, lockTimeouts + busyErrors + otherErrors),
  };
}

async function runLoopdContentionTier({ agents, opsPerAgent, cfg, tracker }) {
  const workDir = tracker.makeDir(`lb-new-${agents}-`);
  const dbPath = path.join(workDir, "loopd.sqlite");
  const socketPath = tracker.makeSocketPath(workDir, "d.sock");
  const daemon = await startLoopdDaemon({ daemonPath: cfg.daemonPath, socketPath, dbPath, flushMs: cfg.flushMs, maxBatch: cfg.maxBatch });

  const clients = [];
  try {
    const seededGoal = await singleUdsCall(socketPath, "goal.create", { title: `Contention Goal (${agents} agents)` });
    const goalId = seededGoal?.id ?? seededGoal?.goal?.id;
    if (typeof goalId !== "string" || goalId.length === 0) {
      throw new Error(`Unexpected goal.create response (missing id): ${JSON.stringify(seededGoal)}`);
    }
    await singleUdsCall(socketPath, "budget.configure", { goal_id: goalId, limit_units: 10_000_000 });

    for (let i = 0; i < agents; i += 1) {
      const client = new UdsRpcClient(socketPath);
      await client.connect(5_000);
      clients.push(client);
    }

    const plannedOps = agents * opsPerAgent;
    const latencies = [];
    let completedOps = 0;
    let failedOps = 0;
    let clientBusyErrors = 0;
    let firstErrorSample = null;

    const startNs = process.hrtime.bigint();
    await Promise.all(
      clients.map(async (client, agentIdx) => {
        for (let opIdx = 0; opIdx < opsPerAgent; opIdx += 1) {
          const opStartNs = process.hrtime.bigint();
          const kind = opIdx % 3;
          try {
            if (kind === 0) {
              await client.call("task.add", { goal_id: goalId, title: `c-${agents}-a${agentIdx}-o${opIdx}` });
            } else if (kind === 1) {
              await client.call("budget.spend", { goal_id: goalId, effect_id: `eff-${agents}-${agentIdx}-${opIdx}`, todo_id: `todo-${agentIdx}-${opIdx}`, units: 1 });
            } else {
              await client.call("lease.acquire", { resource_key: `c:${agents}:${agentIdx}:${opIdx}`, owner: `agent-${agentIdx}`, ttl_ms: 30_000 });
            }
            latencies.push(hrNowMs(opStartNs));
            completedOps += 1;
          } catch (err) {
            failedOps += 1;
            if (isBusyRpcError(err)) clientBusyErrors += 1;
            if (!firstErrorSample) firstErrorSample = `${err.code ?? err.name}: ${err.message}`;
          }
        }
      }),
    );

    const wallMs = hrNowMs(startNs);
    const walStats = extractStorageStats(await singleUdsCall(socketPath, "system.stats", {}));
    const totalBusy = Math.max(clientBusyErrors, walStats.busy_errors ?? 0);

    return {
      status: failedOps === 0 && totalBusy === 0 ? "ok" : "error",
      agents,
      ops_per_agent: opsPerAgent,
      planned_ops: plannedOps,
      completed_ops: completedOps,
      failed_ops: failedOps,
      first_error: firstErrorSample,
      wall_ms: roundNum(wallMs, 2),
      ops_per_sec: roundNum(completedOps / (wallMs / 1000), 1),
      busy_errors: totalBusy,
      batches_committed: walStats.batches_committed,
      ops_committed: walStats.ops_committed,
      avg_batch_size: walStats.avg_batch_size,
      max_batch_size: walStats.max_batch_size,
      wal_mode: walStats.wal_mode,
      synchronous: walStats.synchronous,
      latency: summarizeLatencies(latencies, failedOps),
    };
  } finally {
    for (const c of clients) c.close();
    await daemon.stop();
  }
}

async function runBenchmark2(cfg, tracker) {
  const liveLegacy = Boolean(cfg.legacyRepo);
  const lockProvider = liveLegacy ? await loadLegacyMutationLock(cfg.legacyRepo) : null;
  const daemonExists = existsSync(cfg.daemonPath);
  const tiers = [];

  for (const agents of cfg.agents) {
    let baseline;
    if (liveLegacy) {
      baseline = await runLegacyContentionTier({ agents, opsPerAgent: cfg.opsPerAgent, capMs: cfg.baselineCapMs, tracker, lockProvider });
    } else {
      const refTier = cfg.opsPerAgent === FROZEN_LEGACY_BASELINE.contention.ops_per_agent ? FROZEN_LEGACY_BASELINE.contention.tiers[agents] ?? null : null;
      baseline = refTier
        ? { ...refTier }
        : { mode: "frozen_reference", ref: FROZEN_LEGACY_BASELINE.ref, status: "unavailable", agents, ops_per_agent: cfg.opsPerAgent, planned_ops: agents * cfg.opsPerAgent, completed_ops: null, capped: false, wall_ms: null, ops_per_sec: null, busy_errors: 0, latency: summarizeLatencies([], 0) };
    }

    const loopd = daemonExists
      ? await runLoopdContentionTier({ agents, opsPerAgent: cfg.opsPerAgent, cfg, tracker })
      : { status: "skipped", reason: `Compiled daemon missing at ${cfg.daemonPath}`, agents, ops_per_agent: cfg.opsPerAgent, planned_ops: agents * cfg.opsPerAgent, completed_ops: 0, failed_ops: 0, wall_ms: null, ops_per_sec: null, busy_errors: 0, avg_batch_size: null, max_batch_size: null, latency: summarizeLatencies([], 0) };

    tiers.push({
      agents,
      ops_per_agent: cfg.opsPerAgent,
      planned_ops: agents * cfg.opsPerAgent,
      baseline_o_excl: baseline,
      loopd_wal_group_commit: loopd,
      throughput_speedup: computeSpeedup(loopd.ops_per_sec, baseline.ops_per_sec),
    });
  }

  return {
    ops_per_agent: cfg.opsPerAgent,
    baseline_mode: liveLegacy ? "live_legacy_repo" : "frozen_reference",
    baseline_ref: liveLegacy ? cfg.legacyRepo : FROZEN_LEGACY_BASELINE.ref,
    baseline_cap_ms: liveLegacy ? cfg.baselineCapMs : null,
    lock_implementation: liveLegacy ? lockProvider.source : FROZEN_LEGACY_BASELINE.contention.lock_implementation,
    tiers,
  };
}

// ---------------------------------------------------------------------------
// CI Latency & Reliability Gate Evaluation
// ---------------------------------------------------------------------------

const REQUIRED_LOOPCTL_COMMANDS = Object.freeze(["health", "goal_create", "task_add", "lease_acquire"]);
const REQUIRED_WARM_METHODS = Object.freeze(["goal.get", "task.add", "lease.acquire"]);
const isFiniteMetric = (v) => typeof v === "number" && Number.isFinite(v) && v >= 0;

export function evaluateCiGate(report, p95LimitMs = 15.0) {
  const failures = [];
  if (typeof p95LimitMs !== "number" || !Number.isFinite(p95LimitMs) || p95LimitMs <= 0) {
    failures.push(`Invalid non-finite CI gate p95LimitMs: ${String(p95LimitMs)}`);
  }
  const b1 = report.benchmark_1_cold_start;
  const b2 = report.benchmark_2_contention;

  const loopctl = b1?.loopctl_go;
  const commandP95 = {};
  if (!loopctl || loopctl.status === "skipped") {
    failures.push(`loopctl benchmark did not run: ${loopctl?.reason ?? "missing"}`);
  } else {
    const aggP95 = loopctl.aggregate?.p95_ms;
    const aggCount = loopctl.aggregate?.count ?? 0;
    const aggErrors = loopctl.aggregate?.errors ?? 0;
    if (loopctl.status !== "ok" || aggErrors > 0) failures.push(`loopctl had ${aggErrors} failed command(s) (status=${loopctl.status})`);
    if (aggCount <= 0) failures.push("loopctl executed 0 cold-start command samples");
    if (!isFiniteMetric(aggP95)) failures.push(`loopctl aggregate UDS P95 missing or non-finite (${String(aggP95)})`);
    else if (aggP95 >= p95LimitMs) failures.push(`loopctl aggregate UDS P95 ${aggP95} ms >= ${p95LimitMs} ms gate`);

    const commands = loopctl.commands ?? {};
    for (const cmdKey of REQUIRED_LOOPCTL_COMMANDS) {
      const entry = commands[cmdKey];
      if (!entry || entry.status === "skipped") {
        failures.push(`loopctl required command '${cmdKey}' did not run: ${entry?.reason ?? "missing"}`);
        commandP95[cmdKey] = null;
        continue;
      }
      const cmdCount = entry.stats?.count ?? 0;
      const cmdErrors = entry.stats?.errors ?? 0;
      const cmdP95 = entry.stats?.p95_ms;
      commandP95[cmdKey] = isFiniteMetric(cmdP95) ? cmdP95 : null;
      if (entry.status !== "ok" || cmdErrors > 0) {
        failures.push(`loopctl '${cmdKey}' had ${cmdErrors} error(s) (status=${entry.status})`);
      }
      if (cmdCount <= 0) {
        failures.push(`loopctl '${cmdKey}' executed 0 samples`);
      }
      if (!isFiniteMetric(cmdP95)) {
        failures.push(`loopctl '${cmdKey}' P95 missing or non-finite (${String(cmdP95)})`);
      } else if (cmdP95 >= p95LimitMs) {
        failures.push(`loopctl '${cmdKey}' UDS P95 ${cmdP95} ms >= ${p95LimitMs} ms gate`);
      }
    }
  }

  const warmUds = b1?.warm_uds;
  if (!warmUds || warmUds.status === "skipped") {
    failures.push(`warm UDS benchmark did not run: ${warmUds?.reason ?? "missing"}`);
  } else {
    const warmCount = warmUds.combined?.count ?? 0;
    const warmErrs = warmUds.combined?.errors ?? 0;
    const warmP95 = warmUds.combined?.p95_ms;
    if (warmUds.status !== "ok" || warmErrs > 0) {
      failures.push(`warm UDS benchmark had ${warmErrs} RPC error(s) (status=${warmUds.status})`);
    }
    if (warmCount <= 0) {
      failures.push("warm UDS benchmark executed 0 RPCs");
    } else if (typeof warmUds.ops === "number" && warmUds.ops > 0 && warmCount < warmUds.ops) {
      failures.push(`warm UDS benchmark completed ${warmCount}/${warmUds.ops} RPCs`);
    }
    if (!isFiniteMetric(warmP95)) {
      failures.push(`warm UDS combined P95 missing or non-finite (${String(warmP95)})`);
    } else if (warmP95 >= p95LimitMs) {
      failures.push(`warm UDS combined P95 ${warmP95} ms >= ${p95LimitMs} ms gate`);
    }
    if (typeof warmUds.ops !== "number" || warmUds.ops >= REQUIRED_WARM_METHODS.length) {
      for (const method of REQUIRED_WARM_METHODS) {
        const ms = warmUds.by_method?.[method];
        if (!ms || (ms.count ?? 0) <= 0) {
          failures.push(`warm UDS method '${method}' executed 0 RPCs`);
        } else if (!isFiniteMetric(ms.p95_ms)) {
          failures.push(`warm UDS method '${method}' P95 missing or non-finite (${String(ms.p95_ms)})`);
        } else if (ms.p95_ms >= p95LimitMs) {
          failures.push(`warm UDS method '${method}' P95 ${ms.p95_ms} ms >= ${p95LimitMs} ms gate`);
        }
      }
    }
  }

  let totalBusyErrors = (b1?.daemon_stats?.busy_errors ?? 0) + (warmUds?.busy_errors ?? 0);
  const tiers = Array.isArray(b2?.tiers) ? b2.tiers : [];
  if (tiers.length === 0) {
    failures.push("loopd contention benchmark executed 0 concurrency tiers");
  }
  const expectedAgents = Array.isArray(report.config?.agents) ? report.config.agents : [];
  const seenAgents = new Set();
  for (const tier of tiers) {
    seenAgents.add(tier.agents);
    const ld = tier.loopd_wal_group_commit;
    if (!ld || ld.status === "skipped") {
      failures.push(`loopd contention tier (${tier.agents} agents) did not run: ${ld?.reason ?? "missing"}`);
    } else {
      totalBusyErrors += ld.busy_errors ?? 0;
      if (ld.status !== "ok") {
        failures.push(`loopd ${tier.agents}-agent tier status=${ld.status}`);
      }
      if ((ld.planned_ops ?? 0) <= 0 || (ld.completed_ops ?? 0) <= 0) {
        failures.push(`loopd ${tier.agents}-agent tier executed 0 ops`);
      } else if ((ld.failed_ops ?? 0) > 0 || ld.completed_ops !== ld.planned_ops) {
        failures.push(`loopd ${tier.agents}-agent tier completed ${ld.completed_ops}/${ld.planned_ops} (${ld.failed_ops} failed)`);
      }
    }
  }
  for (const expected of expectedAgents) {
    if (!seenAgents.has(expected)) {
      failures.push(`loopd required contention tier (${expected} agents) missing from benchmark report`);
    }
  }
  if (totalBusyErrors > 0) failures.push(`Observed ${totalBusyErrors} SQLITE_BUSY error(s) (limit: 0)`);

  return {
    passed: failures.length === 0,
    p95_limit_ms: p95LimitMs,
    loopctl_health_p95_ms: loopctl?.commands?.health?.stats?.p95_ms ?? null,
    loopctl_command_p95_ms: commandP95,
    loopctl_aggregate_p95_ms: loopctl?.aggregate?.p95_ms ?? null,
    warm_uds_p95_ms: warmUds?.combined?.p95_ms ?? null,
    executed_contention_tiers: tiers.map((t) => t.agents),
    total_busy_errors: totalBusyErrors,
    failures,
  };
}

// ---------------------------------------------------------------------------
// Markdown Formatter (Publication-Ready for README.md Scoreboard)
// ---------------------------------------------------------------------------

const fmtMs = (v) => (v === null || v === undefined ? "N/A" : `${v.toFixed(2)} ms`);
const fmtOps = (v) => (v === null || v === undefined ? "N/A" : `${v.toFixed(1)} ops/s`);
const fmtSpeedup = (v) => (v === null || v === undefined ? "N/A" : `**${v.toFixed(1)}x**`);

export function formatMarkdown(report) {
  const lines = [];
  const { environment: env, benchmark_1_cold_start: b1, benchmark_2_contention: b2, ci_gate: gate } = report;
  const isFrozen = b1.legacy_loopx?.mode === "frozen_reference";

  lines.push("## `loopd` Head-to-Head Benchmark Results", "");
  lines.push(`- **Host**: ${env.platform}/${env.arch} · ${env.cpu_count} vCPU (${env.cpu_model}) · Node ${env.node_version}`);
  lines.push(`- **Timestamp**: ${report.timestamp} · **Methodology**: nearest-rank percentiles, 1 warmup + ${b1.runs_per_command} cold runs/command, ${b1.warm_ops} sequential warm UDS RPCs`);
  lines.push(
    isFrozen
      ? `- **Legacy Baseline**: Frozen reference constants from \`${b1.legacy_loopx.ref}\` (\`${b1.legacy_loopx.recorded_at}\`, ${b1.legacy_loopx.environment}). Pass \`--legacy-repo <path>\` for live legacy comparisons.`
      : `- **Legacy Baseline**: Live checkout at \`${b1.legacy_loopx?.legacy_repo ?? "N/A"}\``,
  );

  lines.push("", "### Benchmark 1 — End-to-End CLI Cold-Start & Warm UDS Latency", "");
  lines.push("| Surface / Command | Runs | P50 | P95 | P99 | Mean | Status |");
  lines.push("|---|---:|---:|---:|---:|---:|---|");

  const pushCmdRow = (label, entry) => {
    if (!entry) return;
    if (entry.status === "skipped") {
      lines.push(`| ${label} | 0 | N/A | N/A | N/A | N/A | skipped (${entry.reason}) |`);
      return;
    }
    const s = entry.stats;
    lines.push(`| ${label} | ${s.count} | ${fmtMs(s.p50_ms)} | ${fmtMs(s.p95_ms)} | ${fmtMs(s.p99_ms)} | ${fmtMs(s.mean_ms)} | ${entry.status} |`);
  };

  if (b1.legacy_loopx?.status === "reference") {
    const tag = `frozen ${b1.legacy_loopx.ref}`;
    pushCmdRow(`Ref: \`loopx --help\` (${tag})`, b1.legacy_loopx.commands.help);
    pushCmdRow(`Ref: \`loopx doctor --format json\` (${tag})`, b1.legacy_loopx.commands.doctor_json);
    pushCmdRow(`Ref: \`loopx todo add\` stateful (${tag})`, b1.legacy_loopx.commands.todo_add);
  } else if (b1.legacy_loopx?.status === "ok") {
    pushCmdRow("Legacy `loopx --help` (live)", b1.legacy_loopx.commands.help);
    pushCmdRow("Legacy `loopx todo --help` (live)", b1.legacy_loopx.commands.todo_help);
    pushCmdRow("Legacy `loopx doctor --format json` (live)", b1.legacy_loopx.commands.doctor_json);
    pushCmdRow("Legacy `loopx todo add` stateful (live)", b1.legacy_loopx.commands.todo_add);
  } else {
    lines.push(`| Legacy \`loopx\` CLI | 0 | N/A | N/A | N/A | N/A | skipped (${b1.legacy_loopx?.reason ?? "unavailable"}) |`);
  }

  if (b1.loopctl_go?.status !== "skipped") {
    pushCmdRow("Go `loopctl health` (UDS)", b1.loopctl_go.commands.health);
    pushCmdRow("Go `loopctl goal create` (UDS)", b1.loopctl_go.commands.goal_create);
    pushCmdRow("Go `loopctl task add` (UDS)", b1.loopctl_go.commands.task_add);
    pushCmdRow("Go `loopctl lease acquire` (UDS)", b1.loopctl_go.commands.lease_acquire);
    const agg = b1.loopctl_go.aggregate;
    lines.push(`| **Go \`loopctl\` (All UDS Commands)** | **${agg.count}** | **${fmtMs(agg.p50_ms)}** | **${fmtMs(agg.p95_ms)}** | **${fmtMs(agg.p99_ms)}** | **${fmtMs(agg.mean_ms)}** | **${b1.loopctl_go.status}** |`);
  } else {
    lines.push(`| Go \`loopctl\` (UDS) | 0 | N/A | N/A | N/A | N/A | skipped (${b1.loopctl_go.reason}) |`);
  }

  if (b1.cli_fallback_node?.status !== "skipped") {
    pushCmdRow("Node `cli_fallback.js system.health` (UDS)", b1.cli_fallback_node.commands.health);
    pushCmdRow("Node `cli_fallback.js task.add` (UDS)", b1.cli_fallback_node.commands.task_add);
  }

  if (b1.warm_uds?.status && b1.warm_uds.status !== "skipped") {
    const wc = b1.warm_uds.combined;
    lines.push(`| **Warm Persistent UDS (${b1.warm_uds.ops} mixed RPCs)** | **${wc.count}** | **${fmtMs(wc.p50_ms)}** | **${fmtMs(wc.p95_ms)}** | **${fmtMs(wc.p99_ms)}** | **${fmtMs(wc.mean_ms)}** | **${fmtOps(b1.warm_uds.ops_per_sec)}** |`);
    for (const method of ["goal.get", "task.add", "lease.acquire"]) {
      const ms = b1.warm_uds.by_method?.[method];
      if (ms) lines.push(`| Warm UDS \`${method}\` | ${ms.count} | ${fmtMs(ms.p50_ms)} | ${fmtMs(ms.p95_ms)} | ${fmtMs(ms.p99_ms)} | ${fmtMs(ms.mean_ms)} | ok |`);
    }
  }

  const speedupRows = [
    [b1.speedups?.legacy_help_vs_loopctl_health_p95, "`loopx --help` vs Go `loopctl health`"],
    [b1.speedups?.legacy_todo_add_vs_loopctl_task_add_p95, "`loopx todo add` vs Go `loopctl task add`"],
    [b1.speedups?.legacy_vs_loopctl_all_p95, "Legacy `loopx` vs Go `loopctl` (aggregate UDS)"],
    [b1.speedups?.legacy_vs_warm_uds_p95, "Legacy `loopx` vs Warm Persistent UDS (mixed)"],
    [b1.speedups?.legacy_vs_warm_uds_read_p95, "Legacy `loopx` vs Warm Persistent UDS (`goal.get` read)"],
  ].filter(([val]) => val !== null && val !== undefined);

  if (speedupRows.length > 0) {
    const vsLabel = isFrozen ? `frozen \`${b1.legacy_loopx.ref}\` baseline` : "live `--legacy-repo` baseline";
    lines.push("", `**Measured Cold-Start & RPC Speedups (P95 vs ${vsLabel}):**`);
    for (const [val, label] of speedupRows) lines.push(`- ${label}: ${fmtSpeedup(val)} faster`);
  }

  lines.push("", `### Benchmark 2 — Multi-Agent Concurrent Write Contention (${b2.ops_per_agent} ops/agent, mixed task/budget/lease)`, "");
  lines.push(
    b2.baseline_mode === "frozen_reference"
      ? `- **Legacy Baseline**: \`${b2.lock_implementation}\``
      : `- **Legacy Baseline Lock (live)**: \`${b2.lock_implementation}\` + SQLite \`journal_mode=DELETE, synchronous=FULL\` (${b2.baseline_cap_ms / 1000}s safety cap)`,
  );
  lines.push("- **New `loopd` Engine**: Single-Writer SQLite WAL Group Commit (`journal_mode=WAL, synchronous=NORMAL`, zero external file locks)", "");
  lines.push("| Agents (Ops) | Engine | Completed | Wall Time | Throughput | P50 | P95 | Avg / Max Batch | `SQLITE_BUSY` | Speedup |");
  lines.push("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|");

  for (const tier of b2.tiers) {
    const old = tier.baseline_o_excl;
    const nw = tier.loopd_wal_group_commit;
    if (old && old.status !== "unavailable") {
      const oldLabel = old.mode === "frozen_reference" ? `Ref: \`${old.ref}\` \`O_EXCL\` (frozen)` : "Legacy `O_EXCL` + FULL (live)";
      const oldDone = old.capped ? `${old.completed_ops}/${old.planned_ops} (capped)` : `${old.completed_ops}/${old.planned_ops}`;
      lines.push(`| ${tier.agents} (${tier.planned_ops}) | ${oldLabel} | ${oldDone} | ${fmtMs(old.wall_ms)} | ${fmtOps(old.ops_per_sec)} | ${fmtMs(old.latency.p50_ms)} | ${fmtMs(old.latency.p95_ms)} | 1.0 / 1 | ${old.busy_errors} | 1.0x |`);
    }
    if (nw.status === "skipped") {
      lines.push(`| ${tier.agents} (${tier.planned_ops}) | **\`loopd\` WAL Group Commit** | skipped | N/A | N/A | N/A | N/A | N/A | 0 | N/A |`);
    } else {
      const batchCol = nw.avg_batch_size !== null && nw.max_batch_size !== null ? `${nw.avg_batch_size.toFixed(1)} / ${nw.max_batch_size}` : "N/A";
      lines.push(`| ${tier.agents} (${tier.planned_ops}) | **\`loopd\` WAL Group Commit** | **${nw.completed_ops}/${nw.planned_ops}** | **${fmtMs(nw.wall_ms)}** | **${fmtOps(nw.ops_per_sec)}** | **${fmtMs(nw.latency.p50_ms)}** | **${fmtMs(nw.latency.p95_ms)}** | **${batchCol}** | **${nw.busy_errors}** | ${fmtSpeedup(tier.throughput_speedup)} |`);
    }
  }

  lines.push("", "### CI Latency & Reliability Gate", "");
  lines.push(`- **Verdict**: **${gate.passed ? "PASS" : "FAIL"}** (threshold: \`loopctl\` UDS P95 < ${gate.p95_limit_ms} ms, \`SQLITE_BUSY\` == 0)`);
  lines.push(`- **Measured**: \`loopctl health\` P95 = ${fmtMs(gate.loopctl_health_p95_ms)}, \`loopctl\` aggregate P95 = ${fmtMs(gate.loopctl_aggregate_p95_ms)}, total \`SQLITE_BUSY\` = ${gate.total_busy_errors}`);
  for (const reason of gate.failures) lines.push(`- **Gate Failure**: ${reason}`);
  lines.push("");
  return lines.join("\n");
}

// ---------------------------------------------------------------------------
// Standalone Harness Self-Test (--self-test)
// ---------------------------------------------------------------------------

async function runSelfTest(tracker) {
  const workDir = tracker.makeDir("lb-selftest-");
  const socketPath = tracker.makeSocketPath(workDir, "mock.sock");

  const sampleStats = summarizeLatencies([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
  if (sampleStats.p50_ms !== 5 || sampleStats.p95_ms !== 10 || sampleStats.min_ms !== 1) {
    throw new Error(`Stats math mismatch: ${JSON.stringify(sampleStats)}`);
  }

  let opsCount = 0;
  const server = net.createServer((sock) => {
    sock.setEncoding("utf8");
    let buf = "";
    sock.on("data", (chunk) => {
      buf += chunk;
      let idx = buf.indexOf("\n");
      while (idx !== -1) {
        const line = buf.slice(0, idx).trim();
        buf = buf.slice(idx + 1);
        if (line.length > 0) {
          const req = JSON.parse(line);
          opsCount += 1;
          const result =
            req.method === "system.health" ? { status: "ok", pid: process.pid, protocol_version: "v1" }
            : req.method === "system.stats" ? { batchesCommitted: Math.max(1, Math.ceil(opsCount / 8)), opsCommitted: opsCount, avgBatchSize: 8, maxBatchSize: 16, busyErrors: 0, walMode: "wal", synchronous: "NORMAL" }
            : req.method === "goal.create" ? { id: "g-selftest", title: req.params?.title ?? "t", status: "draft" }
            : req.method === "goal.get" ? { id: req.params?.id ?? "g-selftest", status: "draft" }
            : req.method === "task.add" ? { id: `task-${opsCount}`, goal_id: req.params?.goal_id }
            : req.method === "lease.acquire" ? { resource_key: req.params?.resource_key, owner: req.params?.owner, fencing_token: opsCount }
            : { ok: true };
          sock.write(`${JSON.stringify({ id: req.id, ok: true, result })}\n`);
        }
        idx = buf.indexOf("\n");
      }
    });
  });

  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(socketPath, resolve);
  });

  try {
    const health = await singleUdsCall(socketPath, "system.health");
    if (health.status !== "ok") throw new Error(`Unexpected mock health response: ${JSON.stringify(health)}`);
    const warm = await runWarmUdsBenchmark(socketPath, "g-selftest", 60);
    if (warm.status !== "ok" || warm.combined.count !== 60) throw new Error(`Warm UDS self-test failed: ${JSON.stringify(warm)}`);

    const ref16 = FROZEN_LEGACY_BASELINE.contention.tiers[16];
    const syntheticReport = {
      timestamp: new Date().toISOString(),
      environment: collectEnvironment(),
      benchmark_1_cold_start: {
        runs_per_command: 25,
        warm_ops: 60,
        baseline_mode: "frozen_reference",
        legacy_loopx: {
          status: "reference",
          mode: "frozen_reference",
          ref: FROZEN_LEGACY_BASELINE.ref,
          recorded_at: FROZEN_LEGACY_BASELINE.recorded_at,
          environment: FROZEN_LEGACY_BASELINE.environment,
          commands: FROZEN_LEGACY_BASELINE.cli.commands,
        },
        loopctl_go: {
          status: "ok",
          commands: {
            health: { status: "ok", stats: summarizeLatencies([3.1, 3.5, 4.2]) },
            goal_create: { status: "ok", stats: summarizeLatencies([5.0, 5.2, 5.8]) },
            task_add: { status: "ok", stats: summarizeLatencies([5.1, 5.4, 6.1]) },
            lease_acquire: { status: "ok", stats: summarizeLatencies([4.9, 5.3, 6.0]) },
          },
          aggregate: summarizeLatencies([3.1, 3.5, 4.2, 5.0, 5.2, 5.8, 5.1, 5.4, 6.1, 4.9, 5.3, 6.0]),
        },
        cli_fallback_node: { status: "skipped", reason: "self-test", commands: {} },
        warm_uds: warm,
        daemon_stats: extractStorageStats(await singleUdsCall(socketPath, "system.stats")),
        speedups: {
          baseline_mode: "frozen_reference",
          legacy_help_vs_loopctl_health_p95: computeSpeedup(84.86, 4.2),
          legacy_todo_add_vs_loopctl_task_add_p95: computeSpeedup(353.13, 6.1),
          legacy_vs_loopctl_all_p95: computeSpeedup(353.13, 6.1),
          legacy_vs_warm_uds_p95: computeSpeedup(353.13, warm.combined.p95_ms),
          legacy_vs_warm_uds_read_p95: computeSpeedup(353.13, warm.by_method["goal.get"].p95_ms),
        },
      },
      benchmark_2_contention: {
        ops_per_agent: 20,
        baseline_mode: "frozen_reference",
        baseline_ref: FROZEN_LEGACY_BASELINE.ref,
        baseline_cap_ms: null,
        lock_implementation: FROZEN_LEGACY_BASELINE.contention.lock_implementation,
        tiers: [{
          agents: 16,
          ops_per_agent: 20,
          planned_ops: 320,
          baseline_o_excl: ref16,
          loopd_wal_group_commit: {
            status: "ok", agents: 16, ops_per_agent: 20, planned_ops: 320, completed_ops: 320, failed_ops: 0,
            wall_ms: 90.0, ops_per_sec: 3555.6, busy_errors: 0, avg_batch_size: 14.5, max_batch_size: 16,
            latency: summarizeLatencies([4.2, 4.8, 5.9]),
          },
          throughput_speedup: computeSpeedup(3555.6, ref16.ops_per_sec),
        }],
      },
    };
    syntheticReport.ci_gate = evaluateCiGate(syntheticReport, 15.0);
    if (!syntheticReport.ci_gate.passed) throw new Error(`Expected synthetic CI gate PASS: ${JSON.stringify(syntheticReport.ci_gate)}`);

    const badGate = evaluateCiGate(
      {
        ...syntheticReport,
        benchmark_1_cold_start: {
          ...syntheticReport.benchmark_1_cold_start,
          loopctl_go: { ...syntheticReport.benchmark_1_cold_start.loopctl_go, commands: { health: { status: "ok", stats: summarizeLatencies([16.5]) } }, aggregate: summarizeLatencies([16.5]) },
          daemon_stats: { busy_errors: 2 },
        },
      },
      15.0,
    );
    if (badGate.passed || badGate.failures.length < 2) throw new Error(`Expected CI gate to fail on high P95 + busyErrors: ${JSON.stringify(badGate)}`);

    // P2-5 negative controls: per-command P95 dilution, skipped warm_uds, missing/empty concurrency tiers.
    const dilutedCmdGate = evaluateCiGate(
      {
        ...syntheticReport,
        benchmark_1_cold_start: {
          ...syntheticReport.benchmark_1_cold_start,
          loopctl_go: {
            status: "ok",
            commands: {
              ...syntheticReport.benchmark_1_cold_start.loopctl_go.commands,
              task_add: { status: "ok", stats: summarizeLatencies([4.0, 4.1, 4.2, 4.3, 4.4, 4.5, 4.6, 4.7, 4.8, 18.5]) },
            },
            aggregate: summarizeLatencies([3.1, 3.5, 4.0, 4.1, 4.2, 4.3, 4.4, 4.5, 4.6, 4.7, 4.8, 5.0, 5.2, 5.8, 4.9, 5.3, 6.0, 6.1, 6.2, 18.5]),
          },
        },
      },
      15.0,
    );
    if (dilutedCmdGate.passed || !dilutedCmdGate.failures.some((f) => f.includes("task_add"))) {
      throw new Error(`Expected CI gate to reject single-command P95 breach despite passing aggregate: ${JSON.stringify(dilutedCmdGate)}`);
    }

    const skippedWarmGate = evaluateCiGate(
      {
        ...syntheticReport,
        benchmark_1_cold_start: {
          ...syntheticReport.benchmark_1_cold_start,
          warm_uds: { status: "skipped", reason: "simulated skip" },
        },
      },
      15.0,
    );
    if (skippedWarmGate.passed || !skippedWarmGate.failures.some((f) => f.includes("warm UDS"))) {
      throw new Error(`Expected CI gate to fail on skipped warm_uds: ${JSON.stringify(skippedWarmGate)}`);
    }

    const emptyTiersGate = evaluateCiGate(
      {
        ...syntheticReport,
        benchmark_2_contention: { ...syntheticReport.benchmark_2_contention, tiers: [] },
      },
      15.0,
    );
    if (emptyTiersGate.passed || !emptyTiersGate.failures.some((f) => f.includes("0 concurrency tiers"))) {
      throw new Error(`Expected CI gate to fail on empty contention tiers: ${JSON.stringify(emptyTiersGate)}`);
    }

    const missingTierGate = evaluateCiGate(
      {
        ...syntheticReport,
        config: { agents: [16, 32] },
      },
      15.0,
    );
    if (missingTierGate.passed || !missingTierGate.failures.some((f) => f.includes("32 agents"))) {
      throw new Error(`Expected CI gate to fail on missing configured tier 32: ${JSON.stringify(missingTierGate)}`);
    }

    const nonFiniteGate = evaluateCiGate(
      {
        ...syntheticReport,
        benchmark_1_cold_start: {
          ...syntheticReport.benchmark_1_cold_start,
          loopctl_go: {
            ...syntheticReport.benchmark_1_cold_start.loopctl_go,
            commands: {
              ...syntheticReport.benchmark_1_cold_start.loopctl_go.commands,
              goal_create: { status: "ok", stats: { count: 3, errors: 0, p95_ms: Number.NaN } },
            },
          },
        },
      },
      15.0,
    );
    if (nonFiniteGate.passed || !nonFiniteGate.failures.some((f) => f.includes("non-finite"))) {
      throw new Error(`Expected CI gate to fail on non-finite P95: ${JSON.stringify(nonFiniteGate)}`);
    }

    const md = formatMarkdown(syntheticReport);
    if (!md.includes("Benchmark 1") || !md.includes("Benchmark 2") || !md.includes("loopx@09706894") || !md.includes("PASS")) {
      throw new Error("Markdown renderer missing expected sections");
    }

    return {
      self_test: "PASS",
      frozen_baseline_ref: FROZEN_LEGACY_BASELINE.ref,
      mock_uds_warm_60_ops: warm.combined,
      ci_gate_pass_check: syntheticReport.ci_gate.passed,
      ci_gate_fail_catch_count: badGate.failures.length,
      negative_controls_passed: 5,
      markdown_bytes: Buffer.byteLength(md, "utf8"),
    };
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
}

// ---------------------------------------------------------------------------
// Main Entrypoint
// ---------------------------------------------------------------------------

function collectEnvironment() {
  const cpus = os.cpus();
  return {
    platform: process.platform,
    arch: process.arch,
    node_version: process.version,
    cpu_count: cpus.length,
    cpu_model: cpus[0]?.model?.trim() ?? "unknown",
    total_mem_gb: roundNum(os.totalmem() / 1024 ** 3, 1),
  };
}

async function main() {
  let cfg;
  try {
    cfg = parseArgs(process.argv.slice(2));
  } catch (err) {
    process.stderr.write(`Error: ${err.message}\n\n`);
    printUsage(process.stderr);
    process.exit(2);
  }

  if (cfg.help) {
    printUsage(process.stdout);
    process.exit(0);
  }
  if (cfg.legacyRepo && !existsSync(cfg.legacyRepo)) {
    process.stderr.write(`Error: --legacy-repo path does not exist: ${cfg.legacyRepo}\n`);
    process.exit(2);
  }

  const tracker = new TempTracker();
  const cleanupOnSignal = async () => {
    for (const daemon of [...ACTIVE_DAEMONS]) await daemon.stop().catch(() => {});
    tracker.cleanup();
    process.exit(130);
  };
  process.once("SIGINT", cleanupOnSignal);
  process.once("SIGTERM", cleanupOnSignal);

  try {
    if (cfg.selfTest) {
      process.stdout.write(`${JSON.stringify(await runSelfTest(tracker), null, 2)}\n`);
      process.exit(0);
    }

    const report = {
      schema_version: "loopd_benchmark_v1",
      timestamp: new Date().toISOString(),
      environment: collectEnvironment(),
      config: {
        runs: cfg.runs,
        warm_ops: cfg.warmOps,
        agents: cfg.agents,
        ops_per_agent: cfg.opsPerAgent,
        legacy_repo: cfg.legacyRepo,
        baseline_cap_ms: cfg.legacyRepo ? cfg.baselineCapMs : null,
        p95_limit_ms: cfg.p95LimitMs,
        flush_ms: cfg.flushMs,
        max_batch: cfg.maxBatch,
      },
      benchmark_1_cold_start: await runBenchmark1(cfg, tracker),
      benchmark_2_contention: await runBenchmark2(cfg, tracker),
    };

    report.ci_gate = evaluateCiGate(report, cfg.p95LimitMs);
    process.stdout.write(cfg.format === "json" ? `${JSON.stringify(report, null, 2)}\n` : formatMarkdown(report));
    if (cfg.ciGate && !report.ci_gate.passed) process.exitCode = 1;
  } finally {
    for (const daemon of [...ACTIVE_DAEMONS]) await daemon.stop().catch(() => {});
    tracker.cleanup();
  }
}

main().catch((err) => {
  process.stderr.write(`Fatal benchmark error: ${err?.stack || err}\n`);
  process.exit(1);
});
