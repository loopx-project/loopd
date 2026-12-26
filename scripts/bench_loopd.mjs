#!/usr/bin/env node
/**
 * scripts/bench_loopd.mjs — Reproducible Head-to-Head Benchmark & CI Latency Gate
 *
 * Pure Node 24 ESM, zero external npm dependencies.
 *
 * Benchmark 1 — End-to-End CLI Cold-Start Latency (default 25 runs each, P50/P95/P99):
 *   - Legacy `loopx` Python+TS CLI (when Python + loopx package present):
 *       `loopx --help`, `loopx todo --help`, `loopx doctor --format json`, `loopx todo add`
 *   - Compiled Go `bin/loopctl` over Unix Domain Socket:
 *       `loopctl health`, `loopctl goal create`, `loopctl task add`, `loopctl lease acquire`
 *   - Pre-compiled Node `loopd/dist/server/cli_fallback.js` over UDS
 *   - Warm persistent UDS RPC (1,000 sequential `goal.get` / `task.add` / `lease.acquire`)
 *
 * Benchmark 2 — Multi-Agent Concurrent Write Contention (16, 32, 64 agents × 20 ops):
 *   - Baseline (Old Pattern): real `withFileMutationLock` (`O_EXCL` 25ms-poll + claim fsync)
 *     + SQLite `DatabaseSync` (`journal_mode = DELETE`, `synchronous = FULL`), bounded by 20s cap
 *   - New `loopd` Engine: simultaneous UDS clients hammering live `loopd` Single-Writer
 *     SQLite WAL Group Commit (`task.add` + `budget.spend` + `lease.acquire` mixed workload)
 *
 * Usage:
 *   node scripts/bench_loopd.mjs [--markdown] [--json] [--ci-gate] [--self-test]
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

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const REPO_ROOT = path.resolve(__dirname, "..");

const DEFAULT_CONFIG = {
  format: "markdown",
  ciGate: false,
  selfTest: false,
  skipLegacy: false,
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
      "  --runs <n>              Cold-start CLI iterations per command (default: 25)",
      "  --warm-ops <n>          Warm persistent UDS sequential RPC count (default: 1000)",
      "  --agents <csv>          Contention concurrency tiers (default: 16,32,64)",
      "  --ops-per-agent <n>     Writes per concurrent agent (default: 20)",
      "  --baseline-cap-ms <n>   Safety cap in ms for legacy O_EXCL baseline tier (default: 20000)",
      "  --p95-limit-ms <n>      CI gate P95 threshold in ms (default: 15)",
      "  --flush-ms <n>          loopd WAL group-commit flush window in ms (default: 2)",
      "  --max-batch <n>         loopd WAL max batch size (default: 64)",
      "  --daemon <path>         Path to compiled loopd/dist/server/daemon.js",
      "  --loopctl <path>        Path to compiled Go bin/loopctl binary",
      "  --cli-fallback <path>   Path to compiled loopd/dist/server/cli_fallback.js",
      "  --python <path>         Python executable for legacy loopx CLI",
      "  --skip-legacy           Skip legacy loopx CLI benchmark",
      "  --self-test             Run standalone harness self-test (baseline + mock UDS + stats)",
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
      if (i + 1 >= argv.length) {
        throw new Error(`Missing value for ${arg}`);
      }
      i += 1;
      return argv[i];
    };

    switch (arg) {
      case "--json":
        explicitFormat = "json";
        break;
      case "--markdown":
        explicitFormat = "markdown";
        break;
      case "--ci-gate":
        cfg.ciGate = true;
        break;
      case "--self-test":
        cfg.selfTest = true;
        break;
      case "--skip-legacy":
        cfg.skipLegacy = true;
        break;
      case "--runs":
        cfg.runs = parsePositiveInt(nextValue(), arg);
        break;
      case "--warm-ops":
        cfg.warmOps = parsePositiveInt(nextValue(), arg);
        break;
      case "--agents": {
        const raw = nextValue();
        const parsed = raw
          .split(",")
          .map((part) => parsePositiveInt(part.trim(), arg));
        if (parsed.length === 0) {
          throw new Error("--agents requires at least one concurrency tier");
        }
        cfg.agents = parsed;
        break;
      }
      case "--ops-per-agent":
        cfg.opsPerAgent = parsePositiveInt(nextValue(), arg);
        break;
      case "--baseline-cap-ms":
        cfg.baselineCapMs = parsePositiveInt(nextValue(), arg);
        break;
      case "--p95-limit-ms":
        cfg.p95LimitMs = parsePositiveFloat(nextValue(), arg);
        break;
      case "--flush-ms":
        cfg.flushMs = parsePositiveInt(nextValue(), arg);
        break;
      case "--max-batch":
        cfg.maxBatch = parsePositiveInt(nextValue(), arg);
        break;
      case "--daemon":
        cfg.daemonPath = path.resolve(nextValue());
        break;
      case "--loopctl":
        cfg.loopctlPath = path.resolve(nextValue());
        break;
      case "--cli-fallback":
        cfg.cliFallbackPath = path.resolve(nextValue());
        break;
      case "--python":
        cfg.pythonBin = nextValue();
        break;
      case "-h":
      case "--help":
        cfg.help = true;
        break;
      default:
        throw new Error(`Unknown option: ${arg}`);
    }
  }
  if (explicitFormat) {
    cfg.format = explicitFormat;
  }
  return cfg;
}

// ---------------------------------------------------------------------------
// High-resolution timing & conservative nearest-rank latency statistics
// ---------------------------------------------------------------------------

function hrNowMs(startNs) {
  return Number(process.hrtime.bigint() - startNs) / 1e6;
}

function roundNum(value, decimals = 3) {
  if (value === null || value === undefined || !Number.isFinite(value)) return null;
  const factor = 10 ** decimals;
  return Math.round(value * factor) / factor;
}

/**
 * Nearest-rank percentile on a pre-sorted numeric array.
 * Conservative on small sample counts (e.g. N=25 -> P95 is 24th of 25).
 */
export function nearestRankPercentile(sorted, p) {
  if (sorted.length === 0) return null;
  const idx = Math.min(
    sorted.length - 1,
    Math.max(0, Math.ceil((p / 100) * sorted.length) - 1),
  );
  return sorted[idx];
}

export function summarizeLatencies(samplesMs, errors = 0) {
  if (samplesMs.length === 0) {
    return {
      count: 0,
      errors,
      min_ms: null,
      p50_ms: null,
      p95_ms: null,
      p99_ms: null,
      mean_ms: null,
      max_ms: null,
    };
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
  if (
    numerator === null ||
    denominator === null ||
    !Number.isFinite(numerator) ||
    !Number.isFinite(denominator) ||
    denominator <= 0
  ) {
    return null;
  }
  return roundNum(numerator / denominator, 2);
}

// ---------------------------------------------------------------------------
// Temp Workspace & AF_UNIX-safe Socket Paths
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

  /**
   * Linux AF_UNIX sun_path is capped at 108 bytes (104 on macOS).
   * If TMPDIR makes `<dir>/<name>` exceed 96 bytes, place the socket under /tmp.
   */
  makeSocketPath(dir, filename = "d.sock") {
    const candidate = path.join(dir, filename);
    if (Buffer.byteLength(candidate, "utf8") <= 96) {
      return candidate;
    }
    const shortDir = mkdtempSync(path.join("/tmp", "lb-"));
    this.dirs.push(shortDir);
    return path.join(shortDir, filename);
  }

  cleanup() {
    for (let i = this.dirs.length - 1; i >= 0; i -= 1) {
      try {
        rmSync(this.dirs[i], { recursive: true, force: true });
      } catch {
        // Best-effort cleanup
      }
    }
    this.dirs = [];
  }
}

// ---------------------------------------------------------------------------
// Async Subprocess Runner
// ---------------------------------------------------------------------------

function runProcess(command, args, options = {}) {
  const { cwd = REPO_ROOT, env = process.env, timeoutMs = 15_000 } = options;
  return new Promise((resolve) => {
    const startNs = process.hrtime.bigint();
    const child = spawn(command, args, {
      cwd,
      env,
      stdio: ["ignore", "pipe", "pipe"],
    });
    const stdoutChunks = [];
    const stderrChunks = [];
    let settled = false;
    let timedOut = false;

    const timer = setTimeout(() => {
      timedOut = true;
      try {
        child.kill("SIGKILL");
      } catch {
        // Already exited
      }
    }, timeoutMs);

    child.stdout.on("data", (chunk) => stdoutChunks.push(chunk));
    child.stderr.on("data", (chunk) => stderrChunks.push(chunk));

    child.on("error", (err) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve({
        code: -1,
        signal: null,
        timedOut,
        durationMs: hrNowMs(startNs),
        stdout: Buffer.concat(stdoutChunks).toString("utf8"),
        stderr: `${Buffer.concat(stderrChunks).toString("utf8")}${err.message}`,
        error: err,
      });
    });

    child.on("close", (code, signal) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve({
        code,
        signal,
        timedOut,
        durationMs: hrNowMs(startNs),
        stdout: Buffer.concat(stdoutChunks).toString("utf8"),
        stderr: Buffer.concat(stderrChunks).toString("utf8"),
        error: null,
      });
    });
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
        let newlineIdx = this.buffer.indexOf("\n");
        while (newlineIdx !== -1) {
          const line = this.buffer.slice(0, newlineIdx).trim();
          this.buffer = this.buffer.slice(newlineIdx + 1);
          if (line.length > 0) {
            this.#handleLine(line);
          }
          newlineIdx = this.buffer.indexOf("\n");
        }
      });

      sock.on("error", (err) => {
        clearTimeout(timer);
        if (!connected) {
          reject(err);
        } else {
          this.#rejectAll(err);
        }
      });

      sock.on("close", () => {
        this.closed = true;
        this.#rejectAll(new Error("UDS connection closed"));
      });
    });
  }

  #handleLine(line) {
    let msg;
    try {
      msg = JSON.parse(line);
    } catch {
      return;
    }
    const id = msg?.id;
    if (id === undefined || id === null) return;
    const entry = this.pending.get(String(id));
    if (!entry) return;
    this.pending.delete(String(id));
    clearTimeout(entry.timer);
    if (msg.ok) {
      entry.resolve(msg.result);
    } else {
      const errObj = msg.error ?? {};
      entry.reject(
        new RpcCallError(
          errObj.code ?? "RPC_ERROR",
          errObj.message ?? "Unknown RPC error",
          errObj.details ?? null,
        ),
      );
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
    if (!this.socket || this.closed) {
      return Promise.reject(new Error("UDS client is not connected"));
    }
    const id = `r-${this.nextId++}`;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new Error(`RPC ${method} (${id}) timed out after ${timeoutMs}ms`));
      }, timeoutMs);
      this.pending.set(id, { resolve, reject, timer });
      const payload = `${JSON.stringify({ id, method, params })}\n`;
      this.socket.write(payload, (err) => {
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
      try {
        this.socket.end();
        this.socket.destroy();
      } catch {
        // Ignore close errors
      }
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

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function startLoopdDaemon({ daemonPath, socketPath, dbPath, flushMs, maxBatch }) {
  const args = [
    daemonPath,
    "--socket",
    socketPath,
    "--db",
    dbPath,
    "--flush-ms",
    String(flushMs),
    "--max-batch",
    String(maxBatch),
  ];
  const env = {
    ...process.env,
    LOOPD_SOCKET: socketPath,
    LOOPD_DB: dbPath,
  };
  const child = spawn(process.execPath, args, {
    cwd: REPO_ROOT,
    env,
    stdio: ["ignore", "pipe", "pipe"],
  });

  const stderrLines = [];
  const stdoutLines = [];
  child.stderr.on("data", (chunk) => {
    stderrLines.push(chunk.toString("utf8"));
    if (stderrLines.length > 40) stderrLines.shift();
  });
  child.stdout.on("data", (chunk) => {
    stdoutLines.push(chunk.toString("utf8"));
    if (stdoutLines.length > 40) stdoutLines.shift();
  });

  let exited = false;
  let exitCode = null;
  let exitSignal = null;
  const exitPromise = new Promise((resolve) => {
    child.once("exit", (code, signal) => {
      exited = true;
      exitCode = code;
      exitSignal = signal;
      resolve({ code, signal });
    });
  });

  const handle = {
    child,
    socketPath,
    dbPath,
    async stop() {
      ACTIVE_DAEMONS.delete(handle);
      if (exited) return;
      try {
        await singleUdsCall(socketPath, "system.shutdown", {}, 2_000);
      } catch {
        // Fallback to signals
      }
      const graceful = await Promise.race([
        exitPromise.then(() => true),
        sleep(2_000).then(() => false),
      ]);
      if (!graceful && !exited) {
        try {
          child.kill("SIGTERM");
        } catch {
          // Ignore
        }
        const sigtermDone = await Promise.race([
          exitPromise.then(() => true),
          sleep(2_000).then(() => false),
        ]);
        if (!sigtermDone && !exited) {
          try {
            child.kill("SIGKILL");
          } catch {
            // Ignore
          }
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
      throw new Error(
        `loopd daemon exited early (code=${exitCode}, signal=${exitSignal}): ${stderrLines.join("") || stdoutLines.join("")}`,
      );
    }
    if (existsSync(socketPath)) {
      try {
        const health = await singleUdsCall(socketPath, "system.health", {}, 1_000);
        if (health && (health.status === "ok" || health.ok === true || health.pid)) {
          return handle;
        }
      } catch {
        // Daemon still binding
      }
    }
    await sleep(15);
  }

  await handle.stop();
  throw new Error(
    `Timed out waiting for loopd daemon on ${socketPath}. stderr: ${stderrLines.join("")}`,
  );
}

function extractStorageStats(systemStats) {
  const s = systemStats ?? {};
  const wal = s.storage ?? s.wal ?? s;
  const pick = (...keys) => {
    for (const k of keys) {
      if (wal && wal[k] !== undefined && wal[k] !== null) return wal[k];
      if (s && s[k] !== undefined && s[k] !== null) return s[k];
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
// Legacy `withFileMutationLock` Loader (Real `effect_runtime_io.ts` + faithful fallback)
// ---------------------------------------------------------------------------

async function fallbackWithFileMutationLock(targetPath, operation, timeoutMs = 5_000) {
  const lockPath = `${targetPath}.ts-effect.lock`;
  const token = randomUUID();
  const host = os.hostname().slice(0, 64) || "unknown";
  const deadline = Date.now() + timeoutMs;
  const pollMs = 25;

  let acquired = false;
  while (true) {
    try {
      const handle = await open(lockPath, "wx", 0o600);
      try {
        await handle.writeFile(
          JSON.stringify({ pid: process.pid, token, host }),
          "utf8",
        );
      } finally {
        await handle.close();
      }
      acquired = true;
      break;
    } catch (err) {
      if (err?.code !== "EEXIST") throw err;
      if (Date.now() >= deadline) {
        const timeoutErr = new Error("Timed out waiting for mutation lock");
        timeoutErr.name = "EffectRuntimeLockTimeoutError";
        throw timeoutErr;
      }
      await sleep(Math.min(pollMs, Math.max(1, deadline - Date.now())));
    }
  }

  try {
    return await operation();
  } finally {
    if (acquired) {
      // Faithful claim + fsync + atomic rename release matching effect_runtime_io.ts
      const claimDigest = createHash("sha256").update(token, "utf8").digest("hex");
      const claimPath = `${lockPath}.claim.${claimDigest}`;
      const retiredPath = `${lockPath}.released.${randomUUID()}`;
      let claimed = false;
      try {
        const claimHandle = await open(claimPath, "wx", 0o600);
        try {
          await claimHandle.writeFile(
            JSON.stringify({ pid: process.pid, token, host }),
            "utf8",
          );
          await claimHandle.sync();
          claimed = true;
        } finally {
          await claimHandle.close();
        }
        const raw = await readFile(lockPath, "utf8").catch(() => "");
        const parsed = raw ? JSON.parse(raw) : null;
        if (parsed?.token === token) {
          await rename(lockPath, retiredPath).catch(() => {});
          await rm(retiredPath, { force: true }).catch(() => {});
        }
      } catch {
        await stat(lockPath).catch(() => null);
      } finally {
        if (claimed) {
          await rm(claimPath, { force: true }).catch(() => {});
        }
      }
    }
  }
}

async function loadLegacyMutationLock() {
  const realPath = path.join(REPO_ROOT, "loopx", "control_plane", "effect_runtime_io.ts");
  if (existsSync(realPath)) {
    try {
      const mod = await import(pathToFileURL(realPath).href);
      if (typeof mod.withFileMutationLock === "function") {
        return {
          withFileMutationLock: mod.withFileMutationLock,
          source: "loopx/control_plane/effect_runtime_io.ts (real withFileMutationLock)",
        };
      }
    } catch {
      // Fall through to faithful O_EXCL implementation
    }
  }
  return {
    withFileMutationLock: fallbackWithFileMutationLock,
    source: "inline faithful O_EXCL 25ms-poll + claim fsync (effect_runtime_io.ts absent)",
  };
}

// ---------------------------------------------------------------------------
// Legacy `loopx` Python CLI Discovery
// ---------------------------------------------------------------------------

async function detectLegacyLoopx(explicitPython) {
  if (!existsSync(path.join(REPO_ROOT, "loopx", "cli.py"))) {
    return { available: false, reason: "loopx/cli.py not present in repository" };
  }
  const candidates = [];
  if (explicitPython) candidates.push(explicitPython);
  if (process.env.LOOPX_PYTHON) candidates.push(process.env.LOOPX_PYTHON);
  const companionVenv = "/data/disk/ubuntu/repos/loopx/.venv/bin/python";
  if (existsSync(companionVenv)) candidates.push(companionVenv);
  candidates.push("python3", "python");

  const nodeDir = path.dirname(process.execPath);
  const env = {
    ...process.env,
    PATH: process.env.PATH ? `${nodeDir}${path.delimiter}${process.env.PATH}` : nodeDir,
    PYTHONPATH: REPO_ROOT,
    LOOPX_NODE_BIN: process.env.LOOPX_NODE_BIN || process.execPath,
  };

  for (const py of candidates) {
    for (const modName of ["loopx", "loopx.cli"]) {
      const probe = await runProcess(py, ["-m", modName, "--version"], {
        env,
        timeoutMs: 10_000,
      });
      if (probe.code === 0 && probe.stdout.trim().length > 0) {
        return {
          available: true,
          pythonBin: py,
          moduleName: modName,
          version: probe.stdout.trim(),
          env,
        };
      }
    }
  }
  return { available: false, reason: "No runnable Python environment for loopx.cli found" };
}

// ---------------------------------------------------------------------------
// Benchmark 1: End-to-End CLI Cold-Start Latency & Warm UDS RPC
// ---------------------------------------------------------------------------

async function measureCliCommand({
  name,
  command,
  argsForRun,
  runs,
  env = process.env,
  validate = (res) => res.code === 0,
}) {
  // 1 unmeasured warmup to populate OS page cache while every measured run is a fresh OS process
  const warmup = await runProcess(command, argsForRun(-1), { env });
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
    const res = await runProcess(command, argsForRun(i), { env });
    if (validate(res)) {
      samples.push(res.durationMs);
    } else {
      errors += 1;
    }
  }

  return {
    name,
    status: errors === 0 ? "ok" : "error",
    stats: summarizeLatencies(samples, errors),
    samples,
  };
}

async function runLegacyCliBenchmarks(cfg, tracker) {
  if (cfg.skipLegacy) {
    return { status: "skipped", reason: "--skip-legacy flag set", commands: {} };
  }
  const detected = await detectLegacyLoopx(cfg.pythonBin);
  if (!detected.available) {
    return { status: "skipped", reason: detected.reason, commands: {} };
  }

  const workDir = tracker.makeDir("lb-leg-");
  const rtDir = path.join(workDir, "rt");
  const knowDir = path.join(workDir, "know");
  const regPath = path.join(workDir, "reg.json");
  mkdirSync(rtDir, { recursive: true });
  mkdirSync(knowDir, { recursive: true });

  const py = detected.pythonBin;
  const mod = detected.moduleName;
  const env = detected.env;
  const commands = {};

  commands.help = await measureCliCommand({
    name: "loopx --help",
    command: py,
    argsForRun: () => ["-m", mod, "--help"],
    runs: cfg.runs,
    env,
  });

  commands.todo_help = await measureCliCommand({
    name: "loopx todo --help",
    command: py,
    argsForRun: () => ["-m", mod, "todo", "--help"],
    runs: cfg.runs,
    env,
  });

  commands.doctor_json = await measureCliCommand({
    name: "loopx doctor --format json",
    command: py,
    argsForRun: () => [
      "-m",
      mod,
      "--runtime-root",
      rtDir,
      "--registry",
      regPath,
      "--format",
      "json",
      "doctor",
    ],
    runs: cfg.runs,
    env,
    validate: (res) => {
      if (res.code !== 0 && res.code !== 1) return false;
      try {
        const parsed = JSON.parse(res.stdout);
        return typeof parsed === "object" && parsed !== null && "python" in parsed;
      } catch {
        return false;
      }
    },
  });

  // Seed one isolated temp goal for real stateful `loopx todo add` measurements
  const seed = await runProcess(
    py,
    [
      "-m",
      mod,
      "--runtime-root",
      rtDir,
      "--registry",
      regPath,
      "--format",
      "json",
      "project",
      "register",
      "--project-id",
      "bench-proj",
      "--project-kind",
      "work",
      "--knowledge-root",
      knowDir,
      "--goal-id",
      "bench-goal",
      "--objective",
      "Benchmark goal",
      "--acceptance",
      "benchmark passes",
      "--next-effect",
      "add bench todos",
      "--stop-condition",
      "benchmark done",
    ],
    { env },
  );

  let seedOk = false;
  if (seed.code === 0) {
    try {
      seedOk = JSON.parse(seed.stdout)?.ok === true;
    } catch {
      seedOk = false;
    }
  }

  if (seedOk) {
    commands.todo_add = await measureCliCommand({
      name: "loopx todo add (stateful)",
      command: py,
      argsForRun: (i) => [
        "-m",
        mod,
        "--runtime-root",
        rtDir,
        "--registry",
        regPath,
        "--format",
        "json",
        "todo",
        "add",
        "--goal-id",
        "bench-goal",
        "--role",
        "agent",
        "--text",
        `bench legacy todo ${i}`,
      ],
      runs: cfg.runs,
      env,
      validate: (res) => {
        if (res.code !== 0) return false;
        try {
          return JSON.parse(res.stdout)?.ok === true;
        } catch {
          return false;
        }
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

  // Strip raw sample arrays before returning report data
  for (const entry of Object.values(commands)) {
    delete entry.samples;
  }

  return {
    status: "ok",
    python_bin: py,
    module: mod,
    version: detected.version,
    commands,
  };
}

/**
 * Helper to detect/build exact CLI args for Go `loopctl` subcommands.
 * Probes `--help` if needed, using canonical flags aligned with `cmd/loopctl/`.
 */
function buildLoopctlBenchCommands(socketPath, goalId) {
  return [
    {
      key: "health",
      name: "loopctl health",
      argsForRun: () => ["--socket", socketPath, "health"],
    },
    {
      key: "goal_create",
      name: "loopctl goal create",
      argsForRun: (i) => [
        "--socket",
        socketPath,
        "goal",
        "create",
        "--title",
        `Bench Goal ${i}`,
      ],
    },
    {
      key: "task_add",
      name: "loopctl task add",
      argsForRun: (i) => [
        "--socket",
        socketPath,
        "task",
        "add",
        "--goal-id",
        goalId,
        "--title",
        `Bench Task ${i}`,
      ],
    },
    {
      key: "lease_acquire",
      name: "loopctl lease acquire",
      argsForRun: (i) => [
        "--socket",
        socketPath,
        "lease",
        "acquire",
        "--resource",
        `bench:res:${i}`,
        "--owner",
        "bench-cli",
        "--ttl-ms",
        "30000",
      ],
    },
  ];
}

async function runWarmUdsBenchmark(socketPath, goalId, warmOps) {
  const client = new UdsRpcClient(socketPath);
  await client.connect(5_000);

  try {
    // 10 unmeasured warmup calls to warm V8 JIT & SQLite prepared statements
    for (let w = 0; w < 10; w += 1) {
      await client.call("goal.get", { id: goalId });
    }

    const allSamples = [];
    const byMethod = {
      "goal.get": [],
      "task.add": [],
      "lease.acquire": [],
    };
    let errors = 0;
    let busyErrors = 0;

    const totalStartNs = process.hrtime.bigint();
    for (let i = 0; i < warmOps; i += 1) {
      const kind = i % 3;
      const t0 = process.hrtime.bigint();
      try {
        if (kind === 0) {
          await client.call("goal.get", { id: goalId });
          const dt = hrNowMs(t0);
          allSamples.push(dt);
          byMethod["goal.get"].push(dt);
        } else if (kind === 1) {
          await client.call("task.add", {
            goal_id: goalId,
            title: `warm-task-${i}`,
          });
          const dt = hrNowMs(t0);
          allSamples.push(dt);
          byMethod["task.add"].push(dt);
        } else {
          await client.call("lease.acquire", {
            resource_key: `warm:lease:${i}`,
            owner: "warm-bench",
            ttl_ms: 30_000,
          });
          const dt = hrNowMs(t0);
          allSamples.push(dt);
          byMethod["lease.acquire"].push(dt);
        }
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
  const legacy = await runLegacyCliBenchmarks(cfg, tracker);

  const daemonExists = existsSync(cfg.daemonPath);
  const loopctlExists = existsSync(cfg.loopctlPath);
  const fallbackExists = existsSync(cfg.cliFallbackPath);

  if (!daemonExists) {
    return {
      runs_per_command: cfg.runs,
      warm_ops: cfg.warmOps,
      legacy_loopx: legacy,
      loopctl_go: {
        status: "skipped",
        reason: `Compiled daemon missing at ${cfg.daemonPath}`,
        commands: {},
      },
      cli_fallback_node: {
        status: "skipped",
        reason: `Compiled daemon missing at ${cfg.daemonPath}`,
        commands: {},
      },
      warm_uds: {
        status: "skipped",
        reason: `Compiled daemon missing at ${cfg.daemonPath}`,
      },
      daemon_stats: null,
      speedups: {},
    };
  }

  const workDir = tracker.makeDir("lb-b1-");
  const dbPath = path.join(workDir, "b1.sqlite");
  const socketPath = tracker.makeSocketPath(workDir, "b1.sock");

  const daemon = await startLoopdDaemon({
    daemonPath: cfg.daemonPath,
    socketPath,
    dbPath,
    flushMs: cfg.flushMs,
    maxBatch: cfg.maxBatch,
  });

  try {
    // Seed a goal on the live daemon for task.add / goal.get calls
    const seededGoal = await singleUdsCall(socketPath, "goal.create", {
      title: "Benchmark 1 Seed Goal",
    });
    const goalId = seededGoal?.id ?? seededGoal?.goal?.id;
    if (typeof goalId !== "string" || goalId.length === 0) {
      throw new Error(
        `Unexpected goal.create response (missing id): ${JSON.stringify(seededGoal)}`,
      );
    }

    const validateJsonExitZero = (r) => {
      if (r.code !== 0) return false;
      const out = r.stdout.trim();
      if (out.length === 0) return false;
      try {
        JSON.parse(out);
        return true;
      } catch {
        return false;
      }
    };

    // 1b. Compiled Go `bin/loopctl` over UDS
    let loopctlResult;
    if (!loopctlExists) {
      loopctlResult = {
        status: "skipped",
        reason: `Compiled Go binary missing at ${cfg.loopctlPath}`,
        commands: {},
        aggregate: summarizeLatencies([], 0),
      };
    } else {
      const cmdSpecs = buildLoopctlBenchCommands(socketPath, goalId);
      const commands = {};
      const aggregateSamples = [];
      let totalErrors = 0;
      const env = { ...process.env, LOOPD_SOCKET: socketPath };

      for (const spec of cmdSpecs) {
        const res = await measureCliCommand({
          name: spec.name,
          command: cfg.loopctlPath,
          argsForRun: spec.argsForRun,
          runs: cfg.runs,
          env,
          validate: validateJsonExitZero,
        });
        if (res.samples) {
          for (const s of res.samples) aggregateSamples.push(s);
          delete res.samples;
        }
        totalErrors += res.stats.errors;
        commands[spec.key] = res;
      }

      const anySkipped = Object.values(commands).some((c) => c.status === "skipped");
      loopctlResult = {
        status: totalErrors === 0 && !anySkipped ? "ok" : "error",
        binary: cfg.loopctlPath,
        commands,
        aggregate: summarizeLatencies(aggregateSamples, totalErrors),
      };
    }

    // 1c. Pre-compiled Node `loopd/dist/server/cli_fallback.js` over UDS
    let fallbackResult;
    if (!fallbackExists) {
      fallbackResult = {
        status: "skipped",
        reason: `Pre-compiled cli_fallback.js missing at ${cfg.cliFallbackPath}`,
        commands: {},
      };
    } else {
      const env = { ...process.env, LOOPD_SOCKET: socketPath };
      const commands = {};

      commands.health = await measureCliCommand({
        name: "cli_fallback system.health",
        command: process.execPath,
        argsForRun: () => [
          cfg.cliFallbackPath,
          "--socket",
          socketPath,
          "system.health",
          "{}",
        ],
        runs: cfg.runs,
        env,
        validate: validateJsonExitZero,
      });
      delete commands.health.samples;

      commands.task_add = await measureCliCommand({
        name: "cli_fallback task.add",
        command: process.execPath,
        argsForRun: (i) => [
          cfg.cliFallbackPath,
          "--socket",
          socketPath,
          "task.add",
          JSON.stringify({ goal_id: goalId, title: `Fallback Task ${i}` }),
        ],
        runs: cfg.runs,
        env,
        validate: validateJsonExitZero,
      });
      delete commands.task_add.samples;

      fallbackResult = {
        status:
          commands.health.status === "ok" && commands.task_add.status === "ok"
            ? "ok"
            : "error",
        script: cfg.cliFallbackPath,
        commands,
      };
    }

    // 1d. Warm persistent UDS RPC (1,000 sequential calls)
    const warmUds = await runWarmUdsBenchmark(socketPath, goalId, cfg.warmOps);

    // Collect live daemon stats before shutdown
    const rawStats = await singleUdsCall(socketPath, "system.stats", {});
    const daemonStats = extractStorageStats(rawStats);

    // Compute exact honest speedup multipliers
    const legHelpP95 = legacy.commands?.help?.stats?.p95_ms ?? null;
    const legTodoAddP95 = legacy.commands?.todo_add?.stats?.p95_ms ?? null;
    const legRepresentativeP95 = legTodoAddP95 ?? legHelpP95;

    const loopctlHealthP95 = loopctlResult.commands?.health?.stats?.p95_ms ?? null;
    const loopctlTaskAddP95 = loopctlResult.commands?.task_add?.stats?.p95_ms ?? null;
    const loopctlAllP95 = loopctlResult.aggregate?.p95_ms ?? null;
    const warmAllP95 = warmUds.combined?.p95_ms ?? null;
    const warmReadP95 = warmUds.by_method?.["goal.get"]?.p95_ms ?? null;

    const speedups = {
      legacy_help_vs_loopctl_health_p95: computeSpeedup(legHelpP95, loopctlHealthP95),
      legacy_todo_add_vs_loopctl_task_add_p95: computeSpeedup(
        legTodoAddP95,
        loopctlTaskAddP95,
      ),
      legacy_vs_loopctl_all_p95: computeSpeedup(legRepresentativeP95, loopctlAllP95),
      legacy_vs_warm_uds_p95: computeSpeedup(legRepresentativeP95, warmAllP95),
      legacy_vs_warm_uds_read_p95: computeSpeedup(legRepresentativeP95, warmReadP95),
    };

    return {
      runs_per_command: cfg.runs,
      warm_ops: cfg.warmOps,
      legacy_loopx: legacy,
      loopctl_go: loopctlResult,
      cli_fallback_node: fallbackResult,
      warm_uds: warmUds,
      daemon_stats: daemonStats,
      speedups,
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
    CREATE TABLE bench_tasks (
      id TEXT PRIMARY KEY,
      goal_id TEXT NOT NULL,
      title TEXT NOT NULL,
      created_at_ms INTEGER NOT NULL
    );
    CREATE TABLE bench_budgets (
      goal_id TEXT PRIMARY KEY,
      limit_units INTEGER NOT NULL,
      spent_units INTEGER NOT NULL,
      updated_at_ms INTEGER NOT NULL
    );
    CREATE TABLE bench_budget_entries (
      effect_id TEXT PRIMARY KEY,
      goal_id TEXT NOT NULL,
      units INTEGER NOT NULL,
      created_at_ms INTEGER NOT NULL
    );
    CREATE TABLE bench_leases (
      resource_key TEXT PRIMARY KEY,
      owner TEXT NOT NULL,
      fencing_token INTEGER NOT NULL,
      expires_at_ms INTEGER NOT NULL
    );
    INSERT INTO bench_budgets (goal_id, limit_units, spent_units, updated_at_ms)
    VALUES ('bench-goal', 10000000, 0, ${Date.now()});
  `);
  db.close();
}

export async function runLegacyContentionTier({
  agents,
  opsPerAgent,
  capMs,
  tracker,
  lockProvider,
}) {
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
      const insertTask = db.prepare(
        "INSERT INTO bench_tasks (id, goal_id, title, created_at_ms) VALUES (?, ?, ?, ?)",
      );
      const debitBudget = db.prepare(
        "UPDATE bench_budgets SET spent_units = spent_units + ?, updated_at_ms = ? WHERE goal_id = ?",
      );
      const insertEntry = db.prepare(
        "INSERT INTO bench_budget_entries (effect_id, goal_id, units, created_at_ms) VALUES (?, ?, ?, ?)",
      );
      const upsertLease = db.prepare(`
        INSERT INTO bench_leases (resource_key, owner, fencing_token, expires_at_ms)
        VALUES (?, ?, 1, ?)
        ON CONFLICT(resource_key) DO UPDATE SET
          owner = excluded.owner,
          fencing_token = bench_leases.fencing_token + 1,
          expires_at_ms = excluded.expires_at_ms
      `);

      try {
        for (let opIdx = 0; opIdx < opsPerAgent; opIdx += 1) {
          const remainingMs = deadlineMs - performance.now();
          if (remainingMs <= 50) {
            capped = true;
            break;
          }
          const opStartNs = process.hrtime.bigint();
          const kind = opIdx % 3;
          try {
            await lockProvider.withFileMutationLock(
              dbPath,
              async () => {
                const now = Date.now();
                db.exec("BEGIN IMMEDIATE");
                try {
                  if (kind === 0) {
                    insertTask.run(
                      `t-${agentIdx}-${opIdx}`,
                      "bench-goal",
                      `Legacy Task ${agentIdx}:${opIdx}`,
                      now,
                    );
                  } else if (kind === 1) {
                    debitBudget.run(1, now, "bench-goal");
                    insertEntry.run(
                      `eff-${agentIdx}-${opIdx}`,
                      "bench-goal",
                      1,
                      now,
                    );
                  } else {
                    upsertLease.run(
                      `res-${agentIdx}-${opIdx}`,
                      `agent-${agentIdx}`,
                      now + 30_000,
                    );
                  }
                  db.exec("COMMIT");
                } catch (txErr) {
                  try {
                    db.exec("ROLLBACK");
                  } catch {
                    // Ignore rollback error
                  }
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
              if (performance.now() >= deadlineMs - 50) {
                capped = true;
                break;
              }
            } else if (isBusyRpcError(err)) {
              busyErrors += 1;
            } else {
              otherErrors += 1;
            }
          }
        }
      } finally {
        db.close();
      }
    }),
  );

  const wallMs = hrNowMs(startNs);
  return {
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

  const daemon = await startLoopdDaemon({
    daemonPath: cfg.daemonPath,
    socketPath,
    dbPath,
    flushMs: cfg.flushMs,
    maxBatch: cfg.maxBatch,
  });

  const clients = [];
  try {
    // Seed goal & generous budget before the contention burst
    const seededGoal = await singleUdsCall(socketPath, "goal.create", {
      title: `Contention Goal (${agents} agents)`,
    });
    const goalId = seededGoal?.id ?? seededGoal?.goal?.id;
    if (typeof goalId !== "string" || goalId.length === 0) {
      throw new Error(
        `Unexpected goal.create response (missing id): ${JSON.stringify(seededGoal)}`,
      );
    }
    await singleUdsCall(socketPath, "budget.configure", {
      goal_id: goalId,
      limit_units: 10_000_000,
    });

    // Connect all N simultaneous UDS clients before starting the clock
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
              await client.call("task.add", {
                goal_id: goalId,
                title: `c-${agents}-a${agentIdx}-o${opIdx}`,
              });
            } else if (kind === 1) {
              await client.call("budget.spend", {
                goal_id: goalId,
                effect_id: `eff-${agents}-${agentIdx}-${opIdx}`,
                todo_id: `todo-${agentIdx}-${opIdx}`,
                units: 1,
              });
            } else {
              await client.call("lease.acquire", {
                resource_key: `c:${agents}:${agentIdx}:${opIdx}`,
                owner: `agent-${agentIdx}`,
                ttl_ms: 30_000,
              });
            }
            latencies.push(hrNowMs(opStartNs));
            completedOps += 1;
          } catch (err) {
            failedOps += 1;
            if (isBusyRpcError(err)) clientBusyErrors += 1;
            if (!firstErrorSample) {
              firstErrorSample = `${err.code ?? err.name}: ${err.message}`;
            }
          }
        }
      }),
    );
    const wallMs = hrNowMs(startNs);

    const rawStats = await singleUdsCall(socketPath, "system.stats", {});
    const walStats = extractStorageStats(rawStats);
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
  const lockProvider = await loadLegacyMutationLock();
  const daemonExists = existsSync(cfg.daemonPath);
  const tiers = [];

  for (const agents of cfg.agents) {
    const baseline = await runLegacyContentionTier({
      agents,
      opsPerAgent: cfg.opsPerAgent,
      capMs: cfg.baselineCapMs,
      tracker,
      lockProvider,
    });

    let loopd;
    if (!daemonExists) {
      loopd = {
        status: "skipped",
        reason: `Compiled daemon missing at ${cfg.daemonPath}`,
        agents,
        ops_per_agent: cfg.opsPerAgent,
        planned_ops: agents * cfg.opsPerAgent,
        completed_ops: 0,
        failed_ops: 0,
        wall_ms: null,
        ops_per_sec: null,
        busy_errors: 0,
        avg_batch_size: null,
        max_batch_size: null,
        latency: summarizeLatencies([], 0),
      };
    } else {
      loopd = await runLoopdContentionTier({
        agents,
        opsPerAgent: cfg.opsPerAgent,
        cfg,
        tracker,
      });
    }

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
    baseline_cap_ms: cfg.baselineCapMs,
    lock_implementation: lockProvider.source,
    tiers,
  };
}

// ---------------------------------------------------------------------------
// CI Latency & Reliability Gate Evaluation
// ---------------------------------------------------------------------------

export function evaluateCiGate(report, p95LimitMs = 15.0) {
  const failures = [];
  const b1 = report.benchmark_1_cold_start;
  const b2 = report.benchmark_2_contention;

  // 1. Go `loopctl` must have executed cleanly and meet P95 < p95LimitMs
  const loopctl = b1?.loopctl_go;
  if (!loopctl || loopctl.status === "skipped") {
    failures.push(
      `loopctl benchmark did not run: ${loopctl?.reason ?? "missing"}`,
    );
  } else {
    const healthP95 = loopctl.commands?.health?.stats?.p95_ms;
    const aggP95 = loopctl.aggregate?.p95_ms;
    const aggErrors = loopctl.aggregate?.errors ?? 0;

    if (loopctl.status !== "ok" || aggErrors > 0) {
      failures.push(`loopctl had ${aggErrors} failed command(s) (status=${loopctl.status})`);
    }
    if (healthP95 === null || healthP95 === undefined) {
      failures.push("loopctl health P95 missing");
    } else if (healthP95 >= p95LimitMs) {
      failures.push(
        `loopctl health UDS P95 ${healthP95} ms >= ${p95LimitMs} ms gate`,
      );
    }
    if (aggP95 === null || aggP95 === undefined) {
      failures.push("loopctl aggregate UDS P95 missing");
    } else if (aggP95 >= p95LimitMs) {
      failures.push(
        `loopctl aggregate UDS P95 ${aggP95} ms >= ${p95LimitMs} ms gate`,
      );
    }
  }

  if (b1?.warm_uds && b1.warm_uds.status !== "skipped") {
    const warmErrs = b1.warm_uds.combined?.errors ?? 0;
    if (warmErrs > 0) {
      failures.push(`warm UDS benchmark had ${warmErrs} RPC error(s)`);
    }
  }

  // 2. Zero SQLITE_BUSY errors across all daemon runs
  let totalBusyErrors = 0;
  totalBusyErrors += b1?.daemon_stats?.busy_errors ?? 0;
  totalBusyErrors += b1?.warm_uds?.busy_errors ?? 0;
  if (b2?.tiers) {
    for (const tier of b2.tiers) {
      const ld = tier.loopd_wal_group_commit;
      if (!ld || ld.status === "skipped") {
        failures.push(
          `loopd contention tier (${tier.agents} agents) did not run: ${ld?.reason ?? "missing"}`,
        );
      } else {
        totalBusyErrors += ld.busy_errors ?? 0;
        if ((ld.failed_ops ?? 0) > 0) {
          failures.push(
            `loopd ${tier.agents}-agent tier had ${ld.failed_ops} failed write(s)`,
          );
        }
      }
    }
  }
  if (totalBusyErrors > 0) {
    failures.push(`Observed ${totalBusyErrors} SQLITE_BUSY error(s) (limit: 0)`);
  }

  return {
    passed: failures.length === 0,
    p95_limit_ms: p95LimitMs,
    loopctl_health_p95_ms: loopctl?.commands?.health?.stats?.p95_ms ?? null,
    loopctl_aggregate_p95_ms: loopctl?.aggregate?.p95_ms ?? null,
    total_busy_errors: totalBusyErrors,
    failures,
  };
}

// ---------------------------------------------------------------------------
// Markdown Formatter (Publication-Ready for README.md Scoreboard)
// ---------------------------------------------------------------------------

function fmtMs(v) {
  return v === null || v === undefined ? "N/A" : `${v.toFixed(2)} ms`;
}

function fmtOps(v) {
  return v === null || v === undefined ? "N/A" : `${v.toFixed(1)} ops/s`;
}

function fmtSpeedup(v) {
  return v === null || v === undefined ? "N/A" : `**${v.toFixed(1)}x**`;
}

export function formatMarkdown(report) {
  const lines = [];
  const env = report.environment;
  const b1 = report.benchmark_1_cold_start;
  const b2 = report.benchmark_2_contention;
  const gate = report.ci_gate;

  lines.push("## `loopd` Head-to-Head Benchmark Results");
  lines.push("");
  lines.push(
    `- **Host**: ${env.platform}/${env.arch} · ${env.cpu_count} vCPU (${env.cpu_model}) · Node ${env.node_version}`,
  );
  lines.push(
    `- **Timestamp**: ${report.timestamp} · **Methodology**: nearest-rank percentiles, 1 warmup + ${b1.runs_per_command} cold runs/command, ${b1.warm_ops} sequential warm UDS RPCs`,
  );
  lines.push("");

  // Benchmark 1 Table
  lines.push("### Benchmark 1 — End-to-End CLI Cold-Start & Warm UDS Latency");
  lines.push("");
  lines.push("| Surface / Command | Runs | P50 | P95 | P99 | Mean | Status |");
  lines.push("|---|---:|---:|---:|---:|---:|---|");

  const pushCmdRow = (label, entry) => {
    if (!entry) return;
    if (entry.status === "skipped") {
      lines.push(`| ${label} | 0 | N/A | N/A | N/A | N/A | skipped (${entry.reason}) |`);
      return;
    }
    const s = entry.stats;
    lines.push(
      `| ${label} | ${s.count} | ${fmtMs(s.p50_ms)} | ${fmtMs(s.p95_ms)} | ${fmtMs(s.p99_ms)} | ${fmtMs(s.mean_ms)} | ${entry.status} |`,
    );
  };

  if (b1.legacy_loopx?.status === "ok") {
    pushCmdRow("Legacy `loopx --help`", b1.legacy_loopx.commands.help);
    pushCmdRow("Legacy `loopx todo --help`", b1.legacy_loopx.commands.todo_help);
    pushCmdRow("Legacy `loopx doctor --format json`", b1.legacy_loopx.commands.doctor_json);
    pushCmdRow("Legacy `loopx todo add` (stateful)", b1.legacy_loopx.commands.todo_add);
  } else {
    lines.push(
      `| Legacy \`loopx\` CLI | 0 | N/A | N/A | N/A | N/A | skipped (${b1.legacy_loopx?.reason ?? "unavailable"}) |`,
    );
  }

  if (b1.loopctl_go?.status !== "skipped") {
    pushCmdRow("Go `loopctl health` (UDS)", b1.loopctl_go.commands.health);
    pushCmdRow("Go `loopctl goal create` (UDS)", b1.loopctl_go.commands.goal_create);
    pushCmdRow("Go `loopctl task add` (UDS)", b1.loopctl_go.commands.task_add);
    pushCmdRow("Go `loopctl lease acquire` (UDS)", b1.loopctl_go.commands.lease_acquire);
    const agg = b1.loopctl_go.aggregate;
    lines.push(
      `| **Go \`loopctl\` (All UDS Commands)** | **${agg.count}** | **${fmtMs(agg.p50_ms)}** | **${fmtMs(agg.p95_ms)}** | **${fmtMs(agg.p99_ms)}** | **${fmtMs(agg.mean_ms)}** | **${b1.loopctl_go.status}** |`,
    );
  } else {
    lines.push(
      `| Go \`loopctl\` (UDS) | 0 | N/A | N/A | N/A | N/A | skipped (${b1.loopctl_go.reason}) |`,
    );
  }

  if (b1.cli_fallback_node?.status !== "skipped") {
    pushCmdRow("Node `cli_fallback.js system.health` (UDS)", b1.cli_fallback_node.commands.health);
    pushCmdRow("Node `cli_fallback.js task.add` (UDS)", b1.cli_fallback_node.commands.task_add);
  }

  if (b1.warm_uds?.status && b1.warm_uds.status !== "skipped") {
    const wc = b1.warm_uds.combined;
    lines.push(
      `| **Warm Persistent UDS (${b1.warm_uds.ops} mixed RPCs)** | **${wc.count}** | **${fmtMs(wc.p50_ms)}** | **${fmtMs(wc.p95_ms)}** | **${fmtMs(wc.p99_ms)}** | **${fmtMs(wc.mean_ms)}** | **${fmtOps(b1.warm_uds.ops_per_sec)}** |`,
    );
    for (const method of ["goal.get", "task.add", "lease.acquire"]) {
      const ms = b1.warm_uds.by_method?.[method];
      if (ms) {
        lines.push(
          `| Warm UDS \`${method}\` | ${ms.count} | ${fmtMs(ms.p50_ms)} | ${fmtMs(ms.p95_ms)} | ${fmtMs(ms.p99_ms)} | ${fmtMs(ms.mean_ms)} | ok |`,
        );
      }
    }
  }

  if (b1.speedups && Object.values(b1.speedups).some((v) => v !== null)) {
    lines.push("");
    lines.push("**Measured Cold-Start & RPC Speedups (P95):**");
    if (b1.speedups.legacy_help_vs_loopctl_health_p95 !== null) {
      lines.push(
        `- \`loopx --help\` vs Go \`loopctl health\`: ${fmtSpeedup(b1.speedups.legacy_help_vs_loopctl_health_p95)} faster`,
      );
    }
    if (b1.speedups.legacy_todo_add_vs_loopctl_task_add_p95 !== null) {
      lines.push(
        `- \`loopx todo add\` vs Go \`loopctl task add\`: ${fmtSpeedup(b1.speedups.legacy_todo_add_vs_loopctl_task_add_p95)} faster`,
      );
    }
    if (b1.speedups.legacy_vs_loopctl_all_p95 !== null) {
      lines.push(
        `- Legacy \`loopx\` vs Go \`loopctl\` (aggregate UDS): ${fmtSpeedup(b1.speedups.legacy_vs_loopctl_all_p95)} faster`,
      );
    }
    if (b1.speedups.legacy_vs_warm_uds_p95 !== null) {
      lines.push(
        `- Legacy \`loopx\` vs Warm Persistent UDS (mixed): ${fmtSpeedup(b1.speedups.legacy_vs_warm_uds_p95)} faster`,
      );
    }
    if (b1.speedups.legacy_vs_warm_uds_read_p95 !== null) {
      lines.push(
        `- Legacy \`loopx\` vs Warm Persistent UDS (\`goal.get\` read): ${fmtSpeedup(b1.speedups.legacy_vs_warm_uds_read_p95)} faster`,
      );
    }
  }

  // Benchmark 2 Table
  lines.push("");
  lines.push(
    `### Benchmark 2 — Multi-Agent Concurrent Write Contention (${b2.ops_per_agent} ops/agent, mixed task/budget/lease)`,
  );
  lines.push("");
  lines.push(`- **Legacy Baseline Lock**: \`${b2.lock_implementation}\` + SQLite \`journal_mode=DELETE, synchronous=FULL\` (${b2.baseline_cap_ms / 1000}s safety cap)`);
  lines.push(
    `- **New \`loopd\` Engine**: Single-Writer SQLite WAL Group Commit (\`journal_mode=WAL, synchronous=NORMAL\`, zero external file locks)`,
  );
  lines.push("");
  lines.push(
    "| Agents (Ops) | Engine | Completed | Wall Time | Throughput | P50 | P95 | Avg / Max Batch | `SQLITE_BUSY` | Speedup |",
  );
  lines.push("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|");

  for (const tier of b2.tiers) {
    const old = tier.baseline_o_excl;
    const nw = tier.loopd_wal_group_commit;
    const oldDone = old.capped
      ? `${old.completed_ops}/${old.planned_ops} (capped)`
      : `${old.completed_ops}/${old.planned_ops}`;
    lines.push(
      `| ${tier.agents} (${tier.planned_ops}) | Legacy \`O_EXCL\` + FULL | ${oldDone} | ${fmtMs(old.wall_ms)} | ${fmtOps(old.ops_per_sec)} | ${fmtMs(old.latency.p50_ms)} | ${fmtMs(old.latency.p95_ms)} | 1.0 / 1 | ${old.busy_errors} | 1.0x |`,
    );
    if (nw.status === "skipped") {
      lines.push(
        `| ${tier.agents} (${tier.planned_ops}) | **\`loopd\` WAL Group Commit** | skipped | N/A | N/A | N/A | N/A | N/A | 0 | N/A |`,
      );
    } else {
      const batchCol =
        nw.avg_batch_size !== null && nw.max_batch_size !== null
          ? `${nw.avg_batch_size.toFixed(1)} / ${nw.max_batch_size}`
          : "N/A";
      lines.push(
        `| ${tier.agents} (${tier.planned_ops}) | **\`loopd\` WAL Group Commit** | **${nw.completed_ops}/${nw.planned_ops}** | **${fmtMs(nw.wall_ms)}** | **${fmtOps(nw.ops_per_sec)}** | **${fmtMs(nw.latency.p50_ms)}** | **${fmtMs(nw.latency.p95_ms)}** | **${batchCol}** | **${nw.busy_errors}** | ${fmtSpeedup(tier.throughput_speedup)} |`,
      );
    }
  }

  // CI Gate Summary
  lines.push("");
  lines.push("### CI Latency & Reliability Gate");
  lines.push("");
  const verdict = gate.passed ? "PASS" : "FAIL";
  lines.push(
    `- **Verdict**: **${verdict}** (threshold: \`loopctl\` UDS P95 < ${gate.p95_limit_ms} ms, \`SQLITE_BUSY\` == 0)`,
  );
  lines.push(
    `- **Measured**: \`loopctl health\` P95 = ${fmtMs(gate.loopctl_health_p95_ms)}, \`loopctl\` aggregate P95 = ${fmtMs(gate.loopctl_aggregate_p95_ms)}, total \`SQLITE_BUSY\` = ${gate.total_busy_errors}`,
  );
  if (gate.failures.length > 0) {
    for (const reason of gate.failures) {
      lines.push(`- **Gate Failure**: ${reason}`);
    }
  }
  lines.push("");
  return lines.join("\n");
}

// ---------------------------------------------------------------------------
// Standalone Harness Self-Test (--self-test)
// ---------------------------------------------------------------------------

async function runSelfTest(tracker) {
  const workDir = tracker.makeDir("lb-selftest-");
  const socketPath = tracker.makeSocketPath(workDir, "mock.sock");

  // 1. Verify stats & nearest-rank percentile math
  const sampleStats = summarizeLatencies([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
  if (sampleStats.p50_ms !== 5 || sampleStats.p95_ms !== 10 || sampleStats.min_ms !== 1) {
    throw new Error(`Stats math mismatch: ${JSON.stringify(sampleStats)}`);
  }

  // 2. Spin up a real in-process NDJSON-over-UDS server to test UdsRpcClient + warm UDS path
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
          let result = { ok: true };
          if (req.method === "system.health") {
            result = { status: "ok", pid: process.pid, protocol_version: "v1" };
          } else if (req.method === "system.stats") {
            result = {
              batchesCommitted: Math.max(1, Math.ceil(opsCount / 8)),
              opsCommitted: opsCount,
              avgBatchSize: 8,
              maxBatchSize: 16,
              busyErrors: 0,
              walMode: "wal",
              synchronous: "NORMAL",
            };
          } else if (req.method === "goal.create") {
            result = { id: "g-selftest", title: req.params?.title ?? "t", status: "draft" };
          } else if (req.method === "goal.get") {
            result = { id: req.params?.id ?? "g-selftest", status: "draft" };
          } else if (req.method === "task.add") {
            result = { id: `task-${opsCount}`, goal_id: req.params?.goal_id };
          } else if (req.method === "lease.acquire") {
            result = {
              resource_key: req.params?.resource_key,
              owner: req.params?.owner,
              fencing_token: opsCount,
            };
          }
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
    if (health.status !== "ok") {
      throw new Error(`Unexpected mock health response: ${JSON.stringify(health)}`);
    }
    const warm = await runWarmUdsBenchmark(socketPath, "g-selftest", 60);
    if (warm.status !== "ok" || warm.combined.count !== 60) {
      throw new Error(`Warm UDS self-test failed: ${JSON.stringify(warm)}`);
    }

    // 3. Test real O_EXCL + SQLite FULL baseline micro-tier (4 agents × 5 ops = 20 writes)
    const lockProvider = await loadLegacyMutationLock();
    const baseline = await runLegacyContentionTier({
      agents: 4,
      opsPerAgent: 5,
      capMs: 10_000,
      tracker,
      lockProvider,
    });
    if (baseline.completed_ops !== 20 || baseline.other_errors !== 0) {
      throw new Error(`Baseline self-test failed: ${JSON.stringify(baseline)}`);
    }

    // 4. Verify CI Gate pass and fail paths + Markdown/JSON renderers
    const syntheticReport = {
      timestamp: new Date().toISOString(),
      environment: collectEnvironment(),
      benchmark_1_cold_start: {
        runs_per_command: 25,
        warm_ops: 60,
        legacy_loopx: { status: "skipped", reason: "self-test", commands: {} },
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
        speedups: {},
      },
      benchmark_2_contention: {
        ops_per_agent: 5,
        baseline_cap_ms: 10_000,
        lock_implementation: lockProvider.source,
        tiers: [
          {
            agents: 4,
            ops_per_agent: 5,
            planned_ops: 20,
            baseline_o_excl: baseline,
            loopd_wal_group_commit: {
              status: "ok",
              agents: 4,
              ops_per_agent: 5,
              planned_ops: 20,
              completed_ops: 20,
              failed_ops: 0,
              wall_ms: 10.0,
              ops_per_sec: 2000.0,
              busy_errors: 0,
              avg_batch_size: 8.0,
              max_batch_size: 16,
              latency: summarizeLatencies([1.2, 2.0, 3.1]),
            },
            throughput_speedup: computeSpeedup(2000.0, baseline.ops_per_sec),
          },
        ],
      },
    };
    syntheticReport.ci_gate = evaluateCiGate(syntheticReport, 15.0);
    if (!syntheticReport.ci_gate.passed) {
      throw new Error(`Expected synthetic CI gate PASS: ${JSON.stringify(syntheticReport.ci_gate)}`);
    }

    // Verify gate catches P95 >= 15ms AND busyErrors > 0
    const badGate = evaluateCiGate(
      {
        ...syntheticReport,
        benchmark_1_cold_start: {
          ...syntheticReport.benchmark_1_cold_start,
          loopctl_go: {
            ...syntheticReport.benchmark_1_cold_start.loopctl_go,
            commands: {
              health: { status: "ok", stats: summarizeLatencies([16.5]) },
            },
            aggregate: summarizeLatencies([16.5]),
          },
          daemon_stats: { busy_errors: 2 },
        },
      },
      15.0,
    );
    if (badGate.passed || badGate.failures.length < 2) {
      throw new Error(`Expected CI gate to fail on high P95 + busyErrors: ${JSON.stringify(badGate)}`);
    }

    const md = formatMarkdown(syntheticReport);
    if (!md.includes("Benchmark 1") || !md.includes("Benchmark 2") || !md.includes("PASS")) {
      throw new Error("Markdown renderer missing expected sections");
    }

    return {
      self_test: "PASS",
      lock_implementation: lockProvider.source,
      mock_uds_warm_60_ops: warm.combined,
      baseline_4x5_real_o_excl: {
        completed_ops: baseline.completed_ops,
        wall_ms: baseline.wall_ms,
        ops_per_sec: baseline.ops_per_sec,
        p50_ms: baseline.latency.p50_ms,
        p95_ms: baseline.latency.p95_ms,
      },
      ci_gate_pass_check: syntheticReport.ci_gate.passed,
      ci_gate_fail_catch_count: badGate.failures.length,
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

  const tracker = new TempTracker();
  const cleanupOnSignal = async () => {
    for (const daemon of [...ACTIVE_DAEMONS]) {
      await daemon.stop().catch(() => {});
    }
    tracker.cleanup();
    process.exit(130);
  };
  process.once("SIGINT", cleanupOnSignal);
  process.once("SIGTERM", cleanupOnSignal);

  try {
    if (cfg.selfTest) {
      const result = await runSelfTest(tracker);
      process.stdout.write(`${JSON.stringify(result, null, 2)}\n`);
      process.exit(0);
    }

    const benchmark1 = await runBenchmark1(cfg, tracker);
    const benchmark2 = await runBenchmark2(cfg, tracker);

    const report = {
      schema_version: "loopd_benchmark_v1",
      timestamp: new Date().toISOString(),
      environment: collectEnvironment(),
      config: {
        runs: cfg.runs,
        warm_ops: cfg.warmOps,
        agents: cfg.agents,
        ops_per_agent: cfg.opsPerAgent,
        baseline_cap_ms: cfg.baselineCapMs,
        p95_limit_ms: cfg.p95LimitMs,
        flush_ms: cfg.flushMs,
        max_batch: cfg.maxBatch,
      },
      benchmark_1_cold_start: benchmark1,
      benchmark_2_contention: benchmark2,
    };

    report.ci_gate = evaluateCiGate(report, cfg.p95LimitMs);

    if (cfg.format === "json") {
      process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
    } else {
      process.stdout.write(formatMarkdown(report));
    }

    if (cfg.ciGate && !report.ci_gate.passed) {
      process.exitCode = 1;
    }
  } finally {
    for (const daemon of [...ACTIVE_DAEMONS]) {
      await daemon.stop().catch(() => {});
    }
    tracker.cleanup();
  }
}

main().catch((err) => {
  process.stderr.write(`Fatal benchmark error: ${err?.stack || err}\n`);
  process.exit(1);
});
