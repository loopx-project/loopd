#!/usr/bin/env node
/** Reproducible loopd benchmark & CI latency gate (pure Node 24 ESM, 0 deps). */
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

const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const frozenCliCmd = (name, p50, p95, p99, count = 25) => Object.freeze({
  name, status: "reference",
  stats: Object.freeze({ count, errors: 0, min_ms: null, p50_ms: p50, p95_ms: p95, p99_ms: p99, mean_ms: null, max_ms: null }),
});
const frozenContentionTier = (agents, opsPerSec, p95, opsPerAgent = 20) => {
  const planned = agents * opsPerAgent;
  return Object.freeze({
    mode: "frozen_reference", ref: "loopx@09706894", agents, ops_per_agent: opsPerAgent,
    planned_ops: planned, completed_ops: planned, capped: false, wall_ms: null, ops_per_sec: opsPerSec,
    lock_timeouts: 0, busy_errors: 0, other_errors: 0,
    latency: Object.freeze({ count: planned, errors: 0, min_ms: null, p50_ms: null, p95_ms: p95, p99_ms: null, mean_ms: null, max_ms: null }),
  });
};

export const FROZEN_LEGACY_BASELINE = Object.freeze({
  source: "frozen_reference", ref: "loopx@09706894", recorded_at: "2026-12-26",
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
    lock_implementation: "frozen reference: loopx@09706894 O_EXCL 25ms-poll + claim fsync + SQLite DELETE/FULL (2026-12-26)",
    tiers: Object.freeze({ 16: frozenContentionTier(16, 72.5, 819.06), 32: frozenContentionTier(32, 69.2, 1876.53), 64: frozenContentionTier(64, 71.0, 4420.4) }),
  }),
});

const DEFAULT_CONFIG = {
  format: "markdown", ciGate: false, selfTest: false, legacyRepo: null, runs: 25, warmOps: 1000,
  agents: [16, 32, 64], opsPerAgent: 20, baselineCapMs: 20_000, p95LimitMs: 15.0, flushMs: 2, maxBatch: 64,
  daemonPath: path.join(REPO_ROOT, "loopd", "dist", "server", "daemon.js"),
  loopctlPath: path.join(REPO_ROOT, "bin", "loopctl"),
  cliFallbackPath: path.join(REPO_ROOT, "loopd", "dist", "server", "cli_fallback.js"),
  pythonBin: null,
};

function printUsage(stream = process.stdout) {
  stream.write([
    "Usage: node scripts/bench_loopd.mjs [options]", "",
    "  --markdown | --json | --ci-gate | --self-test | -h, --help",
    "  --legacy-repo <path> | --runs <n> | --warm-ops <n> | --agents <csv> | --ops-per-agent <n>",
    "  --baseline-cap-ms <n> | --p95-limit-ms <n> (<=15) | --flush-ms <n> | --max-batch <n>",
    "  --daemon | --loopctl | --cli-fallback | --python <path>", "",
  ].join("\n"));
}

const parsePositiveInt = (raw, flag) => {
  const v = Number.parseInt(raw, 10);
  if (!Number.isFinite(v) || v <= 0 || String(v) !== String(raw).trim()) throw new Error(`Invalid positive integer for ${flag}: ${raw}`);
  return v;
};
const parsePositiveFloat = (raw, flag) => {
  const v = Number.parseFloat(raw);
  if (!Number.isFinite(v) || v <= 0) throw new Error(`Invalid positive number for ${flag}: ${raw}`);
  return v;
};

export function parseArgs(argv) {
  const cfg = { ...DEFAULT_CONFIG, agents: [...DEFAULT_CONFIG.agents] };
  let explicitFormat = null;
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    const next = () => { if (i + 1 >= argv.length) throw new Error(`Missing value for ${arg}`); return argv[++i]; };
    if (arg === "--json") explicitFormat = "json";
    else if (arg === "--markdown") explicitFormat = "markdown";
    else if (arg === "--ci-gate") cfg.ciGate = true;
    else if (arg === "--self-test") cfg.selfTest = true;
    else if (arg === "--legacy-repo") cfg.legacyRepo = path.resolve(next());
    else if (arg === "--skip-legacy") cfg.legacyRepo = null;
    else if (arg === "--runs") cfg.runs = parsePositiveInt(next(), arg);
    else if (arg === "--warm-ops") cfg.warmOps = parsePositiveInt(next(), arg);
    else if (arg === "--agents") { cfg.agents = next().split(",").map((p) => parsePositiveInt(p.trim(), arg)); if (!cfg.agents.length) throw new Error("--agents requires >= 1 tier"); }
    else if (arg === "--ops-per-agent") cfg.opsPerAgent = parsePositiveInt(next(), arg);
    else if (arg === "--baseline-cap-ms") cfg.baselineCapMs = parsePositiveInt(next(), arg);
    else if (arg === "--p95-limit-ms") cfg.p95LimitMs = parsePositiveFloat(next(), arg);
    else if (arg === "--flush-ms") cfg.flushMs = parsePositiveInt(next(), arg);
    else if (arg === "--max-batch") cfg.maxBatch = parsePositiveInt(next(), arg);
    else if (arg === "--daemon") cfg.daemonPath = path.resolve(next());
    else if (arg === "--loopctl") cfg.loopctlPath = path.resolve(next());
    else if (arg === "--cli-fallback") cfg.cliFallbackPath = path.resolve(next());
    else if (arg === "--python") cfg.pythonBin = next();
    else if (arg === "-h" || arg === "--help") cfg.help = true;
    else throw new Error(`Unknown option: ${arg}`);
  }
  if (explicitFormat) cfg.format = explicitFormat;
  return cfg;
}

const hrNowMs = (startNs) => Number(process.hrtime.bigint() - startNs) / 1e6;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const roundNum = (v, d = 3) => (v === null || v === undefined || !Number.isFinite(v) ? null : Math.round(v * 10 ** d) / 10 ** d);
const computeSpeedup = (a, b) => (a == null || b == null || !Number.isFinite(a) || !Number.isFinite(b) || b <= 0 ? null : roundNum(a / b, 2));

export function nearestRankPercentile(sorted, p) {
  if (sorted.length === 0) return null;
  return sorted[Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1))];
}

export function summarizeLatencies(samplesMs, errors = 0) {
  if (!samplesMs.length) return { count: 0, errors, min_ms: null, p50_ms: null, p95_ms: null, p99_ms: null, mean_ms: null, max_ms: null };
  const s = [...samplesMs].sort((a, b) => a - b);
  let sum = 0; for (const v of s) sum += v;
  return {
    count: s.length, errors, min_ms: roundNum(s[0]), p50_ms: roundNum(nearestRankPercentile(s, 50)),
    p95_ms: roundNum(nearestRankPercentile(s, 95)), p99_ms: roundNum(nearestRankPercentile(s, 99)),
    mean_ms: roundNum(sum / s.length), max_ms: roundNum(s[s.length - 1]),
  };
}

class TempTracker {
  constructor() { this.dirs = []; }
  makeDir(prefix = "lb-") {
    const base = process.env.TMPDIR || os.tmpdir();
    mkdirSync(base, { recursive: true });
    const d = mkdtempSync(path.join(base, prefix));
    this.dirs.push(d);
    return d;
  }
  makeSocketPath(dir, filename = "d.sock") {
    const cand = path.join(dir, filename);
    if (Buffer.byteLength(cand, "utf8") <= 96) return cand;
    const sd = mkdtempSync(path.join("/tmp", "lb-"));
    this.dirs.push(sd);
    return path.join(sd, filename);
  }
  cleanup() { for (let i = this.dirs.length - 1; i >= 0; i -= 1) try { rmSync(this.dirs[i], { recursive: true, force: true }); } catch {} this.dirs = []; }
}

function runProcess(command, args, { cwd = REPO_ROOT, env = process.env, timeoutMs = 15_000 } = {}) {
  return new Promise((resolve) => {
    const startNs = process.hrtime.bigint(), child = spawn(command, args, { cwd, env, stdio: ["ignore", "pipe", "pipe"] });
    const out = [], errC = []; let settled = false, timedOut = false;
    const timer = setTimeout(() => { timedOut = true; try { child.kill("SIGKILL"); } catch {} }, timeoutMs);
    child.stdout.on("data", (c) => out.push(c)); child.stderr.on("data", (c) => errC.push(c));
    const finish = (code, signal, error = null) => {
      if (settled) return; settled = true; clearTimeout(timer);
      const stderr = Buffer.concat(errC).toString("utf8");
      resolve({ code, signal, timedOut, durationMs: hrNowMs(startNs), stdout: Buffer.concat(out).toString("utf8"), stderr: error ? `${stderr}${error.message}` : stderr, error });
    };
    child.on("error", (e) => finish(-1, null, e)); child.on("close", (code, sig) => finish(code, sig, null));
  });
}

export class RpcCallError extends Error {
  constructor(code, message, details = null) { super(`${code}: ${message}`); this.name = "RpcCallError"; this.code = code; this.details = details; }
}

export class UdsRpcClient {
  constructor(socketPath) { this.socketPath = socketPath; this.socket = null; this.buffer = ""; this.nextId = 1; this.pending = new Map(); this.closed = false; }
  connect(timeoutMs = 5_000) {
    return new Promise((resolve, reject) => {
      const sock = net.createConnection(this.socketPath); let connected = false;
      const timer = setTimeout(() => { if (!connected) { sock.destroy(); reject(new Error(`Timed out connecting to UDS ${this.socketPath}`)); } }, timeoutMs);
      sock.setEncoding("utf8");
      sock.once("connect", () => { connected = true; clearTimeout(timer); this.socket = sock; resolve(); });
      sock.on("data", (chunk) => {
        this.buffer += chunk;
        for (let nl = this.buffer.indexOf("\n"); nl !== -1; nl = this.buffer.indexOf("\n")) {
          const line = this.buffer.slice(0, nl).trim(); this.buffer = this.buffer.slice(nl + 1);
          if (line) this.#handleLine(line);
        }
      });
      sock.on("error", (err) => { clearTimeout(timer); if (!connected) reject(err); else this.#rejectAll(err); });
      sock.on("close", () => { this.closed = true; this.#rejectAll(new Error("UDS connection closed")); });
    });
  }
  #handleLine(line) {
    let msg; try { msg = JSON.parse(line); } catch { return; }
    if (msg?.id == null) return;
    const entry = this.pending.get(String(msg.id)); if (!entry) return;
    this.pending.delete(String(msg.id)); clearTimeout(entry.timer);
    if (msg.ok) entry.resolve(msg.result);
    else { const e = msg.error ?? {}; entry.reject(new RpcCallError(e.code ?? "RPC_ERROR", e.message ?? "Unknown RPC error", e.details ?? null)); }
  }
  #rejectAll(err) { for (const [id, e] of this.pending) { clearTimeout(e.timer); e.reject(err); this.pending.delete(id); } }
  call(method, params = {}, timeoutMs = 10_000) {
    if (!this.socket || this.closed) return Promise.reject(new Error("UDS client is not connected"));
    const id = `r-${this.nextId++}`;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => { this.pending.delete(id); reject(new Error(`RPC ${method} (${id}) timed out after ${timeoutMs}ms`)); }, timeoutMs);
      this.pending.set(id, { resolve, reject, timer });
      this.socket.write(`${JSON.stringify({ id, method, params })}\n`, (err) => { if (err) { clearTimeout(timer); this.pending.delete(id); reject(err); } });
    });
  }
  close() { this.closed = true; this.#rejectAll(new Error("UDS client closed")); if (this.socket) { try { this.socket.end(); this.socket.destroy(); } catch {} this.socket = null; } }
}

async function singleUdsCall(socketPath, method, params = {}, timeoutMs = 5_000) {
  const c = new UdsRpcClient(socketPath);
  try { await c.connect(timeoutMs); return await c.call(method, params, timeoutMs); } finally { c.close(); }
}

const ACTIVE_DAEMONS = new Set();
async function startLoopdDaemon({ daemonPath, socketPath, dbPath, flushMs, maxBatch }) {
  const child = spawn(process.execPath, [daemonPath, "--socket", socketPath, "--db", dbPath, "--flush-ms", String(flushMs), "--max-batch", String(maxBatch)], {
    cwd: REPO_ROOT, env: { ...process.env, LOOPD_SOCKET: socketPath, LOOPD_DB: dbPath }, stdio: ["ignore", "pipe", "pipe"],
  });
  const stderrLines = [], stdoutLines = [];
  const collect = (b, c) => { b.push(c.toString("utf8")); if (b.length > 40) b.shift(); };
  child.stderr.on("data", (c) => collect(stderrLines, c)); child.stdout.on("data", (c) => collect(stdoutLines, c));
  let exited = false, exitInfo = { code: null, signal: null };
  const exitPromise = new Promise((r) => child.once("exit", (code, signal) => { exited = true; exitInfo = { code, signal }; r(exitInfo); }));
  const handle = {
    child, socketPath, dbPath,
    async stop() {
      ACTIVE_DAEMONS.delete(handle); if (exited) return;
      try { await singleUdsCall(socketPath, "system.shutdown", {}, 2_000); } catch {}
      const waitExit = (ms) => Promise.race([exitPromise.then(() => true), sleep(ms).then(() => false)]);
      if (!(await waitExit(2_000)) && !exited) {
        try { child.kill("SIGTERM"); } catch {}
        if (!(await waitExit(2_000)) && !exited) { try { child.kill("SIGKILL"); } catch {} await exitPromise; }
      }
    },
  };
  ACTIVE_DAEMONS.add(handle);
  for (const deadline = performance.now() + 10_000; performance.now() < deadline; ) {
    if (exited) { ACTIVE_DAEMONS.delete(handle); throw new Error(`loopd exited early (${exitInfo.code}/${exitInfo.signal}): ${stderrLines.join("") || stdoutLines.join("")}`); }
    if (existsSync(socketPath)) {
      try { const h = await singleUdsCall(socketPath, "system.health", {}, 1_000); if (h && (h.status === "ok" || h.ok === true || h.pid)) return handle; } catch {}
    }
    await sleep(15);
  }
  await handle.stop();
  throw new Error(`Timed out waiting for loopd on ${socketPath}. stderr: ${stderrLines.join("")}`);
}

function extractStorageStats(s = {}) {
  const wal = s.storage ?? s.wal ?? s;
  const pick = (...ks) => { for (const k of ks) { if (wal?.[k] != null) return wal[k]; if (s?.[k] != null) return s[k]; } return null; };
  return {
    batches_committed: pick("batchesCommitted", "batches_committed"), ops_committed: pick("opsCommitted", "ops_committed"),
    ops_failed: pick("opsFailed", "ops_failed"), avg_batch_size: roundNum(pick("avgBatchSize", "avg_batch_size"), 2),
    max_batch_size: pick("maxBatchSize", "max_batch_size"), busy_errors: pick("busyErrors", "busy_errors") ?? 0,
    wal_mode: pick("walMode", "wal_mode"), synchronous: pick("synchronous"), read_pool_size: pick("readPoolSize", "read_pool_size"),
  };
}
const isBusyRpcError = (err) => Boolean(err) && /SQLITE_BUSY|DATABASE IS LOCKED/i.test(`${err.code ?? ""} ${err.message ?? ""}`);

async function fallbackWithFileMutationLock(targetPath, operation, timeoutMs = 5_000) {
  const lockPath = `${targetPath}.ts-effect.lock`, token = randomUUID();
  const payload = JSON.stringify({ pid: process.pid, token, host: os.hostname().slice(0, 64) || "unknown" });
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    try { const h = await open(lockPath, "wx", 0o600); try { await h.writeFile(payload, "utf8"); } finally { await h.close(); } break; }
    catch (err) {
      if (err?.code !== "EEXIST") throw err;
      if (Date.now() >= deadline) { const e = new Error("Timed out waiting for mutation lock"); e.name = "EffectRuntimeLockTimeoutError"; throw e; }
      await sleep(Math.min(25, Math.max(1, deadline - Date.now())));
    }
  }
  try { return await operation(); } finally {
    const claimPath = `${lockPath}.claim.${createHash("sha256").update(token, "utf8").digest("hex")}`, retiredPath = `${lockPath}.released.${randomUUID()}`;
    let claimed = false;
    try {
      const ch = await open(claimPath, "wx", 0o600); try { await ch.writeFile(payload, "utf8"); await ch.sync(); claimed = true; } finally { await ch.close(); }
      const raw = await readFile(lockPath, "utf8").catch(() => "");
      if (raw && JSON.parse(raw)?.token === token) { await rename(lockPath, retiredPath).catch(() => {}); await rm(retiredPath, { force: true }).catch(() => {}); }
    } catch { await stat(lockPath).catch(() => null); } finally { if (claimed) await rm(claimPath, { force: true }).catch(() => {}); }
  }
}

async function loadLegacyMutationLock(legacyRepo) {
  if (legacyRepo) {
    const p = path.join(legacyRepo, "loopx", "control_plane", "effect_runtime_io.ts");
    if (existsSync(p)) try { const m = await import(pathToFileURL(p).href); if (typeof m.withFileMutationLock === "function") return { withFileMutationLock: m.withFileMutationLock, source: `${p} (live)` }; } catch {}
  }
  return { withFileMutationLock: fallbackWithFileMutationLock, source: "inline faithful O_EXCL 25ms-poll + claim fsync" };
}

async function detectLegacyLoopx(legacyRepo, explicitPython) {
  if (!existsSync(path.join(legacyRepo, "loopx", "cli.py"))) return { available: false, reason: `legacy CLI missing under ${legacyRepo}` };
  const cands = [explicitPython, process.env.LOOPX_PYTHON, path.join(legacyRepo, ".venv", "bin", "python"), "python3", "python"].filter((x) => x && (!x.includes(path.sep) || existsSync(x)));
  const nodeDir = path.dirname(process.execPath);
  const env = { ...process.env, PATH: process.env.PATH ? `${nodeDir}${path.delimiter}${process.env.PATH}` : nodeDir, PYTHONPATH: legacyRepo, LOOPX_NODE_BIN: process.env.LOOPX_NODE_BIN || process.execPath };
  for (const py of cands) for (const modName of ["loopx", "loopx.cli"]) {
    const p = await runProcess(py, ["-m", modName, "--version"], { cwd: legacyRepo, env, timeoutMs: 10_000 });
    if (p.code === 0 && p.stdout.trim()) return { available: true, pythonBin: py, moduleName: modName, version: p.stdout.trim(), env, cwd: legacyRepo };
  }
  return { available: false, reason: `No runnable Python environment for ${legacyRepo}` };
}

async function measureCliCommand({ name, command, argsForRun, runs, cwd = REPO_ROOT, env = process.env, validate = (r) => r.code === 0 }) {
  const warm = await runProcess(command, argsForRun(-1), { cwd, env });
  if (!validate(warm)) return { name, status: "skipped", reason: `Warmup failed (code=${warm.code}): ${(warm.stderr || warm.stdout).trim().slice(0, 180)}`, stats: summarizeLatencies([], 1) };
  const samples = []; let errors = 0;
  for (let i = 0; i < runs; i += 1) { const r = await runProcess(command, argsForRun(i), { cwd, env }); if (validate(r)) samples.push(r.durationMs); else errors += 1; }
  return { name, status: errors === 0 ? "ok" : "error", stats: summarizeLatencies(samples, errors), samples };
}

async function resolveLegacyCliBaseline(cfg, tracker) {
  if (!cfg.legacyRepo) return { status: "reference", mode: "frozen_reference", ref: FROZEN_LEGACY_BASELINE.ref, recorded_at: FROZEN_LEGACY_BASELINE.recorded_at, environment: FROZEN_LEGACY_BASELINE.environment, commands: FROZEN_LEGACY_BASELINE.cli.commands };
  const det = await detectLegacyLoopx(cfg.legacyRepo, cfg.pythonBin);
  if (!det.available) return { status: "skipped", mode: "live_legacy_repo", legacy_repo: cfg.legacyRepo, reason: det.reason, commands: {} };
  const workDir = tracker.makeDir("lb-leg-"), rtDir = path.join(workDir, "rt"), knowDir = path.join(workDir, "know"), regPath = path.join(workDir, "reg.json");
  mkdirSync(rtDir, { recursive: true }); mkdirSync(knowDir, { recursive: true });
  const { pythonBin: py, moduleName: mod, env, cwd } = det, base = ["-m", mod, "--runtime-root", rtDir, "--registry", regPath, "--format", "json"];
  const commands = {
    help: await measureCliCommand({ name: "loopx --help", command: py, argsForRun: () => ["-m", mod, "--help"], runs: cfg.runs, cwd, env }),
    todo_help: await measureCliCommand({ name: "loopx todo --help", command: py, argsForRun: () => ["-m", mod, "todo", "--help"], runs: cfg.runs, cwd, env }),
    doctor_json: await measureCliCommand({ name: "loopx doctor --format json", command: py, argsForRun: () => [...base, "doctor"], runs: cfg.runs, cwd, env, validate: (r) => { if (r.code !== 0 && r.code !== 1) return false; try { return "python" in JSON.parse(r.stdout); } catch { return false; } } }),
  };
  const seed = await runProcess(py, [...base, "project", "register", "--project-id", "bench-proj", "--project-kind", "work", "--knowledge-root", knowDir, "--goal-id", "bench-goal", "--objective", "Bench", "--acceptance", "pass", "--next-effect", "add", "--stop-condition", "done"], { cwd, env });
  let seedOk = false; if (seed.code === 0) try { seedOk = JSON.parse(seed.stdout)?.ok === true; } catch {}
  commands.todo_add = seedOk
    ? await measureCliCommand({ name: "loopx todo add (stateful)", command: py, argsForRun: (i) => [...base, "todo", "add", "--goal-id", "bench-goal", "--role", "agent", "--text", `bench todo ${i}`], runs: cfg.runs, cwd, env, validate: (r) => { if (r.code !== 0) return false; try { return JSON.parse(r.stdout)?.ok === true; } catch { return false; } } })
    : { name: "loopx todo add (stateful)", status: "skipped", reason: `Seed failed (code=${seed.code})`, stats: summarizeLatencies([], 0) };
  for (const e of Object.values(commands)) delete e.samples;
  return { status: "ok", mode: "live_legacy_repo", legacy_repo: cfg.legacyRepo, python_bin: py, module: mod, version: det.version, commands };
}

async function runWarmUdsBenchmark(socketPath, goalId, warmOps) {
  const client = new UdsRpcClient(socketPath);
  await client.connect(5_000);
  try {
    for (let w = 0; w < 10; w += 1) await client.call("goal.get", { id: goalId });
    const all = [], byMethod = { "goal.get": [], "task.add": [], "lease.acquire": [] }; let errors = 0, busyErrors = 0;
    const startNs = process.hrtime.bigint();
    for (let i = 0; i < warmOps; i += 1) {
      const k = i % 3, method = k === 0 ? "goal.get" : k === 1 ? "task.add" : "lease.acquire", t0 = process.hrtime.bigint();
      try {
        await client.call(method, k === 0 ? { id: goalId } : k === 1 ? { goal_id: goalId, title: `warm-task-${i}` } : { resource_key: `warm:lease:${i}`, owner: "warm-bench", ttl_ms: 30_000 });
        const dt = hrNowMs(t0); all.push(dt); byMethod[method].push(dt);
      } catch (err) { errors += 1; if (isBusyRpcError(err)) busyErrors += 1; }
    }
    const wallMs = hrNowMs(startNs);
    return {
      status: errors === 0 ? "ok" : "error", ops: warmOps, wall_ms: roundNum(wallMs, 2), ops_per_sec: roundNum(all.length / (wallMs / 1000), 1), busy_errors: busyErrors,
      combined: summarizeLatencies(all, errors),
      by_method: { "goal.get": summarizeLatencies(byMethod["goal.get"], 0), "task.add": summarizeLatencies(byMethod["task.add"], 0), "lease.acquire": summarizeLatencies(byMethod["lease.acquire"], 0) },
    };
  } finally { client.close(); }
}

async function runBenchmark1(cfg, tracker) {
  const legacy = await resolveLegacyCliBaseline(cfg, tracker);
  if (!existsSync(cfg.daemonPath)) {
    const reason = `Compiled daemon missing at ${cfg.daemonPath}`;
    return { runs_per_command: cfg.runs, warm_ops: cfg.warmOps, baseline_mode: legacy.mode, legacy_loopx: legacy, loopctl_go: { status: "skipped", reason, commands: {} }, cli_fallback_node: { status: "skipped", reason, commands: {} }, warm_uds: { status: "skipped", reason }, daemon_stats: null, speedups: {} };
  }
  const workDir = tracker.makeDir("lb-b1-"), dbPath = path.join(workDir, "b1.sqlite"), socketPath = tracker.makeSocketPath(workDir, "b1.sock");
  const daemon = await startLoopdDaemon({ daemonPath: cfg.daemonPath, socketPath, dbPath, flushMs: cfg.flushMs, maxBatch: cfg.maxBatch });
  try {
    const seeded = await singleUdsCall(socketPath, "goal.create", { title: "Benchmark 1 Seed Goal" });
    const goalId = seeded?.id ?? seeded?.goal?.id;
    if (typeof goalId !== "string" || !goalId) throw new Error(`Missing goal id: ${JSON.stringify(seeded)}`);
    const validateJson = (r) => { if (r.code !== 0 || !r.stdout.trim()) return false; try { JSON.parse(r.stdout); return true; } catch { return false; } };
    const udsEnv = { ...process.env, LOOPD_SOCKET: socketPath };

    let loopctlResult;
    if (!existsSync(cfg.loopctlPath)) loopctlResult = { status: "skipped", reason: `Missing ${cfg.loopctlPath}`, commands: {}, aggregate: summarizeLatencies([], 0) };
    else {
      const commands = {}, agg = []; let totalErrs = 0;
      for (const spec of [
        { key: "health", name: "loopctl health", argsForRun: () => ["--socket", socketPath, "health"] },
        { key: "goal_create", name: "loopctl goal create", argsForRun: (i) => ["--socket", socketPath, "goal", "create", "--title", `Bench Goal ${i}`] },
        { key: "task_add", name: "loopctl task add", argsForRun: (i) => ["--socket", socketPath, "task", "add", "--goal-id", goalId, "--title", `Bench Task ${i}`] },
        { key: "lease_acquire", name: "loopctl lease acquire", argsForRun: (i) => ["--socket", socketPath, "lease", "acquire", "--resource", `bench:res:${i}`, "--owner", "bench-cli", "--ttl-ms", "30000"] },
      ]) {
        const res = await measureCliCommand({ name: spec.name, command: cfg.loopctlPath, argsForRun: spec.argsForRun, runs: cfg.runs, env: udsEnv, validate: validateJson });
        if (res.samples) { agg.push(...res.samples); delete res.samples; }
        totalErrs += res.stats.errors; commands[spec.key] = res;
      }
      loopctlResult = { status: totalErrs === 0 && !Object.values(commands).some((c) => c.status === "skipped") ? "ok" : "error", binary: cfg.loopctlPath, commands, aggregate: summarizeLatencies(agg, totalErrs) };
    }

    let fallbackResult;
    if (!existsSync(cfg.cliFallbackPath)) fallbackResult = { status: "skipped", reason: `Missing ${cfg.cliFallbackPath}`, commands: {} };
    else {
      const health = await measureCliCommand({ name: "cli_fallback system.health", command: process.execPath, argsForRun: () => [cfg.cliFallbackPath, "--socket", socketPath, "system.health", "{}"], runs: cfg.runs, env: udsEnv, validate: validateJson });
      const task_add = await measureCliCommand({ name: "cli_fallback task.add", command: process.execPath, argsForRun: (i) => [cfg.cliFallbackPath, "--socket", socketPath, "task.add", JSON.stringify({ goal_id: goalId, title: `Fallback ${i}` })], runs: cfg.runs, env: udsEnv, validate: validateJson });
      delete health.samples; delete task_add.samples;
      fallbackResult = { status: health.status === "ok" && task_add.status === "ok" ? "ok" : "error", script: cfg.cliFallbackPath, commands: { health, task_add } };
    }

    const warmUds = await runWarmUdsBenchmark(socketPath, goalId, cfg.warmOps);
    const daemonStats = extractStorageStats(await singleUdsCall(socketPath, "system.stats", {}));
    const legHelp = legacy.commands?.help?.stats?.p95_ms ?? null, legTodo = legacy.commands?.todo_add?.stats?.p95_ms ?? null, legRep = legTodo ?? legHelp;
    return {
      runs_per_command: cfg.runs, warm_ops: cfg.warmOps, baseline_mode: legacy.mode, legacy_loopx: legacy,
      loopctl_go: loopctlResult, cli_fallback_node: fallbackResult, warm_uds: warmUds, daemon_stats: daemonStats,
      speedups: {
        baseline_mode: legacy.mode,
        legacy_help_vs_loopctl_health_p95: computeSpeedup(legHelp, loopctlResult.commands?.health?.stats?.p95_ms ?? null),
        legacy_todo_add_vs_loopctl_task_add_p95: computeSpeedup(legTodo, loopctlResult.commands?.task_add?.stats?.p95_ms ?? null),
        legacy_vs_loopctl_all_p95: computeSpeedup(legRep, loopctlResult.aggregate?.p95_ms ?? null),
        legacy_vs_warm_uds_p95: computeSpeedup(legRep, warmUds.combined?.p95_ms ?? null),
        legacy_vs_warm_uds_read_p95: computeSpeedup(legRep, warmUds.by_method?.["goal.get"]?.p95_ms ?? null),
      },
    };
  } finally { await daemon.stop(); }
}

export async function runLegacyContentionTier({ agents, opsPerAgent, capMs, tracker, lockProvider }) {
  const dbPath = path.join(tracker.makeDir(`lb-old-${agents}-`), "legacy.sqlite");
  {
    const db = new DatabaseSync(dbPath);
    db.exec(`PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL; CREATE TABLE bench_tasks(id TEXT PRIMARY KEY,goal_id TEXT,title TEXT,created_at_ms INT); CREATE TABLE bench_budgets(goal_id TEXT PRIMARY KEY,limit_units INT,spent_units INT,updated_at_ms INT); CREATE TABLE bench_budget_entries(effect_id TEXT PRIMARY KEY,goal_id TEXT,units INT,created_at_ms INT); CREATE TABLE bench_leases(resource_key TEXT PRIMARY KEY,owner TEXT,fencing_token INT,expires_at_ms INT); INSERT INTO bench_budgets VALUES('bench-goal',10000000,0,${Date.now()});`);
    db.close();
  }
  const plannedOps = agents * opsPerAgent, latencies = [], startNs = process.hrtime.bigint(), deadlineMs = performance.now() + capMs;
  let completedOps = 0, lockTimeouts = 0, busyErrors = 0, otherErrors = 0, capped = false;
  await Promise.all(Array.from({ length: agents }, async (_, aIdx) => {
    const db = new DatabaseSync(dbPath); db.exec("PRAGMA synchronous=FULL; PRAGMA busy_timeout=5000;");
    const insT = db.prepare("INSERT INTO bench_tasks VALUES(?,?,?,?)"), debB = db.prepare("UPDATE bench_budgets SET spent_units=spent_units+?,updated_at_ms=? WHERE goal_id=?");
    const insE = db.prepare("INSERT INTO bench_budget_entries VALUES(?,?,?,?)"), upsL = db.prepare("INSERT INTO bench_leases VALUES(?,?,1,?) ON CONFLICT(resource_key) DO UPDATE SET owner=excluded.owner,fencing_token=bench_leases.fencing_token+1,expires_at_ms=excluded.expires_at_ms");
    try {
      for (let o = 0; o < opsPerAgent; o += 1) {
        const rem = deadlineMs - performance.now(); if (rem <= 50) { capped = true; break; }
        const t0 = process.hrtime.bigint(), kind = o % 3;
        try {
          await lockProvider.withFileMutationLock(dbPath, async () => {
            const now = Date.now(); db.exec("BEGIN IMMEDIATE");
            try {
              if (kind === 0) insT.run(`t-${aIdx}-${o}`, "bench-goal", `Legacy ${aIdx}:${o}`, now);
              else if (kind === 1) { debB.run(1, now, "bench-goal"); insE.run(`eff-${aIdx}-${o}`, "bench-goal", 1, now); }
              else upsL.run(`res-${aIdx}-${o}`, `agent-${aIdx}`, now + 30_000);
              db.exec("COMMIT");
            } catch (e) { try { db.exec("ROLLBACK"); } catch {} throw e; }
          }, Math.max(50, Math.floor(rem)));
          latencies.push(hrNowMs(t0)); completedOps += 1;
        } catch (err) {
          if (err?.name === "EffectRuntimeLockTimeoutError") { lockTimeouts += 1; if (performance.now() >= deadlineMs - 50) { capped = true; break; } }
          else if (isBusyRpcError(err)) busyErrors += 1; else otherErrors += 1;
        }
      }
    } finally { db.close(); }
  }));
  const wallMs = hrNowMs(startNs);
  return {
    mode: "live_legacy_repo", agents, ops_per_agent: opsPerAgent, planned_ops: plannedOps, completed_ops: completedOps, capped, cap_ms: capMs,
    lock_implementation: lockProvider.source, wall_ms: roundNum(wallMs, 2), ops_per_sec: roundNum(completedOps / (wallMs / 1000), 1),
    lock_timeouts: lockTimeouts, busy_errors: busyErrors, other_errors: otherErrors, latency: summarizeLatencies(latencies, lockTimeouts + busyErrors + otherErrors),
  };
}

async function runLoopdContentionTier({ agents, opsPerAgent, cfg, tracker }) {
  const workDir = tracker.makeDir(`lb-new-${agents}-`), dbPath = path.join(workDir, "loopd.sqlite"), socketPath = tracker.makeSocketPath(workDir, "d.sock");
  const daemon = await startLoopdDaemon({ daemonPath: cfg.daemonPath, socketPath, dbPath, flushMs: cfg.flushMs, maxBatch: cfg.maxBatch }), clients = [];
  try {
    const seeded = await singleUdsCall(socketPath, "goal.create", { title: `Contention (${agents})` });
    const goalId = seeded?.id ?? seeded?.goal?.id;
    if (typeof goalId !== "string" || !goalId) throw new Error(`Missing goal id: ${JSON.stringify(seeded)}`);
    await singleUdsCall(socketPath, "budget.configure", { goal_id: goalId, limit_units: 10_000_000 });
    for (let i = 0; i < agents; i += 1) { const c = new UdsRpcClient(socketPath); await c.connect(5_000); clients.push(c); }
    const plannedOps = agents * opsPerAgent, latencies = [], startNs = process.hrtime.bigint();
    let completedOps = 0, failedOps = 0, clientBusy = 0, firstErr = null;
    await Promise.all(clients.map(async (client, aIdx) => {
      for (let o = 0; o < opsPerAgent; o += 1) {
        const t0 = process.hrtime.bigint(), kind = o % 3;
        try {
          if (kind === 0) await client.call("task.add", { goal_id: goalId, title: `c-${agents}-a${aIdx}-o${o}` });
          else if (kind === 1) await client.call("budget.spend", { goal_id: goalId, effect_id: `eff-${agents}-${aIdx}-${o}`, todo_id: `todo-${aIdx}-${o}`, units: 1 });
          else await client.call("lease.acquire", { resource_key: `c:${agents}:${aIdx}:${o}`, owner: `agent-${aIdx}`, ttl_ms: 30_000 });
          latencies.push(hrNowMs(t0)); completedOps += 1;
        } catch (err) { failedOps += 1; if (isBusyRpcError(err)) clientBusy += 1; if (!firstErr) firstErr = `${err.code ?? err.name}: ${err.message}`; }
      }
    }));
    const wallMs = hrNowMs(startNs), wal = extractStorageStats(await singleUdsCall(socketPath, "system.stats", {}));
    const totalBusy = Math.max(clientBusy, wal.busy_errors ?? 0);
    return {
      status: failedOps === 0 && totalBusy === 0 ? "ok" : "error", agents, ops_per_agent: opsPerAgent, planned_ops: plannedOps,
      completed_ops: completedOps, failed_ops: failedOps, first_error: firstErr, wall_ms: roundNum(wallMs, 2), ops_per_sec: roundNum(completedOps / (wallMs / 1000), 1),
      busy_errors: totalBusy, batches_committed: wal.batches_committed, ops_committed: wal.ops_committed, avg_batch_size: wal.avg_batch_size,
      max_batch_size: wal.max_batch_size, wal_mode: wal.wal_mode, synchronous: wal.synchronous, latency: summarizeLatencies(latencies, failedOps),
    };
  } finally { for (const c of clients) c.close(); await daemon.stop(); }
}

async function runBenchmark2(cfg, tracker) {
  const liveLegacy = Boolean(cfg.legacyRepo), lockProvider = liveLegacy ? await loadLegacyMutationLock(cfg.legacyRepo) : null;
  const daemonExists = existsSync(cfg.daemonPath), tiers = [];
  for (const agents of cfg.agents) {
    const refTier = !liveLegacy && cfg.opsPerAgent === FROZEN_LEGACY_BASELINE.contention.ops_per_agent ? FROZEN_LEGACY_BASELINE.contention.tiers[agents] ?? null : null;
    const baseline = liveLegacy
      ? await runLegacyContentionTier({ agents, opsPerAgent: cfg.opsPerAgent, capMs: cfg.baselineCapMs, tracker, lockProvider })
      : (refTier ? { ...refTier } : { mode: "frozen_reference", ref: FROZEN_LEGACY_BASELINE.ref, status: "unavailable", agents, ops_per_agent: cfg.opsPerAgent, planned_ops: agents * cfg.opsPerAgent, completed_ops: null, capped: false, wall_ms: null, ops_per_sec: null, busy_errors: 0, latency: summarizeLatencies([], 0) });
    const loopd = daemonExists
      ? await runLoopdContentionTier({ agents, opsPerAgent: cfg.opsPerAgent, cfg, tracker })
      : { status: "skipped", reason: `Missing ${cfg.daemonPath}`, agents, ops_per_agent: cfg.opsPerAgent, planned_ops: agents * cfg.opsPerAgent, completed_ops: 0, failed_ops: 0, wall_ms: null, ops_per_sec: null, busy_errors: 0, avg_batch_size: null, max_batch_size: null, latency: summarizeLatencies([], 0) };
    tiers.push({ agents, ops_per_agent: cfg.opsPerAgent, planned_ops: agents * cfg.opsPerAgent, baseline_o_excl: baseline, loopd_wal_group_commit: loopd, throughput_speedup: computeSpeedup(loopd.ops_per_sec, baseline.ops_per_sec) });
  }
  return {
    ops_per_agent: cfg.opsPerAgent, baseline_mode: liveLegacy ? "live_legacy_repo" : "frozen_reference",
    baseline_ref: liveLegacy ? cfg.legacyRepo : FROZEN_LEGACY_BASELINE.ref, baseline_cap_ms: liveLegacy ? cfg.baselineCapMs : null,
    lock_implementation: liveLegacy ? lockProvider.source : FROZEN_LEGACY_BASELINE.contention.lock_implementation, tiers,
  };
}

const REQUIRED_LOOPCTL_COMMANDS = Object.freeze(["health", "goal_create", "task_add", "lease_acquire"]);
const REQUIRED_WARM_METHODS = Object.freeze(["goal.get", "task.add", "lease.acquire"]);
const CI_REQUIRED_CONCURRENCY_TIERS = Object.freeze([16, 32, 64]);
const CI_MAX_P95_MS = 15.0;
const CI_MIN_WARM_OPS = REQUIRED_WARM_METHODS.length;
const isFiniteMetric = (v) => typeof v === "number" && Number.isFinite(v) && v >= 0;
const isPosInt = (v) => typeof v === "number" && Number.isInteger(v) && v > 0;
const isNonNegInt = (v) => typeof v === "number" && Number.isInteger(v) && v >= 0;

export function evaluateCiGate(report, p95LimitMs = CI_MAX_P95_MS) {
  const failures = [];
  let lim = CI_MAX_P95_MS;
  if (typeof p95LimitMs !== "number" || !Number.isFinite(p95LimitMs) || p95LimitMs <= 0) failures.push(`Invalid non-finite CI gate p95LimitMs: ${String(p95LimitMs)}`);
  else if (p95LimitMs > CI_MAX_P95_MS) failures.push(`CI gate p95LimitMs (${p95LimitMs} ms) exceeds frozen CI ceiling (${CI_MAX_P95_MS} ms)`);
  else lim = p95LimitMs;

  const chkStats = (label, st, statusOk = true, statusVal = "ok") => {
    const cnt = st?.count, errs = st?.errors ?? 0, p95 = st?.p95_ms;
    if (!statusOk || !isNonNegInt(errs) || errs > 0) failures.push(`${label} had ${String(errs)} error(s) (status=${statusVal})`);
    if (!isPosInt(cnt)) failures.push(`${label} invalid sample count (${String(cnt)})`);
    if (!isFiniteMetric(p95)) failures.push(`${label} P95 missing or non-finite (${String(p95)})`);
    else if (p95 >= lim) failures.push(`${label} UDS P95 ${p95} ms >= ${lim} ms gate`);
    return isFiniteMetric(p95) ? p95 : null;
  };

  const b1 = report.benchmark_1_cold_start, b2 = report.benchmark_2_contention, loopctl = b1?.loopctl_go, commandP95 = {};
  if (!loopctl || loopctl.status === "skipped") failures.push(`loopctl benchmark did not run: ${loopctl?.reason ?? "missing"}`);
  else {
    chkStats("loopctl aggregate", loopctl.aggregate, loopctl.status === "ok", loopctl.status);
    for (const k of REQUIRED_LOOPCTL_COMMANDS) {
      const e = loopctl.commands?.[k];
      if (!e || e.status === "skipped") { failures.push(`loopctl required command '${k}' did not run: ${e?.reason ?? "missing"}`); commandP95[k] = null; }
      else commandP95[k] = chkStats(`loopctl '${k}'`, e.stats, e.status === "ok", e.status);
    }
  }

  const warm = b1?.warm_uds;
  if (!warm || warm.status === "skipped") failures.push(`warm UDS benchmark did not run: ${warm?.reason ?? "missing"}`);
  else {
    if (!isPosInt(warm.ops) || warm.ops < CI_MIN_WARM_OPS) failures.push(`warm UDS ops (${String(warm.ops)}) below frozen minimum (${CI_MIN_WARM_OPS})`);
    chkStats("warm UDS combined", warm.combined, warm.status === "ok", warm.status);
    if (isPosInt(warm.ops) && isPosInt(warm.combined?.count) && warm.combined.count !== warm.ops) failures.push(`warm UDS completed ${warm.combined.count}/${warm.ops}`);
    for (const m of REQUIRED_WARM_METHODS) chkStats(`warm UDS method '${m}'`, warm.by_method?.[m]);
  }

  let totalBusy = 0;
  for (const [lbl, val] of [["daemon_stats.busy_errors", b1?.daemon_stats?.busy_errors ?? 0], ["warm_uds.busy_errors", warm?.busy_errors ?? 0]]) {
    if (!isNonNegInt(val)) failures.push(`Invalid ${lbl}: ${String(val)}`); else totalBusy += val;
  }
  const tiers = Array.isArray(b2?.tiers) ? b2.tiers : [];
  if (!tiers.length) failures.push("loopd contention benchmark executed 0 concurrency tiers");
  const reqTiers = new Set(CI_REQUIRED_CONCURRENCY_TIERS);
  if (Array.isArray(report.config?.agents)) for (const a of report.config.agents) if (isPosInt(a)) reqTiers.add(a);
  const seen = new Set();
  for (const t of tiers) {
    if (!isPosInt(t?.agents) || !isPosInt(t?.ops_per_agent) || !isPosInt(t?.planned_ops) || t.planned_ops !== t.agents * t.ops_per_agent) {
      failures.push(`invalid tier plan (agents=${String(t?.agents)}, ops=${String(t?.ops_per_agent)}, planned=${String(t?.planned_ops)})`);
      continue;
    }
    const ld = t.loopd_wal_group_commit;
    if (!ld || ld.status === "skipped") { failures.push(`loopd tier (${t.agents} agents) skipped: ${ld?.reason ?? "missing"}`); continue; }
    if (ld.agents !== t.agents || ld.ops_per_agent !== t.ops_per_agent || ld.planned_ops !== t.planned_ops) {
      failures.push(`loopd tier mismatch (${t.agents}x${t.ops_per_agent}=${t.planned_ops} vs measured ${String(ld.agents)}x${String(ld.ops_per_agent)}=${String(ld.planned_ops)})`);
      continue;
    }
    seen.add(t.agents);
    if (!isNonNegInt(ld.busy_errors)) failures.push(`tier ${t.agents} invalid busy_errors (${String(ld.busy_errors)})`); else totalBusy += ld.busy_errors;
    if (ld.status !== "ok") failures.push(`loopd ${t.agents}-agent tier status=${ld.status}`);
    if (!isPosInt(ld.planned_ops) || !isPosInt(ld.completed_ops) || !isNonNegInt(ld.failed_ops)) failures.push(`loopd ${t.agents}-agent tier invalid op counts`);
    else if (ld.failed_ops > 0 || ld.completed_ops !== ld.planned_ops) failures.push(`loopd ${t.agents}-agent tier completed ${ld.completed_ops}/${ld.planned_ops} (${ld.failed_ops} failed)`);
    if (!isFiniteMetric(ld.ops_per_sec) || ld.ops_per_sec <= 0 || !isFiniteMetric(ld.wall_ms) || ld.wall_ms <= 0) failures.push(`loopd ${t.agents}-agent tier invalid throughput/wall_ms`);
    const lat = ld.latency;
    if (!lat || !isPosInt(lat.count) || lat.count !== ld.completed_ops || !isNonNegInt(lat.errors ?? 0) || (lat.errors ?? 0) > 0 || !isFiniteMetric(lat.p50_ms) || !isFiniteMetric(lat.p95_ms)) {
      failures.push(`loopd ${t.agents}-agent tier invalid contention latency metrics`);
    }
  }
  for (const exp of reqTiers) if (!seen.has(exp)) failures.push(`loopd required contention tier (${exp} agents) missing`);
  if (totalBusy > 0) failures.push(`Observed ${totalBusy} SQLITE_BUSY error(s) (limit: 0)`);
  return {
    passed: failures.length === 0, p95_limit_ms: lim,
    loopctl_health_p95_ms: loopctl?.commands?.health?.stats?.p95_ms ?? null, loopctl_command_p95_ms: commandP95,
    loopctl_aggregate_p95_ms: loopctl?.aggregate?.p95_ms ?? null, warm_uds_p95_ms: warm?.combined?.p95_ms ?? null,
    executed_contention_tiers: tiers.map((t) => t.agents), total_busy_errors: totalBusy, failures,
  };
}

const fmtMs = (v) => (v == null ? "N/A" : `${v.toFixed(2)} ms`);
const fmtOps = (v) => (v == null ? "N/A" : `${v.toFixed(1)} ops/s`);
const fmtSpd = (v) => (v == null ? "N/A" : `**${v.toFixed(1)}x**`);

export function formatMarkdown(report) {
  const { environment: env, benchmark_1_cold_start: b1, benchmark_2_contention: b2, ci_gate: gate } = report;
  const isFrozen = b1.legacy_loopx?.mode === "frozen_reference", lines = [];
  lines.push("## `loopd` Head-to-Head Benchmark Results", "",
    `- **Host**: ${env.platform}/${env.arch} · ${env.cpu_count} vCPU (${env.cpu_model}) · Node ${env.node_version}`,
    `- **Timestamp**: ${report.timestamp} · **Methodology**: nearest-rank percentiles, 1 warmup + ${b1.runs_per_command} cold runs/command, ${b1.warm_ops} sequential warm UDS RPCs`,
    isFrozen ? `- **Legacy Baseline**: Frozen reference \`${b1.legacy_loopx.ref}\` (\`${b1.legacy_loopx.recorded_at}\`, ${b1.legacy_loopx.environment}).` : `- **Legacy Baseline**: Live checkout at \`${b1.legacy_loopx?.legacy_repo ?? "N/A"}\``,
    "", "### Benchmark 1 — End-to-End CLI Cold-Start & Warm UDS Latency", "",
    "| Surface / Command | Runs | P50 | P95 | P99 | Mean | Status |", "|---|---:|---:|---:|---:|---:|---|");
  const pushRow = (lbl, e) => { if (!e) return; lines.push(e.status === "skipped" ? `| ${lbl} | 0 | N/A | N/A | N/A | N/A | skipped (${e.reason}) |` : `| ${lbl} | ${e.stats.count} | ${fmtMs(e.stats.p50_ms)} | ${fmtMs(e.stats.p95_ms)} | ${fmtMs(e.stats.p99_ms)} | ${fmtMs(e.stats.mean_ms)} | ${e.status} |`); };
  if (b1.legacy_loopx?.status === "reference") { const t = `frozen ${b1.legacy_loopx.ref}`; pushRow(`Ref: \`loopx --help\` (${t})`, b1.legacy_loopx.commands.help); pushRow(`Ref: \`loopx doctor --format json\` (${t})`, b1.legacy_loopx.commands.doctor_json); pushRow(`Ref: \`loopx todo add\` stateful (${t})`, b1.legacy_loopx.commands.todo_add); }
  else if (b1.legacy_loopx?.status === "ok") { pushRow("Legacy `loopx --help` (live)", b1.legacy_loopx.commands.help); pushRow("Legacy `loopx todo --help` (live)", b1.legacy_loopx.commands.todo_help); pushRow("Legacy `loopx doctor --format json` (live)", b1.legacy_loopx.commands.doctor_json); pushRow("Legacy `loopx todo add` stateful (live)", b1.legacy_loopx.commands.todo_add); }
  else lines.push(`| Legacy \`loopx\` CLI | 0 | N/A | N/A | N/A | N/A | skipped (${b1.legacy_loopx?.reason ?? "unavailable"}) |`);
  if (b1.loopctl_go?.status !== "skipped") {
    pushRow("Go `loopctl health` (UDS)", b1.loopctl_go.commands.health); pushRow("Go `loopctl goal create` (UDS)", b1.loopctl_go.commands.goal_create);
    pushRow("Go `loopctl task add` (UDS)", b1.loopctl_go.commands.task_add); pushRow("Go `loopctl lease acquire` (UDS)", b1.loopctl_go.commands.lease_acquire);
    const a = b1.loopctl_go.aggregate;
    lines.push(`| **Go \`loopctl\` (All UDS Commands)** | **${a.count}** | **${fmtMs(a.p50_ms)}** | **${fmtMs(a.p95_ms)}** | **${fmtMs(a.p99_ms)}** | **${fmtMs(a.mean_ms)}** | **${b1.loopctl_go.status}** |`);
  } else lines.push(`| Go \`loopctl\` (UDS) | 0 | N/A | N/A | N/A | N/A | skipped (${b1.loopctl_go.reason}) |`);
  if (b1.cli_fallback_node?.status !== "skipped") { pushRow("Node `cli_fallback.js system.health` (UDS)", b1.cli_fallback_node.commands.health); pushRow("Node `cli_fallback.js task.add` (UDS)", b1.cli_fallback_node.commands.task_add); }
  if (b1.warm_uds?.status && b1.warm_uds.status !== "skipped") {
    const wc = b1.warm_uds.combined;
    lines.push(`| **Warm Persistent UDS (${b1.warm_uds.ops} mixed RPCs)** | **${wc.count}** | **${fmtMs(wc.p50_ms)}** | **${fmtMs(wc.p95_ms)}** | **${fmtMs(wc.p99_ms)}** | **${fmtMs(wc.mean_ms)}** | **${fmtOps(b1.warm_uds.ops_per_sec)}** |`);
    for (const m of REQUIRED_WARM_METHODS) { const ms = b1.warm_uds.by_method?.[m]; if (ms) lines.push(`| Warm UDS \`${m}\` | ${ms.count} | ${fmtMs(ms.p50_ms)} | ${fmtMs(ms.p95_ms)} | ${fmtMs(ms.p99_ms)} | ${fmtMs(ms.mean_ms)} | ok |`); }
  }
  lines.push("", `### Benchmark 2 — Multi-Agent Concurrent Write Contention (${b2.ops_per_agent} ops/agent)`, "",
    "| Agents (Ops) | Engine | Completed | Wall Time | Throughput | P50 | P95 | Avg / Max Batch | `SQLITE_BUSY` | Speedup |",
    "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|");
  for (const tier of b2.tiers) {
    const o = tier.baseline_o_excl, n = tier.loopd_wal_group_commit;
    if (o && o.status !== "unavailable") lines.push(`| ${tier.agents} (${tier.planned_ops}) | ${o.mode === "frozen_reference" ? `Ref: \`${o.ref}\` \`O_EXCL\`` : "Legacy `O_EXCL` (live)"} | ${o.completed_ops}/${o.planned_ops}${o.capped ? " (capped)" : ""} | ${fmtMs(o.wall_ms)} | ${fmtOps(o.ops_per_sec)} | ${fmtMs(o.latency.p50_ms)} | ${fmtMs(o.latency.p95_ms)} | 1.0 / 1 | ${o.busy_errors} | 1.0x |`);
    if (n.status === "skipped") lines.push(`| ${tier.agents} (${tier.planned_ops}) | **\`loopd\` WAL** | skipped | N/A | N/A | N/A | N/A | N/A | 0 | N/A |`);
    else lines.push(`| ${tier.agents} (${tier.planned_ops}) | **\`loopd\` WAL Group Commit** | **${n.completed_ops}/${n.planned_ops}** | **${fmtMs(n.wall_ms)}** | **${fmtOps(n.ops_per_sec)}** | **${fmtMs(n.latency.p50_ms)}** | **${fmtMs(n.latency.p95_ms)}** | **${n.avg_batch_size != null && n.max_batch_size != null ? `${n.avg_batch_size.toFixed(1)} / ${n.max_batch_size}` : "N/A"}** | **${n.busy_errors}** | ${fmtSpd(tier.throughput_speedup)} |`);
  }
  lines.push("", "### CI Latency & Reliability Gate", "", `- **Verdict**: **${gate.passed ? "PASS" : "FAIL"}** (P95 < ${gate.p95_limit_ms} ms, \`SQLITE_BUSY\` == 0)`,
    `- **Measured**: \`loopctl health\` P95 = ${fmtMs(gate.loopctl_health_p95_ms)}, aggregate P95 = ${fmtMs(gate.loopctl_aggregate_p95_ms)}, \`SQLITE_BUSY\` = ${gate.total_busy_errors}`);
  for (const r of gate.failures) lines.push(`- **Gate Failure**: ${r}`);
  lines.push("");
  return lines.join("\n");
}

async function runSelfTest(tracker) {
  const sock = tracker.makeSocketPath(tracker.makeDir("lb-selftest-"), "mock.sock");
  const st = summarizeLatencies([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
  if (st.p50_ms !== 5 || st.p95_ms !== 10 || st.min_ms !== 1) throw new Error(`Stats mismatch: ${JSON.stringify(st)}`);
  let ops = 0;
  const server = net.createServer((s) => {
    s.setEncoding("utf8"); let buf = "";
    s.on("data", (c) => {
      buf += c;
      for (let nl = buf.indexOf("\n"); nl !== -1; nl = buf.indexOf("\n")) {
        const line = buf.slice(0, nl).trim(); buf = buf.slice(nl + 1);
        if (!line) continue;
        const req = JSON.parse(line); ops += 1;
        const res = req.method === "system.health" ? { status: "ok", pid: process.pid, protocol_version: "v1" }
          : req.method === "system.stats" ? { batchesCommitted: Math.max(1, Math.ceil(ops / 8)), opsCommitted: ops, avgBatchSize: 8, maxBatchSize: 16, busyErrors: 0, walMode: "wal", synchronous: "NORMAL" }
          : req.method === "goal.create" ? { id: "g-selftest", title: req.params?.title ?? "t", status: "draft" }
          : req.method === "goal.get" ? { id: req.params?.id ?? "g-selftest", status: "draft" }
          : req.method === "task.add" ? { id: `task-${ops}`, goal_id: req.params?.goal_id }
          : req.method === "lease.acquire" ? { resource_key: req.params?.resource_key, owner: req.params?.owner, fencing_token: ops } : { ok: true };
        s.write(`${JSON.stringify({ id: req.id, ok: true, result: res })}\n`);
      }
    });
  });
  await new Promise((res, rej) => { server.once("error", rej); server.listen(sock, res); });
  try {
    if ((await singleUdsCall(sock, "system.health")).status !== "ok") throw new Error("mock health failed");
    const warm = await runWarmUdsBenchmark(sock, "g-selftest", 60);
    if (warm.status !== "ok" || warm.combined.count !== 60) throw new Error(`Warm UDS failed: ${JSON.stringify(warm)}`);
    const mkTier = (agents) => {
      const ref = FROZEN_LEGACY_BASELINE.contention.tiers[agents], p = agents * 20;
      return { agents, ops_per_agent: 20, planned_ops: p, baseline_o_excl: ref, loopd_wal_group_commit: { status: "ok", agents, ops_per_agent: 20, planned_ops: p, completed_ops: p, failed_ops: 0, wall_ms: 90, ops_per_sec: p / 0.09, busy_errors: 0, avg_batch_size: Math.min(agents, 14.5), max_batch_size: agents, latency: { ...summarizeLatencies([4.2, 4.8, 5.9]), count: p } }, throughput_speedup: computeSpeedup(p / 0.09, ref.ops_per_sec) };
    };
    const rep = {
      timestamp: new Date().toISOString(), environment: collectEnvironment(), config: { agents: [...CI_REQUIRED_CONCURRENCY_TIERS] },
      benchmark_1_cold_start: {
        runs_per_command: 25, warm_ops: 60, baseline_mode: "frozen_reference",
        legacy_loopx: { status: "reference", mode: "frozen_reference", ref: FROZEN_LEGACY_BASELINE.ref, recorded_at: FROZEN_LEGACY_BASELINE.recorded_at, environment: FROZEN_LEGACY_BASELINE.environment, commands: FROZEN_LEGACY_BASELINE.cli.commands },
        loopctl_go: { status: "ok", commands: { health: { status: "ok", stats: summarizeLatencies([3.1, 3.5, 4.2]) }, goal_create: { status: "ok", stats: summarizeLatencies([5.0, 5.2, 5.8]) }, task_add: { status: "ok", stats: summarizeLatencies([5.1, 5.4, 6.1]) }, lease_acquire: { status: "ok", stats: summarizeLatencies([4.9, 5.3, 6.0]) } }, aggregate: summarizeLatencies([3.1, 3.5, 4.2, 5.0, 5.2, 5.8, 5.1, 5.4, 6.1, 4.9, 5.3, 6.0]) },
        cli_fallback_node: { status: "skipped", reason: "self-test", commands: {} }, warm_uds: warm,
        daemon_stats: extractStorageStats(await singleUdsCall(sock, "system.stats")), speedups: {},
      },
      benchmark_2_contention: { ops_per_agent: 20, baseline_mode: "frozen_reference", baseline_ref: FROZEN_LEGACY_BASELINE.ref, baseline_cap_ms: null, lock_implementation: FROZEN_LEGACY_BASELINE.contention.lock_implementation, tiers: CI_REQUIRED_CONCURRENCY_TIERS.map(mkTier) },
    };
    rep.ci_gate = evaluateCiGate(rep, CI_MAX_P95_MS);
    if (!rep.ci_gate.passed) throw new Error(`Expected synthetic PASS: ${JSON.stringify(rep.ci_gate)}`);

    const mustFail = (label, r, lim, needle) => {
      const g = evaluateCiGate(r, lim);
      if (g.passed || !g.failures.some((f) => f.includes(needle))) throw new Error(`Negative control '${label}' failed: ${JSON.stringify(g)}`);
      return g;
    };
    const badGate = mustFail("high_p95_busy", { ...rep, benchmark_1_cold_start: { ...rep.benchmark_1_cold_start, loopctl_go: { ...rep.benchmark_1_cold_start.loopctl_go, commands: { health: { status: "ok", stats: summarizeLatencies([16.5]) } }, aggregate: summarizeLatencies([16.5]) }, daemon_stats: { busy_errors: 2 } } }, CI_MAX_P95_MS, "SQLITE_BUSY");
    mustFail("per_cmd_dilution", { ...rep, benchmark_1_cold_start: { ...rep.benchmark_1_cold_start, loopctl_go: { status: "ok", commands: { ...rep.benchmark_1_cold_start.loopctl_go.commands, task_add: { status: "ok", stats: summarizeLatencies([4, 4.1, 4.2, 4.3, 4.4, 4.5, 4.6, 4.7, 4.8, 18.5]) } }, aggregate: summarizeLatencies([3.1, 3.5, 4, 4.1, 4.2, 4.3, 4.4, 4.5, 4.6, 4.7, 4.8, 5, 5.2, 5.8, 4.9, 5.3, 6, 6.1, 6.2, 18.5]) } } }, CI_MAX_P95_MS, "task_add");
    mustFail("skipped_warm", { ...rep, benchmark_1_cold_start: { ...rep.benchmark_1_cold_start, warm_uds: { status: "skipped", reason: "sim" } } }, CI_MAX_P95_MS, "warm UDS");
    mustFail("empty_tiers", { ...rep, benchmark_2_contention: { ...rep.benchmark_2_contention, tiers: [] } }, CI_MAX_P95_MS, "0 concurrency tiers");
    const red = mustFail("reduced_cfg_and_tiers", { ...rep, config: { agents: [16] }, benchmark_2_contention: { ...rep.benchmark_2_contention, tiers: [rep.benchmark_2_contention.tiers[0]] } }, CI_MAX_P95_MS, "32 agents");
    if (!red.failures.some((f) => f.includes("64 agents"))) throw new Error("Expected 64 agents missing");
    mustFail("relaxed_limit", rep, 25.0, "exceeds frozen CI ceiling");
    mustFail("short_warm", { ...rep, benchmark_1_cold_start: { ...rep.benchmark_1_cold_start, warm_uds: { ...warm, ops: 2, combined: { count: 2, errors: 0, p95_ms: 1 }, by_method: { "goal.get": { count: 1, errors: 0, p95_ms: 1 }, "task.add": { count: 1, errors: 0, p95_ms: 1 } } } } }, CI_MAX_P95_MS, "lease.acquire");
    mustFail("malformed_count", { ...rep, benchmark_2_contention: { ...rep.benchmark_2_contention, tiers: rep.benchmark_2_contention.tiers.map((t, i) => (i === 0 ? { ...t, loopd_wal_group_commit: { ...t.loopd_wal_group_commit, completed_ops: 320.5 } } : t)) } }, CI_MAX_P95_MS, "invalid op counts");
    mustFail("swapped_tier", { ...rep, benchmark_2_contention: { ...rep.benchmark_2_contention, tiers: rep.benchmark_2_contention.tiers.map((t, i) => (i === 2 ? { ...t, loopd_wal_group_commit: rep.benchmark_2_contention.tiers[0].loopd_wal_group_commit } : t)) } }, CI_MAX_P95_MS, "tier mismatch");
    mustFail("bad_contention_metric", { ...rep, benchmark_2_contention: { ...rep.benchmark_2_contention, tiers: rep.benchmark_2_contention.tiers.map((t, i) => (i === 0 ? { ...t, loopd_wal_group_commit: { ...t.loopd_wal_group_commit, ops_per_sec: Number.NaN, latency: { ...t.loopd_wal_group_commit.latency, p95_ms: null } } } : t)) } }, CI_MAX_P95_MS, "invalid throughput");
    mustFail("non_finite", { ...rep, benchmark_1_cold_start: { ...rep.benchmark_1_cold_start, loopctl_go: { ...rep.benchmark_1_cold_start.loopctl_go, commands: { ...rep.benchmark_1_cold_start.loopctl_go.commands, goal_create: { status: "ok", stats: { count: 3, errors: 0, p95_ms: Number.NaN } } } } } }, CI_MAX_P95_MS, "non-finite");

    const md = formatMarkdown(rep);
    if (!md.includes("Benchmark 1") || !md.includes("Benchmark 2") || !md.includes("loopx@09706894") || !md.includes("PASS")) throw new Error("Markdown missing sections");
    return { self_test: "PASS", frozen_baseline_ref: FROZEN_LEGACY_BASELINE.ref, mock_uds_warm_60_ops: warm.combined, ci_gate_pass_check: rep.ci_gate.passed, ci_gate_fail_catch_count: badGate.failures.length, negative_controls_passed: 11, markdown_bytes: Buffer.byteLength(md, "utf8") };
  } finally { await new Promise((r) => server.close(r)); }
}

function collectEnvironment() {
  const cpus = os.cpus();
  return { platform: process.platform, arch: process.arch, node_version: process.version, cpu_count: cpus.length, cpu_model: cpus[0]?.model?.trim() ?? "unknown", total_mem_gb: roundNum(os.totalmem() / 1024 ** 3, 1) };
}

async function main() {
  let cfg;
  try { cfg = parseArgs(process.argv.slice(2)); } catch (err) { process.stderr.write(`Error: ${err.message}\n\n`); printUsage(process.stderr); process.exit(2); }
  if (cfg.help) { printUsage(process.stdout); process.exit(0); }
  if (cfg.legacyRepo && !existsSync(cfg.legacyRepo)) { process.stderr.write(`Error: --legacy-repo does not exist: ${cfg.legacyRepo}\n`); process.exit(2); }
  const tracker = new TempTracker();
  const cleanup = async () => { for (const d of [...ACTIVE_DAEMONS]) await d.stop().catch(() => {}); tracker.cleanup(); process.exit(130); };
  process.once("SIGINT", cleanup); process.once("SIGTERM", cleanup);
  try {
    if (cfg.selfTest) { process.stdout.write(`${JSON.stringify(await runSelfTest(tracker), null, 2)}\n`); process.exit(0); }
    if (cfg.ciGate) {
      const missingTiers = CI_REQUIRED_CONCURRENCY_TIERS.filter((t) => !cfg.agents.includes(t));
      if (cfg.p95LimitMs > CI_MAX_P95_MS || cfg.warmOps < CI_MIN_WARM_OPS || missingTiers.length > 0) {
        process.stderr.write(`Error: --ci-gate forbids relaxing frozen CI contract (p95<=${CI_MAX_P95_MS}, warm-ops>=${CI_MIN_WARM_OPS}, tiers=[${CI_REQUIRED_CONCURRENCY_TIERS.join(",")}])\n`);
        process.exit(2);
      }
    }
    const report = {
      schema_version: "loopd_benchmark_v1", timestamp: new Date().toISOString(), environment: collectEnvironment(),
      config: { runs: cfg.runs, warm_ops: cfg.warmOps, agents: cfg.agents, ops_per_agent: cfg.opsPerAgent, legacy_repo: cfg.legacyRepo, baseline_cap_ms: cfg.legacyRepo ? cfg.baselineCapMs : null, p95_limit_ms: cfg.p95LimitMs, flush_ms: cfg.flushMs, max_batch: cfg.maxBatch },
      benchmark_1_cold_start: await runBenchmark1(cfg, tracker), benchmark_2_contention: await runBenchmark2(cfg, tracker),
    };
    report.ci_gate = evaluateCiGate(report, cfg.p95LimitMs);
    process.stdout.write(cfg.format === "json" ? `${JSON.stringify(report, null, 2)}\n` : formatMarkdown(report));
    if (cfg.ciGate && !report.ci_gate.passed) process.exitCode = 1;
  } finally { for (const d of [...ACTIVE_DAEMONS]) await d.stop().catch(() => {}); tracker.cleanup(); }
}

main().catch((err) => { process.stderr.write(`Fatal benchmark error: ${err?.stack || err}\n`); process.exit(1); });
