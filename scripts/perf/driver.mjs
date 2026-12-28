#!/usr/bin/env node
import { execFileSync, spawn } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { performance } from "node:perf_hooks";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const CLK_TCK = (() => { try { return Number(execFileSync("getconf", ["CLK_TCK"], { encoding: "utf8" }).trim()) || 100; } catch { return 100; } })();

export function ensureBuilt(dir) {
  const daemonJs = path.join(dir, "loopd/dist/server/daemon.js"), loopctl = path.join(dir, "bin/loopctl");
  if (!existsSync(daemonJs)) {
    const tscBin = path.join(dir, "node_modules/.bin/tsc");
    if (!existsSync(tscBin)) execFileSync("npm", ["ci", "--prefer-offline", "--no-audit", "--no-fund"], { cwd: dir, stdio: "pipe" });
    execFileSync(tscBin, ["-p", "loopd/tsconfig.json"], { cwd: dir, stdio: "pipe" });
  }
  if (!existsSync(loopctl)) {
    mkdirSync(path.join(dir, "bin"), { recursive: true });
    execFileSync("go", ["build", "-trimpath", "-ldflags=-s -w", "-o", loopctl, "."], { cwd: path.join(dir, "cmd/loopctl"), env: { ...process.env, CGO_ENABLED: "0" }, stdio: "pipe" });
  }
  return { daemonJs, loopctl };
}

function readProcStat(pid) {
  try {
    const raw = readFileSync(`/proc/${pid}/stat`, "utf8");
    const p = raw.slice(raw.lastIndexOf(")") + 2).trim().split(" ");
    const self = Number(p[11]) + Number(p[12]), children = Number(p[13]) + Number(p[14]);
    return Number.isFinite(self + children) ? { total: self + children, children } : null;
  } catch { return null; }
}

function treePids(pid) {
  const out = [pid];
  try {
    for (const tid of readdirSync(`/proc/${pid}/task`)) {
      const txt = readFileSync(`/proc/${pid}/task/${tid}/children`, "utf8").trim();
      for (const c of txt ? txt.split(/\s+/) : []) { const cp = Number(c); if (cp > 0) out.push(...treePids(cp)); }
    }
  } catch { /* non-Linux or exited */ }
  return out;
}

function sampleProcTree(pid) {
  const main = readProcStat(pid);
  if (!main) {
    const ru = process.resourceUsage();
    return { cpuSec: (ru.userCPUTime + ru.systemCPUTime) / 1e6, rssMib: ru.maxRSS / 1024, childrenCpuSec: 0 };
  }
  let ticks = main.total, rssKb = 0;
  for (const p of treePids(pid)) {
    if (p !== pid) ticks += readProcStat(p)?.total ?? 0;
    try { const m = /VmHWM:\s+(\d+)\s+kB/.exec(readFileSync(`/proc/${p}/status`, "utf8")); if (m) rssKb += Number(m[1]); } catch { /* exited */ }
  }
  return { cpuSec: ticks / CLK_TCK, rssMib: rssKb / 1024, childrenCpuSec: (readProcStat(process.pid)?.children ?? 0) / CLK_TCK };
}

const p95 = (v) => v.length ? [...v].sort((a, b) => a - b)[Math.min(v.length - 1, Math.ceil(v.length * 0.95) - 1)] : 0;

class UdsClient {
  constructor(sockPath) { this.sockPath = sockPath; this.sock = null; this.buf = ""; this.id = 1; this.pending = new Map(); }
  connect() {
    return new Promise((resolve, reject) => {
      const sock = net.createConnection(this.sockPath);
      sock.setEncoding("utf8");
      sock.once("error", reject).once("connect", () => { this.sock = sock; resolve(); });
      sock.on("data", (chunk) => {
        this.buf += chunk;
        for (let nl = this.buf.indexOf("\n"); nl !== -1; nl = this.buf.indexOf("\n")) {
          const line = this.buf.slice(0, nl).trim();
          this.buf = this.buf.slice(nl + 1);
          if (!line) continue;
          const msg = JSON.parse(line), p = this.pending.get(String(msg.id));
          if (!p) continue;
          this.pending.delete(String(msg.id));
          msg.ok ? p.resolve(msg.result) : p.reject(new Error(`${msg.error?.code}: ${msg.error?.message}`));
        }
      });
      sock.on("close", () => { for (const [, p] of this.pending) p.reject(new Error("UDS closed")); this.pending.clear(); });
    });
  }
  call(method, params = {}) {
    const id = String(this.id++);
    return new Promise((resolve, reject) => { this.pending.set(id, { resolve, reject }); this.sock.write(`${JSON.stringify({ id, method, params })}\n`); });
  }
  close() { try { this.sock?.end(); this.sock?.destroy(); } catch { /* ignore */ } }
}

const udsOnce = async (sockPath, m, p = {}) => { const c = new UdsClient(sockPath); try { await c.connect(); return await c.call(m, p); } finally { c.close(); } };

const execAsync = (cmd, args, cwd) => new Promise((resolve, reject) => {
  const t0 = performance.now(), child = spawn(cmd, args, { cwd, stdio: ["ignore", "pipe", "pipe"] });
  let err = "";
  child.stderr.on("data", (c) => { err += c.toString("utf8"); });
  child.on("error", reject).on("close", (code) => code === 0 ? resolve(performance.now() - t0) : reject(new Error(`${cmd} exited ${code}: ${err.trim()}`)));
});

async function startDaemon(dir, daemonJs, sockPath, dbPath, cpuProfDir) {
  const args = [...(cpuProfDir ? ["--cpu-prof", `--cpu-prof-dir=${cpuProfDir}`] : []), daemonJs, "--socket", sockPath, "--db", dbPath, "--flush-ms", "2", "--max-batch", "64", "--read-pool", "4"];
  const child = spawn(process.execPath, args, { cwd: dir, stdio: ["ignore", "pipe", "pipe"] });
  let stderr = "";
  child.stderr.on("data", (c) => { stderr += c.toString("utf8"); });
  const exited = new Promise((r) => child.once("exit", (code, sig) => r({ code, sig })));
  for (const end = performance.now() + 10_000; performance.now() < end; await sleep(15)) {
    if (child.exitCode !== null) throw new Error(`loopd exited ${child.exitCode}: ${stderr}`);
    if (existsSync(sockPath)) { try { await udsOnce(sockPath, "system.health"); return { child, exited }; } catch { /* binding */ } }
  }
  child.kill("SIGKILL");
  throw new Error(`loopd start timeout: ${stderr}`);
}

async function stopDaemon(daemon, sockPath) {
  await udsOnce(sockPath, "system.shutdown").catch(() => {});
  if (!(await Promise.race([daemon.exited.then(() => true), sleep(3000).then(() => false)]))) {
    try { daemon.child.kill("SIGKILL"); } catch { /* ignore */ }
    await daemon.exited;
  }
}

async function runCliStartup(sockPath, loopctl, dir, cfg, pid) {
  const { goal } = await udsOnce(sockPath, "goal.create", { title: "cli-seed" });
  const s0 = sampleProcTree(pid), t0 = performance.now(), lat = [];
  for (let i = 0; i < (cfg.cycles ?? 30); i += 1) {
    for (const args of [
      ["--socket", sockPath, "health"],
      ["--socket", sockPath, "goal", "create", "--title", `g-${i}`],
      ["--socket", sockPath, "task", "add", "--goal-id", goal.id, "--title", `t-${i}`],
      ["--socket", sockPath, "lease", "acquire", "--resource", `r:${i}`, "--owner", "cli", "--ttl-ms", "30000"],
    ]) lat.push(await execAsync(loopctl, args, dir));
  }
  const dur = performance.now() - t0, s1 = sampleProcTree(pid);
  return { dur, cpu: (s1.cpuSec - s0.cpuSec) + (s1.childrenCpuSec - s0.childrenCpuSec), rss: s1.rssMib, lat, busy: 0 };
}

async function runWal64Mixed(sockPath, cfg, pid) {
  const n = cfg.clients ?? 64, rounds = cfg.rounds ?? 6;
  const { goal } = await udsOnce(sockPath, "goal.create", { title: "wal-seed" });
  await udsOnce(sockPath, "budget.configure", { goal_id: goal.id, limit_units: 10_000_000 });
  const clients = Array.from({ length: n }, () => new UdsClient(sockPath));
  await Promise.all(clients.map((c) => c.connect()));
  const lat = []; let busy = 0;
  const s0 = sampleProcTree(pid), t0 = performance.now();
  try {
    await Promise.all(clients.map(async (c, ci) => {
      const timed = async (m, p) => {
        const a = performance.now();
        try { const res = await c.call(m, p); lat.push(performance.now() - a); return res; }
        catch (e) { if (/BUSY|LOCKED/i.test(String(e.message))) busy += 1; throw e; }
      };
      for (let r = 0; r < rounds; r += 1) {
        await timed("goal.create", { title: `w-${ci}-${r}` });
        await timed("task.add", { goal_id: goal.id, title: `t-${ci}-${r}` });
        await timed("lease.acquire", { resource_key: `w:${ci}:${r}`, owner: `a-${ci}`, ttl_ms: 30000 });
        const { turn } = await timed("turn.begin", { goal_id: goal.id, agent_id: `a-${ci}` });
        await timed("turn.settle", { turn_id: turn.id, effect_id: `es-${ci}-${r}`, status: "completed", result: { ok: true } });
        await timed("budget.spend", { effect_id: `eb-${ci}-${r}`, goal_id: goal.id, units: 1, kind: "perf" });
        await timed("goal.get", { id: goal.id });
      }
    }));
  } finally { clients.forEach((c) => c.close()); }
  const dur = performance.now() - t0, s1 = sampleProcTree(pid);
  return { dur, cpu: s1.cpuSec - s0.cpuSec, rss: s1.rssMib, lat, busy };
}

async function runLedgerDag(sockPath, cfg, pid) {
  const c = new UdsClient(sockPath);
  await c.connect();
  try {
    const { goal } = await c.call("goal.create", { title: "dag-seed", status: "active" });
    const nodes = cfg.dagNodes ?? 500, width = cfg.dagWidth ?? 20, ids = [];
    for (let base = 0; base < nodes; base += width) {
      const res = await Promise.all(Array.from({ length: Math.min(width, nodes - base) }, (_, k) => {
        const i = base + k, deps = i >= width ? [ids[i - width], ...(i % width > 0 ? [ids[i - width - 1]] : [])] : [];
        return c.call("task.add", { goal_id: goal.id, title: `n-${i}`, depends_on: deps });
      }));
      res.forEach((r) => ids.push(r.task.id));
    }
    for (let base = 0, total = cfg.ledgerEvents ?? 10000; base < total; base += 64) {
      await Promise.all(Array.from({ length: Math.min(64, total - base) }, (_, k) =>
        c.call("turn.record_event", { goal_id: goal.id, kind: "perf.tick", payload: { i: base + k } })));
    }
    const lat = [], s0 = sampleProcTree(pid), t0 = performance.now();
    const timed = async (m, p) => { const a = performance.now(); const res = await c.call(m, p); lat.push(performance.now() - a); return res; };
    for (let r = 0; r < (cfg.rounds ?? 60); r += 1) {
      const listed = await timed("task.list", { goal_id: goal.id, ready_only: true, limit: 200 });
      if (listed.tasks.length < width) throw new Error(`Expected >=${width} ready tasks, got ${listed.tasks.length}`);
      await timed("task.add", { goal_id: goal.id, title: `probe-${r}`, depends_on: [ids[nodes - 1 - (r % width)], ids[Math.floor(nodes / 2) + (r % width)]] });
      const tail = await timed("turn.ledger", { goal_id: goal.id, after_seq: 9000 + ((r * 20) % 900), limit: 100 });
      if (!tail.events.length) throw new Error("Empty tail ledger page");
      await timed("turn.ledger", { goal_id: goal.id, after_seq: (r * 250) % 9500, limit: 100 });
    }
    const dur = performance.now() - t0, s1 = sampleProcTree(pid);
    return { dur, cpu: s1.cpuSec - s0.cpuSec, rss: s1.rssMib, lat, busy: 0 };
  } finally { c.close(); }
}

export async function runScenario({ dir, scenario, cpuProfDir }) {
  const { daemonJs, loopctl } = ensureBuilt(dir);
  const runDir = mkdtempSync(path.join(process.env.TMPDIR || os.tmpdir(), "perf-run-"));
  const sockDir = mkdtempSync(path.join("/tmp", "pa-"));
  const sockPath = path.join(sockDir, "d.sock"), dbPath = path.join(runDir, "loopd.sqlite");
  if (cpuProfDir) mkdirSync(cpuProfDir, { recursive: true });
  const daemon = await startDaemon(dir, daemonJs, sockPath, dbPath, cpuProfDir);
  try {
    const out = scenario.id === "cli-startup" ? await runCliStartup(sockPath, loopctl, dir, scenario, daemon.child.pid)
      : scenario.id === "wal-64-mixed" ? await runWal64Mixed(sockPath, scenario, daemon.child.pid)
      : scenario.id === "ledger-10k-dag-500" ? await runLedgerDag(sockPath, scenario, daemon.child.pid)
      : (() => { throw new Error(`Unknown scenario: ${scenario.id}`); })();
    const st = await udsOnce(sockPath, "system.stats");
    const busy_errors = out.busy + (st?.storage?.busyErrors ?? st?.storage?.busy_errors ?? 0);
    if (busy_errors > 0) throw new Error(`SQLITE_BUSY (${busy_errors}) in ${scenario.id}`);
    await stopDaemon(daemon, sockPath);
    const cpu_profile = cpuProfDir ? readdirSync(cpuProfDir).filter((f) => f.endsWith(".cpuprofile")).map((f) => path.join(cpuProfDir, f)).at(-1) ?? null : null;
    return {
      scenario: scenario.id, duration_ms: Number(out.dur.toFixed(2)), cpu_core_s: Number(Math.max(0.001, out.cpu).toFixed(4)),
      peak_rss_mib: Number(out.rss.toFixed(2)), ops: out.lat.length, ops_per_sec: Number((out.lat.length / (out.dur / 1000)).toFixed(2)),
      p95_ms: Number(p95(out.lat).toFixed(3)), busy_errors, ...(cpu_profile ? { cpu_profile } : {}),
    };
  } finally {
    await stopDaemon(daemon, sockPath).catch(() => {});
    rmSync(runDir, { recursive: true, force: true });
    rmSync(sockDir, { recursive: true, force: true });
  }
}

if (process.argv[1] && path.resolve(process.argv[1]) === path.resolve(fileURLToPath(import.meta.url))) {
  const { values } = parseArgs({ options: { dir: { type: "string" }, scenario: { type: "string" }, "cpu-prof": { type: "string" } }, strict: true });
  if (!values.dir || !values.scenario) throw new Error("Usage: driver.mjs --dir <path> --scenario <name> [--cpu-prof <dir>]");
  const cfg = JSON.parse(readFileSync(new URL("./config.json", import.meta.url), "utf8"));
  const sc = cfg.scenarios.find((s) => s.id === values.scenario);
  if (!sc) throw new Error(`Unknown scenario: ${values.scenario}`);
  console.log(JSON.stringify(await runScenario({ dir: path.resolve(values.dir), scenario: sc, cpuProfDir: values["cpu-prof"] ? path.resolve(values["cpu-prof"]) : null })));
}
