#!/usr/bin/env node
import { execFileSync } from "node:child_process";
import { randomBytes } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { ensureBuilt } from "./driver.mjs";
import { compareRuns, exitCodeForStatus, median, overallStatus, writeComparison } from "./report.mjs";

const DRIVER = fileURLToPath(new URL("./driver.mjs", import.meta.url));
const REPO_ROOT = path.resolve(fileURLToPath(new URL("../../", import.meta.url)));
const CONFIG = JSON.parse(readFileSync(new URL("./config.json", import.meta.url), "utf8"));
const TMP_BASE = process.env.TMPDIR || (existsSync("/data/disk/ubuntu/tmp") ? "/data/disk/ubuntu/tmp" : os.tmpdir());
const WT_LOCK = existsSync("/data/disk/ubuntu/worktrees/loopd-v2/.wt.lock") ? "/data/disk/ubuntu/worktrees/loopd-v2/.wt.lock" : path.join(TMP_BASE, ".perf-abba-wt.lock");
const git = (dir, ...args) => execFileSync("git", ["-C", dir, ...args], { encoding: "utf8" }).trim();
const lockedGit = (...args) => execFileSync("flock", [WT_LOCK, "git", "-C", REPO_ROOT, ...args], { stdio: "pipe" });

function resolveTarget(spec, side, tempWts) {
  if (existsSync(spec) && statSync(spec).isDirectory()) {
    const dir = path.resolve(spec);
    let commit = "local-dir";
    try { commit = git(dir, "rev-parse", "HEAD"); } catch { /* non-git */ }
    return { ref: spec, dir, commit };
  }
  const commit = git(REPO_ROOT, "rev-parse", "--verify", `${spec}^{commit}`);
  mkdirSync(TMP_BASE, { recursive: true });
  const wtDir = path.join(TMP_BASE, `perf-abba-wt-${side}-${randomBytes(4).toString("hex")}`);
  lockedGit("worktree", "add", "--detach", wtDir, commit);
  tempWts.push(wtDir);
  return { ref: spec, dir: wtDir, commit };
}

function invokeDriver(dir, sc, cpuProfDir = null) {
  const args = [DRIVER, "--dir", dir, "--scenario", sc.id, ...(cpuProfDir ? ["--cpu-prof", cpuProfDir] : [])];
  const stdout = execFileSync(process.execPath, args, { encoding: "utf8", timeout: (sc.timeoutMs ?? 90_000) + 30_000, maxBuffer: 8 * 1024 * 1024 });
  return JSON.parse(stdout.trim().split("\n").filter(Boolean).at(-1));
}

const summarize = (runs) => ({
  duration_ms: Number(median(runs.map((r) => r.duration_ms)).toFixed(2)),
  cpu_core_s: Number(median(runs.map((r) => r.cpu_core_s)).toFixed(4)),
  peak_rss_mib: Number(median(runs.map((r) => r.peak_rss_mib)).toFixed(2)),
  ops_per_sec: Number(median(runs.map((r) => r.ops_per_sec)).toFixed(2)),
  p95_ms: Number(median(runs.map((r) => r.p95_ms)).toFixed(3)),
  busy_errors: runs.reduce((s, r) => s + r.busy_errors, 0),
});

const formatBaseline = (b) => `{\n  "version": ${JSON.stringify(b.version)},\n  "commit": ${JSON.stringify(b.commit)},\n  "recorded_at": ${JSON.stringify(b.recorded_at)},\n  "comparison_sha256": ${JSON.stringify(b.comparison_sha256)},\n  "node_version": ${JSON.stringify(b.node_version)},\n  "host": ${JSON.stringify(b.host)},\n  "scenarios": {\n${Object.entries(b.scenarios).map(([k, v]) => `    ${JSON.stringify(k)}: ${JSON.stringify(v)}`).join(",\n")}\n  }\n}\n`;

const { values } = parseArgs({
  options: { base: { type: "string" }, head: { type: "string" }, scenarios: { type: "string" }, out: { type: "string" }, "record-baseline": { type: "string" } },
  strict: true,
});
if (!values.base || !values.head) {
  console.error("Usage: node scripts/perf/run.mjs --base <ref|dir> --head <ref|dir> [--scenarios s1,s2] [--out <dir>] [--record-baseline <path>]");
  process.exit(2);
}

const ids = values.scenarios ? values.scenarios.split(",").map((s) => s.trim()).filter(Boolean) : CONFIG.scenarios.map((s) => s.id);
const scenarios = ids.map((id) => { const s = CONFIG.scenarios.find((x) => x.id === id); if (!s) throw new Error(`Unknown scenario: ${id}`); return s; });
const outDir = path.resolve(values.out || path.join(TMP_BASE, `perf-abba-out-${Date.now()}`));
const tempWts = [];
const report = {
  status: "RUNNING", timestamp: new Date().toISOString(), base_ref: values.base, head_ref: values.head,
  base_commit: "", head_commit: "", node_version: process.version,
  host: { cpu_model: os.cpus()[0]?.model?.trim() ?? "unknown", cpus: os.cpus().length, total_mem_gib: Number((os.totalmem() / 1024 ** 3).toFixed(2)), platform: os.platform(), arch: os.arch() },
  config: CONFIG, results: [],
};

try {
  const base = resolveTarget(values.base, "base", tempWts), head = resolveTarget(values.head, "head", tempWts);
  report.base_commit = base.commit;
  report.head_commit = head.commit;
  console.log(`[perf] building base=${base.commit.slice(0, 10)} head=${head.commit.slice(0, 10)}`);
  ensureBuilt(base.dir);
  ensureBuilt(head.dir);

  for (const sc of scenarios) {
    const entry = { id: sc.id, warmups: [], pairs: [], comparison: [] };
    report.results.push(entry);
    for (let w = 0; w < CONFIG.warmups; w += 1) {
      for (const [side, t] of [["base", base], ["head", head]]) {
        console.log(`[perf] ${sc.id}: warmup ${w + 1} (${side})`);
        entry.warmups.push({ side, ...invokeDriver(t.dir, sc) });
      }
    }
    const runPair = (idx) => {
      const order = idx % 2 === 0 ? ["base", "head"] : ["head", "base"], pair = { pair: idx + 1, order };
      for (const side of order) {
        console.log(`[perf] ${sc.id}: pair ${idx + 1} (${side})`);
        pair[side] = invokeDriver(side === "base" ? base.dir : head.dir, sc);
      }
      entry.pairs.push(pair);
    };
    const evaluate = () => compareRuns(entry.pairs.map((p) => p.base), entry.pairs.map((p) => p.head), CONFIG);
    for (let i = 0; i < CONFIG.repetitions; i += 1) runPair(i);
    entry.comparison = evaluate();
    if (entry.comparison.some((r) => r.status === "NEEDS_CONFIRMATION")) {
      console.log(`[perf] ${sc.id}: running ${CONFIG.confirmPairs} confirmation pairs`);
      for (let i = CONFIG.repetitions; i < CONFIG.repetitions + CONFIG.confirmPairs; i += 1) runPair(i);
      entry.comparison = evaluate();
    }
    entry.summary = { base: summarize(entry.pairs.map((p) => p.base)), head: summarize(entry.pairs.map((p) => p.head)) };
    if (entry.comparison.some((r) => r.status === "REGRESSION")) {
      const profDir = path.join(outDir, sc.id, "cpu-prof");
      console.log(`[perf] ${sc.id}: REGRESSION confirmed; capturing --cpu-prof on head`);
      entry.cpu_profile = invokeDriver(head.dir, sc, profDir).cpu_profile ?? profDir;
      console.log(`[perf] ${sc.id}: CPU profile -> ${entry.cpu_profile}`);
    }
  }
  report.status = overallStatus(report.results);
  process.exitCode = exitCodeForStatus(report.status);
} catch (err) {
  report.status = "ERROR";
  report.error = err instanceof Error ? err.message : String(err);
  process.exitCode = exitCodeForStatus("ERROR");
} finally {
  const { sha256, markdown } = writeComparison(outDir, report, true);
  console.log(`\n${markdown}comparison.json SHA-256: ${sha256}`);
  if (values["record-baseline"] && report.status === "PASS") {
    const baseData = {
      version: CONFIG.baseline?.version ?? "v0.1", commit: report.base_commit, recorded_at: report.timestamp,
      comparison_sha256: sha256, node_version: report.node_version, host: report.host,
      scenarios: Object.fromEntries(report.results.map((r) => [r.id, { ...r.summary.base, spreads: Object.fromEntries(r.comparison.map((c) => [c.metric, Number(Math.max(c.base_spread, c.head_spread).toFixed(4))])) }])),
    };
    writeFileSync(path.resolve(values["record-baseline"]), formatBaseline(baseData));
    console.log(`[perf] recorded frozen baseline -> ${values["record-baseline"]}`);
  }
  for (const wt of tempWts) {
    try { lockedGit("worktree", "remove", "--force", wt); } catch { /* fallback */ }
    try { rmSync(wt, { recursive: true, force: true }); } catch { /* ignore */ }
  }
}
