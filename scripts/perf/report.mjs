#!/usr/bin/env node
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { appendFileSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

export const EXIT_CODES = Object.freeze({ PASS: 0, REGRESSION: 1, ERROR: 1, INCONCLUSIVE: 2 });
export const exitCodeForStatus = (s) => { assert.ok(Object.hasOwn(EXIT_CODES, s), `Unknown status: ${s}`); return EXIT_CODES[s]; };
export const sha256Hex = (s) => createHash("sha256").update(s).digest("hex");

export function median(values) {
  assert.ok(Array.isArray(values) && values.length > 0 && values.every(Number.isFinite), "Finite samples required");
  const s = [...values].sort((a, b) => a - b);
  const m = Math.floor(s.length / 2);
  return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2;
}

export function spread(values, trim = 0) {
  assert.ok(Number.isInteger(trim) && trim >= 0 && values.length - trim >= 2, "Too few samples for spread");
  const s = [...values].sort((a, b) => a - b);
  let best = Infinity;
  for (let lo = 0; lo <= trim; lo += 1) {
    const k = s.slice(lo, s.length - (trim - lo));
    const med = median(k);
    const val = med === 0 ? (k[k.length - 1] === k[0] ? 0 : Infinity) : (k[k.length - 1] - k[0]) / med;
    if (val < best) best = val;
  }
  return best;
}

export function compareRuns(base, head, cfg) {
  const total = cfg.repetitions + (cfg.confirmPairs ?? 0);
  assert.equal(base.length, head.length, "Unpaired samples");
  assert.ok(base.length === cfg.repetitions || base.length === total, `Unexpected pair count: ${base.length}`);
  const pairs = base.length, isFinal = pairs === total;
  const trim = isFinal && pairs >= 5 ? (cfg.trim ?? 1) : 0;
  const overNeeded = pairs >= 4 ? pairs - 1 : pairs;
  return Object.entries(cfg.thresholds).map(([metric, th]) => {
    const before = base.map((r) => r[metric]), after = head.map((r) => r[metric]);
    assert.ok([...before, ...after].every((v) => Number.isFinite(v) && v >= 0), `Invalid ${metric}`);
    const baseline = median(before), candidate = median(after);
    const base_spread = spread(before, trim), head_spread = spread(after, trim);
    const stable = base_spread <= cfg.maxSpread && head_spread <= cfg.maxSpread;
    const delta = candidate - baseline, delta_pct = baseline > 0 ? (delta / baseline) * 100 : 0;
    const within = delta <= Math.max(baseline * th.relative, th.absolute);
    const over_budget_pairs = after.filter((v, i) => v - before[i] > Math.max(before[i] * th.relative, th.absolute)).length;
    const status = !isFinal ? (within && stable ? "PASS" : "NEEDS_CONFIRMATION")
      : !stable ? "INCONCLUSIVE"
      : !within && over_budget_pairs >= overNeeded ? "REGRESSION"
      : within ? "PASS" : "INCONCLUSIVE";
    return { metric, baseline, candidate, delta, delta_pct, pairs, over_budget_pairs, trimmed: trim, base_spread, head_spread, status };
  });
}

export function overallStatus(results) {
  const st = results.flatMap((r) => (r.comparison ?? []).map((c) => c.status));
  return st.includes("REGRESSION") ? "REGRESSION" : st.some((s) => s !== "PASS") ? "INCONCLUSIVE" : "PASS";
}

const fmt = (m, v) => m === "duration_ms" ? `${v.toFixed(1)} ms` : m === "cpu_core_s" ? `${v.toFixed(3)} s` : `${v.toFixed(1)} MiB`;

export function renderReport(report, jsonSha256 = "") {
  const lines = [
    "# loopd ABBA Performance Comparison", "",
    `Verdict: **${report.status}**${jsonSha256 ? ` · SHA-256: \`${jsonSha256.slice(0, 16)}\`` : ""}`, "",
    "| Item | Value |", "| --- | --- |",
    `| Base | \`${report.base_ref}\` (\`${(report.base_commit ?? "").slice(0, 12)}\`) |`,
    `| Head | \`${report.head_ref}\` (\`${(report.head_commit ?? "").slice(0, 12)}\`) |`,
    `| Host | ${report.host.cpus} vCPU (${report.host.cpu_model}); ${report.host.total_mem_gib.toFixed(1)} GiB; ${report.host.platform}/${report.host.arch}; Node ${report.node_version} |`,
    `| Method | ${report.config.warmups} warmup/side + ${report.config.repetitions} ABBA pairs (+${report.config.confirmPairs} confirm); spread(trim=${report.config.trim ?? 1}) <= ${(report.config.maxSpread * 100).toFixed(0)}% |`,
    "", "| Scenario | Metric | Base med | Head med | Delta | Spread (B / H) | Over | Status |",
    "| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |",
  ];
  for (const s of report.results ?? []) {
    for (const r of s.comparison ?? []) {
      lines.push(`| ${s.id} | ${r.metric} | ${fmt(r.metric, r.baseline)} | ${fmt(r.metric, r.candidate)} | ${r.delta_pct >= 0 ? "+" : ""}${r.delta_pct.toFixed(1)}% | ${(r.base_spread * 100).toFixed(1)}% / ${(r.head_spread * 100).toFixed(1)}% | ${r.over_budget_pairs}/${r.pairs} | ${r.status} |`);
    }
  }
  if ((report.results ?? []).some((s) => s.summary)) {
    lines.push("", "| Scenario | Base ops/s | Head ops/s | Base P95 | Head P95 | Busy Errs (B/H) |", "| --- | ---: | ---: | ---: | ---: | ---: |");
    for (const s of report.results ?? []) {
      if (!s.summary) continue;
      const { base: b, head: h } = s.summary;
      lines.push(`| ${s.id} | ${b.ops_per_sec.toFixed(1)} | ${h.ops_per_sec.toFixed(1)} | ${b.p95_ms.toFixed(2)} ms | ${h.p95_ms.toFixed(2)} ms | ${b.busy_errors}/${h.busy_errors} |`);
    }
  }
  for (const s of report.results ?? []) if (s.cpu_profile) lines.push("", `- CPU profile (${s.id}): \`${s.cpu_profile}\``);
  if (report.error) lines.push("", `Error: ${String(report.error).replaceAll("\n", " ")}`);
  return `${lines.join("\n")}\n`;
}

export function writeComparison(outDir, report, appendSummary = false) {
  mkdirSync(outDir, { recursive: true });
  const jsonPath = path.join(outDir, "comparison.json"), mdPath = path.join(outDir, "comparison.md");
  const jsonText = `${JSON.stringify(report, null, 2)}\n`;
  const sha256 = sha256Hex(jsonText);
  const mdText = renderReport(report, sha256);
  writeFileSync(jsonPath, jsonText);
  writeFileSync(mdPath, mdText);
  if (appendSummary && process.env.GITHUB_STEP_SUMMARY) appendFileSync(process.env.GITHUB_STEP_SUMMARY, `${mdText}\n`);
  return { sha256, jsonPath, mdPath, markdown: mdText };
}

function runSelfTest() {
  const cfg = {
    warmups: 1, repetitions: 3, confirmPairs: 2, trim: 1, maxSpread: 0.30,
    thresholds: { duration_ms: { relative: 0.20, absolute: 100 }, cpu_core_s: { relative: 0.20, absolute: 0.15 }, peak_rss_mib: { relative: 0.20, absolute: 24 } },
  };
  const m = (d, c, r) => ({ duration_ms: d, cpu_core_s: c, peak_rss_mib: r });
  assert.equal(median([3, 1, 2]), 2);
  assert.equal(median([4, 1, 3, 2]), 2.5);
  assert.ok(spread([100, 102, 101, 103, 500], 0) > 3.0 && spread([100, 102, 101, 103, 500], 1) < 0.05);
  const pass3 = compareRuns([m(1000, 1.0, 80), m(1010, 1.02, 81), m(990, 0.98, 79)], [m(1020, 1.03, 81), m(1005, 1.01, 80), m(1015, 0.99, 80)], cfg);
  assert.equal(overallStatus([{ comparison: pass3 }]), "PASS");
  const need = compareRuns([m(1000, 1.0, 80), m(1000, 1.0, 80), m(1500, 1.0, 80)], [m(1010, 1.0, 80), m(1005, 1.0, 80), m(1015, 1.0, 80)], cfg);
  assert.equal(need[0].status, "NEEDS_CONFIRMATION");
  const pass5 = compareRuns([m(1000, 1, 80), m(1010, 1, 80), m(1500, 1, 80), m(1005, 1, 80), m(995, 1, 80)], [m(1010, 1, 80), m(1005, 1, 80), m(1015, 1, 80), m(1000, 1, 80), m(1020, 1, 80)], cfg);
  assert.equal(overallStatus([{ comparison: pass5 }]), "PASS");
  const belowAbs = compareRuns([m(200, 0.3, 60), m(200, 0.3, 60), m(200, 0.3, 60)], [m(280, 0.4, 70), m(280, 0.4, 70), m(280, 0.4, 70)], cfg);
  assert.equal(overallStatus([{ comparison: belowAbs }]), "PASS");
  const reg = compareRuns([m(1000, 1, 80), m(1010, 1, 80), m(990, 1, 80), m(1005, 1, 80), m(995, 1, 80)], [m(1350, 1, 80), m(1360, 1, 80), m(1340, 1, 80), m(1355, 1, 80), m(1345, 1, 80)], cfg);
  assert.equal(overallStatus([{ comparison: reg }]), "REGRESSION");
  const noisy = compareRuns([m(1000, 1, 80), m(1000, 1, 80), m(1000, 1, 80), m(1000, 1, 80), m(1000, 1, 80)], [m(1100, 1, 80), m(1800, 1, 80), m(1200, 1, 80), m(2100, 1, 80), m(1500, 1, 80)], cfg);
  assert.equal(overallStatus([{ comparison: noisy }]), "INCONCLUSIVE");
  assert.deepEqual([exitCodeForStatus("PASS"), exitCodeForStatus("REGRESSION"), exitCodeForStatus("INCONCLUSIVE")], [0, 1, 2]);
  const tmp = mkdtempSync(path.join(process.env.TMPDIR || os.tmpdir(), "perf-rep-"));
  try {
    const rep = { status: "PASS", base_ref: "b", head_ref: "h", base_commit: "aaa", head_commit: "bbb", node_version: process.version, host: { cpus: 4, cpu_model: "t", total_mem_gib: 3.6, platform: "linux", arch: "x64" }, config: cfg, results: [{ id: "cli-startup", comparison: pass3 }] };
    const { sha256, jsonPath, mdPath } = writeComparison(tmp, rep, false);
    assert.equal(sha256, sha256Hex(readFileSync(jsonPath, "utf8")));
    assert.ok(readFileSync(mdPath, "utf8").includes(sha256.slice(0, 16)));
  } finally { rmSync(tmp, { recursive: true, force: true }); }
  console.log(JSON.stringify({ self_test: "PASS", checks: 7 }));
}

if (process.argv[1] && path.resolve(process.argv[1]) === path.resolve(fileURLToPath(import.meta.url)) && process.argv.includes("--self-test")) runSelfTest();
