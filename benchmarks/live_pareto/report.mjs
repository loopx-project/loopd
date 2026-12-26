#!/usr/bin/env node
// MiniMax-style 4D Pareto Scorecard generator (pareto.json + pareto.md).
// Pure Node 24 stdlib, zero external deps, zero .localeCompare().
import { createHash } from "node:crypto";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";

const cmpKey = (a, b) => (a < b ? -1 : a > b ? 1 : 0);
const pct = (n, d) => (d > 0 ? +((n / d) * 100).toFixed(1) : null);

export function canonicalJson(v) {
  if (v === null || typeof v === "boolean" || typeof v === "string") return JSON.stringify(v);
  if (typeof v === "number") return Object.is(v, -0) ? "0" : JSON.stringify(v);
  if (Array.isArray(v)) return `[${v.map((x) => canonicalJson(x)).join(",")}]`;
  const keys = Object.keys(v).filter((k) => v[k] !== undefined).sort(cmpKey);
  return `{${keys.map((k) => `${JSON.stringify(k)}:${canonicalJson(v[k])}`).join(",")}}`;
}

function dominates(b, a) {
  const bRel = b.reliability.crash_recovery_rate_pct ?? 100;
  const aRel = a.reliability.crash_recovery_rate_pct ?? 100;
  const ge = b.quality.pass_rate_pct >= a.quality.pass_rate_pct && b.efficiency.usd_cost <= a.efficiency.usd_cost
    && b.attention.attention_minutes <= a.attention.attention_minutes && bRel >= aRel;
  const gt = b.quality.pass_rate_pct > a.quality.pass_rate_pct || b.efficiency.usd_cost < a.efficiency.usd_cost
    || b.attention.attention_minutes < a.attention.attention_minutes || bRel > aRel;
  return ge && gt;
}

export function buildParetoReport({ meta, cases, results, telemetry }) {
  const armNames = [...new Set(results.map((r) => r.arm))].sort(cmpKey);
  const caseById = Object.fromEntries(cases.map((c) => [c.id, c]));
  const arms = {};
  for (const arm of armNames) {
    const rows = results.filter((r) => r.arm === arm);
    const passed = rows.filter((r) => r.passed).length;
    const roleRate = (role) => { const s = rows.filter((r) => caseById[r.case_id]?.role === role); return pct(s.filter((r) => r.passed).length, s.length); };
    const t = telemetry?.arms?.[arm] || {};
    const interventions = rows.reduce((s, r) => s + (r.human_interventions || 0), 0);
    const crashRows = rows.filter((r) => r.crash_injected);
    const handoverRows = rows.filter((r) => r.handover_attempted);
    const auditedRows = rows.filter((r) => r.duplicate_debits !== null && r.duplicate_debits !== undefined);
    const dupDebits = auditedRows.reduce((s, r) => s + r.duplicate_debits, 0);
    arms[arm] = {
      arm, pareto_status: "FRONTIER",
      quality: { pass_rate_pct: pct(passed, rows.length) ?? 0, passed, total: rows.length, uplift_pct: roleRate("uplift_discriminator"), probe_pct: roleRate("capability_probe"), sentinel_pct: roleRate("regression_sentinel") },
      efficiency: {
        requests: t.requests || 0, prompt_tokens: t.prompt_tokens || 0, completion_tokens: t.completion_tokens || 0, cached_tokens: t.cached_tokens || 0,
        usd_cost: +(t.usd_cost || 0).toFixed(6), avg_ttft_ms: t.avg_ttft_ms || 0, avg_latency_ms: t.avg_latency_ms || 0,
        wire_req_bytes: t.req_bytes || 0, wire_res_bytes: t.res_bytes || 0,
        kv_prefix_stability_pct: t.prefix_stability_rate === null || t.prefix_stability_rate === undefined ? null : +(t.prefix_stability_rate * 100).toFixed(1),
        last_prefix_sha256: t.last_prefix_sha256 || null,
      },
      attention: { human_interventions: interventions, attention_minutes: +(interventions * 2.5 + (rows.length - passed) * 3.0).toFixed(2) },
      reliability: {
        crash_recovery_rate_pct: pct(crashRows.filter((r) => r.crash_recovered).length, crashRows.length),
        duplicate_debits: auditedRows.length ? dupDebits : null,
        zero_duplicate_debit_audit: auditedRows.length ? (dupDebits === 0 ? "PASS" : "FAIL") : "N/A",
        handover_success_pct: pct(handoverRows.filter((r) => r.handover_ok).length, handoverRows.length),
        retries_429: t.retries_429 || 0, errors_5xx: t.errors_5xx || 0,
      },
    };
  }
  for (const a of armNames) if (armNames.some((b) => b !== a && dominates(arms[b], arms[a]))) arms[a].pareto_status = "DOMINATED";
  const body = { schema_version: "live_pareto_report_v1", meta, arms, case_results: results };
  return { ...body, sha256: createHash("sha256").update(canonicalJson(body), "utf8").digest("hex") };
}

export function renderParetoMarkdown(report) {
  const fmt = (v, s = "") => (v === null || v === undefined ? "N/A" : `${v}${s}`);
  const arms = Object.values(report.arms), armNames = arms.map((a) => a.arm);
  const lines = [
    "# Live Pareto 4D Engineering Scorecard", "",
    `- **Mode**: \`${report.meta.mode}\` | **Model**: \`${report.meta.model}\`${report.meta.owner_model ? ` (Owner: \`${report.meta.owner_model}\`, Worker: \`${report.meta.worker_model}\`)` : ""}`,
    `- **Cases**: ${report.meta.cases_count} | **Concurrency**: ${report.meta.concurrency} (cap <= ${report.meta.max_live_concurrency}) | **Report SHA-256**: \`${report.sha256.slice(0, 16)}\``, "",
    "## 4D Pareto Frontier (Quality Q ↑ | Efficiency Cost ↓ & KV% ↑ | Attention A ↓ | Reliability ↑)", "",
    "| Arm | Status | Quality (Q) | Sentinel Q | Tokens (In/Out/Cache) | USD Cost | KV Prefix % | Avg TTFT | Attention (A) | Crash Rec | 0-Dup Debit | Handover |",
    "| --- | --- | ---: | ---: | --- | ---: | ---: | ---: | --- | ---: | --- | ---: |",
  ];
  for (const a of arms) {
    lines.push(`| \`${a.arm}\` | **${a.pareto_status}** | ${a.quality.pass_rate_pct}% (${a.quality.passed}/${a.quality.total}) | ${fmt(a.quality.sentinel_pct, "%")} | ${a.efficiency.prompt_tokens}/${a.efficiency.completion_tokens}/${a.efficiency.cached_tokens} | $${a.efficiency.usd_cost.toFixed(5)} | ${fmt(a.efficiency.kv_prefix_stability_pct, "%")} | ${a.efficiency.avg_ttft_ms}ms | ${a.attention.human_interventions} gate / ${a.attention.attention_minutes}m | ${fmt(a.reliability.crash_recovery_rate_pct, "%")} | ${a.reliability.zero_duplicate_debit_audit} | ${fmt(a.reliability.handover_success_pct, "%")} |`);
  }
  lines.push("", "## Per-Case Hidden Verifier Matrix", "", `| Case | Category | Role | ${armNames.join(" | ")} |`, `| --- | --- | --- | ${armNames.map(() => "---").join(" | ")} |`);
  for (const cid of [...new Set(report.case_results.map((r) => r.case_id))]) {
    const first = report.case_results.find((r) => r.case_id === cid);
    const cols = armNames.map((arm) => { const r = report.case_results.find((x) => x.case_id === cid && x.arm === arm); return r ? `${r.passed ? "PASS" : "FAIL"} (${r.turns}t)` : "-"; });
    lines.push(`| \`${cid}\` | ${first.category} | ${first.role} | ${cols.join(" | ")} |`);
  }
  lines.push("", "## Observer Proxy Wire Telemetry", "");
  for (const a of arms) {
    lines.push(`- \`${a.arm}\`: ${a.efficiency.requests} reqs, ${a.efficiency.wire_req_bytes}B req / ${a.efficiency.wire_res_bytes}B res, avg latency ${a.efficiency.avg_latency_ms}ms, prefix_sha256=\`${(a.efficiency.last_prefix_sha256 || "none").slice(0, 16)}\`, 429=${a.reliability.retries_429}, 5xx=${a.reliability.errors_5xx}`);
  }
  return `${lines.join("\n")}\n`;
}

export function writeParetoArtifacts(outDir, report) {
  mkdirSync(outDir, { recursive: true });
  const jsonPath = path.join(outDir, "pareto.json"), mdPath = path.join(outDir, "pareto.md");
  writeFileSync(jsonPath, `${JSON.stringify(report, null, 2)}\n`);
  writeFileSync(mdPath, renderParetoMarkdown(report));
  return { jsonPath, mdPath };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const args = process.argv.slice(2);
  if (args.includes("--self-test")) {
    const rep = buildParetoReport({
      meta: { mode: "selftest", model: "mock", cases_count: 1, concurrency: 1, max_live_concurrency: 2 },
      cases: [{ id: "c1", category: "bugfix", role: "uplift_discriminator" }],
      results: [
        { arm: "plain", case_id: "c1", category: "bugfix", role: "uplift_discriminator", passed: false, turns: 1, human_interventions: 0 },
        { arm: "loopd-runner", case_id: "c1", category: "bugfix", role: "uplift_discriminator", passed: true, turns: 2, human_interventions: 0, duplicate_debits: 0 },
      ],
      telemetry: { arms: { plain: { usd_cost: 0.002, prefix_stability_rate: null }, "loopd-runner": { usd_cost: 0.001, prefix_stability_rate: 1 } } },
    });
    if (rep.arms["loopd-runner"].pareto_status !== "FRONTIER" || rep.arms.plain.pareto_status !== "DOMINATED" || rep.sha256.length !== 64) { console.error("report self-test FAILED"); process.exit(1); }
    console.log("report self-test: PASS", rep.sha256.slice(0, 16)); process.exit(0);
  }
  const rep = buildParetoReport(JSON.parse(readFileSync(args[0], "utf8")));
  const i = args.indexOf("--out");
  if (i >= 0) writeParetoArtifacts(args[i + 1], rep); else process.stdout.write(renderParetoMarkdown(rep));
}
