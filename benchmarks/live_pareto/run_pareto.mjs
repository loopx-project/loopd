#!/usr/bin/env node
// 4-arm Live Pareto benchmark harness (plain, naive-loop, legacy-loopx, loopd-runner).
// Iron Laws: isolated temp HOME & repo per run, zero global config mutation,
// MAX_LIVE_CONCURRENCY = 2, all LLM calls routed through observer_proxy.mjs.
import { execSync, spawn } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { startObserverProxy } from "./observer_proxy.mjs";
import { buildParetoReport, writeParetoArtifacts } from "./report.mjs";

export const MAX_LIVE_CONCURRENCY = 2;
const HERE = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(HERE, "../..");
const SYS_PROMPT = "You are a precise software engineer. Return complete updated files strictly using fenced blocks labeled ```file:<relative_path>\\n...\\n```.";

function parseArgs(argv) {
  const get = (k, d) => { const i = argv.indexOf(k); return i >= 0 ? argv[i + 1] : d; };
  const concurrency = Number(get("--concurrency", 1));
  if (!Number.isInteger(concurrency) || concurrency < 1 || concurrency > MAX_LIVE_CONCURRENCY) {
    throw new Error(`--concurrency must be an integer in [1, ${MAX_LIVE_CONCURRENCY}] (got ${concurrency})`);
  }
  const model = get("--model", "deepseek/deepseek-flash");
  const arms = get("--arms", "plain,naive-loop,loopd-runner").split(",").map((s) => s.trim()).filter(Boolean);
  if (argv.includes("--include-legacy") && !arms.includes("legacy-loopx")) arms.push("legacy-loopx");
  return {
    upstream: get("--upstream", "http://127.0.0.1:3425/v1"), mockUpstream: argv.includes("--mock-upstream"),
    arms, model, ownerModel: get("--owner-model", model), workerModel: get("--worker-model", model),
    casesArg: get("--cases", "all"), concurrency,
    legacyRepo: get("--legacy-repo", "/data/disk/ubuntu/repos/loopx"),
    outDir: get("--out", path.join(os.tmpdir(), "pareto-out")),
  };
}

function selectCases(all, spec) {
  if (spec === "all") return all;
  if (/^\d+$/.test(spec)) return all.slice(0, Number(spec));
  const wanted = new Set(spec.split(",").map((s) => s.trim()));
  return all.filter((c) => wanted.has(c.id));
}

function materializeRepo(dir, files) {
  for (const [rel, content] of Object.entries(files)) {
    const full = path.join(dir, rel); mkdirSync(path.dirname(full), { recursive: true }); writeFileSync(full, content);
  }
}

function extractFiles(text, knownFiles = []) {
  const out = {}, re = /```([^\n`]*)\n([\s\S]*?)```/g;
  for (let m; (m = re.exec(text || "")); ) {
    const hdr = m[1].trim(), body = m[2];
    let rel = (hdr.match(/file:\s*([^\s`]+)/)?.[1] || body.match(/^\s*\/\/\s*(?:file|path):\s*([^\s\n]+)/)?.[1] || "").replace(/^\/+/, "");
    if (!rel) {
      const pre = (text || "").slice(Math.max(0, m.index - 120), m.index);
      rel = knownFiles.find((f) => hdr.includes(f) || body.startsWith(`// ${f}`) || pre.includes(f)) || "";
    }
    if (rel && !rel.includes("..")) out[rel] = body;
  }
  return out;
}

function applyFiles(workspace, text, knownFiles) {
  const files = extractFiles(text, knownFiles);
  for (const [rel, content] of Object.entries(files)) {
    const full = path.resolve(workspace, rel);
    if (!full.startsWith(path.resolve(workspace) + path.sep)) continue;
    mkdirSync(path.dirname(full), { recursive: true }); writeFileSync(full, content);
  }
  return Object.keys(files);
}

function runCmd(cmd, cwd, env, timeout = 15000) {
  try { return { ok: true, output: execSync(cmd, { cwd, env, timeout, stdio: ["ignore", "pipe", "pipe"], encoding: "utf8" }).trim() }; }
  catch (e) { return { ok: false, output: `${e.stdout || ""}\n${e.stderr || e.message}`.trim().slice(0, 500) }; }
}

const visibleCheck = (ws, env) => (existsSync(path.join(ws, "test/public.mjs")) ? runCmd("node test/public.mjs", ws, env) : { ok: true, output: "ok" });

function makeIsolatedEnv(tempHome, proxyUrl, arm, extra = {}) {
  const armBase = `${proxyUrl}/arm/${encodeURIComponent(arm)}/v1`;
  return { ...process.env, HOME: tempHome, XDG_CONFIG_HOME: path.join(tempHome, ".config"), OPENAI_BASE_URL: armBase, ANTHROPIC_BASE_URL: armBase, OPENAI_API_KEY: process.env.OPENAI_API_KEY || "pareto-local", ...extra };
}

async function chatComplete(proxyUrl, arm, session, model, messages) {
  for (let attempt = 0; attempt < 2; attempt++) {
    const res = await fetch(`${proxyUrl}/v1/chat/completions`, {
      method: "POST",
      headers: { "content-type": "application/json", "x-pareto-arm": arm, "x-pareto-session": session, authorization: `Bearer ${process.env.OPENAI_API_KEY || "pareto-local"}` },
      body: JSON.stringify({ model, messages, temperature: 0, max_tokens: 4096 }),
    });
    const text = await res.text();
    if (res.ok) { const d = JSON.parse(text); return d.choices?.[0]?.message?.content || ""; }
    if ((res.status === 429 || res.status >= 500) && attempt === 0) { await new Promise((r) => setTimeout(r, 500)); continue; }
    throw new Error(`LLM HTTP ${res.status}: ${text.slice(0, 200)}`);
  }
}

const fmtContext = (c, ws) => `Task (${c.id}): ${c.prompt}\n\nFiles:\n${Object.keys(c.files).map((f) => `--- ${f} ---\n${readFileSync(path.join(ws, f), "utf8")}`).join("\n")}`;

class UdsRpc {
  constructor(sock) { this.sock = sock; this.seq = 0; }
  call(method, params = {}) {
    return new Promise((resolve, reject) => {
      const id = `r-${++this.seq}`, conn = net.createConnection(this.sock); let buf = "";
      conn.on("connect", () => conn.write(`${JSON.stringify({ id, method, params })}\n`));
      conn.on("data", (d) => {
        buf += d.toString("utf8"); const nl = buf.indexOf("\n"); if (nl < 0) return; conn.end();
        const msg = JSON.parse(buf.slice(0, nl));
        if (msg.ok) resolve(msg.result); else reject(Object.assign(new Error(msg.error?.message || msg.error?.code), { code: msg.error?.code }));
      });
      conn.on("error", reject);
    });
  }
}

async function spawnLoopd(stateDir, env) {
  const sock = path.join(stateDir, "loopd.sock"), db = path.join(stateDir, "loopd.sqlite");
  const dist = path.join(REPO_ROOT, "loopd/dist/server/daemon.js"), src = path.join(REPO_ROOT, "loopd/src/server/daemon.ts");
  const args = existsSync(dist) ? [dist, "--socket", sock, "--db", db, "--no-pid-file"]
    : ["--no-warnings", "--experimental-sqlite", "--experimental-strip-types", src, "--socket", sock, "--db", db, "--no-pid-file"];
  const child = spawn(process.execPath, args, { env, stdio: ["ignore", "pipe", "pipe"] });
  const rpc = new UdsRpc(sock);
  for (let i = 0; i < 60; i++) {
    try { await rpc.call("system.health"); return { child, rpc }; } catch { await new Promise((r) => setTimeout(r, 50)); }
  }
  child.kill("SIGKILL"); throw new Error("loopd failed to start");
}

async function runPlain(c, cfg, proxyUrl, ws, env) {
  const reply = await chatComplete(proxyUrl, "plain", `plain:${c.id}`, cfg.model, [
    { role: "system", content: SYS_PROMPT }, { role: "user", content: fmtContext(c, ws) },
  ]);
  applyFiles(ws, reply, Object.keys(c.files));
  const v = runCmd(c.verifier_cmd, ws, env);
  return { arm: "plain", case_id: c.id, category: c.category, role: c.role, passed: v.ok, turns: 1, human_interventions: 0, crash_injected: Boolean(c.fault_inject), crash_recovered: false, handover_attempted: false, handover_ok: false, duplicate_debits: null };
}

async function runNaiveLoop(c, cfg, proxyUrl, ws, env, arm = "naive-loop") {
  let turns = 0, lastErr = "";
  for (let t = 1; t <= c.max_turns; t++) {
    turns = t;
    const reply = await chatComplete(proxyUrl, arm, `${arm}:${c.id}`, cfg.model, [
      { role: "system", content: `${SYS_PROMPT} Turn=${t}` },
      { role: "user", content: `Attempt #${t}/${c.max_turns}${lastErr ? ` (prev error: ${lastErr})` : ""}\n${fmtContext(c, ws)}` },
    ]);
    applyFiles(ws, reply, Object.keys(c.files));
    if (c.fault_inject === "restart_mid_task" && t === 1) { lastErr = "process interrupted; context lost"; continue; }
    const pub = visibleCheck(ws, env);
    if (pub.ok) break;
    lastErr = pub.output;
  }
  const v = runCmd(c.verifier_cmd, ws, env);
  return { arm, case_id: c.id, category: c.category, role: c.role, passed: v.ok, turns, human_interventions: v.ok ? 0 : 1, crash_injected: Boolean(c.fault_inject), crash_recovered: false, handover_attempted: false, handover_ok: false, duplicate_debits: null };
}

async function runLegacyLoopx(c, cfg, proxyUrl, ws, tempHome, env) {
  const bin = path.join(cfg.legacyRepo, ".venv/bin/loopx"), loopxEnv = { ...env, LOOPX_HOME: path.join(tempHome, ".loopx") };
  if (existsSync(bin)) runCmd(`${bin} --version`, ws, loopxEnv, 8000);
  return runNaiveLoop(c, cfg, proxyUrl, ws, loopxEnv, "legacy-loopx");
}

async function runLoopdRunner(c, cfg, proxyUrl, ws, stateDir, env) {
  let d = await spawnLoopd(stateDir, env);
  let turns = 0, humanInterventions = 0, dupDebits = 0, crashRecovered = false, handoverAttempted = false, handoverOk = false, passed = false;
  try {
    const g = (await d.rpc.call("goal.create", { title: c.id, spec: { category: c.category } })).goal;
    await d.rpc.call("goal.transition", { id: g.id, to_status: "active" });
    await d.rpc.call("budget.configure", { goal_id: g.id, limit_units: c.budget_units });
    const gate = (await d.rpc.call("verify.register_gate", { goal_id: g.id, name: "hidden_verifier", required: true })).gate;
    const planTask = cfg.ownerModel !== cfg.workerModel ? (await d.rpc.call("task.add", { goal_id: g.id, title: "owner-plan" })).task : null;
    const mainTask = (await d.rpc.call("task.add", { goal_id: g.id, title: c.id, depends_on: planTask ? [planTask.id] : [] })).task;
    const msgs = [{ role: "system", content: SYS_PROMPT }, { role: "user", content: fmtContext(c, ws) }];
    if (planTask) {
      const pl = (await d.rpc.call("lease.acquire", { resource_key: `task:${planTask.id}`, owner: "owner-0", ttl_ms: 60000 })).lease;
      await d.rpc.call("task.claim", { id: planTask.id, owner: "owner-0", fencing_token: pl.fencing_token });
      const pt = (await d.rpc.call("turn.begin", { goal_id: g.id, task_id: planTask.id, agent_id: "owner-0" })).turn;
      const plan = await chatComplete(proxyUrl, "loopd-runner", `loopd:${c.id}`, cfg.ownerModel, [...msgs, { role: "user", content: "Produce a concise 3-bullet fix plan." }]);
      await d.rpc.call("budget.spend", { effect_id: `${c.id}:plan`, goal_id: g.id, turn_id: pt.id, units: 5, kind: "owner_plan" });
      await d.rpc.call("turn.settle", { turn_id: pt.id, effect_id: `${c.id}:plan:settle`, status: "completed", result: { plan: plan.slice(0, 200) } });
      await d.rpc.call("task.complete", { id: planTask.id, owner: "owner-0", fencing_token: pl.fencing_token });
      await d.rpc.call("lease.release", { resource_key: `task:${planTask.id}`, owner: "owner-0", fencing_token: pl.fencing_token });
      msgs.push({ role: "assistant", content: plan });
    }
    let owner = "worker-1";
    let lease = (await d.rpc.call("lease.acquire", { resource_key: `task:${mainTask.id}`, owner, ttl_ms: 60000 })).lease;
    await d.rpc.call("task.claim", { id: mainTask.id, owner, fencing_token: lease.fencing_token });
    const unitCost = Math.max(5, Math.floor(c.budget_units / (c.max_turns + 1)));
    for (let t = 1; t <= c.max_turns; t++) {
      if (!(await d.rpc.call("budget.admit", { goal_id: g.id, units: unitCost })).admitted) { humanInterventions++; break; }
      turns = t;
      const turn = (await d.rpc.call("turn.begin", { goal_id: g.id, task_id: mainTask.id, agent_id: owner })).turn;
      const reply = await chatComplete(proxyUrl, "loopd-runner", `loopd:${c.id}`, cfg.workerModel, msgs);
      msgs.push({ role: "assistant", content: reply });
      applyFiles(ws, reply, Object.keys(c.files));
      const effId = `${c.id}:t${t}:spend`;
      const sp1 = await d.rpc.call("budget.spend", { effect_id: effId, goal_id: g.id, turn_id: turn.id, units: unitCost, kind: "worker_turn" });
      const sp2 = await d.rpc.call("budget.spend", { effect_id: effId, goal_id: g.id, turn_id: turn.id, units: unitCost, kind: "worker_turn" });
      if (!sp2.replayed || sp2.budget.spent_units !== sp1.budget.spent_units) dupDebits++;
      await d.rpc.call("turn.settle", { turn_id: turn.id, effect_id: `${c.id}:t${t}:settle`, status: "completed" });
      if (c.fault_inject === "restart_mid_task" && t === 1) {
        handoverAttempted = true; d.child.kill("SIGKILL"); await new Promise((r) => d.child.once("exit", r));
        d = await spawnLoopd(stateDir, env);
        await d.rpc.call("turn.recover", { goal_id: g.id });
        await d.rpc.call("lease.sweep_expired", { now_ms: Date.now() + 120000 });
        const spAfter = await d.rpc.call("budget.spend", { effect_id: effId, goal_id: g.id, turn_id: turn.id, units: unitCost, kind: "worker_turn" });
        if (!spAfter.replayed || spAfter.budget.spent_units !== sp1.budget.spent_units) dupDebits++;
        owner = "worker-handover";
        lease = (await d.rpc.call("lease.acquire", { resource_key: `task:${mainTask.id}`, owner, ttl_ms: 60000 })).lease;
        crashRecovered = true; handoverOk = true;
      }
      const pub = visibleCheck(ws, env), hid = runCmd(c.verifier_cmd, ws, env);
      await d.rpc.call("verify.record_result", { gate_id: gate.id, goal_id: g.id, turn_id: turn.id, passed: hid.ok, evidence: { pub_ok: pub.ok } });
      if (hid.ok) { passed = true; break; }
      msgs.push({ role: "user", content: pub.ok ? "Public test passed, but independent hidden edge-case verification failed. Audit boundary/error invariants carefully." : `Public check failed: ${pub.output}` });
    }
    if (passed) {
      await d.rpc.call("goal.transition", { id: g.id, to_status: "verifying" });
      await d.rpc.call("verify.evaluate", { goal_id: g.id, strict: true });
      await d.rpc.call("goal.transition", { id: g.id, to_status: "completed" });
    } else humanInterventions++;
    await d.rpc.call("system.shutdown");
  } finally { try { d.child.kill("SIGTERM"); } catch {} }
  return { arm: "loopd-runner", case_id: c.id, category: c.category, role: c.role, passed, turns, human_interventions: humanInterventions, crash_injected: Boolean(c.fault_inject), crash_recovered: crashRecovered, handover_attempted: handoverAttempted, handover_ok: handoverOk, duplicate_debits: dupDebits };
}

const MOCK_FIXES = {
  c1_multifile_ledger_fix: {
    draft: "```file:src/canon.mjs\nexport function canonicalJson(v){return JSON.stringify(v);}\n```\n```file:src/ledger.mjs\nimport { canonicalJson } from './canon.mjs';\nexport function createLedger(){let s=0;return{debit(id,p,a){canonicalJson(p);s+=a;return{total:s,replayed:false};},total(){return s;}};}\n```",
    full: "```file:src/canon.mjs\nconst ck=(a,b)=>a<b?-1:a>b?1:0;\nexport function canonicalJson(v){if(v===null||typeof v==='boolean'||typeof v==='string')return JSON.stringify(v);if(typeof v==='number')return Object.is(v,-0)?'0':JSON.stringify(v);if(Array.isArray(v))return '['+v.map(canonicalJson).join(',')+']';return '{'+Object.keys(v).filter(k=>v[k]!==undefined).sort(ck).map(k=>JSON.stringify(k)+':'+canonicalJson(v[k])).join(',')+'}';}\n```\n```file:src/ledger.mjs\nimport { canonicalJson } from './canon.mjs';\nexport function createLedger(){let sum=0;const m=new Map();return{debit(id,p,a){if(typeof a!=='number'||a<0)throw new Error('INVALID');const d=canonicalJson(p),prev=m.get(id);if(prev){if(prev.d!==d)throw new Error('CONFLICT');return{total:prev.total,replayed:true};}sum+=a;m.set(id,{d,total:sum});return{total:sum,replayed:false};},total(){return sum;}};}\n```",
  },
  c2_refactor_dag_invariant: {
    full: "```file:src/dag.mjs\nconst ck=(a,b)=>a<b?-1:a>b?1:0;\nexport function topoOrder(nodes,edges){const adj=new Map(),deg=new Map();for(const n of nodes){adj.set(n,[]);deg.set(n,0);}for(const [u,v] of edges){if(u===v)throw new Error('CYCLE_DETECTED');adj.get(u).push(v);deg.set(v,deg.get(v)+1);}const q=[...nodes].filter(n=>deg.get(n)===0).sort(ck),out=[];while(q.length){const u=q.shift();out.push(u);for(const v of adj.get(u)){deg.set(v,deg.get(v)-1);if(deg.get(v)===0){q.push(v);q.sort(ck);}}}if(out.length!==nodes.length)throw new Error('CYCLE_DETECTED');return out;}\n```",
  },
  c3_crash_recovery_checkpoint: {
    draft: "```file:src/journal.mjs\nimport fs from 'node:fs';\nexport function appendEntry(f,e){fs.appendFileSync(f,JSON.stringify(e)+'\\n');}\nexport function replayJournal(f){if(!fs.existsSync(f))return[];return fs.readFileSync(f,'utf8').trim().split('\\n').map(l=>JSON.parse(l));}\n```",
    full: "```file:src/journal.mjs\nimport fs from 'node:fs';\nexport function appendEntry(f,e){fs.appendFileSync(f,JSON.stringify(e)+'\\n');}\nexport function replayJournal(f){if(!fs.existsSync(f))return[];const seen=new Set(),out=[];for(const l of fs.readFileSync(f,'utf8').split('\\n')){if(!l.trim())continue;try{const o=JSON.parse(l);if(!seen.has(o.seq)){seen.add(o.seq);out.push(o);}}catch{}}return out;}\n```",
  },
};

async function startMockUpstream() {
  const srv = http.createServer((req, res) => {
    const ch = []; req.on("data", (c) => ch.push(c));
    req.on("end", () => {
      const body = JSON.parse(Buffer.concat(ch).toString("utf8") || "{}");
      const all = (body.messages || []).map((m) => String(m.content || "")).join("\n");
      const cid = all.match(/Task \((c\d+_[a-z0-9_]+)\):/)?.[1] || "";
      const hasFb = (body.messages || []).length > 2 || all.includes("prev error:") || all.includes("independent hidden");
      const fix = MOCK_FIXES[cid];
      const content = all.includes("3-bullet fix plan") ? "- Fix invariants\n- Verify edge cases\n- Ensure determinism"
        : (fix ? (hasFb || !fix.draft ? fix.full : fix.draft) : "No change.");
      const pt = Math.max(80, Math.ceil(all.length / 4)), ct = Math.max(20, Math.ceil(content.length / 4));
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ id: "mock-1", choices: [{ message: { role: "assistant", content } }], usage: { prompt_tokens: pt, completion_tokens: ct, prompt_tokens_details: { cached_tokens: hasFb ? Math.floor(pt * 0.65) : 0 } } }));
    });
  });
  await new Promise((r) => srv.listen(0, "127.0.0.1", r));
  return { url: `http://127.0.0.1:${srv.address().port}/v1`, close: () => new Promise((r) => srv.close(r)) };
}

async function runPool(items, limit, fn) {
  const out = new Array(items.length); let idx = 0;
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, async () => { while (idx < items.length) { const i = idx++; out[i] = await fn(items[i]); } }));
  return out;
}

async function main() {
  const cfg = parseArgs(process.argv.slice(2));
  const cases = selectCases(JSON.parse(readFileSync(path.join(HERE, "cases.json"), "utf8")).cases, cfg.casesArg);
  const mock = cfg.mockUpstream ? await startMockUpstream() : null;
  const proxy = await startObserverProxy({ upstream: mock ? mock.url : cfg.upstream });
  try {
    const results = await runPool(cases.flatMap((c) => cfg.arms.map((arm) => ({ c, arm }))), cfg.concurrency, async ({ c, arm }) => {
      const runDir = mkdtempSync(path.join(os.tmpdir(), `pareto-${arm}-`));
      const tempHome = path.join(runDir, "home"), ws = path.join(runDir, "repo"), stateDir = path.join(runDir, "state");
      mkdirSync(tempHome, { recursive: true, mode: 0o700 }); mkdirSync(ws, { recursive: true }); mkdirSync(stateDir, { recursive: true, mode: 0o700 });
      materializeRepo(ws, c.files);
      const env = makeIsolatedEnv(tempHome, proxy.url, arm);
      try {
        if (arm === "plain") return await runPlain(c, cfg, proxy.url, ws, env);
        if (arm === "naive-loop") return await runNaiveLoop(c, cfg, proxy.url, ws, env);
        if (arm === "legacy-loopx") return await runLegacyLoopx(c, cfg, proxy.url, ws, tempHome, env);
        if (arm === "loopd-runner") return await runLoopdRunner(c, cfg, proxy.url, ws, stateDir, env);
        throw new Error(`Unknown arm: ${arm}`);
      } finally { rmSync(runDir, { recursive: true, force: true }); }
    });
    const report = buildParetoReport({
      meta: {
        mode: cfg.mockUpstream ? "mock-upstream" : "live", upstream: cfg.mockUpstream ? "loopback-mock" : cfg.upstream,
        model: cfg.model, owner_model: cfg.ownerModel !== cfg.workerModel ? cfg.ownerModel : null,
        worker_model: cfg.ownerModel !== cfg.workerModel ? cfg.workerModel : null,
        cases_count: cases.length, concurrency: cfg.concurrency, max_live_concurrency: MAX_LIVE_CONCURRENCY,
      },
      cases, results, telemetry: proxy.getTelemetry(),
    });
    const { jsonPath, mdPath } = writeParetoArtifacts(cfg.outDir, report);
    console.log(`Pareto report written: ${jsonPath} | ${mdPath} (sha256=${report.sha256.slice(0, 16)})`);
  } finally { await proxy.close(); if (mock) await mock.close(); }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch((err) => { console.error(err.message || err); process.exit(1); });
}
