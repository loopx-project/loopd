#!/usr/bin/env node
// 4-arm Live Pareto harness (isolated temp HOME/repo, MAX_LIVE_CONCURRENCY=2, observer_proxy).
import { execSync, spawn } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import http from "node:http"; import net from "node:net"; import os from "node:os"; import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { startObserverProxy } from "./observer_proxy.mjs";
import { buildParetoReport, writeParetoArtifacts } from "./report.mjs";

export const MAX_LIVE_CONCURRENCY = 2;
const HERE = path.dirname(fileURLToPath(import.meta.url)), REPO_ROOT = path.resolve(HERE, "../..");
const SYS_PROMPT = "Return complete updated files using fenced blocks labeled ```file:<relative_path>\\n...\\n```.";

function parseArgs(argv) {
  const get = (k, d) => { const i = argv.indexOf(k); return i >= 0 ? argv[i + 1] : d; };
  const concurrency = Number(get("--concurrency", 1));
  if (!Number.isInteger(concurrency) || concurrency < 1 || concurrency > MAX_LIVE_CONCURRENCY) throw new Error(`--concurrency must be in [1, ${MAX_LIVE_CONCURRENCY}]`);
  const model = get("--model", "deepseek/deepseek-flash"), maxTokens = Number(get("--max-tokens", 16384));
  const arms = get("--arms", "plain,naive-loop,loopd-runner").split(",").map((s) => s.trim()).filter(Boolean);
  if (argv.includes("--include-legacy") && !arms.includes("legacy-loopx")) arms.push("legacy-loopx");
  return { upstream: get("--upstream", "http://127.0.0.1:3425/v1"), mockUpstream: argv.includes("--mock-upstream"), arms, model, ownerModel: get("--owner-model", model), workerModel: get("--worker-model", model), maxTokens, casesArg: get("--cases", "all"), concurrency, legacyRepo: get("--legacy-repo", "/data/disk/ubuntu/repos/loopx"), outDir: get("--out", path.join(os.tmpdir(), "pareto-out")) };
}

const selectCases = (all, s) => s === "all" ? all : /^\d+$/.test(s) ? all.slice(0, Number(s)) : all.filter((c) => new Set(s.split(",").map((x) => x.trim())).has(c.id));
const materializeRepo = (dir, files) => { for (const [r, c] of Object.entries(files)) { const f = path.join(dir, r); mkdirSync(path.dirname(f), { recursive: true }); writeFileSync(f, c); } };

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

function applyFiles(ws, text, known) {
  const files = extractFiles(text, known), base = path.resolve(ws) + path.sep;
  for (const [r, v] of Object.entries(files)) {
    const f = path.resolve(ws, r); if (!f.startsWith(base)) continue;
    mkdirSync(path.dirname(f), { recursive: true }); writeFileSync(f, v);
  }
  return Object.keys(files);
}

const runCmd = (cmd, cwd, env, timeout = 15000) => {
  try { return { ok: true, output: execSync(cmd, { cwd, env, timeout, stdio: ["ignore", "pipe", "pipe"], encoding: "utf8" }).trim() }; }
  catch (e) { return { ok: false, output: `${e.stdout || ""}\n${e.stderr || e.message}`.trim().slice(0, 500) }; }
};
const visibleCheck = (ws, env) => (existsSync(path.join(ws, "test/public.mjs")) ? runCmd("node test/public.mjs", ws, env) : { ok: true, output: "ok" });
const makeIsolatedEnv = (h, p, a, x = {}) => { const b = `${p}/arm/${encodeURIComponent(a)}/v1`; return { ...process.env, HOME: h, XDG_CONFIG_HOME: path.join(h, ".config"), OPENAI_BASE_URL: b, ANTHROPIC_BASE_URL: b, OPENAI_API_KEY: process.env.OPENAI_API_KEY || "pareto-local", ...x }; };

const sanitizeDiag = (s) => String(s || "").replace(/\/tmp\/[^\s:)]+/g, "<ws>").split("\n").filter((l) => /AssertionError|Error:|expected|actual|ERR_/.test(l)).slice(0, 4).join(" | ").slice(0, 260) || String(s || "").slice(0, 200);

async function chatComplete(url, arm, session, model, messages, maxTokens = 16384) {
  for (let i = 0; i < 2; i++) {
    try {
      const res = await fetch(`${url}/v1/chat/completions`, {
        method: "POST", signal: AbortSignal.timeout(180_000),
        headers: { "content-type": "application/json", "x-pareto-arm": arm, "x-pareto-session": session, authorization: `Bearer ${process.env.OPENAI_API_KEY || "pareto-local"}` },
        body: JSON.stringify({ model, messages, temperature: 0, max_tokens: maxTokens }),
      });
      const text = await res.text();
      if (res.ok) return JSON.parse(text).choices?.[0]?.message?.content || "";
      if ((res.status === 429 || res.status >= 500) && i === 0) { await new Promise((r) => setTimeout(r, 800)); continue; }
      throw new Error(`LLM HTTP ${res.status}: ${text.slice(0, 200)}`);
    } catch (e) { if (i === 0 && /TimeoutError|AbortError|fetch failed/i.test(String(e))) continue; throw e; }
  }
}

async function withHeartbeat(rpc, key, owner, token, fn) {
  const iv = setInterval(() => { rpc.call("lease.renew", { resource_key: key, owner, fencing_token: token, ttl_ms: 60000 }).catch(() => {}); }, 20000);
  try { return await fn(); } finally { clearInterval(iv); }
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

async function spawnLoopd(dir, env) {
  const sock = path.join(dir, "loopd.sock"), db = path.join(dir, "loopd.sqlite"), dist = path.join(REPO_ROOT, "loopd/dist/server/daemon.js");
  const args = existsSync(dist) ? [dist, "--socket", sock, "--db", db, "--no-pid-file"] : ["--no-warnings", "--experimental-sqlite", "--experimental-strip-types", path.join(REPO_ROOT, "loopd/src/server/daemon.ts"), "--socket", sock, "--db", db, "--no-pid-file"];
  const child = spawn(process.execPath, args, { env, stdio: ["ignore", "pipe", "pipe"] }), rpc = new UdsRpc(sock);
  for (let i = 0; i < 60; i++) { try { await rpc.call("system.health"); return { child, rpc }; } catch { await new Promise((r) => setTimeout(r, 50)); } }
  child.kill("SIGKILL"); throw new Error("loopd failed to start");
}

const mkRes = (arm, c, x = {}) => ({ arm, case_id: c.id, category: c.category, role: c.role, passed: false, turns: 1, human_interventions: 0, crash_injected: Boolean(c.fault_inject), crash_recovered: false, handover_attempted: false, handover_ok: false, duplicate_debits: null, ...x });

async function runPlain(c, cfg, proxyUrl, ws, env) {
  const reply = await chatComplete(proxyUrl, "plain", `plain:${c.id}`, cfg.model, [{ role: "system", content: SYS_PROMPT }, { role: "user", content: fmtContext(c, ws) }], cfg.maxTokens);
  applyFiles(ws, reply, Object.keys(c.files));
  return mkRes("plain", c, { passed: runCmd(c.verifier_cmd, ws, env).ok });
}

async function runNaiveLoop(c, cfg, proxyUrl, ws, env, arm = "naive-loop") {
  let turns = 0, lastErr = "";
  for (let t = 1; t <= c.max_turns; t++) {
    turns = t;
    const reply = await chatComplete(proxyUrl, arm, `${arm}:${c.id}`, cfg.model, [
      { role: "system", content: `${SYS_PROMPT} Turn=${t}` },
      { role: "user", content: `Attempt #${t}/${c.max_turns}${lastErr ? ` (prev error: ${lastErr})` : ""}\n${fmtContext(c, ws)}` },
    ], cfg.maxTokens);
    applyFiles(ws, reply, Object.keys(c.files));
    if (c.fault_inject === "restart_mid_task" && t === 1) { lastErr = "process interrupted; context lost"; continue; }
    const pub = visibleCheck(ws, env);
    if (pub.ok) break;
    lastErr = pub.output;
  }
  const v = runCmd(c.verifier_cmd, ws, env);
  return mkRes(arm, c, { passed: v.ok, turns, human_interventions: v.ok ? 0 : 1 });
}

async function runLegacyLoopx(c, cfg, proxyUrl, ws, tempHome, env) {
  const bin = path.join(cfg.legacyRepo, ".venv/bin/loopx"), loopxEnv = { ...env, LOOPX_HOME: path.join(tempHome, ".loopx") };
  if (existsSync(bin)) runCmd(`${bin} --version`, ws, loopxEnv, 8000);
  return runNaiveLoop(c, cfg, proxyUrl, ws, loopxEnv, "legacy-loopx");
}

async function runLoopdRunner(c, cfg, proxyUrl, ws, stateDir, env) {
  let d = await spawnLoopd(stateDir, env);
  let turns = 0, humanInterventions = 0, dupDebits = 0, crashRecovered = false, handoverAttempted = false, handoverOk = false, passed = false;
  const call = (m, p) => d.rpc.call(m, p);
  try {
    const g = (await call("goal.create", { title: c.id, spec: { category: c.category } })).goal;
    await call("goal.transition", { id: g.id, to_status: "active" });
    await call("budget.configure", { goal_id: g.id, limit_units: c.budget_units });
    const gate = (await call("verify.register_gate", { goal_id: g.id, name: "hidden_verifier", required: true })).gate;
    const planTask = cfg.ownerModel !== cfg.workerModel ? (await call("task.add", { goal_id: g.id, title: "owner-plan" })).task : null;
    const mainTask = (await call("task.add", { goal_id: g.id, title: c.id, depends_on: planTask ? [planTask.id] : [] })).task;
    const msgs = [{ role: "system", content: SYS_PROMPT }, { role: "user", content: fmtContext(c, ws) }];
    const spend = (effect_id, turn_id, units, kind) => call("budget.spend", { effect_id, goal_id: g.id, turn_id, units, kind });
    if (planTask) {
      const pk = `task:${planTask.id}`, pl = (await call("lease.acquire", { resource_key: pk, owner: "owner-0", ttl_ms: 60000 })).lease;
      await call("task.claim", { id: planTask.id, owner: "owner-0", fencing_token: pl.fencing_token });
      const pt = (await call("turn.begin", { goal_id: g.id, task_id: planTask.id, agent_id: "owner-0" })).turn;
      const plan = await withHeartbeat(d.rpc, pk, "owner-0", pl.fencing_token, () => chatComplete(proxyUrl, "loopd-runner", `loopd:${c.id}`, cfg.ownerModel, [...msgs, { role: "user", content: "Produce a concise 3-bullet fix plan." }], cfg.maxTokens));
      await spend(`${c.id}:plan`, pt.id, 5, "owner_plan");
      await call("turn.settle", { turn_id: pt.id, effect_id: `${c.id}:plan:settle`, status: "completed", result: { plan: plan.slice(0, 200) } });
      await call("task.complete", { id: planTask.id, owner: "owner-0", fencing_token: pl.fencing_token });
      await call("lease.release", { resource_key: pk, owner: "owner-0", fencing_token: pl.fencing_token });
      msgs.push({ role: "assistant", content: plan });
    }
    let owner = "worker-1", tk = `task:${mainTask.id}`, lease = (await call("lease.acquire", { resource_key: tk, owner, ttl_ms: 60000 })).lease;
    await call("task.claim", { id: mainTask.id, owner, fencing_token: lease.fencing_token });
    const unitCost = Math.max(5, Math.floor(c.budget_units / (c.max_turns + 1)));
    for (let t = 1; t <= c.max_turns; t++) {
      if (!(await call("budget.admit", { goal_id: g.id, units: unitCost })).admitted) { humanInterventions++; break; }
      turns = t;
      const turn = (await call("turn.begin", { goal_id: g.id, task_id: mainTask.id, agent_id: owner })).turn;
      const reply = await withHeartbeat(d.rpc, tk, owner, lease.fencing_token, () => chatComplete(proxyUrl, "loopd-runner", `loopd:${c.id}`, cfg.workerModel, msgs, cfg.maxTokens));
      msgs.push({ role: "assistant", content: reply });
      applyFiles(ws, reply, Object.keys(c.files));
      const effId = `${c.id}:t${t}:spend`, sp1 = await spend(effId, turn.id, unitCost, "worker_turn"), sp2 = await spend(effId, turn.id, unitCost, "worker_turn");
      if (!sp2.replayed || sp2.budget.spent_units !== sp1.budget.spent_units) dupDebits++;
      await call("turn.settle", { turn_id: turn.id, effect_id: `${c.id}:t${t}:settle`, status: "completed" });
      if (c.fault_inject === "restart_mid_task" && t === 1) {
        handoverAttempted = true; d.child.kill("SIGKILL"); await new Promise((r) => d.child.once("exit", r));
        d = await spawnLoopd(stateDir, env);
        await call("turn.recover", { goal_id: g.id });
        await call("lease.sweep_expired", { now_ms: Math.max(Date.now(), lease.expires_at_ms) + 120000 });
        const spAfter = await spend(effId, turn.id, unitCost, "worker_turn");
        if (!spAfter.replayed || spAfter.budget.spent_units !== sp1.budget.spent_units) dupDebits++;
        owner = "worker-handover";
        lease = (await call("lease.acquire", { resource_key: tk, owner, ttl_ms: 60000 })).lease;
        crashRecovered = true; handoverOk = true;
      }
      const pub = visibleCheck(ws, env), hid = runCmd(c.verifier_cmd, ws, env), diag = hid.ok ? "" : sanitizeDiag(hid.output);
      await call("verify.record_result", { gate_id: gate.id, goal_id: g.id, turn_id: turn.id, passed: hid.ok, evidence: { pub_ok: pub.ok, ...(diag ? { diag } : {}) } });
      if (hid.ok) { passed = true; break; }
      msgs.push({ role: "user", content: pub.ok ? `Independent verifier failed (${diag}). Fix and return complete files.` : `Public check failed: ${pub.output}` });
    }
    if (passed) {
      await call("goal.transition", { id: g.id, to_status: "verifying" });
      await call("verify.evaluate", { goal_id: g.id, strict: true });
      await call("goal.transition", { id: g.id, to_status: "completed" });
    } else humanInterventions++;
    await call("system.shutdown");
  } finally { try { d.child.kill("SIGTERM"); } catch {} }
  return mkRes("loopd-runner", c, { passed, turns, human_interventions: humanInterventions, crash_recovered: crashRecovered, handover_attempted: handoverAttempted, handover_ok: handoverOk, duplicate_debits: dupDebits });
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
      const hasFb = (body.messages || []).length > 2 || all.includes("prev error:") || all.includes("Independent verifier");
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
        const res = arm === "plain" ? await runPlain(c, cfg, proxy.url, ws, env)
          : arm === "naive-loop" ? await runNaiveLoop(c, cfg, proxy.url, ws, env)
          : arm === "legacy-loopx" ? await runLegacyLoopx(c, cfg, proxy.url, ws, tempHome, env)
          : arm === "loopd-runner" ? await runLoopdRunner(c, cfg, proxy.url, ws, stateDir, env)
          : (() => { throw new Error(`Unknown arm: ${arm}`); })();
        if (!cfg.mockUpstream) process.stderr.write(`[pareto] ${arm} ${c.id}: ${res.passed ? "PASS" : "FAIL"} (${res.turns}t)\n`);
        return res;
      } finally { rmSync(runDir, { recursive: true, force: true }); }
    });
    const report = buildParetoReport({
      meta: { mode: cfg.mockUpstream ? "mock-upstream" : "live", upstream: cfg.mockUpstream ? "loopback-mock" : cfg.upstream, model: cfg.model, owner_model: cfg.ownerModel !== cfg.workerModel ? cfg.ownerModel : null, worker_model: cfg.ownerModel !== cfg.workerModel ? cfg.workerModel : null, cases_count: cases.length, concurrency: cfg.concurrency, max_live_concurrency: MAX_LIVE_CONCURRENCY },
      cases, results, telemetry: proxy.getTelemetry(),
    });
    const { jsonPath, mdPath } = writeParetoArtifacts(cfg.outDir, report);
    console.log(`Pareto report: ${jsonPath} | ${mdPath} (sha256=${report.sha256.slice(0, 16)})`);
  } finally { await proxy.close(); if (mock) await mock.close(); }
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) main().catch((e) => { console.error(e.message || e); process.exit(1); });
