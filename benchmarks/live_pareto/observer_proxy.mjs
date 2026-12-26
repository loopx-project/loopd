#!/usr/bin/env node
// Transparent loopback LLM telemetry proxy (zero external deps, Node 24 stdlib).
import { createHash } from "node:crypto";
import { writeFileSync } from "node:fs";
import http from "node:http";
import https from "node:https";
import { performance } from "node:perf_hooks";
import { pathToFileURL } from "node:url";

const PRICES = {
  "deepseek/deepseek-flash": [0.14, 0.28, 0.014],
  "deepseek/deepseek-v4-pro": [0.55, 2.19, 0.14],
  "zai/glm-5.3-flash": [0.1, 0.2, 0.01],
  "zai/glm-5.3-flashx": [0.15, 0.3, 0.015],
  "zai/glm-5.4": [0.5, 1.5, 0.1],
  "minimax-cn/MiniMax-M4": [0.3, 1.2, 0.03],
  "moonshot-cn/kimi-k3.1-pro": [0.6, 2.5, 0.15],
  "codex/": [2.0, 8.0, 0.5],
  default: [0.5, 1.5, 0.05],
};
const sha256 = (s) => createHash("sha256").update(s, "utf8").digest("hex");

export function estimateUsd(model = "", pt = 0, ct = 0, cached = 0) {
  const key = PRICES[model] ? model : Object.keys(PRICES).find((k) => k.endsWith("/") && model.startsWith(k)) || "default";
  const [pin, pout, pc] = PRICES[key];
  return (Math.max(0, pt - cached) * pin + cached * pc + ct * pout) / 1e6;
}

function extractPrompt(p, b) {
  if (!b || typeof b !== "object") return "";
  const f = (v) => (typeof v === "string" ? v : JSON.stringify(v ?? ""));
  if (p.includes("/messages")) return `sys:${f(b.system)}\nmsg:${f(b.messages)}`;
  if (p.includes("/responses")) return `ins:${f(b.instructions)}\nin:${f(b.input)}`;
  return Array.isArray(b.messages) ? b.messages.map((m) => `${m.role || ""}:${f(m.content)}`).join("\n") : f(b.prompt || b.input || "");
}

function parseUsage(ct, buf) {
  const u = { prompt_tokens: 0, completion_tokens: 0, cached_tokens: 0 };
  const add = (x) => {
    if (!x || typeof x !== "object") return;
    const pt = x.prompt_tokens ?? x.input_tokens, out = x.completion_tokens ?? x.output_tokens;
    const ca = x.prompt_tokens_details?.cached_tokens ?? x.input_tokens_details?.cached_tokens ?? x.prompt_cache_hit_tokens ?? x.cache_read_input_tokens;
    if (Number.isFinite(pt)) u.prompt_tokens = Math.max(u.prompt_tokens, pt);
    if (Number.isFinite(out)) u.completion_tokens = Math.max(u.completion_tokens, out);
    if (Number.isFinite(ca)) u.cached_tokens = Math.max(u.cached_tokens, ca);
  };
  const txt = buf.toString("utf8");
  const lines = (ct || "").includes("text/event-stream") || txt.startsWith("data:")
    ? txt.split("\n").filter((l) => l.startsWith("data:")).map((l) => l.slice(5).trim()).filter((l) => l && l !== "[DONE]")
    : [txt];
  for (const s of lines) {
    try { const j = JSON.parse(s); add(j.usage || j.response?.usage || j.message?.usage); } catch {}
  }
  return u;
}

const joinPath = (base, p) => { const b = base.replace(/\/+$/, ""); return !b || p === b || p.startsWith(`${b}/`) ? p : `${b}${p.startsWith("/") ? p : `/${p}`}`; };

export async function startObserverProxy({ upstream = "http://127.0.0.1:3425/v1", port = 0, prefixChars = 512 } = {}) {
  const up = new URL(upstream), tr = up.protocol === "https:" ? https : http;
  const st = { requests: [], arms: {}, last: new Map() };
  const armOf = (a) => (st.arms[a] ||= {
    requests: 0, req_bytes: 0, res_bytes: 0, prompt_tokens: 0, completion_tokens: 0, cached_tokens: 0,
    usd_cost: 0, ttft_sum: 0, lat_sum: 0, prefix_checks: 0, prefix_hits: 0, retries_429: 0, errors_5xx: 0, last_prefix_sha256: null,
  });

  const srv = http.createServer((req, res) => {
    if (req.url === "/_pareto/stats") { res.writeHead(200, { "content-type": "application/json" }); return res.end(JSON.stringify(getTelemetry())); }
    const t0 = performance.now();
    let reqPath = req.url || "/", arm = String(req.headers["x-pareto-arm"] || "default");
    const m = reqPath.match(/^\/arm\/([^/]+)(\/.*)$/);
    if (m) { arm = decodeURIComponent(m[1]); reqPath = m[2]; }
    const sess = String(req.headers["x-pareto-session"] || "default"), chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", () => {
      const reqBuf = Buffer.concat(chunks);
      let body = null; try { body = reqBuf.length ? JSON.parse(reqBuf.toString("utf8")) : null; } catch {}
      const isLlm = /\/(chat\/completions|responses|messages)(\?|$)/.test(reqPath);
      const pStr = isLlm ? extractPrompt(reqPath, body) : "";
      const pSha = isLlm ? sha256(pStr.slice(0, prefixChars)) : null;
      let pHit = null;
      if (isLlm && pStr) {
        const sk = `${arm}::${sess}`, prev = st.last.get(sk);
        if (prev !== undefined) { const k = Math.min(prefixChars, prev.length); pHit = k > 0 && sha256(prev.slice(0, k)) === sha256(pStr.slice(0, k)); }
        st.last.set(sk, pStr);
      }
      const hdrs = { ...req.headers, host: up.host };
      delete hdrs["x-pareto-arm"]; delete hdrs["x-pareto-session"]; delete hdrs["accept-encoding"];
      const upReq = tr.request({ hostname: up.hostname, port: up.port || (up.protocol === "https:" ? 443 : 80), path: joinPath(up.pathname, reqPath), method: req.method, headers: hdrs }, (upRes) => {
        let ttft = null, resBytes = 0, cap = 0; const rc = [];
        res.writeHead(upRes.statusCode || 502, upRes.headers);
        upRes.on("data", (c) => { if (ttft === null) ttft = performance.now() - t0; resBytes += c.length; if (cap < 2097152) { rc.push(c); cap += c.length; } res.write(c); });
        upRes.on("end", () => {
          res.end();
          if (!isLlm) return;
          const lat = performance.now() - t0, status = upRes.statusCode || 0;
          const u = parseUsage(String(upRes.headers["content-type"] || ""), Buffer.concat(rc));
          const usd = estimateUsd(body?.model || "", u.prompt_tokens, u.completion_tokens, u.cached_tokens);
          const rec = { arm, session: sess, path: reqPath, model: body?.model || "", status, stream: Boolean(body?.stream), req_bytes: reqBuf.length, res_bytes: resBytes, ttft_ms: +(ttft ?? lat).toFixed(2), latency_ms: +lat.toFixed(2), prefix_sha256: pSha, prefix_hit: pHit, ...u, usd_cost: +usd.toFixed(6) };
          st.requests.push(rec);
          const a = armOf(arm);
          a.requests++; a.req_bytes += rec.req_bytes; a.res_bytes += rec.res_bytes; a.last_prefix_sha256 = pSha;
          a.prompt_tokens += u.prompt_tokens; a.completion_tokens += u.completion_tokens; a.cached_tokens += u.cached_tokens;
          a.usd_cost = +(a.usd_cost + usd).toFixed(6); a.ttft_sum += rec.ttft_ms; a.lat_sum += rec.latency_ms;
          if (pHit !== null) { a.prefix_checks++; if (pHit) a.prefix_hits++; }
          if (status === 429) a.retries_429++;
          if (status >= 500) a.errors_5xx++;
        });
      });
      upReq.on("error", (e) => { if (!res.headersSent) res.writeHead(502, { "content-type": "application/json" }); res.end(JSON.stringify({ error: { message: e.message } })); if (isLlm) armOf(arm).errors_5xx++; });
      upReq.end(reqBuf);
    });
  });
  await new Promise((r) => srv.listen(port, "127.0.0.1", r));
  const actualPort = srv.address().port;
  const getTelemetry = () => ({
    upstream, port: actualPort, requests: st.requests,
    arms: Object.fromEntries(Object.entries(st.arms).map(([k, v]) => [k, {
      ...v,
      avg_ttft_ms: v.requests ? +(v.ttft_sum / v.requests).toFixed(2) : 0,
      avg_latency_ms: v.requests ? +(v.lat_sum / v.requests).toFixed(2) : 0,
      prefix_stability_rate: v.prefix_checks ? +(v.prefix_hits / v.prefix_checks).toFixed(4) : null,
    }])),
  });
  return { port: actualPort, url: `http://127.0.0.1:${actualPort}`, baseV1Url: `http://127.0.0.1:${actualPort}/v1`, getTelemetry, close: () => new Promise((r) => srv.close(r)) };
}

async function runSelfTest() {
  let n = 0;
  const mock = http.createServer((req, res) => {
    const ch = []; req.on("data", (c) => ch.push(c));
    req.on("end", () => {
      n++; const b = JSON.parse(Buffer.concat(ch).toString("utf8") || "{}");
      if (n === 3) { res.writeHead(429, { "content-type": "application/json" }); return res.end('{"error":"rate"}'); }
      if (b.stream) {
        res.writeHead(200, { "content-type": "text/event-stream" });
        res.write('data: {"choices":[{"delta":{"content":"ok"}}]}\n\ndata: {"usage":{"prompt_tokens":120,"completion_tokens":30,"prompt_tokens_details":{"cached_tokens":80}}}\n\n');
        return res.end("data: [DONE]\n\n");
      }
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify(req.url.includes("/messages")
        ? { id: "m1", content: [{ text: "ok" }], usage: { input_tokens: 100, output_tokens: 20, cache_read_input_tokens: 50 } }
        : { id: "c1", choices: [{ message: { content: "ok" } }], usage: { prompt_tokens: 100, completion_tokens: 25, prompt_tokens_details: { cached_tokens: 0 } } }));
    });
  });
  await new Promise((r) => mock.listen(0, "127.0.0.1", r));
  const proxy = await startObserverProxy({ upstream: `http://127.0.0.1:${mock.address().port}/v1` });
  try {
    const post = (p, arm, sess, b) => fetch(`${proxy.url}${p}`, { method: "POST", headers: { "content-type": "application/json", "x-pareto-arm": arm, "x-pareto-session": sess }, body: JSON.stringify(b) }).then((r) => r.text());
    await post("/v1/chat/completions", "loopd", "s1", { model: "deepseek/deepseek-flash", messages: [{ role: "system", content: "SYS" }, { role: "user", content: "u1" }] });
    await post("/v1/chat/completions", "loopd", "s1", { model: "deepseek/deepseek-flash", stream: true, messages: [{ role: "system", content: "SYS" }, { role: "user", content: "u1" }, { role: "user", content: "u2" }] });
    await post("/arm/naive/v1/messages", "x", "s2", { model: "zai/glm-5.3-flash", system: "A", messages: [{ role: "user", content: "hi" }] });
    await post("/arm/naive/v1/messages", "x", "s2", { model: "zai/glm-5.3-flash", system: "B", messages: [{ role: "user", content: "hi" }] });
    const t = proxy.getTelemetry();
    const ok = t.arms.loopd.prefix_stability_rate === 1 && t.arms.loopd.prompt_tokens === 220 && t.arms.loopd.cached_tokens === 80
      && t.arms.naive.retries_429 === 1 && t.arms.naive.prefix_stability_rate === 0 && t.arms.naive.cached_tokens === 50
      && t.requests.every((r) => r.req_bytes > 0 && r.res_bytes > 0 && r.prefix_sha256.length === 64);
    if (!ok) { console.error("SELF-TEST FAILED", JSON.stringify(t, null, 2)); process.exit(1); }
    console.log("observer_proxy self-test: PASS", JSON.stringify({ arms: t.arms }));
  } finally { await proxy.close(); await new Promise((r) => mock.close(r)); }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const args = process.argv.slice(2);
  if (args.includes("--self-test")) { await runSelfTest(); process.exit(0); }
  const arg = (k, d) => { const i = args.indexOf(k); return i >= 0 ? args[i + 1] : d; };
  const proxy = await startObserverProxy({ upstream: arg("--upstream", "http://127.0.0.1:3425/v1"), port: Number(arg("--port", 0)) });
  console.log(`observer_proxy listening on ${proxy.url} -> ${proxy.getTelemetry().upstream}`);
  const out = arg("--out", "");
  process.on("SIGINT", async () => { if (out) writeFileSync(out, JSON.stringify(proxy.getTelemetry(), null, 2)); await proxy.close(); process.exit(0); });
}
