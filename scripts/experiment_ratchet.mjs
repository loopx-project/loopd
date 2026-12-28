#!/usr/bin/env node
/** Best-So-Far Experiment Ratchet for loopd (pure Node 24 ESM, 0 deps, mandatory >=3-block ABBA). */
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";

const MAX_FRONTIER_BYTES = 1023, DEFAULT_ROUNDS = 3, DEFAULT_SAMPLES = 3, DEFAULT_ABBA_BLOCKS = 3, MIN_ABBA_BLOCKS = 3;
const DEFAULT_TOP_K = 3, DEFAULT_CHANNEL = "main", DEFAULT_SENDER = "exp-ratchet", DEFAULT_PROMOTE_BRANCH = "exp/best-so-far", DEFAULT_CMD_TIMEOUT_MS = 120_000;

export class UdsRpcClient {
  #socket; #buf = ""; #nextId = 1; #pending = new Map(); #closed = false;
  constructor(socket) {
    this.#socket = socket; socket.setEncoding("utf8");
    socket.on("data", (chunk) => {
      this.#buf += chunk;
      for (let nl = this.#buf.indexOf("\n"); nl !== -1; nl = this.#buf.indexOf("\n")) {
        const line = this.#buf.slice(0, nl).trim(); this.#buf = this.#buf.slice(nl + 1);
        if (!line) continue;
        let msg; try { msg = JSON.parse(line); } catch { continue; }
        if (msg.id && this.#pending.has(msg.id)) { const e = this.#pending.get(msg.id); this.#pending.delete(msg.id); e.resolve(msg); }
      }
    });
    const failAll = (err) => { this.#closed = true; for (const [, p] of this.#pending) p.reject(err); this.#pending.clear(); };
    socket.on("error", failAll); socket.on("close", () => failAll(new Error("UDS socket closed")));
  }
  static connect(socketPath) {
    return new Promise((resolve, reject) => {
      const sock = net.createConnection(socketPath);
      const onErr = (err) => { sock.destroy(); reject(err); };
      sock.once("error", onErr);
      sock.once("connect", () => { sock.off("error", onErr); resolve(new UdsRpcClient(sock)); });
    });
  }
  call(method, params = {}, timeoutMs = 10_000) {
    if (this.#closed) return Promise.reject(new Error("UDS client closed"));
    const id = `exp-${this.#nextId++}`;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => { this.#pending.delete(id); reject(new Error(`RPC timeout (${timeoutMs}ms): ${method}`)); }, timeoutMs);
      this.#pending.set(id, { resolve: (r) => { clearTimeout(timer); resolve(r); }, reject: (e) => { clearTimeout(timer); reject(e); } });
      this.#socket.write(`${JSON.stringify({ id, method, params })}\n`);
    });
  }
  async callOk(method, params = {}, timeoutMs = 10_000) {
    const res = await this.call(method, params, timeoutMs);
    if (!res.ok) { const err = new Error(`RPC ${method} failed: ${JSON.stringify(res.error)}`); err.rpcError = res.error; throw err; }
    return res.result ?? {};
  }
  close() { this.#closed = true; this.#socket.destroy(); }
}

export function median(values) {
  if (!Array.isArray(values) || !values.length) throw new Error("median requires >= 1 numeric sample");
  const s = [...values].sort((a, b) => a - b), m = Math.floor(s.length / 2);
  return s.length % 2 === 1 ? s[m] : (s[m - 1] + s[m]) / 2;
}

export function beatsBest(candidate, best, higherIsBetter, minDelta = 0) {
  const delta = higherIsBetter ? candidate - best : best - candidate;
  return { delta, beats: minDelta > 0 ? delta >= minDelta : delta > 0 };
}

export function parseMetricJson(stdout) {
  const raw = String(stdout ?? "").trim();
  if (!raw) throw new Error("bench-cmd produced empty stdout");
  const cands = [raw], lines = raw.split(/\r?\n/).map((l) => l.trim()).filter(Boolean);
  if (lines.length > 1) cands.push(lines[lines.length - 1]);
  for (const t of cands) {
    try {
      const p = JSON.parse(t);
      if (p && typeof p === "object" && !Array.isArray(p) && typeof p.metric === "number" && Number.isFinite(p.metric) && typeof p.higher_is_better === "boolean") {
        return { metric: p.metric, higher_is_better: p.higher_is_better, raw: p };
      }
    } catch {}
  }
  throw new Error(`bench-cmd stdout must be JSON {metric:number, higher_is_better:boolean}; got: ${raw.slice(0, 160)}`);
}

function truncateUtf8(str, maxBytes) {
  if (Buffer.byteLength(str, "utf8") <= maxBytes) return str;
  const ell = "...", budget = Math.max(0, maxBytes - 3), buf = Buffer.from(str, "utf8");
  let end = Math.min(budget, buf.length);
  while (end > 0 && (buf[end] & 0xc0) === 0x80) end -= 1;
  return buf.subarray(0, end).toString("utf8") + (budget > 0 ? ell : "");
}
const fmtNum = (n) => (!Number.isFinite(n) ? "na" : Number.isInteger(n) ? String(n) : Number(n.toFixed(4)).toString());
const fmtDelta = (d) => (!Number.isFinite(d) ? "na" : `${d >= 0 ? "+" : ""}${fmtNum(d)}`);

export function formatFrontierSummary(state, maxBytes = MAX_FRONTIER_BYTES) {
  const dir = state.higher_is_better ? "max" : "min";
  const net = state.higher_is_better ? state.best_score - state.baseline_score : state.baseline_score - state.best_score;
  const topK = Math.max(1, state.top_k ?? DEFAULT_TOP_K);
  const keptSorted = [...(state.kept ?? [])].sort((a, b) => ((state.higher_is_better ? b.score - a.score : a.score - b.score) || b.round - a.round));
  const render = (kLim, dLim) => {
    const ks = keptSorted.slice(0, kLim), ds = dLim > 0 ? (state.dead_ends ?? []).slice(-dLim) : [];
    const kStr = ks.length ? ks.map((k) => `r${k.round}:${k.sha.slice(0, 7)}=${fmtNum(k.score)}(${fmtDelta(k.delta)})`).join(", ") : "none";
    const omit = Math.max(0, (state.dead_ends ?? []).length - ds.length);
    const dStr = !ds.length ? (omit > 0 ? `+${omit}old` : "none") : (omit > 0 ? `+${omit}old; ` : "") + ds.map((d) => `r${d.round}:${d.reason}${d.score != null ? `@${fmtNum(d.score)}` : ""}`).join("; ");
    return [
      `[exp-ratchet] round=${state.round}/${state.rounds} dir=${dir}`,
      `Frozen Baseline: ${state.baseline_sha.slice(0, 8)} score=${fmtNum(state.baseline_score)}`,
      `Best-So-Far: ${state.best_sha.slice(0, 8)} score=${fmtNum(state.best_score)} (${fmtDelta(net)}) branch=${state.promote_branch}`,
      `Top-K Kept Commits: ${kStr}`,
      `Ruled-Out Dead Ends: ${dStr}`,
    ].join("\n");
  };
  let kLim = Math.min(topK, Math.max(1, keptSorted.length)), dLim = Math.min(8, (state.dead_ends ?? []).length), out = render(kLim, dLim);
  while (Buffer.byteLength(out, "utf8") > maxBytes && dLim > 1) out = render(kLim, --dLim);
  while (Buffer.byteLength(out, "utf8") > maxBytes && kLim > 1) out = render(--kLim, dLim);
  if (Buffer.byteLength(out, "utf8") > maxBytes && dLim > 0) out = render(kLim, 0);
  return truncateUtf8(out, maxBytes);
}

function runShell(cmd, cwd, env = {}, timeoutMs = DEFAULT_CMD_TIMEOUT_MS) {
  return new Promise((resolve) => {
    const child = spawn("sh", ["-c", cmd], { cwd, env: { ...process.env, ...env }, stdio: ["ignore", "pipe", "pipe"] });
    let stdout = "", stderr = "", timedOut = false, settled = false;
    const finish = (code) => { if (!settled) { settled = true; clearTimeout(timer); resolve({ code: code ?? 1, stdout, stderr, timedOut }); } };
    const timer = setTimeout(() => { timedOut = true; try { child.kill("SIGKILL"); } catch {} finish(124); }, timeoutMs);
    child.stdout.setEncoding("utf8"); child.stdout.on("data", (c) => { stdout += c; });
    child.stderr.setEncoding("utf8"); child.stderr.on("data", (c) => { stderr += c; });
    child.once("error", (err) => { stderr += String(err); finish(1); });
    child.once("close", (code) => finish(code));
  });
}

const gitSync = (repo, args) => execFileSync("git", ["-C", repo, ...args], { encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] }).trim();
function removeWorktreeSafe(repo, wtDir) {
  try { execFileSync("git", ["-C", repo, "worktree", "remove", "--force", wtDir], { stdio: "ignore" }); } catch {}
  rmSync(wtDir, { recursive: true, force: true });
  try { execFileSync("git", ["-C", repo, "worktree", "prune"], { stdio: "ignore" }); } catch {}
}

async function runBenchSamples(benchCmd, cwd, samples, env, timeoutMs) {
  const values = []; let hib = null;
  for (let i = 0; i < samples; i += 1) {
    const res = await runShell(benchCmd, cwd, { ...env, EXP_SAMPLE_INDEX: String(i + 1) }, timeoutMs);
    if (res.code !== 0) throw new Error(`bench-cmd exited ${res.code}${res.timedOut ? " (timeout)" : ""}: ${res.stderr.trim().slice(0, 160)}`);
    const parsed = parseMetricJson(res.stdout);
    if (hib === null) hib = parsed.higher_is_better;
    else if (hib !== parsed.higher_is_better) throw new Error("bench-cmd returned inconsistent higher_is_better");
    values.push(parsed.metric);
  }
  return { median: median(values), samples: values, higher_is_better: hib };
}

async function runAbbaCheck(repo, bestSha, candWtDir, benchCmd, higherIsBetter, minDelta, env, timeoutMs, tmpRoot, abbaBlocks = DEFAULT_ABBA_BLOCKS) {
  if (!Number.isInteger(abbaBlocks) || abbaBlocks < MIN_ABBA_BLOCKS) throw new Error(`ABBA requires >= ${MIN_ABBA_BLOCKS} blocks; got ${abbaBlocks}`);
  const bestWtDir = path.join(tmpRoot, `abba-best-${randomUUID().slice(0, 8)}`);
  gitSync(repo, ["worktree", "add", "--detach", bestWtDir, bestSha]);
  try {
    const abBest = [], abCand = [], baCand = [], baBest = [], allBest = [], allCand = [];
    const runSlot = async (wtDir, slot, block) => {
      const s = await runBenchSamples(benchCmd, wtDir, 1, { ...env, EXP_ABBA_SLOT: slot, EXP_ABBA_BLOCK: String(block) }, timeoutMs);
      if (s.higher_is_better !== higherIsBetter) throw new Error(`ABBA direction mismatch on block ${block} ${slot}`);
      if (typeof s.median !== "number" || !Number.isFinite(s.median)) throw new Error(`ABBA non-finite sample on block ${block} ${slot}`);
      return s.median;
    };
    for (let block = 1; block <= abbaBlocks; block += 1) {
      const a1 = await runSlot(bestWtDir, "A1", block), b1 = await runSlot(candWtDir, "B1", block);
      const b2 = await runSlot(candWtDir, "B2", block), a2 = await runSlot(bestWtDir, "A2", block);
      abBest.push(a1); abCand.push(b1); baCand.push(b2); baBest.push(a2); allBest.push(a1, a2); allCand.push(b1, b2);
    }
    const complete = abBest.length === abbaBlocks && abCand.length === abbaBlocks && baCand.length === abbaBlocks && baBest.length === abbaBlocks;
    const bestMed = median(allBest), candMed = median(allCand);
    const overall = beatsBest(candMed, bestMed, higherIsBetter, minDelta);
    const ab = beatsBest(median(abCand), median(abBest), higherIsBetter, minDelta);
    const ba = beatsBest(median(baCand), median(baBest), higherIsBetter, minDelta);
    const passed = complete && overall.beats && overall.delta > 0 && ab.beats && ab.delta > 0 && ba.beats && ba.delta > 0;
    return { passed, blocks_completed: abBest.length, delta: overall.delta, ab_delta: ab.delta, ba_delta: ba.delta, best_samples: allBest, cand_samples: allCand, best_median: bestMed, cand_median: candMed };
  } finally { removeWorktreeSafe(repo, bestWtDir); }
}

export async function runExperimentRatchet(opts) {
  const repo = path.resolve(opts.repo), baselineRef = opts.baselineRef ?? "HEAD";
  const { verifyCmd, benchCmd, candidateCmd } = opts;
  const rounds = opts.rounds === undefined ? DEFAULT_ROUNDS : opts.rounds;
  const samples = opts.samples === undefined ? DEFAULT_SAMPLES : opts.samples;
  const minDelta = opts.minDelta === undefined ? 0 : opts.minDelta;
  if (!Number.isInteger(rounds) || rounds <= 0) throw new Error("--rounds must be a positive integer");
  if (!Number.isInteger(samples) || samples <= 0) throw new Error("--samples must be a positive integer");
  if (typeof minDelta !== "number" || !Number.isFinite(minDelta) || minDelta < 0) throw new Error("--min-delta must be >= 0");
  const abba = opts.abba === undefined ? true : Boolean(opts.abba);
  const abbaBlocks = opts.abbaBlocks === undefined ? DEFAULT_ABBA_BLOCKS : opts.abbaBlocks;
  if (abba && (!Number.isInteger(abbaBlocks) || abbaBlocks < MIN_ABBA_BLOCKS)) throw new Error(`--abba-blocks must be >= ${MIN_ABBA_BLOCKS}`);
  if (!verifyCmd) throw new Error("--verify-cmd is required");
  if (!benchCmd) throw new Error("--bench-cmd is required");
  if (!candidateCmd) throw new Error("--candidate-cmd (or --arm-script) is required");

  const channel = opts.channel || DEFAULT_CHANNEL, sender = opts.sender || DEFAULT_SENDER, promoteBranch = opts.promoteBranch || DEFAULT_PROMOTE_BRANCH;
  const topK = Number.isInteger(opts.topK) && opts.topK > 0 ? opts.topK : DEFAULT_TOP_K, cmdTimeoutMs = opts.cmdTimeoutMs ?? DEFAULT_CMD_TIMEOUT_MS;
  const socketPath = opts.socket || (opts.goal ? process.env.LOOPD_SOCKET || "" : ""), goalId = opts.goal || "";
  let gateId = opts.gateId || "";

  const baselineSha = gitSync(repo, ["rev-parse", "--verify", `${baselineRef}^{commit}`]);
  const tmpRoot = mkdtempSync(path.join(os.tmpdir().length <= 64 ? os.tmpdir() : "/tmp", "loopd-exp-"));
  let client = null;
  try {
    if (socketPath && goalId) {
      client = await UdsRpcClient.connect(socketPath);
      if (!gateId) {
        gateId = `gate_exp_${createHash("sha256").update(`${goalId}:${promoteBranch}`).digest("hex").slice(0, 10)}`;
        const reg = await client.call("verify.register_gate", { id: gateId, goal_id: goalId, name: `exp-ratchet:${promoteBranch}`, required: false, kind: "automated", spec: { tool: "experiment_ratchet", baseline_sha: baselineSha } });
        if (!reg.ok && reg.error?.code !== "CONFLICT") throw new Error(`verify.register_gate failed: ${JSON.stringify(reg.error)}`);
      }
    }

    const baseWtDir = path.join(tmpRoot, "baseline");
    let baselineBench;
    gitSync(repo, ["worktree", "add", "--detach", baseWtDir, baselineSha]);
    try {
      const bv = await runShell(verifyCmd, baseWtDir, { EXP_ROUND: "0", EXP_PHASE: "baseline", EXP_BASE_SHA: baselineSha }, cmdTimeoutMs);
      if (bv.code !== 0) throw new Error(`Frozen baseline failed --verify-cmd (exit ${bv.code}): ${bv.stderr.trim().slice(0, 200)}`);
      baselineBench = await runBenchSamples(benchCmd, baseWtDir, samples, { EXP_ROUND: "0", EXP_PHASE: "baseline", EXP_BASE_SHA: baselineSha }, cmdTimeoutMs);
    } finally { removeWorktreeSafe(repo, baseWtDir); }

    gitSync(repo, ["branch", "-f", promoteBranch, baselineSha]);
    const state = { baseline_sha: baselineSha, baseline_score: baselineBench.median, higher_is_better: baselineBench.higher_is_better, best_sha: baselineSha, best_score: baselineBench.median, promote_branch: promoteBranch, top_k: topK, round: 0, rounds, kept: [], dead_ends: [] };
    const roundRecords = [], runNonce = randomUUID().slice(0, 8);
    let lastSummary = formatFrontierSummary(state);

    for (let r = 1; r <= rounds; r += 1) {
      state.round = r;
      const wtDir = path.join(tmpRoot, `round-${r}`);
      gitSync(repo, ["worktree", "add", "--detach", wtDir, state.best_sha]);
      const roundEnv = {
        EXP_ROUND: String(r), EXP_ROUNDS: String(rounds), EXP_REPO: repo, EXP_WORKTREE: wtDir,
        EXP_BASE_SHA: state.baseline_sha, EXP_BEST_SHA: state.best_sha, EXP_BEST_SCORE: String(state.best_score),
        EXP_HIGHER_IS_BETTER: String(state.higher_is_better), EXP_FRONTIER_SUMMARY: lastSummary,
        EXP_FRONTIER_JSON: JSON.stringify({ baseline_sha: state.baseline_sha, baseline_score: state.baseline_score, best_sha: state.best_sha, best_score: state.best_score, higher_is_better: state.higher_is_better, kept: state.kept.slice(-topK), dead_ends: state.dead_ends.slice(-8) }),
      };
      let decision = "REVERT", reason = "unknown", verifyPassed = false, candSha = null, candScore = null, screeningScore = null, confirmedScore = null, effectiveScore = null, delta = null, effectiveDelta = null, sampleValues = [], abbaResult = null, detail = "";
      try {
        const armRes = await runShell(candidateCmd, wtDir, roundEnv, cmdTimeoutMs);
        if (armRes.code !== 0) { reason = armRes.timedOut ? "candidate_timeout" : "candidate_cmd_failed"; detail = (armRes.stderr || armRes.stdout).trim().slice(0, 160); }
        else {
          if (gitSync(wtDir, ["status", "--porcelain"]).length > 0) {
            gitSync(wtDir, ["add", "-A"]);
            gitSync(wtDir, ["-c", "commit.gpgsign=false", "-c", "user.name=exp-ratchet", "-c", "user.email=exp-ratchet@loopd.local", "commit", "--no-verify", "-m", `exp(round ${r}): candidate`]);
          }
          candSha = gitSync(wtDir, ["rev-parse", "HEAD"]);
          if (candSha === state.best_sha) reason = "no_change";
          else {
            const vRes = await runShell(verifyCmd, wtDir, { ...roundEnv, EXP_CAND_SHA: candSha }, cmdTimeoutMs);
            if (vRes.code !== 0) { verifyPassed = false; reason = vRes.timedOut ? "verify_timeout" : "verify_failed"; detail = (vRes.stderr || vRes.stdout).trim().slice(0, 160); }
            else {
              verifyPassed = true;
              try {
                const bRes = await runBenchSamples(benchCmd, wtDir, samples, { ...roundEnv, EXP_CAND_SHA: candSha }, cmdTimeoutMs);
                if (bRes.higher_is_better !== state.higher_is_better) reason = "direction_mismatch";
                else {
                  candScore = bRes.median; sampleValues = bRes.samples;
                  const cmp = beatsBest(candScore, state.best_score, state.higher_is_better, minDelta);
                  delta = cmp.delta;
                  if (!cmp.beats) reason = delta <= 0 ? "metric_regression" : "below_min_delta";
                  else if (!abba) reason = "screening_only_no_abba";
                  else {
                    abbaResult = await runAbbaCheck(repo, state.best_sha, wtDir, benchCmd, state.higher_is_better, minDelta, { ...roundEnv, EXP_CAND_SHA: candSha }, cmdTimeoutMs, tmpRoot, abbaBlocks);
                    if (abbaResult.passed && typeof abbaResult.cand_median === "number" && Number.isFinite(abbaResult.cand_median)) { decision = "KEEP"; reason = "improved_abba"; }
                    else reason = "abba_inconclusive";
                  }
                }
              } catch (err) { reason = "bench_failed"; detail = (err instanceof Error ? err.message : String(err)).slice(0, 160); }
            }
          }
        }
        screeningScore = candScore; confirmedScore = abbaResult ? abbaResult.cand_median : null;
        if (decision === "KEEP") {
          if (!abbaResult?.passed || typeof abbaResult.cand_median !== "number" || !Number.isFinite(abbaResult.cand_median) || candSha === null) throw new Error("Internal invariant violation: KEEP requires confirmed ABBA median");
          effectiveScore = abbaResult.cand_median; effectiveDelta = abbaResult.delta;
          gitSync(repo, ["branch", "-f", promoteBranch, candSha]);
          state.best_sha = candSha; state.best_score = abbaResult.cand_median;
          state.kept.push({ round: r, sha: candSha, score: abbaResult.cand_median, screening_score: screeningScore, confirmed_score: abbaResult.cand_median, delta: effectiveDelta });
        } else {
          effectiveScore = confirmedScore !== null ? confirmedScore : candScore; effectiveDelta = abbaResult ? abbaResult.delta : delta;
          state.dead_ends.push({ round: r, sha: candSha ? candSha.slice(0, 8) : null, reason, score: effectiveScore, ...(screeningScore !== null && screeningScore !== effectiveScore ? { screening_score: screeningScore } : {}), delta: effectiveDelta, ...(detail ? { detail } : {}) });
        }
      } finally { removeWorktreeSafe(repo, wtDir); }

      lastSummary = formatFrontierSummary(state);
      const summaryBytes = Buffer.byteLength(lastSummary, "utf8");
      if (summaryBytes >= 1024) throw new Error(`Frontier summary exceeded 1 KB: ${summaryBytes} B`);
      roundRecords.push({ round: r, decision, reason, verify_passed: verifyPassed, subject_sha: candSha, metric: effectiveScore, screening_metric: screeningScore, confirmed_metric: confirmedScore, samples: sampleValues, delta: effectiveDelta, screening_delta: delta, abba: abbaResult, best_sha: state.best_sha, best_score: state.best_score, frontier_bytes: summaryBytes });

      if (client && goalId) {
        if (candSha && gateId && reason !== "no_change") {
          await client.callOk("verify.record_result", { gate_id: gateId, goal_id: goalId, passed: decision === "KEEP", subject_sha: candSha, actor: sender, evidence: { round: r, decision, reason, verify_passed: verifyPassed, metric: effectiveScore, screening_metric: screeningScore, ...(confirmedScore !== null ? { confirmed_metric: confirmedScore } : {}), delta: effectiveDelta, screening_delta: delta, best_sha: state.best_sha, best_score: state.best_score, baseline_score: state.baseline_score, higher_is_better: state.higher_is_better, ...(abbaResult ? { abba: abbaResult } : {}) } });
        }
        await client.callOk("board.post", { goal_id: goalId, sender, channel, kind: r === rounds ? "done" : "update", body: lastSummary, effect_id: `exp-ratchet-${runNonce}-r${r}` });
      }
    }
    return { baseline_sha: state.baseline_sha, baseline_score: state.baseline_score, higher_is_better: state.higher_is_better, best_sha: state.best_sha, best_score: state.best_score, promote_branch: state.promote_branch, kept: state.kept, dead_ends: state.dead_ends, rounds: roundRecords, frontier_summary: lastSummary, frontier_bytes: Buffer.byteLength(lastSummary, "utf8") };
  } finally { client?.close(); rmSync(tmpRoot, { recursive: true, force: true }); }
}

function startMockLoopdServer(socketPath) {
  const calls = [];
  const server = net.createServer((sock) => {
    let buf = ""; sock.setEncoding("utf8");
    sock.on("data", (chunk) => {
      buf += chunk;
      for (let nl = buf.indexOf("\n"); nl !== -1; nl = buf.indexOf("\n")) {
        const line = buf.slice(0, nl).trim(); buf = buf.slice(nl + 1);
        if (!line) continue;
        const req = JSON.parse(line); calls.push({ method: req.method, params: req.params });
        const result = req.method === "verify.register_gate" ? { gate: { id: req.params.id, goal_id: req.params.goal_id } }
          : req.method === "verify.record_result" ? { result: { id: `vres_${calls.length}`, ...req.params } }
          : req.method === "board.post" ? { message: { seq: calls.length, ...req.params }, replayed: false } : {};
        sock.write(`${JSON.stringify({ id: req.id, ok: true, result })}\n`);
      }
    });
  });
  return new Promise((res, rej) => { server.once("error", rej); server.listen(socketPath, () => res({ server, calls })); });
}

const initTestRepo = (dir, file, data) => {
  rmSync(dir, { recursive: true, force: true });
  execFileSync("git", ["init", "-q", dir]);
  execFileSync("git", ["-C", dir, "config", "user.name", "selftest"]);
  execFileSync("git", ["-C", dir, "config", "user.email", "selftest@loopd.local"]);
  execFileSync("git", ["-C", dir, "config", "commit.gpgsign", "false"]);
  writeFileSync(path.join(dir, file), `${JSON.stringify(data)}\n`);
  execFileSync("git", ["-C", dir, "add", file]);
  execFileSync("git", ["-C", dir, "commit", "-q", "-m", "base"]);
  return gitSync(dir, ["rev-parse", "HEAD"]);
};

export async function runSelfTest() {
  const tmpDir = mkdtempSync(path.join(os.tmpdir().length <= 64 ? os.tmpdir() : "/tmp", "exp-ratchet-st-"));
  const repoDir = path.join(tmpDir, "repo"), sockPath = path.join(tmpDir, "mock.sock");
  let mockServer = null;
  try {
    const baseSha = initTestRepo(repoDir, "candidate.json", { metric: 100, valid: true });
    const armScript = path.join(tmpDir, "arm.mjs");
    writeFileSync(armScript, 'import { writeFileSync } from "node:fs"; const r = Number(process.env.EXP_ROUND); const plan = { 1: { metric: 125, valid: true }, 2: { metric: 110, valid: true }, 3: { metric: 999, valid: false }, 4: { metric: 142, valid: true } }; if (plan[r]) writeFileSync("candidate.json", JSON.stringify({ round: r, ...plan[r] }) + "\\n");');
    const verifyCmd = `${process.execPath} -e 'if(!JSON.parse(require("fs").readFileSync("candidate.json","utf8")).valid)process.exit(1);'`;
    const benchCmd = `${process.execPath} -e 'console.log(JSON.stringify({metric:JSON.parse(require("fs").readFileSync("candidate.json","utf8")).metric,higher_is_better:true}));'`;
    const mock = await startMockLoopdServer(sockPath); mockServer = mock.server;

    const result = await runExperimentRatchet({ repo: repoDir, baselineRef: "HEAD", verifyCmd, benchCmd, candidateCmd: `${process.execPath} ${armScript}`, rounds: 5, samples: 3, abba: true, minDelta: 1, socket: sockPath, goal: "goal_selftest", channel: "experiments", promoteBranch: "exp/best-so-far" });
    assert.equal(result.baseline_sha, baseSha); assert.equal(result.baseline_score, 100); assert.equal(result.best_score, 142);
    assert.deepEqual(result.rounds.map((r) => [r.round, r.decision, r.reason]), [[1, "KEEP", "improved_abba"], [2, "REVERT", "metric_regression"], [3, "REVERT", "verify_failed"], [4, "KEEP", "improved_abba"], [5, "REVERT", "no_change"]]);
    const r1Sha = result.rounds[0].subject_sha, r4Sha = result.rounds[3].subject_sha;
    assert.equal(gitSync(repoDir, ["rev-parse", "exp/best-so-far"]), r4Sha);
    assert.equal(gitSync(repoDir, ["rev-parse", "exp/best-so-far^"]), r1Sha);
    assert.equal(gitSync(repoDir, ["rev-parse", "exp/best-so-far^^"]), baseSha);
    assert.equal(gitSync(repoDir, ["worktree", "list", "--porcelain"]).split("\n").filter((l) => l.startsWith("worktree ")).length, 1);
    const posts = mock.calls.filter((c) => c.method === "board.post"), records = mock.calls.filter((c) => c.method === "verify.record_result");
    assert.equal(posts.length, 5); assert.equal(records.length, 4);
    for (const p of posts) { assert.ok(Buffer.byteLength(p.params.body, "utf8") < 1024); assert.ok(p.params.body.includes("Frozen Baseline:") && p.params.body.includes("Best-So-Far:") && p.params.body.includes("Top-K Kept Commits:") && p.params.body.includes("Ruled-Out Dead Ends:")); }
    assert.deepEqual(records.map((r) => [r.params.passed, r.params.subject_sha]), result.rounds.filter((r) => r.reason !== "no_change").map((r) => [r.decision === "KEEP", r.subject_sha]));

    // 2. Lower-is-better (default mandatory ABBA) + 2b. Screening-only (abba:false) MUST NEVER promote KEEP!
    const minRepo = path.join(tmpDir, "min-repo"); initTestRepo(minRepo, "latency.json", { ms: 50 });
    const minArm = path.join(tmpDir, "min_arm.mjs");
    writeFileSync(minArm, 'import { writeFileSync } from "node:fs"; const r = Number(process.env.EXP_ROUND); writeFileSync("latency.json", JSON.stringify({ ms: r === 1 ? 35 : 42 }) + "\\n");');
    const minV = `${process.execPath} -e 'JSON.parse(require("fs").readFileSync("latency.json","utf8"))'`;
    const minB = `${process.execPath} -e 'console.log(JSON.stringify({metric:JSON.parse(require("fs").readFileSync("latency.json","utf8")).ms,higher_is_better:false}));'`;
    const minRes = await runExperimentRatchet({ repo: minRepo, baselineRef: "HEAD", verifyCmd: minV, benchCmd: minB, candidateCmd: `${process.execPath} ${minArm}`, rounds: 2, samples: 1, promoteBranch: "exp/min-best" });
    assert.equal(minRes.best_score, 35); assert.equal(minRes.rounds[0].abba.blocks_completed, 3);
    assert.deepEqual(minRes.rounds.map((r) => [r.decision, r.reason]), [["KEEP", "improved_abba"], ["REVERT", "metric_regression"]]);
    const scrRes = await runExperimentRatchet({ repo: minRepo, baselineRef: "HEAD", verifyCmd: minV, benchCmd: minB, candidateCmd: `${process.execPath} ${minArm}`, rounds: 1, samples: 1, abba: false, promoteBranch: "exp/min-screen-only" });
    assert.equal(scrRes.rounds[0].decision, "REVERT"); assert.equal(scrRes.rounds[0].reason, "screening_only_no_abba"); assert.equal(scrRes.best_score, 50); assert.equal(scrRes.kept.length, 0);
    assert.equal(gitSync(minRepo, ["rev-parse", "exp/min-screen-only"]), scrRes.baseline_sha);

    // 3 & 4. Frontier summary < 1 KB stress + dLim = 0 regression.
    const compact = formatFrontierSummary({ baseline_sha: "1".repeat(40), baseline_score: 100, higher_is_better: true, best_sha: "2".repeat(40), best_score: 150, promote_branch: "exp/best-so-far", round: 50, rounds: 50, top_k: 5, kept: [{ round: 1, sha: "a".repeat(40), score: 120, delta: 20 }, { round: 2, sha: "b".repeat(40), score: 135, delta: 15 }, { round: 3, sha: "2".repeat(40), score: 150, delta: 15 }], dead_ends: Array.from({ length: 50 }, (_, i) => ({ round: i + 1, sha: "abcdef01", reason: `very_long_dead_end_测试_${i}`, score: 100 - i, delta: -i })) });
    const compactBytes = Buffer.byteLength(compact, "utf8"); assert.ok(compactBytes < 1024 && !compact.includes("\uFFFD"));
    const dLimZero = formatFrontierSummary({ baseline_sha: "1".repeat(40), baseline_score: 100, higher_is_better: true, best_sha: "2".repeat(40), best_score: 120, promote_branch: "exp/best-so-far", round: 4, rounds: 4, top_k: 3, kept: [{ round: 1, sha: "2".repeat(40), score: 120, delta: 20 }], dead_ends: [{ round: 2, sha: "aaaaaaaa", reason: "old_dead_end_1", score: 90, delta: -30 }, { round: 3, sha: "bbbbbbbb", reason: "old_dead_end_2", score: 80, delta: -40 }, { round: 4, sha: "cccccccc", reason: "x".repeat(900), score: 70, delta: -50 }] });
    const dLimZeroBytes = Buffer.byteLength(dLimZero, "utf8"); assert.ok(dLimZeroBytes < 1024 && dLimZero.includes("Ruled-Out Dead Ends: +3old") && !dLimZero.includes("old_dead_end_1"));

    // 5. P2-7: ABBA-confirmed median persists instead of noisy initial screening score.
    const abbaRepo = path.join(tmpDir, "abba-confirm-repo"); initTestRepo(abbaRepo, "score.json", { screen: 100, abba: 100 });
    const abbaArm = path.join(tmpDir, "abba_arm.mjs");
    writeFileSync(abbaArm, 'import { writeFileSync } from "node:fs"; const r = Number(process.env.EXP_ROUND); writeFileSync("score.json", JSON.stringify(r === 1 ? { screen: 200, abba: 132 } : { screen: 145, abba: 145 }) + "\\n");');
    const abbaRes = await runExperimentRatchet({ repo: abbaRepo, baselineRef: "HEAD", verifyCmd: `${process.execPath} -e 'JSON.parse(require("fs").readFileSync("score.json","utf8"))'`, benchCmd: `${process.execPath} -e 'const d=JSON.parse(require("fs").readFileSync("score.json","utf8")); console.log(JSON.stringify({metric:process.env.EXP_ABBA_SLOT?d.abba:d.screen,higher_is_better:true}));'`, candidateCmd: `${process.execPath} ${abbaArm}`, rounds: 2, samples: 3, abba: true, minDelta: 1, promoteBranch: "exp/abba-confirmed" });
    assert.equal(abbaRes.rounds[0].decision, "KEEP"); assert.equal(abbaRes.rounds[0].abba.blocks_completed, 3);
    assert.equal(abbaRes.rounds[0].screening_metric, 200); assert.equal(abbaRes.rounds[0].confirmed_metric, 132); assert.equal(abbaRes.rounds[0].best_score, 132);
    assert.equal(abbaRes.rounds[1].decision, "KEEP"); assert.equal(abbaRes.best_score, 145);

    // 6. Sec 6.8: single-direction drift and ties MUST be rejected by 3-block ABBA.
    const driftRepo = path.join(tmpDir, "abba-drift-repo"); initTestRepo(driftRepo, "mode.json", { mode: "base" });
    const driftArm = path.join(tmpDir, "drift_arm.mjs");
    writeFileSync(driftArm, 'import { writeFileSync } from "node:fs"; writeFileSync("mode.json", JSON.stringify({ mode: Number(process.env.EXP_ROUND) === 1 ? "one_dir" : "tie" }) + "\\n");');
    const driftRes = await runExperimentRatchet({ repo: driftRepo, baselineRef: "HEAD", verifyCmd: `${process.execPath} -e 'JSON.parse(require("fs").readFileSync("mode.json","utf8"))'`, benchCmd: `${process.execPath} -e 'const d=JSON.parse(require("fs").readFileSync("mode.json","utf8")); const s=process.env.EXP_ABBA_SLOT||""; let m=100; if(d.mode==="one_dir")m=!s?130:(s==="B1"?130:95); else if(d.mode==="tie")m=!s?120:100; console.log(JSON.stringify({metric:m,higher_is_better:true}));'`, candidateCmd: `${process.execPath} ${driftArm}`, rounds: 2, samples: 1, abba: true, minDelta: 0, promoteBranch: "exp/drift-check" });
    assert.deepEqual(driftRes.rounds.map((r) => [r.decision, r.reason]), [["REVERT", "abba_inconclusive"], ["REVERT", "abba_inconclusive"]]);
    assert.equal(driftRes.best_score, 100);

    return { passed: true, rounds_checked: result.rounds.length, best_score: result.best_score, abba_confirmed_best: abbaRes.best_score, frontier_bytes: result.frontier_bytes, stress_frontier_bytes: compactBytes, dlim_zero_bytes: dLimZeroBytes, board_posts: posts.length, verify_records: records.length };
  } finally {
    if (mockServer) await new Promise((r) => mockServer.close(() => r()));
    rmSync(tmpDir, { recursive: true, force: true });
  }
}

function parseCliArgs(argv) {
  const opts = { socket: "", goal: "", repo: process.cwd(), baselineRef: "HEAD", verifyCmd: "", benchCmd: "", candidateCmd: "", rounds: DEFAULT_ROUNDS, samples: DEFAULT_SAMPLES, minDelta: 0, abba: true, abbaBlocks: DEFAULT_ABBA_BLOCKS, channel: DEFAULT_CHANNEL, sender: DEFAULT_SENDER, promoteBranch: DEFAULT_PROMOTE_BRANCH, gateId: "", topK: DEFAULT_TOP_K, json: false, selfTest: false, help: false };
  const take = (flag, idx) => { const eq = flag.indexOf("="); if (eq !== -1) return [flag.slice(eq + 1), idx]; const next = argv[idx + 1]; if (next === undefined) throw new Error(`${flag} requires a value`); return [next, idx + 1]; };
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i];
    if (a === "-h" || a === "--help") opts.help = true;
    else if (a === "--self-test") opts.selfTest = true;
    else if (a === "--abba") opts.abba = true;
    else if (a === "--screen-only") opts.abba = false;
    else if (a === "--json") opts.json = true;
    else if (a === "--abba-blocks" || a.startsWith("--abba-blocks=")) { const [v, ni] = take(a, i); opts.abbaBlocks = Number.parseInt(v, 10); i = ni; }
    else if (a === "--socket" || a.startsWith("--socket=")) [opts.socket, i] = take(a, i);
    else if (a === "--goal" || a.startsWith("--goal=")) [opts.goal, i] = take(a, i);
    else if (a === "--repo" || a.startsWith("--repo=")) [opts.repo, i] = take(a, i);
    else if (a === "--baseline-ref" || a.startsWith("--baseline-ref=")) [opts.baselineRef, i] = take(a, i);
    else if (a === "--verify-cmd" || a.startsWith("--verify-cmd=")) [opts.verifyCmd, i] = take(a, i);
    else if (a === "--bench-cmd" || a.startsWith("--bench-cmd=")) [opts.benchCmd, i] = take(a, i);
    else if (a === "--candidate-cmd" || a.startsWith("--candidate-cmd=") || a === "--arm-script" || a.startsWith("--arm-script=")) [opts.candidateCmd, i] = take(a, i);
    else if (a === "--rounds" || a.startsWith("--rounds=")) { const [v, ni] = take(a, i); opts.rounds = Number.parseInt(v, 10); i = ni; }
    else if (a === "--samples" || a.startsWith("--samples=")) { const [v, ni] = take(a, i); opts.samples = Number.parseInt(v, 10); i = ni; }
    else if (a === "--min-delta" || a.startsWith("--min-delta=")) { const [v, ni] = take(a, i); opts.minDelta = Number(v); i = ni; }
    else if (a === "--channel" || a.startsWith("--channel=")) [opts.channel, i] = take(a, i);
    else if (a === "--sender" || a.startsWith("--sender=")) [opts.sender, i] = take(a, i);
    else if (a === "--promote-branch" || a.startsWith("--promote-branch=")) [opts.promoteBranch, i] = take(a, i);
    else if (a === "--gate-id" || a.startsWith("--gate-id=")) [opts.gateId, i] = take(a, i);
    else if (a === "--top-k" || a.startsWith("--top-k=")) { const [v, ni] = take(a, i); opts.topK = Number.parseInt(v, 10); i = ni; }
    else throw new Error(`Unknown argument: ${a}`);
  }
  return opts;
}

const usage = () => [
  "Usage: node scripts/experiment_ratchet.mjs [options]", "", "Options:",
  "  --socket <path>           loopd UDS socket path (optional)",
  "  --goal <goal_id>          loopd goal ID for board.post and verify.record_result",
  "  --repo <path>             Target git repository (default: cwd)",
  "  --baseline-ref <ref>      Frozen baseline git ref/SHA (default: HEAD)",
  "  --verify-cmd/--bench-cmd/--candidate-cmd <cmd>",
  "  --rounds <n> / --samples <n> / --min-delta <num>",
  "  --abba                    Require >=3-block interleaved ABBA before KEEP (default: on)",
  "  --abba-blocks <n>         Number of matched A,B,B,A blocks (default: 3, min: 3)",
  "  --screen-only             Run screening only without ABBA (never promotes KEEP)",
  "  --channel/--sender/--promote-branch/--gate-id/--top-k",
  "  --json / --self-test / -h, --help",
].join("\n");

async function main() {
  const opts = parseCliArgs(process.argv.slice(2));
  if (opts.help) { process.stdout.write(`${usage()}\n`); return; }
  if (opts.selfTest) { process.stdout.write(`experiment_ratchet --self-test: PASS ${JSON.stringify(await runSelfTest())}\n`); return; }
  const report = await runExperimentRatchet(opts);
  process.stdout.write(opts.json ? `${JSON.stringify(report, null, 2)}\n` : `${report.frontier_summary}\n`);
}

if (process.argv[1] && pathToFileURL(path.resolve(process.argv[1])).href === import.meta.url) {
  main().catch((err) => { process.stderr.write(`error: ${err instanceof Error ? err.message : String(err)}\n`); process.exit(1); });
}
