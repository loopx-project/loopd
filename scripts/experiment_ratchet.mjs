#!/usr/bin/env node
/**
 * scripts/experiment_ratchet.mjs — Best-So-Far Experiment Ratchet for loopd
 *
 * Pure Node 24 ESM, zero external npm dependencies.
 * Drives continuous-metric long-horizon optimization loops on top of loopd:
 *   isolated worktree -> candidate arm -> fail-closed verify gate ->
 *   multi-sample median bench (+ optional ABBA check) -> KEEP/REVERT ->
 *   compact (< 1 KB) Frontier Summary via board.post + verify.record_result.
 *
 * Usage:
 *   node scripts/experiment_ratchet.mjs \
 *     --repo <path> --baseline-ref <ref> --verify-cmd <cmd> \
 *     --bench-cmd <cmd> --candidate-cmd <cmd> [--rounds 5] \
 *     [--socket <path> --goal <goal_id> --channel main] \
 *     [--samples 3] [--min-delta 0] [--abba] [--json]
 *   node scripts/experiment_ratchet.mjs --self-test
 */

import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";

const MAX_FRONTIER_BYTES = 1023; // Strictly < 1 KB (< 1024 bytes)
const DEFAULT_ROUNDS = 3;
const DEFAULT_SAMPLES = 3;
const DEFAULT_ABBA_BLOCKS = 3;
const MIN_ABBA_BLOCKS = 3;
const DEFAULT_TOP_K = 3;
const DEFAULT_CHANNEL = "main";
const DEFAULT_SENDER = "exp-ratchet";
const DEFAULT_PROMOTE_BRANCH = "exp/best-so-far";
const DEFAULT_CMD_TIMEOUT_MS = 120_000;

export class UdsRpcClient {
  #socket;
  #buf = "";
  #nextId = 1;
  #pending = new Map();
  #closed = false;

  constructor(socket) {
    this.#socket = socket;
    socket.setEncoding("utf8");
    socket.on("data", (chunk) => {
      this.#buf += chunk;
      for (let nl = this.#buf.indexOf("\n"); nl !== -1; nl = this.#buf.indexOf("\n")) {
        const line = this.#buf.slice(0, nl).trim();
        this.#buf = this.#buf.slice(nl + 1);
        if (!line) continue;
        let msg;
        try {
          msg = JSON.parse(line);
        } catch {
          continue;
        }
        if (msg.id && this.#pending.has(msg.id)) {
          const entry = this.#pending.get(msg.id);
          this.#pending.delete(msg.id);
          entry.resolve(msg);
        }
      }
    });
    const failAll = (err) => {
      this.#closed = true;
      for (const [, p] of this.#pending) p.reject(err);
      this.#pending.clear();
    };
    socket.on("error", failAll);
    socket.on("close", () => failAll(new Error("UDS socket closed")));
  }

  static connect(socketPath) {
    return new Promise((resolve, reject) => {
      const sock = net.createConnection(socketPath);
      const onErr = (err) => {
        sock.destroy();
        reject(err);
      };
      sock.once("error", onErr);
      sock.once("connect", () => {
        sock.off("error", onErr);
        resolve(new UdsRpcClient(sock));
      });
    });
  }

  call(method, params = {}, timeoutMs = 10_000) {
    if (this.#closed) return Promise.reject(new Error("UDS client closed"));
    const id = `exp-${this.#nextId++}`;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.#pending.delete(id);
        reject(new Error(`RPC timeout (${timeoutMs}ms): ${method}`));
      }, timeoutMs);
      this.#pending.set(id, {
        resolve: (res) => {
          clearTimeout(timer);
          resolve(res);
        },
        reject: (err) => {
          clearTimeout(timer);
          reject(err);
        },
      });
      this.#socket.write(`${JSON.stringify({ id, method, params })}\n`);
    });
  }

  async callOk(method, params = {}, timeoutMs = 10_000) {
    const res = await this.call(method, params, timeoutMs);
    if (!res.ok) {
      const err = new Error(`RPC ${method} failed: ${JSON.stringify(res.error)}`);
      err.rpcError = res.error;
      throw err;
    }
    return res.result ?? {};
  }

  close() {
    this.#closed = true;
    this.#socket.destroy();
  }
}

export function median(values) {
  if (!Array.isArray(values) || values.length === 0) {
    throw new Error("median requires at least one numeric sample");
  }
  const sorted = [...values].sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 1 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
}

export function beatsBest(candidate, best, higherIsBetter, minDelta = 0) {
  const delta = higherIsBetter ? candidate - best : best - candidate;
  const beats = minDelta > 0 ? delta >= minDelta : delta > 0;
  return { delta, beats };
}

export function parseMetricJson(stdout) {
  const raw = String(stdout ?? "").trim();
  if (!raw) throw new Error("bench-cmd produced empty stdout");
  const candidates = [raw];
  const lines = raw.split(/\r?\n/).map((l) => l.trim()).filter(Boolean);
  if (lines.length > 1) candidates.push(lines[lines.length - 1]);
  for (const text of candidates) {
    try {
      const parsed = JSON.parse(text);
      if (
        parsed &&
        typeof parsed === "object" &&
        !Array.isArray(parsed) &&
        typeof parsed.metric === "number" &&
        Number.isFinite(parsed.metric) &&
        typeof parsed.higher_is_better === "boolean"
      ) {
        return {
          metric: parsed.metric,
          higher_is_better: parsed.higher_is_better,
          raw: parsed,
        };
      }
    } catch {
      // try next candidate
    }
  }
  throw new Error(`bench-cmd stdout must be JSON {metric:number, higher_is_better:boolean}; got: ${raw.slice(0, 160)}`);
}

function truncateUtf8(str, maxBytes) {
  if (Buffer.byteLength(str, "utf8") <= maxBytes) return str;
  const ellipsis = "...";
  const budget = Math.max(0, maxBytes - Buffer.byteLength(ellipsis, "utf8"));
  const buf = Buffer.from(str, "utf8");
  let end = Math.min(budget, buf.length);
  while (end > 0 && (buf[end] & 0xc0) === 0x80) end -= 1;
  return buf.subarray(0, end).toString("utf8") + (budget > 0 ? ellipsis : "");
}

function fmtNum(n) {
  if (!Number.isFinite(n)) return "na";
  return Number.isInteger(n) ? String(n) : Number(n.toFixed(4)).toString();
}

function fmtDelta(d) {
  if (!Number.isFinite(d)) return "na";
  return `${d >= 0 ? "+" : ""}${fmtNum(d)}`;
}

/**
 * Formats a compact < 1 KB (< 1024 UTF-8 bytes) Frontier Summary containing:
 *   - Frozen Baseline
 *   - Best-So-Far SHA & Score
 *   - Top-K Kept Commits
 *   - Ruled-Out Dead Ends
 */
export function formatFrontierSummary(state, maxBytes = MAX_FRONTIER_BYTES) {
  const dirLabel = state.higher_is_better ? "max" : "min";
  const netDelta = state.higher_is_better
    ? state.best_score - state.baseline_score
    : state.baseline_score - state.best_score;
  const topK = Math.max(1, state.top_k ?? DEFAULT_TOP_K);
  const keptSorted = [...(state.kept ?? [])].sort((a, b) => {
    const diff = state.higher_is_better ? b.score - a.score : a.score - b.score;
    if (diff !== 0) return diff;
    return b.round - a.round;
  });

  const render = (kLimit, dLimit) => {
    const keptSlice = keptSorted.slice(0, kLimit);
    const deadSlice = dLimit > 0 ? (state.dead_ends ?? []).slice(-dLimit) : [];
    const keptStr =
      keptSlice.length === 0
        ? "none"
        : keptSlice.map((k) => `r${k.round}:${k.sha.slice(0, 7)}=${fmtNum(k.score)}(${fmtDelta(k.delta)})`).join(", ");
    const deadOmitted = Math.max(0, (state.dead_ends ?? []).length - deadSlice.length);
    const deadStr =
      deadSlice.length === 0
        ? (deadOmitted > 0 ? `+${deadOmitted}old` : "none")
        : (deadOmitted > 0 ? `+${deadOmitted}old; ` : "") +
          deadSlice
            .map((d) => `r${d.round}:${d.reason}${d.score !== null && d.score !== undefined ? `@${fmtNum(d.score)}` : ""}`)
            .join("; ");
    return [
      `[exp-ratchet] round=${state.round}/${state.rounds} dir=${dirLabel}`,
      `Frozen Baseline: ${state.baseline_sha.slice(0, 8)} score=${fmtNum(state.baseline_score)}`,
      `Best-So-Far: ${state.best_sha.slice(0, 8)} score=${fmtNum(state.best_score)} (${fmtDelta(netDelta)}) branch=${state.promote_branch}`,
      `Top-K Kept Commits: ${keptStr}`,
      `Ruled-Out Dead Ends: ${deadStr}`,
    ].join("\n");
  };

  let kLim = Math.min(topK, Math.max(1, keptSorted.length));
  let dLim = Math.min(8, (state.dead_ends ?? []).length);
  let out = render(kLim, dLim);
  while (Buffer.byteLength(out, "utf8") > maxBytes && dLim > 1) {
    dLim -= 1;
    out = render(kLim, dLim);
  }
  while (Buffer.byteLength(out, "utf8") > maxBytes && kLim > 1) {
    kLim -= 1;
    out = render(kLim, dLim);
  }
  if (Buffer.byteLength(out, "utf8") > maxBytes && dLim > 0) {
    dLim = 0;
    out = render(kLim, dLim);
  }
  return truncateUtf8(out, maxBytes);
}

function runShell(cmd, cwd, env = {}, timeoutMs = DEFAULT_CMD_TIMEOUT_MS) {
  return new Promise((resolve) => {
    const child = spawn("sh", ["-c", cmd], {
      cwd,
      env: { ...process.env, ...env },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    let timedOut = false;
    let settled = false;
    const finish = (code) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve({ code: code ?? 1, stdout, stderr, timedOut });
    };
    const timer = setTimeout(() => {
      timedOut = true;
      try {
        child.kill("SIGKILL");
      } catch {
        // ignore
      }
      finish(124);
    }, timeoutMs);
    child.stdout.setEncoding("utf8");
    child.stdout.on("data", (c) => {
      stdout += c;
    });
    child.stderr.setEncoding("utf8");
    child.stderr.on("data", (c) => {
      stderr += c;
    });
    child.once("error", (err) => {
      stderr += String(err);
      finish(1);
    });
    child.once("close", (code) => finish(code));
  });
}

function gitSync(repo, args) {
  return execFileSync("git", ["-C", repo, ...args], {
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
  }).trim();
}

function removeWorktreeSafe(repo, wtDir) {
  try {
    execFileSync("git", ["-C", repo, "worktree", "remove", "--force", wtDir], {
      stdio: "ignore",
    });
  } catch {
    // fallback below
  }
  rmSync(wtDir, { recursive: true, force: true });
  try {
    execFileSync("git", ["-C", repo, "worktree", "prune"], { stdio: "ignore" });
  } catch {
    // ignore
  }
}

async function runBenchSamples(benchCmd, cwd, samples, env, timeoutMs) {
  const values = [];
  let higherIsBetter = null;
  for (let i = 0; i < samples; i += 1) {
    const res = await runShell(benchCmd, cwd, { ...env, EXP_SAMPLE_INDEX: String(i + 1) }, timeoutMs);
    if (res.code !== 0) {
      throw new Error(`bench-cmd exited ${res.code}${res.timedOut ? " (timeout)" : ""}: ${res.stderr.trim().slice(0, 160)}`);
    }
    const parsed = parseMetricJson(res.stdout);
    if (higherIsBetter === null) {
      higherIsBetter = parsed.higher_is_better;
    } else if (higherIsBetter !== parsed.higher_is_better) {
      throw new Error("bench-cmd returned inconsistent higher_is_better across samples");
    }
    values.push(parsed.metric);
  }
  return { median: median(values), samples: values, higher_is_better: higherIsBetter };
}

async function runAbbaCheck(
  repo,
  bestSha,
  candWtDir,
  benchCmd,
  higherIsBetter,
  minDelta,
  env,
  timeoutMs,
  tmpRoot,
  abbaBlocks = DEFAULT_ABBA_BLOCKS,
) {
  if (!Number.isInteger(abbaBlocks) || abbaBlocks < MIN_ABBA_BLOCKS) {
    throw new Error(`ABBA requires at least ${MIN_ABBA_BLOCKS} complete matched blocks; got ${abbaBlocks}`);
  }
  const bestWtDir = path.join(tmpRoot, `abba-best-${randomUUID().slice(0, 8)}`);
  gitSync(repo, ["worktree", "add", "--detach", bestWtDir, bestSha]);
  try {
    // At least three complete matched A-B-B-A blocks; require improvement in BOTH
    // ordering directions (A->B and B->A) and on overall medians, rejecting ties & invalid samples.
    const abBest = [];
    const abCand = [];
    const baCand = [];
    const baBest = [];
    const allBest = [];
    const allCand = [];

    const runSlot = async (wtDir, slot, block) => {
      const sample = await runBenchSamples(
        benchCmd,
        wtDir,
        1,
        { ...env, EXP_ABBA_SLOT: slot, EXP_ABBA_BLOCK: String(block) },
        timeoutMs,
      );
      if (sample.higher_is_better !== higherIsBetter) {
        throw new Error(`ABBA direction mismatch on block ${block} ${slot}`);
      }
      if (typeof sample.median !== "number" || !Number.isFinite(sample.median)) {
        throw new Error(`ABBA invalid non-finite sample on block ${block} ${slot}`);
      }
      return sample.median;
    };

    for (let block = 1; block <= abbaBlocks; block += 1) {
      const a1 = await runSlot(bestWtDir, "A1", block);
      const b1 = await runSlot(candWtDir, "B1", block);
      const b2 = await runSlot(candWtDir, "B2", block);
      const a2 = await runSlot(bestWtDir, "A2", block);
      abBest.push(a1);
      abCand.push(b1);
      baCand.push(b2);
      baBest.push(a2);
      allBest.push(a1, a2);
      allCand.push(b1, b2);
    }

    const complete =
      abBest.length === abbaBlocks &&
      abCand.length === abbaBlocks &&
      baCand.length === abbaBlocks &&
      baBest.length === abbaBlocks;
    const bestMed = median(allBest);
    const candMed = median(allCand);
    const overallCmp = beatsBest(candMed, bestMed, higherIsBetter, minDelta);
    const abCmp = beatsBest(median(abCand), median(abBest), higherIsBetter, minDelta);
    const baCmp = beatsBest(median(baCand), median(baBest), higherIsBetter, minDelta);
    const passed =
      complete &&
      overallCmp.beats &&
      overallCmp.delta > 0 &&
      abCmp.beats &&
      abCmp.delta > 0 &&
      baCmp.beats &&
      baCmp.delta > 0;
    return {
      passed,
      blocks_completed: abBest.length,
      delta: overallCmp.delta,
      ab_delta: abCmp.delta,
      ba_delta: baCmp.delta,
      best_samples: allBest,
      cand_samples: allCand,
      best_median: bestMed,
      cand_median: candMed,
    };
  } finally {
    removeWorktreeSafe(repo, bestWtDir);
  }
}

export async function runExperimentRatchet(opts) {
  const repo = path.resolve(opts.repo);
  const baselineRef = opts.baselineRef ?? "HEAD";
  const verifyCmd = opts.verifyCmd;
  const benchCmd = opts.benchCmd;
  const candidateCmd = opts.candidateCmd;
  const rounds = opts.rounds === undefined ? DEFAULT_ROUNDS : opts.rounds;
  const samples = opts.samples === undefined ? DEFAULT_SAMPLES : opts.samples;
  const minDelta = opts.minDelta === undefined ? 0 : opts.minDelta;
  if (!Number.isInteger(rounds) || rounds <= 0) throw new Error("--rounds must be a positive integer");
  if (!Number.isInteger(samples) || samples <= 0) throw new Error("--samples must be a positive integer");
  if (typeof minDelta !== "number" || !Number.isFinite(minDelta) || minDelta < 0) {
    throw new Error("--min-delta must be a non-negative finite number");
  }
  const abba = Boolean(opts.abba);
  const abbaBlocks = opts.abbaBlocks === undefined ? DEFAULT_ABBA_BLOCKS : opts.abbaBlocks;
  if (abba && (!Number.isInteger(abbaBlocks) || abbaBlocks < MIN_ABBA_BLOCKS)) {
    throw new Error(`--abba-blocks must be an integer >= ${MIN_ABBA_BLOCKS}`);
  }
  const channel = opts.channel || DEFAULT_CHANNEL;
  const sender = opts.sender || DEFAULT_SENDER;
  const promoteBranch = opts.promoteBranch || DEFAULT_PROMOTE_BRANCH;
  const topK = Number.isInteger(opts.topK) && opts.topK > 0 ? opts.topK : DEFAULT_TOP_K;
  const cmdTimeoutMs = opts.cmdTimeoutMs ?? DEFAULT_CMD_TIMEOUT_MS;
  const socketPath = opts.socket || (opts.goal ? process.env.LOOPD_SOCKET || "" : "");
  const goalId = opts.goal || "";
  let gateId = opts.gateId || "";

  if (!verifyCmd) throw new Error("--verify-cmd is required");
  if (!benchCmd) throw new Error("--bench-cmd is required");
  if (!candidateCmd) throw new Error("--candidate-cmd (or --arm-script) is required");

  const baselineSha = gitSync(repo, ["rev-parse", "--verify", `${baselineRef}^{commit}`]);
  const tmpRoot = mkdtempSync(path.join(os.tmpdir().length <= 64 ? os.tmpdir() : "/tmp", "loopd-exp-"));

  let client = null;
  try {
    if (socketPath && goalId) {
      client = await UdsRpcClient.connect(socketPath);
      if (!gateId) {
        const suffix = createHash("sha256").update(`${goalId}:${promoteBranch}`).digest("hex").slice(0, 10);
        gateId = `gate_exp_${suffix}`;
        const reg = await client.call("verify.register_gate", {
          id: gateId,
          goal_id: goalId,
          name: `exp-ratchet:${promoteBranch}`,
          required: false,
          kind: "automated",
          spec: { tool: "experiment_ratchet", baseline_sha: baselineSha },
        });
        if (!reg.ok && reg.error?.code !== "CONFLICT") {
          throw new Error(`verify.register_gate failed: ${JSON.stringify(reg.error)}`);
        }
      }
    }

    // 1. Evaluate Frozen Baseline in isolated worktree (fail-closed if baseline verify fails).
    const baseWtDir = path.join(tmpRoot, "baseline");
    let baselineBench;
    gitSync(repo, ["worktree", "add", "--detach", baseWtDir, baselineSha]);
    try {
      const baseVerify = await runShell(
        verifyCmd,
        baseWtDir,
        { EXP_ROUND: "0", EXP_PHASE: "baseline", EXP_BASE_SHA: baselineSha },
        cmdTimeoutMs,
      );
      if (baseVerify.code !== 0) {
        throw new Error(`Frozen baseline failed --verify-cmd (exit ${baseVerify.code}): ${baseVerify.stderr.trim().slice(0, 200)}`);
      }
      baselineBench = await runBenchSamples(
        benchCmd,
        baseWtDir,
        samples,
        { EXP_ROUND: "0", EXP_PHASE: "baseline", EXP_BASE_SHA: baselineSha },
        cmdTimeoutMs,
      );
    } finally {
      removeWorktreeSafe(repo, baseWtDir);
    }

    // Anchor promoteBranch at baselineSha initially.
    gitSync(repo, ["branch", "-f", promoteBranch, baselineSha]);

    const state = {
      baseline_sha: baselineSha,
      baseline_score: baselineBench.median,
      higher_is_better: baselineBench.higher_is_better,
      best_sha: baselineSha,
      best_score: baselineBench.median,
      promote_branch: promoteBranch,
      top_k: topK,
      round: 0,
      rounds,
      kept: [],
      dead_ends: [],
    };
    const roundRecords = [];
    const runNonce = randomUUID().slice(0, 8);
    let lastSummary = formatFrontierSummary(state);

    for (let r = 1; r <= rounds; r += 1) {
      state.round = r;
      const wtDir = path.join(tmpRoot, `round-${r}`);
      gitSync(repo, ["worktree", "add", "--detach", wtDir, state.best_sha]);

      const roundEnv = {
        EXP_ROUND: String(r),
        EXP_ROUNDS: String(rounds),
        EXP_REPO: repo,
        EXP_WORKTREE: wtDir,
        EXP_BASE_SHA: state.baseline_sha,
        EXP_BEST_SHA: state.best_sha,
        EXP_BEST_SCORE: String(state.best_score),
        EXP_HIGHER_IS_BETTER: String(state.higher_is_better),
        EXP_FRONTIER_SUMMARY: lastSummary,
        EXP_FRONTIER_JSON: JSON.stringify({
          baseline_sha: state.baseline_sha,
          baseline_score: state.baseline_score,
          best_sha: state.best_sha,
          best_score: state.best_score,
          higher_is_better: state.higher_is_better,
          kept: state.kept.slice(-topK),
          dead_ends: state.dead_ends.slice(-8),
        }),
      };

      let decision = "REVERT";
      let reason = "unknown";
      let verifyPassed = false;
      let candSha = null;
      let candScore = null;
      let screeningScore = null;
      let confirmedScore = null;
      let effectiveScore = null;
      let delta = null;
      let effectiveDelta = null;
      let sampleValues = [];
      let abbaResult = null;
      let detail = "";

      try {
        // Step A: Run candidate arm inside isolated worktree.
        const armRes = await runShell(candidateCmd, wtDir, roundEnv, cmdTimeoutMs);
        if (armRes.code !== 0) {
          reason = armRes.timedOut ? "candidate_timeout" : "candidate_cmd_failed";
          detail = (armRes.stderr || armRes.stdout).trim().slice(0, 160);
        } else {
          // Commit uncommitted edits (or accept commits created by candidate-cmd).
          const porcelain = gitSync(wtDir, ["status", "--porcelain"]);
          if (porcelain.length > 0) {
            gitSync(wtDir, ["add", "-A"]);
            gitSync(wtDir, [
              "-c", "commit.gpgsign=false",
              "-c", "user.name=exp-ratchet",
              "-c", "user.email=exp-ratchet@loopd.local",
              "commit", "--no-verify", "-m", `exp(round ${r}): candidate`,
            ]);
          }
          candSha = gitSync(wtDir, ["rev-parse", "HEAD"]);
          if (candSha === state.best_sha) {
            reason = "no_change";
          } else {
            // Step B: Fail-closed correctness gate.
            const vRes = await runShell(verifyCmd, wtDir, { ...roundEnv, EXP_CAND_SHA: candSha }, cmdTimeoutMs);
            if (vRes.code !== 0) {
              verifyPassed = false;
              reason = vRes.timedOut ? "verify_timeout" : "verify_failed";
              detail = (vRes.stderr || vRes.stdout).trim().slice(0, 160);
            } else {
              verifyPassed = true;
              // Step C: Multi-sample median benchmark.
              try {
                const bRes = await runBenchSamples(
                  benchCmd,
                  wtDir,
                  samples,
                  { ...roundEnv, EXP_CAND_SHA: candSha },
                  cmdTimeoutMs,
                );
                if (bRes.higher_is_better !== state.higher_is_better) {
                  reason = "direction_mismatch";
                } else {
                  candScore = bRes.median;
                  sampleValues = bRes.samples;
                  const cmp = beatsBest(candScore, state.best_score, state.higher_is_better, minDelta);
                  delta = cmp.delta;
                  if (!cmp.beats) {
                    reason = delta <= 0 ? "metric_regression" : "below_min_delta";
                  } else if (abba) {
                    abbaResult = await runAbbaCheck(
                      repo,
                      state.best_sha,
                      wtDir,
                      benchCmd,
                      state.higher_is_better,
                      minDelta,
                      { ...roundEnv, EXP_CAND_SHA: candSha },
                      cmdTimeoutMs,
                      tmpRoot,
                      abbaBlocks,
                    );
                    if (abbaResult.passed) {
                      decision = "KEEP";
                      reason = "improved_abba";
                    } else {
                      reason = "abba_inconclusive";
                    }
                  } else {
                    decision = "KEEP";
                    reason = "improved";
                  }
                }
              } catch (err) {
                reason = "bench_failed";
                detail = err instanceof Error ? err.message.slice(0, 160) : String(err).slice(0, 160);
              }
            }
          }
        }

        screeningScore = candScore;
        confirmedScore = abbaResult ? abbaResult.cand_median : null;
        effectiveScore = abbaResult?.passed ? abbaResult.cand_median : candScore;
        effectiveDelta = abbaResult?.passed ? abbaResult.delta : delta;

        if (decision === "KEEP" && candSha !== null && effectiveScore !== null) {
          gitSync(repo, ["branch", "-f", promoteBranch, candSha]);
          state.best_sha = candSha;
          state.best_score = effectiveScore;
          state.kept.push({
            round: r,
            sha: candSha,
            score: effectiveScore,
            screening_score: screeningScore,
            ...(confirmedScore !== null ? { confirmed_score: confirmedScore } : {}),
            delta: effectiveDelta,
          });
        } else {
          state.dead_ends.push({
            round: r,
            sha: candSha ? candSha.slice(0, 8) : null,
            reason,
            score: effectiveScore,
            ...(screeningScore !== null && screeningScore !== effectiveScore ? { screening_score: screeningScore } : {}),
            delta: effectiveDelta,
            ...(detail ? { detail } : {}),
          });
        }
      } finally {
        removeWorktreeSafe(repo, wtDir);
      }

      lastSummary = formatFrontierSummary(state);
      const summaryBytes = Buffer.byteLength(lastSummary, "utf8");
      if (summaryBytes >= 1024) {
        throw new Error(`Frontier summary exceeded 1 KB invariant: ${summaryBytes} bytes`);
      }

      const rec = {
        round: r,
        decision,
        reason,
        verify_passed: verifyPassed,
        subject_sha: candSha,
        metric: effectiveScore,
        screening_metric: screeningScore,
        confirmed_metric: confirmedScore,
        samples: sampleValues,
        delta: effectiveDelta,
        screening_delta: delta,
        abba: abbaResult,
        best_sha: state.best_sha,
        best_score: state.best_score,
        frontier_bytes: summaryBytes,
      };
      roundRecords.push(rec);

      if (client && goalId) {
        if (candSha && gateId && reason !== "no_change") {
          await client.callOk("verify.record_result", {
            gate_id: gateId,
            goal_id: goalId,
            passed: decision === "KEEP",
            subject_sha: candSha,
            actor: sender,
            evidence: {
              round: r,
              decision,
              reason,
              verify_passed: verifyPassed,
              metric: effectiveScore,
              screening_metric: screeningScore,
              ...(confirmedScore !== null ? { confirmed_metric: confirmedScore } : {}),
              delta: effectiveDelta,
              screening_delta: delta,
              best_sha: state.best_sha,
              best_score: state.best_score,
              baseline_score: state.baseline_score,
              higher_is_better: state.higher_is_better,
              ...(abbaResult ? { abba: abbaResult } : {}),
            },
          });
        }
        await client.callOk("board.post", {
          goal_id: goalId,
          sender,
          channel,
          kind: r === rounds ? "done" : "update",
          body: lastSummary,
          effect_id: `exp-ratchet-${runNonce}-r${r}`,
        });
      }
    }

    return {
      baseline_sha: state.baseline_sha,
      baseline_score: state.baseline_score,
      higher_is_better: state.higher_is_better,
      best_sha: state.best_sha,
      best_score: state.best_score,
      promote_branch: state.promote_branch,
      kept: state.kept,
      dead_ends: state.dead_ends,
      rounds: roundRecords,
      frontier_summary: lastSummary,
      frontier_bytes: Buffer.byteLength(lastSummary, "utf8"),
    };
  } finally {
    client?.close();
    rmSync(tmpRoot, { recursive: true, force: true });
  }
}

function startMockLoopdServer(socketPath) {
  const calls = [];
  const server = net.createServer((sock) => {
    let buf = "";
    sock.setEncoding("utf8");
    sock.on("data", (chunk) => {
      buf += chunk;
      for (let nl = buf.indexOf("\n"); nl !== -1; nl = buf.indexOf("\n")) {
        const line = buf.slice(0, nl).trim();
        buf = buf.slice(nl + 1);
        if (!line) continue;
        const req = JSON.parse(line);
        calls.push({ method: req.method, params: req.params });
        let result = {};
        if (req.method === "verify.register_gate") {
          result = { gate: { id: req.params.id, goal_id: req.params.goal_id } };
        } else if (req.method === "verify.record_result") {
          result = { result: { id: `vres_${calls.length}`, ...req.params } };
        } else if (req.method === "board.post") {
          result = { message: { seq: calls.length, ...req.params }, replayed: false };
        }
        sock.write(`${JSON.stringify({ id: req.id, ok: true, result })}\n`);
      }
    });
  });
  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(socketPath, () => resolve({ server, calls }));
  });
}

export async function runSelfTest() {
  const tmpDir = mkdtempSync(path.join(os.tmpdir().length <= 64 ? os.tmpdir() : "/tmp", "exp-ratchet-st-"));
  const repoDir = path.join(tmpDir, "repo");
  const sockPath = path.join(tmpDir, "mock.sock");
  let mockServer = null;
  try {
    // 1. Setup synthetic git repository with deterministic baseline.
    rmSync(repoDir, { recursive: true, force: true });
    execFileSync("git", ["init", "-q", repoDir]);
    execFileSync("git", ["-C", repoDir, "config", "user.name", "selftest"]);
    execFileSync("git", ["-C", repoDir, "config", "user.email", "selftest@loopd.local"]);
    execFileSync("git", ["-C", repoDir, "config", "commit.gpgsign", "false"]);
    writeFileSync(path.join(repoDir, "candidate.json"), JSON.stringify({ metric: 100, valid: true }, null, 2) + "\n");
    execFileSync("git", ["-C", repoDir, "add", "candidate.json"]);
    execFileSync("git", ["-C", repoDir, "commit", "-q", "-m", "baseline"]);
    const baseSha = gitSync(repoDir, ["rev-parse", "HEAD"]);

    // Arm script mutates candidate.json per round:
    //   r1: 125 valid=true  -> KEEP
    //   r2: 110 valid=true  -> REVERT (metric_regression)
    //   r3: 999 valid=false -> REVERT (verify_failed, fail-closed!)
    //   r4: 142 valid=true  -> KEEP (on top of r1, verified with ABBA)
    //   r5: no-op           -> REVERT (no_change; must NOT clobber r4's verify.record_result!)
    const armScript = path.join(tmpDir, "arm.mjs");
    writeFileSync(
      armScript,
      [
        'import { writeFileSync } from "node:fs";',
        "const r = Number(process.env.EXP_ROUND);",
        "const plan = {",
        "  1: { metric: 125, valid: true },",
        "  2: { metric: 110, valid: true },",
        "  3: { metric: 999, valid: false },",
        "  4: { metric: 142, valid: true },",
        "};",
        "if (plan[r]) {",
        '  writeFileSync("candidate.json", JSON.stringify({ round: r, ...plan[r] }, null, 2) + "\\n");',
        "}",
      ].join("\n"),
    );

    const verifyCmd = `${process.execPath} -e 'const d=JSON.parse(require("fs").readFileSync("candidate.json","utf8")); if(!d.valid){process.stderr.write("invalid candidate\\n"); process.exit(1);}'`;
    const benchCmd = `${process.execPath} -e 'const d=JSON.parse(require("fs").readFileSync("candidate.json","utf8")); console.log(JSON.stringify({metric:d.metric, higher_is_better:true}));'`;

    const mock = await startMockLoopdServer(sockPath);
    mockServer = mock.server;

    const result = await runExperimentRatchet({
      repo: repoDir,
      baselineRef: "HEAD",
      verifyCmd,
      benchCmd,
      candidateCmd: `${process.execPath} ${armScript}`,
      rounds: 5,
      samples: 3,
      abba: true,
      minDelta: 1,
      socket: sockPath,
      goal: "goal_selftest",
      channel: "experiments",
      promoteBranch: "exp/best-so-far",
    });

    assert.equal(result.baseline_sha, baseSha);
    assert.equal(result.baseline_score, 100);
    assert.equal(result.higher_is_better, true);
    assert.deepEqual(
      result.rounds.map((r) => [r.round, r.decision, r.reason]),
      [
        [1, "KEEP", "improved_abba"],
        [2, "REVERT", "metric_regression"],
        [3, "REVERT", "verify_failed"],
        [4, "KEEP", "improved_abba"],
        [5, "REVERT", "no_change"],
      ],
    );
    assert.equal(result.best_score, 142);
    assert.equal(result.kept.length, 2);
    assert.equal(result.dead_ends.length, 3);

    // Promoted branch must point to round 4 SHA, whose parent is round 1 SHA (r2, r3 & r5 never leaked!).
    const r1Sha = result.rounds[0].subject_sha;
    const r4Sha = result.rounds[3].subject_sha;
    assert.equal(result.best_sha, r4Sha);
    assert.equal(gitSync(repoDir, ["rev-parse", "exp/best-so-far"]), r4Sha);
    assert.equal(gitSync(repoDir, ["rev-parse", "exp/best-so-far^"]), r1Sha);
    assert.equal(gitSync(repoDir, ["rev-parse", "exp/best-so-far^^"]), baseSha);

    // Zero leaked temporary worktrees.
    const wtList = gitSync(repoDir, ["worktree", "list", "--porcelain"])
      .split("\n")
      .filter((l) => l.startsWith("worktree "));
    assert.equal(wtList.length, 1, `leaked worktrees: ${wtList.join(", ")}`);

    // Verify UDS board.post (< 1 KB) and verify.record_result (exact subject_sha & no_change does NOT clobber best_sha).
    const posts = mock.calls.filter((c) => c.method === "board.post");
    const records = mock.calls.filter((c) => c.method === "verify.record_result");
    assert.equal(posts.length, 5);
    assert.equal(records.length, 4, "no_change round must not emit verify.record_result clobbering best_sha");
    for (const p of posts) {
      const body = p.params.body;
      const bytes = Buffer.byteLength(body, "utf8");
      assert.ok(bytes < 1024, `Frontier summary ${bytes} B >= 1024 B`);
      assert.ok(body.includes("Frozen Baseline:"));
      assert.ok(body.includes("Best-So-Far:"));
      assert.ok(body.includes("Top-K Kept Commits:"));
      assert.ok(body.includes("Ruled-Out Dead Ends:"));
    }
    const evaluatedRounds = result.rounds.filter((r) => r.reason !== "no_change");
    assert.deepEqual(
      records.map((r) => [r.params.passed, r.params.subject_sha]),
      evaluatedRounds.map((r) => [r.decision === "KEEP", r.subject_sha]),
    );

    // 2. Test lower-is-better direction (higher_is_better: false).
    const minRepo = path.join(tmpDir, "min-repo");
    execFileSync("git", ["init", "-q", minRepo]);
    execFileSync("git", ["-C", minRepo, "config", "user.name", "selftest"]);
    execFileSync("git", ["-C", minRepo, "config", "user.email", "selftest@loopd.local"]);
    execFileSync("git", ["-C", minRepo, "config", "commit.gpgsign", "false"]);
    writeFileSync(path.join(minRepo, "latency.json"), JSON.stringify({ ms: 50 }) + "\n");
    execFileSync("git", ["-C", minRepo, "add", "latency.json"]);
    execFileSync("git", ["-C", minRepo, "commit", "-q", "-m", "base"]);
    const minArm = path.join(tmpDir, "min_arm.mjs");
    writeFileSync(
      minArm,
      'import { writeFileSync } from "node:fs"; const r = Number(process.env.EXP_ROUND); writeFileSync("latency.json", JSON.stringify({ ms: r === 1 ? 35 : 42 }) + "\\n");',
    );
    const minRes = await runExperimentRatchet({
      repo: minRepo,
      baselineRef: "HEAD",
      verifyCmd: `${process.execPath} -e 'JSON.parse(require("fs").readFileSync("latency.json","utf8"))'`,
      benchCmd: `${process.execPath} -e 'const d=JSON.parse(require("fs").readFileSync("latency.json","utf8")); console.log(JSON.stringify({metric:d.ms, higher_is_better:false}));'`,
      candidateCmd: `${process.execPath} ${minArm}`,
      rounds: 2,
      samples: 1,
      promoteBranch: "exp/min-best",
    });
    assert.equal(minRes.best_score, 35);
    assert.deepEqual(minRes.rounds.map((r) => r.decision), ["KEEP", "REVERT"]);

    // 3. Stress-test < 1 KB Frontier Summary invariant with 50 verbose dead ends + UTF-8 multibyte text.
    const hugeDeadEnds = Array.from({ length: 50 }, (_, i) => ({
      round: i + 1,
      sha: "abcdef01",
      reason: `very_long_dead_end_reason_测试_${i}`,
      score: 100 - i,
      delta: -i,
    }));
    const compact = formatFrontierSummary({
      baseline_sha: "1".repeat(40),
      baseline_score: 100,
      higher_is_better: true,
      best_sha: "2".repeat(40),
      best_score: 150,
      promote_branch: "exp/best-so-far",
      round: 50,
      rounds: 50,
      top_k: 5,
      kept: [
        { round: 1, sha: "a".repeat(40), score: 120, delta: 20 },
        { round: 2, sha: "b".repeat(40), score: 135, delta: 15 },
        { round: 3, sha: "2".repeat(40), score: 150, delta: 15 },
      ],
      dead_ends: hugeDeadEnds,
    });
    const compactBytes = Buffer.byteLength(compact, "utf8");
    assert.ok(compactBytes < 1024, `stress frontier summary ${compactBytes} B >= 1024 B`);
    assert.ok(!compact.includes("\uFFFD"), "UTF-8 replacement char found in truncated Frontier Summary");

    // 4. Regression test for dLim = 0 (oversized latest dead end must omit all dead ends as +Nold without re-injecting old ones).
    const dLimZeroSummary = formatFrontierSummary({
      baseline_sha: "1".repeat(40),
      baseline_score: 100,
      higher_is_better: true,
      best_sha: "2".repeat(40),
      best_score: 120,
      promote_branch: "exp/best-so-far",
      round: 4,
      rounds: 4,
      top_k: 3,
      kept: [{ round: 1, sha: "2".repeat(40), score: 120, delta: 20 }],
      dead_ends: [
        { round: 2, sha: "aaaaaaaa", reason: "old_dead_end_1", score: 90, delta: -30 },
        { round: 3, sha: "bbbbbbbb", reason: "old_dead_end_2", score: 80, delta: -40 },
        { round: 4, sha: "cccccccc", reason: "x".repeat(900), score: 70, delta: -50 },
      ],
    });
    const dLimZeroBytes = Buffer.byteLength(dLimZeroSummary, "utf8");
    assert.ok(dLimZeroBytes < 1024, `dLim=0 frontier summary ${dLimZeroBytes} B >= 1024 B`);
    assert.ok(dLimZeroSummary.includes("Ruled-Out Dead Ends: +3old"), `expected +3old summary, got:\n${dLimZeroSummary}`);
    assert.ok(!dLimZeroSummary.includes("old_dead_end_1"), "dLim=0 leaked old_dead_end_1");
    assert.ok(!dLimZeroSummary.includes("old_dead_end_2"), "dLim=0 leaked old_dead_end_2");

    // 5. Regression test (P2-7): ABBA-confirmed median must replace noisy initial screening score in Best-So-Far.
    const abbaRepo = path.join(tmpDir, "abba-confirm-repo");
    execFileSync("git", ["init", "-q", abbaRepo]);
    execFileSync("git", ["-C", abbaRepo, "config", "user.name", "selftest"]);
    execFileSync("git", ["-C", abbaRepo, "config", "user.email", "selftest@loopd.local"]);
    execFileSync("git", ["-C", abbaRepo, "config", "commit.gpgsign", "false"]);
    writeFileSync(path.join(abbaRepo, "score.json"), JSON.stringify({ screen: 100, abba: 100 }) + "\n");
    execFileSync("git", ["-C", abbaRepo, "add", "score.json"]);
    execFileSync("git", ["-C", abbaRepo, "commit", "-q", "-m", "base"]);
    const abbaArm = path.join(tmpDir, "abba_arm.mjs");
    writeFileSync(
      abbaArm,
      [
        'import { writeFileSync } from "node:fs";',
        "const r = Number(process.env.EXP_ROUND);",
        "const cfg = r === 1 ? { screen: 200, abba: 132 } : { screen: 145, abba: 145 };",
        'writeFileSync("score.json", JSON.stringify(cfg) + "\\n");',
      ].join("\n"),
    );
    const abbaBenchCmd = `${process.execPath} -e 'const d=JSON.parse(require("fs").readFileSync("score.json","utf8")); const slot=process.env.EXP_ABBA_SLOT||""; const m=slot?d.abba:d.screen; console.log(JSON.stringify({metric:m, higher_is_better:true}));'`;
    const abbaRes = await runExperimentRatchet({
      repo: abbaRepo,
      baselineRef: "HEAD",
      verifyCmd: `${process.execPath} -e 'JSON.parse(require("fs").readFileSync("score.json","utf8"))'`,
      benchCmd: abbaBenchCmd,
      candidateCmd: `${process.execPath} ${abbaArm}`,
      rounds: 2,
      samples: 3,
      abba: true,
      minDelta: 1,
      promoteBranch: "exp/abba-confirmed",
    });
    assert.equal(abbaRes.rounds[0].decision, "KEEP");
    assert.equal(abbaRes.rounds[0].abba.blocks_completed, 3);
    assert.equal(abbaRes.rounds[0].abba.best_samples.length, 6);
    assert.equal(abbaRes.rounds[0].abba.cand_samples.length, 6);
    assert.equal(abbaRes.rounds[0].screening_metric, 200);
    assert.equal(abbaRes.rounds[0].confirmed_metric, 132);
    assert.equal(abbaRes.rounds[0].metric, 132);
    assert.equal(abbaRes.rounds[0].best_score, 132, "ABBA-confirmed median must be persisted instead of noisy screening score");
    assert.equal(abbaRes.rounds[1].decision, "KEEP", "round 2 (145) must beat ABBA-confirmed 132 rather than noisy 200");
    assert.equal(abbaRes.best_score, 145);

    // 6. Regression test (Sec 6.8): single-direction drift and ties MUST be rejected by 3-block ABBA.
    const driftRepo = path.join(tmpDir, "abba-drift-repo");
    execFileSync("git", ["init", "-q", driftRepo]);
    execFileSync("git", ["-C", driftRepo, "config", "user.name", "selftest"]);
    execFileSync("git", ["-C", driftRepo, "config", "user.email", "selftest@loopd.local"]);
    execFileSync("git", ["-C", driftRepo, "config", "commit.gpgsign", "false"]);
    writeFileSync(path.join(driftRepo, "mode.json"), JSON.stringify({ mode: "base" }) + "\n");
    execFileSync("git", ["-C", driftRepo, "add", "mode.json"]);
    execFileSync("git", ["-C", driftRepo, "commit", "-q", "-m", "base"]);
    const driftArm = path.join(tmpDir, "drift_arm.mjs");
    writeFileSync(
      driftArm,
      [
        'import { writeFileSync } from "node:fs";',
        "const r = Number(process.env.EXP_ROUND);",
        'writeFileSync("mode.json", JSON.stringify({ mode: r === 1 ? "one_dir" : "tie" }) + "\\n");',
      ].join("\n"),
    );
    // For "one_dir": A->B shows B1=130 > A1=100, but B->A shows B2=95 < A2=100 -> must reject!
    // For "tie": screening=120, ABBA A=100 B=100 -> tie must reject even with minDelta=0!
    const driftBenchCmd = `${process.execPath} -e 'const d=JSON.parse(require("fs").readFileSync("mode.json","utf8")); const s=process.env.EXP_ABBA_SLOT||""; let m=100; if(d.mode==="one_dir"){m=!s?130:(s==="B1"?130:95);} else if(d.mode==="tie"){m=!s?120:100;} console.log(JSON.stringify({metric:m, higher_is_better:true}));'`;
    const driftRes = await runExperimentRatchet({
      repo: driftRepo,
      baselineRef: "HEAD",
      verifyCmd: `${process.execPath} -e 'JSON.parse(require("fs").readFileSync("mode.json","utf8"))'`,
      benchCmd: driftBenchCmd,
      candidateCmd: `${process.execPath} ${driftArm}`,
      rounds: 2,
      samples: 1,
      abba: true,
      minDelta: 0,
      promoteBranch: "exp/drift-check",
    });
    assert.deepEqual(
      driftRes.rounds.map((r) => [r.decision, r.reason]),
      [
        ["REVERT", "abba_inconclusive"],
        ["REVERT", "abba_inconclusive"],
      ],
    );
    assert.equal(driftRes.best_score, 100);

    return {
      passed: true,
      rounds_checked: result.rounds.length,
      best_score: result.best_score,
      abba_confirmed_best: abbaRes.best_score,
      frontier_bytes: result.frontier_bytes,
      stress_frontier_bytes: compactBytes,
      dlim_zero_bytes: dLimZeroBytes,
      board_posts: posts.length,
      verify_records: records.length,
    };
  } finally {
    if (mockServer) {
      await new Promise((r) => mockServer.close(() => r()));
    }
    rmSync(tmpDir, { recursive: true, force: true });
  }
}

function parseCliArgs(argv) {
  const opts = {
    socket: "",
    goal: "",
    repo: process.cwd(),
    baselineRef: "HEAD",
    verifyCmd: "",
    benchCmd: "",
    candidateCmd: "",
    rounds: DEFAULT_ROUNDS,
    samples: DEFAULT_SAMPLES,
    minDelta: 0,
    abba: false,
    abbaBlocks: DEFAULT_ABBA_BLOCKS,
    channel: DEFAULT_CHANNEL,
    sender: DEFAULT_SENDER,
    promoteBranch: DEFAULT_PROMOTE_BRANCH,
    gateId: "",
    topK: DEFAULT_TOP_K,
    json: false,
    selfTest: false,
    help: false,
  };

  const take = (flag, idx) => {
    const eq = flag.indexOf("=");
    if (eq !== -1) return [flag.slice(eq + 1), idx];
    const next = argv[idx + 1];
    if (next === undefined) throw new Error(`${flag} requires a value`);
    return [next, idx + 1];
  };

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === "-h" || arg === "--help") { opts.help = true; continue; }
    if (arg === "--self-test") { opts.selfTest = true; continue; }
    if (arg === "--abba") { opts.abba = true; continue; }
    if (arg === "--abba-blocks" || arg.startsWith("--abba-blocks=")) {
      const [v, ni] = take(arg, i);
      opts.abbaBlocks = Number.parseInt(v, 10);
      i = ni;
      continue;
    }
    if (arg === "--json") { opts.json = true; continue; }
    if (arg === "--socket" || arg.startsWith("--socket=")) { [opts.socket, i] = take(arg, i); continue; }
    if (arg === "--goal" || arg.startsWith("--goal=")) { [opts.goal, i] = take(arg, i); continue; }
    if (arg === "--repo" || arg.startsWith("--repo=")) { [opts.repo, i] = take(arg, i); continue; }
    if (arg === "--baseline-ref" || arg.startsWith("--baseline-ref=")) { [opts.baselineRef, i] = take(arg, i); continue; }
    if (arg === "--verify-cmd" || arg.startsWith("--verify-cmd=")) { [opts.verifyCmd, i] = take(arg, i); continue; }
    if (arg === "--bench-cmd" || arg.startsWith("--bench-cmd=")) { [opts.benchCmd, i] = take(arg, i); continue; }
    if (arg === "--candidate-cmd" || arg.startsWith("--candidate-cmd=") || arg === "--arm-script" || arg.startsWith("--arm-script=")) {
      [opts.candidateCmd, i] = take(arg, i);
      continue;
    }
    if (arg === "--rounds" || arg.startsWith("--rounds=")) {
      const [v, ni] = take(arg, i);
      opts.rounds = Number.parseInt(v, 10);
      i = ni;
      continue;
    }
    if (arg === "--samples" || arg.startsWith("--samples=")) {
      const [v, ni] = take(arg, i);
      opts.samples = Number.parseInt(v, 10);
      i = ni;
      continue;
    }
    if (arg === "--min-delta" || arg.startsWith("--min-delta=")) {
      const [v, ni] = take(arg, i);
      opts.minDelta = Number(v);
      i = ni;
      continue;
    }
    if (arg === "--channel" || arg.startsWith("--channel=")) { [opts.channel, i] = take(arg, i); continue; }
    if (arg === "--sender" || arg.startsWith("--sender=")) { [opts.sender, i] = take(arg, i); continue; }
    if (arg === "--promote-branch" || arg.startsWith("--promote-branch=")) { [opts.promoteBranch, i] = take(arg, i); continue; }
    if (arg === "--gate-id" || arg.startsWith("--gate-id=")) { [opts.gateId, i] = take(arg, i); continue; }
    if (arg === "--top-k" || arg.startsWith("--top-k=")) {
      const [v, ni] = take(arg, i);
      opts.topK = Number.parseInt(v, 10);
      i = ni;
      continue;
    }
    throw new Error(`Unknown argument: ${arg}`);
  }
  return opts;
}

function usage() {
  return [
    "Usage: node scripts/experiment_ratchet.mjs [options]",
    "",
    "Options:",
    "  --socket <path>           loopd UDS socket path (optional; posts Frontier Summary & verify results)",
    "  --goal <goal_id>          loopd goal ID for board.post and verify.record_result",
    "  --repo <path>             Target git repository (default: cwd)",
    "  --baseline-ref <ref>      Frozen baseline git ref/SHA (default: HEAD)",
    "  --verify-cmd <cmd>        Correctness gate command (must exit 0, fail-closed)",
    "  --bench-cmd <cmd>         Benchmark command emitting JSON {metric, higher_is_better}",
    "  --candidate-cmd <cmd>     Candidate arm command run inside isolated worktree (alias: --arm-script)",
    "  --rounds <n>              Number of optimization rounds (default: 3)",
    "  --samples <n>             Multi-sample median runs per evaluation (default: 3)",
    "  --min-delta <num>         Minimum metric improvement required to KEEP (default: 0)",
    "  --abba                    Confirm KEEP candidates via interleaved ABBA check vs Best-So-Far",
    "  --channel <name>          Board channel for Frontier Summary posts (default: main)",
    "  --sender <agent_id>       Board sender / verifier actor ID (default: exp-ratchet)",
    "  --promote-branch <name>   Durable branch promoted on KEEP (default: exp/best-so-far)",
    "  --gate-id <id>            Optional verifier gate ID for verify.record_result",
    "  --top-k <n>               Max kept commits in Frontier Summary (default: 3)",
    "  --json                    Print full JSON report to stdout",
    "  --self-test               Run deterministic 0-token self-test",
    "  -h, --help                Show help",
  ].join("\n");
}

async function main() {
  const opts = parseCliArgs(process.argv.slice(2));
  if (opts.help) {
    process.stdout.write(`${usage()}\n`);
    return;
  }
  if (opts.selfTest) {
    const res = await runSelfTest();
    process.stdout.write(`experiment_ratchet --self-test: PASS ${JSON.stringify(res)}\n`);
    return;
  }
  const report = await runExperimentRatchet(opts);
  if (opts.json) {
    process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
  } else {
    process.stdout.write(`${report.frontier_summary}\n`);
  }
}

const isEntrypoint = process.argv[1] && pathToFileURL(path.resolve(process.argv[1])).href === import.meta.url;
if (isEntrypoint) {
  main().catch((err) => {
    process.stderr.write(`error: ${err instanceof Error ? err.message : String(err)}\n`);
    process.exit(1);
  });
}
