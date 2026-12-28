import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { chmodSync, existsSync, mkdirSync, readdirSync, readFileSync, symlinkSync, writeFileSync } from "node:fs";
import net from "node:net";
import path from "node:path";
import test from "node:test";

import { unwrapObj } from "./rng.ts";
import {
  assertAppExit, git, initGitRepo, resolveGoBin, safeRmDir, sha256Hex, shortTmpDir, sleep,
  spawnDaemon, spawnProc, stopDaemon, UdsRpcClient, waitUntil, withRoDb,
  type DaemonHandle, type RpcResponse,
} from "./uds_harness.ts";

const realGitBin = (): string => execFileSync("which", ["git"], { encoding: "utf8", timeout: 5000 }).trim();

function findFiles(dir: string, name: string): string[] {
  const out: string[] = [];
  if (!existsSync(dir)) return out;
  try {
    for (const e of readdirSync(dir, { withFileTypes: true })) {
      const f = path.join(dir, e.name);
      if (e.isDirectory()) out.push(...findFiles(f, name)); else if (e.isFile() && e.name === name) out.push(f);
    }
  } catch { /* non-dir regular file fault */ }
  return out;
}

function createGitFaultShimDir(tmpDir: string): string {
  const shimDir = path.join(tmpDir, "git-shim-bin");
  mkdirSync(shimDir, { recursive: true });
  const shimPath = path.join(shimDir, "git");
  writeFileSync(shimPath, `#!/bin/sh
REAL_GIT=${JSON.stringify(realGitBin())}
SUBCMD="" ; SKIP=0
for arg in "$@"; do
  if [ "$SKIP" = "1" ]; then SKIP=0; continue; fi
  case "$arg" in -C|-c|--git-dir|--work-tree) SKIP=1; continue;; -*) continue;; *) SUBCMD="$arg"; break;; esac
done
if [ -n "\${FAULT_GIT_LOG:-}" ]; then
  case "$SUBCMD" in update-ref|branch|checkout|push|reset|merge) printf '%s\\n' "$*" >> "$FAULT_GIT_LOG";; esac
fi
if [ "$SUBCMD" = "commit" ] && [ "\${FAULT_GIT_FAIL_COMMIT:-0}" = "1" ]; then
  [ -n "\${FAULT_WITNESS:-}" ] && printf 'commit_failed\\n' > "$FAULT_WITNESS"
  echo "injected fatal: git commit failed" >&2; exit 1
fi
if [ "$SUBCMD" = "diff" ] && [ "\${FAULT_GIT_PARTIAL_DIFF:-0}" = "1" ]; then
  [ -n "\${FAULT_WITNESS:-}" ] && printf 'partial_diff\\n' > "$FAULT_WITNESS"
  printf 'diff --git a/partial.txt b/partial.txt\\n+partial-unverified-bytes\\n'
  echo "injected fatal: git diff failed" >&2; exit 1
fi
if [ "$SUBCMD" = "diff" ] && [ -n "\${FAULT_GIT_SLOW_DIFF_SEC:-}" ]; then
  [ -n "\${FAULT_GIT_SLOW_MARKER:-}" ] && printf 'entered\\n' > "$FAULT_GIT_SLOW_MARKER"
  [ -n "\${FAULT_TIMING_LOG:-}" ] && printf 'start:%s\\n' "$(date +%s%3N)" >> "$FAULT_TIMING_LOG"
  sleep "$FAULT_GIT_SLOW_DIFF_SEC"
  [ -n "\${FAULT_TIMING_LOG:-}" ] && printf 'end:%s\\n' "$(date +%s%3N)" >> "$FAULT_TIMING_LOG"
fi
if [ "$SUBCMD" = "update-ref" ] && [ "\${FAULT_GIT_COLLIDE_RECOVERY_REF:-0}" = "1" ]; then
  GIT_C="" ; PREV="" ; REF=""
  for a in "$@"; do [ "$PREV" = "-C" ] && GIT_C="$a"; case "$a" in refs/loopd/recovery/*) REF="$a";; esac; PREV="$a"; done
  if [ -n "$REF" ]; then
    [ -n "\${FAULT_WITNESS:-}" ] && printf 'cas:%s\\n' "$REF" > "$FAULT_WITNESS"
    if [ -n "$GIT_C" ]; then "$REAL_GIT" -C "$GIT_C" update-ref "$REF" "$FAULT_GIT_COLLIDE_OID"
    else "$REAL_GIT" update-ref "$REF" "$FAULT_GIT_COLLIDE_OID"; fi
  fi
fi
if [ "$SUBCMD" = "worktree" ] && [ -n "\${FAULT_GIT_WRONG_REVIEW_HEAD:-}" ]; then
  "$REAL_GIT" "$@"; RC=$?
  if [ "$RC" -eq 0 ]; then
    WT="" ; PREV=""
    for a in "$@"; do if [ "$PREV" = "--detach" ]; then WT="$a"; break; fi; PREV="$a"; done
    if [ -n "$WT" ] && [ -d "$WT" ]; then
      "$REAL_GIT" -C "$WT" checkout -q --detach "$FAULT_GIT_WRONG_REVIEW_HEAD"
      [ -n "\${FAULT_WITNESS:-}" ] && printf 'pre_head:%s\\n' "$FAULT_GIT_WRONG_REVIEW_HEAD" > "$FAULT_WITNESS"
    fi
  fi
  exit $RC
fi
exec "$REAL_GIT" "$@"
`, { mode: 0o755 });
  chmodSync(shimPath, 0o755);
  return shimDir;
}

interface ObservedRpc { method: string; effectId: string; tsMs: number; ok?: boolean; }
interface RunnerFaultProxy {
  socketPath: string; requests: ObservedRpc[]; renewSuccessTs: number[]; firstRenewRejectTs: number | null;
  droppedAcks: number; droppedEffectIds: string[]; rejectedRenews: number; close(): Promise<void>;
}

async function startRunnerUdsProxy(proxySock: string, targetSock: string, opts: { dropMethodAck?: string; dropCount?: number; failRenewWhenMarkerExists?: string } = {}): Promise<RunnerFaultProxy> {
  const requests: ObservedRpc[] = [], renewSuccessTs: number[] = [], droppedEffectIds: string[] = [], sockets = new Set<net.Socket>();
  let droppedAcks = 0, rejectedRenews = 0, firstRenewRejectTs: number | null = null, dropsScheduled = 0;
  const maxDrops = opts.dropCount ?? (opts.dropMethodAck ? 1 : 0);
  const server = net.createServer((cSock) => {
    sockets.add(cSock); const uSock = net.createConnection(targetSock); sockets.add(uSock);
    const pendingDrop = new Map<string, string>(), pendingReq = new Map<string, ObservedRpc>();
    let cBuf = "", uBuf = "";
    const cleanup = () => { sockets.delete(cSock); sockets.delete(uSock); cSock.destroy(); uSock.destroy(); };
    cSock.setEncoding("utf8"); uSock.setEncoding("utf8");
    cSock.on("data", (ch: string) => {
      cBuf += ch;
      for (let nl = cBuf.indexOf("\n"); nl !== -1; nl = cBuf.indexOf("\n")) {
        const line = cBuf.slice(0, nl).trim(); cBuf = cBuf.slice(nl + 1); if (!line) continue;
        let req: { id?: string; method?: string; params?: Record<string, unknown> };
        try { req = JSON.parse(line); } catch { uSock.write(`${line}\n`); continue; }
        const method = String(req.method ?? ""), effectId = typeof req.params?.effect_id === "string" ? req.params.effect_id : "";
        const rec: ObservedRpc = { method, effectId, tsMs: Date.now() };
        requests.push(rec); if (typeof req.id === "string") pendingReq.set(req.id, rec);
        if (method === "lease.renew" && opts.failRenewWhenMarkerExists && existsSync(opts.failRenewWhenMarkerExists)) {
          rejectedRenews += 1; if (firstRenewRejectTs === null) firstRenewRejectTs = Date.now(); rec.ok = false;
          cSock.write(`${JSON.stringify({ id: req.id ?? null, ok: false, error: { code: "LEASE_EXPIRED", message: "injected lease loss", details: { reason: "LEASE_NOT_CURRENT" } } })}\n`);
          continue;
        }
        if (opts.dropMethodAck && method === opts.dropMethodAck && dropsScheduled < maxDrops && typeof req.id === "string") { dropsScheduled += 1; pendingDrop.set(req.id, effectId); }
        uSock.write(`${line}\n`);
      }
    });
    uSock.on("data", (ch: string) => {
      uBuf += ch;
      for (let nl = uBuf.indexOf("\n"); nl !== -1; nl = uBuf.indexOf("\n")) {
        const line = uBuf.slice(0, nl).trim(); uBuf = uBuf.slice(nl + 1); if (!line) continue;
        let resp: RpcResponse; try { resp = JSON.parse(line); } catch { cSock.write(`${line}\n`); continue; }
        if (typeof resp.id === "string") {
          const tr = pendingReq.get(resp.id);
          if (tr) { tr.ok = resp.ok; if (tr.method === "lease.renew" && resp.ok === true) renewSuccessTs.push(Date.now()); pendingReq.delete(resp.id); }
          if (pendingDrop.has(resp.id) && resp.ok === true) { droppedAcks += 1; droppedEffectIds.push(pendingDrop.get(resp.id)!); pendingDrop.delete(resp.id); cleanup(); return; }
        }
        cSock.write(`${line}\n`);
      }
    });
    cSock.on("error", cleanup); uSock.on("error", cleanup);
    cSock.on("close", () => uSock.destroy()); uSock.on("close", () => cSock.destroy());
  });
  await new Promise<void>((res, rej) => { server.once("error", rej); server.listen(proxySock, () => res()); });
  return {
    socketPath: proxySock, requests, renewSuccessTs, droppedEffectIds,
    get firstRenewRejectTs() { return firstRenewRejectTs; }, get droppedAcks() { return droppedAcks; }, get rejectedRenews() { return rejectedRenews; },
    close: () => { for (const s of sockets) s.destroy(); sockets.clear(); return new Promise((r) => server.close(() => r())); },
  };
}

function parseRecoveryRequiredEvent(stderr: string): Record<string, unknown> | null {
  for (const line of stderr.split(/\r?\n/)) {
    const t = line.trim(); if (!t.startsWith("{")) continue;
    try { const p = JSON.parse(t) as Record<string, unknown>; if (p.event === "recovery_required") return p; } catch {}
  }
  return null;
}

interface RunnerFaultObs { faultKind: "preserve_failed" | "subject_mismatch"; taskStatus: string; positiveResultsRecorded: number; worktreeRetained?: boolean; }
function assertRunnerFaultOutcome(obs: RunnerFaultObs): void {
  if (obs.faultKind === "preserve_failed") {
    assert.notEqual(obs.taskStatus, "completed", "preserve failure must never mark task completed");
    assert.equal(obs.worktreeRetained, true, "preserve failure must retain recoverable worktree");
  } else assert.equal(obs.positiveResultsRecorded, 0, "subject mismatch must never record positive verification result");
}

function writeValidBundle(artDir: string, repoDir: string, baseSha: string, candidateSha: string): { digest: string; uri: string } {
  const diffRaw = execFileSync("git", ["-C", repoDir, "diff", "--binary", "--full-index", "--no-color", "--no-ext-diff", "--no-textconv", "--no-renames", baseSha, candidateSha, "--"], { maxBuffer: 8 * 1024 * 1024 });
  const mRaw = Buffer.from(`${JSON.stringify({ base_sha: baseSha, candidate_sha: candidateSha, diff_bytes: diffRaw.byteLength, diff_sha256: sha256Hex(diffRaw), format: 1, repo_id: "local", verifier_version: "v1" })}\n`, "utf8");
  const digest = sha256Hex(mRaw), bDir = path.join(artDir, "sha256", digest);
  mkdirSync(bDir, { recursive: true }); writeFileSync(path.join(bDir, "manifest.json"), mRaw); writeFileSync(path.join(bDir, "diff.patch"), diffRaw);
  return { digest, uri: `artifact://sha256/${digest}` };
}

const bArgs = (sock: string, goal: string, owner: string, repo: string, art: string, cmd: string, extra: string[] = []) =>
  ["--socket", sock, "--goal", goal, "--owner", owner, "--once", "--repo", repo, "--artifact-dir", art, ...extra, "--adapter", "cmd", "--cmd-template", cmd];

test("DST v0.5 runner_faults #1: shared-workdir refusal + unified preserve-failure retention across all 4 faults & active/deferred cleanup", async (t) => {
  const tmpDir = shortTmpDir("ldst-v5-rf1-"), sock = path.join(tmpDir, "d.sock"), dbPath = path.join(tmpDir, "loopd.sqlite");
  const runnerBin = resolveGoBin(tmpDir, "loop-runner", path.join("cmd", "loop-runner")), shimDir = createGitFaultShimDir(tmpDir);
  let daemon: DaemonHandle | null = null, measuredObs: RunnerFaultObs | null = null;
  try {
    daemon = await spawnDaemon(sock, dbPath, ["--sweep-interval-ms", "0"]);
    const admin = await UdsRpcClient.connect(sock);
    try {
      await t.test("P1-08: refuse --workers > 1 on shared workdir with exit 2 and diagnostic", async () => {
        await admin.callOk("goal.create", { id: "g-shared", title: "Valid", status: "active" });
        await admin.callOk("task.add", { id: "t-shared", goal_id: "g-shared", title: "T" });
        const res = await spawnProc(runnerBin, ["--socket", sock, "--goal", "g-shared", "--workers", "2", "--no-worktree", "--once", "--adapter", "cmd", "--cmd-template", "true"]);
        assertAppExit(res, 2, "shared-workdir"); assert.match(res.stderr, /allow-shared-workdir/i);
      });

      const verifyPreserveFail = async (cfg: { id: string; file: string; bytes: string; cmd: string; env?: Record<string, string>; artFile?: boolean; extra?: (r: string, b: string) => void }) => {
        const repo = path.join(tmpDir, `repo-${cfg.id}`), art = path.join(tmpDir, `art-${cfg.id}`), wit = path.join(tmpDir, `wit-${cfg.id}.txt`), pSock = path.join(tmpDir, `p-${cfg.id}.sock`);
        const baseSha = initGitRepo(repo);
        if (cfg.artFile) writeFileSync(art, "blocking-regular-file\n");
        await admin.callOk("goal.create", { id: `g-${cfg.id}`, title: cfg.id, status: "active" });
        await admin.callOk("task.add", { id: `t-${cfg.id}`, goal_id: `g-${cfg.id}`, title: cfg.id, max_attempts: 2 });
        const proxy = await startRunnerUdsProxy(pSock, sock);
        try {
          const run1 = await spawnProc(runnerBin, bArgs(pSock, `g-${cfg.id}`, `b-${cfg.id}`, repo, art, cfg.cmd), {
            env: { ...process.env, PATH: `${shimDir}:${process.env.PATH ?? ""}`, FAULT_WITNESS: wit, FAULT_GIT_COLLIDE_OID: baseSha, ...(cfg.env ?? {}) },
          });
          assertAppExit(run1, 1, `preserve ${cfg.id}`);
          if (cfg.artFile) assert.equal(readFileSync(art, "utf8"), "blocking-regular-file\n"); else assert.ok(existsSync(wit));
          const rec = parseRecoveryRequiredEvent(run1.stderr);
          assert.ok(rec && rec.failure_class === "preserve_failed");
          const wt = String(rec.worktree_path ?? "");
          assert.ok(path.isAbsolute(wt) && readFileSync(path.join(wt, cfg.file), "utf8") === cfg.bytes);
          assert.equal(proxy.requests.some((r) => r.method === "task.complete"), false);
          const taskRow = unwrapObj(await admin.callOk("task.get", { id: `t-${cfg.id}` }), "task");
          assert.equal(taskRow.status, "failed");
          assert.equal(findFiles(art, "manifest.json").length, 0);
          withRoDb(dbPath, (db) => {
            const tr = db.prepare("SELECT status, failure_class, worktree_path FROM turns WHERE task_id = ? ORDER BY rowid DESC LIMIT 1").get(`t-${cfg.id}`) as { status: string; failure_class: string; worktree_path: string | null };
            assert.equal(tr.status, "failed"); assert.equal(tr.failure_class, "preserve_failed"); assert.equal(tr.worktree_path, wt);
          });
          cfg.extra?.(repo, baseSha);
          assertAppExit(await spawnProc(runnerBin, bArgs(sock, `g-${cfg.id}`, `b-${cfg.id}-2`, repo, cfg.artFile ? path.join(tmpDir, `art2-${cfg.id}`) : art, "true", ["--watch-timeout-ms", "150"])), 0, `${cfg.id} restart`);
          assert.equal(readFileSync(path.join(wt, cfg.file), "utf8"), cfg.bytes);
          const obs: RunnerFaultObs = { faultKind: "preserve_failed", taskStatus: String(taskRow.status), positiveResultsRecorded: 0, worktreeRetained: existsSync(path.join(wt, cfg.file)) };
          assertRunnerFaultOutcome(obs); if (!measuredObs) measuredObs = obs;
        } finally { await proxy.close(); }
      };

      await t.test("P0-01A: git commit failure (deferred cleanup)", () => verifyPreserveFail({ id: "p0a", file: "precious.txt", bytes: "precious-uncommitted-work\n", cmd: "printf 'precious-uncommitted-work\\n' > precious.txt", env: { FAULT_GIT_FAIL_COMMIT: "1" } }));
      await t.test("P0-01A2: git commit failure after child exit 1 (active error-path cleanup)", () => verifyPreserveFail({ id: "p0a2", file: "err_work.txt", bytes: "err-path-uncommitted\n", cmd: "printf 'err-path-uncommitted\\n' > err_work.txt && exit 1", env: { FAULT_GIT_FAIL_COMMIT: "1" } }));
      await t.test("P0-01B: non-privilege-dependent artifact dir failure (ENOTDIR)", () => verifyPreserveFail({ id: "p0b", file: "ro_work.txt", bytes: "ro-work\n", cmd: "printf 'ro-work\\n' > ro_work.txt", artFile: true }));
      await t.test("P0-01C: partial git diff failure retains bytes & rejects partial artifact", () => verifyPreserveFail({ id: "p0c", file: "partial_work.txt", bytes: "partial-work\n", cmd: "printf 'partial-work\\n' > partial_work.txt", env: { FAULT_GIT_PARTIAL_DIFF: "1" } }));
      await t.test("P0-01D: recovery-ref CAS collision preserves existing ref", () => verifyPreserveFail({
        id: "p0d", file: "cas_work.txt", bytes: "cas-work\n", cmd: "printf 'cas-work\\n' > cas_work.txt", env: { FAULT_GIT_COLLIDE_RECOVERY_REF: "1" },
        extra: (r, b) => assert.deepEqual(git(r, ["for-each-ref", "--format=%(objectname)", "refs/loopd/recovery/"]).split("\n").filter(Boolean), [b]),
      }));
      assert.ok(measuredObs);
      assert.throws(() => assertRunnerFaultOutcome({ ...measuredObs!, taskStatus: "completed" }), /never mark task completed/);
    } finally { admin.close(); }
  } finally { await stopDaemon(sock, daemon); safeRmDir(tmpDir); }
});

test("DST v0.5 runner_faults #2: P1-02 slow-preserve renewals, lease-loss + real overlapping successor, and P1-06 all-4 ACK-loss + fail-closed", async (t) => {
  const tmpDir = shortTmpDir("ldst-v5-rf2-"), sock = path.join(tmpDir, "d.sock"), dbPath = path.join(tmpDir, "loopd.sqlite");
  const runnerBin = resolveGoBin(tmpDir, "loop-runner", path.join("cmd", "loop-runner")), shimDir = createGitFaultShimDir(tmpDir);
  let daemon: DaemonHandle | null = null;
  try {
    daemon = await spawnDaemon(sock, dbPath, ["--sweep-interval-ms", "0"]);
    const admin = await UdsRpcClient.connect(sock);
    try {
      await t.test("P1-02 positive: preservation > TTL with >= 2 renewals during preserve", async () => {
        const repo = path.join(tmpDir, "repo-hb-ok"), art = path.join(tmpDir, "art-hb-ok"), tLog = path.join(tmpDir, "hb-t.log"), pSock = path.join(tmpDir, "p-hb.sock");
        initGitRepo(repo); await admin.callOk("goal.create", { id: "g-hb-ok", title: "Slow", status: "active" }); await admin.callOk("task.add", { id: "t-hb-ok", goal_id: "g-hb-ok", title: "Slow" });
        const proxy = await startRunnerUdsProxy(pSock, sock);
        try {
          assertAppExit(await spawnProc(runnerBin, bArgs(pSock, "g-hb-ok", "b-hb-ok", repo, art, "printf 'hb-ok\\n' > hb_ok.txt", ["--lease-ttl-ms", "500"]), {
            env: { ...process.env, PATH: `${shimDir}:${process.env.PATH ?? ""}`, FAULT_GIT_SLOW_DIFF_SEC: "1.3", FAULT_TIMING_LOG: tLog },
          }), 0, "slow preserve");
          const lines = readFileSync(tLog, "utf8").trim().split("\n");
          const startMs = Number(lines.find((l) => l.startsWith("start:"))?.split(":")[1]), endMs = Number(lines.find((l) => l.startsWith("end:"))?.split(":")[1]);
          assert.ok(endMs - startMs > 500 && proxy.renewSuccessTs.filter((ts) => ts >= startMs && ts <= endMs).length >= 2);
          assert.equal(unwrapObj(await admin.callOk("task.get", { id: "t-hb-ok" }), "task").status, "completed");
        } finally { await proxy.close(); }
      });

      await t.test("P1-02 fault + real successor overlap: lease loss cancels preserve, retains bytes, protects shared refs & successor", async () => {
        const repo = path.join(tmpDir, "repo-hb-loss"), art = path.join(tmpDir, "art-hb-loss"), baseSha = initGitRepo(repo);
        git(repo, ["branch", "loopd-work/t-hb-loss-a1", baseSha]);
        const marker = path.join(tmpDir, "entered.flag"), gitLog = path.join(tmpDir, "git-ref.log"), pSock = path.join(tmpDir, "p-loss.sock");
        const proxy = await startRunnerUdsProxy(pSock, sock, { failRenewWhenMarkerExists: marker });
        try {
          await admin.callOk("goal.create", { id: "g-hb-loss", title: "Loss", status: "active" });
          await admin.callOk("task.add", { id: "t-hb-loss", goal_id: "g-hb-loss", title: "Overlap", max_attempts: 3 });
          const staleP = spawnProc(runnerBin, bArgs(pSock, "g-hb-loss", "b-stale", repo, art, "printf 'stale-work\\n' > stale.txt", ["--lease-ttl-ms", "450"]), {
            env: { ...process.env, PATH: `${shimDir}:${process.env.PATH ?? ""}`, FAULT_GIT_SLOW_DIFF_SEC: "2.5", FAULT_GIT_SLOW_MARKER: marker, FAULT_GIT_LOG: gitLog },
          });
          await waitUntil(async () => proxy.rejectedRenews >= 1, "proxy rejects renew", 6000);
          await sleep(500); await admin.callOk("lease.sweep_expired", { backoff_ms: 1 }); await sleep(10);
          const succP = spawnProc(runnerBin, bArgs(sock, "g-hb-loss", "b-succ", repo, art, "printf 'successor-work\\n' > successor.txt", ["--lease-ttl-ms", "5000"]));
          const [staleRun, succRun] = await Promise.all([staleP, succP]);
          assertAppExit(staleRun, (c) => c !== 0, "stale worker"); assertAppExit(succRun, 0, "successor");
          const rec = parseRecoveryRequiredEvent(staleRun.stderr);
          assert.ok(rec && rec.failure_class === "lease_lost" && readFileSync(path.join(String(rec.worktree_path), "stale.txt"), "utf8") === "stale-work\n");
          const afterLoss = proxy.requests.filter((r) => proxy.firstRenewRejectTs !== null && r.tsMs > proxy.firstRenewRejectTs + 20);
          for (const m of ["turn.settle", "task.complete", "task.fail", "verify.record_result"]) assert.equal(afterLoss.some((r) => r.method === m), false);
          assert.equal(git(repo, ["rev-parse", "refs/heads/loopd-work/t-hb-loss-a1"]), baseSha);
          if (existsSync(gitLog)) assert.equal(readFileSync(gitLog, "utf8").includes("loopd-work/"), false);
          assert.equal(unwrapObj(await admin.callOk("task.get", { id: "t-hb-loss" }), "task").status, "completed");
          const compEv = ((await admin.callOk("turn.ledger", { goal_id: "g-hb-loss", kind: "task.completed", limit: 10 })).events as Array<{ payload?: { result?: { subject_sha?: string } } }>)[0];
          assert.equal(git(repo, ["show", `${String(compEv?.payload?.result?.subject_sha ?? "")}:successor.txt`]), "successor-work");
        } finally { await proxy.close(); }
      });

      for (const method of ["turn.begin", "budget.admit", "budget.spend", "turn.settle"] as const) {
        await t.test(`P1-06 ACK-loss reconciliation: ${method}`, async () => {
          const id = method.replace(".", "-"), repo = path.join(tmpDir, `repo-${id}`), art = path.join(tmpDir, `art-${id}`), cntF = path.join(tmpDir, `runs-${id}.txt`), pSock = path.join(tmpDir, `p-${id}.sock`);
          initGitRepo(repo);
          const proxy = await startRunnerUdsProxy(pSock, sock, { dropMethodAck: method, dropCount: 1 });
          try {
            await admin.callOk("goal.create", { id: `g-${id}`, title: method, status: "active" });
            await admin.callOk("budget.configure", { goal_id: `g-${id}`, limit_units: 100 });
            await admin.callOk("task.add", { id: `t-${id}`, goal_id: `g-${id}`, title: method });
            assertAppExit(await spawnProc(runnerBin, bArgs(pSock, `g-${id}`, `b-${id}`, repo, art, `printf 'x\\n' >> ${JSON.stringify(cntF)} && printf 'ok\\n' > w_${id}.txt`, ["--reserve-units", "10"])), 0, method);
            assert.equal(proxy.droppedAcks, 1);
            const mReqs = proxy.requests.filter((r) => r.method === method);
            assert.ok(mReqs.length >= 2 && mReqs[0]!.effectId.length > 0 && mReqs.every((r) => r.effectId === mReqs[0]!.effectId));
            assert.equal(readFileSync(cntF, "utf8").trim().split("\n").filter(Boolean).length, 1);
            assert.equal(unwrapObj(await admin.callOk("task.get", { id: `t-${id}` }), "task").status, "completed");
            const b = unwrapObj(await admin.callOk("budget.status", { goal_id: `g-${id}` }), "budget");
            assert.equal(Number(b.spent_units), 10); assert.equal(Number(b.reserved_units), 0);
          } finally { await proxy.close(); }
        });
      }

      await t.test("P1-06 unrecoverable ACK-loss fails closed with rpc_outcome_unknown and retains worktree", async () => {
        const repo = path.join(tmpDir, "repo-unrec"), art = path.join(tmpDir, "art-unrec"), pSock = path.join(tmpDir, "p-unrec.sock");
        initGitRepo(repo);
        const proxy = await startRunnerUdsProxy(pSock, sock, { dropMethodAck: "budget.spend", dropCount: 10 });
        try {
          await admin.callOk("goal.create", { id: "g-unrec", title: "Unrec", status: "active" });
          await admin.callOk("budget.configure", { goal_id: "g-unrec", limit_units: 100 });
          await admin.callOk("task.add", { id: "t-unrec", goal_id: "g-unrec", title: "Unrec" });
          const run = await spawnProc(runnerBin, bArgs(pSock, "g-unrec", "b-unrec", repo, art, "printf 'unrec-work\\n' > unrec.txt", ["--reserve-units", "10"]));
          assertAppExit(run, 1, "unrecoverable ACK loss"); assert.ok(proxy.droppedAcks >= 2);
          const rec = parseRecoveryRequiredEvent(run.stderr);
          assert.ok(rec && rec.failure_class === "rpc_outcome_unknown" && readFileSync(path.join(String(rec.worktree_path), "unrec.txt"), "utf8") === "unrec-work\n");
          for (const m of ["task.complete", "budget.release", "budget.void", "turn.settle"]) assert.equal(proxy.requests.some((r) => r.method === m), false);
          assert.notEqual(unwrapObj(await admin.callOk("task.get", { id: "t-unrec" }), "task").status, "completed");
        } finally { await proxy.close(); }
      });
    } finally { admin.close(); }
  } finally { await stopDaemon(sock, daemon); safeRmDir(tmpDir); }
});

test("DST v0.5 runner_faults #3: P1-03..05 complete review fault matrix with exact failure_class, witnesses & positive evidence binding", async (t) => {
  const tmpDir = shortTmpDir("ldst-v5-rf3-"), sock = path.join(tmpDir, "d.sock"), dbPath = path.join(tmpDir, "loopd.sqlite");
  const repoDir = path.join(tmpDir, "repo-rev"), artDir = path.join(tmpDir, "art-rev");
  const runnerBin = resolveGoBin(tmpDir, "loop-runner", path.join("cmd", "loop-runner")), shimDir = createGitFaultShimDir(tmpDir);
  let daemon: DaemonHandle | null = null;
  try {
    const baseSha = initGitRepo(repoDir);
    daemon = await spawnDaemon(sock, dbPath, ["--sweep-interval-ms", "0"]);
    const admin = await UdsRpcClient.connect(sock);
    try {
      const goalId = "g-rev";
      await admin.callOk("goal.create", { id: goalId, title: "Review matrix", status: "active" });
      await admin.callOk("task.add", { id: "t-build-src", goal_id: goalId, title: "Builder", role: "builder" });
      assertAppExit(await spawnProc(runnerBin, bArgs(sock, goalId, "builder-src", repoDir, artDir, "printf 'feature-v2\\n' > feature.txt", ["--role-filter", "builder"])), 0, "seed builder");
      const compRes = ((await admin.callOk("turn.ledger", { goal_id: goalId, kind: "task.completed", limit: 20 })).events as Array<{ payload?: { task_id?: string; result?: { subject_sha?: string; artifact_refs?: string[] } } }>).find((e) => e.payload?.task_id === "t-build-src")?.payload?.result;
      const validSha = String(compRes?.subject_sha ?? ""), validArtUri = String(compRes?.artifact_refs?.[0] ?? "");
      const validDigest = /^artifact:\/\/sha256\/([0-9a-f]{64})$/.exec(validArtUri)![1]!;

      git(repoDir, ["checkout", "-q", "-b", "alt-branch", baseSha]);
      writeFileSync(path.join(repoDir, "alt.txt"), "alt-valid-commit\n");
      git(repoDir, ["add", "alt.txt"]); git(repoDir, ["commit", "-q", "-m", "alt"]);
      const altSha = git(repoDir, ["rev-parse", "HEAD"]);
      git(repoDir, ["checkout", "-q", "main"]);

      const runRev = async (opts: { sfx: string; sha: string; uri: string; cmd: string; art?: string; target?: string; env?: Record<string, string> }) => {
        const gid = `gate-${opts.sfx}`, tid = `t-rev-${opts.sfx}`, target = opts.target ?? "t-build-src";
        await admin.callOk("verify.register_gate", { id: gid, goal_id: goalId, task_id: target, name: gid, kind: "automated", required: false, require_independent_reviewer: true });
        await admin.callOk("task.add", { id: tid, goal_id: goalId, title: gid, role: "reviewer", tags: [opts.sfx], max_attempts: 1, payload: { gate_id: gid, target_task_id: target, ...(opts.sha ? { subject_sha: opts.sha } : {}), artifact_refs: opts.uri ? [opts.uri] : [] } });
        const run = await spawnProc(runnerBin, bArgs(sock, goalId, `rev-${opts.sfx}`, repoDir, opts.art ?? artDir, opts.cmd, ["--mode", "reviewer", "--gate-id", gid, "--role-filter", "reviewer", "--tag-filter", opts.sfx]), opts.env ? { env: { ...process.env, PATH: `${shimDir}:${process.env.PATH ?? ""}`, ...opts.env } } : undefined);
        const results = (await admin.callOk("verify.list_results", { goal_id: goalId, gate_id: gid })).results as Array<Record<string, unknown>>;
        const revTask = unwrapObj(await admin.callOk("task.get", { id: tid }), "task");
        const turnRow = withRoDb(dbPath, (db) => db.prepare("SELECT status, failure_class FROM turns WHERE task_id = ? ORDER BY rowid DESC LIMIT 1").get(tid) as { status: string; failure_class: string | null } | undefined);
        return { run, results, revTask, turnRow };
      };
      const seedTarget = async (id: string, result: Record<string, unknown>) => {
        await admin.callOk("task.add", { id, goal_id: goalId, title: id }); await admin.callOk("task.claim", { id, owner: `b-${id}` });
        await admin.callOk("task.complete", { id, owner: `b-${id}`, result });
      };

      let measuredMismatchObs: RunnerFaultObs | null = null;
      await t.test("P1-03: missing/unresolvable SubjectSHA, pre-review HEAD mismatch & post-review mutation", async () => {
        await seedTarget("t-emptysha", { artifact_refs: [validArtUri] });
        const s1 = path.join(tmpDir, "l1.flag"), o1 = await runRev({ sfx: "emptysha", target: "t-emptysha", sha: "", uri: validArtUri, cmd: `touch ${JSON.stringify(s1)} && printf '{"passed":true}'` });
        assertAppExit(o1.run, 1); assert.equal(existsSync(s1), false); assert.equal(o1.turnRow?.failure_class, "subject_unresolved"); assert.equal(o1.results.length, 0);

        await seedTarget("t-bogussha", { subject_sha: "deadbeef".repeat(5), artifact_refs: [validArtUri] });
        const s2 = path.join(tmpDir, "l2.flag"), o2 = await runRev({ sfx: "unres", target: "t-bogussha", sha: "deadbeef".repeat(5), uri: validArtUri, cmd: `touch ${JSON.stringify(s2)} && printf '{"passed":true}'` });
        assertAppExit(o2.run, 1); assert.equal(existsSync(s2), false); assert.equal(o2.turnRow?.failure_class, "subject_unresolved"); assert.equal(o2.results.length, 0);

        const preWit = path.join(tmpDir, "pre-wit.txt"), s3 = path.join(tmpDir, "l3.flag");
        const o3 = await runRev({ sfx: "prehead", sha: validSha, uri: validArtUri, cmd: `touch ${JSON.stringify(s3)} && printf '{"passed":true}'`, env: { FAULT_GIT_WRONG_REVIEW_HEAD: baseSha, FAULT_WITNESS: preWit } });
        assertAppExit(o3.run, 1); assert.ok(existsSync(preWit)); assert.equal(existsSync(s3), false); assert.equal(o3.turnRow?.failure_class, "subject_mismatch"); assert.equal(o3.results.length, 0);

        const mutWit = path.join(tmpDir, "mut-wit.txt");
        const o4 = await runRev({ sfx: "muthead", sha: validSha, uri: validArtUri, cmd: `git commit --allow-empty -q -m "tamper" && git rev-parse HEAD > ${JSON.stringify(mutWit)} && printf '{"passed":true}'` });
        assertAppExit(o4.run, 1); assert.ok(existsSync(mutWit) && readFileSync(mutWit, "utf8").trim() !== validSha);
        assert.equal(o4.turnRow?.failure_class, "subject_mismatch"); assert.equal(o4.results.length, 0);
        measuredMismatchObs = { faultKind: "subject_mismatch", taskStatus: String(o4.revTask.status), positiveResultsRecorded: o4.results.filter((r) => r.passed).length };
        assertRunnerFaultOutcome(measuredMismatchObs);
      });

      await t.test("P1-04: all 5 artifact-integrity faults fail with persisted artifact_invalid", async () => {
        const origM = readFileSync(path.join(artDir, "sha256", validDigest, "manifest.json")), origD = readFileSync(path.join(artDir, "sha256", validDigest, "diff.patch"));
        const altDir = path.join(tmpDir, "art-alt"); writeValidBundle(altDir, repoDir, baseSha, altSha);
        const sAlt = path.join(tmpDir, "l-alt.flag");
        const oMiss = await runRev({ sfx: "artmiss", sha: validSha, uri: validArtUri, art: altDir, cmd: `touch ${JSON.stringify(sAlt)} && printf '{"passed":true}'` });
        assertAppExit(oMiss.run, 1); assert.equal(existsSync(sAlt), false); assert.equal(oMiss.turnRow?.failure_class, "artifact_invalid"); assert.equal(oMiss.results.length, 0);

        const tampDir = path.join(tmpDir, "art-tamp"), tB = path.join(tampDir, "sha256", validDigest);
        mkdirSync(tB, { recursive: true }); writeFileSync(path.join(tB, "manifest.json"), origM); writeFileSync(path.join(tB, "diff.patch"), Buffer.concat([origD, Buffer.from("\n+tamper\n")]));
        const oTamp = await runRev({ sfx: "arttamp", sha: validSha, uri: validArtUri, art: tampDir, cmd: `printf '{"passed":true}'` });
        assertAppExit(oTamp.run, 1); assert.equal(oTamp.turnRow?.failure_class, "artifact_invalid"); assert.equal(oTamp.results.length, 0);

        const corrDir = path.join(tmpDir, "art-corr"), cB = path.join(corrDir, "sha256", validDigest);
        mkdirSync(cB, { recursive: true }); writeFileSync(path.join(cB, "manifest.json"), Buffer.from(origM.toString("utf8").replace('"format":1', '"format":2'))); writeFileSync(path.join(cB, "diff.patch"), origD);
        const oCorr = await runRev({ sfx: "artcorr", sha: validSha, uri: validArtUri, art: corrDir, cmd: `printf '{"passed":true}'` });
        assertAppExit(oCorr.run, 1); assert.equal(oCorr.turnRow?.failure_class, "artifact_invalid"); assert.equal(oCorr.results.length, 0);

        const wcDir = path.join(tmpDir, "art-wc"), wcB = writeValidBundle(wcDir, repoDir, baseSha, altSha);
        await seedTarget("t-wc", { subject_sha: validSha, artifact_refs: [wcB.uri] });
        const oWc = await runRev({ sfx: "artwc", target: "t-wc", sha: validSha, uri: wcB.uri, art: wcDir, cmd: `printf '{"passed":true}'` });
        assertAppExit(oWc.run, 1); assert.equal(oWc.turnRow?.failure_class, "artifact_invalid"); assert.equal(oWc.results.length, 0);

        const symDir = path.join(tmpDir, "art-sym"), sB = path.join(symDir, "sha256", validDigest);
        mkdirSync(sB, { recursive: true }); writeFileSync(path.join(sB, "manifest.json"), origM); symlinkSync(path.join(artDir, "sha256", validDigest, "diff.patch"), path.join(sB, "diff.patch"));
        const oSym = await runRev({ sfx: "artsym", sha: validSha, uri: validArtUri, art: symDir, cmd: `printf '{"passed":true}'` });
        assertAppExit(oSym.run, 1); assert.equal(oSym.turnRow?.failure_class, "artifact_invalid"); assert.equal(oSym.results.length, 0);
      });

      await t.test("P1-05: exact failure_class for invalid/nonzero/negative verdicts + positive evidence binding", async () => {
        for (const [sfx, cmd, wantFc] of [
          ["empty", "true", "invalid_verdict"], ["prose", `printf 'LGTM {"passed":true}\\n'`, "invalid_verdict"],
          ["dupkey", `printf '{"passed":false,"passed":true}'`, "invalid_verdict"], ["nonbool", `printf '{"passed":"true"}'`, "invalid_verdict"],
          ["trailing", `printf '{"passed":true} extra\\n'`, "invalid_verdict"], ["nonzero", `printf '{"passed":true}' && exit 1`, "review_exec_failed"],
        ] as const) {
          const o = await runRev({ sfx, sha: validSha, uri: validArtUri, cmd });
          assertAppExit(o.run, 1, sfx); assert.equal(o.turnRow?.failure_class, wantFc); assert.equal(o.results.length, 0);
        }
        const oF = await runRev({ sfx: "validfalse", sha: validSha, uri: validArtUri, cmd: `printf '{"passed":false,"summary":"missing guard"}'` });
        assertAppExit(oF.run, 1); assert.equal(oF.turnRow?.failure_class, "review_rejected"); assert.equal(oF.results.length, 1); assert.equal(oF.results[0]!.passed, false); assert.equal(oF.revTask.status, "failed");

        const oT = await runRev({ sfx: "validtrue", sha: validSha, uri: validArtUri, cmd: `printf '{"passed":true,"summary":"verified"}'` });
        assertAppExit(oT.run, 0); assert.equal(oT.results.length, 1); assert.equal(oT.results[0]!.passed, true);
        assert.equal(oT.results[0]!.subject_sha, validSha); assert.equal(oT.results[0]!.actor, "rev-validtrue");
        assert.deepEqual(oT.results[0]!.artifact_refs, [validArtUri]); assert.equal(oT.revTask.status, "completed");
      });

      assert.ok(measuredMismatchObs);
      assert.throws(() => assertRunnerFaultOutcome({ ...measuredMismatchObs!, positiveResultsRecorded: 1 }), /never record positive/);
    } finally { admin.close(); }
  } finally { await stopDaemon(sock, daemon); safeRmDir(tmpDir); }
});
