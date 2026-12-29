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
  printf '%s\\n' "$*" >> "$FAULT_GIT_LOG"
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
  if [ -n "\${FAULT_TIMING_LOG:-}" ]; then
    printf 'start:%s\\n' "$(date +%s%3N)" >> "$FAULT_TIMING_LOG"
    sleep "$FAULT_GIT_SLOW_DIFF_SEC"
    printf 'end:%s\\n' "$(date +%s%3N)" >> "$FAULT_TIMING_LOG"
  else
    exec sleep "$FAULT_GIT_SLOW_DIFF_SEC"
  fi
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

const canonJson = (v: unknown): string => {
  if (v === null || typeof v !== "object") return JSON.stringify(v);
  if (Array.isArray(v)) return `[${v.map(canonJson).join(",")}]`;
  const o = v as Record<string, unknown>;
  return `{${Object.keys(o).sort().map((k) => `${JSON.stringify(k)}:${canonJson(o[k])}`).join(",")}}`;
};

interface ObservedRpc { method: string; effectId: string; paramsJson: string; tsMs: number; deliveredOk?: boolean; deliveredReplayed?: boolean; errorCode?: string; }
interface RunnerFaultProxy {
  socketPath: string; requests: ObservedRpc[]; renewSuccessTs: number[];
  firstRenewRejectSeq: number | null; firstRenewRejectTs: number | null;
  droppedAcks: number; droppedEffectIds: string[]; rejectedRenews: number;
  close(): Promise<void>;
}

async function startRunnerUdsProxy(proxySock: string, targetSock: string, opts: { dropMethodAck?: string; dropCount?: number; rewriteAcquireTtlMs?: number } = {}): Promise<RunnerFaultProxy> {
  const requests: ObservedRpc[] = [], renewSuccessTs: number[] = [], droppedEffectIds: string[] = [], sockets = new Set<net.Socket>();
  let droppedAcks = 0, rejectedRenews = 0, firstRenewRejectSeq: number | null = null, firstRenewRejectTs: number | null = null, dropsScheduled = 0;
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
        const rec: ObservedRpc = { method, effectId, paramsJson: canonJson(req.params ?? {}), tsMs: Date.now() };
        requests.push(rec); if (typeof req.id === "string") pendingReq.set(req.id, rec);
        let wireLine = line;
        if (method === "lease.acquire" && opts.rewriteAcquireTtlMs && req.params) {
          wireLine = JSON.stringify({ ...req, params: { ...req.params, ttl_ms: opts.rewriteAcquireTtlMs } });
        }
        if (opts.dropMethodAck && method === opts.dropMethodAck && dropsScheduled < maxDrops && typeof req.id === "string") { dropsScheduled += 1; pendingDrop.set(req.id, effectId); }
        uSock.write(`${wireLine}\n`);
      }
    });
    uSock.on("data", (ch: string) => {
      uBuf += ch;
      for (let nl = uBuf.indexOf("\n"); nl !== -1; nl = uBuf.indexOf("\n")) {
        const line = uBuf.slice(0, nl).trim(); uBuf = uBuf.slice(nl + 1); if (!line) continue;
        let resp: RpcResponse; try { resp = JSON.parse(line); } catch { cSock.write(`${line}\n`); continue; }
        if (typeof resp.id === "string") {
          const tr = pendingReq.get(resp.id);
          if (pendingDrop.has(resp.id) && resp.ok === true) {
            droppedAcks += 1; droppedEffectIds.push(pendingDrop.get(resp.id)!); pendingDrop.delete(resp.id); pendingReq.delete(resp.id); cleanup(); return;
          }
          if (tr) {
            tr.deliveredOk = resp.ok;
            tr.deliveredReplayed = Boolean(resp.result?.replayed);
            if (!resp.ok && resp.error?.code) tr.errorCode = String(resp.error.code);
            if (tr.method === "lease.renew") {
              if (resp.ok === true) renewSuccessTs.push(Date.now());
              else {
                rejectedRenews += 1;
                if (firstRenewRejectSeq === null) { firstRenewRejectSeq = requests.length; firstRenewRejectTs = Date.now(); }
              }
            }
            pendingReq.delete(resp.id);
          }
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
    get firstRenewRejectSeq() { return firstRenewRejectSeq; }, get firstRenewRejectTs() { return firstRenewRejectTs; },
    get droppedAcks() { return droppedAcks; }, get rejectedRenews() { return rejectedRenews; },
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

function writeValidBundle(artDir: string, repoDir: string, baseSha: string, candidateSha: string, repoId = "local", integrationOf?: Array<{ task_id: string; candidate_sha: string }>): { digest: string; uri: string } {
  const diffRaw = execFileSync("git", ["-C", repoDir, "diff", "--binary", "--full-index", "--no-color", "--no-ext-diff", "--no-textconv", "--no-renames", baseSha, candidateSha, "--"], { maxBuffer: 8 * 1024 * 1024 });
  const mObj: Record<string, unknown> = { base_sha: baseSha, candidate_sha: candidateSha, diff_bytes: diffRaw.byteLength, diff_sha256: sha256Hex(diffRaw), format: 1, ...(integrationOf ? { integration_of: integrationOf } : {}), repo_id: repoId, verifier_version: "v1" };
  const mRaw = Buffer.from(`${JSON.stringify(mObj)}\n`, "utf8");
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
          if (cfg.artFile) {
            assert.equal(readFileSync(art, "utf8"), "blocking-regular-file\n");
            assert.ok(run1.stderr.includes(art) && /not a directory|ENOTDIR/i.test(run1.stderr), `${cfg.id}: missing artifact-path ENOTDIR diagnostic`);
          } else assert.ok(existsSync(wit));
          const rec = parseRecoveryRequiredEvent(run1.stderr);
          assert.ok(rec && rec.failure_class === "preserve_failed");
          const wt = String(rec.worktree_path ?? "");
          assert.ok(path.isAbsolute(wt) && readFileSync(path.join(wt, cfg.file), "utf8") === cfg.bytes);
          const stateMarker = JSON.parse(readFileSync(path.join(path.dirname(wt), "state.json"), "utf8")) as { cleanup_allowed: boolean };
          assert.equal(stateMarker.cleanup_allowed, false, `${cfg.id}: state.json must record cleanup_allowed=false`);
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

      await t.test("P1-02 fault + real live successor overlap: overlap barrier, cancellation witness, zero-grace exclusion & complete git log", async () => {
        const repo = path.join(tmpDir, "repo-hb-loss"), art = path.join(tmpDir, "art-hb-loss"), baseSha = initGitRepo(repo);
        git(repo, ["branch", "loopd-work/t-hb-loss-a1", baseSha]);
        const snapshotSharedRefs = () => git(repo, ["for-each-ref", "--format=%(refname) %(objectname)", "refs/heads/loopd-work/"]);
        const initialSharedRefs = snapshotSharedRefs();
        const marker = path.join(tmpDir, "entered.flag"), gitLog = path.join(tmpDir, "git-ref.log"), pSock = path.join(tmpDir, "p-loss.sock");
        // Skew server lease TTL to 350ms while stale worker believes 2400ms (next renew at 1200ms) -> real server expiry & live overlap!
        const proxy = await startRunnerUdsProxy(pSock, sock, { rewriteAcquireTtlMs: 350 });
        try {
          await admin.callOk("goal.create", { id: "g-hb-loss", title: "Loss", status: "active" });
          await admin.callOk("task.add", { id: "t-hb-loss", goal_id: "g-hb-loss", title: "Overlap", max_attempts: 3 });
          let staleExited = false;
          const staleP = spawnProc(runnerBin, bArgs(pSock, "g-hb-loss", "b-stale", repo, art, "printf 'stale-work\\n' > stale.txt", ["--lease-ttl-ms", "2400"]), {
            env: { ...process.env, PATH: `${shimDir}:${process.env.PATH ?? ""}`, FAULT_GIT_SLOW_DIFF_SEC: "5.0", FAULT_GIT_SLOW_MARKER: marker, FAULT_GIT_LOG: gitLog },
          }).then((r) => { staleExited = true; return r; });

          await waitUntil(async () => existsSync(marker), "stale enters preserve", 6000);
          // Natural server lease expiry & real overlapping successor claim WHILE stale worker is STILL ALIVE!
          await waitUntil(async () => {
            const sw = await admin.callOk("lease.sweep_expired", { backoff_ms: 1 });
            return (sw.reclaimed_tasks as string[]).includes("t-hb-loss");
          }, "stale lease naturally expired and reclaimed", 4000);
          await sleep(10);
          const succP = spawnProc(runnerBin, bArgs(sock, "g-hb-loss", "b-succ", repo, art, "printf 'successor-work\\n' > successor.txt", ["--lease-ttl-ms", "5000"]));
          await waitUntil(async () => {
            const tr = unwrapObj(await admin.callOk("task.get", { id: "t-hb-loss" }), "task");
            return tr.owner === "b-succ" || tr.status === "completed";
          }, "successor claim overlap", 4000);
          assert.equal(staleExited, false, "stale worker must still be alive during successor claim overlap");

          // Stale worker's next real lease.renew hits daemon -> REAL LEASE_EXPIRED cancels 5.0s git diff promptly!
          const [staleRun, succRun] = await Promise.all([staleP, succP]);
          assert.ok(proxy.firstRenewRejectSeq !== null && proxy.firstRenewRejectTs !== null, "daemon must deliver real LEASE_EXPIRED");
          assert.ok(staleRun.finishedAtMs - proxy.firstRenewRejectTs < 2000, "stale worker failed to cancel 5.0s preserve promptly");
          assertAppExit(staleRun, (c) => c !== 0, "stale worker"); assertAppExit(succRun, 0, "successor");
          const rec = parseRecoveryRequiredEvent(staleRun.stderr);
          assert.ok(rec && rec.failure_class === "lease_lost" && readFileSync(path.join(String(rec.worktree_path), "stale.txt"), "utf8") === "stale-work\n");

          // Strict ZERO-grace sequential exclusion of all terminal mutations after LEASE_EXPIRED!
          const afterLoss = proxy.requests.slice(proxy.firstRenewRejectSeq);
          for (const m of ["turn.settle", "task.complete", "task.fail", "task.requeue", "verify.record_result"]) {
            assert.equal(afterLoss.some((r) => r.method === m), false, `post-loss ${m} forbidden`);
          }
          assert.equal(existsSync(gitLog), true, "complete git shim log must exist");
          assert.equal(readFileSync(gitLog, "utf8").includes("loopd-work/"), false, "unauthorized loopd-work ref write logged");
          assert.equal(snapshotSharedRefs(), initialSharedRefs, "shared loopd-work/* OIDs changed");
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
            assert.ok(mReqs.length >= 2 && mReqs.length <= 3, `${method}: expected 2..3 attempts (<=2 retries), got ${mReqs.length}`);
            assert.ok(mReqs[mReqs.length - 1]!.tsMs - mReqs[0]!.tsMs <= 5000, `${method}: retries exceeded 5s window`);
            assert.ok(mReqs[0]!.effectId.length > 0 && mReqs.every((r) => r.effectId === mReqs[0]!.effectId && r.paramsJson === mReqs[0]!.paramsJson), `${method}: retries must match exact normalized params`);
            const lastReq = mReqs[mReqs.length - 1]!;
            assert.equal(lastReq.deliveredOk, true, `${method}: final replay must succeed`);
            assert.equal(lastReq.deliveredReplayed, true, `${method}: final retry must be idempotent replay`);
            assert.equal(readFileSync(cntF, "utf8").trim().split("\n").filter(Boolean).length, 1);
            assert.equal(unwrapObj(await admin.callOk("task.get", { id: `t-${id}` }), "task").status, "completed");
            const b = unwrapObj(await admin.callOk("budget.status", { goal_id: `g-${id}` }), "budget");
            assert.equal(Number(b.spent_units), 10); assert.equal(Number(b.reserved_units), 0);
          } finally { await proxy.close(); }
        });
      }

      await t.test("P1-06 unrecoverable ACK-loss fails closed with bounded <=2 retries, rpc_outcome_unknown & mutation/heartbeat cessation", async () => {
        const repo = path.join(tmpDir, "repo-unrec"), art = path.join(tmpDir, "art-unrec"), pSock = path.join(tmpDir, "p-unrec.sock");
        initGitRepo(repo);
        const proxy = await startRunnerUdsProxy(pSock, sock, { dropMethodAck: "budget.spend", dropCount: 10 });
        try {
          await admin.callOk("goal.create", { id: "g-unrec", title: "Unrec", status: "active" });
          await admin.callOk("budget.configure", { goal_id: "g-unrec", limit_units: 100 });
          await admin.callOk("task.add", { id: "t-unrec", goal_id: "g-unrec", title: "Unrec" });
          const run = await spawnProc(runnerBin, bArgs(pSock, "g-unrec", "b-unrec", repo, art, "printf 'unrec-work\\n' > unrec.txt", ["--reserve-units", "10", "--lease-ttl-ms", "400"]));
          assertAppExit(run, 1, "unrecoverable ACK loss");
          const spendReqs = proxy.requests.filter((r) => r.method === "budget.spend");
          assert.ok(spendReqs.length >= 2 && spendReqs.length <= 3, `expected bounded <=2 retries (2..3 attempts), got ${spendReqs.length}`);
          assert.equal(proxy.droppedAcks, spendReqs.length, "every attempted budget.spend must commit and have its ACK dropped");
          assert.ok(spendReqs[spendReqs.length - 1]!.tsMs - spendReqs[0]!.tsMs <= 5000);
          assert.ok(spendReqs.every((r) => r.paramsJson === spendReqs[0]!.paramsJson));
          const reqCountAtExit = proxy.requests.length;
          await sleep(300);
          assert.equal(proxy.requests.length, reqCountAtExit, "mutations/heartbeats must cease after unresolved uncertainty");
          withRoDb(dbPath, (db) => {
            const rows = db.prepare("SELECT effect_id, units FROM budget_entries WHERE goal_id = 'g-unrec' AND voided = 0 ORDER BY rowid").all() as Array<{ effect_id: string; units: number }>;
            assert.deepEqual(rows.map((r) => [r.effect_id, Number(r.units)]), [[spendReqs[0]!.effectId, 10]]);
            const b = db.prepare("SELECT spent_units, reserved_units FROM budgets WHERE goal_id = 'g-unrec'").get() as { spent_units: number; reserved_units: number };
            assert.equal(Number(b.spent_units), 10); assert.equal(Number(b.reserved_units), 0);
          });
          const rec = parseRecoveryRequiredEvent(run.stderr);
          assert.ok(rec && rec.failure_class === "rpc_outcome_unknown" && readFileSync(path.join(String(rec.worktree_path), "unrec.txt"), "utf8") === "unrec-work\n");
          for (const m of ["task.complete", "task.fail", "task.requeue", "budget.release", "budget.void", "turn.settle", "verify.record_result"]) {
            assert.equal(proxy.requests.some((r) => r.method === m), false, `unrecoverable unknown must not call ${m}`);
          }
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
      // Witness active cleanup positive control: confirmed builder run actively removed its temporary worktree!
      const gitCommon = path.resolve(repoDir, git(repoDir, ["rev-parse", "--git-common-dir"]));
      const buildTurn = withRoDb(dbPath, (db) => db.prepare("SELECT id FROM turns WHERE task_id = 't-build-src' ORDER BY rowid DESC LIMIT 1").get() as { id: string });
      const buildRunKey = sha256Hex(Buffer.concat([Buffer.from("t-build-src", "utf8"), Buffer.from([0]), Buffer.from(buildTurn.id, "utf8")]));
      assert.equal(existsSync(path.join(gitCommon, "loopd", "runs", buildRunKey, "worktree")), false, "active cleanup must remove cleanly preserved worktree");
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
        assertAppExit(o4.run, 1);
        const mutHead = readFileSync(mutWit, "utf8").trim();
        assert.ok(mutHead.length >= 40 && mutHead !== validSha);
        assert.equal(o4.turnRow?.failure_class, "subject_mismatch"); assert.equal(o4.results.length, 0);
        // Active-cleanup retention witness (preserveFailed=false, ev.PreserveConfirmed=false at main.go:1315): worktree retained with cleanup_allowed=false even after 2nd startup!
        const mutTurn = withRoDb(dbPath, (db) => db.prepare("SELECT id FROM turns WHERE task_id = 't-rev-muthead' ORDER BY rowid DESC LIMIT 1").get() as { id: string });
        const mutRunDir = path.join(gitCommon, "loopd", "runs", sha256Hex(Buffer.concat([Buffer.from("t-rev-muthead", "utf8"), Buffer.from([0]), Buffer.from(mutTurn.id, "utf8")])));
        assert.equal((JSON.parse(readFileSync(path.join(mutRunDir, "state.json"), "utf8")) as { cleanup_allowed: boolean }).cleanup_allowed, false);
        assert.equal(git(path.join(mutRunDir, "worktree"), ["rev-parse", "HEAD"]), mutHead);
        assertAppExit(await spawnProc(runnerBin, bArgs(sock, goalId, "rev-muthead-2", repoDir, artDir, "true", ["--mode", "reviewer", "--role-filter", "reviewer", "--tag-filter", "muthead", "--watch-timeout-ms", "150"])), 0, "muthead 2nd startup");
        assert.equal(git(path.join(mutRunDir, "worktree"), ["rev-parse", "HEAD"]), mutHead, "active-cleanup retained worktree lost on 2nd startup");
        measuredMismatchObs = { faultKind: "subject_mismatch", taskStatus: String(o4.revTask.status), positiveResultsRecorded: o4.results.filter((r) => r.passed).length };
        assertRunnerFaultOutcome(measuredMismatchObs);
      });

      await t.test("P1-04: all 5 artifact-integrity faults fail with persisted artifact_invalid", async () => {
        const origM = readFileSync(path.join(artDir, "sha256", validDigest, "manifest.json")), origD = readFileSync(path.join(artDir, "sha256", validDigest, "diff.patch"));
        const mkBadArt = (name: string, mBuf: Buffer, dBuf?: Buffer, symTarget?: string) => {
          const dir = path.join(tmpDir, name), b = path.join(dir, "sha256", validDigest);
          mkdirSync(b, { recursive: true }); writeFileSync(path.join(b, "manifest.json"), mBuf);
          if (symTarget) symlinkSync(symTarget, path.join(b, "diff.patch")); else writeFileSync(path.join(b, "diff.patch"), dBuf!);
          return dir;
        };
        const assertArtFail = async (o: Awaited<ReturnType<typeof runRev>>) => { assertAppExit(o.run, 1); assert.equal(o.turnRow?.failure_class, "artifact_invalid"); assert.equal(o.results.length, 0); };

        const altDir = path.join(tmpDir, "art-alt"); writeValidBundle(altDir, repoDir, baseSha, altSha);
        const sAlt = path.join(tmpDir, "l-alt.flag");
        await assertArtFail(await runRev({ sfx: "artmiss", sha: validSha, uri: validArtUri, art: altDir, cmd: `touch ${JSON.stringify(sAlt)} && printf '{"passed":true}'` }));
        assert.equal(existsSync(sAlt), false);
        await assertArtFail(await runRev({ sfx: "arttamp", sha: validSha, uri: validArtUri, art: mkBadArt("art-tamp", origM, Buffer.concat([origD, Buffer.from("\n+tamper\n")])), cmd: `printf '{"passed":true}'` }));
        await assertArtFail(await runRev({ sfx: "artcorr", sha: validSha, uri: validArtUri, art: mkBadArt("art-corr", Buffer.from(origM.toString("utf8").replace('"format":1', '"format":2')), origD), cmd: `printf '{"passed":true}'` }));
        const wcDir = path.join(tmpDir, "art-wc"), wcB = writeValidBundle(wcDir, repoDir, baseSha, altSha);
        await seedTarget("t-wc", { subject_sha: validSha, artifact_refs: [wcB.uri] });
        await assertArtFail(await runRev({ sfx: "artwc", target: "t-wc", sha: validSha, uri: wcB.uri, art: wcDir, cmd: `printf '{"passed":true}'` }));
        await assertArtFail(await runRev({ sfx: "artsym", sha: validSha, uri: validArtUri, art: mkBadArt("art-sym", origM, undefined, path.join(artDir, "sha256", validDigest, "diff.patch")), cmd: `printf '{"passed":true}'` }));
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

test("DST v0.5.2 runner_faults #4: compiled loop-runner regressions R01 (C4a 1094/150) & R02 (Clean Row 7 2071/2000 delivery)", async (t) => {
  const tmpDir = shortTmpDir("ldst-v52-rf4-"), sock = path.join(tmpDir, "d.sock"), dbPath = path.join(tmpDir, "loopd.sqlite");
  const runnerBin = resolveGoBin(tmpDir, "loop-runner", path.join("cmd", "loop-runner"));
  let daemon: DaemonHandle | null = null;
  const barCmd = (r: string, g: string, body: string) => `printf 'r\\n'>${JSON.stringify(r)} && i=0; while [ ! -f ${JSON.stringify(g)} ] && [ $i -lt 400 ]; do sleep 0.02; i=$((i+1)); done; [ -f ${JSON.stringify(g)} ] && ${body}`;
  const tokCmd = (n: number) => `printf '{"total_tokens":${n}}\\n'>"$LOOPD_USAGE_FILE"`;
  const rFlags = (role: string, tag: string, ex: string[] = []) => ["--reserve-units", "10", "--role-filter", role, "--tag-filter", tag, ...ex];
  try {
    daemon = await spawnDaemon(sock, dbPath, ["--sweep-interval-ms", "0"]);
    let a = await UdsRpcClient.connect(sock);
    const chkB = async (g: string, exp: [number, number, number, number, number, boolean], l: string) => {
      const b = unwrapObj(await a.callOk("budget.status", { goal_id: g }), "budget");
      assert.deepEqual([Number(b.limit_units), Number(b.spent_units), Number(b.reserved_units), Number(b.remaining_units), Number(b.overrun_units), Boolean(b.over_budget)], exp, l);
    };
    const chkDeny = async (g: string, pfx: string, u2: number) => {
      for (const u of [0, u2]) {
        assert.equal((await a.callOk("budget.admit", { goal_id: g, units: u })).admitted, false);
        await a.callErr("budget.admit", { goal_id: g, units: u, reserve: true, effect_id: `${pfx}-${u}` }, "BUDGET_EXCEEDED");
      }
    };
    try {
      await t.test("R01: C4a-shaped concurrent 1094/150 overrun accounting, t-int admit_rejected & post-restart persistence", async () => {
        const g = "g-r01", repo = path.join(tmpDir, "r1"), art = path.join(tmpDir, "a1"), bDir = path.join(tmpDir, "b1");
        initGitRepo(repo); mkdirSync(bDir, { recursive: true });
        await a.callOk("goal.create", { id: g, title: g, status: "active" });
        await a.callOk("budget.configure", { goal_id: g, limit_units: 150 });
        await chkB(g, [150, 0, 0, 150, 0, false], "r01_cfg");
        for (const [id, tag, deps] of [["t-f1", "f1", []], ["t-f2", "f2", []], ["t-int", "int", ["t-f1", "t-f2"]]] as const) {
          await a.callOk("task.add", { id, goal_id: g, title: id, role: "builder", tags: [tag], max_attempts: 1, ...(deps.length ? { depends_on: [...deps] } : {}) });
        }
        const f1R = path.join(bDir, "1r"), f1G = path.join(bDir, "1g"), f2R = path.join(bDir, "2r"), f2G = path.join(bDir, "2g");
        const p1 = spawnProc(runnerBin, bArgs(sock, g, "b-f1", repo, art, barCmd(f1R, f1G, `printf 'f1\\n'>f1.txt && ${tokCmd(357000)}`), rFlags("builder", "f1")));
        const p2 = spawnProc(runnerBin, bArgs(sock, g, "b-f2", repo, art, barCmd(f2R, f2G, `printf 'f2\\n'>f2.txt && ${tokCmd(737000)}`), rFlags("builder", "f2")));
        await waitUntil(async () => existsSync(f1R) && existsSync(f2R), "both admitted", 8000);
        await chkB(g, [150, 0, 20, 130, 0, false], "r01_both");
        writeFileSync(f1G, "g"); assertAppExit(await p1, 0, "t-f1"); await chkB(g, [150, 357, 10, 0, 207, true], "r01_f1");
        writeFileSync(f2G, "g"); assertAppExit(await p2, 0, "t-f2"); await chkB(g, [150, 1094, 0, 0, 944, true], "r01_f2");
        for (const id of ["t-f1", "t-f2"]) assert.equal(unwrapObj(await a.callOk("task.get", { id }), "task").status, "completed");

        const intRan = path.join(bDir, "ir"), pSock = path.join(tmpDir, "p1.sock"), proxy = await startRunnerUdsProxy(pSock, sock);
        let intAdmit: ObservedRpc | undefined;
        try {
          assertAppExit(await spawnProc(runnerBin, bArgs(pSock, g, "b-int", repo, art, `touch ${JSON.stringify(intRan)}`, rFlags("builder", "int"))), 1, "t-int");
          assert.equal(existsSync(intRan), false);
          const ads = proxy.requests.filter((r) => r.method === "budget.admit");
          assert.equal(ads.length, 1); intAdmit = ads[0];
          assert.equal(intAdmit!.deliveredOk, false); assert.equal(intAdmit!.errorCode, "BUDGET_EXCEEDED");
          assert.equal(proxy.requests.some((r) => r.method === "budget.spend"), false);
        } finally { await proxy.close(); }

        await chkB(g, [150, 1094, 0, 0, 944, true], "r01_int");
        const chkDb = () => withRoDb(dbPath, (db) => {
          const b = db.prepare("SELECT limit_units,spent_units,reserved_units FROM budgets WHERE goal_id=?").get(g) as { limit_units: number; spent_units: number; reserved_units: number };
          assert.deepEqual([b.limit_units, b.spent_units, b.reserved_units], [150, 1094, 0]);
          assert.deepEqual((db.prepare("SELECT units FROM budget_entries WHERE goal_id=? AND voided=0 ORDER BY rowid").all(g) as Array<{ units: number }>).map((r) => Number(r.units)), [357, 737]);
          assert.deepEqual((db.prepare("SELECT status,units FROM budget_reservations WHERE goal_id=? ORDER BY rowid").all(g) as Array<{ status: string; units: number }>).map((r) => [r.status, Number(r.units)]), [["settled", 10], ["settled", 10]]);
          const tr = db.prepare("SELECT id,status,failure_class FROM turns WHERE task_id='t-int' ORDER BY rowid DESC LIMIT 1").get() as { id: string; status: string; failure_class: string | null };
          assert.deepEqual([tr.status, tr.failure_class], ["failed", "admit_rejected"]);
          const ap = JSON.parse(intAdmit!.paramsJson) as Record<string, unknown>;
          assert.deepEqual([ap.goal_id, ap.turn_id, ap.reserve, ap.units, "allow_overrun" in ap], [g, tr.id, true, 10, false]);
        });
        chkDb();
        const evs = ((await a.callOk("turn.ledger", { goal_id: g, kind: "budget.spent", limit: 10 })).events as Array<{ payload: Record<string, unknown> }>).map((e) => e.payload);
        assert.deepEqual(evs.map((p) => [p.units, p.allow_overrun, p.overrun_units, p.over_budget]), [[357, true, 207, true], [737, true, 944, true]]);

        a.close(); await stopDaemon(sock, daemon); daemon = await spawnDaemon(sock, dbPath, ["--sweep-interval-ms", "0"]); a = await UdsRpcClient.connect(sock);
        await chkB(g, [150, 1094, 0, 0, 944, true], "r01_rst"); chkDb(); await chkDeny(g, "r01p", 10);
      });

      await t.test("R02: Clean Row 7-shaped 2071/2000 passing formal review settles monotonically & completes delivery", async () => {
        const g = "g-r02", repoId = "local/row7", ver = "v1", repo = path.join(tmpDir, "r2"), art = path.join(tmpDir, "a2"), bDir = path.join(tmpDir, "b2");
        const baseSha = initGitRepo(repo); mkdirSync(bDir, { recursive: true });
        await a.callOk("goal.create", { id: g, title: g, status: "active" });
        await a.callOk("budget.configure", { goal_id: g, limit_units: 2000 });
        await a.callOk("task.add", { id: "t-build", goal_id: g, title: "Build", role: "builder", tags: ["b"], max_attempts: 1 });
        for (const [id, scope, tid] of [["gate-task", "task", "t-build"], ["gate-int", "integration", undefined]] as const) {
          await a.callOk("verify.register_gate", { id, goal_id: g, name: id, kind: "automated", required: true, require_independent_reviewer: true, ...(tid ? { task_id: tid } : {}), spec: { delivery: { scope, repo_id: repoId, expected_base_sha: baseSha, verifier_version: ver } } });
        }
        const delivFlags = ["--repo-id", repoId, "--verifier-version", ver];
        assertAppExit(await spawnProc(runnerBin, bArgs(sock, g, "builder-r7", repo, art, `printf 'fix\\n'>fix.txt && ${tokCmd(1958000)}`, rFlags("builder", "b", delivFlags))), 0, "r02 build");
        await chkB(g, [2000, 1958, 0, 42, 0, false], "r02_pre");

        const candLeaf = unwrapObj(await a.callOk("task.get", { id: "t-build" }), "task").candidate as Record<string, string>;
        const leafUri = `artifact://sha256/${candLeaf.artifact_digest}`, intOf = [{ task_id: "t-build", candidate_sha: candLeaf.candidate_sha }];
        const intB = writeValidBundle(art, repo, baseSha, candLeaf.candidate_sha!, repoId, intOf);
        const candInt = { repo_id: repoId, base_sha: baseSha, candidate_sha: candLeaf.candidate_sha!, artifact_digest: intB.digest, verifier_version: ver, integration_of: intOf };
        const delivReq = { expected_base_sha: baseSha, expected_subject_sha: candInt.candidate_sha, candidate: candInt };
        await a.callOk("verify.record_result", { gate_id: "gate-int", goal_id: g, passed: true, actor: "int-rev-r7", subject_sha: candInt.candidate_sha, candidate: candInt, artifact_refs: [intB.uri], evidence: { ok: true } });
        await a.callErr("verify.evaluate", { goal_id: g, ...delivReq, strict: true }, "GATE_FAILED");

        await a.callOk("task.add", { id: "t-rev", goal_id: g, title: "Rev", role: "reviewer", tags: ["r"], depends_on: ["t-build"], max_attempts: 1, payload: { gate_id: "gate-task", target_task_id: "t-build", subject_sha: candLeaf.candidate_sha, artifact_refs: [leafUri], candidate: candLeaf } });
        const rR = path.join(bDir, "rr"), rG = path.join(bDir, "rg"), pSock = path.join(tmpDir, "p2.sock"), proxy = await startRunnerUdsProxy(pSock, sock);
        try {
          const revP = spawnProc(runnerBin, bArgs(pSock, g, "reviewer-r7", repo, art, barCmd(rR, rG, `${tokCmd(113000)} && printf '{"passed":true,"summary":"ok"}'`), rFlags("reviewer", "r", ["--mode", "reviewer", "--gate-id", "gate-task", ...delivFlags])));
          await waitUntil(async () => existsSync(rR), "rev admitted", 8000);
          await chkB(g, [2000, 1958, 10, 32, 0, false], "r02_ad");
          writeFileSync(rG, "g"); assertAppExit(await revP, 0, "r02 rev");
          const sps = proxy.requests.filter((r) => r.method === "budget.spend");
          assert.equal(sps.length, 1); assert.equal(sps[0]!.deliveredOk, true);
          assert.match(sps[0]!.paramsJson, /"allow_overrun":true/); assert.match(sps[0]!.paramsJson, /"units":113\b/);
        } finally { await proxy.close(); }

        await chkB(g, [2000, 2071, 0, 0, 71, true], "r02_post");
        withRoDb(dbPath, (db) => {
          const b = db.prepare("SELECT spent_units,reserved_units FROM budgets WHERE goal_id=?").get(g) as { spent_units: number; reserved_units: number };
          assert.deepEqual([b.spent_units, b.reserved_units], [2071, 0]);
          assert.ok(b.spent_units !== 1968 && b.spent_units !== 2000 && b.spent_units !== 2081);
          assert.deepEqual((db.prepare("SELECT units FROM budget_entries WHERE goal_id=? AND voided=0 ORDER BY rowid").all(g) as Array<{ units: number }>).map((r) => Number(r.units)), [1958, 113]);
          const tr = db.prepare("SELECT status,failure_class FROM turns WHERE task_id='t-rev' ORDER BY rowid DESC LIMIT 1").get() as { status: string; failure_class: string | null };
          assert.deepEqual([tr.status, tr.failure_class], ["completed", null]);
        });
        const tRes = (await a.callOk("verify.list_results", { goal_id: g, gate_id: "gate-task" })).results as Array<Record<string, unknown>>;
        assert.equal(tRes.length, 1); assert.deepEqual([tRes[0]!.passed, tRes[0]!.subject_sha, tRes[0]!.actor, tRes[0]!.artifact_refs], [true, candLeaf.candidate_sha, "reviewer-r7", [leafUri]]);
        assert.equal(unwrapObj(await a.callOk("task.get", { id: "t-rev" }), "task").status, "completed");

        await a.callOk("turn.begin", { id: "t-r7-probe", goal_id: g, agent_id: "probe" });
        await a.callErr("budget.admit", { goal_id: g, units: 0, reserve: true, effect_id: "r7p0", turn_id: "t-r7-probe" }, "BUDGET_EXCEEDED");
        await a.callOk("turn.settle", { turn_id: "t-r7-probe", effect_id: "r7ps", status: "canceled" });

        assert.equal((await a.callOk("verify.evaluate", { goal_id: g, ...delivReq, strict: true })).passed, true);
        await a.callOk("goal.transition", { id: g, to_status: "verifying" });
        const comp = await a.callOk("goal.transition", { id: g, to_status: "completed", ...delivReq });
        assert.equal(unwrapObj(comp, "goal").status, "completed"); assert.deepEqual(comp.candidate, candInt);
        await chkB(g, [2000, 2071, 0, 0, 71, true], "r02_done"); await chkDeny(g, "r02f", 1);
      });
    } finally { a.close(); }
  } finally { await stopDaemon(sock, daemon); safeRmDir(tmpDir); }
});
