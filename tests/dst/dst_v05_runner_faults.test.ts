import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { chmodSync, existsSync, mkdirSync, readFileSync, symlinkSync, writeFileSync } from "node:fs";
import net from "node:net";
import path from "node:path";
import test from "node:test";

import { unwrapObj } from "./rng.ts";
import {
  resolveGoBin,
  safeRmDir,
  sha256Hex,
  shortTmpDir,
  spawnDaemon,
  spawnProc,
  stopDaemon,
  UdsRpcClient,
  withRoDb,
  type DaemonHandle,
  type RpcResponse,
} from "./uds_harness.ts";

function realGitBin(): string {
  return execFileSync("which", ["git"], { encoding: "utf8" }).trim();
}

function initGitRepo(repoDir: string): string {
  mkdirSync(repoDir, { recursive: true });
  execFileSync("git", ["init", "-q", "-b", "main", repoDir]);
  execFileSync("git", ["-C", repoDir, "config", "user.name", "dst-runner"]);
  execFileSync("git", ["-C", repoDir, "config", "user.email", "dst-runner@loopd.local"]);
  execFileSync("git", ["-C", repoDir, "config", "commit.gpgsign", "false"]);
  writeFileSync(path.join(repoDir, "app.txt"), "base-v1\n");
  execFileSync("git", ["-C", repoDir, "add", "app.txt"]);
  execFileSync("git", ["-C", repoDir, "commit", "-q", "-m", "initial base"]);
  return execFileSync("git", ["-C", repoDir, "rev-parse", "HEAD"], { encoding: "utf8" }).trim();
}

/**
 * Installs a narrowly scoped PATH git wrapper delegating to the real git binary
 * while injecting deterministic faults (commit failure, partial diff exit 1,
 * slow preserve, or ref-write logging).
 */
function createGitFaultShimDir(tmpDir: string): string {
  const shimDir = path.join(tmpDir, "git-shim-bin");
  mkdirSync(shimDir, { recursive: true });
  const gitReal = realGitBin();
  const shimPath = path.join(shimDir, "git");
  const script = `#!/bin/sh
REAL_GIT=${JSON.stringify(gitReal)}
SUBCMD=""
SKIP_NEXT=0
for arg in "$@"; do
  if [ "$SKIP_NEXT" = "1" ]; then SKIP_NEXT=0; continue; fi
  case "$arg" in
    -C|-c|--git-dir|--work-tree) SKIP_NEXT=1; continue ;;
    -*) continue ;;
    *) SUBCMD="$arg"; break ;;
  esac
done

if [ -n "\${FAULT_GIT_LOG:-}" ] && [ "$SUBCMD" = "update-ref" -o "$SUBCMD" = "branch" ]; then
  printf '%s\\n' "$*" >> "$FAULT_GIT_LOG"
fi

if [ "$SUBCMD" = "commit" ] && [ "\${FAULT_GIT_FAIL_COMMIT:-0}" = "1" ]; then
  echo "injected fatal: git commit failed during preservation" >&2
  exit 1
fi

if [ "$SUBCMD" = "diff" ] && [ "\${FAULT_GIT_PARTIAL_DIFF:-0}" = "1" ]; then
  printf 'diff --git a/partial.txt b/partial.txt\\n+partial-unverified-bytes\\n'
  echo "injected fatal: git diff failed mid-stream" >&2
  exit 1
fi

if [ "$SUBCMD" = "diff" ] && [ -n "\${FAULT_GIT_SLOW_DIFF_SEC:-}" ]; then
  if [ -n "\${FAULT_GIT_SLOW_MARKER:-}" ]; then
    printf 'entered\\n' > "$FAULT_GIT_SLOW_MARKER"
  fi
  sleep "$FAULT_GIT_SLOW_DIFF_SEC"
fi

if [ "$SUBCMD" = "update-ref" ] && [ "\${FAULT_GIT_COLLIDE_RECOVERY_REF:-0}" = "1" ]; then
  GIT_C=""
  PREV=""
  REF_ARG=""
  for a in "$@"; do
    if [ "$PREV" = "-C" ]; then GIT_C="$a"; fi
    case "$a" in refs/loopd/recovery/*) REF_ARG="$a" ;; esac
    PREV="$a"
  done
  if [ -n "$REF_ARG" ]; then
    if [ -n "$GIT_C" ]; then
      "$REAL_GIT" -C "$GIT_C" update-ref "$REF_ARG" "$FAULT_GIT_COLLIDE_OID"
    else
      "$REAL_GIT" update-ref "$REF_ARG" "$FAULT_GIT_COLLIDE_OID"
    fi
  fi
fi

exec "$REAL_GIT" "$@"
`;
  writeFileSync(shimPath, script, { mode: 0o755 });
  chmodSync(shimPath, 0o755);
  return shimDir;
}

interface RunnerFaultProxy {
  socketPath: string;
  observedMethods: string[];
  droppedSpendAcks: number;
  rejectedRenews: number;
  close(): Promise<void>;
}

async function startRunnerUdsProxy(
  proxySocketPath: string,
  targetSocketPath: string,
  opts: {
    dropFirstSpendAck?: boolean;
    failRenewWhenMarkerExists?: string;
  },
): Promise<RunnerFaultProxy> {
  const observedMethods: string[] = [];
  let droppedSpendAcks = 0;
  let rejectedRenews = 0;
  let spendDroppedOnce = false;
  const sockets = new Set<net.Socket>();

  const server = net.createServer((clientSock) => {
    sockets.add(clientSock);
    const upstream = net.createConnection(targetSocketPath);
    sockets.add(upstream);
    const pendingSpendIds = new Set<string>();
    let cBuf = "";
    let uBuf = "";

    const cleanup = (): void => {
      sockets.delete(clientSock);
      sockets.delete(upstream);
      clientSock.destroy();
      upstream.destroy();
    };

    clientSock.setEncoding("utf8");
    upstream.setEncoding("utf8");

    clientSock.on("data", (chunk: string) => {
      cBuf += chunk;
      for (let nl = cBuf.indexOf("\n"); nl !== -1; nl = cBuf.indexOf("\n")) {
        const line = cBuf.slice(0, nl).trim();
        cBuf = cBuf.slice(nl + 1);
        if (!line) continue;
        let req: { id?: string; method?: string; params?: Record<string, unknown> };
        try {
          req = JSON.parse(line) as { id?: string; method?: string; params?: Record<string, unknown> };
        } catch {
          upstream.write(`${line}\n`);
          continue;
        }
        const method = String(req.method ?? "");
        observedMethods.push(method);

        // Inject LEASE_EXPIRED on lease.renew once preservation marker appears.
        if (method === "lease.renew" && opts.failRenewWhenMarkerExists && existsSync(opts.failRenewWhenMarkerExists)) {
          rejectedRenews += 1;
          clientSock.write(
            `${JSON.stringify({
              id: req.id ?? null,
              ok: false,
              error: { code: "LEASE_EXPIRED", message: "injected lease loss during preservation", details: { reason: "LEASE_NOT_CURRENT" } },
            })}\n`,
          );
          continue;
        }

        if (method === "budget.spend" && opts.dropFirstSpendAck && !spendDroppedOnce && typeof req.id === "string") {
          spendDroppedOnce = true;
          pendingSpendIds.add(req.id);
        }
        upstream.write(`${line}\n`);
      }
    });

    upstream.on("data", (chunk: string) => {
      uBuf += chunk;
      for (let nl = uBuf.indexOf("\n"); nl !== -1; nl = uBuf.indexOf("\n")) {
        const line = uBuf.slice(0, nl).trim();
        uBuf = uBuf.slice(nl + 1);
        if (!line) continue;
        let resp: RpcResponse;
        try {
          resp = JSON.parse(line) as RpcResponse;
        } catch {
          clientSock.write(`${line}\n`);
          continue;
        }
        if (typeof resp.id === "string" && pendingSpendIds.has(resp.id) && resp.ok === true) {
          pendingSpendIds.delete(resp.id);
          droppedSpendAcks += 1;
          cleanup();
          return;
        }
        clientSock.write(`${line}\n`);
      }
    });

    clientSock.on("error", cleanup);
    upstream.on("error", cleanup);
    clientSock.on("close", () => upstream.destroy());
    upstream.on("close", () => clientSock.destroy());
  });

  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(proxySocketPath, () => resolve());
  });

  return {
    socketPath: proxySocketPath,
    observedMethods,
    get droppedSpendAcks() {
      return droppedSpendAcks;
    },
    get rejectedRenews() {
      return rejectedRenews;
    },
    close(): Promise<void> {
      for (const s of sockets) s.destroy();
      sockets.clear();
      return new Promise((resolve) => server.close(() => resolve()));
    },
  };
}

function parseRecoveryRequiredEvent(stderr: string): Record<string, unknown> | null {
  for (const line of stderr.split(/\r?\n/)) {
    const trimmed = line.trim();
    if (!trimmed.startsWith("{")) continue;
    try {
      const parsed = JSON.parse(trimmed) as Record<string, unknown>;
      if (parsed.event === "recovery_required") return parsed;
    } catch {
      // ignore non-JSON log lines
    }
  }
  return null;
}

interface RunnerFaultObservation {
  faultKind: "preserve_failed" | "subject_mismatch";
  taskStatus: string;
  positiveResultsRecorded: number;
  worktreeRetained?: boolean;
}

/** Pure runner-fault assertion routine verified by positive & negative controls (Sec 6.7). */
function assertRunnerFaultOutcome(obs: RunnerFaultObservation): void {
  if (obs.faultKind === "preserve_failed") {
    assert.notEqual(obs.taskStatus, "completed", "preserve failure must never mark task completed");
    assert.equal(obs.worktreeRetained, true, "preserve failure must retain recoverable worktree");
  } else {
    assert.equal(obs.positiveResultsRecorded, 0, "subject mismatch must never record positive verification result");
  }
}

test("DST v0.5 runner_faults #1: P0-01 preserve failures (commit fail, read-only artifact dir, partial diff) retain worktree across restarts & never complete", async (t) => {
  const tmpDir = shortTmpDir("ldst-v5-rf1-");
  const sock = path.join(tmpDir, "d.sock");
  const dbPath = path.join(tmpDir, "loopd.sqlite");
  const runnerBin = resolveGoBin(tmpDir, "loop-runner", path.join("cmd", "loop-runner"));
  const shimDir = createGitFaultShimDir(tmpDir);
  let daemon: DaemonHandle | null = null;

  try {
    daemon = await spawnDaemon(sock, dbPath, ["--sweep-interval-ms", "0"]);
    const admin = await UdsRpcClient.connect(sock);

    try {
      // P1-08: --workers > 1 with --no-worktree and no --allow-shared-workdir MUST fail before leasing!
      await t.test("P1-08: refuse --workers > 1 on shared workdir without --allow-shared-workdir", async () => {
        const res = await spawnProc(runnerBin, [
          "--socket", sock, "--goal", "g-nonexistent", "--workers", "2", "--no-worktree", "--once",
          "--adapter", "cmd", "--cmd-template", "true",
        ]);
        assert.notEqual(res.code, 0, "expected non-zero exit refusing multi-worker shared workdir");
      });

      // P0-01A: git commit fails during preservation -> worktree + edit retained AFTER exit AND AFTER second runner startup!
      await t.test("P0-01A: git commit failure retains worktree & unpreserved file even after second runner startup", async () => {
        const repoDir = path.join(tmpDir, "repo-p0a");
        const artDir = path.join(tmpDir, "art-p0a");
        initGitRepo(repoDir);
        await admin.callOk("goal.create", { id: "g-p0a", title: "P0-01A commit fail", status: "active" });
        await admin.callOk("task.add", { id: "t-p0a", goal_id: "g-p0a", title: "Preserve fail", max_attempts: 2 });

        const run1 = await spawnProc(
          runnerBin,
          [
            "--socket", sock, "--goal", "g-p0a", "--owner", "b-p0a", "--once",
            "--repo", repoDir, "--artifact-dir", artDir,
            "--adapter", "cmd", "--cmd-template", "printf 'precious-uncommitted-work\\n' > precious.txt",
          ],
          { env: { ...process.env, PATH: `${shimDir}:${process.env.PATH ?? ""}`, FAULT_GIT_FAIL_COMMIT: "1" } },
        );
        assert.notEqual(run1.code, 0, `runner must exit non-zero on preserve failure; stderr=${run1.stderr}`);

        const recEvent = parseRecoveryRequiredEvent(run1.stderr);
        assert.ok(recEvent, `expected recovery_required stderr JSON, got:\n${run1.stderr}`);
        assert.equal(recEvent.failure_class, "preserve_failed");
        const wtPath = String(recEvent.worktree_path ?? "");
        assert.ok(wtPath.length > 0 && existsSync(wtPath), `retained worktree missing at ${wtPath}`);
        assert.equal(readFileSync(path.join(wtPath, "precious.txt"), "utf8").trim(), "precious-uncommitted-work");

        // Task MUST be failed (NOT completed!), and turn persisted worktree_path + preserve_failed.
        const taskRow = unwrapObj(await admin.callOk("task.get", { id: "t-p0a" }), "task");
        assert.equal(taskRow.status, "failed");
        assertRunnerFaultOutcome({ faultKind: "preserve_failed", taskStatus: String(taskRow.status), positiveResultsRecorded: 0, worktreeRetained: true });
        withRoDb(dbPath, (db) => {
          const tr = db.prepare("SELECT status, failure_class, worktree_path FROM turns WHERE task_id = ? ORDER BY rowid DESC LIMIT 1").get("t-p0a") as {
            status: string; failure_class: string; worktree_path: string | null;
          };
          assert.equal(tr.status, "failed");
          assert.equal(tr.failure_class, "preserve_failed");
          assert.equal(tr.worktree_path, wtPath);
        });

        // Second runner startup on same repo MUST NOT reap the unpreserved worktree (cleanup_allowed=false)!
        const run2 = await spawnProc(runnerBin, [
          "--socket", sock, "--goal", "g-p0a", "--owner", "b-p0a-restart", "--once",
          "--repo", repoDir, "--artifact-dir", artDir, "--watch-timeout-ms", "150",
          "--adapter", "cmd", "--cmd-template", "true",
        ]);
        assert.equal(run2.code, 0, `second runner startup failed: ${run2.stderr}`);
        assert.ok(existsSync(path.join(wtPath, "precious.txt")), "second runner startup must NOT delete retained unpreserved worktree");
      });

      // P0-01B: artifact write failure (read-only artifact dir) retains worktree & fails task.
      await t.test("P0-01B: read-only artifact dir fails preservation and retains worktree", async () => {
        const repoDir = path.join(tmpDir, "repo-p0b");
        const artDir = path.join(tmpDir, "art-p0b-ro");
        initGitRepo(repoDir);
        mkdirSync(artDir, { recursive: true });
        chmodSync(artDir, 0o555);
        await admin.callOk("goal.create", { id: "g-p0b", title: "P0-01B artifact write fail", status: "active" });
        await admin.callOk("task.add", { id: "t-p0b", goal_id: "g-p0b", title: "RO artifact dir", max_attempts: 2 });

        try {
          const run = await spawnProc(runnerBin, [
            "--socket", sock, "--goal", "g-p0b", "--owner", "b-p0b", "--once",
            "--repo", repoDir, "--artifact-dir", artDir,
            "--adapter", "cmd", "--cmd-template", "printf 'ro-work\\n' > ro_work.txt",
          ]);
          assert.notEqual(run.code, 0);
          const rec = parseRecoveryRequiredEvent(run.stderr);
          assert.ok(rec && existsSync(path.join(String(rec.worktree_path), "ro_work.txt")));
          assert.equal(unwrapObj(await admin.callOk("task.get", { id: "t-p0b" }), "task").status, "failed");
        } finally {
          chmodSync(artDir, 0o755);
        }
      });

      // P0-01C: git diff emits partial bytes then exits 1 -> reject partial artifact, retain worktree, fail task!
      await t.test("P0-01C: partial git diff failure rejects partial artifact and retains worktree", async () => {
        const repoDir = path.join(tmpDir, "repo-p0c");
        const artDir = path.join(tmpDir, "art-p0c");
        initGitRepo(repoDir);
        await admin.callOk("goal.create", { id: "g-p0c", title: "P0-01C partial diff fail", status: "active" });
        await admin.callOk("task.add", { id: "t-p0c", goal_id: "g-p0c", title: "Partial diff", max_attempts: 2 });

        const run = await spawnProc(
          runnerBin,
          [
            "--socket", sock, "--goal", "g-p0c", "--owner", "b-p0c", "--once",
            "--repo", repoDir, "--artifact-dir", artDir,
            "--adapter", "cmd", "--cmd-template", "printf 'partial-work\\n' > partial_work.txt",
          ],
          { env: { ...process.env, PATH: `${shimDir}:${process.env.PATH ?? ""}`, FAULT_GIT_PARTIAL_DIFF: "1" } },
        );
        assert.notEqual(run.code, 0);
        const rec = parseRecoveryRequiredEvent(run.stderr);
        assert.ok(rec && existsSync(path.join(String(rec.worktree_path), "partial_work.txt")));
        assert.equal(unwrapObj(await admin.callOk("task.get", { id: "t-p0c" }), "task").status, "failed");
      });

      // P0-01D: recovery-ref CAS collision leaves existing ref pointing to baseSha and fails preservation cleanly!
      await t.test("P0-01D: recovery-ref CAS collision keeps existing ref unchanged and retains worktree", async () => {
        const repoDir = path.join(tmpDir, "repo-p0d");
        const artDir = path.join(tmpDir, "art-p0d");
        const baseSha = initGitRepo(repoDir);
        await admin.callOk("goal.create", { id: "g-p0d", title: "P0-01D recovery-ref CAS collision", status: "active" });
        await admin.callOk("task.add", { id: "t-p0d", goal_id: "g-p0d", title: "CAS collision", max_attempts: 2 });

        const run = await spawnProc(
          runnerBin,
          [
            "--socket", sock, "--goal", "g-p0d", "--owner", "b-p0d", "--once",
            "--repo", repoDir, "--artifact-dir", artDir,
            "--adapter", "cmd", "--cmd-template", "printf 'cas-work\\n' > cas_work.txt",
          ],
          {
            env: {
              ...process.env,
              PATH: `${shimDir}:${process.env.PATH ?? ""}`,
              FAULT_GIT_COLLIDE_RECOVERY_REF: "1",
              FAULT_GIT_COLLIDE_OID: baseSha,
            },
          },
        );
        assert.notEqual(run.code, 0, "runner must fail on recovery-ref CAS collision");
        const rec = parseRecoveryRequiredEvent(run.stderr);
        assert.ok(rec && existsSync(path.join(String(rec.worktree_path), "cas_work.txt")));
        const refs = execFileSync("git", ["-C", repoDir, "for-each-ref", "--format=%(objectname)", "refs/loopd/recovery/"], { encoding: "utf8" })
          .trim()
          .split("\n")
          .filter(Boolean);
        assert.deepEqual(refs, [baseSha], "pre-existing conflicting recovery ref must remain untouched at baseSha");
        assert.equal(unwrapObj(await admin.callOk("task.get", { id: "t-p0d" }), "task").status, "failed");
      });
    } finally {
      admin.close();
    }
  } finally {
    await stopDaemon(sock, daemon);
    safeRmDir(tmpDir);
  }
});

test("DST v0.5 runner_faults #2: P1-02 heartbeat across slow preserve, lease loss protects shared branches, and P1-06 ACK-loss reconciliation", async (t) => {
  const tmpDir = shortTmpDir("ldst-v5-rf2-");
  const sock = path.join(tmpDir, "d.sock");
  const dbPath = path.join(tmpDir, "loopd.sqlite");
  const runnerBin = resolveGoBin(tmpDir, "loop-runner", path.join("cmd", "loop-runner"));
  const shimDir = createGitFaultShimDir(tmpDir);
  let daemon: DaemonHandle | null = null;

  try {
    daemon = await spawnDaemon(sock, dbPath, ["--sweep-interval-ms", "0"]);
    const admin = await UdsRpcClient.connect(sock);

    try {
      // Positive control: preservation takes > lease TTL -> heartbeat renews through preservation & completes cleanly!
      await t.test("P1-02 positive: heartbeat stays alive when preservation exceeds lease TTL", async () => {
        const repoDir = path.join(tmpDir, "repo-hb-ok");
        const artDir = path.join(tmpDir, "art-hb-ok");
        initGitRepo(repoDir);
        await admin.callOk("goal.create", { id: "g-hb-ok", title: "Slow preserve heartbeat", status: "active" });
        await admin.callOk("task.add", { id: "t-hb-ok", goal_id: "g-hb-ok", title: "Slow preserve" });

        const run = await spawnProc(
          runnerBin,
          [
            "--socket", sock, "--goal", "g-hb-ok", "--owner", "b-hb-ok", "--once",
            "--lease-ttl-ms", "600", "--repo", repoDir, "--artifact-dir", artDir,
            "--adapter", "cmd", "--cmd-template", "printf 'hb-ok\\n' > hb_ok.txt",
          ],
          { env: { ...process.env, PATH: `${shimDir}:${process.env.PATH ?? ""}`, FAULT_GIT_SLOW_DIFF_SEC: "1.0" } },
        );
        assert.equal(run.code, 0, `slow preserve should succeed with active heartbeat; stderr=${run.stderr}`);
        assert.equal(unwrapObj(await admin.callOk("task.get", { id: "t-hb-ok" }), "task").status, "completed");
      });

      // Fault: lease lost during slow preservation -> shared loopd-work/* branch UNTOUCHED (no transient or final write), worktree retained, no task.complete!
      await t.test("P1-02 fault: lease loss during preservation cancels preserve, protects shared branch, retains worktree", async () => {
        const repoDir = path.join(tmpDir, "repo-hb-loss");
        const artDir = path.join(tmpDir, "art-hb-loss");
        const baseSha = initGitRepo(repoDir);
        execFileSync("git", ["-C", repoDir, "branch", "loopd-work/t-hb-loss-a1", baseSha]);
        const markerFile = path.join(tmpDir, "preserve-entered.flag");
        const gitLogFile = path.join(tmpDir, "git-ref-writes.log");
        const proxySock = path.join(tmpDir, "p-loss.sock");
        const proxy = await startRunnerUdsProxy(proxySock, sock, { failRenewWhenMarkerExists: markerFile });

        try {
          await admin.callOk("goal.create", { id: "g-hb-loss", title: "Lease loss preserve", status: "active" });
          await admin.callOk("task.add", { id: "t-hb-loss", goal_id: "g-hb-loss", title: "Lease loss" });

          const run = await spawnProc(
            runnerBin,
            [
              "--socket", proxySock, "--goal", "g-hb-loss", "--owner", "b-hb-loss", "--once",
              "--lease-ttl-ms", "500", "--repo", repoDir, "--artifact-dir", artDir,
              "--adapter", "cmd", "--cmd-template", "printf 'lost-lease-work\\n' > lost_lease.txt",
            ],
            {
              env: {
                ...process.env,
                PATH: `${shimDir}:${process.env.PATH ?? ""}`,
                FAULT_GIT_SLOW_DIFF_SEC: "1.2",
                FAULT_GIT_SLOW_MARKER: markerFile,
                FAULT_GIT_LOG: gitLogFile,
              },
            },
          );
          assert.notEqual(run.code, 0, "runner must exit non-zero on lease loss during preservation");
          assert.ok(proxy.rejectedRenews >= 1, "fault proxy must prove lease.renew failed during preservation");

          // Shared branch loopd-work/* MUST remain at exact baseSha with ZERO update attempts logged!
          const finalSharedSha = execFileSync("git", ["-C", repoDir, "rev-parse", "refs/heads/loopd-work/t-hb-loss-a1"], { encoding: "utf8" }).trim();
          assert.equal(finalSharedSha, baseSha, "shared loopd-work/* branch was mutated after lease loss!");
          if (existsSync(gitLogFile)) {
            const logText = readFileSync(gitLogFile, "utf8");
            assert.equal(logText.includes("loopd-work/"), false, `unauthorized ref-write attempt to loopd-work/*:\n${logText}`);
          }
          assert.equal(proxy.observedMethods.includes("task.complete"), false, "lost-lease worker must never invoke task.complete");
          assert.notEqual(unwrapObj(await admin.callOk("task.get", { id: "t-hb-loss" }), "task").status, "completed");
        } finally {
          await proxy.close();
        }
      });

      // P1-06: budget.spend commit-then-ACK-loss -> runner reconciles via exact v05 effect_id with ZERO duplicate child runs or double debits!
      await t.test("P1-06: spend ACK-loss reconciles with exact effect_id, 1 child launch, 0 double debits", async () => {
        const repoDir = path.join(tmpDir, "repo-ack-rec");
        const artDir = path.join(tmpDir, "art-ack-rec");
        const countFile = path.join(tmpDir, "child-runs.txt");
        initGitRepo(repoDir);
        const proxySock = path.join(tmpDir, "p-spend.sock");
        const proxy = await startRunnerUdsProxy(proxySock, sock, { dropFirstSpendAck: true });

        try {
          await admin.callOk("goal.create", { id: "g-ack-rec", title: "Runner spend ACK loss", status: "active" });
          await admin.callOk("budget.configure", { goal_id: "g-ack-rec", limit_units: 100 });
          await admin.callOk("task.add", { id: "t-ack-rec", goal_id: "g-ack-rec", title: "Reconcile spend" });

          const run = await spawnProc(runnerBin, [
            "--socket", proxySock, "--goal", "g-ack-rec", "--owner", "b-ack-rec", "--once",
            "--reserve-units", "10", "--repo", repoDir, "--artifact-dir", artDir,
            "--adapter", "cmd", "--cmd-template", `printf 'x\\n' >> ${JSON.stringify(countFile)} && printf 'ok\\n' > ack_work.txt`,
          ]);
          assert.equal(run.code, 0, `runner should reconcile spend ACK loss cleanly; stderr=${run.stderr}`);
          assert.equal(proxy.droppedSpendAcks, 1, "proxy must prove first spend ACK was dropped after commit");
          const launches = readFileSync(countFile, "utf8").trim().split("\n").filter(Boolean).length;
          assert.equal(launches, 1, `expected exactly 1 child launch (no relaunch during reconciliation), got ${launches}`);
          assert.equal(unwrapObj(await admin.callOk("task.get", { id: "t-ack-rec" }), "task").status, "completed");
          assert.equal(Number(unwrapObj(await admin.callOk("budget.status", { goal_id: "g-ack-rec" }), "budget").spent_units), 10);
        } finally {
          await proxy.close();
        }
      });
    } finally {
      admin.close();
    }
  } finally {
    await stopDaemon(sock, daemon);
    safeRmDir(tmpDir);
  }
});

test("DST v0.5 runner_faults #3: P1-03 missing/mutated SubjectSHA, P1-04 artifact tampering/symlink, P1-05 strict verdicts & negative controls", async (t) => {
  const tmpDir = shortTmpDir("ldst-v5-rf3-");
  const sock = path.join(tmpDir, "d.sock");
  const dbPath = path.join(tmpDir, "loopd.sqlite");
  const repoDir = path.join(tmpDir, "repo-rev");
  const artDir = path.join(tmpDir, "art-rev");
  const runnerBin = resolveGoBin(tmpDir, "loop-runner", path.join("cmd", "loop-runner"));
  let daemon: DaemonHandle | null = null;

  try {
    initGitRepo(repoDir);
    daemon = await spawnDaemon(sock, dbPath, ["--sweep-interval-ms", "0"]);
    const admin = await UdsRpcClient.connect(sock);

    try {
      // Seed one real builder artifact bundle via the real Go runner so we have a valid canonical v0.5 bundle!
      const goalId = "g-rev";
      await admin.callOk("goal.create", { id: goalId, title: "Reviewer fault matrix", status: "active" });
      await admin.callOk("task.add", { id: "t-build-src", goal_id: goalId, title: "Produce canonical artifact", role: "builder" });
      const buildRun = await spawnProc(runnerBin, [
        "--socket", sock, "--goal", goalId, "--owner", "builder-src", "--once", "--role-filter", "builder",
        "--repo", repoDir, "--artifact-dir", artDir,
        "--adapter", "cmd", "--cmd-template", "printf 'feature-v2\\n' > feature.txt",
      ]);
      assert.equal(buildRun.code, 0, `seed builder failed: ${buildRun.stderr}`);

      const compEvs = (await admin.callOk("turn.ledger", { goal_id: goalId, kind: "task.completed", limit: 20 })).events as Array<{
        payload?: { task_id?: string; result?: { subject_sha?: string; artifact_refs?: string[] } };
      }>;
      const compRes = compEvs.find((e) => e.payload?.task_id === "t-build-src")?.payload?.result;
      const validSha = String(compRes?.subject_sha ?? "");
      const validArtUri = String(compRes?.artifact_refs?.[0] ?? "");
      const digestMatch = /^artifact:\/\/sha256\/([0-9a-f]{64})$/.exec(validArtUri);
      assert.ok(digestMatch && validSha.length >= 40, `missing valid builder bundle: ${JSON.stringify(compRes)}`);
      const validDigest = digestMatch[1]!;

      const runReviewCase = async (opts: {
        suffix: string;
        subjectSha: string;
        artUri: string;
        cmdTemplate: string;
        targetArtDir?: string;
        targetTaskId?: string;
      }) => {
        const gateId = `gate-${opts.suffix}`;
        const revTaskId = `t-rev-${opts.suffix}`;
        const targetId = opts.targetTaskId ?? "t-build-src";
        await admin.callOk("verify.register_gate", {
          id: gateId,
          goal_id: goalId,
          task_id: targetId,
          name: gateId,
          kind: "automated",
          required: false,
          require_independent_reviewer: true,
        });
        await admin.callOk("task.add", {
          id: revTaskId,
          goal_id: goalId,
          title: `Review ${opts.suffix}`,
          role: "reviewer",
          tags: [opts.suffix],
          max_attempts: 1,
          payload: {
            gate_id: gateId,
            target_task_id: targetId,
            subject_sha: opts.subjectSha,
            artifact_refs: opts.artUri ? [opts.artUri] : [],
          },
        });
        const run = await spawnProc(runnerBin, [
          "--socket", sock, "--goal", goalId, "--owner", `rev-${opts.suffix}`, "--once",
          "--mode", "reviewer", "--gate-id", gateId, "--role-filter", "reviewer", "--tag-filter", opts.suffix,
          "--repo", repoDir, "--artifact-dir", opts.targetArtDir ?? artDir,
          "--adapter", "cmd", "--cmd-template", opts.cmdTemplate,
        ]);
        const results = (await admin.callOk("verify.list_results", { goal_id: goalId, gate_id: gateId })).results as Array<{
          passed: boolean;
          subject_sha?: string;
        }>;
        const revTask = unwrapObj(await admin.callOk("task.get", { id: revTaskId }), "task");
        return { run, results, revTask };
      };

      // 1. P1-03: Unresolvable SubjectSHA -> zero reviewer command launches, zero positive results!
      await t.test("P1-03A: unresolvable SubjectSHA never falls back to HEAD and never launches reviewer", async () => {
        const launchSentinel = path.join(tmpDir, "unresolvable-launched.flag");
        const bogusTaskId = "t-build-missing-sha";
        await admin.callOk("task.add", { id: bogusTaskId, goal_id: goalId, title: "Bogus SHA target" });
        await admin.callOk("task.claim", { id: bogusTaskId, owner: "builder-bogus" });
        await admin.callOk("task.complete", {
          id: bogusTaskId,
          owner: "builder-bogus",
          result: { subject_sha: "deadbeef".repeat(5), artifact_refs: [validArtUri] },
        });
        const out = await runReviewCase({
          suffix: "unres",
          targetTaskId: bogusTaskId,
          subjectSha: "deadbeef".repeat(5),
          artUri: validArtUri,
          cmdTemplate: `touch ${JSON.stringify(launchSentinel)} && printf '{"passed":true}'`,
        });
        assert.equal(existsSync(launchSentinel), false, "reviewer command must NEVER launch when SubjectSHA is unresolvable");
        assert.equal(out.results.filter((r) => r.passed).length, 0);
      });

      // 2. P1-03B: Reviewer mutates HEAD during review -> subject_mismatch, zero positive results!
      await t.test("P1-03B: reviewer mutating HEAD during review fails subject_mismatch with zero positive results", async () => {
        const out = await runReviewCase({
          suffix: "muthead",
          subjectSha: validSha,
          artUri: validArtUri,
          cmdTemplate: `git commit --allow-empty -q -m "tamper head" && printf '{"passed":true,"summary":"tampered"}'`,
        });
        assert.notEqual(out.run.code, 0);
        assert.equal(out.results.filter((r) => r.passed).length, 0);
        assertRunnerFaultOutcome({ faultKind: "subject_mismatch", taskStatus: String(out.revTask.status), positiveResultsRecorded: 0 });
      });

      // 3. P1-04A & P1-04B: Missing bundle, tampered diff.patch, and symlink substitution -> artifact_invalid, zero positive results!
      await t.test("P1-04: missing bundle, tampered diff.patch, and symlink substitution fail artifact_invalid", async () => {
        const missingDir = path.join(tmpDir, "art-missing");
        mkdirSync(path.join(missingDir, "sha256", "9".repeat(64)), { recursive: true });
        writeFileSync(path.join(missingDir, "sha256", "9".repeat(64), "manifest.json"), "{}\n");
        const outMissing = await runReviewCase({
          suffix: "artmiss",
          subjectSha: validSha,
          artUri: validArtUri,
          targetArtDir: missingDir,
          cmdTemplate: `printf '{"passed":true}'`,
        });
        assert.equal(outMissing.results.filter((r) => r.passed).length, 0);

        // Tampered diff.patch in copied artifact dir.
        const tamperDir = path.join(tmpDir, "art-tamper");
        const tBundle = path.join(tamperDir, "sha256", validDigest);
        mkdirSync(tBundle, { recursive: true });
        writeFileSync(path.join(tBundle, "manifest.json"), readFileSync(path.join(artDir, "sha256", validDigest, "manifest.json")));
        writeFileSync(path.join(tBundle, "diff.patch"), Buffer.concat([readFileSync(path.join(artDir, "sha256", validDigest, "diff.patch")), Buffer.from("\n+tamper\n")]));
        const outTamper = await runReviewCase({
          suffix: "arttamp",
          subjectSha: validSha,
          artUri: validArtUri,
          targetArtDir: tamperDir,
          cmdTemplate: `printf '{"passed":true}'`,
        });
        assert.equal(outTamper.results.filter((r) => r.passed).length, 0);

        // Symlink substitution for diff.patch.
        const symDir = path.join(tmpDir, "art-symlink");
        const sBundle = path.join(symDir, "sha256", validDigest);
        mkdirSync(sBundle, { recursive: true });
        writeFileSync(path.join(sBundle, "manifest.json"), readFileSync(path.join(artDir, "sha256", validDigest, "manifest.json")));
        symlinkSync(path.join(artDir, "sha256", validDigest, "diff.patch"), path.join(sBundle, "diff.patch"));
        const outSym = await runReviewCase({
          suffix: "artsym",
          subjectSha: validSha,
          artUri: validArtUri,
          targetArtDir: symDir,
          cmdTemplate: `printf '{"passed":true}'`,
        });
        assert.equal(outSym.results.filter((r) => r.passed).length, 0);
      });

      // 4. P1-05: Strict formal verdicts (empty exit 0, prose/fence, duplicate keys, nonzero+passed:true, valid false, valid true).
      await t.test("P1-05: reject empty/malformed/duplicate-key/nonzero verdicts; accept valid false & valid true", async () => {
        for (const [suffix, cmd] of [
          ["empty", "true"],
          ["prose", `printf 'LGTM {"passed":true}\\n'`],
          ["dupkey", `printf '{"passed":false,"passed":true}'`],
          ["nonbool", `printf '{"passed":"true"}'`],
          ["nonzero", `printf '{"passed":true}' && exit 1`],
        ] as const) {
          const out = await runReviewCase({ suffix, subjectSha: validSha, artUri: validArtUri, cmdTemplate: cmd });
          assert.equal(out.results.filter((r) => r.passed).length, 0, `${suffix} must NEVER record passed=true`);
        }

        // Valid negative verdict -> records exactly 1 passed=false result, review task fails!
        const outFalse = await runReviewCase({
          suffix: "validfalse",
          subjectSha: validSha,
          artUri: validArtUri,
          cmdTemplate: `printf '{"passed":false,"summary":"missing guard"}'`,
        });
        assert.equal(outFalse.results.length, 1);
        assert.equal(outFalse.results[0]!.passed, false);
        assert.notEqual(outFalse.revTask.status, "completed");

        // Positive control: valid positive verdict -> records exactly 1 passed=true result bound to validSha and completes!
        const outTrue = await runReviewCase({
          suffix: "validtrue",
          subjectSha: validSha,
          artUri: validArtUri,
          cmdTemplate: `printf '{"passed":true,"summary":"verified"}'`,
        });
        assert.equal(outTrue.run.code, 0, `valid positive review failed: ${outTrue.run.stderr}`);
        assert.equal(outTrue.results.length, 1);
        assert.equal(outTrue.results[0]!.passed, true);
        assert.equal(outTrue.results[0]!.subject_sha, validSha);
        assert.equal(outTrue.revTask.status, "completed");
      });

      // 5. Negative controls (Sec 6.7): forged observations MUST fail assertRunnerFaultOutcome!
      await t.test("Negative controls: fault checker rejects forged completion after preserve_failed and positive verdict after subject_mismatch", async () => {
        assert.throws(
          () => assertRunnerFaultOutcome({ faultKind: "preserve_failed", taskStatus: "completed", positiveResultsRecorded: 0, worktreeRetained: true }),
          /never mark task completed/,
        );
        assert.throws(
          () => assertRunnerFaultOutcome({ faultKind: "subject_mismatch", taskStatus: "failed", positiveResultsRecorded: 1 }),
          /never record positive verification result/,
        );
      });
    } finally {
      admin.close();
    }
  } finally {
    await stopDaemon(sock, daemon);
    safeRmDir(tmpDir);
  }
});
