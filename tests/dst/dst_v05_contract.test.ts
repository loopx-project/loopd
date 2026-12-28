import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { existsSync, mkdirSync, writeFileSync } from "node:fs";
import net from "node:net";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import { unwrapObj } from "./rng.ts";
import {
  safeRmDir,
  sha256Hex,
  shortTmpDir,
  sleep,
  spawnDaemon,
  spawnProc,
  stopDaemon,
  UdsRpcClient,
  withRoDb,
  type DaemonHandle,
} from "./uds_harness.ts";

const DAEMON_ENTRY = fileURLToPath(new URL("../../loopd/dist/server/daemon.js", import.meta.url));
const ADMIN_TOKEN = "a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90";

function git(repo: string, args: string[]): string {
  return execFileSync("git", ["-C", repo, ...args], { encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] }).trim();
}

function makeArtifactDigest(label: string): string {
  return sha256Hex(`canonical-manifest:${label}\n`);
}

interface DeliveryProofObservation {
  branchAResult: { scope: "task"; passed: boolean };
  branchCResult: { scope: "task"; passed: boolean };
  integrationResult: { scope: "integration"; candidate_sha: string; passed: boolean } | null;
  expectedIntegratedSha: string;
}

/**
 * Pure delivery proof checker (Gate 0 Sec 6.6 negative control):
 * Branch results V(B+A)=1 and V(B+C)=1 NEVER satisfy V(B+A+C).
 */
function assertIntegratedDeliveryProof(obs: DeliveryProofObservation): void {
  assert.equal(obs.branchAResult.scope, "task");
  assert.equal(obs.branchCResult.scope, "task");
  assert.ok(obs.integrationResult !== null, "missing required integration gate result");
  assert.equal(obs.integrationResult.scope, "integration", "branch gate result cannot substitute for integration gate");
  assert.equal(obs.integrationResult.candidate_sha, obs.expectedIntegratedSha, "integration result bound to wrong candidate SHA");
  assert.equal(obs.integrationResult.passed, true, "integration gate result did not pass");
}

test("DST v0.5 contract #1: ABA fencing, all 5 kernel P1s, unknown-outcome accounting, P2-01/02/03/04, and half-open UDS", async (t) => {
  const tmpDir = shortTmpDir("ldst-v5-c1-");
  const sock = path.join(tmpDir, "d.sock");
  const dbPath = path.join(tmpDir, "loopd.sqlite");
  let daemon: DaemonHandle | null = null;

  try {
    daemon = await spawnDaemon(sock, dbPath, ["--sweep-interval-ms", "0"]);
    const c = await UdsRpcClient.connect(sock);

    try {
      await t.test("health reports schema_version 5, auth_mode trusted_local, synchronous NORMAL", async () => {
        const h = await c.callOk("system.health");
        assert.equal(Number(h.schema_version), 5);
        assert.equal(h.auth_mode, "trusted_local");
        assert.equal(h.synchronous, "NORMAL");
        const st = await c.callOk("system.stats");
        assert.equal(st.synchronous, "NORMAL");
        assert.equal(typeof st.sweep_errors, "number");
        assert.equal("last_sweep_success_ms" in st, true);
      });

      await t.test("ABA fencing (t1 -> t2 -> t3) with exact successive increments and stale rejection", async () => {
        await c.callOk("goal.create", { id: "g-aba", title: "ABA fencing", status: "active" });
        await c.callOk("task.add", { id: "t-aba", goal_id: "g-aba", title: "ABA task", max_attempts: 5 });

        const l1 = unwrapObj(await c.callOk("lease.acquire", { resource_key: "task:t-aba", owner: "owner-A", ttl_ms: 80 }), "lease");
        const t1 = Number(l1.fencing_token);
        await c.callOk("task.claim", { id: "t-aba", owner: "owner-A", fencing_token: t1 });
        await sleep(110);
        await c.callOk("lease.sweep_expired", { backoff_ms: 1 });

        const l2 = unwrapObj(await c.callOk("lease.acquire", { resource_key: "task:t-aba", owner: "owner-B", ttl_ms: 80 }), "lease");
        const t2 = Number(l2.fencing_token);
        assert.equal(t2, t1 + 1);
        await sleep(110);
        await c.callOk("lease.sweep_expired", { backoff_ms: 1 });

        const l3 = unwrapObj(await c.callOk("lease.acquire", { resource_key: "task:t-aba", owner: "owner-A", ttl_ms: 5000 }), "lease");
        const t3 = Number(l3.fencing_token);
        assert.equal(t3, t2 + 1);
        assert.ok(t1 < t2 && t2 < t3);
        await c.callOk("task.claim", { id: "t-aba", owner: "owner-A", fencing_token: t3 });
        const turn3 = unwrapObj(await c.callOk("turn.begin", { goal_id: "g-aba", task_id: "t-aba", agent_id: "owner-A" }), "turn");

        // Stale t1 from SAME owner-A rejected on renew, release, complete, settle.
        await c.callErr("lease.renew", { resource_key: "task:t-aba", owner: "owner-A", fencing_token: t1, ttl_ms: 5000 });
        await c.callErr("lease.release", { resource_key: "task:t-aba", owner: "owner-A", fencing_token: t1 });
        await c.callErr("task.complete", { id: "t-aba", owner: "owner-A", fencing_token: t1 }, "LEASE_EXPIRED");
        await c.callErr("turn.settle", { turn_id: turn3.id, effect_id: "eff-aba-stale", status: "completed", fencing_token: t1 }, "LEASE_EXPIRED");

        // Valid t3 succeeds.
        await c.callOk("turn.settle", { turn_id: turn3.id, effect_id: "eff-aba-ok", status: "completed", fencing_token: t3 });
        assert.equal(unwrapObj(await c.callOk("task.complete", { id: "t-aba", owner: "owner-A", fencing_token: t3 }), "task").status, "completed");
      });

      await t.test("P1-01: lease.acquire overwrite & sweep_expired produce identical reclamation (exhausted & retryable)", async () => {
        await c.callOk("goal.create", { id: "g-p101", title: "P1-01 unified reclaim", status: "active" });
        await c.callOk("budget.configure", { goal_id: "g-p101", limit_units: 200 });
        await c.callOk("task.add", { id: "t-p101-exh", goal_id: "g-p101", title: "Exhausted", max_attempts: 1 });
        await c.callOk("task.add", { id: "t-p101-ret", goal_id: "g-p101", title: "Retryable", max_attempts: 3 });

        const lExh = unwrapObj(await c.callOk("lease.acquire", { resource_key: "task:t-p101-exh", owner: "wA", ttl_ms: 80 }), "lease");
        await c.callOk("task.claim", { id: "t-p101-exh", owner: "wA", fencing_token: Number(lExh.fencing_token) });
        await c.callOk("turn.begin", { id: "turn-p101-exh", goal_id: "g-p101", task_id: "t-p101-exh", agent_id: "wA" });
        await c.callOk("budget.admit", { goal_id: "g-p101", units: 20, reserve: true, effect_id: "res-p101-exh", turn_id: "turn-p101-exh" });

        const lRet = unwrapObj(await c.callOk("lease.acquire", { resource_key: "task:t-p101-ret", owner: "wA", ttl_ms: 80 }), "lease");
        await c.callOk("task.claim", { id: "t-p101-ret", owner: "wA", fencing_token: Number(lRet.fencing_token) });
        await c.callOk("turn.begin", { id: "turn-p101-ret", goal_id: "g-p101", task_id: "t-p101-ret", agent_id: "wA" });
        await c.callOk("budget.admit", { goal_id: "g-p101", units: 15, reserve: true, effect_id: "res-p101-ret", turn_id: "turn-p101-ret" });

        await sleep(110);

        // Path A: lease.acquire BEFORE sweep on exhausted task -> reclaims to failed AND still grants replacement lease!
        const lExh2 = unwrapObj(await c.callOk("lease.acquire", { resource_key: "task:t-p101-exh", owner: "wB", ttl_ms: 5000 }), "lease");
        assert.equal(Number(lExh2.fencing_token), Number(lExh.fencing_token) + 1);
        assert.equal(unwrapObj(await c.callOk("task.get", { id: "t-p101-exh" }), "task").status, "failed");
        // Subsequent claim fails CONFLICT while replacement lease remains intact (not rolled back).
        await c.callErr("task.claim", { id: "t-p101-exh", owner: "wB", fencing_token: Number(lExh2.fencing_token) }, "CONFLICT");
        await c.callOk("lease.renew", { resource_key: "task:t-p101-exh", owner: "wB", fencing_token: Number(lExh2.fencing_token), ttl_ms: 5000 });

        // Path B: lease.acquire BEFORE sweep on retryable task -> reclaims to pending with backoff & conservative debit!
        const lRet2 = unwrapObj(await c.callOk("lease.acquire", { resource_key: "task:t-p101-ret", owner: "wB", ttl_ms: 5000 }), "lease");
        assert.equal(Number(lRet2.fencing_token), Number(lRet.fencing_token) + 1);
        const tRet = unwrapObj(await c.callOk("task.get", { id: "t-p101-ret" }), "task");
        assert.equal(tRet.status, "pending");
        assert.ok(Number(tRet.not_before_ms) > 0);

        // Both running turns closed as outcome_unknown/lease_expired and conservatively debited (20 + 15 = 35).
        assert.equal(((await c.callOk("turn.recover", { goal_id: "g-p101" })).unsettled_turns as unknown[]).length, 0);
        const b = unwrapObj(await c.callOk("budget.status", { goal_id: "g-p101" }), "budget");
        assert.equal(Number(b.reserved_units), 0);
        assert.equal(Number(b.spent_units), 35);
      });

      await t.test("P1-02: claimed exits auto-close turns/holds; RUNNING_TURN, CLAIM_ACTIVE, and unknown outcome conservative debit", async () => {
        await c.callOk("goal.create", { id: "g-p102", title: "P1-02 claimed exits", status: "active" });
        await c.callOk("budget.configure", { goal_id: "g-p102", limit_units: 200 });

        const prep = async (id: string, maxAttempts = 3) => {
          await c.callOk("task.add", { id, goal_id: "g-p102", title: id, max_attempts: maxAttempts });
          const l = unwrapObj(await c.callOk("lease.acquire", { resource_key: `task:${id}`, owner: "w1", ttl_ms: 5000 }), "lease");
          const tok = Number(l.fencing_token);
          await c.callOk("task.claim", { id, owner: "w1", fencing_token: tok });
          const tid = `turn-${id}`;
          await c.callOk("turn.begin", { id: tid, goal_id: "g-p102", task_id: id, agent_id: "w1" });
          await c.callOk("budget.admit", { goal_id: "g-p102", units: 10, reserve: true, effect_id: `res-${id}`, turn_id: tid });
          return { tok, tid };
        };

        // task.complete with running turn -> CONFLICT/RUNNING_TURN; lease.release on active claim -> CONFLICT/CLAIM_ACTIVE.
        const gRun = await prep("t-p102-run");
        const runErr = await c.callErr("task.complete", { id: "t-p102-run", owner: "w1", fencing_token: gRun.tok }, "CONFLICT");
        assert.equal(runErr.details?.reason, "RUNNING_TURN");
        const actErr = await c.callErr("lease.release", { resource_key: "task:t-p102-run", owner: "w1", fencing_token: gRun.tok }, "CONFLICT");
        assert.equal(actErr.details?.reason, "CLAIM_ACTIVE");

        // task.wait -> implicitly closes turn (task_wait) and releases cooperative hold.
        await c.callOk("task.wait", { id: "t-p102-run", status: "waiting_human", owner: "w1", fencing_token: gRun.tok });
        withRoDb(dbPath, (db) => {
          const tr = db.prepare("SELECT status, failure_class FROM turns WHERE id = ?").get(gRun.tid) as { status: string; failure_class: string };
          assert.equal(tr.status, "failed");
          assert.equal(tr.failure_class, "task_wait");
        });

        // task.requeue -> implicitly closes turn (task_requeue) and releases cooperative hold.
        const gReq = await prep("t-p102-req");
        await c.callOk("task.requeue", { id: "t-p102-req", owner: "w1", fencing_token: gReq.tok });
        withRoDb(dbPath, (db) => {
          const tr = db.prepare("SELECT status, failure_class FROM turns WHERE id = ?").get(gReq.tid) as { status: string; failure_class: string };
          assert.equal(tr.status, "failed");
          assert.equal(tr.failure_class, "task_requeue");
        });

        // task.fail(auto_requeue:false & true) -> implicitly closes turn (task_fail) and releases cooperative hold.
        const gF1 = await prep("t-p102-f1", 1);
        await c.callOk("task.fail", { id: "t-p102-f1", owner: "w1", fencing_token: gF1.tok, auto_requeue: false, failure_class: "fatal" });
        const gF2 = await prep("t-p102-f2", 3);
        await c.callOk("task.fail", { id: "t-p102-f2", owner: "w1", fencing_token: gF2.tok, auto_requeue: true, failure_class: "retryable" });
        assert.equal(Number(unwrapObj(await c.callOk("budget.status", { goal_id: "g-p102" }), "budget").spent_units), 0);
        assert.equal(Number(unwrapObj(await c.callOk("budget.status", { goal_id: "g-p102" }), "budget").reserved_units), 0);

        // Explicit outcome_unknown settlement -> conservative debit applied once and preserved across subsequent task.fail!
        const gUnk = await prep("t-p102-unk", 1);
        await c.callOk("turn.settle", {
          turn_id: gUnk.tid,
          effect_id: "eff-unk-1",
          status: "outcome_unknown",
          failure_class: "rpc_outcome_unknown",
          fencing_token: gUnk.tok,
        });
        assert.equal(Number(unwrapObj(await c.callOk("budget.status", { goal_id: "g-p102" }), "budget").spent_units), 10);
        assert.equal(Number(unwrapObj(await c.callOk("budget.status", { goal_id: "g-p102" }), "budget").reserved_units), 0);
        await c.callOk("task.fail", { id: "t-p102-unk", owner: "w1", fencing_token: gUnk.tok, auto_requeue: false });
        assert.equal(Number(unwrapObj(await c.callOk("budget.status", { goal_id: "g-p102" }), "budget").spent_units), 10);
      });

      await t.test("P1-03, P1-04/P2-03, P1-05/P2-04, P2-01, P2-02", async () => {
        await c.callOk("goal.create", { id: "g-misc", title: "Kernel contracts", status: "active" });
        await c.callOk("budget.configure", { goal_id: "g-misc", limit_units: 100 });

        // P1-03: exhausted manual requeue -> CONFLICT/ATTEMPTS_EXHAUSTED (zero mutation); reset_attempts:true -> pending(0).
        await c.callOk("task.add", { id: "t-exh", goal_id: "g-misc", title: "Exh", max_attempts: 1 });
        const lExh = unwrapObj(await c.callOk("lease.acquire", { resource_key: "task:t-exh", owner: "w1", ttl_ms: 5000 }), "lease");
        await c.callOk("task.claim", { id: "t-exh", owner: "w1", fencing_token: Number(lExh.fencing_token) });
        const exhErr = await c.callErr("task.requeue", { id: "t-exh", owner: "w1", fencing_token: Number(lExh.fencing_token) }, "CONFLICT");
        assert.equal(exhErr.details?.reason, "ATTEMPTS_EXHAUSTED");
        assert.equal(unwrapObj(await c.callOk("task.get", { id: "t-exh" }), "task").status, "claimed");
        const resetTask = unwrapObj(
          await c.callOk("task.requeue", { id: "t-exh", owner: "w1", fencing_token: Number(lExh.fencing_token), reset_attempts: true }),
          "task",
        );
        assert.equal(resetTask.status, "pending");
        assert.equal(Number(resetTask.attempt_count), 0);

        // P1-04 & P2-03: blocks non-pending rejected, pending target version bumped, superseded dep rejected.
        await c.callOk("task.add", { id: "t-clm", goal_id: "g-misc", title: "Claimed" });
        await c.callOk("task.add", { id: "t-pnd", goal_id: "g-misc", title: "Pending" });
        const pndV0 = Number(unwrapObj(await c.callOk("task.get", { id: "t-pnd" }), "task").version);
        await c.callOk("task.claim", { id: "t-clm", owner: "w1" });

        const blkErr = await c.callErr("task.add", { id: "t-badblk", goal_id: "g-misc", title: "Bad blk", blocks: ["t-clm"] }, "CONFLICT");
        assert.equal(blkErr.details?.reason, "BLOCK_TARGET_NOT_PENDING");
        await c.callOk("task.add", { id: "t-okblk", goal_id: "g-misc", title: "Good blk", blocks: ["t-pnd"] });
        assert.equal(Number(unwrapObj(await c.callOk("task.get", { id: "t-pnd" }), "task").version), pndV0 + 1);
        await c.callErr("task.claim", { id: "t-pnd", owner: "w1", expected_version: pndV0 }, "CONFLICT");
        const unsatErr = await c.callErr("task.complete", { id: "t-pnd" }, "CONFLICT");
        assert.equal(unsatErr.details?.reason, "DEPENDENCIES_UNSATISFIED");

        // P2-02 + P2-03: failed task supersedes cleanly, keeps last_owner for SELF_REVIEW_FORBIDDEN, and rejects new dep on superseded task.
        await c.callOk("task.add", { id: "t-fail-sup", goal_id: "g-misc", title: "Fail then supersede", max_attempts: 1 });
        const lFs = unwrapObj(await c.callOk("lease.acquire", { resource_key: "task:t-fail-sup", owner: "author-1", ttl_ms: 5000 }), "lease");
        await c.callOk("task.claim", { id: "t-fail-sup", owner: "author-1", fencing_token: Number(lFs.fencing_token) });
        await c.callOk("task.fail", { id: "t-fail-sup", owner: "author-1", fencing_token: Number(lFs.fencing_token), auto_requeue: false });
        const failedRow = unwrapObj(await c.callOk("task.get", { id: "t-fail-sup" }), "task");
        assert.equal(failedRow.owner, null);
        assert.equal(failedRow.lease_fencing_token, null);

        await c.callOk("verify.register_gate", {
          id: "g-indep-fail",
          goal_id: "g-misc",
          name: "indep",
          task_id: "t-fail-sup",
          require_independent_reviewer: true,
        });
        const srErr = await c.callErr("verify.record_result", { gate_id: "g-indep-fail", passed: true, actor: "author-1" }, "GATE_FAILED");
        assert.equal(srErr.details?.reason, "SELF_REVIEW_FORBIDDEN");

        await c.callOk("task.supersede", { id: "t-fail-sup", new_task_id: "t-fail-sup-v2", title: "Repl" });
        const depSupErr = await c.callErr("task.add", { id: "t-dep-old", goal_id: "g-misc", title: "Dep old", depends_on: ["t-fail-sup"] }, "CONFLICT");
        assert.equal(depSupErr.details?.reason, "DEPENDENCY_SUPERSEDED");
        assert.equal(depSupErr.details?.superseded_by, "t-fail-sup-v2");

        // P1-05 & P2-04 & P2-01: paused goal blocks claim/begin, human reject on paused goal fails ILLEGAL_GOAL_TRANSITION, late admit fails TURN_NOT_RUNNING.
        await c.callOk("turn.begin", { id: "turn-inflight", goal_id: "g-misc", task_id: "t-clm", agent_id: "w1" });
        await c.callOk("budget.admit", { goal_id: "g-misc", units: 12, reserve: true, effect_id: "res-ok-live", turn_id: "turn-inflight" });
        await c.callOk("goal.transition", { id: "g-misc", to_status: "paused" });

        assert.equal(((await c.callOk("task.list", { goal_id: "g-misc", ready_only: true })).tasks as unknown[]).length, 0);
        assert.equal((await c.callErr("task.claim", { id: "t-okblk", owner: "w2" }, "CONFLICT")).details?.reason, "GOAL_NOT_RUNNABLE");
        assert.equal((await c.callErr("turn.begin", { goal_id: "g-misc", agent_id: "w2" }, "CONFLICT")).details?.reason, "GOAL_NOT_RUNNABLE");

        // Forbidden human transition (paused -> failed) fails atomically with ILLEGAL_GOAL_TRANSITION!
        await c.callOk("verify.register_gate", { id: "hg-paused", goal_id: "g-misc", name: "hg", kind: "human" });
        const hErr = await c.callErr(
          "verify.decide_human",
          { gate_id: "hg-paused", decision: "reject", actor: "lead", effect_id: "eff-h-illegal" },
          "CONFLICT",
        );
        assert.equal(hErr.details?.reason, "ILLEGAL_GOAL_TRANSITION");
        assert.equal(unwrapObj(await c.callOk("goal.get", { id: "g-misc" }), "goal").status, "paused");

        // In-flight cleanup remains allowed while paused!
        await c.callOk("turn.settle", { turn_id: "turn-inflight", effect_id: "eff-inflight-done", status: "completed" });
        await c.callOk("task.complete", { id: "t-clm", owner: "w1" });
        // P2-01: exact replay still succeeds after settlement; NEW reservation fails TURN_NOT_RUNNING!
        assert.equal(
          (await c.callOk("budget.admit", { goal_id: "g-misc", units: 12, reserve: true, effect_id: "res-ok-live", turn_id: "turn-inflight" })).replayed,
          true,
        );
        const lateErr = await c.callErr(
          "budget.admit",
          { goal_id: "g-misc", units: 5, reserve: true, effect_id: "res-late-new", turn_id: "turn-inflight" },
          "CONFLICT",
        );
        assert.equal(lateErr.details?.reason, "TURN_NOT_RUNNING");
      });

      await t.test("Half-open UDS: pipelined write + reads return all responses after client end()", async () => {
        const raw = await new Promise<string>((resolve, reject) => {
          const client = net.createConnection(sock);
          let buf = "";
          const timer = setTimeout(() => {
            client.destroy();
            reject(new Error("half-open UDS timed out"));
          }, 5000);
          client.setEncoding("utf8");
          client.on("data", (chunk: string) => {
            buf += chunk;
          });
          client.on("error", (err) => {
            clearTimeout(timer);
            reject(err);
          });
          client.on("end", () => {
            clearTimeout(timer);
            resolve(buf);
          });
          client.on("connect", () => {
            const payload = [
              JSON.stringify({ id: "ho-1", method: "goal.create", params: { id: "g-half-open", title: "Half-open durable write" } }),
              JSON.stringify({ id: "ho-2", method: "system.health", params: {} }),
              JSON.stringify({ id: "ho-3", method: "goal.get", params: { id: "g-half-open" } }),
            ].join("\n") + "\n";
            client.end(payload);
          });
        });

        const lines = raw.trim().split("\n").filter(Boolean).map((l) => JSON.parse(l) as { id: string; ok: boolean });
        assert.equal(lines.length, 3, `expected all 3 pipelined responses before EOF, got ${raw}`);
        assert.deepEqual(lines.map((r) => r.id).sort(), ["ho-1", "ho-2", "ho-3"]);
        assert.ok(lines.every((r) => r.ok === true));
        assert.equal(unwrapObj(await c.callOk("goal.get", { id: "g-half-open" }), "goal").id, "g-half-open");
      });
    } finally {
      c.close();
    }
  } finally {
    await stopDaemon(sock, daemon);
    safeRmDir(tmpDir);
  }
});

test("DST v0.5 contract #2: --auth-mode enforce startup guard, scopes, principal binding, rotation, and untrusted-origin rejection", async () => {
  const tmpDir = shortTmpDir("ldst-v5-auth-");
  const sock = path.join(tmpDir, "d.sock");
  const dbPath = path.join(tmpDir, "loopd.sqlite");
  let daemon: DaemonHandle | null = null;

  try {
    // 1. Enforced startup WITHOUT valid 64-hex admin token MUST exit 2 BEFORE creating DB or socket!
    const badStart1 = await spawnProc(process.execPath, [DAEMON_ENTRY, "--socket", sock, "--db", dbPath, "--auth-mode", "enforce", "--no-pid-file"]);
    assert.equal(badStart1.code, 2, `expected exit 2 without --admin-token, got ${badStart1.code}`);
    assert.equal(existsSync(dbPath), false, "failed enforce startup must not open DB");
    assert.equal(existsSync(sock), false, "failed enforce startup must not bind socket");

    const badStart2 = await spawnProc(process.execPath, [
      DAEMON_ENTRY, "--socket", sock, "--db", dbPath, "--auth-mode", "enforce", "--admin-token", "0".repeat(64), "--no-pid-file",
    ]);
    assert.equal(badStart2.code, 2, "all-zero admin token must be rejected with exit 2");

    // 2. Mint an untrusted-origin token under trusted_local first, then restart under enforce!
    daemon = await spawnDaemon(sock, dbPath, ["--sweep-interval-ms", "0"]);
    let trustedLocalToken = "";
    {
      const tl = await UdsRpcClient.connect(sock);
      try {
        const res = await tl.callOk("auth.lease", { principal: "pre-upgrade-worker", scopes: ["worker"], ttl_ms: 600_000 });
        trustedLocalToken = String(res.lease_token);
      } finally {
        tl.close();
      }
    }
    await stopDaemon(sock, daemon);

    // 3. Restart in --auth-mode enforce --sync full!
    daemon = await spawnDaemon(sock, dbPath, [
      "--sweep-interval-ms", "0", "--auth-mode", "enforce", "--admin-token", ADMIN_TOKEN, "--sync", "full",
    ]);

    const anon = await UdsRpcClient.connect(sock);
    const admin = await UdsRpcClient.connect(sock, { authToken: ADMIN_TOKEN });
    try {
      // system.health is sole public exemption; reports auth_mode=enforce, synchronous=FULL.
      const h = await anon.callOk("system.health");
      assert.equal(h.auth_mode, "enforce");
      assert.equal(h.synchronous, "FULL");
      assert.equal(Number(h.schema_version), 5);

      // Missing, invalid, and trusted-local-origin credentials all rejected with UNAUTHENTICATED / INVALID_CREDENTIAL!
      assert.equal((await anon.callErr("system.stats", {}, "UNAUTHENTICATED")).details?.reason, "INVALID_CREDENTIAL");
      assert.equal((await anon.callErr("system.stats", {}, "UNAUTHENTICATED", 5000, "loopd_lease_deadbeef")).details?.reason, "INVALID_CREDENTIAL");
      assert.equal((await anon.callErr("system.stats", {}, "UNAUTHENTICATED", 5000, trustedLocalToken)).details?.reason, "INVALID_CREDENTIAL");
      // params.auth_token is INVALID_ARGUMENT!
      await admin.callErr("system.stats", { auth_token: ADMIN_TOKEN }, "INVALID_ARGUMENT");

      // Mint enforced scoped credentials.
      const intTok = String((await admin.callOk("auth.lease", { principal: "int-1", scopes: ["integrator"], ttl_ms: 300_000 })).lease_token);
      const wATok1 = String((await admin.callOk("auth.lease", { principal: "worker-a", scopes: ["worker"], ttl_ms: 300_000 })).lease_token);
      const wRevTok = String((await admin.callOk("auth.lease", { principal: "worker-rev", scopes: ["worker", "reviewer"], ttl_ms: 300_000 })).lease_token);
      const revBTok = String((await admin.callOk("auth.lease", { principal: "reviewer-b", scopes: ["reviewer"], ttl_ms: 300_000 })).lease_token);
      const shortTok = String((await admin.callOk("auth.lease", { principal: "ephem", scopes: ["worker"], ttl_ms: 60 })).lease_token);

      const intC = await UdsRpcClient.connect(sock, { authToken: intTok });
      const wAC = await UdsRpcClient.connect(sock, { authToken: wATok1 });
      const wRevC = await UdsRpcClient.connect(sock, { authToken: wRevTok });
      const revBC = await UdsRpcClient.connect(sock, { authToken: revBTok });
      try {
        // Scope enforcement: worker cannot mint, revoke, shutdown, register_gate, or record automated verify result!
        assert.equal((await wAC.callErr("auth.lease", { principal: "x", scopes: ["worker"] }, "PERMISSION_DENIED")).details?.reason, "SCOPE_REQUIRED");
        assert.equal((await wAC.callErr("auth.revoke", { principal: "worker-a" }, "PERMISSION_DENIED")).details?.reason, "SCOPE_REQUIRED");
        assert.equal((await wAC.callErr("system.shutdown", {}, "PERMISSION_DENIED")).details?.reason, "SCOPE_REQUIRED");

        // Setup goal + budget + tasks as integrator/admin.
        await intC.callOk("goal.create", { id: "g-enf", title: "Enforced goal", status: "active" });
        await admin.callOk("budget.configure", { goal_id: "g-enf", limit_units: 100 });
        await intC.callOk("task.add", { id: "t-enf-a", goal_id: "g-enf", title: "Worker A task" });
        await intC.callOk("task.add", { id: "t-enf-rev", goal_id: "g-enf", title: "Self-review test task" });
        await intC.callOk("verify.register_gate", {
          id: "gate-enf",
          goal_id: "g-enf",
          task_id: "t-enf-rev",
          name: "indep-enf",
          require_independent_reviewer: true,
        });

        // Principal binding: mismatched explicit owner -> PERMISSION_DENIED/PRINCIPAL_MISMATCH; omitted owner -> server-stamped!
        assert.equal(
          (await wAC.callErr("lease.acquire", { resource_key: "task:t-enf-a", owner: "spoofed", ttl_ms: 5000 }, "PERMISSION_DENIED")).details?.reason,
          "PRINCIPAL_MISMATCH",
        );
        const lA = unwrapObj(await wAC.callOk("lease.acquire", { resource_key: "task:t-enf-a", ttl_ms: 5000 }), "lease");
        assert.equal(lA.owner, "worker-a");
        const clA = unwrapObj(await wAC.callOk("task.claim", { id: "t-enf-a", fencing_token: Number(lA.fencing_token) }), "task");
        assert.equal(clA.owner, "worker-a");

        // Author holding ["worker","reviewer"] STILL cannot satisfy independent gate on their own task (even with allow_self_review:true)!
        const lR = unwrapObj(await wRevC.callOk("lease.acquire", { resource_key: "task:t-enf-rev", ttl_ms: 5000 }), "lease");
        await wRevC.callOk("task.claim", { id: "t-enf-rev", fencing_token: Number(lR.fencing_token) });
        await wRevC.callOk("task.complete", { id: "t-enf-rev", fencing_token: Number(lR.fencing_token) });
        assert.equal(
          (await wRevC.callErr("verify.record_result", { gate_id: "gate-enf", passed: true, allow_self_review: true }, "GATE_FAILED")).details?.reason,
          "SELF_REVIEW_FORBIDDEN",
        );
        // Independent reviewer-b succeeds!
        const okRev = await revBC.callOk("verify.record_result", { gate_id: "gate-enf", passed: true });
        assert.equal(okRev.actor ?? unwrapObj(okRev, "result").actor, "reviewer-b");

        // Receipt principal binding + rotation + revocation!
        await wAC.callOk("budget.spend", { goal_id: "g-enf", effect_id: "eff-enf-wA", units: 7 });
        // Another principal cannot replay worker-a's receipt -> PERMISSION_DENIED/RECEIPT_PRINCIPAL_MISMATCH!
        assert.equal(
          (await wRevC.callErr("budget.spend", { goal_id: "g-enf", effect_id: "eff-enf-wA", units: 7 }, "PERMISSION_DENIED")).details?.reason,
          "RECEIPT_PRINCIPAL_MISMATCH",
        );
        // Rotate worker-a token -> gen 1 immediately UNAUTHENTICATED, gen 2 CAN replay worker-a's receipt!
        const wATok2 = String((await admin.callOk("auth.lease", { principal: "worker-a", scopes: ["worker"], ttl_ms: 300_000 })).lease_token);
        await wAC.callErr("budget.spend", { goal_id: "g-enf", effect_id: "eff-enf-wA", units: 7 }, "UNAUTHENTICATED");
        assert.equal(
          (await admin.callOk("budget.spend", { goal_id: "g-enf", effect_id: "eff-enf-wA", units: 7 }, 5000, wATok2)).replayed,
          true,
        );
        // Revoke worker-a -> gen 2 immediately UNAUTHENTICATED even on replay!
        await admin.callOk("auth.revoke", { principal: "worker-a" });
        await admin.callErr("budget.spend", { goal_id: "g-enf", effect_id: "eff-enf-wA", units: 7 }, "UNAUTHENTICATED", 5000, wATok2);
        // Missing principal revoke under enforce -> NOT_FOUND.
        await admin.callErr("auth.revoke", { principal: "no-such-principal" }, "NOT_FOUND");
        // Expired short token -> UNAUTHENTICATED.
        await sleep(90);
        await admin.callErr("system.stats", {}, "UNAUTHENTICATED", 5000, shortTok);
      } finally {
        intC.close();
        wAC.close();
        wRevC.close();
        revBC.close();
      }
    } finally {
      anon.close();
      admin.close();
    }
  } finally {
    await stopDaemon(sock, daemon, ADMIN_TOKEN);
    safeRmDir(tmpDir);
  }
});

test("DST v0.5 contract #3: non-compositional Candidate Delivery Barrier V(B+A)=1, V(B+C)=1, V(B+A+C)=0 in real Git repo", async () => {
  const tmpDir = shortTmpDir("ldst-v5-deliv-");
  const sock = path.join(tmpDir, "d.sock");
  const dbPath = path.join(tmpDir, "loopd.sqlite");
  const repoDir = path.join(tmpDir, "repo");
  let daemon: DaemonHandle | null = null;

  try {
    // 1. Build a REAL non-compositional Git repository:
    //    Base B: lib.mjs exports legacyFn() & coreFn(); check.mjs imports every feat_*.mjs if present.
    //    Branch A: deletes unused legacyFn() -> V(B+A) = 1.
    //    Branch C: adds feat_c.mjs importing legacyFn() -> V(B+C) = 1.
    //    Clean merge M = merge(A, C) (ZERO Git conflict!) -> V(B+A+C) = 0!
    //    Repaired commit M_fixed updates feat_c.mjs to coreFn() -> V(M_fixed) = 1!
    mkdirSync(repoDir, { recursive: true });
    git(repoDir, ["init", "-q", "-b", "main"]);
    git(repoDir, ["config", "user.name", "dst-deliv"]);
    git(repoDir, ["config", "user.email", "dst@loopd.local"]);
    git(repoDir, ["config", "commit.gpgsign", "false"]);

    writeFileSync(path.join(repoDir, "lib.mjs"), "export const coreFn = () => 1;\nexport const legacyFn = () => 42;\n");
    writeFileSync(
      path.join(repoDir, "check.mjs"),
      [
        'import { readdirSync } from "node:fs";',
        'import { pathToFileURL } from "node:url";',
        'const feats = readdirSync(".").filter((f) => f.startsWith("feat_") && f.endsWith(".mjs")).sort();',
        "for (const f of feats) {",
        "  const mod = await import(pathToFileURL(f).href);",
        '  if (typeof mod.run !== "function" || mod.run() <= 0) process.exit(1);',
        "}",
      ].join("\n") + "\n",
    );
    git(repoDir, ["add", "lib.mjs", "check.mjs"]);
    git(repoDir, ["commit", "-q", "-m", "base B"]);
    const baseB = git(repoDir, ["rev-parse", "HEAD"]);

    const runRealVerifier = async (): Promise<boolean> => {
      const r = await spawnProc(process.execPath, [path.join(repoDir, "check.mjs")], { cwd: repoDir });
      return r.code === 0;
    };
    assert.equal(await runRealVerifier(), true, "base B must pass real verifier");

    // Branch A: removes unused legacyFn().
    git(repoDir, ["checkout", "-q", "-b", "branch-a", baseB]);
    writeFileSync(path.join(repoDir, "lib.mjs"), "export const coreFn = () => 1;\n");
    git(repoDir, ["commit", "-q", "-am", "A: remove unused legacyFn"]);
    const shaA = git(repoDir, ["rev-parse", "HEAD"]);
    assert.equal(await runRealVerifier(), true, "V(B+A) must pass (= 1)");

    // Branch C: adds feat_c.mjs calling legacyFn().
    git(repoDir, ["checkout", "-q", "-b", "branch-c", baseB]);
    writeFileSync(path.join(repoDir, "feat_c.mjs"), 'import { legacyFn } from "./lib.mjs";\nexport const run = () => legacyFn();\n');
    git(repoDir, ["add", "feat_c.mjs"]);
    git(repoDir, ["commit", "-q", "-m", "C: add feat_c using legacyFn"]);
    const shaC = git(repoDir, ["rev-parse", "HEAD"]);
    assert.equal(await runRealVerifier(), true, "V(B+C) must pass (= 1)");

    // Clean merge M = B + A + C (no Git conflict, yet real verifier FAILS!).
    git(repoDir, ["checkout", "-q", "-b", "integ-broken", shaA]);
    git(repoDir, ["merge", "-q", "--no-ff", "-m", "M: merge A and C", shaC]);
    const shaM = git(repoDir, ["rev-parse", "HEAD"]);
    assert.equal(await runRealVerifier(), false, "V(B+A+C) must FAIL (= 0) despite clean Git merge!");

    // Separate unrelated integrated commit M_other (passes verifier) to verify cross-candidate isolation.
    git(repoDir, ["checkout", "-q", "-b", "integ-other", shaM]);
    writeFileSync(path.join(repoDir, "feat_c.mjs"), 'import { coreFn } from "./lib.mjs";\nexport const run = () => coreFn() + 1;\n');
    git(repoDir, ["commit", "-q", "-am", "M_other: alternate fix"]);
    const shaMOther = git(repoDir, ["rev-parse", "HEAD"]);
    assert.equal(await runRealVerifier(), true);

    // Repaired integrated commit M_fixed.
    git(repoDir, ["checkout", "-q", "-b", "integ-fixed", shaM]);
    writeFileSync(path.join(repoDir, "feat_c.mjs"), 'import { coreFn } from "./lib.mjs";\nexport const run = () => coreFn();\n');
    git(repoDir, ["commit", "-q", "-am", "M_fixed: migrate feat_c to coreFn"]);
    const shaMFixed = git(repoDir, ["rev-parse", "HEAD"]);
    assert.equal(await runRealVerifier(), true, "V(M_fixed) must pass (= 1)");

    // 2. Drive real loopd daemon through full Candidate Delivery Barrier contract!
    daemon = await spawnDaemon(sock, dbPath, ["--sweep-interval-ms", "0"]);
    const c = await UdsRpcClient.connect(sock);
    try {
      const goalId = "g-deliv";
      const repoId = "local/noncomp";
      const ver = "tests-v1";
      const digA = makeArtifactDigest("A");
      const digC = makeArtifactDigest("C");
      const digM = makeArtifactDigest("M");
      const digMOther = makeArtifactDigest("M_other");
      const digMFixed = makeArtifactDigest("M_fixed");

      const candA = { repo_id: repoId, base_sha: baseB, candidate_sha: shaA, artifact_digest: digA, verifier_version: ver };
      const candC = { repo_id: repoId, base_sha: baseB, candidate_sha: shaC, artifact_digest: digC, verifier_version: ver };
      const sourceSet = [
        { task_id: "task-a", candidate_sha: shaA },
        { task_id: "task-c", candidate_sha: shaC },
      ];
      const candM = { repo_id: repoId, base_sha: baseB, candidate_sha: shaM, artifact_digest: digM, verifier_version: ver, integration_of: sourceSet };
      const candMOther = {
        repo_id: repoId,
        base_sha: baseB,
        candidate_sha: shaMOther,
        artifact_digest: digMOther,
        verifier_version: ver,
        integration_of: sourceSet,
      };
      const candMFixed = {
        repo_id: repoId,
        base_sha: baseB,
        candidate_sha: shaMFixed,
        artifact_digest: digMFixed,
        verifier_version: ver,
        integration_of: sourceSet,
      };

      await c.callOk("goal.create", { id: goalId, title: "Non-compositional delivery", status: "active" });
      await c.callOk("task.add", { id: "task-a", goal_id: goalId, title: "Remove legacyFn" });
      await c.callOk("task.add", { id: "task-c", goal_id: goalId, title: "Add feat_c" });

      // Register required typed task gates for A and C.
      await c.callOk("verify.register_gate", {
        id: "gate-task-a",
        goal_id: goalId,
        task_id: "task-a",
        name: "branch-a-tests",
        kind: "automated",
        required: true,
        require_independent_reviewer: true,
        spec: { delivery: { scope: "task", repo_id: repoId, expected_base_sha: baseB, verifier_version: ver } },
      });
      await c.callOk("verify.register_gate", {
        id: "gate-task-c",
        goal_id: goalId,
        task_id: "task-c",
        name: "branch-c-tests",
        kind: "automated",
        required: true,
        require_independent_reviewer: true,
        spec: { delivery: { scope: "task", repo_id: repoId, expected_base_sha: baseB, verifier_version: ver } },
      });

      // Completing task-a without candidate fails CANDIDATE_REQUIRED!
      await c.callOk("task.claim", { id: "task-a", owner: "builder-a" });
      assert.equal(
        (await c.callErr("task.complete", { id: "task-a", owner: "builder-a" }, "GATE_FAILED")).details?.reason,
        "CANDIDATE_REQUIRED",
      );
      await c.callOk("task.complete", { id: "task-a", owner: "builder-a", candidate: candA });

      await c.callOk("task.claim", { id: "task-c", owner: "builder-c" });
      await c.callOk("task.complete", { id: "task-c", owner: "builder-c", candidate: candC });

      // Both branch gates genuinely pass: V(B+A)=1, V(B+C)=1.
      await c.callOk("verify.record_result", {
        gate_id: "gate-task-a",
        passed: true,
        actor: "reviewer-1",
        subject_sha: shaA,
        candidate: candA,
        artifact_refs: [`artifact://sha256/${digA}`],
      });
      await c.callOk("verify.record_result", {
        gate_id: "gate-task-c",
        passed: true,
        actor: "reviewer-1",
        subject_sha: shaC,
        candidate: candC,
        artifact_refs: [`artifact://sha256/${digC}`],
      });

      // Transition goal to verifying.
      await c.callOk("goal.transition", { id: goalId, to_status: "verifying" });

      // (a) No integration gate -> GATE_FAILED / INTEGRATION_GATE_REQUIRED!
      assert.equal(
        (
          await c.callErr(
            "goal.transition",
            { id: goalId, to_status: "completed", expected_base_sha: baseB, expected_subject_sha: shaM, candidate: candM },
            "GATE_FAILED",
          )
        ).details?.reason,
        "INTEGRATION_GATE_REQUIRED",
      );

      // Register required integration gate.
      await c.callOk("verify.register_gate", {
        id: "gate-integ",
        goal_id: goalId,
        name: "integrated-tests",
        kind: "automated",
        required: true,
        spec: { delivery: { scope: "integration", repo_id: repoId, expected_base_sha: baseB, verifier_version: ver } },
      });

      // (b) Missing integration result -> RESULT_MISSING (even with strict:false!).
      assert.equal(
        (
          await c.callErr(
            "verify.evaluate",
            { goal_id: goalId, expected_base_sha: baseB, expected_subject_sha: shaM, candidate: candM, strict: false },
            "GATE_FAILED",
          )
        ).details?.reason,
        "RESULT_MISSING",
      );

      // (c) Missing delivery inputs -> DELIVERY_INPUT_REQUIRED.
      assert.equal(
        (await c.callErr("goal.transition", { id: goalId, to_status: "completed" }, "GATE_FAILED")).details?.reason,
        "DELIVERY_INPUT_REQUIRED",
      );

      // (d) Moved expected_base_sha -> BASE_MISMATCH; wrong subject -> SUBJECT_MISMATCH; wrong inputs -> INPUTS_MISMATCH.
      const movedBase = "f".repeat(40);
      assert.equal(
        (
          await c.callErr(
            "goal.transition",
            { id: goalId, to_status: "completed", expected_base_sha: movedBase, expected_subject_sha: shaM, candidate: candM },
            "GATE_FAILED",
          )
        ).details?.reason,
        "BASE_MISMATCH",
      );
      assert.equal(
        (
          await c.callErr(
            "goal.transition",
            { id: goalId, to_status: "completed", expected_base_sha: baseB, expected_subject_sha: shaA, candidate: candM },
            "GATE_FAILED",
          )
        ).details?.reason,
        "SUBJECT_MISMATCH",
      );
      assert.equal(
        (
          await c.callErr(
            "goal.transition",
            {
              id: goalId,
              to_status: "completed",
              expected_base_sha: baseB,
              expected_subject_sha: shaM,
              candidate: { ...candM, integration_of: [{ task_id: "task-a", candidate_sha: shaA }] },
            },
            "GATE_FAILED",
          )
        ).details?.reason,
        "INPUTS_MISMATCH",
      );

      // (e) Mismatched artifact URI / verifier_version on verify.record_result rejected!
      assert.equal(
        (
          await c.callErr(
            "verify.record_result",
            {
              gate_id: "gate-integ",
              passed: true,
              actor: "reviewer-1",
              subject_sha: shaM,
              candidate: candM,
              artifact_refs: [`artifact://sha256/${digA}`],
            },
            "GATE_FAILED",
          )
        ).details?.reason,
        "ARTIFACT_MISMATCH",
      );
      assert.equal(
        (
          await c.callErr(
            "verify.record_result",
            {
              gate_id: "gate-integ",
              passed: true,
              actor: "reviewer-1",
              subject_sha: shaM,
              candidate: { ...candM, verifier_version: "wrong-v2" },
              artifact_refs: [`artifact://sha256/${digM}`],
            },
            "GATE_FAILED",
          )
        ).details?.reason,
        "VERIFIER_MISMATCH",
      );

      // (f) Passing result for DIFFERENT integrated commit M_other CANNOT authorize M!
      await c.callOk("verify.record_result", {
        gate_id: "gate-integ",
        passed: true,
        actor: "reviewer-1",
        subject_sha: shaMOther,
        candidate: candMOther,
        artifact_refs: [`artifact://sha256/${digMOther}`],
      });
      await c.callErr(
        "goal.transition",
        { id: goalId, to_status: "completed", expected_base_sha: baseB, expected_subject_sha: shaM, candidate: candM },
        "GATE_FAILED",
      );

      // (g) Record genuine negative verdict V(B+A+C)=0 for M -> blocks evaluation & completion!
      await c.callOk("verify.record_result", {
        gate_id: "gate-integ",
        passed: false,
        actor: "reviewer-1",
        subject_sha: shaM,
        candidate: candM,
        artifact_refs: [`artifact://sha256/${digM}`],
        evidence: { error: "SyntaxError: legacyFn not exported" },
      });
      assert.equal(
        (
          await c.callErr(
            "verify.evaluate",
            { goal_id: goalId, expected_base_sha: baseB, expected_subject_sha: shaM, candidate: candM, strict: false },
            "GATE_FAILED",
          )
        ).details?.reason,
        "RESULT_FAILED",
      );
      assert.equal(
        (
          await c.callErr(
            "goal.transition",
            { id: goalId, to_status: "completed", expected_base_sha: baseB, expected_subject_sha: shaM, candidate: candM },
            "GATE_FAILED",
          )
        ).details?.reason,
        "RESULT_FAILED",
      );

      // (h) Repaired integrated commit M_fixed passes -> verify rowid DESC ordering invalidates stale positive if newer negative recorded, then final pass succeeds!
      await c.callOk("verify.record_result", {
        gate_id: "gate-integ",
        passed: true,
        actor: "reviewer-1",
        subject_sha: shaMFixed,
        candidate: candMFixed,
        artifact_refs: [`artifact://sha256/${digMFixed}`],
      });
      const evalGreen = await c.callOk("verify.evaluate", {
        goal_id: goalId,
        expected_base_sha: baseB,
        expected_subject_sha: shaMFixed,
        candidate: candMFixed,
        strict: true,
      });
      assert.equal(evalGreen.passed, true);

      // Intervening negative result invalidates prior green verify.evaluate before completion!
      await c.callOk("verify.record_result", {
        gate_id: "gate-integ",
        passed: false,
        actor: "reviewer-1",
        subject_sha: shaMFixed,
        candidate: candMFixed,
        artifact_refs: [`artifact://sha256/${digMFixed}`],
      });
      assert.equal(
        (
          await c.callErr(
            "goal.transition",
            { id: goalId, to_status: "completed", expected_base_sha: baseB, expected_subject_sha: shaMFixed, candidate: candMFixed },
            "GATE_FAILED",
          )
        ).details?.reason,
        "RESULT_FAILED",
      );

      // Record final passing result for M_fixed -> atomic completion succeeds!
      await c.callOk("verify.record_result", {
        gate_id: "gate-integ",
        passed: true,
        actor: "reviewer-1",
        subject_sha: shaMFixed,
        candidate: candMFixed,
        artifact_refs: [`artifact://sha256/${digMFixed}`],
      });
      const completed = await c.callOk("goal.transition", {
        id: goalId,
        to_status: "completed",
        expected_base_sha: baseB,
        expected_subject_sha: shaMFixed,
        candidate: candMFixed,
      });
      assert.equal(unwrapObj(completed, "goal").status, "completed");
      assert.deepEqual(completed.candidate, candMFixed);

      // Late gate/result mutation on completed delivery goal rejected with CONFLICT/GOAL_TERMINAL!
      assert.equal(
        (
          await c.callErr(
            "verify.record_result",
            {
              gate_id: "gate-integ",
              passed: false,
              actor: "reviewer-1",
              subject_sha: shaMFixed,
              candidate: candMFixed,
              artifact_refs: [`artifact://sha256/${digMFixed}`],
            },
            "CONFLICT",
          )
        ).details?.reason,
        "GOAL_TERMINAL",
      );

      // Negative control (Sec 6.6): substituting branch results for integration result MUST fail checker!
      assertIntegratedDeliveryProof({
        branchAResult: { scope: "task", passed: true },
        branchCResult: { scope: "task", passed: true },
        integrationResult: { scope: "integration", candidate_sha: shaMFixed, passed: true },
        expectedIntegratedSha: shaMFixed,
      });
      assert.throws(
        () =>
          assertIntegratedDeliveryProof({
            branchAResult: { scope: "task", passed: true },
            branchCResult: { scope: "task", passed: true },
            integrationResult: null,
            expectedIntegratedSha: shaM,
          }),
        /missing required integration gate result/,
      );
      assert.throws(
        () =>
          assertIntegratedDeliveryProof({
            branchAResult: { scope: "task", passed: true },
            branchCResult: { scope: "task", passed: true },
            integrationResult: { scope: "task" as unknown as "integration", candidate_sha: shaA, passed: true },
            expectedIntegratedSha: shaM,
          }),
        /cannot substitute/,
      );
    } finally {
      c.close();
    }
  } finally {
    await stopDaemon(sock, daemon);
    safeRmDir(tmpDir);
  }
});
