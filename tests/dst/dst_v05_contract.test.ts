import assert from "node:assert/strict";
import { existsSync, writeFileSync } from "node:fs";
import net from "node:net";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import { errorCode, openRealLoopdEngine, unwrapObj } from "./rng.ts";
import {
  assertAppExit, git, initGitRepo, safeRmDir, sha256Hex, shortTmpDir, sleep,
  spawnDaemon, spawnProc, stopDaemon, UdsRpcClient, withRoDb, type DaemonHandle,
} from "./uds_harness.ts";
import { VirtualClock } from "./virtual_clock.ts";

const DAEMON_ENTRY = fileURLToPath(new URL("../../loopd/dist/server/daemon.js", import.meta.url));
const ADMIN_TOKEN = "a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90";
const mkDig = (l: string): string => sha256Hex(`canonical-manifest:${l}\n`);

interface ProofObs {
  branchAResult: { scope: string; candidate_sha: string; passed: boolean };
  branchCResult: { scope: string; candidate_sha: string; passed: boolean };
  integrationResult: { scope: string; candidate_sha: string; passed: boolean } | null;
  expectedIntegratedSha: string;
}

/** Pure delivery proof checker (Sec 6.6): branch results V(B+A)=1 & V(B+C)=1 NEVER certify V(B+A+C). */
function assertIntegratedDeliveryProof(obs: ProofObs): void {
  assert.equal(obs.branchAResult.scope, "task");
  assert.equal(obs.branchCResult.scope, "task");
  assert.ok(obs.integrationResult !== null, "missing required integration gate result");
  assert.equal(obs.integrationResult.scope, "integration", "branch gate result cannot substitute for integration gate");
  assert.equal(obs.integrationResult.candidate_sha, obs.expectedIntegratedSha, "wrong candidate SHA");
  assert.equal(obs.integrationResult.passed, true, "integration gate did not pass");
}

test("DST v0.5 contract #1: ABA fencing, P1-01 2x2 matrix, P1-02..05, P2-01..04, and half-open UDS durability", async (t) => {
  const tmpDir = shortTmpDir("ldst-v5-c1-"), sock = path.join(tmpDir, "d.sock"), dbPath = path.join(tmpDir, "loopd.sqlite");
  let daemon: DaemonHandle | null = null;
  try {
    daemon = await spawnDaemon(sock, dbPath, ["--sweep-interval-ms", "0"]);
    const c = await UdsRpcClient.connect(sock);
    const errReason = async (m: string, p: Record<string, unknown>, code: string, reason: string) => {
      assert.equal((await c.callErr(m, p, code)).details?.reason, reason, `${m} reason mismatch`);
    };
    try {
      await t.test("health & stats report Schema v5, trusted_local, NORMAL, sweep fields", async () => {
        const h = await c.callOk("system.health");
        assert.equal(Number(h.schema_version), 5); assert.equal(h.auth_mode, "trusted_local"); assert.equal(h.synchronous, "NORMAL");
        const st = await c.callOk("system.stats");
        assert.equal(st.synchronous, "NORMAL"); assert.equal(typeof st.sweep_errors, "number"); assert.equal("last_sweep_success_ms" in st, true);
      });

      await t.test("ABA fencing (t1 -> t2 -> t3) rejects stale same-owner mutations with LEASE_EXPIRED/LEASE_NOT_CURRENT", async () => {
        await c.callOk("goal.create", { id: "g-aba", title: "ABA", status: "active" });
        await c.callOk("task.add", { id: "t-aba", goal_id: "g-aba", title: "ABA", max_attempts: 5 });
        const acq = async (owner: string, ttl_ms: number) => Number(unwrapObj(await c.callOk("lease.acquire", { resource_key: "task:t-aba", owner, ttl_ms }), "lease").fencing_token);
        const t1 = await acq("owner-A", 80);
        await c.callOk("task.claim", { id: "t-aba", owner: "owner-A", fencing_token: t1 });
        await sleep(110); await c.callOk("lease.sweep_expired", { backoff_ms: 1 });
        const t2 = await acq("owner-B", 80); assert.equal(t2, t1 + 1);
        await sleep(110); await c.callOk("lease.sweep_expired", { backoff_ms: 1 });
        const t3 = await acq("owner-A", 5000); assert.equal(t3, t2 + 1);
        await c.callOk("task.claim", { id: "t-aba", owner: "owner-A", fencing_token: t3 });
        const turn3 = unwrapObj(await c.callOk("turn.begin", { goal_id: "g-aba", task_id: "t-aba", agent_id: "owner-A" }), "turn");
        for (const [m, p] of [
          ["lease.renew", { resource_key: "task:t-aba", owner: "owner-A", fencing_token: t1, ttl_ms: 5000 }],
          ["lease.release", { resource_key: "task:t-aba", owner: "owner-A", fencing_token: t1 }],
          ["task.complete", { id: "t-aba", owner: "owner-A", fencing_token: t1 }],
          ["turn.settle", { turn_id: turn3.id, effect_id: "eff-aba-stale", status: "completed", fencing_token: t1 }],
        ] as const) await errReason(m, p, "LEASE_EXPIRED", "LEASE_NOT_CURRENT");
        await c.callOk("turn.settle", { turn_id: turn3.id, effect_id: "eff-aba-ok", status: "completed", fencing_token: t3 });
        assert.equal(unwrapObj(await c.callOk("task.complete", { id: "t-aba", owner: "owner-A", fencing_token: t3 }), "task").status, "completed");
      });

      await t.test("P1-01 2x2 matrix (acquire vs sweep x exhausted vs retryable) yields identical state & keeps replacement grant", async () => {
        await c.callOk("goal.create", { id: "g-p101", title: "P1-01", status: "active" });
        await c.callOk("budget.configure", { goal_id: "g-p101", limit_units: 200 });
        const oldToks = new Map<string, number>();
        for (const [id, max] of [["t-acq-exh", 1], ["t-swp-exh", 1], ["t-acq-ret", 3], ["t-swp-ret", 3]] as const) {
          await c.callOk("task.add", { id, goal_id: "g-p101", title: id, max_attempts: max });
          const tok = Number(unwrapObj(await c.callOk("lease.acquire", { resource_key: `task:${id}`, owner: "wA", ttl_ms: 80 }), "lease").fencing_token);
          oldToks.set(id, tok);
          await c.callOk("task.claim", { id, owner: "wA", fencing_token: tok });
          await c.callOk("turn.begin", { id: `turn-${id}`, goal_id: "g-p101", task_id: id, agent_id: "wA" });
          await c.callOk("budget.admit", { goal_id: "g-p101", units: 15, reserve: true, effect_id: `res-${id}`, turn_id: `turn-${id}` });
        }
        await sleep(120);
        for (const [id, wantReason] of [["t-acq-exh", "TASK_NOT_PENDING"], ["t-acq-ret", "BACKOFF_ACTIVE"]] as const) {
          const newTok = Number(unwrapObj(await c.callOk("lease.acquire", { resource_key: `task:${id}`, owner: "wB", ttl_ms: 5000 }), "lease").fencing_token);
          assert.equal(newTok, oldToks.get(id)! + 1);
          await errReason("task.claim", { id, owner: "wB", fencing_token: newTok }, "CONFLICT", wantReason);
          await c.callOk("lease.renew", { resource_key: `task:${id}`, owner: "wB", fencing_token: newTok, ttl_ms: 5000 });
        }
        const sw = await c.callOk("lease.sweep_expired", { backoff_ms: 5000 });
        assert.deepEqual([...(sw.orphaned_turns as string[])].sort(), ["turn-t-swp-exh", "turn-t-swp-ret"]);

        const norm = (id: string) => withRoDb(dbPath, (db) => {
          const t = db.prepare("SELECT status, owner, last_owner, lease_fencing_token, attempt_count, not_before_ms FROM tasks WHERE id = ?").get(id) as Record<string, unknown>;
          const tr = db.prepare("SELECT status, failure_class FROM turns WHERE id = ?").get(`turn-${id}`) as Record<string, unknown>;
          const res = db.prepare("SELECT status FROM budget_reservations WHERE effect_id = ?").get(`res-${id}`) as { status: string };
          const u = Number((db.prepare("SELECT COALESCE(SUM(units), 0) AS u FROM budget_entries WHERE turn_id = ? AND voided = 0").get(`turn-${id}`) as { u: number }).u);
          const l = db.prepare("SELECT owner, fencing_token, expires_at_ms > 0 AS live FROM leases WHERE resource_key = ?").get(`task:${id}`) as { owner: string | null; fencing_token: number; live: number };
          return {
            core: { status: t.status, owner: t.owner, lastOwner: t.last_owner, fence: t.lease_fencing_token, attempts: Number(t.attempt_count), hasBackoff: Number(t.not_before_ms) > 0, turnStatus: tr.status, turnFc: tr.failure_class, resStatus: res.status, u },
            lease: { owner: l.owner, fence: Number(l.fencing_token), live: Number(l.live) },
          };
        });
        const [acqExh, swpExh, acqRet, swpRet] = [norm("t-acq-exh"), norm("t-swp-exh"), norm("t-acq-ret"), norm("t-swp-ret")];
        assert.deepEqual(acqExh.core, swpExh.core);
        assert.deepEqual(acqRet.core, swpRet.core);
        for (const [id, cell, wantStatus, wantBackoff, wantLease] of [
          ["t-acq-exh", acqExh, "failed", false, { owner: "wB", fence: oldToks.get("t-acq-exh")! + 1, live: 1 }],
          ["t-swp-exh", swpExh, "failed", false, { owner: null, fence: oldToks.get("t-swp-exh")!, live: 0 }],
          ["t-acq-ret", acqRet, "pending", true, { owner: "wB", fence: oldToks.get("t-acq-ret")! + 1, live: 1 }],
          ["t-swp-ret", swpRet, "pending", true, { owner: null, fence: oldToks.get("t-swp-ret")!, live: 0 }],
        ] as const) {
          assert.deepEqual(cell.core, { status: wantStatus, owner: null, lastOwner: "wA", fence: null, attempts: 1, hasBackoff: wantBackoff, turnStatus: "outcome_unknown", turnFc: "lease_expired", resStatus: "settled", u: 15 }, `${id} core mismatch`);
          assert.deepEqual(cell.lease, wantLease, `${id} lease mismatch`);
        }
        assert.equal(Number(unwrapObj(await c.callOk("budget.status", { goal_id: "g-p101" }), "budget").spent_units), 60);
      });

      await t.test("P1-02: per-exit atomic cleanup (wait/requeue/fail-false/fail-true), RUNNING_TURN, CLAIM_ACTIVE & unknown debit", async () => {
        await c.callOk("goal.create", { id: "g-p102", title: "P1-02", status: "active" });
        await c.callOk("budget.configure", { goal_id: "g-p102", limit_units: 200 });
        const prep = async (id: string, max = 3) => {
          await c.callOk("task.add", { id, goal_id: "g-p102", title: id, max_attempts: max });
          const tok = Number(unwrapObj(await c.callOk("lease.acquire", { resource_key: `task:${id}`, owner: "w1", ttl_ms: 5000 }), "lease").fencing_token);
          await c.callOk("task.claim", { id, owner: "w1", fencing_token: tok });
          const tid = `turn-${id}`;
          await c.callOk("turn.begin", { id: tid, goal_id: "g-p102", task_id: id, agent_id: "w1" });
          await c.callOk("budget.admit", { goal_id: "g-p102", units: 10, reserve: true, effect_id: `res-${id}`, turn_id: tid });
          return { tok, tid };
        };
        const assertCoop = (id: string, taskSt: string, fc: string) => withRoDb(dbPath, (db) => {
          const tRow = db.prepare("SELECT status, owner, lease_fencing_token FROM tasks WHERE id = ?").get(id) as Record<string, unknown>;
          const tr = db.prepare("SELECT status, failure_class FROM turns WHERE id = ?").get(`turn-${id}`) as Record<string, unknown>;
          const res = db.prepare("SELECT status FROM budget_reservations WHERE effect_id = ?").get(`res-${id}`) as { status: string };
          const liveLease = Number((db.prepare("SELECT COUNT(*) AS n FROM leases WHERE resource_key = ? AND owner IS NOT NULL AND expires_at_ms > 0").get(`task:${id}`) as { n: number }).n);
          assert.equal(tRow.status, taskSt); assert.equal(tRow.owner, null); assert.equal(tRow.lease_fencing_token, null);
          assert.equal(tr.status, "failed"); assert.equal(tr.failure_class, fc); assert.equal(res.status, "released"); assert.equal(liveLease, 0);
        });

        const gWait = await prep("t-p102-wait");
        await errReason("task.complete", { id: "t-p102-wait", owner: "w1", fencing_token: gWait.tok }, "CONFLICT", "RUNNING_TURN");
        await errReason("lease.release", { resource_key: "task:t-p102-wait", owner: "w1", fencing_token: gWait.tok }, "CONFLICT", "CLAIM_ACTIVE");
        await c.callOk("task.wait", { id: "t-p102-wait", status: "waiting_human", owner: "w1", fencing_token: gWait.tok });
        assertCoop("t-p102-wait", "waiting_human", "task_wait");

        const gReq = await prep("t-p102-req");
        await c.callOk("task.requeue", { id: "t-p102-req", owner: "w1", fencing_token: gReq.tok });
        assertCoop("t-p102-req", "pending", "task_requeue");

        const gF1 = await prep("t-p102-f1", 1);
        await c.callOk("task.fail", { id: "t-p102-f1", owner: "w1", fencing_token: gF1.tok, auto_requeue: false, failure_class: "fatal" });
        assertCoop("t-p102-f1", "failed", "task_fail");

        const gF2 = await prep("t-p102-f2", 3);
        await c.callOk("task.fail", { id: "t-p102-f2", owner: "w1", fencing_token: gF2.tok, auto_requeue: true, failure_class: "retryable" });
        assertCoop("t-p102-f2", "pending", "task_fail");
        assert.equal(Number(unwrapObj(await c.callOk("budget.status", { goal_id: "g-p102" }), "budget").spent_units), 0);

        const gUnk = await prep("t-p102-unk", 1);
        await c.callOk("turn.settle", { turn_id: gUnk.tid, effect_id: "eff-unk-1", status: "outcome_unknown", failure_class: "rpc_outcome_unknown", fencing_token: gUnk.tok });
        const bUnkPre = unwrapObj(await c.callOk("budget.status", { goal_id: "g-p102" }), "budget");
        assert.equal(Number(bUnkPre.spent_units), 10); assert.equal(Number(bUnkPre.reserved_units), 0);
        withRoDb(dbPath, (db) => assert.equal((db.prepare("SELECT status FROM budget_reservations WHERE effect_id = ?").get("res-t-p102-unk") as { status: string }).status, "settled"));
        await c.callOk("task.fail", { id: "t-p102-unk", owner: "w1", fencing_token: gUnk.tok, auto_requeue: false });
        assert.equal(Number(unwrapObj(await c.callOk("budget.status", { goal_id: "g-p102" }), "budget").spent_units), 10);
        withRoDb(dbPath, (db) => assert.equal((db.prepare("SELECT status FROM budget_reservations WHERE effect_id = ?").get("res-t-p102-unk") as { status: string }).status, "settled"));
      });

      await t.test("P1-03..05 & P2-01..04: zero-mutation exhaustion, 3 block targets, isolated version CAS, paused/waiting_human & atomic human-decision", async () => {
        await c.callOk("goal.create", { id: "g-misc", title: "Contracts", status: "active" });
        await c.callOk("budget.configure", { goal_id: "g-misc", limit_units: 100 });

        await c.callOk("task.add", { id: "t-exh", goal_id: "g-misc", title: "Exh", max_attempts: 1 });
        const tokExh = Number(unwrapObj(await c.callOk("lease.acquire", { resource_key: "task:t-exh", owner: "w1", ttl_ms: 5000 }), "lease").fencing_token);
        await c.callOk("task.claim", { id: "t-exh", owner: "w1", fencing_token: tokExh });
        const snapGoalDb = () => withRoDb(dbPath, (db) => ({
          tasks: (db.prepare("SELECT id, status, owner, last_owner, lease_fencing_token, attempt_count, version FROM tasks WHERE goal_id = ? ORDER BY id").all("g-misc") as Array<Record<string, unknown>>).map((r) => ({ ...r })),
          leases: (db.prepare("SELECT resource_key, owner, fencing_token, expires_at_ms > 0 AS live FROM leases WHERE resource_key LIKE 'task:t-%' ORDER BY resource_key").all() as Array<Record<string, unknown>>).map((r) => ({ ...r })),
          turns: (db.prepare("SELECT id, status, failure_class FROM turns WHERE goal_id = ? ORDER BY id").all("g-misc") as Array<Record<string, unknown>>).map((r) => ({ ...r })),
          res: (db.prepare("SELECT effect_id, status FROM budget_reservations WHERE goal_id = ? ORDER BY effect_id").all("g-misc") as Array<Record<string, unknown>>).map((r) => ({ ...r })),
          deps: (db.prepare("SELECT d.task_id, d.depends_on_id FROM task_deps d JOIN tasks t ON t.id = d.task_id WHERE t.goal_id = ? ORDER BY d.task_id, d.depends_on_id").all("g-misc") as Array<Record<string, unknown>>).map((r) => ({ ...r })),
          maxSeq: Number((db.prepare("SELECT COALESCE(MAX(seq), 0) AS m FROM ledger_events WHERE goal_id = ?").get("g-misc") as { m: number }).m),
        }));
        const beforeExh = snapGoalDb();
        await errReason("task.requeue", { id: "t-exh", owner: "w1", fencing_token: tokExh }, "CONFLICT", "ATTEMPTS_EXHAUSTED");
        assert.deepEqual(snapGoalDb(), beforeExh);
        const resetT = unwrapObj(await c.callOk("task.requeue", { id: "t-exh", owner: "w1", fencing_token: tokExh, reset_attempts: true }), "task");
        assert.equal(resetT.status, "pending"); assert.equal(Number(resetT.attempt_count), 0);
        const tokReset = Number(unwrapObj(await c.callOk("lease.acquire", { resource_key: "task:t-exh", owner: "w-reset", ttl_ms: 5000 }), "lease").fencing_token);
        assert.equal(Number(unwrapObj(await c.callOk("task.claim", { id: "t-exh", owner: "w-reset", fencing_token: tokReset }), "task").attempt_count), 1);
        await c.callOk("task.complete", { id: "t-exh", owner: "w-reset", fencing_token: tokReset });

        await c.callOk("task.add", { id: "t-clm", goal_id: "g-misc", title: "Clm" });
        await c.callOk("task.claim", { id: "t-clm", owner: "w1" });
        await c.callOk("task.add", { id: "t-fail-sup", goal_id: "g-misc", title: "Fail", max_attempts: 1 });
        const tokFs = Number(unwrapObj(await c.callOk("lease.acquire", { resource_key: "task:t-fail-sup", owner: "author-1", ttl_ms: 5000 }), "lease").fencing_token);
        await c.callOk("task.claim", { id: "t-fail-sup", owner: "author-1", fencing_token: tokFs });
        await c.callOk("task.fail", { id: "t-fail-sup", owner: "author-1", fencing_token: tokFs, auto_requeue: false });
        withRoDb(dbPath, (db) => {
          const r = db.prepare("SELECT status, owner, last_owner, lease_fencing_token FROM tasks WHERE id = ?").get("t-fail-sup") as Record<string, unknown>;
          assert.equal(r.status, "failed"); assert.equal(r.owner, null); assert.equal(r.lease_fencing_token, null); assert.equal(r.last_owner, "author-1");
        });
        await c.callOk("verify.register_gate", { id: "g-indep-fail", goal_id: "g-misc", name: "indep", task_id: "t-fail-sup", require_independent_reviewer: true });
        await errReason("verify.record_result", { gate_id: "g-indep-fail", passed: true, actor: "author-1" }, "GATE_FAILED", "SELF_REVIEW_FORBIDDEN");

        for (const [tid, st] of [["t-clm", "claimed"], ["t-exh", "completed"], ["t-fail-sup", "failed"]] as const) {
          const badId = `t-badblk-${st}`, beforeBlk = snapGoalDb();
          const e = await c.callErr("task.add", { id: badId, goal_id: "g-misc", title: badId, blocks: [tid] }, "CONFLICT");
          assert.equal(e.details?.reason, "BLOCK_TARGET_NOT_PENDING"); assert.equal(e.details?.status, st);
          assert.deepEqual(snapGoalDb(), beforeBlk, `rejected blocks ${st} mutated DB`);
        }

        await c.callOk("task.add", { id: "t-pnd", goal_id: "g-misc", title: "Pending" });
        const pndV0 = Number(unwrapObj(await c.callOk("task.get", { id: "t-pnd" }), "task").version);
        await c.callOk("task.add", { id: "t-okblk", goal_id: "g-misc", title: "Blk", blocks: ["t-pnd"] });
        assert.equal(Number(unwrapObj(await c.callOk("task.get", { id: "t-pnd" }), "task").version), pndV0 + 1);
        await errReason("task.complete", { id: "t-pnd" }, "CONFLICT", "DEPENDENCIES_UNSATISFIED");
        await c.callOk("task.claim", { id: "t-okblk", owner: "w1" }); await c.callOk("task.complete", { id: "t-okblk", owner: "w1" });
        await c.callErr("task.claim", { id: "t-pnd", owner: "w1", expected_version: pndV0 }, "CONFLICT");
        await c.callErr("task.complete", { id: "t-pnd", expected_version: pndV0 }, "CONFLICT");

        await c.callOk("task.supersede", { id: "t-fail-sup", new_task_id: "t-fail-sup-v2", title: "Repl" });
        const dsErr = await c.callErr("task.add", { id: "t-dep-old", goal_id: "g-misc", title: "Dep", depends_on: ["t-fail-sup"] }, "CONFLICT");
        assert.equal(dsErr.details?.reason, "DEPENDENCY_SUPERSEDED"); assert.equal(dsErr.details?.superseded_by, "t-fail-sup-v2");

        const readyBefore = ((await c.callOk("task.list", { goal_id: "g-misc", ready_only: true })).tasks as Array<{ id: string }>).map((x) => x.id);
        const snapReadyBefore = ((await c.callOk("board.snapshot", { goal_id: "g-misc" })).tasks as { ready_ids: string[] }).ready_ids;
        assert.ok(readyBefore.includes("t-pnd") && snapReadyBefore.includes("t-pnd"));

        await c.callOk("turn.begin", { id: "turn-inflight", goal_id: "g-misc", task_id: "t-clm", agent_id: "w1" });
        await c.callOk("budget.admit", { goal_id: "g-misc", units: 12, reserve: true, effect_id: "res-ok-live", turn_id: "turn-inflight" });

        for (const nonRun of ["paused", "waiting_human"] as const) {
          if (nonRun === "waiting_human") await c.callOk("goal.transition", { id: "g-misc", to_status: "active" });
          await c.callOk("goal.transition", { id: "g-misc", to_status: nonRun });
          assert.equal(((await c.callOk("task.list", { goal_id: "g-misc", ready_only: true })).tasks as unknown[]).length, 0);
          assert.equal(((await c.callOk("board.snapshot", { goal_id: "g-misc" })).tasks as { ready_ids: unknown[] }).ready_ids.length, 0);
          const ce = await c.callErr("task.claim", { id: "t-pnd", owner: "w2" }, "CONFLICT");
          assert.equal(ce.details?.reason, "GOAL_NOT_RUNNABLE"); assert.equal(ce.details?.status, nonRun);
          const be = await c.callErr("turn.begin", { goal_id: "g-misc", agent_id: "w2" }, "CONFLICT");
          assert.equal(be.details?.reason, "GOAL_NOT_RUNNABLE"); assert.equal(be.details?.status, nonRun);
        }

        await c.callOk("goal.transition", { id: "g-misc", to_status: "active" });
        await c.callOk("goal.transition", { id: "g-misc", to_status: "paused" });
        await c.callOk("verify.register_gate", { id: "hg-paused", goal_id: "g-misc", name: "hg", kind: "human" });
        const snapDec = () => withRoDb(dbPath, (db) => ({
          goal: { ...(db.prepare("SELECT status, version FROM goals WHERE id = ?").get("g-misc") as Record<string, unknown>) },
          vres: Number((db.prepare("SELECT COUNT(*) AS n FROM verifier_results WHERE goal_id = ?").get("g-misc") as { n: number }).n),
          seq: Number((db.prepare("SELECT COALESCE(MAX(seq), 0) AS m FROM ledger_events WHERE goal_id = ?").get("g-misc") as { m: number }).m),
        }));
        const beforeDec = snapDec();
        await errReason("verify.decide_human", { gate_id: "hg-paused", decision: "reject", actor: "lead", effect_id: "eff-h-illegal" }, "CONFLICT", "ILLEGAL_GOAL_TRANSITION");
        assert.deepEqual(snapDec(), beforeDec);

        await c.callOk("turn.settle", { turn_id: "turn-inflight", effect_id: "eff-inflight-done", status: "completed" });
        await c.callOk("task.complete", { id: "t-clm", owner: "w1" });
        assert.equal((await c.callOk("budget.admit", { goal_id: "g-misc", units: 12, reserve: true, effect_id: "res-ok-live", turn_id: "turn-inflight" })).replayed, true);
        await errReason("budget.admit", { goal_id: "g-misc", units: 5, reserve: true, effect_id: "res-late-new", turn_id: "turn-inflight" }, "CONFLICT", "TURN_NOT_RUNNING");
      });

      await t.test("Half-open UDS: pipelined write + reads drain before EOF and persist durably in SQLite", async () => {
        const raw = await new Promise<string>((resolve, reject) => {
          const client = net.createConnection(sock); let buf = "";
          const timer = setTimeout(() => { client.destroy(); reject(new Error("half-open timeout")); }, 5000);
          client.setEncoding("utf8");
          client.on("data", (ch: string) => { buf += ch; });
          client.on("error", (e) => { clearTimeout(timer); reject(e); });
          client.on("end", () => { clearTimeout(timer); resolve(buf); });
          client.on("connect", () => client.end([
            JSON.stringify({ id: "ho-1", method: "goal.create", params: { id: "g-half-open", title: "Half-open" } }),
            JSON.stringify({ id: "ho-2", method: "system.health", params: {} }),
            JSON.stringify({ id: "ho-3", method: "system.stats", params: {} }),
          ].join("\n") + "\n"));
        });
        const lines = raw.trim().split("\n").filter(Boolean).map((l) => JSON.parse(l) as { id: string; ok: boolean });
        assert.deepEqual(lines.map((r) => r.id).sort(), ["ho-1", "ho-2", "ho-3"]);
        assert.ok(lines.every((r) => r.ok === true));
        withRoDb(dbPath, (db) => assert.equal((db.prepare("SELECT id FROM goals WHERE id = ?").get("g-half-open") as { id: string } | undefined)?.id, "g-half-open"));
      });
    } finally { c.close(); }
  } finally { await stopDaemon(sock, daemon); safeRmDir(tmpDir); }
});

test("DST v0.5 contract #2: --auth-mode enforce startup guard, protected reads, scope/forged-actor matrix, rotation & zero-mutation rejections", async () => {
  const tmpDir = shortTmpDir("ldst-v5-auth-"), sock = path.join(tmpDir, "d.sock"), dbPath = path.join(tmpDir, "loopd.sqlite");
  let daemon: DaemonHandle | null = null;
  try {
    assertAppExit(await spawnProc(process.execPath, [DAEMON_ENTRY, "--socket", sock, "--db", dbPath, "--auth-mode", "enforce", "--no-pid-file"]), 2, "missing admin token");
    assert.equal(existsSync(dbPath), false); assert.equal(existsSync(sock), false);
    assertAppExit(await spawnProc(process.execPath, [DAEMON_ENTRY, "--socket", sock, "--db", dbPath, "--auth-mode", "enforce", "--admin-token", "0".repeat(64), "--no-pid-file"]), 2, "all-zero admin token");

    daemon = await spawnDaemon(sock, dbPath, ["--sweep-interval-ms", "0"]);
    let trustedLocalTok = "";
    { const tl = await UdsRpcClient.connect(sock); try { trustedLocalTok = String((await tl.callOk("auth.lease", { principal: "pre-upgrade", scopes: ["worker"], ttl_ms: 600_000 })).lease_token); } finally { tl.close(); } }
    await stopDaemon(sock, daemon);

    daemon = await spawnDaemon(sock, dbPath, ["--sweep-interval-ms", "0", "--auth-mode", "enforce", "--admin-token", ADMIN_TOKEN, "--sync", "full"]);
    const anon = await UdsRpcClient.connect(sock), admin = await UdsRpcClient.connect(sock, { authToken: ADMIN_TOKEN });
    try {
      const h = await anon.callOk("system.health");
      assert.equal(h.auth_mode, "enforce"); assert.equal(h.synchronous, "FULL"); assert.equal(Number(h.schema_version), 5);
      await admin.callErr("system.stats", { auth_token: ADMIN_TOKEN }, "INVALID_ARGUMENT");

      const mint = async (principal: string, scopes: string[], ttl_ms = 300_000) => String((await admin.callOk("auth.lease", { principal, scopes, ttl_ms })).lease_token);
      const [intTok, wATok1, wRevTok, revBTok, shortTok] = await Promise.all([
        mint("int-1", ["integrator"]), mint("worker-a", ["worker"]), mint("worker-rev", ["worker", "reviewer"]), mint("reviewer-b", ["reviewer"]), mint("ephem", ["worker"], 60),
      ]);
      const [intC, wAC, wRevC, revBC] = await Promise.all([intTok, wATok1, wRevTok, revBTok].map((authToken) => UdsRpcClient.connect(sock, { authToken })));
      try {
        await intC.callOk("goal.create", { id: "g-enf", title: "Enforced", status: "active" });
        await admin.callOk("budget.configure", { goal_id: "g-enf", limit_units: 100 });
        await intC.callOk("task.add", { id: "t-enf-a", goal_id: "g-enf", title: "A" });
        await intC.callOk("task.add", { id: "t-enf-rev", goal_id: "g-enf", title: "Rev" });
        await intC.callOk("verify.register_gate", { id: "gate-enf", goal_id: "g-enf", task_id: "t-enf-rev", name: "indep", require_independent_reviewer: true });

        assert.equal((await anon.callErr("system.stats", {}, "UNAUTHENTICATED", 5000, "loopd_lease_deadbeef")).details?.reason, "INVALID_CREDENTIAL");
        assert.equal((await anon.callErr("system.stats", {}, "UNAUTHENTICATED", 5000, trustedLocalTok)).details?.reason, "INVALID_CREDENTIAL");

        const tokR = Number(unwrapObj(await wRevC.callOk("lease.acquire", { resource_key: "task:t-enf-rev", ttl_ms: 5000 }), "lease").fencing_token);
        await wRevC.callOk("task.claim", { id: "t-enf-rev", fencing_token: tokR });
        await wRevC.callOk("task.complete", { id: "t-enf-rev", fencing_token: tokR });

        const snapAuth = () => withRoDb(dbPath, (db) => ({
          seq: Number((db.prepare("SELECT COALESCE(MAX(seq), 0) AS m FROM ledger_events").get() as { m: number }).m),
          vres: Number((db.prepare("SELECT COUNT(*) AS n FROM verifier_results").get() as { n: number }).n),
          gates: Number((db.prepare("SELECT COUNT(*) AS n FROM verifier_gates").get() as { n: number }).n),
        }));
        const beforeRej = snapAuth();
        for (const [m, p] of [
          ["auth.lease", { principal: "x", scopes: ["worker"] }], ["auth.revoke", { principal: "worker-rev" }],
          ["system.shutdown", {}], ["verify.register_gate", { id: "g-bad", goal_id: "g-enf", name: "x" }],
          ["verify.record_result", { gate_id: "gate-enf", passed: true }],
        ] as const) assert.equal((await wAC.callErr(m, p, "PERMISSION_DENIED")).details?.reason, "SCOPE_REQUIRED");
        assert.equal((await wAC.callErr("lease.acquire", { resource_key: "task:t-enf-a", owner: "spoofed", ttl_ms: 5000 }, "PERMISSION_DENIED")).details?.reason, "PRINCIPAL_MISMATCH");
        assert.equal((await revBC.callErr("verify.record_result", { gate_id: "gate-enf", passed: true, actor: "forged-rev" }, "PERMISSION_DENIED")).details?.reason, "PRINCIPAL_MISMATCH");
        assert.equal((await wRevC.callErr("verify.record_result", { gate_id: "gate-enf", passed: true, allow_self_review: true }, "GATE_FAILED")).details?.reason, "SELF_REVIEW_FORBIDDEN");
        assert.deepEqual(snapAuth(), beforeRej);
        await wRevC.callOk("task.list", { goal_id: "g-enf" });

        const lA = unwrapObj(await wAC.callOk("lease.acquire", { resource_key: "task:t-enf-a", ttl_ms: 5000 }), "lease");
        assert.equal(lA.owner, "worker-a");
        assert.equal(unwrapObj(await wAC.callOk("task.claim", { id: "t-enf-a", fencing_token: Number(lA.fencing_token) }), "task").owner, "worker-a");
        const okRev = await revBC.callOk("verify.record_result", { gate_id: "gate-enf", passed: true });
        assert.equal(okRev.actor ?? unwrapObj(okRev, "result").actor, "reviewer-b");

        // ALL 14 protected reads reject anonymous with UNAUTHENTICATED/INVALID_CREDENTIAL and pass authenticated!
        await wAC.callOk("board.register", { goal_id: "g-enf", agent_id: "worker-a", role: "worker", channels: ["main"] });
        for (const [m, p] of [
          ["system.stats", {}], ["goal.get", { id: "g-enf" }], ["goal.list", {}], ["task.get", { id: "t-enf-a" }],
          ["task.list", { goal_id: "g-enf" }], ["turn.recover", { goal_id: "g-enf" }], ["turn.ledger", { goal_id: "g-enf" }],
          ["turn.watch", { goal_id: "g-enf", after_seq: 999999, timeout_ms: 1 }], ["budget.status", { goal_id: "g-enf" }],
          ["verify.list_results", { goal_id: "g-enf" }], ["verify.evaluate", { goal_id: "g-enf" }],
          ["board.read", { goal_id: "g-enf", channel: "main" }],
          ["board.watch", { goal_id: "g-enf", agent_id: "worker-a", channels: ["main"], after_seq: 999999, timeout_ms: 1 }],
          ["board.snapshot", { goal_id: "g-enf" }],
        ] as const) {
          assert.equal((await anon.callErr(m, p, "UNAUTHENTICATED")).details?.reason, "INVALID_CREDENTIAL", `anon ${m}`);
          await wAC.callOk(m, p);
        }

        await wAC.callOk("budget.spend", { goal_id: "g-enf", effect_id: "eff-enf-wA", units: 7 });
        assert.equal((await wRevC.callErr("budget.spend", { goal_id: "g-enf", effect_id: "eff-enf-wA", units: 7 }, "PERMISSION_DENIED")).details?.reason, "RECEIPT_PRINCIPAL_MISMATCH");
        const wATok2 = await mint("worker-a", ["worker"]);
        await wAC.callErr("budget.spend", { goal_id: "g-enf", effect_id: "eff-enf-wA", units: 7 }, "UNAUTHENTICATED");
        assert.equal((await admin.callOk("budget.spend", { goal_id: "g-enf", effect_id: "eff-enf-wA", units: 7 }, 5000, wATok2)).replayed, true);
        await admin.callOk("auth.revoke", { principal: "worker-a" });
        await admin.callErr("budget.spend", { goal_id: "g-enf", effect_id: "eff-enf-wA", units: 7 }, "UNAUTHENTICATED", 5000, wATok2);
        await admin.callErr("auth.revoke", { principal: "no-such" }, "NOT_FOUND");
        await sleep(90);
        await admin.callErr("system.stats", {}, "UNAUTHENTICATED", 5000, shortTok);
      } finally { intC.close(); wAC.close(); wRevC.close(); revBC.close(); }
    } finally { anon.close(); admin.close(); }
  } finally { await stopDaemon(sock, daemon, ADMIN_TOKEN); safeRmDir(tmpDir); }
});

test("DST v0.5 contract #3: non-compositional Candidate Delivery Barrier, lower-timestamp/higher-rowid ordering & recorded-proof negative control", async () => {
  const tmpDir = shortTmpDir("ldst-v5-deliv-"), sock = path.join(tmpDir, "d.sock"), dbPath = path.join(tmpDir, "loopd.sqlite"), repoDir = path.join(tmpDir, "repo");
  let daemon: DaemonHandle | null = null;
  try {
    initGitRepo(repoDir, "lib.mjs", "export const coreFn = () => 1;\nexport const legacyFn = () => 42;\n");
    writeFileSync(path.join(repoDir, "check.mjs"), 'import { readdirSync } from "node:fs"; import { pathToFileURL } from "node:url"; for (const f of readdirSync(".").filter((x) => x.startsWith("feat_") && x.endsWith(".mjs")).sort()) { const m = await import(pathToFileURL(f).href); if (typeof m.run !== "function" || m.run() <= 0) process.exit(1); }\n');
    git(repoDir, ["add", "check.mjs"]); git(repoDir, ["commit", "-q", "-m", "verifier"]);
    const baseReal = git(repoDir, ["rev-parse", "HEAD"]);
    const runV = async () => assertAppExit(await spawnProc(process.execPath, [path.join(repoDir, "check.mjs")], { cwd: repoDir }), undefined, "verifier") === 0;
    assert.equal(await runV(), true);

    const mkCommit = (branch: string, from: string, file: string, content: string, add = false) => {
      git(repoDir, ["checkout", "-q", "-b", branch, from]);
      writeFileSync(path.join(repoDir, file), content);
      if (add) git(repoDir, ["add", file]);
      git(repoDir, ["commit", "-q", "-am", branch]);
      return git(repoDir, ["rev-parse", "HEAD"]);
    };
    const shaA = mkCommit("branch-a", baseReal, "lib.mjs", "export const coreFn = () => 1;\n");
    assert.equal(await runV(), true);
    const shaC = mkCommit("branch-c", baseReal, "feat_c.mjs", 'import { legacyFn } from "./lib.mjs"; export const run = () => legacyFn();\n', true);
    assert.equal(await runV(), true);
    git(repoDir, ["checkout", "-q", "-b", "integ-broken", shaA]);
    git(repoDir, ["merge", "-q", "--no-ff", "-m", "M", shaC]);
    const shaM = git(repoDir, ["rev-parse", "HEAD"]);
    assert.equal(await runV(), false);
    const shaMOther = mkCommit("integ-other", shaM, "feat_c.mjs", 'import { coreFn } from "./lib.mjs"; export const run = () => coreFn() + 1;\n');
    assert.equal(await runV(), true);
    const shaMFixed = mkCommit("integ-fixed", shaM, "feat_c.mjs", 'import { coreFn } from "./lib.mjs"; export const run = () => coreFn();\n');
    assert.equal(await runV(), true);

    const repoId = "local/noncomp", ver = "tests-v1", sourceSet = [{ task_id: "task-a", candidate_sha: shaA }, { task_id: "task-c", candidate_sha: shaC }];
    const mkCand = (sha: string, label: string, integ = false) => ({ repo_id: repoId, base_sha: baseReal, candidate_sha: sha, artifact_digest: mkDig(label), verifier_version: ver, ...(integ ? { integration_of: sourceSet } : {}) });
    const candA = mkCand(shaA, "A"), candC = mkCand(shaC, "C"), candM = mkCand(shaM, "M", true), candMOther = mkCand(shaMOther, "M_other", true), candMFixed = mkCand(shaMFixed, "M_fixed", true);

    daemon = await spawnDaemon(sock, dbPath, ["--sweep-interval-ms", "0"]);
    const c = await UdsRpcClient.connect(sock);
    const goalId = "g-deliv";
    const completeParams = (cand: Record<string, unknown>, extra: Record<string, unknown> = {}) => ({ id: goalId, to_status: "completed", expected_base_sha: baseReal, expected_subject_sha: cand.candidate_sha, candidate: cand, ...extra });
    const recParams = (gate_id: string, cand: Record<string, unknown>, passed: boolean, extra: Record<string, unknown> = {}) => ({ gate_id, passed, actor: "reviewer-1", subject_sha: cand.candidate_sha, candidate: cand, artifact_refs: [`artifact://sha256/${cand.artifact_digest}`], ...extra });
    const expectGate = async (m: string, p: Record<string, unknown>, reason: string) => assert.equal((await c.callErr(m, p, "GATE_FAILED")).details?.reason, reason);

    try {
      await c.callOk("goal.create", { id: goalId, title: "Delivery", status: "active" });
      for (const [gid, tid] of [["gate-task-a", "task-a"], ["gate-task-c", "task-c"]] as const) {
        await c.callOk("task.add", { id: tid, goal_id: goalId, title: tid });
        await c.callOk("verify.register_gate", { id: gid, goal_id: goalId, task_id: tid, name: gid, kind: "automated", required: true, require_independent_reviewer: true, spec: { delivery: { scope: "task", repo_id: repoId, expected_base_sha: baseReal, verifier_version: ver } } });
      }
      await c.callOk("task.claim", { id: "task-a", owner: "builder-a" });
      await expectGate("task.complete", { id: "task-a", owner: "builder-a" }, "CANDIDATE_REQUIRED");
      await c.callOk("task.complete", { id: "task-a", owner: "builder-a", candidate: candA });
      await c.callOk("task.claim", { id: "task-c", owner: "builder-c" });
      await c.callOk("task.complete", { id: "task-c", owner: "builder-c", candidate: candC });
      await c.callOk("verify.record_result", recParams("gate-task-a", candA, true));
      await c.callOk("verify.record_result", recParams("gate-task-c", candC, true));
      await c.callOk("goal.transition", { id: goalId, to_status: "verifying" });

      await expectGate("goal.transition", completeParams(candM), "INTEGRATION_GATE_REQUIRED");
      await c.callOk("verify.register_gate", { id: "gate-integ", goal_id: goalId, name: "integ", kind: "automated", required: true, spec: { delivery: { scope: "integration", repo_id: repoId, expected_base_sha: baseReal, verifier_version: ver } } });
      await expectGate("verify.evaluate", { goal_id: goalId, expected_base_sha: baseReal, expected_subject_sha: shaM, candidate: candM, strict: false }, "RESULT_MISSING");
      await expectGate("goal.transition", { id: goalId, to_status: "completed" }, "DELIVERY_INPUT_REQUIRED");
      await expectGate("goal.transition", completeParams(candM, { expected_base_sha: "f".repeat(40) }), "BASE_MISMATCH");
      await expectGate("goal.transition", completeParams(candM, { expected_subject_sha: shaA }), "SUBJECT_MISMATCH");
      await expectGate("goal.transition", completeParams({ ...candM, integration_of: [{ task_id: "task-a", candidate_sha: shaA }] }), "INPUTS_MISMATCH");
      await expectGate("verify.record_result", recParams("gate-integ", candM, true, { artifact_refs: [`artifact://sha256/${candA.artifact_digest}`] }), "ARTIFACT_MISMATCH");
      await expectGate("verify.record_result", recParams("gate-integ", { ...candM, verifier_version: "wrong-v2" }, true), "VERIFIER_MISMATCH");

      await c.callOk("verify.record_result", recParams("gate-integ", candMOther, true));
      await c.callErr("goal.transition", completeParams(candM), "GATE_FAILED");
      await c.callOk("verify.record_result", recParams("gate-integ", candM, false));
      await expectGate("verify.evaluate", { goal_id: goalId, expected_base_sha: baseReal, expected_subject_sha: shaM, candidate: candM, strict: false }, "RESULT_FAILED");
      await expectGate("goal.transition", completeParams(candM), "RESULT_FAILED");

      // Human-decision path cannot bypass failing delivery completion barrier!
      await c.callOk("verify.register_gate", { id: "gate-hb", goal_id: goalId, name: "hb", kind: "human", required: false });
      assert.equal(unwrapObj(await c.callOk("verify.decide_human", { gate_id: "gate-hb", decision: "approve", actor: "lead", effect_id: "eff-hb-1" }), "goal").status, "verifying");
      await expectGate("goal.transition", completeParams(candM), "RESULT_FAILED");

      // Isolated artifact_digest mismatch on verify.evaluate & goal.transition!
      await c.callOk("verify.record_result", recParams("gate-integ", candMFixed, true));
      assert.equal((await c.callOk("verify.evaluate", { goal_id: goalId, expected_base_sha: baseReal, expected_subject_sha: shaMFixed, candidate: candMFixed, strict: true })).passed, true);
      const wrongDig = { ...candMFixed, artifact_digest: mkDig("wrong") };
      await expectGate("verify.evaluate", { goal_id: goalId, expected_base_sha: baseReal, expected_subject_sha: shaMFixed, candidate: wrongDig, strict: true }, "ARTIFACT_MISMATCH");
      await expectGate("goal.transition", completeParams(wrongDig), "ARTIFACT_MISMATCH");

      // Intervening negative invalidates prior green evaluate; final pass completes atomically; late mutation -> GOAL_TERMINAL!
      await c.callOk("verify.record_result", recParams("gate-integ", candMFixed, false));
      await expectGate("goal.transition", completeParams(candMFixed), "RESULT_FAILED");
      await c.callOk("verify.record_result", recParams("gate-integ", candMFixed, true));
      const done = await c.callOk("goal.transition", completeParams(candMFixed));
      assert.equal(unwrapObj(done, "goal").status, "completed"); assert.deepEqual(done.candidate, candMFixed);
      assert.equal((await c.callErr("verify.record_result", recParams("gate-integ", candMFixed, false), "CONFLICT")).details?.reason, "GOAL_TERMINAL");

      // Negative control (Sec 6.6): derive scope strictly from persisted verifier_gates.spec_json + verifier_results bindings!
      const latest = async (gid: string) => {
        const rpcRes = ((await c.callOk("verify.list_results", { goal_id: goalId, gate_id: gid, limit: 1 })).results as Array<Record<string, unknown>>)[0]!;
        return withRoDb(dbPath, (db) => {
          const gRow = db.prepare("SELECT id, spec_json FROM verifier_gates WHERE id = ?").get(gid) as { id: string; spec_json: string };
          const rRow = db.prepare("SELECT id, gate_id, subject_sha, passed FROM verifier_results WHERE gate_id = ? ORDER BY rowid DESC LIMIT 1").get(gid) as { id: string; gate_id: string; subject_sha: string; passed: number };
          assert.equal(rRow.gate_id, gRow.id);
          assert.equal(rpcRes.id, rRow.id);
          assert.equal(rpcRes.subject_sha, rRow.subject_sha);
          const spec = JSON.parse(gRow.spec_json) as { delivery?: { scope?: string } };
          assert.ok(spec.delivery?.scope, `missing persisted delivery scope for ${gid}`);
          return { scope: spec.delivery.scope, candidate_sha: rRow.subject_sha, passed: rRow.passed === 1 };
        });
      };
      const recordedProof: ProofObs = { branchAResult: await latest("gate-task-a"), branchCResult: await latest("gate-task-c"), integrationResult: await latest("gate-integ"), expectedIntegratedSha: shaMFixed };
      assertIntegratedDeliveryProof(recordedProof);
      assert.throws(() => assertIntegratedDeliveryProof({ ...recordedProof, integrationResult: null }), /missing required integration/);
      assert.throws(() => assertIntegratedDeliveryProof({ ...recordedProof, integrationResult: recordedProof.branchAResult }), /cannot substitute/);
    } finally { c.close(); }

    // 3. VirtualClock subtest: later negative with LOWER created_at_ms & HIGHER rowid overrides earlier positive!
    const clock = new VirtualClock(1_700_800_100_000);
    const { engine, call } = await openRealLoopdEngine(path.join(tmpDir, "rowid-order.sqlite"), clock.now, { flushDelayMs: 0, maxBatchSize: 16 });
    try {
      const gid = "g-rowid";
      await call("goal.create", { id: gid, title: "Rowid", status: "active" });
      for (const [gt, tid, cand] of [["gt-a", "task-a", candA], ["gt-c", "task-c", candC]] as const) {
        await call("task.add", { id: tid, goal_id: gid, title: tid });
        await call("verify.register_gate", { id: gt, goal_id: gid, task_id: tid, name: gt, kind: "automated", required: true, spec: { delivery: { scope: "task", repo_id: repoId, expected_base_sha: baseReal, verifier_version: ver } } });
        await call("task.claim", { id: tid, owner: `b-${tid}` }); await call("task.complete", { id: tid, owner: `b-${tid}`, candidate: cand });
        await call("verify.record_result", recParams(gt, cand, true));
      }
      await call("verify.register_gate", { id: "gt-i", goal_id: gid, name: "i", kind: "automated", required: true, spec: { delivery: { scope: "integration", repo_id: repoId, expected_base_sha: baseReal, verifier_version: ver } } });
      await call("goal.transition", { id: gid, to_status: "verifying" });

      await call("verify.record_result", recParams("gt-i", candMFixed, true));
      assert.equal((await call("verify.evaluate", { goal_id: gid, expected_base_sha: baseReal, expected_subject_sha: shaMFixed, candidate: candMFixed, strict: true })).passed, true);
      clock.set(clock.ms - 60_000, "clock_skew_backwards", true);
      await call("verify.record_result", recParams("gt-i", candMFixed, false));
      const rows = engine.read((db) => db.prepare("SELECT rowid, passed, created_at_ms FROM verifier_results WHERE gate_id = 'gt-i' ORDER BY rowid ASC").all() as Array<{ rowid: number; passed: number; created_at_ms: number }>);
      assert.ok(rows.length === 2 && rows[1]!.rowid > rows[0]!.rowid && rows[1]!.created_at_ms < rows[0]!.created_at_ms && rows[1]!.passed === 0);
      await assert.rejects(() => call("verify.evaluate", { goal_id: gid, expected_base_sha: baseReal, expected_subject_sha: shaMFixed, candidate: candMFixed, strict: true }), (e: unknown) => errorCode(e) === "GATE_FAILED");
      await assert.rejects(() => call("goal.transition", { id: gid, to_status: "completed", expected_base_sha: baseReal, expected_subject_sha: shaMFixed, candidate: candMFixed }), (e: unknown) => errorCode(e) === "GATE_FAILED");
    } finally { await engine.close(); }
  } finally { await stopDaemon(sock, daemon); safeRmDir(tmpDir); }
});
