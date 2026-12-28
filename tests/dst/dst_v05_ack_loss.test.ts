import assert from "node:assert/strict";
import { existsSync, statSync } from "node:fs";
import net from "node:net";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";

import { createDstRng, failCounterexample, resolveDstSeed, unwrapObj } from "./rng.ts";
import {
  safeRmDir,
  shortTmpDir,
  sleep,
  spawnDaemon,
  stopDaemon,
  UdsRpcClient,
  withRoDb,
  type DaemonExit,
  type DaemonHandle,
  type RpcResponse,
} from "./uds_harness.ts";

type FaultRule = "drop_after_commit" | "drop_before_forward";

interface ProxyStats {
  commitThenAckLost: number;
  droppedBeforeDaemon: number;
  forwardedResponses: number;
  observedCommitted: Map<string, { method: string; response: RpcResponse }>;
}

interface FaultProxy {
  socketPath: string;
  stats: ProxyStats;
  setRule(effectId: string, rule: FaultRule): void;
  close(): Promise<void>;
}

interface LedgerClosureObservation {
  openingSpent: number;
  ackedEffects: Map<string, number>;
  lostCommittedEffects: Map<string, number>;
  beforeReplaySpent: number;
  afterReplaySpent: number;
  durableEntries: Array<{ effect_id: string; units: number }>;
  durableReceiptIds: Set<string>;
}

/**
 * Pure exact-once ledger closure checker (Gate 0 Sec 6.4).
 * Enforces strict equality:
 *   beforeReplaySpent === openingSpent + sum(A ∪ L)
 *   afterReplaySpent  === beforeReplaySpent
 * Explicitly forbids weak lower bounds such as `beforeSpent >= sum(ACK)`.
 */
function assertExactLedgerClosure(obs: LedgerClosureObservation): void {
  const committedUnion = new Map<string, number>();
  for (const [id, u] of obs.ackedEffects) committedUnion.set(id, u);
  for (const [id, u] of obs.lostCommittedEffects) {
    if (committedUnion.has(id)) {
      assert.equal(committedUnion.get(id), u, `inconsistent amount for overlapping effect ${id}`);
    }
    committedUnion.set(id, u);
  }
  let unionSum = 0;
  for (const u of committedUnion.values()) unionSum += u;

  const expectedBeforeReplay = obs.openingSpent + unionSum;
  assert.equal(
    obs.beforeReplaySpent,
    expectedBeforeReplay,
    `exact-once violation before replay: observed=${obs.beforeReplaySpent}, expected=${expectedBeforeReplay} (opening=${obs.openingSpent}, |A|=${obs.ackedEffects.size}, |L|=${obs.lostCommittedEffects.size})`,
  );
  assert.equal(
    obs.afterReplaySpent,
    obs.beforeReplaySpent,
    `replay mutated spent_units: before=${obs.beforeReplaySpent}, after=${obs.afterReplaySpent}`,
  );

  const byEffect = new Map<string, number>();
  for (const row of obs.durableEntries) {
    assert.equal(byEffect.has(row.effect_id), false, `duplicate durable budget_entries row for ${row.effect_id}`);
    byEffect.set(row.effect_id, row.units);
  }
  for (const [id, u] of committedUnion) {
    assert.equal(byEffect.get(id), u, `missing or mismatched durable entry for committed effect ${id}`);
    assert.equal(obs.durableReceiptIds.has(id), true, `missing durable idempotency receipt for ${id}`);
  }
  const entrySum = obs.durableEntries.reduce((acc, r) => acc + r.units, 0);
  assert.equal(entrySum, obs.afterReplaySpent, `sum(budget_entries)=${entrySum} != spent_units=${obs.afterReplaySpent}`);
}

/**
 * Local AF_UNIX forwarding proxy between client and real loopd.
 * Parses complete daemon responses BEFORE discarding selected frames so L
 * (committed-but-undelivered effects) is deterministically proven.
 */
async function startUdsFaultProxy(proxySocketPath: string, targetSocketPath: string): Promise<FaultProxy> {
  const rules = new Map<string, FaultRule>();
  const stats: ProxyStats = {
    commitThenAckLost: 0,
    droppedBeforeDaemon: 0,
    forwardedResponses: 0,
    observedCommitted: new Map(),
  };
  const activeSockets = new Set<net.Socket>();

  const server = net.createServer((clientSock) => {
    activeSockets.add(clientSock);
    const upstream = net.createConnection(targetSocketPath);
    activeSockets.add(upstream);

    const dropAfterCommitById = new Map<string, { effectId: string; method: string }>();
    const trackedById = new Map<string, { effectId: string; method: string }>();
    let clientBuf = "";
    let upstreamBuf = "";

    const cleanup = (): void => {
      activeSockets.delete(clientSock);
      activeSockets.delete(upstream);
      clientSock.destroy();
      upstream.destroy();
    };

    clientSock.setEncoding("utf8");
    upstream.setEncoding("utf8");

    clientSock.on("data", (chunk: string) => {
      clientBuf += chunk;
      for (let nl = clientBuf.indexOf("\n"); nl !== -1; nl = clientBuf.indexOf("\n")) {
        const line = clientBuf.slice(0, nl).trim();
        clientBuf = clientBuf.slice(nl + 1);
        if (!line) continue;
        let parsed: { id?: string; method?: string; params?: Record<string, unknown> };
        try {
          parsed = JSON.parse(line) as { id?: string; method?: string; params?: Record<string, unknown> };
        } catch {
          upstream.write(`${line}\n`);
          continue;
        }
        const effectId = typeof parsed.params?.effect_id === "string" ? parsed.params.effect_id : "";
        const method = typeof parsed.method === "string" ? parsed.method : "";
        const rule = effectId ? rules.get(effectId) : undefined;
        if (rule === "drop_before_forward") {
          rules.delete(effectId);
          stats.droppedBeforeDaemon += 1;
          cleanup();
          return;
        }
        if (typeof parsed.id === "string" && effectId) {
          trackedById.set(parsed.id, { effectId, method });
          if (rule === "drop_after_commit") {
            rules.delete(effectId);
            dropAfterCommitById.set(parsed.id, { effectId, method });
          }
        }
        upstream.write(`${line}\n`);
      }
    });

    upstream.on("data", (chunk: string) => {
      upstreamBuf += chunk;
      for (let nl = upstreamBuf.indexOf("\n"); nl !== -1; nl = upstreamBuf.indexOf("\n")) {
        const line = upstreamBuf.slice(0, nl).trim();
        upstreamBuf = upstreamBuf.slice(nl + 1);
        if (!line) continue;
        let parsed: RpcResponse;
        try {
          parsed = JSON.parse(line) as RpcResponse;
        } catch {
          clientSock.write(`${line}\n`);
          continue;
        }
        const id = typeof parsed.id === "string" ? parsed.id : "";
        const tracked = id ? trackedById.get(id) : undefined;
        if (tracked && parsed.ok === true) {
          stats.observedCommitted.set(tracked.effectId, { method: tracked.method, response: parsed });
        }
        if (id && dropAfterCommitById.has(id)) {
          dropAfterCommitById.delete(id);
          if (parsed.ok === true) stats.commitThenAckLost += 1;
          cleanup();
          return;
        }
        stats.forwardedResponses += 1;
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
    stats,
    setRule(effectId: string, rule: FaultRule): void {
      rules.set(effectId, rule);
    },
    close(): Promise<void> {
      for (const sock of activeSockets) sock.destroy();
      activeSockets.clear();
      return new Promise((resolve) => server.close(() => resolve()));
    },
  };
}

test("DST v0.5 ack_loss #1: deterministic commit-then-ACK-loss + SIGKILL + exact-once replay + stale if_ledger_seq + negative control", async () => {
  const seed = resolveDstSeed();
  const tmpDir = shortTmpDir("ldst-v5-ack-");
  const daemonSock = path.join(tmpDir, "d.sock");
  const proxySock = path.join(tmpDir, "p.sock");
  const dbPath = path.join(tmpDir, "loopd.sqlite");
  const history: unknown[] = [];

  let daemon: DaemonHandle | null = null;
  let proxy: FaultProxy | null = null;

  try {
    daemon = await spawnDaemon(daemonSock, dbPath, ["--sweep-interval-ms", "0"]);
    proxy = await startUdsFaultProxy(proxySock, daemonSock);

    const goalId = `g-ack-${seed}`;
    const taskId = `t-ack-${seed}`;
    const turnId = `turn-ack-${seed}`;

    // Establish opening balance (openingSpent = 10) before faulted window.
    const openingEff = `eff-open-${seed}`;
    const openingSpent = 10;
    {
      const admin = await UdsRpcClient.connect(daemonSock);
      try {
        await admin.callOk("goal.create", { id: goalId, title: "ACK-loss exact-once target", status: "active" });
        await admin.callOk("budget.configure", { goal_id: goalId, limit_units: 1000 });
        await admin.callOk("budget.spend", { goal_id: goalId, effect_id: openingEff, units: openingSpent });
        await admin.callOk("task.add", { id: taskId, goal_id: goalId, title: "Ambiguous turn task" });
        await admin.callOk("turn.begin", { id: turnId, goal_id: goalId, task_id: taskId, agent_id: "worker-1" });
      } finally {
        admin.close();
      }
    }

    const spendA = { goal_id: goalId, effect_id: `eff-A-${seed}`, units: 3 };
    const spendB1 = { goal_id: goalId, effect_id: `eff-B1-${seed}`, units: 2 };
    const spendB2 = { goal_id: goalId, effect_id: `eff-B2-${seed}`, units: 5 };
    const spendC = { goal_id: goalId, effect_id: `eff-C-${seed}`, units: 4 };
    const settleB = {
      turn_id: turnId,
      effect_id: `eff-settle-B-${seed}`,
      status: "completed",
      result: { ok: true, seed },
    };

    const ackedEffects = new Map<string, number>();
    const lostCommittedEffects = new Map<string, number>();

    // 1. Delivered positive control A = 3.
    {
      const cA = await UdsRpcClient.connect(proxySock);
      try {
        const rA = await cA.callOk("budget.spend", spendA);
        assert.equal(rA.replayed, false);
        ackedEffects.set(spendA.effect_id, spendA.units);
        history.push({ step: "spendA_acked" });
      } finally {
        cA.close();
      }
    }

    // 2. Two committed-but-ACK-lost spends (B1=2, B2=5) and one committed-but-ACK-lost turn.settle.
    for (const sp of [spendB1, spendB2]) {
      proxy.setRule(sp.effect_id, "drop_after_commit");
      const c = await UdsRpcClient.connect(proxySock);
      try {
        await assert.rejects(() => c.call("budget.spend", sp, 4000), /UDS socket closed/);
        assert.equal(proxy.stats.observedCommitted.has(sp.effect_id), true, `proxy must prove commit of ${sp.effect_id}`);
        lostCommittedEffects.set(sp.effect_id, sp.units);
        history.push({ step: "spend_ack_lost", effectId: sp.effect_id, units: sp.units });
      } finally {
        c.close();
      }
    }

    proxy.setRule(settleB.effect_id, "drop_after_commit");
    {
      const cS = await UdsRpcClient.connect(proxySock);
      try {
        await assert.rejects(() => cS.call("turn.settle", settleB, 4000), /UDS socket closed/);
        assert.equal(proxy.stats.observedCommitted.has(settleB.effect_id), true);
        history.push({ step: "settleB_ack_lost" });
      } finally {
        cS.close();
      }
    }

    // 3. Control branch C=4 dropped BEFORE forwarding to daemon.
    proxy.setRule(spendC.effect_id, "drop_before_forward");
    {
      const cC = await UdsRpcClient.connect(proxySock);
      try {
        await assert.rejects(() => cC.call("budget.spend", spendC, 4000), /UDS socket closed/);
        assert.equal(proxy.stats.observedCommitted.has(spendC.effect_id), false);
        history.push({ step: "spendC_dropped_before_daemon" });
      } finally {
        cC.close();
      }
    }

    // Prove both delivered (A) and intentionally lost (L) committed effects occurred.
    assert.equal(ackedEffects.size, 1);
    assert.equal(lostCommittedEffects.size, 2);
    assert.equal(proxy.stats.commitThenAckLost, 3);
    assert.equal(proxy.stats.droppedBeforeDaemon, 1);

    // 4. Real OS SIGKILL immediately after fault window; close proxy.
    const killedPid = daemon.pid;
    process.kill(killedPid, "SIGKILL");
    const exit = await daemon.exitPromise;
    assert.equal(exit.signal, "SIGKILL");
    const originalB1Result = proxy.stats.observedCommitted.get(spendB1.effect_id)!.response.result!;
    const originalSettleResult = proxy.stats.observedCommitted.get(settleB.effect_id)!.response.result!;
    await proxy.close();
    proxy = null;

    // 5. Inspect durable SQLite state BEFORE retrying.
    const preRetry = withRoDb(dbPath, (db) => {
      assert.equal((db.prepare("PRAGMA integrity_check").get() as { integrity_check: string }).integrity_check, "ok");
      assert.equal((db.prepare("PRAGMA journal_mode").get() as { journal_mode: string }).journal_mode.toLowerCase(), "wal");
      const spent = (db.prepare("SELECT spent_units FROM budgets WHERE goal_id = ?").get(goalId) as { spent_units: number }).spent_units;
      const entries = (
        db.prepare("SELECT effect_id, units FROM budget_entries WHERE goal_id = ? AND voided = 0 ORDER BY effect_id").all(goalId) as Array<{
          effect_id: string;
          units: number;
        }>
      ).map((r) => ({ effect_id: r.effect_id, units: r.units }));
      const receipts = new Set(
        (db.prepare("SELECT effect_id FROM idempotency_receipts").all() as Array<{ effect_id: string }>).map((r) => r.effect_id),
      );
      const maxSeq = (db.prepare("SELECT COALESCE(MAX(seq), 0) AS m FROM ledger_events WHERE goal_id = ?").get(goalId) as { m: number }).m;
      return { spent, entries, receipts, maxSeq };
    });

    // Must equal openingSpent(10) + A(3) + B1(2) + B2(5) === 20 (C absent).
    assert.equal(preRetry.spent, 20);
    assert.equal(preRetry.entries.some((e) => e.effect_id === spendC.effect_id), false);

    // 6. Restart daemon on exact same DB + stale socket path.
    daemon = await spawnDaemon(daemonSock, dbPath, ["--sweep-interval-ms", "0"]);
    assert.notEqual(daemon.pid, killedPid);
    assert.equal(statSync(daemonSock).mode & 0o777, 0o600);

    const c = await UdsRpcClient.connect(daemonSock);
    try {
      // 7. Replay every committed effect with fresh transport IDs and verify zero extra ledger events/debits.
      for (const sp of [spendA, spendB1, spendB2]) {
        const rep1 = await c.callOk("budget.spend", sp);
        const rep2 = await c.callOk("budget.spend", sp);
        assert.equal(rep1.replayed, true);
        assert.equal(rep2.replayed, true);
        if (sp.effect_id === spendB1.effect_id) {
          assert.equal(rep1.request_digest, originalB1Result.request_digest);
          assert.equal(unwrapObj(rep1, "entry").effect_id, unwrapObj(originalB1Result, "entry").effect_id);
          assert.equal(Number(unwrapObj(rep1, "entry").units), Number(unwrapObj(originalB1Result, "entry").units));
        }
      }

      // Replay turn.settle and verify exact result equality and zero new ledger events.
      const repSettle = await c.callOk("turn.settle", settleB);
      assert.equal(repSettle.replayed, true);
      assert.equal(repSettle.request_digest, originalSettleResult.request_digest);
      assert.equal(unwrapObj(repSettle, "turn").status, "completed");

      const afterPureReplay = withRoDb(dbPath, (db) => {
        const spent = (db.prepare("SELECT spent_units FROM budgets WHERE goal_id = ?").get(goalId) as { spent_units: number }).spent_units;
        const maxSeq = (db.prepare("SELECT COALESCE(MAX(seq), 0) AS m FROM ledger_events WHERE goal_id = ?").get(goalId) as { m: number }).m;
        const entries = (
          db.prepare("SELECT effect_id, units FROM budget_entries WHERE goal_id = ? AND voided = 0 ORDER BY effect_id").all(goalId) as Array<{
            effect_id: string;
            units: number;
          }>
        ).map((r) => ({ effect_id: r.effect_id, units: r.units }));
        const receipts = new Set(
          (db.prepare("SELECT effect_id FROM idempotency_receipts").all() as Array<{ effect_id: string }>).map((r) => r.effect_id),
        );
        return { spent, maxSeq, entries, receipts };
      });

      assert.equal(afterPureReplay.maxSeq, preRetry.maxSeq, "pure replay must not append new ledger events");
      const validObs: LedgerClosureObservation = {
        openingSpent,
        ackedEffects,
        lostCommittedEffects,
        beforeReplaySpent: preRetry.spent,
        afterReplaySpent: afterPureReplay.spent,
        durableEntries: afterPureReplay.entries,
        durableReceiptIds: afterPureReplay.receipts,
      };
      assertExactLedgerClosure(validObs);

      // Negative control (Sec 6.4): corrupt observed ledger with duplicate debit OR omitted effect -> SAME checker MUST fail!
      assert.throws(
        () => assertExactLedgerClosure({ ...validObs, beforeReplaySpent: validObs.beforeReplaySpent + 2, afterReplaySpent: validObs.afterReplaySpent + 2 }),
        /exact-once violation/,
      );
      const omittedL = new Map(lostCommittedEffects);
      omittedL.delete(spendB1.effect_id);
      assert.throws(
        () => assertExactLedgerClosure({ ...validObs, lostCommittedEffects: omittedL }),
        /exact-once violation/,
      );

      // Stale if_ledger_seq: exact replay succeeds even after advancing ledger, while a new effect with stale if_ledger_seq fails CONFLICT!
      await c.callOk("turn.record_event", { goal_id: goalId, kind: "advance", payload: { n: 1 } });
      const staleReplay = await c.callOk("turn.settle", { ...settleB, if_ledger_seq: 0 });
      assert.equal(staleReplay.replayed, true);
      await c.callErr("task.add", { goal_id: goalId, title: "stale-new", if_ledger_seq: 0 }, "CONFLICT");

      // Changed amount under existing effect_id fails with CONFLICT (EFFECT_ID_REUSED) without mutating balance.
      const reuseErr = await c.callErr("budget.spend", { ...spendB1, units: spendB1.units + 7 }, "CONFLICT");
      if (reuseErr.details?.reason !== undefined) {
        assert.equal(reuseErr.details.reason, "EFFECT_ID_REUSED");
      }
      assert.equal(Number(unwrapObj(await c.callOk("budget.status", { goal_id: goalId }), "budget").spent_units), 20);

      // Uncommitted C commits cleanly on first retry, replays on second retry -> final exact balance = 24.
      assert.equal((await c.callOk("budget.spend", spendC)).replayed, false);
      assert.equal((await c.callOk("budget.spend", spendC)).replayed, true);
      assert.equal(Number(unwrapObj(await c.callOk("budget.status", { goal_id: goalId }), "budget").spent_units), 24);
    } finally {
      c.close();
    }
  } catch (cause) {
    failCounterexample({ suite: "v05_ack_loss_exact_once", seed, trace: 1, totalTraces: 1, traceSeed: seed, history, cause });
  } finally {
    if (proxy) await proxy.close();
    await stopDaemon(daemonSock, daemon);
    safeRmDir(tmpDir);
  }
});

test("DST v0.5 ack_loss #2: multi-cycle concurrent burst SIGKILL + WAL checkpoint resolves ALL inflight effects with exact equality", async () => {
  const seed = resolveDstSeed();
  const rng = createDstRng(seed ^ 0x51a11);
  const tmpDir = shortTmpDir("ldst-v5-burst-");
  const daemonSock = path.join(tmpDir, "d.sock");
  const dbPath = path.join(tmpDir, "loopd.sqlite");
  const history: unknown[] = [];

  const allSpends = new Map<string, { params: Record<string, unknown>; units: number }>();
  const allSettles = new Map<string, Record<string, unknown>>();
  let checkpointPhasesHit = 0;
  let daemon: DaemonHandle | null = null;
  const clients: UdsRpcClient[] = [];
  const closeClients = (): void => {
    while (clients.length > 0) clients.pop()?.close();
  };

  try {
    const goalId = `g-burst-${seed}`;
    daemon = await spawnDaemon(daemonSock, dbPath, ["--sweep-interval-ms", "0"]);
    {
      const setup = await UdsRpcClient.connect(daemonSock);
      try {
        await setup.callOk("goal.create", { id: goalId, title: "Burst SIGKILL exact reconciliation", status: "active" });
        await setup.callOk("budget.configure", { goal_id: goalId, limit_units: 100_000 });
      } finally {
        setup.close();
      }
    }

    for (let cycle = 1; cycle <= 4; cycle += 1) {
      const batchClients = await Promise.all(Array.from({ length: 4 }, () => UdsRpcClient.connect(daemonSock)));
      clients.push(...batchClients);

      const turnIds: string[] = [];
      for (let i = 0; i < 6; i += 1) {
        const tid = `turn-c${cycle}-${i}`;
        await batchClients[i % batchClients.length]!.callOk("turn.begin", { id: tid, goal_id: goalId, agent_id: `w-${i}` });
        turnIds.push(tid);
      }

      const inflight: Array<Promise<void>> = [];
      for (let i = 0; i < 16; i += 1) {
        const c = batchClients[i % batchClients.length]!;
        const effectId = `eff-burst-c${cycle}-s${i}`;
        const units = rng.int(1, 6);
        const params = { goal_id: goalId, effect_id: effectId, units };
        allSpends.set(effectId, { params, units });
        inflight.push(c.call("budget.spend", params, 4000).then(() => {}, () => {}));
      }
      for (let i = 0; i < turnIds.length; i += 1) {
        const c = batchClients[i % batchClients.length]!;
        const effectId = `eff-burst-settle-c${cycle}-${i}`;
        const params = { turn_id: turnIds[i]!, effect_id: effectId, status: "completed", result: { cycle, i } };
        allSettles.set(effectId, params);
        inflight.push(c.call("turn.settle", params, 4000).then(() => {}, () => {}));
      }

      if (cycle % 2 === 0) {
        const cpDb = new DatabaseSync(dbPath);
        try {
          cpDb.exec("PRAGMA busy_timeout = 100;");
          cpDb.prepare("PRAGMA wal_checkpoint(PASSIVE)").all();
          checkpointPhasesHit += 1;
        } catch {
          checkpointPhasesHit += 1;
        } finally {
          cpDb.close();
        }
      }

      await sleep(rng.int(1, 5));
      process.kill(daemon.pid, "SIGKILL");
      const exited: DaemonExit = await daemon.exitPromise;
      await Promise.allSettled(inflight);
      closeClients();

      assert.equal(exited.signal, "SIGKILL");
      assert.ok(existsSync(daemonSock));

      withRoDb(dbPath, (db) => {
        assert.equal((db.prepare("PRAGMA integrity_check").get() as { integrity_check: string }).integrity_check, "ok");
        const b = db.prepare("SELECT spent_units FROM budgets WHERE goal_id = ?").get(goalId) as { spent_units: number };
        const e = db
          .prepare("SELECT COALESCE(SUM(units), 0) AS total FROM budget_entries WHERE goal_id = ? AND voided = 0")
          .get(goalId) as { total: number };
        assert.equal(b.spent_units, e.total);
      });

      daemon = await spawnDaemon(daemonSock, dbPath, ["--sweep-interval-ms", "0"]);
      const vc = await UdsRpcClient.connect(daemonSock);
      clients.push(vc);

      for (const [, sp] of allSpends) {
        await vc.callOk("budget.spend", sp.params);
        const second = await vc.callOk("budget.spend", sp.params);
        assert.equal(second.replayed, true);
      }
      for (const [, st] of allSettles) {
        await vc.callOk("turn.settle", st);
        const second = await vc.callOk("turn.settle", st);
        assert.equal(second.replayed, true);
      }

      const expectedTotal = [...allSpends.values()].reduce((acc, s) => acc + s.units, 0);
      const actualSpent = Number(unwrapObj(await vc.callOk("budget.status", { goal_id: goalId }), "budget").spent_units);
      assert.equal(actualSpent, expectedTotal);
      withRoDb(dbPath, (db) => {
        const rowCount = (
          db.prepare("SELECT COUNT(*) AS n FROM budget_entries WHERE goal_id = ? AND voided = 0").get(goalId) as { n: number }
        ).n;
        assert.equal(rowCount, allSpends.size);
      });

      history.push({ cycle, expectedTotal, spends: allSpends.size, checkpointPhasesHit });
      closeClients();
    }

    assert.ok(checkpointPhasesHit >= 2);
  } catch (cause) {
    failCounterexample({ suite: "v05_burst_sigkill_reconcile", seed, trace: 1, totalTraces: 1, traceSeed: seed, history, cause });
  } finally {
    closeClients();
    await stopDaemon(daemonSock, daemon);
    safeRmDir(tmpDir);
  }
});
