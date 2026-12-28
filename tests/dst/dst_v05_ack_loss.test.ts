import assert from "node:assert/strict";
import { existsSync, statSync } from "node:fs";
import net from "node:net";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";

import { createDstRng, failCounterexample, resolveDstSeed, unwrapObj } from "./rng.ts";
import {
  killProcessStrict, safeRmDir, shortTmpDir, sleep, spawnDaemon, stopDaemon,
  UdsRpcClient, waitForExitBounded, withRoDb, type DaemonHandle, type RpcResponse,
} from "./uds_harness.ts";

type FaultRule = "drop_after_commit" | "drop_before_forward";
interface ProxyStats { commitThenAckLost: number; droppedBeforeDaemon: number; forwardedResponses: number; observedCommitted: Map<string, { method: string; response: RpcResponse }>; }
interface FaultProxy { socketPath: string; stats: ProxyStats; setRule(effectId: string, rule: FaultRule): void; close(): Promise<void>; }
interface DurableSnapshot { spent: number; entries: Array<{ effect_id: string; units: number }>; receiptRows: Array<{ effect_id: string; request_digest: string; response_json: string }>; reservationCount: number; maxSeq: number; }
interface LedgerClosureObservation {
  openingSpent: number; ackedEffects: Map<string, number>; lostCommittedEffects: Map<string, number>;
  beforeReplaySpent: number; afterReplaySpent: number;
  durableEntries: Array<{ effect_id: string; units: number }>; durableReceiptRows: Array<{ effect_id: string; request_digest: string }>;
  beforeReservationCount: number; afterReservationCount: number;
}
const stripReplayed = (o: Record<string, unknown>): Record<string, unknown> => { const c = { ...o }; delete c.replayed; return c; };

/** Pure exact-once ledger closure checker (Sec 6.4). */
function assertExactLedgerClosure(obs: LedgerClosureObservation): void {
  const committedUnion = new Map<string, number>();
  for (const [id, u] of obs.ackedEffects) committedUnion.set(id, u);
  for (const [id, u] of obs.lostCommittedEffects) {
    if (committedUnion.has(id)) assert.equal(committedUnion.get(id), u, `inconsistent amount for ${id}`);
    committedUnion.set(id, u);
  }
  const expectedBeforeReplay = obs.openingSpent + [...committedUnion.values()].reduce((a, b) => a + b, 0);
  assert.equal(obs.beforeReplaySpent, expectedBeforeReplay, `exact-once violation before replay: observed=${obs.beforeReplaySpent}, expected=${expectedBeforeReplay}`);
  assert.equal(obs.afterReplaySpent, obs.beforeReplaySpent, `replay mutated spent_units: ${obs.beforeReplaySpent} -> ${obs.afterReplaySpent}`);
  assert.equal(obs.afterReservationCount, obs.beforeReservationCount, `replay mutated reservations: ${obs.beforeReservationCount} -> ${obs.afterReservationCount}`);
  const byEffect = new Map<string, number>();
  for (const row of obs.durableEntries) {
    assert.equal(byEffect.has(row.effect_id), false, `duplicate durable budget_entries row for ${row.effect_id}`);
    byEffect.set(row.effect_id, row.units);
  }
  const receiptCount = new Map<string, number>();
  for (const r of obs.durableReceiptRows) receiptCount.set(r.effect_id, (receiptCount.get(r.effect_id) ?? 0) + 1);
  for (const [eid, n] of receiptCount) assert.equal(n, 1, `duplicate durable idempotency_receipts row for ${eid} (count=${n})`);
  for (const [id, u] of committedUnion) {
    assert.equal(byEffect.get(id), u, `missing or mismatched durable entry for ${id}`);
    assert.equal(receiptCount.get(id), 1, `missing durable receipt for ${id}`);
  }
  assert.equal(obs.durableEntries.reduce((acc, r) => acc + r.units, 0), obs.afterReplaySpent, "sum(budget_entries) != spent_units");
}

function readDurableSnapshot(dbPath: string, goalId: string): DurableSnapshot {
  return withRoDb(dbPath, (db) => {
    assert.equal((db.prepare("PRAGMA integrity_check").get() as { integrity_check: string }).integrity_check, "ok");
    assert.equal((db.prepare("PRAGMA journal_mode").get() as { journal_mode: string }).journal_mode.toLowerCase(), "wal");
    const spent = (db.prepare("SELECT spent_units FROM budgets WHERE goal_id = ?").get(goalId) as { spent_units: number }).spent_units;
    const entries = (db.prepare("SELECT effect_id, units FROM budget_entries WHERE goal_id = ? AND voided = 0 ORDER BY rowid").all(goalId) as Array<{ effect_id: string; units: number }>)
      .map((r) => ({ effect_id: r.effect_id, units: Number(r.units) }));
    const receiptRows = (db.prepare("SELECT effect_id, request_digest, response_json FROM idempotency_receipts ORDER BY rowid").all() as Array<{ effect_id: string; request_digest: string; response_json: string }>)
      .map((r) => ({ effect_id: r.effect_id, request_digest: r.request_digest, response_json: r.response_json }));
    const reservationCount = Number((db.prepare("SELECT COUNT(*) AS n FROM budget_reservations WHERE goal_id = ?").get(goalId) as { n: number }).n);
    const maxSeq = Number((db.prepare("SELECT COALESCE(MAX(seq), 0) AS m FROM ledger_events WHERE goal_id = ?").get(goalId) as { m: number }).m);
    return { spent, entries, receiptRows, reservationCount, maxSeq };
  });
}

async function startUdsFaultProxy(proxySocketPath: string, targetSocketPath: string): Promise<FaultProxy> {
  const rules = new Map<string, FaultRule>();
  const stats: ProxyStats = { commitThenAckLost: 0, droppedBeforeDaemon: 0, forwardedResponses: 0, observedCommitted: new Map() };
  const activeSockets = new Set<net.Socket>();
  const server = net.createServer((clientSock) => {
    activeSockets.add(clientSock);
    const upstream = net.createConnection(targetSocketPath);
    activeSockets.add(upstream);
    const dropAfterCommitById = new Map<string, { effectId: string; method: string }>();
    const trackedById = new Map<string, { effectId: string; method: string }>();
    let clientBuf = "", upstreamBuf = "";
    const cleanup = (): void => { activeSockets.delete(clientSock); activeSockets.delete(upstream); clientSock.destroy(); upstream.destroy(); };
    clientSock.setEncoding("utf8");
    upstream.setEncoding("utf8");
    clientSock.on("data", (chunk: string) => {
      clientBuf += chunk;
      for (let nl = clientBuf.indexOf("\n"); nl !== -1; nl = clientBuf.indexOf("\n")) {
        const line = clientBuf.slice(0, nl).trim();
        clientBuf = clientBuf.slice(nl + 1);
        if (!line) continue;
        let parsed: { id?: string; method?: string; params?: Record<string, unknown> };
        try { parsed = JSON.parse(line) as { id?: string; method?: string; params?: Record<string, unknown> }; } catch { upstream.write(`${line}\n`); continue; }
        const effectId = typeof parsed.params?.effect_id === "string" ? parsed.params.effect_id : "";
        const method = typeof parsed.method === "string" ? parsed.method : "";
        const rule = effectId ? rules.get(effectId) : undefined;
        if (rule === "drop_before_forward") { rules.delete(effectId); stats.droppedBeforeDaemon += 1; cleanup(); return; }
        if (typeof parsed.id === "string" && effectId) {
          trackedById.set(parsed.id, { effectId, method });
          if (rule === "drop_after_commit") { rules.delete(effectId); dropAfterCommitById.set(parsed.id, { effectId, method }); }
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
        try { parsed = JSON.parse(line) as RpcResponse; } catch { clientSock.write(`${line}\n`); continue; }
        const id = typeof parsed.id === "string" ? parsed.id : "";
        const tracked = id ? trackedById.get(id) : undefined;
        if (tracked && parsed.ok === true) stats.observedCommitted.set(tracked.effectId, { method: tracked.method, response: parsed });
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
  await new Promise<void>((resolve, reject) => { server.once("error", reject); server.listen(proxySocketPath, () => resolve()); });
  return {
    socketPath: proxySocketPath, stats,
    setRule: (effectId, rule) => { rules.set(effectId, rule); },
    close: () => { for (const s of activeSockets) s.destroy(); activeSockets.clear(); return new Promise((r) => server.close(() => r())); },
  };
}

test("DST v0.5 ack_loss #1: commit-then-ACK-loss + SIGKILL + exact-once replay + stale if_ledger_seq + negative control", async () => {
  const seed = resolveDstSeed(), tmpDir = shortTmpDir("ldst-v5-ack-");
  const daemonSock = path.join(tmpDir, "d.sock"), proxySock = path.join(tmpDir, "p.sock"), dbPath = path.join(tmpDir, "loopd.sqlite");
  const history: unknown[] = [];
  let daemon: DaemonHandle | null = null, proxy: FaultProxy | null = null;

  try {
    daemon = await spawnDaemon(daemonSock, dbPath, ["--sweep-interval-ms", "0"]);
    proxy = await startUdsFaultProxy(proxySock, daemonSock);
    const goalId = `g-ack-${seed}`, taskId = `t-ack-${seed}`, turnId = `turn-ack-${seed}`, openingSpent = 10;
    {
      const admin = await UdsRpcClient.connect(daemonSock);
      try {
        await admin.callOk("goal.create", { id: goalId, title: "ACK-loss exact-once", status: "active" });
        await admin.callOk("budget.configure", { goal_id: goalId, limit_units: 1000 });
        await admin.callOk("budget.spend", { goal_id: goalId, effect_id: `eff-open-${seed}`, units: openingSpent });
        await admin.callOk("task.add", { id: taskId, goal_id: goalId, title: "Ambiguous turn task" });
        await admin.callOk("turn.begin", { id: turnId, goal_id: goalId, task_id: taskId, agent_id: "worker-1" });
      } finally { admin.close(); }
    }

    const spendA = { goal_id: goalId, effect_id: `eff-A-${seed}`, units: 3 };
    const spendB1 = { goal_id: goalId, effect_id: `eff-B1-${seed}`, units: 2 };
    const spendB2 = { goal_id: goalId, effect_id: `eff-B2-${seed}`, units: 5 };
    const spendC = { goal_id: goalId, effect_id: `eff-C-${seed}`, units: 4 };
    const settleB = { turn_id: turnId, effect_id: `eff-settle-B-${seed}`, status: "completed", result: { ok: true, seed } };
    const ackedEffects = new Map<string, number>(), lostCommittedEffects = new Map<string, number>();

    const dropViaProxy = async (method: string, params: Record<string, unknown>, rule: FaultRule, expectCommitted: boolean) => {
      proxy!.setRule(String(params.effect_id), rule);
      const cl = await UdsRpcClient.connect(proxySock);
      try {
        await assert.rejects(() => cl.call(method, params, 4000), /UDS socket closed/);
        assert.equal(proxy!.stats.observedCommitted.has(String(params.effect_id)), expectCommitted);
      } finally { cl.close(); }
    };
    { const cA = await UdsRpcClient.connect(proxySock); try { assert.equal((await cA.callOk("budget.spend", spendA)).replayed, false); ackedEffects.set(spendA.effect_id, spendA.units); } finally { cA.close(); } }
    for (const sp of [spendB1, spendB2]) { await dropViaProxy("budget.spend", sp, "drop_after_commit", true); lostCommittedEffects.set(sp.effect_id, sp.units); }
    await dropViaProxy("turn.settle", settleB, "drop_after_commit", true);
    await dropViaProxy("budget.spend", spendC, "drop_before_forward", false);
    assert.equal(ackedEffects.size, 1); assert.equal(lostCommittedEffects.size, 2);
    assert.equal(proxy.stats.commitThenAckLost, 3); assert.equal(proxy.stats.droppedBeforeDaemon, 1);

    // 4. Capture proxy-observed original semantic results, SIGKILL daemon, close proxy.
    const origResults = new Map<string, Record<string, unknown>>();
    for (const eid of [spendA.effect_id, spendB1.effect_id, spendB2.effect_id, settleB.effect_id]) {
      origResults.set(eid, proxy.stats.observedCommitted.get(eid)!.response.result!);
    }
    const killedPid = daemon.pid;
    killProcessStrict(killedPid, "SIGKILL");
    assert.equal((await waitForExitBounded(daemon.exitPromise, 5000, "ack_loss daemon")).signal, "SIGKILL");
    await proxy.close();
    proxy = null;

    // 5. Inspect durable SQLite state BEFORE retrying & run full closure checker on pre-retry state!
    const preRetry = readDurableSnapshot(dbPath, goalId);
    assert.equal(preRetry.spent, 20);
    assert.equal(preRetry.reservationCount, 0);
    assert.equal(preRetry.entries.some((e) => e.effect_id === spendC.effect_id), false);
    assertExactLedgerClosure({
      openingSpent, ackedEffects, lostCommittedEffects,
      beforeReplaySpent: preRetry.spent, afterReplaySpent: preRetry.spent,
      durableEntries: preRetry.entries, durableReceiptRows: preRetry.receiptRows,
      beforeReservationCount: preRetry.reservationCount, afterReservationCount: preRetry.reservationCount,
    });

    // 6. Restart daemon and replay ALL committed effects twice, verifying FULL semantic result equality!
    daemon = await spawnDaemon(daemonSock, dbPath, ["--sweep-interval-ms", "0"]);
    assert.notEqual(daemon.pid, killedPid);
    assert.equal(statSync(daemonSock).mode & 0o777, 0o600);
    const c = await UdsRpcClient.connect(daemonSock);
    try {
      for (const sp of [spendA, spendB1, spendB2]) {
        const rep1 = await c.callOk("budget.spend", sp);
        const rep2 = await c.callOk("budget.spend", sp);
        assert.equal(rep1.replayed, true);
        assert.equal(rep2.replayed, true);
        const expectedSem = stripReplayed(origResults.get(sp.effect_id)!);
        assert.deepEqual(stripReplayed(rep1), expectedSem, `rep1 semantic mismatch for ${sp.effect_id}`);
        assert.deepEqual(stripReplayed(rep2), expectedSem, `rep2 semantic mismatch for ${sp.effect_id}`);
      }
      const repSettle1 = await c.callOk("turn.settle", settleB);
      const repSettle2 = await c.callOk("turn.settle", settleB);
      assert.equal(repSettle1.replayed, true);
      assert.equal(repSettle2.replayed, true);
      assert.equal(unwrapObj(repSettle1, "turn").status, "completed");
      assert.equal(unwrapObj(repSettle2, "turn").status, "completed");
      assert.deepEqual(stripReplayed(repSettle1), stripReplayed(origResults.get(settleB.effect_id)!));
      assert.deepEqual(stripReplayed(repSettle2), stripReplayed(origResults.get(settleB.effect_id)!));
      withRoDb(dbPath, (db) => assert.equal((db.prepare("SELECT status FROM turns WHERE id = ?").get(turnId) as { status: string }).status, "completed"));

      const afterPureReplay = readDurableSnapshot(dbPath, goalId);
      assert.equal(afterPureReplay.maxSeq, preRetry.maxSeq, "pure replay must not append ledger events");
      const validObs: LedgerClosureObservation = {
        openingSpent, ackedEffects, lostCommittedEffects,
        beforeReplaySpent: preRetry.spent, afterReplaySpent: afterPureReplay.spent,
        durableEntries: afterPureReplay.entries, durableReceiptRows: afterPureReplay.receiptRows,
        beforeReservationCount: preRetry.reservationCount, afterReservationCount: afterPureReplay.reservationCount,
      };
      assertExactLedgerClosure(validObs);

      // Negative controls (Sec 6.4): duplicate debit, omitted committed effect, duplicate receipt -> SAME checker MUST fail!
      assert.throws(() => assertExactLedgerClosure({ ...validObs, beforeReplaySpent: validObs.beforeReplaySpent + 2, afterReplaySpent: validObs.afterReplaySpent + 2 }), /exact-once violation/);
      const omittedL = new Map(lostCommittedEffects); omittedL.delete(spendB1.effect_id);
      assert.throws(() => assertExactLedgerClosure({ ...validObs, lostCommittedEffects: omittedL }), /exact-once violation/);
      assert.throws(() => assertExactLedgerClosure({ ...validObs, durableReceiptRows: [...validObs.durableReceiptRows, validObs.durableReceiptRows[0]!] }), /duplicate durable idempotency_receipts/);

      // Stale if_ledger_seq on the SAME precondition-bearing operation (`turn.settle`):
      // replay succeeds despite stale if_ledger_seq=0, while a FRESH turn.settle with stale if_ledger_seq=0 fails CONFLICT!
      const freshTurnId = `turn-stale-ctrl-${seed}`;
      await c.callOk("turn.begin", { id: freshTurnId, goal_id: goalId, task_id: taskId, agent_id: "worker-2" });
      await c.callOk("turn.record_event", { goal_id: goalId, kind: "advance", payload: { n: 1 } });
      const staleReplay = await c.callOk("turn.settle", { ...settleB, if_ledger_seq: 0 });
      assert.equal(staleReplay.replayed, true);
      assert.deepEqual(stripReplayed(staleReplay), stripReplayed(origResults.get(settleB.effect_id)!));
      const staleNewErr = await c.callErr("turn.settle", { turn_id: freshTurnId, effect_id: `eff-stale-new-${seed}`, status: "completed", if_ledger_seq: 0 }, "CONFLICT");
      assert.equal(Number(staleNewErr.details?.expected_seq), 0);
      assert.ok(Number(staleNewErr.details?.current_seq) > 0);

      // Changed amount under existing effect_id fails unconditionally with CONFLICT/EFFECT_ID_REUSED without mutating balance!
      const reuseErr = await c.callErr("budget.spend", { ...spendB1, units: spendB1.units + 7 }, "CONFLICT");
      assert.equal(reuseErr.details?.reason, "EFFECT_ID_REUSED");
      assert.equal(Number(unwrapObj(await c.callOk("budget.status", { goal_id: goalId }), "budget").spent_units), 20);

      // Uncommitted C commits cleanly on first retry, replays identically on second retry -> exact balance = 24.
      const c1 = await c.callOk("budget.spend", spendC);
      const c2 = await c.callOk("budget.spend", spendC);
      assert.equal(c1.replayed, false);
      assert.equal(c2.replayed, true);
      assert.deepEqual(stripReplayed(c2), stripReplayed(c1));
      assert.equal(Number(unwrapObj(await c.callOk("budget.status", { goal_id: goalId }), "budget").spent_units), 24);
    } finally { c.close(); }
  } catch (cause) {
    failCounterexample({ suite: "v05_ack_loss_exact_once", seed, trace: 1, totalTraces: 1, traceSeed: seed, history, cause });
  } finally {
    if (proxy) await proxy.close();
    await stopDaemon(daemonSock, daemon);
    safeRmDir(tmpDir);
  }
});

test("DST v0.5 ack_loss #2: multi-cycle concurrent burst SIGKILL + verified WAL checkpoint resolves ALL inflight effects", async () => {
  const seed = resolveDstSeed(), rng = createDstRng(seed ^ 0x51a11), tmpDir = shortTmpDir("ldst-v5-burst-");
  const daemonSock = path.join(tmpDir, "d.sock"), dbPath = path.join(tmpDir, "loopd.sqlite"), history: unknown[] = [];
  const allSpends = new Map<string, { params: Record<string, unknown>; units: number }>();
  const allSettles = new Map<string, { params: Record<string, unknown>; turnId: string }>();
  const committedSpends = new Map<string, { units: number; origResult: Record<string, unknown> }>();
  const committedSettles = new Map<string, { turnId: string; origResult: Record<string, unknown> }>();
  let checkpointPhasesHit = 0, totalAckedPreKill = 0, totalInterruptedPreKill = 0;
  let daemon: DaemonHandle | null = null;
  const clients: UdsRpcClient[] = [];
  const closeClients = (): void => { while (clients.length > 0) clients.pop()?.close(); };

  try {
    const goalId = `g-burst-${seed}`;
    daemon = await spawnDaemon(daemonSock, dbPath, ["--sweep-interval-ms", "0"]);
    {
      const setup = await UdsRpcClient.connect(daemonSock);
      try {
        await setup.callOk("goal.create", { id: goalId, title: "Burst SIGKILL exact reconciliation", status: "active" });
        await setup.callOk("budget.configure", { goal_id: goalId, limit_units: 100_000 });
      } finally { setup.close(); }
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

      if (cycle % 2 === 0) {
        const cpDb = new DatabaseSync(dbPath);
        try {
          cpDb.exec("PRAGMA busy_timeout = 200;");
          const rows = cpDb.prepare("PRAGMA wal_checkpoint(PASSIVE)").all() as Array<{ busy?: number; log?: number; checkpointed?: number }>;
          if (rows.length === 1 && Number(rows[0]!.busy) === 0 && Number(rows[0]!.log) > 0 && Number(rows[0]!.checkpointed) > 0) checkpointPhasesHit += 1;
        } finally { cpDb.close(); }
      }

      const cycleOutcomes = new Map<string, "acked" | "interrupted">();
      const trackCall = async (effectId: string, kind: "spend" | "settle", units: number, turnId: string, p: Promise<RpcResponse>): Promise<void> => {
        try {
          const res = await p;
          if (!res.ok) throw new Error(`unexpected business RPC error for ${effectId}: ${JSON.stringify(res.error)}`);
          cycleOutcomes.set(effectId, "acked");
          totalAckedPreKill += 1;
          if (kind === "spend") committedSpends.set(effectId, { units, origResult: res.result ?? {} });
          else committedSettles.set(effectId, { turnId, origResult: res.result ?? {} });
        } catch (err) {
          const msg = err instanceof Error ? err.message : String(err);
          if (/UDS socket closed|RPC timeout|EPIPE|ECONNRESET/.test(msg)) {
            cycleOutcomes.set(effectId, "interrupted");
            totalInterruptedPreKill += 1;
            return;
          }
          throw err;
        }
      };

      const inflight: Array<Promise<void>> = [];
      for (let i = 0; i < 16; i += 1) {
        const c = batchClients[i % batchClients.length]!;
        const effectId = `eff-burst-c${cycle}-s${i}`, units = rng.int(1, 6);
        const params = { goal_id: goalId, effect_id: effectId, units };
        allSpends.set(effectId, { params, units });
        inflight.push(trackCall(effectId, "spend", units, "", c.call("budget.spend", params, 4000)));
      }
      for (let i = 0; i < turnIds.length; i += 1) {
        const c = batchClients[i % batchClients.length]!;
        const effectId = `eff-burst-settle-c${cycle}-${i}`, turnId = turnIds[i]!;
        const params = { turn_id: turnId, effect_id: effectId, status: "completed", result: { cycle, i } };
        allSettles.set(effectId, { params, turnId });
        inflight.push(trackCall(effectId, "settle", 0, turnId, c.call("turn.settle", params, 4000)));
      }

      await sleep(rng.int(1, 5));
      killProcessStrict(daemon.pid, "SIGKILL");
      assert.equal((await waitForExitBounded(daemon.exitPromise, 5000, `burst cycle ${cycle}`)).signal, "SIGKILL");
      await Promise.all(inflight);
      assert.equal(cycleOutcomes.size, 16 + turnIds.length, `unresolved inflight calls in cycle ${cycle}`);
      closeClients();
      assert.ok(existsSync(daemonSock));

      // Reconcile EVERY cumulatively committed effect against durable SQLite BEFORE retrying!
      const preSnap = readDurableSnapshot(dbPath, goalId);
      const preEntryMap = new Map<string, number>();
      for (const e of preSnap.entries) {
        assert.equal(preEntryMap.has(e.effect_id), false, `duplicate pre-retry entry ${e.effect_id}`);
        preEntryMap.set(e.effect_id, e.units);
      }
      assert.equal(preSnap.spent, preSnap.entries.reduce((a, b) => a + b.units, 0), `cycle=${cycle}: torn spent vs entries`);
      const preReceiptResp = new Map<string, Record<string, unknown>>();
      for (const r of preSnap.receiptRows) {
        assert.equal(preReceiptResp.has(r.effect_id), false, `cycle=${cycle}: duplicate pre-retry receipt`);
        preReceiptResp.set(r.effect_id, JSON.parse(r.response_json) as Record<string, unknown>);
      }
      for (const [eid, rec] of committedSpends) {
        assert.equal(preEntryMap.get(eid), rec.units, `cycle=${cycle}: cumulative committed spend ${eid} vanished!`);
        assert.equal(preReceiptResp.has(eid), true, `cycle=${cycle}: cumulative spend receipt ${eid} vanished!`);
      }
      withRoDb(dbPath, (db) => {
        for (const [eid, rec] of committedSettles) {
          assert.equal(preReceiptResp.has(eid), true, `cycle=${cycle}: cumulative settle receipt ${eid} vanished!`);
          assert.equal((db.prepare("SELECT status FROM turns WHERE id = ?").get(rec.turnId) as { status: string }).status, "completed", `cycle=${cycle}: settled turn ${rec.turnId} regressed!`);
        }
      });

      daemon = await spawnDaemon(daemonSock, dbPath, ["--sweep-interval-ms", "0"]);
      const vc = await UdsRpcClient.connect(daemonSock);
      clients.push(vc);
      const replayAndVerify = async <T extends { origResult: Record<string, unknown> }>(
        method: string, eid: string, params: Record<string, unknown>, map: Map<string, T>, mkRec: (origResult: Record<string, unknown>) => T, extra?: (r: Record<string, unknown>) => void,
      ) => {
        const persisted = preReceiptResp.get(eid), known = map.get(eid), r1 = await vc.callOk(method, params);
        if (persisted || known) {
          assert.equal(r1.replayed, true, `cycle=${cycle}: committed ${method} ${eid} not replayed`);
          if (persisted) assert.deepEqual(stripReplayed(r1), stripReplayed(persisted), `cycle=${cycle}: ${eid} != response_json`);
          if (known) assert.deepEqual(stripReplayed(r1), stripReplayed(known.origResult), `cycle=${cycle}: ${eid} != acked`);
          if (!known) map.set(eid, mkRec(persisted!));
        } else {
          assert.equal(r1.replayed, false, `cycle=${cycle}: uncommitted ${method} ${eid} replayed`);
          map.set(eid, mkRec(r1));
        }
        const r2 = await vc.callOk(method, params);
        assert.equal(r2.replayed, true); extra?.(r2);
        assert.deepEqual(stripReplayed(r2), stripReplayed(map.get(eid)!.origResult));
      };
      for (const [eid, sp] of allSpends) await replayAndVerify("budget.spend", eid, sp.params, committedSpends, (origResult) => ({ units: sp.units, origResult }));
      for (const [eid, st] of allSettles) await replayAndVerify("turn.settle", eid, st.params, committedSettles, (origResult) => ({ turnId: st.turnId, origResult }), (r) => assert.equal(unwrapObj(r, "turn").status, "completed"));

      const postSnap = readDurableSnapshot(dbPath, goalId);
      const expectedTotal = [...allSpends.values()].reduce((acc, s) => acc + s.units, 0);
      assert.equal(postSnap.spent, expectedTotal);
      assert.equal(postSnap.entries.length, allSpends.size);
      assert.equal(postSnap.reservationCount, 0);
      const pubBudget = unwrapObj(await vc.callOk("budget.status", { goal_id: goalId }), "budget");
      assert.equal(Number(pubBudget.spent_units), expectedTotal);
      assert.equal(Number(pubBudget.reserved_units), 0);
      history.push({ cycle, expectedTotal, spends: allSpends.size, committed: committedSpends.size, checkpointPhasesHit });
      closeClients();
    }

    assert.ok(checkpointPhasesHit >= 2, `expected >= 2 verified WAL checkpoints with log>0 & checkpointed>0, got ${checkpointPhasesHit}`);
    assert.ok(totalAckedPreKill + totalInterruptedPreKill > 0);
  } catch (cause) {
    failCounterexample({ suite: "v05_burst_sigkill_reconcile", seed, trace: 1, totalTraces: 1, traceSeed: seed, history, cause });
  } finally {
    closeClients();
    await stopDaemon(daemonSock, daemon);
    safeRmDir(tmpDir);
  }
});
