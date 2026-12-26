import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";

import {
  createDstRng, errorCode, openRealLoopdEngine, resolveDstSeed, runDstTraces, unwrapObj, type WalEngineLike,
} from "./rng.ts";
import { VirtualClock } from "./virtual_clock.ts";

interface LeaseRow { resource_key: string; owner: string | null; fencing_token: number; expires_at_ms: number; }
interface ShadowLease { owner: string; fencingToken: number; expiresAtMs: number; }

const AGENTS = Array.from({ length: 16 }, (_, i) => `agent-${String(i).padStart(2, "0")}`);

function queryLeaseRows(engine: WalEngineLike, prefix: string): LeaseRow[] {
  return engine.read((db) =>
    db.prepare("SELECT resource_key, owner, fencing_token, expires_at_ms FROM leases WHERE resource_key LIKE ?").all(`${prefix}%`) as unknown as LeaseRow[],
  );
}

test("DST leases & fencing: 220 seeded virtual-clock traces with 16 competing agents", async () => {
  const tmpDir = mkdtempSync(path.join(os.tmpdir(), "loopd-dst-leases-"));
  const clock = new VirtualClock(1_700_000_000_000);
  const { engine, call } = await openRealLoopdEngine(path.join(tmpDir, "leases.sqlite"), clock.now, { flushDelayMs: 0, maxBatchSize: 64 });

  try {
    const res = await runDstTraces("leases_fencing_220", 220, async (ctx) => {
      const prefix = `t${ctx.trace}:`;
      const resources = Array.from({ length: ctx.rng.int(1, 4) }, (_, i) => `${prefix}res-${i}`);
      const active = new Map<string, ShadowLease>();
      const maxToken = new Map<string, number>(resources.map((r) => [r, 0]));
      const staleGrants = new Map<string, Array<{ owner: string; fencingToken: number }>>(resources.map((r) => [r, []]));

      const verifyInvariants = (label: string): void => {
        const rows = queryLeaseRows(engine, prefix);
        const byRes = new Map<string, LeaseRow[]>();
        for (const row of rows) {
          const list = byRes.get(row.resource_key) ?? [];
          list.push(row);
          byRes.set(row.resource_key, list);
        }
        for (const r of resources) {
          const allRows = byRes.get(r) ?? [];
          const liveRows = allRows.filter((x) => x.owner !== null && x.owner !== "" && x.expires_at_ms > clock.ms);
          // (a) At most 1 live holder at any virtual timestamp.
          assert.ok(liveRows.length <= 1, `${label}: >1 live holder for ${r}: ${JSON.stringify(liveRows)}`);
          const expected = active.get(r);
          if (expected && expected.expiresAtMs > clock.ms) {
            assert.equal(liveRows.length, 1, `${label}: missing live lease for ${r}`);
            assert.equal(liveRows[0]!.owner, expected.owner);
            assert.equal(liveRows[0]!.fencing_token, expected.fencingToken);
            assert.equal(liveRows[0]!.expires_at_ms, expected.expiresAtMs);
          } else {
            assert.equal(liveRows.length, 0, `${label}: unexpected live lease for ${r}: ${JSON.stringify(liveRows)}`);
          }
          for (const row of allRows) {
            assert.ok(row.fencing_token >= maxToken.get(r)!, `${label}: fencing_token regressed on ${r}`);
          }
        }
      };

      for (let step = 0, steps = ctx.rng.int(18, 28); step < steps; step++) {
        if (ctx.rng.bool(0.55)) {
          const kind = ctx.rng.weighted([{ value: "small", weight: 5 }, { value: "boundary", weight: 3 }, { value: "leap", weight: 2 }]);
          if (kind === "small") clock.jitter(ctx.rng, 1, 80, "tick");
          else if (kind === "boundary") {
            const expiries = [...active.values()].map((l) => l.expiresAtMs).filter((e) => e >= clock.ms);
            if (expiries.length > 0) clock.set(Math.max(clock.ms, ctx.rng.pick(expiries) + ctx.rng.pick([-1, 0, 1])), "boundary");
            else clock.jitter(ctx.rng, 5, 50, "idle");
          } else clock.jitter(ctx.rng, 150, 600, "gc_pause");
          ctx.record({ op: "clock", now: clock.ms });
        }

        const r = ctx.rng.pick(resources);
        const cur = active.get(r);
        const isLive = cur !== undefined && cur.expiresAtMs > clock.ms;
        const action = ctx.rng.weighted([
          { value: "acquire", weight: 35 }, { value: "renew_valid", weight: 20 }, { value: "renew_stale", weight: 15 },
          { value: "release_valid", weight: 12 }, { value: "release_stale", weight: 10 }, { value: "sweep", weight: 8 },
        ]);

        if (action === "acquire") {
          const agent = ctx.rng.pick(AGENTS);
          const ttlMs = ctx.rng.int(20, 250);
          ctx.record({ op: "acquire", r, agent, ttlMs, now: clock.ms });
          if (isLive) {
            await assert.rejects(() => call("lease.acquire", { resource_key: r, owner: agent, ttl_ms: ttlMs }), (e: unknown) => errorCode(e) === "CONFLICT");
          } else {
            if (cur) staleGrants.get(r)!.push({ owner: cur.owner, fencingToken: cur.fencingToken });
            const lease = unwrapObj(await call("lease.acquire", { resource_key: r, owner: agent, ttl_ms: ttlMs }), "lease");
            const token = Number(lease.fencing_token);
            const expiresAtMs = Number(lease.expires_at_ms);
            // (b) Strictly monotonically increasing fencing token.
            assert.ok(Number.isSafeInteger(token) && token > maxToken.get(r)!, `non-monotonic token ${token} <= ${maxToken.get(r)}`);
            assert.equal(lease.owner, agent);
            assert.equal(expiresAtMs, clock.ms + ttlMs);
            maxToken.set(r, token);
            active.set(r, { owner: agent, fencingToken: token, expiresAtMs });
          }
        } else if (action === "renew_valid" && cur) {
          const ttlMs = ctx.rng.int(20, 250);
          ctx.record({ op: "renew_valid", r, owner: cur.owner, token: cur.fencingToken, ttlMs, now: clock.ms });
          if (isLive) {
            const lease = unwrapObj(await call("lease.renew", { resource_key: r, owner: cur.owner, fencing_token: cur.fencingToken, ttl_ms: ttlMs }), "lease");
            assert.equal(lease.owner, cur.owner);
            assert.equal(Number(lease.fencing_token), cur.fencingToken);
            assert.equal(Number(lease.expires_at_ms), clock.ms + ttlMs);
            active.set(r, { owner: cur.owner, fencingToken: cur.fencingToken, expiresAtMs: clock.ms + ttlMs });
          } else {
            await assert.rejects(
              () => call("lease.renew", { resource_key: r, owner: cur.owner, fencing_token: cur.fencingToken, ttl_ms: ttlMs }),
              (e: unknown) => ["LEASE_EXPIRED", "CONFLICT", "NOT_FOUND"].includes(errorCode(e)),
            );
          }
        } else if (action === "renew_stale") {
          const stales = staleGrants.get(r)!;
          const stale = stales.length > 0 && ctx.rng.bool(0.65)
            ? ctx.rng.pick(stales)
            : { owner: cur ? AGENTS.find((a) => a !== cur.owner)! : ctx.rng.pick(AGENTS), fencingToken: cur ? Math.max(1, cur.fencingToken - ctx.rng.int(0, 1)) : 1 };
          ctx.record({ op: "renew_stale", r, ...stale, now: clock.ms });
          // (c) Zero split-brain renewal with stale token or wrong owner.
          await assert.rejects(
            () => call("lease.renew", { resource_key: r, owner: stale.owner, fencing_token: stale.fencingToken, ttl_ms: 100 }),
            (e: unknown) => ["LEASE_EXPIRED", "CONFLICT", "NOT_FOUND"].includes(errorCode(e)),
          );
        } else if (action === "release_valid" && cur) {
          ctx.record({ op: "release_valid", r, owner: cur.owner, token: cur.fencingToken, now: clock.ms });
          if (isLive) {
            const out = await call("lease.release", { resource_key: r, owner: cur.owner, fencing_token: cur.fencingToken });
            assert.equal(out.released, true);
          } else {
            // Releasing own expired-but-unswept row either clears it safely or rejects LEASE_EXPIRED.
            await call("lease.release", { resource_key: r, owner: cur.owner, fencing_token: cur.fencingToken }).catch((e: unknown) => {
              assert.ok(["LEASE_EXPIRED", "CONFLICT", "NOT_FOUND"].includes(errorCode(e)));
            });
          }
          staleGrants.get(r)!.push({ owner: cur.owner, fencingToken: cur.fencingToken });
          active.delete(r);
        } else if (action === "release_stale") {
          const stales = staleGrants.get(r)!;
          const stale = stales.length > 0 && ctx.rng.bool(0.65)
            ? ctx.rng.pick(stales)
            : { owner: cur ? AGENTS.find((a) => a !== cur.owner)! : ctx.rng.pick(AGENTS), fencingToken: cur ? cur.fencingToken : 999 };
          ctx.record({ op: "release_stale", r, ...stale, now: clock.ms });
          // (c) Zero split-brain release with stale token or wrong owner.
          await assert.rejects(
            () => call("lease.release", { resource_key: r, owner: stale.owner, fencing_token: stale.fencingToken }),
            (e: unknown) => ["LEASE_EXPIRED", "CONFLICT", "NOT_FOUND"].includes(errorCode(e)),
          );
        } else if (action === "sweep") {
          ctx.record({ op: "sweep", now: clock.ms });
          await call("lease.sweep_expired", {});
          for (const [key, lease] of [...active.entries()]) {
            if (lease.expiresAtMs <= clock.ms) {
              staleGrants.get(key)!.push({ owner: lease.owner, fencingToken: lease.fencingToken });
              active.delete(key);
            }
          }
        }
        verifyInvariants(`trace=${ctx.trace} step=${step}`);
      }

      // (d) Zero leaked leases after expiry sweep; tombstones preserve high-water fencing_token.
      const maxExpiry = Math.max(clock.ms, ...[...active.values()].map((l) => l.expiresAtMs));
      clock.set(maxExpiry + 1, "end_sweep");
      await call("lease.sweep_expired", {});
      const remainingActive = queryLeaseRows(engine, prefix).filter((row) => row.owner !== null && row.owner !== "");
      assert.equal(remainingActive.length, 0, `leaked active leases after sweep_expired: ${JSON.stringify(remainingActive)}`);
    });

    assert.equal(engine.stats().busyErrors, 0);
    assert.ok(engine.stats().batchesCommitted > 0 && engine.stats().opsCommitted >= 40);
    assert.equal(res.traces, 220);
  } finally {
    await engine.close();
    rmSync(tmpDir, { recursive: true, force: true });
  }
});

test("DST leases & fencing: 16-agent concurrent acquire storm via WalEngine group commit", async () => {
  const tmpDir = mkdtempSync(path.join(os.tmpdir(), "loopd-dst-lease-storm-"));
  const clock = new VirtualClock(1_700_100_000_000);
  const { engine, call } = await openRealLoopdEngine(path.join(tmpDir, "storm.sqlite"), clock.now, { flushDelayMs: 0, maxBatchSize: 64 });
  const rng = createDstRng(resolveDstSeed());

  try {
    let prevToken = 0;
    for (let round = 0; round < 20; round++) {
      const settled = await Promise.allSettled(
        rng.shuffle(AGENTS).map((agent) => call("lease.acquire", { resource_key: "hot", owner: agent, ttl_ms: 100 })),
      );
      const winners = settled.filter((s): s is PromiseFulfilledResult<Record<string, unknown>> => s.status === "fulfilled");
      assert.equal(winners.length, 1, `round=${round}: expected 1 winner, got ${winners.length}`);

      const lease = unwrapObj(winners[0]!.value, "lease");
      const token = Number(lease.fencing_token);
      const owner = String(lease.owner);
      assert.ok(token > prevToken, `round=${round}: non-monotonic token ${token} <= ${prevToken}`);
      prevToken = token;

      const attacks = await Promise.allSettled(
        AGENTS.filter((a) => a !== owner).map((agent, i) =>
          i % 2 === 0
            ? call("lease.renew", { resource_key: "hot", owner: agent, fencing_token: token, ttl_ms: 200 })
            : call("lease.release", { resource_key: "hot", owner: agent, fencing_token: token }),
        ),
      );
      assert.ok(attacks.every((a) => a.status === "rejected"));
      const renewed = unwrapObj(await call("lease.renew", { resource_key: "hot", owner, fencing_token: token, ttl_ms: 100 }), "lease");
      assert.equal(Number(renewed.fencing_token), token);
      clock.advance(101, "expire_hot");
      await call("lease.sweep_expired", {});
    }
    assert.equal(engine.stats().busyErrors, 0);
    assert.ok(engine.stats().batchesCommitted > 0 && engine.stats().opsCommitted >= 40);
  } finally {
    await engine.close();
    rmSync(tmpDir, { recursive: true, force: true });
  }
});
