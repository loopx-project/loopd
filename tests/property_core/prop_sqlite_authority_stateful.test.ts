import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { canonicalAuthoritySha256 } from "../../loopx/control_plane/coordination/authority_store_codec.ts";
import { closeSqliteAuthorityHandles } from "../../loopx/control_plane/coordination/sqlite_authority_pool.ts";
import { SqliteAuthorityStore } from "../../loopx/control_plane/coordination/sqlite_authority_store.ts";
import type { JsonObject } from "../../loopx/control_plane/effect_program.ts";
import { forAllAsync, gen, type Gen, type Rng } from "./pbt_runner.ts";

type StoreCmd =
  | { kind: "todo_upsert"; todoId: string; status: "open" | "blocked" | "done"; owner: string | null }
  | { kind: "lease_step"; todoId: string; owner: string; action: "acquire" | "renew" | "release" }
  | { kind: "spend_slot"; agent: string; slots: number }
  | { kind: "stale_cas"; useNull: boolean }
  | { kind: "replay_exact"; idx: number }
  | { kind: "replay_conflict"; idx: number }
  | { kind: "concurrent_race"; contenders: number }
  | { kind: "scan_and_receipts"; pageSize: number };

const CMD_GEN: Gen<StoreCmd> = {
  sample(rng: Rng): StoreCmd {
    const todoId = rng.pick(["todo_a", "todo_b", "todo_c", "todo_d"]);
    const agent = rng.pick(["agent-alpha", "agent-beta", "agent-gamma"]);
    const r = rng.int(0, 99);
    if (r < 22) return { kind: "todo_upsert", todoId, status: rng.pick(["open", "blocked", "done"] as const), owner: rng.bool(0.7) ? agent : null };
    if (r < 42) return { kind: "lease_step", todoId, owner: agent, action: rng.pick(["acquire", "renew", "release"] as const) };
    if (r < 56) return { kind: "spend_slot", agent, slots: rng.int(1, 3) };
    if (r < 68) return { kind: "stale_cas", useNull: rng.bool(0.35) };
    if (r < 78) return { kind: "replay_exact", idx: rng.int(0, 12) };
    if (r < 86) return { kind: "replay_conflict", idx: rng.int(0, 12) };
    if (r < 94) return { kind: "concurrent_race", contenders: rng.int(2, 4) };
    return { kind: "scan_and_receipts", pageSize: rng.int(1, 5) };
  },
};

interface LedgerRow {
  cursor: bigint; providerRevision: string; operationId: string;
  projection: JsonObject; events: JsonObject[]; receipts: JsonObject[];
}
interface DomainModel {
  todos: Record<string, { status: string; owner: string | null; version: number }>;
  leases: Record<string, { owner: string; active: boolean; version: number; epoch: number }>;
  spentSlots: number; ledger: LedgerRow[]; revision: string | null; cursor: bigint; identity: string | null;
}

const projectionOf = (m: DomainModel, goalId: string): JsonObject => ({
  schema_version: "pbt_goal_authority_projection_v0", goal_id: goalId,
  spent_slots: m.spentSlots, todos: m.todos as unknown as JsonObject, leases: m.leases as unknown as JsonObject,
});
const cloneModel = (m: DomainModel): DomainModel => ({ ...m, todos: structuredClone(m.todos), leases: structuredClone(m.leases) });

test("PBT Stateful SqliteAuthorityStore: 205 multi-step traces (CAS, monotonic versions, races, replays, audit)", async () => {
  const root = await mkdtemp(join(tmpdir(), "pbt-sqlite-auth-"));
  let runSeq = 0;
  try {
    await forAllAsync("sqlite_authority_stateful_model_check", gen.array(CMD_GEN, 2, 5), async (cmds) => {
      const traceId = ++runSeq, goalId = `goal-stateful-${traceId}`;
      const store = new SqliteAuthorityStore(root, goalId);
      const model: DomainModel = { todos: {}, leases: {}, spentSlots: 0, ledger: [], revision: null, cursor: 0n, identity: null };
      let opSeq = 0;

      const ensureIdentity = async (): Promise<void> => {
        if (model.identity !== null) return;
        const idRes = await store.storeIdentity();
        assert.equal(idRes.status, "available");
        model.identity = idRes.store_identity;
      };
      const commitClean = async (next: DomainModel, kind: string, detail: JsonObject): Promise<void> => {
        const opId = `op-${traceId}-${++opSeq}`, proj = projectionOf(next, goalId);
        const events: JsonObject[] = [{ kind, seq: opSeq, ...detail }], receipts: JsonObject[] = [{ op_id: opId, kind }];
        const res = await store.commitAuthority({ expected_provider_revision: model.revision, operation_id: opId, events, next_projection: proj, receipts });
        assert.equal(res.status, "applied", `clean commit failed: ${JSON.stringify(res)}`);
        const nextCursor = BigInt(res.cursor);
        assert.equal(nextCursor, model.cursor + 1n, "cursor must advance monotonically by +1");
        await ensureIdentity();
        assert.equal(res.provider_revision, `${model.identity}:${nextCursor}`);
        Object.assign(model, { todos: next.todos, leases: next.leases, spentSlots: next.spentSlots, cursor: nextCursor, revision: res.provider_revision });
        model.ledger.push({ cursor: nextCursor, providerRevision: res.provider_revision, operationId: opId, projection: proj, events, receipts });
      };

      try {
        for (const cmd of cmds) {
          if (cmd.kind === "todo_upsert") {
            const next = cloneModel(model);
            next.todos[cmd.todoId] = { status: cmd.status, owner: cmd.owner, version: (next.todos[cmd.todoId]?.version ?? 0) + 1 };
            await commitClean(next, "todo_upsert", { todo_id: cmd.todoId, status: cmd.status });
          } else if (cmd.kind === "lease_step") {
            const next = cloneModel(model), prev = next.leases[cmd.todoId];
            next.leases[cmd.todoId] = {
              owner: cmd.owner, active: cmd.action !== "release",
              version: (prev?.version ?? 0) + 1, epoch: cmd.action === "acquire" ? (prev?.epoch ?? 0) + 1 : (prev?.epoch ?? 1),
            };
            await commitClean(next, `lease_${cmd.action}`, { todo_id: cmd.todoId, owner: cmd.owner });
          } else if (cmd.kind === "spend_slot") {
            const next = cloneModel(model); next.spentSlots += cmd.slots;
            await commitClean(next, "quota_spend", { agent: cmd.agent, slots: cmd.slots });
          } else if (cmd.kind === "stale_cas") {
            const staleRev = cmd.useNull || model.ledger.length < 2
              ? (model.revision === null ? "sqlite:00000000000000000000000000000000:1" : null)
              : model.ledger[0]!.providerRevision;
            if (staleRev === model.revision) continue;
            const res = await store.commitAuthority({
              expected_provider_revision: staleRev, operation_id: `stale-${traceId}-${++opSeq}`,
              events: [{ kind: "stale" }], next_projection: projectionOf(model, goalId), receipts: [{ op_id: "stale" }],
            });
            assert.equal(res.status, "conflict"); assert.equal(res.conflict_kind, "provider_revision_mismatch");
            assert.equal(res.current_provider_revision, model.revision);
          } else if (cmd.kind === "replay_exact" && model.ledger.length > 0) {
            const row = model.ledger[cmd.idx % model.ledger.length]!;
            const res = await store.commitAuthority({
              expected_provider_revision: model.revision, operation_id: row.operationId,
              events: row.events, next_projection: row.projection, receipts: row.receipts,
            });
            assert.equal(res.status, "applied"); assert.equal(res.cursor, row.cursor.toString()); assert.equal(res.provider_revision, row.providerRevision);
          } else if (cmd.kind === "replay_conflict" && model.ledger.length > 0) {
            const row = model.ledger[cmd.idx % model.ledger.length]!;
            const res = await store.commitAuthority({
              expected_provider_revision: model.revision, operation_id: row.operationId,
              events: [{ kind: "mutated" }], next_projection: { ...row.projection, tampered: true }, receipts: row.receipts,
            });
            assert.equal(res.status, "conflict"); assert.equal(res.conflict_kind, "operation_id_exists");
          } else if (cmd.kind === "concurrent_race") {
            const raceRev = model.revision, baseOp = ++opSeq;
            const cands = Array.from({ length: cmd.contenders }, (_, i) => {
              const next = cloneModel(model); next.spentSlots += i + 1;
              const opId = `race-${traceId}-${baseOp}-w${i}`;
              return { store: new SqliteAuthorityStore(root, goalId), next, opId, proj: projectionOf(next, goalId), events: [{ kind: "race", i }] as JsonObject[], receipts: [{ op_id: opId }] as JsonObject[] };
            });
            const outcomes = await Promise.all(cands.map((c) => c.store.commitAuthority({
              expected_provider_revision: raceRev, operation_id: c.opId, events: c.events, next_projection: c.proj, receipts: c.receipts,
            })));
            const winners = outcomes.map((r, i) => ({ r, i })).filter(({ r }) => r.status === "applied");
            assert.equal(winners.length, 1, `CAS race must have exactly 1 winner: ${JSON.stringify(outcomes)}`);
            for (const { r } of outcomes.map((r, i) => ({ r, i })).filter(({ r }) => r.status !== "applied")) {
              assert.equal(r.status, "conflict"); assert.equal(r.conflict_kind, "provider_revision_mismatch");
            }
            const win = winners[0]!, cand = cands[win.i]!;
            assert.equal(win.r.status, "applied");
            await ensureIdentity();
            model.spentSlots = cand.next.spentSlots; model.cursor += 1n;
            assert.equal(win.r.cursor, model.cursor.toString());
            model.revision = win.r.provider_revision;
            model.ledger.push({ cursor: model.cursor, providerRevision: win.r.provider_revision, operationId: cand.opId, projection: cand.proj, events: cand.events, receipts: cand.receipts });
          } else if (cmd.kind === "scan_and_receipts") {
            const head = await store.loadAuthority();
            if (model.ledger.length === 0) assert.equal(head.status, "missing");
            else {
              assert.equal(head.status, "loaded"); assert.equal(head.cursor, model.cursor.toString());
              assert.equal(canonicalAuthoritySha256(head.head), canonicalAuthoritySha256(model.ledger.at(-1)!.projection));
              const scanned: string[] = [];
              for (let after: string | null = null; ;) {
                const page = await store.scanCommitted(after, cmd.pageSize);
                assert.equal(page.status, "page");
                for (const tx of page.transactions) scanned.push(tx.operation_id);
                if (!page.has_more) break;
                after = page.next_cursor;
              }
              assert.deepEqual(scanned, model.ledger.map((r) => r.operationId));
              const batch = await store.readReceipts([...model.ledger.map((r) => r.operationId), "missing-op"]);
              assert.equal(batch.status, "receipts");
              model.ledger.forEach((row, i) => {
                const rec = batch.results[i]!;
                assert.equal(rec.status, "found"); assert.equal(rec.cursor, row.cursor.toString());
              });
              assert.equal(batch.results[model.ledger.length]!.status, "missing");
            }
          }
        }
        if (model.ledger.length > 0) {
          const audit = await store.verifyAuthorityHistory();
          assert.equal(audit.status, "verified"); assert.equal(audit.commits, model.ledger.length);
        }
      } finally {
        closeSqliteAuthorityHandles(store.path);
      }
    }, { trials: 205, isSequence: true });
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
