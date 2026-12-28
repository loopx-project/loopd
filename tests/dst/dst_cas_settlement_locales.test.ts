import assert from "node:assert/strict";
import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { createInterface } from "node:readline";
import test from "node:test";

import { errorCode, openRealLoopdEngine, runDstTraces, unwrapObj, type DstRng } from "./rng.ts";
import { VirtualClock } from "./virtual_clock.ts";

// Adversarial keys targeting ICU collation differences: '-' vs '_', 'ch' vs 'd' (cs_CZ),
// 'aa' vs 'z', mixed case, diacritics, CJK, and emoji.
const ADVERSARIAL_KEYS = [
  "a-b", "a_b", "ch", "d", "aa", "z", "B", "b", "I", "i",
  "todo-id", "todo_id", "replan-id", "replan_id",
  "café", "cafe", "ß", "ss", "中", "🚀", "k-1", "k_1", "α", "Ω",
] as const;

type JsonVal = string | number | boolean | null | JsonVal[] | { [k: string]: JsonVal };
type JsonObj = { [k: string]: JsonVal };

function sampleNestedPayload(rng: DstRng, depth: number): JsonObj {
  const obj: JsonObj = {};
  for (let i = 0, n = rng.int(2, depth === 0 ? 5 : 4); i < n; i++) {
    const base = rng.pick(ADVERSARIAL_KEYS);
    const key = rng.bool(0.7) ? base : `${base}${rng.pick(["-", "_", "ch", "d"])}`;
    if (depth > 0 && rng.bool(0.35)) obj[key] = sampleNestedPayload(rng, depth - 1);
    else if (depth > 0 && rng.bool(0.2)) {
      obj[key] = Array.from({ length: rng.int(1, 3) }, () => (rng.bool() ? sampleNestedPayload(rng, depth - 1) : rng.int(-500, 500)));
    } else {
      const k = rng.int(0, 3);
      obj[key] = k === 0 ? rng.int(-9999, 9999) : k === 1 ? rng.bool() : k === 2 ? null : rng.pick(ADVERSARIAL_KEYS);
    }
  }
  return obj;
}

function deepPermuteKeys(value: JsonVal, rng: DstRng): JsonVal {
  if (Array.isArray(value)) return value.map((v) => deepPermuteKeys(v, rng));
  if (value !== null && typeof value === "object") {
    const out: JsonObj = {};
    for (const key of rng.shuffle(Object.keys(value))) out[key] = deepPermuteKeys(value[key]!, rng);
    return out;
  }
  return value;
}

class LocaleDigestWorker {
  private readonly dir: string;
  private readonly proc: ChildProcessWithoutNullStreams;
  private readonly pending: Array<{ resolve: (v: Record<string, string>) => void; reject: (e: Error) => void }> = [];

  constructor(locale: string, storageUrl: string, primitivesUrl: string) {
    this.dir = mkdtempSync(path.join(os.tmpdir(), "ldst-loc-"));
    const script = [
      `import { createInterface } from "node:readline";`,
      `import { rmSync } from "node:fs"; import path from "node:path";`,
      `const storage = await import(${JSON.stringify(storageUrl)});`,
      `const primitives = await import(${JSON.stringify(primitivesUrl)});`,
      `const dir = ${JSON.stringify(this.dir)};`,
      `const engine = new storage.WalEngine(path.join(dir, "loc.sqlite"), { flushDelayMs: 0, maxBatchSize: 16 });`,
      `let now = 1700000000000;`,
      `const router = primitives.createPrimitivesRouter(engine, () => ++now);`,
      `const call = async (m, p) => typeof router === "function" ? router(m, p) : (router.dispatch ?? router.handle ?? router.call).call(router, m, p);`,
      `await call("goal.create", { id: "g-loc", title: "locale goal", status: "active" });`,
      `await call("budget.configure", { goal_id: "g-loc", limit_units: 1000000 });`,
      `for await (const line of createInterface({ input: process.stdin })) {`,
      `  if (!line) continue;`,
      `  const msg = JSON.parse(line);`,
      `  const canonDigest = storage.sha256Hex(storage.canonicalJson(msg.payload));`,
      `  await call("turn.begin", { id: msg.turnId, goal_id: "g-loc", agent_id: "agent-loc" });`,
      `  const sOut = await call("turn.settle", { turn_id: msg.turnId, effect_id: msg.settleEff, status: msg.status, result: msg.payload });`,
      `  const bOut = await call("budget.spend", { goal_id: "g-loc", turn_id: msg.turnId, ...(msg.useReplan ? { replan_id: msg.replanId } : { todo_id: msg.todoId }), effect_id: msg.spendEff, units: msg.units, meta: msg.payload });`,
      `  const rRow = engine.read((db) => db.prepare("SELECT request_digest FROM idempotency_receipts WHERE effect_id = ?").get(msg.settleEff));`,
      `  const bRow = engine.read((db) => db.prepare("SELECT request_digest, effect_ref FROM budget_entries WHERE effect_id = ?").get(msg.spendEff));`,
      `  process.stdout.write(JSON.stringify({ canonDigest, settleDigest: String(sOut.request_digest ?? rRow?.request_digest ?? ""), spendDigest: String(bOut.request_digest ?? bRow?.request_digest ?? ""), effectRef: String(bRow?.effect_ref ?? "") }) + "\\n");`,
      `}`,
      `await engine.close(); rmSync(dir, { recursive: true, force: true });`,
    ].join("\n");

    const args = storageUrl.endsWith(".ts")
      ? ["--no-warnings", "--experimental-strip-types", "--input-type=module", "-e", script]
      : ["--no-warnings", "--input-type=module", "-e", script];
    this.proc = spawn(process.execPath, args, { env: { ...process.env, LC_ALL: locale, LANG: locale }, stdio: ["pipe", "pipe", "pipe"] });
    this.proc.stdin.on("error", () => {});
    let stderr = "";
    this.proc.stderr.setEncoding("utf8");
    this.proc.stderr.on("data", (c: string) => { stderr += c; });
    createInterface({ input: this.proc.stdout }).on("line", (line) => this.pending.shift()?.resolve(JSON.parse(line) as Record<string, string>));
    this.proc.on("exit", (code) => {
      while (this.pending.length > 0) this.pending.shift()?.reject(new Error(`LocaleWorker(${locale}) exited (${code}): ${stderr}`));
    });
  }

  evalCase(input: Record<string, unknown>): Promise<Record<string, string>> {
    return new Promise((resolve, reject) => {
      if (this.proc.exitCode !== null) { reject(new Error(`LocaleWorker exited (${this.proc.exitCode})`)); return; }
      this.pending.push({ resolve, reject });
      this.proc.stdin.write(`${JSON.stringify(input)}\n`);
    });
  }

  async close(): Promise<void> {
    try {
      if (this.proc.exitCode === null && this.proc.signalCode === null) {
        const exited = new Promise<void>((r) => this.proc.once("exit", () => r()));
        const t = setTimeout(() => { try { this.proc.kill("SIGKILL"); } catch {} }, 2000);
        t.unref();
        try { this.proc.stdin.end(); } catch {}
        await exited;
        clearTimeout(t);
      }
    } finally { rmSync(this.dir, { recursive: true, force: true }); }
  }
}

test("DST CAS settlement & locales: 120 trials proving INV-4, INV-5 symmetry, and strict CONFLICT", async () => {
  const tmpDir = mkdtempSync(path.join(os.tmpdir(), "loopd-dst-cas-"));
  const clock = new VirtualClock(1_700_200_000_000);
  const { engine, call, storageUrl, primitivesUrl } = await openRealLoopdEngine(
    path.join(tmpDir, "cas.sqlite"), clock.now, { flushDelayMs: 0, maxBatchSize: 32 },
  );
  const workers = [
    new LocaleDigestWorker("en_US.UTF-8", storageUrl, primitivesUrl),
    new LocaleDigestWorker("cs_CZ.UTF-8", storageUrl, primitivesUrl),
    new LocaleDigestWorker("C", storageUrl, primitivesUrl),
  ];

  try {
    const goalId = "goal-cas-locales";
    await call("goal.create", { id: goalId, title: "CAS locale invariants", status: "active" });
    await call("budget.configure", { goal_id: goalId, limit_units: 1_000_000 });

    const res = await runDstTraces("cas_settlement_locales_120", 120, async (ctx) => {
      clock.advance(10);
      const payload = sampleNestedPayload(ctx.rng, ctx.rng.int(1, 3));
      const permuted = deepPermuteKeys(payload, ctx.rng) as JsonObj;
      const mutated: JsonObj = { ...payload, __dst_conflict: "mutated" };
      const units = ctx.rng.int(1, 25);

      const turnId = `turn-${ctx.trace}`;
      const settleEff = `eff-settle-${ctx.trace}`;
      const settleStatus = ctx.rng.pick(["completed", "failed", "canceled"] as const);
      const useReplan = ctx.rng.bool(0.5);
      const todoId = `todo_${ctx.trace}_${ctx.rng.int(100, 999)}`;
      const replanId = `replan-${ctx.trace}-${ctx.rng.int(100, 999)}`;
      const todoEff = `eff-todo-${ctx.trace}`;
      const replanEff = `eff-replan-${ctx.trace}`;
      ctx.record({ trace: ctx.trace, turnId, settleStatus, useReplan, todoId, replanId, units });

      // (1) INV-4: Identical SHA-256 digests under en_US.UTF-8, cs_CZ.UTF-8, and C with permuted keys.
      const [rEn, rCs, rC] = await Promise.all([
        workers[0]!.evalCase({ payload, turnId, settleEff, status: settleStatus, spendEff: todoEff, todoId, replanId, useReplan, units }),
        workers[1]!.evalCase({ payload: permuted, turnId, settleEff, status: settleStatus, spendEff: todoEff, todoId, replanId, useReplan, units }),
        workers[2]!.evalCase({ payload: deepPermuteKeys(payload, ctx.rng), turnId, settleEff, status: settleStatus, spendEff: todoEff, todoId, replanId, useReplan, units }),
      ]);
      assert.equal(rEn.canonDigest, rCs.canonDigest, "canonicalJson digest diverged en_US vs cs_CZ");
      assert.equal(rEn.canonDigest, rC.canonDigest, "canonicalJson digest diverged en_US vs C");
      assert.equal(rEn.settleDigest.length, 64);
      assert.equal(rEn.settleDigest, rCs.settleDigest, "turn.settle digest diverged en_US vs cs_CZ");
      assert.equal(rEn.settleDigest, rC.settleDigest, "turn.settle digest diverged en_US vs C");
      assert.equal(rEn.spendDigest.length, 64);
      assert.equal(rEn.spendDigest, rCs.spendDigest, "budget.spend digest diverged en_US vs cs_CZ");
      assert.equal(rEn.spendDigest, rC.spendDigest, "budget.spend digest diverged en_US vs C");

      // (2) Real turn.settle idempotent replay (permuted keys OK) + strict CONFLICT on mutated payload.
      await call("turn.begin", { id: turnId, goal_id: goalId, agent_id: "agent-cas" });
      const s1 = await call("turn.settle", { turn_id: turnId, effect_id: settleEff, status: settleStatus, result: payload });
      const s2 = await call("turn.settle", { turn_id: turnId, effect_id: settleEff, status: settleStatus, result: permuted });
      assert.equal(s1.replayed, false);
      assert.equal(s2.replayed, true);
      assert.equal(s2.request_digest, s1.request_digest);
      await assert.rejects(
        () => call("turn.settle", { turn_id: turnId, effect_id: settleEff, status: settleStatus, result: mutated }),
        (err: unknown) => errorCode(err) === "CONFLICT",
      );

      // (3) INV-5: Symmetric effect_ref for BOTH todo_id and replan_id + strict CONFLICT + single void.
      const beforeSpent = Number(unwrapObj(await call("budget.status", { goal_id: goalId }), "budget").spent_units);
      const todoRes = await call("budget.spend", { goal_id: goalId, turn_id: turnId, todo_id: todoId, effect_id: todoEff, units, meta: payload });
      const replanRes = await call("budget.spend", { goal_id: goalId, turn_id: turnId, replan_id: replanId, effect_id: replanEff, units, meta: permuted });
      assert.equal(unwrapObj(todoRes, "entry").effect_ref, todoEff, "INV-5: todo_id spend effect_ref != effect_id");
      assert.equal(unwrapObj(replanRes, "entry").effect_ref, replanEff, "INV-5: replan_id spend effect_ref != effect_id");

      const dbRefs = engine.read((db) =>
        db.prepare("SELECT effect_id, effect_ref FROM budget_entries WHERE effect_id IN (?, ?)").all(todoEff, replanEff) as Array<{ effect_id: string; effect_ref: string }>,
      );
      assert.equal(dbRefs.length, 2);
      for (const row of dbRefs) assert.equal(row.effect_ref, row.effect_id);

      // Permuted-key meta replay is idempotent (no double-debit); mutated meta fails CONFLICT.
      const replaySpend = await call("budget.spend", { goal_id: goalId, turn_id: turnId, todo_id: todoId, effect_id: todoEff, units, meta: permuted });
      assert.equal(replaySpend.replayed, true);
      const afterReplay = Number(unwrapObj(await call("budget.status", { goal_id: goalId }), "budget").spent_units);
      assert.equal(afterReplay, beforeSpent + 2 * units, "idempotent replay double-debited");

      await assert.rejects(
        () => call("budget.spend", { goal_id: goalId, turn_id: turnId, todo_id: todoId, effect_id: todoEff, units, meta: mutated }),
        (err: unknown) => errorCode(err) === "CONFLICT",
      );
      assert.equal(Number(unwrapObj(await call("budget.status", { goal_id: goalId }), "budget").spent_units), afterReplay);

      await call("budget.void", { effect_id: todoEff });
      const afterVoid = Number(unwrapObj(await call("budget.status", { goal_id: goalId }), "budget").spent_units);
      assert.equal(afterVoid, beforeSpent + units, "budget.void did not refund exact units");
      await assert.rejects(() => call("budget.void", { effect_id: todoEff }), (err: unknown) => errorCode(err) === "CONFLICT");
      assert.equal(Number(unwrapObj(await call("budget.status", { goal_id: goalId }), "budget").spent_units), afterVoid);
    });

    assert.equal(res.traces, 120);
  } finally {
    await Promise.all(workers.map((w) => w.close()));
    await engine.close();
    rmSync(tmpDir, { recursive: true, force: true });
  }
});
