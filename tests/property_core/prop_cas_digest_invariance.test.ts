import assert from "node:assert/strict";
import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { createInterface } from "node:readline";
import test from "node:test";

import {
  authorityUnicodeCompare,
  canonicalAuthorityBytes,
  canonicalAuthorityJson,
  canonicalAuthoritySha256,
} from "../../loopx/control_plane/coordination/authority_store_codec.ts";
import { settlementIdentityPayload, type JsonObject } from "../../loopx/control_plane/effect_program.ts";
import {
  evaluateQuotaSpendCommit,
  QUOTA_SPEND_COMMIT_REQUEST_SCHEMA,
} from "../../loopx/control_plane/quota/spend_commit.ts";
import { taskLeaseDigest } from "../../loopx/control_plane/work_items/task_lease_operation_identity.ts";
import { forAll, forAllAsync, type Gen, type Rng } from "./pbt_runner.ts";

// Adversarial keys spanning ICU collation differences: '-'/'_', 'ch'/'d' (cs_CZ),
// 'aa'/'z' (da_DK), mixed case, diacritics, CJK, and supplementary emoji.
const KEYS = [
  "a-b", "a_b", "ch", "d", "aa", "z", "B", "b", "I", "i", "todo-id", "todo_id",
  "checkpoint_required", "delivery_completion_spend", "café", "cafe", "ß", "ss",
  "中", "🚀", "k_1", "k-1", "α", "Ω",
] as const;

function sampleNested(rng: Rng, depth: number): JsonObject {
  const obj: JsonObject = {};
  for (let i = 0, n = rng.int(2, depth === 0 ? 5 : 4); i < n; i++) {
    const base = rng.pick(KEYS);
    const key = rng.bool(0.75) ? base : `${base}${rng.pick(["-", "_", "ch", "d"])}`;
    if (depth > 0 && rng.bool(0.35)) obj[key] = sampleNested(rng, depth - 1);
    else if (depth > 0 && rng.bool(0.2)) {
      obj[key] = Array.from({ length: rng.int(0, 3) }, () => (rng.bool() ? sampleNested(rng, depth - 1) : rng.int(-50, 50)));
    } else {
      const r = rng.int(0, 3);
      obj[key] = r === 0 ? rng.int(-999, 999) : r === 1 ? rng.bool() : r === 2 ? null : rng.pick(KEYS);
    }
  }
  return obj;
}

function deepPermute(v: unknown, rng: Rng): unknown {
  if (Array.isArray(v)) return v.map((x) => deepPermute(x, rng));
  if (v !== null && typeof v === "object") {
    const src = v as JsonObject, out: JsonObject = {};
    for (const k of rng.shuffle(Object.keys(src))) out[k] = deepPermute(src[k], rng) as JsonObject[string];
    return out;
  }
  return v;
}

const PAYLOAD_GEN: Gen<JsonObject> = {
  sample: (rng) => sampleNested(rng, rng.int(1, 3)),
  *shrink(obj) {
    const keys = Object.keys(obj);
    if (keys.length <= 2) return;
    for (let i = 0; i < keys.length; i++) {
      const copy: JsonObject = {};
      for (let j = 0; j < keys.length; j++) if (j !== i) copy[keys[j]!] = obj[keys[j]!]!;
      yield copy;
    }
    for (const k of keys) if (obj[k] !== 0) yield { ...obj, [k]: 0 };
  },
};

class LocaleWorker {
  private proc: ChildProcessWithoutNullStreams;
  private pending: Array<(val: string) => void> = [];
  constructor(locale: string, script: string) {
    this.proc = spawn(process.execPath, ["--no-warnings", "--experimental-strip-types", "--input-type=module", "-e", script], {
      env: { ...process.env, LC_ALL: locale, LANG: locale },
    });
    createInterface({ input: this.proc.stdout }).on("line", (line) => this.pending.shift()?.(line));
  }
  eval(payload: unknown): Promise<string> {
    return new Promise((res, rej) => {
      if (this.proc.exitCode !== null) return rej(new Error(`worker exited (${this.proc.exitCode})`));
      this.pending.push(res);
      this.proc.stdin.write(`${JSON.stringify(payload)}\n`);
    });
  }
  close(): void { this.proc.stdin.end(); this.proc.kill(); }
}

function spendPreviewReq(goalId: string, agentId: string, extraPreview: JsonObject, extraReq: JsonObject = {}): JsonObject {
  const dec = (spent: number): JsonObject => ({
    should_run: true, normal_delivery_allowed: true, recovery_delivery_allowed: false,
    effective_action: "advance", self_repair_allowed: false, capability_repair_allowed: false,
    workspace_repair_allowed: false, state: "eligible", safe_bypass_allowed: false,
    safe_bypass_kind: null, blocked_action_scope: null, compute: 1, window_hours: 24,
    slot_minutes: 1, spent_slots: spent, allowed_slots: 1440,
  });
  const preview: JsonObject = {
    ok: true, mode: "spend-slot", dry_run: true, goal_id: goalId, slots: 1, agent_id: agentId,
    appended: false, registry_mutated: false, before: dec(0), after: dec(1),
    after_recommended_action: "continue", would_throttle: false, delivery_completion_spend: false,
    safe_bypass_spend: false, delivery_workspace_validated: false, checkpoint_required: true, ...extraPreview,
  };
  return {
    schema_version: QUOTA_SPEND_COMMIT_REQUEST_SCHEMA, effect_id: `${goalId}:${agentId}:spend`,
    runtime_root: null, goal_id: goalId, source: "heartbeat", generated_at: "2026-12-26T10:00:00Z",
    execute: false, expected_index_digest: null, preview, before: preview.before, after: preview.after,
    resolved_agent_id: agentId, ...extraReq,
  };
}

test("PBT canonicalAuthoritySha256: permutation, idempotence & strict Unicode order", () => {
  forAll("canonical_authority_codec_permutation_invariance", {
    sample: (rng) => { const orig = PAYLOAD_GEN.sample(rng); return { orig, perm: deepPermute(orig, rng) as JsonObject }; },
    *shrink({ orig }) { for (const s of PAYLOAD_GEN.shrink!(orig)) yield { orig: s, perm: Object.fromEntries(Object.entries(s).reverse()) }; },
  }, ({ orig, perm }) => {
    assert.equal(canonicalAuthoritySha256(orig), canonicalAuthoritySha256(perm));
    assert.deepEqual(canonicalAuthorityBytes(orig), canonicalAuthorityBytes(perm));
    assert.equal(canonicalAuthoritySha256(canonicalAuthorityJson(orig)), canonicalAuthoritySha256(orig));
    const keys = Object.keys(orig);
    for (const a of keys) {
      assert.equal(authorityUnicodeCompare(a, a), 0);
      for (const b of keys) assert.equal(Math.sign(authorityUnicodeCompare(a, b)) + Math.sign(authorityUnicodeCompare(b, a)), 0);
    }
  }, { trials: 120 });
});

test("PBT INV-4: taskLeaseDigest is invariant across key permutations & ICU locales", async () => {
  const modUrl = new URL("../../loopx/control_plane/work_items/task_lease_operation_identity.ts", import.meta.url).href;
  const script = `import {createInterface} from 'node:readline';import {taskLeaseDigest} from ${JSON.stringify(modUrl)};` +
    `for await (const l of createInterface({input:process.stdin})) if(l) process.stdout.write(taskLeaseDigest(JSON.parse(l))+'\\n');`;
  const [en, cs, da] = [new LocaleWorker("en_US.UTF-8", script), new LocaleWorker("cs_CZ.UTF-8", script), new LocaleWorker("da_DK.UTF-8", script)];
  try {
    await forAllAsync("inv4_task_lease_digest_locale_invariance", PAYLOAD_GEN, async (payload) => {
      assert.equal(taskLeaseDigest(payload), taskLeaseDigest(Object.fromEntries(Object.entries(payload).reverse())));
      const [dEn, dCs, dDa] = await Promise.all([en.eval(payload), cs.eval(payload), da.eval(payload)]);
      assert.equal(dEn, dCs, "en_US vs cs_CZ digest mismatch");
      assert.equal(dEn, dDa, "en_US vs da_DK digest mismatch");
      assert.equal(dEn, canonicalAuthoritySha256(payload), "taskLeaseDigest diverged from Unicode code-point SHA-256");
    }, { trials: 60, isSequence: false });
  } finally { en.close(); cs.close(); da.close(); }
});

test("PBT INV-4: evaluateQuotaSpendCommit request_digest is invariant across ICU locales", async () => {
  const modUrl = new URL("../../loopx/control_plane/quota/spend_commit.ts", import.meta.url).href;
  const script = `import {createInterface} from 'node:readline';import {evaluateQuotaSpendCommit} from ${JSON.stringify(modUrl)};` +
    `for await (const l of createInterface({input:process.stdin})) if(l) process.stdout.write((await evaluateQuotaSpendCommit(JSON.parse(l))).request_digest+'\\n');`;
  const [en, cs] = [new LocaleWorker("en_US.UTF-8", script), new LocaleWorker("cs_CZ.UTF-8", script)];
  try {
    await forAllAsync("inv4_spend_commit_digest_locale_invariance", PAYLOAD_GEN, async (meta) => {
      const req = spendPreviewReq("goal-cas", "agent-cas", { ...meta });
      const [dEn, dCs] = await Promise.all([en.eval(req), cs.eval(req)]);
      assert.equal(dEn, dCs, "quota spend request_digest differed between en_US and cs_CZ");
    }, { trials: 40, isSequence: false });
  } finally { en.close(); cs.close(); }
});

test("PBT INV-5: CLI Todo spend backfills record.effect_ref symmetrically with Replan spend", async () => {
  const idGen: Gen<{ goalId: string; agentId: string; todoId: string; replanId: string; turnId: string }> = {
    sample: (rng) => ({
      goalId: `goal-${rng.int(1, 9999)}`, agentId: `agent-${rng.int(1, 99)}`,
      todoId: `todo_${rng.int(1000, 99999)}`, replanId: `replan-${rng.int(1000, 99999)}`, turnId: `turn-${rng.int(1, 9999)}`,
    }),
  };
  await forAllAsync("inv5_cli_todo_vs_replan_effect_ref_symmetry", idGen, async ({ goalId, agentId, todoId, replanId, turnId }) => {
    const replanIdObj = settlementIdentityPayload({ goal_id: goalId, agent_id: agentId, replan_obligation_id: replanId, turn_instance_id: turnId });
    const replanEff = `${String(replanIdObj.effect_id)}#quota_spend`;
    const replanRes = await evaluateQuotaSpendCommit(spendPreviewReq(goalId, agentId, { turn_instance_id: turnId, replan_obligation_id: replanId, settlement_identity: replanIdObj }, { effect_id: replanEff }));
    assert.equal(replanRes.record?.effect_ref, replanEff);

    const todoIdObj = settlementIdentityPayload({ goal_id: goalId, agent_id: agentId, todo_id: todoId, turn_instance_id: turnId });
    const todoEff = `${String(todoIdObj.effect_id)}#quota_spend`;
    const todoRes = await evaluateQuotaSpendCommit(spendPreviewReq(goalId, agentId, { turn_instance_id: turnId, todo_id: todoId, settlement_identity: todoIdObj }, { effect_id: todoEff }));
    assert.equal(todoRes.record?.effect_ref, todoEff, "CLI Todo spend without preview.effect_ref must backfill record.effect_ref === request.effect_id");
  }, { trials: 40, isSequence: false });
});
