import assert from "node:assert/strict";
import { appendFile, mkdir, mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import test from "node:test";

import type { JsonObject } from "../../loopx/control_plane/effect_program.ts";
import { appendJsonLine, appendJsonLineSync } from "../../loopx/control_plane/effect_runtime_io.ts";
import {
  committedGoalRolloutEvents,
  goalRolloutEventLogPath,
  readGoalRolloutEventSnapshot,
  ROLLOUT_EVENT_SCHEMA_VERSION,
  strictGoalRolloutEvents,
} from "../../loopx/control_plane/rollout_receipt_log.ts";
import { forAllAsync, gen, type Gen, type Rng } from "./pbt_runner.ts";

type StepKind = "commit_sync" | "commit_async" | "torn_complete_json" | "torn_partial_json";
interface JsonlStep { kind: StepKind; seq: number; cutRatio: number; }

const STEP_GEN: Gen<JsonlStep> = {
  sample(rng: Rng): JsonlStep {
    const r = rng.float();
    const kind: StepKind =
      r < 0.35 ? "commit_sync" : r < 0.65 ? "commit_async" : r < 0.85 ? "torn_complete_json" : "torn_partial_json";
    return { kind, seq: rng.int(1, 99_999), cutRatio: 0.15 + rng.float() * 0.7 };
  },
};

function rolloutRow(goalId: string, runId: string, step: number): JsonObject {
  return {
    schema_version: ROLLOUT_EVENT_SCHEMA_VERSION, event_kind: "quota_should_run",
    goal_id: goalId, agent_id: "agent-pbt", run_id: runId,
    recorded_at: `2026-12-26T10:${String(Math.floor(step / 60)).padStart(2, "0")}:${String(step % 60).padStart(2, "0")}Z`,
  };
}

test("PBT JSONL reader: committedGoalRolloutEvents never certifies unterminated tail", async () => {
  const root = await mkdtemp(join(tmpdir(), "pbt-jsonl-read-"));
  let caseNo = 0;
  try {
    const scenarioGen: Gen<{ count: number; tail: "none" | "complete_no_nl" | "partial_no_nl"; cut: number }> = {
      sample: (rng) => ({
        count: rng.int(0, 12),
        tail: rng.pick(["none", "complete_no_nl", "partial_no_nl"] as const),
        cut: 0.1 + rng.float() * 0.8,
      }),
      *shrink(v) { if (v.count > 0) yield { ...v, count: 0 }; },
    };

    await forAllAsync("jsonl_reader_committed_only_tail", scenarioGen, async ({ count, tail, cut }) => {
      const goalId = `goal-rd-${++caseNo}`;
      const logPath = goalRolloutEventLogPath(root, goalId);
      await mkdir(dirname(logPath), { recursive: true });
      const expected: string[] = [];
      let content = "";
      for (let i = 0; i < count; i++) {
        const runId = `committed-${i}`;
        expected.push(runId);
        content += `${JSON.stringify(rolloutRow(goalId, runId, i))}\n`;
      }
      if (tail === "complete_no_nl") content += JSON.stringify(rolloutRow(goalId, "uncommitted-tail", count));
      else if (tail === "partial_no_nl") {
        const raw = JSON.stringify(rolloutRow(goalId, "torn-tail", count));
        content += raw.slice(0, Math.max(1, Math.floor(raw.length * cut)));
      }
      await appendFile(logPath, content, "utf8");
      const snap = await readGoalRolloutEventSnapshot(root, goalId);
      assert.deepEqual(committedGoalRolloutEvents(snap).map((e) => e.run_id), expected);
      if (tail === "complete_no_nl") {
        assert.equal(snap?.unterminatedRecordLine, count + 1);
        assert.deepEqual(strictGoalRolloutEvents(snap).map((e) => e.run_id), expected);
      }
    }, { trials: 50, isSequence: false });
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("PBT INV-3: appendJsonLineSync/appendJsonLine truncate torn tails without fabricating commits", async () => {
  const root = await mkdtemp(join(tmpdir(), "pbt-jsonl-inv3-"));
  let caseNo = 0;
  try {
    await forAllAsync("inv3_ts_append_truncates_unterminated_tail", gen.array(STEP_GEN, 2, 10), async (steps) => {
      const goalId = `goal-inv3-${++caseNo}`;
      const logPath = goalRolloutEventLogPath(root, goalId);
      await mkdir(dirname(logPath), { recursive: true });
      const expected: string[] = [];
      let hasTornTail = false;

      for (let i = 0; i < steps.length; i++) {
        const step = steps[i]!;
        const runId = `run-${i}-${step.seq}`;
        if (step.kind === "commit_sync") {
          appendJsonLineSync(logPath, rolloutRow(goalId, runId, i));
          expected.push(runId);
          hasTornTail = false;
        } else if (step.kind === "commit_async") {
          await appendJsonLine(logPath, rolloutRow(goalId, runId, i));
          expected.push(runId);
          hasTornTail = false;
        } else {
          const raw = JSON.stringify(rolloutRow(goalId, `uncommitted-${runId}`, i));
          const frag = step.kind === "torn_complete_json" ? raw : raw.slice(0, Math.max(1, Math.floor(raw.length * step.cutRatio)));
          await appendFile(logPath, frag, "utf8");
          hasTornTail = true;
        }
        const snap = await readGoalRolloutEventSnapshot(root, goalId);
        assert.deepEqual(
          committedGoalRolloutEvents(snap).map((e) => e.run_id), expected,
          `step ${i} (${step.kind}): committed rows diverged from commit-by-newline oracle`,
        );
        if (!hasTornTail) {
          assert.deepEqual(
            strictGoalRolloutEvents(snap).map((e) => e.run_id), expected,
            `step ${i} (${step.kind}): strict readback failed after TS append`,
          );
          const rawDisk = await readFile(logPath);
          assert.equal(rawDisk[rawDisk.length - 1], 0x0a);
        }
      }
    }, { trials: 50, isSequence: true });
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
