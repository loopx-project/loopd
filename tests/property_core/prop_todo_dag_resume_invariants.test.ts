import assert from "node:assert/strict";
import test from "node:test";

import type { JsonObject } from "../../loopx/control_plane/effect_program.ts";
import { EffectRuntimeRequestError } from "../../loopx/control_plane/effect_runtime_errors.ts";
import { completionDependencyCycles } from "../../loopx/control_plane/todos/completion_dependency.ts";
import { selectTodoCompletionState, TODO_COMPLETION_STATE_REQUEST_SCHEMA } from "../../loopx/control_plane/todos/completion_state.ts";
import { planTodoFieldUpdate, TODO_FIELD_UPDATE_REQUEST_SCHEMA } from "../../loopx/control_plane/todos/field_update.ts";
import {
  evaluateTodoResumeConditions,
  normalizePersistedTodoResumeWhen,
  normalizeTodoResumeWhen,
  TODO_RESUME_EVALUATION_REQUEST_SCHEMA_VERSION,
  TODO_RESUME_NORMALIZE_REQUEST_SCHEMA_VERSION,
} from "../../loopx/control_plane/todos/resume_condition.ts";
import { evaluateTodoSuccession, validateTodoSuccession } from "../../loopx/control_plane/todos/succession.ts";
import { projectGoalTaskGraphTopology, TASK_GRAPH_GOAL_TOPOLOGY_REQUEST } from "../../loopx/control_plane/work_items/task_graph.ts";
import { forAll, gen, type Gen, type Rng } from "./pbt_runner.ts";

interface GraphNode { id: string; done: boolean; dep: string | null; }

function hasCycle(start: string, edges: ReadonlyMap<string, string>): boolean {
  const seen = new Set<string>();
  for (let cur: string | undefined = start; cur !== undefined; cur = edges.get(cur)) {
    if (seen.has(cur)) return true;
    seen.add(cur);
  }
  return false;
}

const GRAPH_GEN: Gen<GraphNode[]> = {
  sample(rng: Rng): GraphNode[] {
    const ids = Array.from({ length: rng.int(2, 14) }, (_, i) => `todo_n_${String(i).padStart(2, "0")}`);
    const cyclic = rng.bool(0.5);
    return ids.map((id, i) => ({
      id, done: rng.bool(0.22),
      dep: cyclic ? (rng.bool(0.65) ? rng.pick(ids) : null) : (i > 0 && rng.bool(0.65) ? ids[rng.int(0, i - 1)]! : null),
    }));
  },
  *shrink(nodes) {
    if (nodes.length <= 2) return;
    const trimmed = nodes.slice(0, -1), keep = new Set(trimmed.map((n) => n.id));
    yield trimmed.map((n) => ({ ...n, dep: n.dep && keep.has(n.dep) ? n.dep : null }));
  },
};

test("PBT Todo DAG: cycle rejection, permutation invariance & strict topological depth", () => {
  forAll("todo_dag_cycle_and_topology_soundness", GRAPH_GEN, (nodes) => {
    const unfinished = new Map<string, string>();
    for (const n of nodes) if (!n.done && n.dep) unfinished.set(n.id, n.dep);
    const cycles = completionDependencyCycles(unfinished);
    for (const [id] of unfinished) {
      const actual = cycles.get(id) ?? null;
      assert.equal(actual !== null, hasCycle(id, unfinished), `cycle mismatch for ${id}`);
      if (actual) assert.equal(actual.todo_ids[0], [...actual.todo_ids].sort()[0]);
    }
    const items = nodes.map((n) => ({
      todo_id: n.id, role: "agent", status: n.done ? "done" : "open", task_class: "advancement_task",
      ...(n.dep ? { resume_when: `todo_done:${n.dep}` } : {}),
    }));
    const evalA = evaluateTodoResumeConditions({ schema_version: TODO_RESUME_EVALUATION_REQUEST_SCHEMA_VERSION, items, source_items: items });
    const evalB = evaluateTodoResumeConditions({ schema_version: TODO_RESUME_EVALUATION_REQUEST_SCHEMA_VERSION, items: [...items].reverse(), source_items: [...items].reverse() });
    const mapA = new Map((evalA.conditions as JsonObject[]).map((c) => [String(c.todo_id), c.condition as JsonObject]));
    const mapB = new Map((evalB.conditions as JsonObject[]).map((c) => [String(c.todo_id), c.condition as JsonObject]));
    for (const n of nodes) {
      if (!n.dep) continue;
      const cA = mapA.get(n.id)!, cB = mapB.get(n.id)!;
      assert.deepEqual(cA.dependency_cycle_todo_ids ?? null, cB.dependency_cycle_todo_ids ?? null);
      if (!n.done && hasCycle(n.id, unfinished)) {
        assert.equal(cA.satisfied, false);
        assert.equal(cA.invalid_state, n.dep === n.id ? "dependency_self_reference" : "dependency_cycle");
      }
    }
    const acyclic = nodes.map((n, idx) => ({
      todo_id: n.id, done: n.done, successor_todo_ids: [],
      ...(n.dep && nodes.findIndex((x) => x.id === n.dep) < idx ? { resume_when: `todo_done:${n.dep}` } : {}),
    }));
    const topo = projectGoalTaskGraphTopology({ schema_version: TASK_GRAPH_GOAL_TOPOLOGY_REQUEST, items: acyclic, node_limit: 200, source_truncated: false });
    assert.equal((topo.completeness as JsonObject).cycle_edge_count, 0);
    assert.equal((topo.completeness as JsonObject).topology_complete, true);
    const depths = new Map((topo.nodes as JsonObject[]).map((x) => [String(x.todo_id), Number(x.depth)]));
    for (const edge of topo.edges as JsonObject[]) {
      if (edge.relation === "depends_on") assert.ok(depths.get(String(edge.from_todo_id))! > depths.get(String(edge.to_todo_id))!);
    }
  }, { trials: 90, isSequence: false });
});

type TodoOp =
  | { kind: "claim"; agent: string } | { kind: "clear_claim" } | { kind: "defer"; resumeWhen: string }
  | { kind: "clear_resume_when" } | { kind: "block" } | { kind: "reopen" }
  | { kind: "complete"; noFollowup: boolean; hasSuccessor: boolean } | { kind: "supersede" };

const TODO_OP_GEN: Gen<TodoOp> = {
  sample(rng: Rng): TodoOp {
    const agent = rng.pick(["agent-alpha", "agent-beta", "agent-gamma"]);
    const ops: TodoOp[] = [
      { kind: "claim", agent }, { kind: "clear_claim" },
      { kind: "defer", resumeWhen: rng.pick(["todo_done:todo_dep1", "resume_at:2026-12-27T00:00:00Z", "capacity_available:gpu"]) },
      { kind: "clear_resume_when" }, { kind: "block" }, { kind: "reopen" },
      { kind: "complete", noFollowup: rng.bool(), hasSuccessor: rng.bool() }, { kind: "supersede" },
    ];
    return rng.pick(ops);
  },
};

test("PBT Todo State Machine: claim/defer/complete/supersede interleavings & succession", () => {
  forAll("todo_lifecycle_state_machine_invariants", gen.array(TODO_OP_GEN, 3, 14), (ops) => {
    let todo: JsonObject = {
      todo_id: "todo_primary", status: "open", claimed_by: null, resume_when: null,
      no_followup: false, completion_continuation: "", successor_todo_ids: [],
    };
    let supersededBy: string | null = null, seq = 0;

    for (const op of ops) {
      const updatedAt = `2026-12-26T10:00:${String(++seq % 60).padStart(2, "0")}Z`;
      const plan = (intent: JsonObject) => planTodoFieldUpdate({ schema_version: TODO_FIELD_UPDATE_REQUEST_SCHEMA, updated_at: updatedAt, todo, intent });
      if (op.kind === "claim") {
        const blocked = todo.status !== "open" || (todo.claimed_by !== null && todo.claimed_by !== op.agent);
        if (blocked) assert.throws(() => plan({ claimed_by: op.agent, claim_only: true }), EffectRuntimeRequestError);
        else { todo = { ...todo, ...plan({ claimed_by: op.agent, claim_only: true }).metadata_updates }; assert.equal(todo.claimed_by, op.agent); }
      } else if (op.kind === "clear_claim") {
        todo = { ...todo, ...plan({ clear_claim: true }).metadata_updates }; assert.equal(todo.claimed_by, null);
      } else if (op.kind === "defer") {
        todo = { ...todo, ...plan({ status: "deferred", resume_when: op.resumeWhen }).metadata_updates }; assert.equal(todo.status, "deferred");
      } else if (op.kind === "clear_resume_when") {
        if (todo.status === "deferred") assert.throws(() => plan({ clear_resume_when: true }), EffectRuntimeRequestError);
        else todo = { ...todo, ...plan({ clear_resume_when: true }).metadata_updates };
      } else if (op.kind === "block" || op.kind === "reopen") {
        const nextStatus = op.kind === "block" ? "blocked" : "open";
        todo = { ...todo, ...plan({ status: nextStatus }).metadata_updates }; assert.equal(todo.status, nextStatus);
      } else if (op.kind === "complete") {
        const call = () => selectTodoCompletionState({ schema_version: TODO_COMPLETION_STATE_REQUEST_SCHEMA, todo, requested_no_followup: op.noFollowup, has_successor: op.hasSuccessor });
        const effNoFollowup = op.noFollowup || todo.no_followup === true;
        if (effNoFollowup && op.hasSuccessor) assert.throws(call, EffectRuntimeRequestError);
        else {
          const st = call();
          todo = { ...todo, ...plan({ status: "done", completion_continuation: st.continuation, ...(op.hasSuccessor ? { successor_todo_ids: ["todo_succ_1"] } : {}) }).metadata_updates, no_followup: effNoFollowup };
          assert.equal(todo.status, "done");
        }
      } else if (op.kind === "supersede") { supersededBy = `todo_sup_${seq}`; todo = { ...todo, status: "done" }; }

      const rows: JsonObject[] = [{
        todo_id: "todo_primary", status: todo.status, active: true, advancement: true, no_followup: todo.no_followup === true,
        context_fields: ["action_kind"], successors: Array.isArray(todo.successor_todo_ids) ? todo.successor_todo_ids : [],
        superseded_by: supersededBy, unblocks: null, resumes: null, handoff: true, done: todo.status === "done", route_flag: null, legacy_route_label: "",
      }];
      if (supersededBy) rows.push({
        todo_id: supersededBy, status: "open", active: true, advancement: true, no_followup: false, context_fields: ["action_kind"],
        successors: [], superseded_by: null, unblocks: null, resumes: null, handoff: false, done: false, route_flag: null, legacy_route_label: "",
      });
      const primary = validateTodoSuccession(rows[0], evaluateTodoSuccession(rows)[0]);
      assert.ok(!(primary.successor_todo_ids as string[]).includes("todo_primary"));
      if (supersededBy) assert.equal(primary.handoff_state, "superseded");
    }
  }, { trials: 90, isSequence: true });
});

test("PBT resume_condition: idempotence, UTC offset canonicalization & clock monotonicity", () => {
  const resumeGen: Gen<{ raw: string; equivUtc: string | null; t1: string; t2: string }> = {
    sample(rng: Rng) {
      const kind = rng.pick(["todo_done", "monitor_changed", "pr_merged", "capacity_available", "resume_at", "bad"] as const);
      const baseMs = Date.UTC(2026, rng.int(0, 11), rng.int(1, 28), rng.int(0, 23), rng.int(0, 59), rng.int(0, 59));
      const t1 = new Date(baseMs - rng.int(0, 3600) * 1000).toISOString().replace(".000Z", "Z");
      const t2 = new Date(baseMs + rng.int(0, 3600) * 1000).toISOString().replace(".000Z", "Z");
      if (kind === "todo_done") return { raw: `  TODO_DONE:todo_${rng.int(100, 9999)}  `, equivUtc: null, t1, t2 };
      if (kind === "monitor_changed") return { raw: `monitor_changed:todo_mon_${rng.int(1, 99)}${rng.bool() ? `@scope_${rng.int(1, 9)}` : ""}`, equivUtc: null, t1, t2 };
      if (kind === "pr_merged") return { raw: `pr_merged:org/repo#${rng.int(1, 99999)}`, equivUtc: null, t1, t2 };
      if (kind === "capacity_available") return { raw: `CAPACITY_AVAILABLE:gpu_${rng.int(1, 9)}`, equivUtc: null, t1, t2 };
      if (kind === "resume_at") {
        const offMin = rng.pick([-420, -300, 0, 330, 480]), d = new Date(baseMs + offMin * 60_000), p = (n: number) => String(n).padStart(2, "0");
        const tz = offMin === 0 ? "Z" : `${offMin > 0 ? "+" : "-"}${p(Math.floor(Math.abs(offMin) / 60))}:${p(Math.abs(offMin) % 60)}`;
        const raw = `resume_at:${d.getUTCFullYear()}-${p(d.getUTCMonth() + 1)}-${p(d.getUTCDate())}T${p(d.getUTCHours())}:${p(d.getUTCMinutes())}:${p(d.getUTCSeconds())}${tz}`;
        return { raw, equivUtc: `resume_at:${new Date(baseMs).toISOString().replace(".000Z", "Z")}`, t1, t2 };
      }
      return { raw: rng.pick(["", "resume_at:2026-02-30T00:00:00Z", "resume_at:2026-12-26T10:00:00", "unknown:foo"]), equivUtc: null, t1, t2 };
    },
  };
  forAll("resume_condition_roundtrip_and_monotonicity", resumeGen, ({ raw, equivUtc, t1, t2 }) => {
    const n1 = normalizeTodoResumeWhen({ schema_version: TODO_RESUME_NORMALIZE_REQUEST_SCHEMA_VERSION, resume_when: raw });
    if (n1 !== null) {
      assert.equal(normalizeTodoResumeWhen({ schema_version: TODO_RESUME_NORMALIZE_REQUEST_SCHEMA_VERSION, resume_when: n1 }), n1);
      assert.equal(normalizePersistedTodoResumeWhen(raw), n1);
    }
    if (equivUtc !== null) {
      assert.equal(n1, equivUtc);
      const item = { todo_id: "todo_clock", role: "agent", status: "open", task_class: "advancement_task", resume_when: n1 };
      const sat = (t: string) => ((evaluateTodoResumeConditions({ schema_version: TODO_RESUME_EVALUATION_REQUEST_SCHEMA_VERSION, items: [item], source_items: [item], evaluated_at: t }).conditions as JsonObject[])[0]!.condition as JsonObject).satisfied === true;
      if (sat(t1)) assert.equal(sat(t2), true, `resume_at satisfaction must be monotonic: ${t1} <= ${t2}`);
    }
  }, { trials: 120, isSequence: false });
});
