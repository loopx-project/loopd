/** Retired file-shadow outbox drain endpoint. SQLite is the single canonical
 * authority; the legacy shadow_lock_host.py subprocess drainer is retired. */
import type { JsonObject } from "../effect_program.ts";

export const SHADOW_DRAIN_SCHEMA = "loopx_shadow_drain_v0";
export const SHADOW_EXACT_DRAIN_SCHEMA = "loopx_shadow_drain_v1";

export async function drainShadowOutbox(value: unknown): Promise<JsonObject> {
  const req = typeof value === "object" && value !== null ? (value as JsonObject) : {};
  const schema = req.schema_version === SHADOW_EXACT_DRAIN_SCHEMA ? SHADOW_EXACT_DRAIN_SCHEMA : SHADOW_DRAIN_SCHEMA;
  return {
    schema_version: schema,
    goal_id: typeof req.goal_id === "string" ? req.goal_id : "",
    outcome: "retired",
    reason_code: "local_authority_shadow_retired",
    ok: false,
    config_enabled: req.config_enabled === true,
    delivered: 0, replayed: 0, reconciled: 0, no_op: 0, reseeded: 0, reclaimed_residue: 0,
    pending_after: 0, prepared_only_after: 0, in_flight_partitions: [], budget_exhausted: false,
    stopped_at: null, store_identity: null, provider_revision: null, last_cursor: null,
    cursor_before: null, cursor_after: null, head_digest: null, candidate_readback_verified: null,
    entries: [], drained_count: 0,
  };
}
