# loopd Protocol Specification (`v1`, Schema `v4`)

This document specifies the wire framing, concurrency and durability semantics, error model, SQLite Schema v4 tables, and RPC methods exposed by `loopd` over a local Unix Domain Socket. Wire framing remains backward-compatible (`protocol_version: "v1"`), while storage and kernel semantics target Schema v4 (`schema_version: 4` and `sweep_interval_ms` surfaced by `system.health`), adding built-in lease reaping, task capability routing, anti-self-review verification integrity, server-side board visibility filtering, 3-RPC credential lease fencing (`auth.*`), and 6-signal `RunawayGuard`.

## 1. Method Inventory

`loopd` exposes **8 orthogonal kernel primitives** plus `system` daemon administration (**45 RPCs total across 9 namespaces**: `3` system + `42` core):

| Namespace | Count | Methods |
| --- | --- | --- |
| `system` | 3 | `health`, `stats`, `shutdown` |
| `goal` | 4 | `create`, `get`, `list`, `transition` |
| `task` | 9 | `add`, `get`, `list`, `claim`, `complete`, `fail`, `supersede`, `wait`, `requeue` |
| `lease` | 4 | `acquire`, `renew`, `release`, `sweep_expired` |
| `turn` | 6 | `begin`, `record_event`, `settle`, `recover`, `ledger`, `watch` |
| `budget` | 6 | `configure`, `admit`, `spend`, `void`, `release`, `status` |
| `verify` | 5 | `register_gate`, `record_result`, `decide_human`, `list_results`, `evaluate` |
| `board` | 5 | `register`, `post`, `read`, `watch`, `snapshot` |
| `auth` | 3 | `status`, `lease`, `revoke` |

## 2. Transport and Wire Framing

### 2.1 Unix Domain Socket

- **Address family**: `AF_UNIX`, `SOCK_STREAM`.
- **Socket path resolution**: `--socket <path>` CLI flag, else `$LOOPD_SOCKET`, else `$HOME/.loopd/loopd.sock`.
- **Database path resolution**: `--db <path>` CLI flag, else `$LOOPD_DB`, else `$HOME/.loopd/loopd.sqlite`.
- **Permissions**: The daemon applies `chmod 0600` to the socket path immediately upon bind.
- **Safe stale-socket recovery**: If `socketPath` already exists on startup, `loopd` probes it with `connect()`.
  - If a live daemon accepts the connection, startup MUST fail fast with `EADDRINUSE` and NEVER unlink the live socket.
  - If the probe fails with `ECONNREFUSED`, `loopd` unlinks the stale socket file and binds cleanly.
- **Built-in periodic lease reaper**: `--sweep-interval-ms <int>` (default `5000`; `0` disables the timer for deterministic unit/DST control) runs a lightweight non-overlapping sweep invoking atomic `lease.sweep_expired` reclamation when expired leases or due timer waits exist.
- **Graceful shutdown**: On `system.shutdown`, `SIGTERM`, or `SIGINT`, `loopd` stops accepting new connections, cancels the periodic `--sweep-interval-ms` timer (`clearInterval`), immediately aborts all parked `turn.watch` and `board.watch` long-poll waiters with `UNAVAILABLE` *before* draining regular in-flight requests (preventing shutdown stalls), flushes queued writes, runs `PRAGMA wal_checkpoint(PASSIVE)`, closes SQLite handles, and unlinks the socket and PID files.

### 2.2 NDJSON Envelopes

Every message is a single UTF-8 JSON object terminated by `\n` (`0x0a`). Maximum frame size is **4 MiB** (`4,194,304` bytes).

Request:
```json
{"id":"req-1","method":"goal.create","params":{"title":"harden-wal"}}
```

Success response:
```json
{"id":"req-1","ok":true,"result":{...}}
```

Error response:
```json
{"id":"req-1","ok":false,"error":{"code":"CONFLICT","message":"version mismatch","details":{"expected":1,"actual":2}}}
```

Framing rules:
- `id` is a caller-chosen string or integer echoed verbatim in the matching response.
- `params` is a JSON object (defaults to `{}` when omitted).
- Clients MAY pipeline multiple requests on one socket and open many concurrent sockets; responses match by `id` and may complete out of order.
- Malformed JSON, non-object envelopes, missing `method`, or frames exceeding `4 MiB` return `{"id":null,"ok":false,"error":{"code":"INVALID_ARGUMENT",...}}` without crashing the daemon or affecting peer sockets.

## 3. Storage Execution Model and Core Invariants

### 3.1 Single-Writer WAL Group Commit and Read-Only Pool

`loopd` uses Node.js 24 built-in `node:sqlite` (`DatabaseSync`) with zero external file locks (`O_EXCL`, `flock`, and `.ts-effect.lock` are forbidden).

- **Writer handle** (1 dedicated read-write handle):
  `PRAGMA journal_mode = WAL`, `PRAGMA synchronous = NORMAL`, `PRAGMA journal_size_limit = 67108864`, `PRAGMA temp_store = MEMORY`, `PRAGMA busy_timeout = 5000`, `PRAGMA foreign_keys = ON`.
- **Group commit batching**: Concurrent mutating RPCs enqueue into an in-process single-writer actor and flush together inside a single `BEGIN IMMEDIATE ... COMMIT` transaction (default `--max-batch 64`, `--flush-ms 2`; flushes immediately when queue length reaches `maxBatchSize`).
- **Post-commit watch hook**: Immediately after `COMMIT` succeeds (never on rollback), the writer notifies `LedgerWatchHub` with the current `MAX(ledger_events.seq)` (skipped when zero ledger watchers are active) and any committed `BoardCommitNotice` records so parked `turn.watch` and targeted `board.watch` calls wake with sub-millisecond latency, zero polling, and zero per-watcher event buffering.
- **Per-operation savepoint isolation**: Each operation `i` inside a batch executes inside `SAVEPOINT sp_i`. On success `RELEASE sp_i`; on business error `ROLLBACK TO sp_i; RELEASE sp_i`. A rejected write never aborts valid sibling writes in the same batch.
- **Read-only pool**: Read-only RPCs (`system.health`, `system.stats`, `goal.get`, `goal.list`, `task.get`, `task.list`, `turn.recover`, `turn.ledger`, `turn.watch`, `budget.admit` when `!reserve`, `budget.status`, `verify.list_results`, `verify.evaluate`, `board.read` when `!advance_cursor`, `board.snapshot`, `board.watch` reads, and `auth.status`) execute on a pool of `readOnly: true` handles with `PRAGMA query_only = ON`, `PRAGMA busy_timeout = 5000`, and `PRAGMA temp_store = MEMORY` without blocking behind write flushes.

### 3.2 Locale-Invariant SHA-256 Canonicalization (`INV-4`)

All digests (`request_digest`, `ledger_events.digest`) are computed as lowercase 64-hex `SHA-256(UTF-8(canonicalJson(value)))`:

1. `null`, `boolean`, finite `number` (`-0` normalized to `0`), and `string` serialize via RFC 8259 JSON escaping. Non-finite numbers (`NaN`, `±Infinity`) are rejected with `INVALID_ARGUMENT`.
2. Arrays preserve element order.
3. Objects omit `undefined` properties and sort own enumerable keys strictly by **UTF-16 code unit order**:
   `a < b ? -1 : a > b ? 1 : 0`.
4. No insignificant whitespace is emitted.
5. `String.prototype.localeCompare()` and ICU collation MUST NOT be used. Identical logical payloads MUST produce byte-identical canonical JSON and identical SHA-256 digests under `LC_ALL=C`, `en_US.UTF-8`, `cs_CZ.UTF-8`, `da_DK.UTF-8`, and `tr_TR.UTF-8` regardless of key insertion order.

### 3.3 Idempotent `effect_id` CAS Semantics (`INV-4`, `INV-5`)

Idempotent mutating RPCs (`turn.settle`, `budget.admit` with `reserve: true`, `budget.spend`, `verify.decide_human`, and `board.post` when `effect_id` is supplied) compute `request_digest = sha256(canonicalJson(normalized_params))`:

- The mutation and its `idempotency_receipts(effect_id, request_digest, response_json, created_at_ms)` row commit atomically in the same SQLite transaction.
- **Exact replay** (same `effect_id`, identical `request_digest`): returns the persisted `response_json` (`replayed: true`) with zero side-effect re-execution (no double-debit, no duplicate ledger or board row).
- **Conflicting replay** (same `effect_id`, different `request_digest`): rejected atomically with `CONFLICT`.
- **Idempotency precedence over freshness gates**: On idempotent RPCs that also accept `if_ledger_seq` (`turn.settle`, `verify.decide_human`) or `if_channel_seq` (`board.post`), `idempotency_receipts` MUST be checked **before** freshness gating so retries of an already-committed `effect_id` succeed even after subsequent events advance `MAX(seq)`.
- **`effect_ref` symmetry (`INV-5`)**: `budget.spend` ALWAYS records `effect_ref = effect_id` symmetrically whether the caller supplies `todo_id`, `replan_id`, both, or neither.

### 3.4 Monotonic Fencing Tokens (`INV-9`)

- Every `lease.acquire` that grants a lease strictly increments `fencing_token` (`new_token = previous_token + 1`, starting at `1`) per `resource_key`.
- `lease.renew` MUST verify exact `(owner, fencing_token)` match AND `expires_at_ms > now_ms`; it updates `expires_at_ms` in place without allocating a second lease or leaking active ownership (`INV-9`).
- `lease.release` MUST verify exact `(owner, fencing_token)` match and clears active ownership while preserving the high-water `fencing_token`.
- Mutating a leased task (`task.complete`, `task.fail`, `task.supersede`, `task.wait`, `task.requeue`) or settling a turn (`turn.settle` with `fencing_token`) with a stale or mismatched `fencing_token` fails with `LEASE_EXPIRED` or `CONFLICT`.

### 3.5 Optimistic Version CAS and FreshnessGates (`if_ledger_seq`, `if_channel_seq`)

- **Optimistic row version**: `goals.version` and `tasks.version` initialize to `1` and increment by `+1` on every committed mutation. Supplying `expected_version` fails atomically with `CONFLICT` if `current_version !== expected_version`.
- **Goal-wide FreshnessGate (`if_ledger_seq`)**: Optional non-negative integer accepted on `goal.transition`, `task.{add,claim,complete,fail,supersede,wait,requeue}`, `turn.{begin,settle}`, and `verify.{register_gate,record_result,decide_human}`. Checked inside the single-writer SQLite transaction via `SELECT COALESCE(MAX(seq), 0) FROM ledger_events WHERE goal_id = ?`: if `current_seq > if_ledger_seq`, the mutation fails atomically with `CONFLICT` and error details `{"goal_id", "expected_seq", "current_seq"}`.
- **Channel-scoped FreshnessGate (`if_channel_seq`)**: Optional non-negative integer accepted on `board.post`. Checked inside the single-writer SQLite transaction via `SELECT COALESCE(MAX(seq), 0) FROM board_messages WHERE goal_id = ? AND channel = ?`: if `current_seq > if_channel_seq`, the post fails atomically with `CONFLICT` and details `{"goal_id", "channel", "expected_seq", "current_seq", "missed_count"}`, avoiding false conflicts across independent channels. As specified in Section 3.3, `idempotency_receipts` takes precedence before both freshness gates on idempotent RPCs.

### 3.6 Backing SQLite Schema Summary (`Schema v4`, 15 Tables)

Idempotent `migrateSchema(db)` inspects `PRAGMA table_info(...)` before applying `ALTER TABLE`, creates `budget_reservations`, `board_members`, `board_messages`, `auth_leases`, and v2/v3/v4 indexes, and migrates legacy `turns.status = 'active'` rows to canonical `'running'`, allowing fresh v0.4 databases and existing v0.1/v0.2/v0.3 databases to upgrade in place without data loss.

| Table | Primary Key / Key Columns |
| --- | --- |
| `goals` | `id PK, title, spec_json, status, version, created_at_ms, updated_at_ms, wait_spec_json, max_no_progress_turns, no_progress_streak` |
| `tasks` | `id PK, goal_id, title, payload_json, status, owner, lease_fencing_token, superseded_by, version, created_at_ms, updated_at_ms, wait_spec_json, attempt_count, max_attempts, not_before_ms, last_failure_class, role (DEFAULT ''), tags_json (DEFAULT '[]')` |
| `task_deps` | `(task_id, depends_on_id) PK` |
| `leases` | `resource_key PK, owner, fencing_token, expires_at_ms, updated_at_ms` |
| `turns` | `id PK, goal_id, task_id, agent_id, status (DEFAULT 'running'), effect_id UNIQUE, result_json, started_at_ms, settled_at_ms, failure_class, progress_made, runaway_state_json` |
| `ledger_events` | `seq INTEGER PK AUTOINCREMENT, goal_id, turn_id, kind, payload_json, digest, created_at_ms` |
| `budgets` | `goal_id PK, limit_units, spent_units, reserved_units, updated_at_ms` |
| `budget_entries` | `effect_id PK, goal_id, turn_id, todo_id, replan_id, effect_ref, units, kind, request_digest, voided, created_at_ms` |
| `budget_reservations` | `effect_id PK, goal_id, turn_id, units, status ('active'\|'settled'\|'released'), request_digest, created_at_ms, resolved_at_ms` |
| `verifier_gates` | `id PK, goal_id, name, required, spec_json, created_at_ms, kind ('automated'\|'human'), task_id, require_independent_reviewer (DEFAULT 0)` |
| `verifier_results` | `id PK, gate_id, goal_id, turn_id, passed, evidence_json, created_at_ms, decision ('approve'\|'reject'\|'redirect'), actor, note, effect_id UNIQUE, subject_sha, artifact_refs_json (DEFAULT '[]')` |
| `idempotency_receipts` | `effect_id PK, request_digest, response_json, created_at_ms` |
| `board_members` | `(goal_id, agent_id) PK, role (DEFAULT 'worker'), state ('working'\|'waiting'\|'stopped'\|'killed'), channels_json (DEFAULT '["main"]'), parked_since_seq, mentions_only (DEFAULT 1), last_read_seq, last_post_seq, updated_at_ms` |
| `board_messages` | `seq INTEGER PK AUTOINCREMENT, goal_id, channel (DEFAULT 'main'), sender, mentions_json, kind ('brief'\|'update'\|'review'\|'blocker'\|'handoff'\|'done'\|'decision'), refs_json, artifacts_json, visibility ('public'\|'agent_only'\|'quiet_for_people'), body, effect_id (UNIQUE WHERE NOT NULL), created_at_ms` |
| `auth_leases` | `principal PK, generation (DEFAULT 1), status (DEFAULT 'active'), scopes_json (DEFAULT '[]'), lease_token_sha256, expires_at_ms, updated_at_ms` |

## 4. Error Codes

| Code | Meaning | Retryable | Primary Triggers |
| --- | --- | --- | --- |
| `INVALID_ARGUMENT` | Malformed frame, invalid/missing field, invalid/killed `@mention`, invalid `artifact://sha256/...` URI, `auth.lease` cap violation (`min_validity_ms > 300_000` / `ttl_ms > 3_600_000`), `body > 64 KiB`, unconditioned `waiting_external`, negative units, frame `> 4 MiB` | No | Any RPC |
| `NOT_FOUND` | Referenced `goal_id`, `task_id`, `turn_id`, `gate_id`, `resource_key`, `principal`, or `effect_id` does not exist | No | `*.get`, `transition`, `claim`, `complete`, `fail`, `supersede`, `wait`, `requeue`, `renew`, `release`, `settle`, `void`, `budget.release`, `record_result`, `decide_human`, `board.*`, `auth.*` |
| `CONFLICT` | `expected_version` mismatch, stale `if_ledger_seq` / `if_channel_seq`, `task.claim` role mismatch, `SELF_REVIEW_FORBIDDEN`, `auth.revoke` `generation` mismatch, illegal state transition, `effect_id` digest mismatch, active lease held by peer, unmet upstream deps, `not_before_ms > now`, attempts exhausted, already settled/voided/non-human gate | Re-read first | `goal.transition`, `task.*`, `lease.acquire/release`, `turn.settle`, `budget.admit/spend/void/release`, `verify.record_result/decide_human`, `board.post`, `auth.revoke` |
| `LEASE_EXPIRED` | Lease past `expires_at_ms` or supplied `fencing_token` stale/mismatched | Re-acquire | `lease.renew`, `lease.release`, `task.claim/complete/fail/supersede/wait/requeue`, `turn.settle` |
| `CYCLE_DETECTED` | Dependency edge introduces a cycle (including self-dependency) in `task_deps` | No | `task.add`, `task.supersede`, `verify.decide_human` (`redirect`) |
| `BUDGET_EXCEEDED` | Requested spend/reservation/limit violates `spent_units + reserved_units + units <= limit_units` | No | `budget.configure`, `budget.admit` (`reserve: true`), `budget.spend` |
| `GATE_FAILED` | Required verification gate missing, latest result failed (`passed = 0`), or `subject_sha` stale vs `expected_subject_sha` | After re-verify | `verify.evaluate` (`strict: true`), guarded `goal.transition` |
| `METHOD_NOT_FOUND` | Unknown RPC method name | No | Router dispatch |
| `UNAVAILABLE` | Daemon shutting down or `turn.watch`/`board.watch` concurrent watcher cap (`512`) reached | Backoff/reconnect | `turn.watch`, `board.watch`, in-flight shutdown abort |
| `INTERNAL_ERROR` | Unexpected storage or runtime failure | Inspect logs | Any RPC |

## 5. RPC Specifications

Timestamps (`*_at_ms`) are integer Unix epoch milliseconds sourced from the daemon's injectable clock (`Date.now` in production; virtual clock in DST).

Shared v0.2 value shapes:
- `WaitSpec`: `{"resume_at_ms?":number (>0),"condition?":string,"reason?":string,"gate_id?":string}`. For `waiting_external`, `wait_spec` MUST include at least one of `resume_at_ms`, `condition`, or `reason` (unconditioned zombie waits fail closed with `INVALID_ARGUMENT`).
- `FailureClass`: `"retryable" | "fatal" | "outcome_unknown"`.
- `CircuitBreakerAction`: `"waiting_human" | "paused" | "failed"` (default `"waiting_human"`).

### 5.1 `system.*` (3 RPCs)

- **`system.health`** (read)
  - Params: `{}`
  - Result: `{"status":"ok","pid":12345,"uptime_ms":1042,"socket":"/tmp/loopd.sock","db":"/tmp/loopd.sqlite","protocol_version":"v1","schema_version":4,"sweep_interval_ms":5000}`
- **`system.stats`** (read)
  - Params: `{}`
  - Result: `{"pid":12345,"uptime_ms":1042,"protocol_version":"v1","socket":"/tmp/loopd.sock","db":"/tmp/loopd.sqlite","total_requests":1200,"total_errors":3,"in_flight":2,"active_connections":4,"latency_ms":{"count":1200,"min":0.1,"max":4.2,"mean":0.5,"p50":0.4,"p95":1.2,"p99":2.8},"storage":{"batchesCommitted":42,"opsCommitted":960,"opsFailed":3,"avgBatchSize":22.8,"maxBatchSize":64,"queueDepth":0,"busyErrors":0,"walMode":"wal","synchronous":"NORMAL","readPoolSize":4,"totalReads":240}}` (storage fields are also surfaced at top level for compatibility).
- **`system.shutdown`** (admin)
  - Params: `{}`
  - Result: `{"status":"shutting_down","pid":12345}` — aborts parked `turn.watch` and `board.watch` waiters immediately with `UNAVAILABLE`, drains regular in-flight requests, flushes pending WAL writes, checkpoints, closes handles, and unlinks socket/PID files.

### 5.2 `goal.*` (4 RPCs)

Legal goal state transitions (9 statuses):
- `draft` -> `active`, `canceled`
- `active` -> `paused`, `waiting_external`, `waiting_human`, `verifying`, `failed`, `canceled`
- `paused` -> `active`, `waiting_external`, `waiting_human`, `canceled`
- `waiting_external` -> `active`, `waiting_human`, `paused`, `failed`, `canceled`
- `waiting_human` -> `active`, `waiting_external`, `paused`, `failed`, `canceled`
- `verifying` -> `completed`, `active`, `waiting_human`, `failed`, `canceled`
- Terminal states (`completed`, `failed`, `canceled`): no outgoing transitions (`CONFLICT`).

Goal object shape: `{"id","title","spec","status","version","created_at_ms","updated_at_ms","wait_spec","max_no_progress_turns","no_progress_streak"}`.

- **`goal.create`** (write)
  - Params: `{"id?":string,"title":string,"spec?":object,"status?":"draft"|"active","max_no_progress_turns?":number,"circuit_breaker_action?":CircuitBreakerAction}`
  - Result: `{"goal":Goal}` (`status: "draft"` by default, `version: 1`, `no_progress_streak: 0`; appends `goal.created` ledger event).
  - Semantics: `max_no_progress_turns` (`>= 0`, default `0` = disabled) and `circuit_breaker_action` (`"waiting_human" | "paused" | "failed"`, default `"waiting_human"`) may be passed top-level or in `spec`.
  - Errors: `INVALID_ARGUMENT`, `CONFLICT` (duplicate explicit `id`).
- **`goal.get`** (read)
  - Params: `{"id":string}`
  - Result: `{"goal":Goal}`
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`.
- **`goal.list`** (read)
  - Params: `{"status?":string,"limit?":number,"offset?":number}`
  - Result: `{"goals":Goal[]}`
  - Errors: `INVALID_ARGUMENT`.
- **`goal.transition`** (write)
  - Params: `{"id":string,"to_status":string,"expected_version?":number,"reason?":string,"wait_spec?":WaitSpec,"if_ledger_seq?":number}`
  - Result: `{"goal":Goal}` (increments `version` by `+1`; appends `goal.transitioned` ledger event).
  - Semantics: Enforces legal edges, `expected_version` CAS, and `if_ledger_seq` freshness. Entering `waiting_external` requires a non-empty `wait_spec` (`resume_at_ms`, `condition`, or `reason`); entering `waiting_human` accepts optional `wait_spec`; leaving waiting states clears `wait_spec` to `null`. Transitioning `waiting_human` or `paused` -> `active` resets `no_progress_streak = 0`. Transitioning `verifying -> completed` fails closed with `GATE_FAILED` unless all required verifier gates (`automated` and `human`) have latest `passed = 1`.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `GATE_FAILED`.

### 5.3 `task.*` (9 RPCs)

Task statuses (7): `pending`, `claimed`, `waiting_external`, `waiting_human`, `completed`, `failed`, `superseded`. Sibling DAG branches remain independently claimable while another task is in `waiting_external` or `waiting_human`.

Task object shape: `{"id","goal_id","title","payload","status","owner","lease_fencing_token","superseded_by","depends_on","version","created_at_ms","updated_at_ms","wait_spec","attempt_count","max_attempts","not_before_ms","last_failure_class","role","tags"}`.

- **`task.add`** (write)
  - Params: `{"id?":string,"goal_id":string,"title":string,"payload?":object,"depends_on?":string[],"max_attempts?":number,"not_before_ms?":number,"role?":string,"tags?":string[],"if_ledger_seq?":number}` (`max_attempts >= 1`, default `3`; `not_before_ms >= 0`, default `0`; `role` defaults to `""`; `tags` normalized to trimmed non-empty strings)
  - Result: `{"task":Task}` (`status: "pending"`, `version: 1`, `attempt_count: 0`).
  - Semantics: Verifies `goal_id`, `if_ledger_seq`, and every `depends_on` task exist; runs DFS over `task_deps` rejecting any cycle or self-dependency with `CYCLE_DETECTED`.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `CYCLE_DETECTED`.
- **`task.get`** (read)
  - Params: `{"id":string}`
  - Result: `{"task":Task}`
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`.
- **`task.list`** (read)
  - Params: `{"goal_id?":string,"status?":string,"owner?":string,"role?":string,"tag?":string,"ready_only?":boolean,"limit?":number,"offset?":number}`
  - Result: `{"tasks":Task[]}`
  - Semantics: Optional `role` and `tag` capability filters compose with `ready_only: true` (`status = 'pending' AND not_before_ms <= now_ms AND attempt_count < max_attempts` with all upstream `depends_on` tasks `completed`).
  - Errors: `INVALID_ARGUMENT`.
- **`task.claim`** (write)
  - Params: `{"id":string,"owner":string,"role?":string,"fencing_token?":number,"expected_version?":number,"if_ledger_seq?":number}`
  - Result: `{"task":Task}` (`status: "claimed"`, `owner`, `lease_fencing_token`, `attempt_count + 1`, `version + 1`).
  - Semantics: Enforces `if_ledger_seq`, upstream `depends_on` all `completed`, `not_before_ms <= now_ms`, `attempt_count < max_attempts`, and capability routing (if `task.role !== ""` and caller passes a mismatched `role`, rejects with `CONFLICT`). Validates active lease ownership and `fencing_token` (`LEASE_EXPIRED` / `CONFLICT`), then increments `attempt_count`.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `LEASE_EXPIRED`.
- **`task.complete`** (write)
  - Params: `{"id":string,"owner?":string,"fencing_token?":number,"expected_version?":number,"if_ledger_seq?":number,"result?":object}`
  - Result: `{"task":Task}` (`status: "completed"`, `version + 1`).
  - Semantics: Requires `claimed` or `pending` task, `if_ledger_seq`, `expected_version`, and matching `fencing_token` when leased (`LEASE_EXPIRED` on stale token).
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `LEASE_EXPIRED`.
- **`task.fail`** (write)
  - Params: `{"id":string,"owner?":string,"fencing_token?":number,"expected_version?":number,"error?":string|object,"failure_class?":FailureClass,"auto_requeue?":boolean,"delay_ms?":number,"not_before_ms?":number,"if_ledger_seq?":number}`
  - Result: `{"task":Task}` (`version + 1`).
  - Semantics: Records `last_failure_class`. Default `auto_requeue: false` transitions to `failed` (v0.1 compatible). When `auto_requeue: true`, `failure_class === "retryable"`, and `attempt_count < max_attempts`, atomically requeues to `pending` with `not_before_ms = explicit_not_before_ms ?? (now + (delay_ms ?? min(300_000, 5_000 * 2^(attempt_count - 1))))`, releases the active `task:<id>` lease (preserving monotonic `fencing_token`), and emits `task.requeued`. Otherwise transitions to `failed` and emits `task.failed`.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `LEASE_EXPIRED`.
- **`task.supersede`** (write)
  - Params: `{"id":string,"new_task_id?":string,"title?":string,"payload?":object,"depends_on?":string[],"rewire_dependents?":boolean,"fencing_token?":number,"expected_version?":number,"if_ledger_seq?":number}`
  - Result: `{"superseded":Task,"replacement":Task,"rewired_dependents":string[]}`
  - Semantics: Enforces lease fencing and `if_ledger_seq`, marks `id` as `superseded` (`superseded_by = replacement.id`, `version + 1`), creates or links `replacement`, checks DAG acyclicity (`CYCLE_DETECTED`), and rewires downstream dependents atomically.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `LEASE_EXPIRED`, `CYCLE_DETECTED`.
- **`task.wait`** (write)
  - Params: `{"id":string,"status":"waiting_external"|"waiting_human","wait_spec?":WaitSpec,"owner?":string,"fencing_token?":number,"expected_version?":number,"if_ledger_seq?":number,"release_lease?":boolean}` (`release_lease` defaults to `true`)
  - Result: `{"task":Task}` (`version + 1`; appends `task.waiting` ledger event).
  - Semantics: Allowed from `pending` or `claimed`. Validates `expected_version`, `if_ledger_seq`, lease fencing, and `wait_spec` (non-empty for `waiting_external`). From `claimed`, refunds `attempt_count = max(0, attempt_count - 1)` so cooperative waits do not burn retries. Sets `not_before_ms = wait_spec.resume_at_ms` when provided. When `release_lease !== false`, clears `owner`/`lease_fencing_token` and deactivates `task:<id>` lease (preserving monotonic `fencing_token`).
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `LEASE_EXPIRED`.
- **`task.requeue`** (write)
  - Params: `{"id":string,"not_before_ms?":number,"delay_ms?":number,"reason?":string,"owner?":string,"fencing_token?":number,"expected_version?":number,"if_ledger_seq?":number,"handover?":boolean,"reset_attempts?":boolean,"force?":boolean}`
  - Result: `{"task":Task}` (`status: "pending"`, `version + 1`; appends `task.requeued` ledger event).
  - Semantics: Allowed from `claimed`, `failed`, `waiting_external`, or `waiting_human` (`CONFLICT` from `completed`, `superseded`, or `pending`). Validates `expected_version`, `if_ledger_seq`, and lease fencing when `claimed` (unless `force: true`). Blocks requeue from `failed` when `last_failure_class === "fatal"` or `attempt_count >= max_attempts` unless `force: true` or `reset_attempts: true`. Attempt budget adjustment: `reset_attempts: true` resets `attempt_count = 0`; `handover: true` decrements `attempt_count = max(0, attempt_count - 1)` so clean Slot Refills do not burn retries. Sets `not_before_ms = explicit_not_before_ms ?? (delay_ms !== undefined ? now + delay_ms : 0)`, clears wait/owner fields, and releases the active `task:<id>` lease.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `LEASE_EXPIRED`.

### 5.4 `lease.*` (4 RPCs)

Lease object shape: `{"resource_key","owner","fencing_token","expires_at_ms","updated_at_ms"}`.

- **`lease.acquire`** (write)
  - Params: `{"resource_key":string,"owner":string,"ttl_ms":number}` (`ttl_ms > 0`)
  - Result: `{"lease":Lease}`
  - Semantics: Succeeds if `resource_key` has no row or existing row has `expires_at_ms <= now_ms`. Atomically increments `fencing_token` strictly (`prev + 1`, or `1` if first acquire) and sets `expires_at_ms = now_ms + ttl_ms`. If held by an unexpired owner, rejects with `CONFLICT`.
  - Errors: `INVALID_ARGUMENT`, `CONFLICT`.
- **`lease.renew`** (write)
  - Params: `{"resource_key":string,"owner":string,"fencing_token":number,"ttl_ms":number}` (`ttl_ms > 0`)
  - Result: `{"lease":Lease}` (same `fencing_token`, extended `expires_at_ms = now_ms + ttl_ms`).
  - Semantics: Requires exact `(owner, fencing_token)` match and `expires_at_ms > now_ms`; updates in place with zero lease leak (`INV-9`).
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `LEASE_EXPIRED`, `CONFLICT`.
- **`lease.release`** (write)
  - Params: `{"resource_key":string,"owner":string,"fencing_token":number}`
  - Result: `{"released":true,"resource_key":string,"fencing_token":number}`
  - Semantics: Requires exact `(owner, fencing_token)` match; marks lease inactive while preserving high-water `fencing_token` so the next `acquire` continues strictly monotonically.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `LEASE_EXPIRED`, `CONFLICT`.
- **`lease.sweep_expired`** (write; also invoked automatically by `--sweep-interval-ms`)
  - Params: `{"now_ms?":number,"backoff_ms?":number}` (`now_ms` defaults to daemon clock; `backoff_ms` base defaults to `5000`)
  - Result: `{"swept":number,"resource_keys":string[],"reclaimed_tasks":string[],"orphaned_turns":string[],"released_reservations":number,"resumed_tasks":string[],"resumed_goals":string[]}` (backward-compatible superset of v0.1).
  - Semantics: Executes in **one atomic SQLite writer transaction**:
    1. Clears all active expired leases (`expires_at_ms <= cutoff_ms`), preserving monotonic `fencing_token`.
    2. For each swept `task:<taskId>` lease whose task is `claimed`:
       - Settles orphaned `running` turns for `taskId` as `status = 'outcome_unknown'`, `failure_class = 'outcome_unknown'`, `progress_made = 0`, appends `turn.orphaned`, releases active turn budget reservations (`budget.released`), and updates `goals.no_progress_streak` (tripping the circuit breaker with `circuit_breaker.tripped` if `max_no_progress_turns` is reached).
       - Reclaims the task: if `attempt_count >= max_attempts`, transitions to `failed` (`last_failure_class = 'outcome_unknown'`, emits `task.reclaimed` with `action: "failed"`); else requeues to `pending` with exponential backoff `not_before_ms = cutoff + min(300_000, backoff_ms * 2^(attempt_count - 1))` (emits `task.reclaimed` with `action: "requeued"`).
    3. Wakes timer-only `waiting_external` tasks (`wait_spec.resume_at_ms <= cutoff_ms` and no `wait_spec.condition`) to `pending` (emits `task.resumed`) and timer-only `waiting_external` goals to `active` (emits `goal.resumed`). Condition-gated waits never auto-wake on timer alone.
  - Errors: `INVALID_ARGUMENT`.

### 5.5 `turn.*` (6 RPCs)

Turn object shape: `{"id","goal_id","task_id","agent_id","status","effect_id","result","started_at_ms","settled_at_ms","failure_class","progress_made"}`.
Ledger event shape: `{"seq","goal_id","turn_id","kind","payload","digest","created_at_ms"}`.

- **`turn.begin`** (write)
  - Params: `{"id?":string,"goal_id":string,"task_id?":string,"agent_id":string,"if_ledger_seq?":number}`
  - Result: `{"turn":Turn}` (`status: "running"`; appends `turn.began` ledger event).
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`.
- **`turn.record_event`** (write)
  - Params: `{"goal_id?":string,"turn_id?":string,"kind":string,"payload?":object,"progress_probe?":{"action_key?":string,"result_key?":string,"error_family?":string,"polling?":boolean,"cursor?":number,"state_changed?":boolean,"artifact_changed?":boolean}}` (requires `goal_id` or `turn_id`; `goal_id` derives from `turn_id`; `payload` defaults to `{}`)
  - Result: `{"event":LedgerEvent,"runaway_signal":{"triggered":boolean,"kind?":string,"streak?":number}}` (`digest = sha256(canonicalJson({goal_id, turn_id, kind, payload}))`).
  - Semantics (**6-Signal `RunawayGuard`**): When `progress_probe` is supplied on an active turn, `loopd` evaluates six deterministic per-turn loop signals and persists state on the turn: `exact_action_repeat` (`>= 3`), `exact_result_repeat` (`>= 3`), `same_error_family` (`>= 3`), `abab_action_cycle` (`A-B-A-B` alternating action pattern), `polling_repeat` (`>= 4` polls without cursor advance), and `unchanged_progress_repeat` (`>= 4` with `state_changed === false && artifact_changed === false`).
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`.
- **`turn.settle`** (write)
  - Params: `{"turn_id":string,"effect_id":string,"status":"completed"|"failed"|"canceled"|"handover"|"outcome_unknown","failure_class?":FailureClass,"progress?":boolean,"late_outcome?":boolean,"fencing_token?":number,"result?":object,"if_ledger_seq?":number}`
  - Result: `{"turn":Turn,"effect_id":string,"request_digest":string,"replayed":boolean,"late_outcome_recorded?":boolean,"late_event_seq?":number,"released_reservations?":object,"circuit_breaker?":object}`
  - Semantics:
    1. Computes locale-invariant `request_digest` and checks `idempotency_receipts` by `effect_id` **first** (matching digest returns persisted result with `replayed: true`; differing digest throws `CONFLICT`).
    2. **Non-clobbering late outcome**: If the turn is already settled and `late_outcome === true`, the terminal `turns` row is NOT modified; an immutable `turn.late_outcome` ledger event is appended and receipt stored (`late_outcome_recorded: true`, `late_event_seq`). Without `late_outcome: true`, settling an already-settled turn returns `CONFLICT`.
    3. **Normal settle**: Enforces `if_ledger_seq` and optional task `fencing_token` (`LEASE_EXPIRED` if stale). Derives `madeProgress`: if `RunawayGuard` triggered during the turn and caller did not explicitly force `progress: true`, forces `madeProgress = false`; otherwise `progress ?? (status === "completed" || status === "handover")`. Commits `status`, `failure_class`, `progress_made`, `result`, and `settled_at_ms`. When `status` is `failed`, `canceled`, `handover`, or `outcome_unknown`, automatically releases active `budget_reservations` for `turn_id`. Updates `goals.no_progress_streak` (reset to `0` on progress, `+1` otherwise); if `max_no_progress_turns > 0 && streak >= max_no_progress_turns && goal.status === "active"`, atomically transitions the goal to `circuit_breaker_action` (default `waiting_human`) and appends `circuit_breaker.tripped`. Appends `turn.settled` and stores receipt.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `LEASE_EXPIRED`.
- **`turn.recover`** (read)
  - Params: `{"goal_id?":string,"agent_id?":string,"stale_before_ms?":number}`
  - Result: `{"unsettled_turns":Turn[]}` — safe read-only inspection of running/unsettled turns without mutating committed receipts.
  - Errors: `INVALID_ARGUMENT`.
- **`turn.ledger`** (read)
  - Params: `{"goal_id?":string,"turn_id?":string,"kind?":string,"after_seq?":number,"limit?":number}`
  - Result: `{"events":LedgerEvent[],"next_seq":number|null}` ordered strictly by ascending `seq`.
  - Errors: `INVALID_ARGUMENT`.
- **`turn.watch`** (read / long-poll)
  - Params: `{"goal_id?":string,"after_seq":number,"timeout_ms?":number,"kinds?":string[],"limit?":number}` (`after_seq >= 0`; `timeout_ms` default `25000`, clamped `0..60000`; `limit` default `200`, clamped `1..1000`)
  - Result: `{"events":LedgerEvent[],"next_seq":number|null,"timed_out":boolean}`
  - Semantics: Registers the waiter in `LedgerWatchHub` **before** executing the initial `storage.read` so no post-`COMMIT` event can be missed between initial check and park. Returns immediately if matching events with `seq > after_seq` already exist or `timeout_ms === 0`. Otherwise parks until `WalEngine`'s post-`COMMIT` hook reports `maxSeq > lastCheckedSeq` and a read returns matching events, or `timeout_ms` elapses (`timed_out: true`). Bounded to `512` concurrent watchers (excess calls fail fast with `UNAVAILABLE`); daemon shutdown aborts all parked watchers immediately with `UNAVAILABLE`.
  - Errors: `INVALID_ARGUMENT`, `UNAVAILABLE`.

### 5.6 `budget.*` (6 RPCs)

Budget status shape: `{"goal_id","limit_units","spent_units","reserved_units","remaining_units","updated_at_ms"}` where `remaining_units = max(0, limit_units - spent_units - reserved_units)`.

- **`budget.configure`** (write)
  - Params: `{"goal_id":string,"limit_units":number}` (`limit_units >= 0`)
  - Result: `{"budget":BudgetStatus}`
  - Semantics: Creates or updates budget ceiling for `goal_id`; rejects if `limit_units < spent_units + reserved_units` (`BUDGET_EXCEEDED`).
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `BUDGET_EXCEEDED`.
- **`budget.admit`** (read when `!reserve`, write when `reserve: true`)
  - Params: `{"goal_id":string,"units":number,"reserve?":boolean,"effect_id?":string,"turn_id?":string}` (`units >= 0`)
  - Result (read-only): `{"admitted":boolean,"requested_units":number,"remaining_units":number,"budget":BudgetStatus}`
  - Result (`reserve: true`): `{"admitted":true,"reserved":true,"requested_units":number,"remaining_units":number,"reservation":BudgetReservation,"budget":BudgetStatus,"effect_id":string,"request_digest":string,"replayed":boolean}`
  - Semantics: When `!reserve` (default `false`), performs a read-only check of `spent_units + reserved_units + units <= limit_units`. When `reserve: true`, requires non-empty `effect_id`, runs in the single-writer transaction, checks `idempotency_receipts` first, enforces `spent_units + reserved_units + units <= limit_units` (else `BUDGET_EXCEEDED`), inserts `budget_reservations(status='active')`, increments `budgets.reserved_units`, emits `budget.reserved`, and persists the receipt.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `BUDGET_EXCEEDED`.
- **`budget.spend`** (write)
  - Params: `{"effect_id":string,"goal_id":string,"units":number,"turn_id?":string,"todo_id?":string,"replan_id?":string,"kind?":string,"reservation_effect_id?":string}` (`units >= 0`)
  - Result: `{"entry":BudgetEntry,"budget":BudgetStatus,"settled_reserved_units":number,"request_digest":string,"replayed":boolean}`
  - Semantics: Checks idempotency receipt by `(effect_id, request_digest)` first (`CONFLICT` on digest mismatch, replay on match). Resolves active reservations to settle: explicit `reservation_effect_id` (`NOT_FOUND` if missing, `CONFLICT` if wrong goal or not `'active'`), else all active reservations for `(goal_id, turn_id)`. Enforces `spent_units + (reserved_units - resUnits) + units <= limit_units` (`BUDGET_EXCEEDED`) so settled reservations are never double-counted. Atomically marks resolved reservations `'settled'`, decrements `reserved_units`, increments `spent_units`, persists `effect_ref = effect_id` symmetrically (`INV-5`), emits `budget.spent`, and stores receipt.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `BUDGET_EXCEEDED`.
- **`budget.void`** (write)
  - Params: `{"effect_id":string,"reason?":string}`
  - Result: `{"entry":BudgetEntry,"budget":BudgetStatus,"voided":true}`
  - Semantics: Atomically flips `voided: 0 -> 1` and decrements `budgets.spent_units` by `entry.units` **at most once**. Attempting to void an already-voided `effect_id` fails with `CONFLICT` (never double-refunds).
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`.
- **`budget.release`** (write)
  - Params: `{"effect_id?":string,"turn_id?":string,"reason?":string}` (at least one of `effect_id` or `turn_id` required)
  - Result: `{"released_count":number,"released_units":number,"already_released?":boolean,"budget":BudgetStatus|null}`
  - Semantics: Releases active `budget_reservations`, decrements `budgets.reserved_units` (clamped `>= 0`), and emits `budget.released`. By explicit `effect_id`: `NOT_FOUND` if missing, `CONFLICT` if already `'settled'`, idempotent no-op (`already_released: true`) if already `'released'`. By `turn_id`: releases all active reservations bound to `turn_id`.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`.
- **`budget.status`** (read)
  - Params: `{"goal_id":string}`
  - Result: `{"budget":BudgetStatus}`
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`.

### 5.7 `verify.*` (5 RPCs)

Gate shape: `{"id","goal_id","name","required","spec","created_at_ms","kind","task_id","require_independent_reviewer"}`.
Result shape: `{"id","gate_id","goal_id","turn_id","passed","evidence","created_at_ms","decision","actor","note","effect_id","subject_sha","artifact_refs"}`.

- **`verify.register_gate`** (write)
  - Params: `{"id?":string,"goal_id":string,"name":string,"required?":boolean,"kind?":"automated"|"human","task_id?":string,"require_independent_reviewer?":boolean,"spec?":object,"if_ledger_seq?":number}` (`required` defaults to `true`; `kind` defaults to `"automated"`; `require_independent_reviewer` defaults to `true` for `"human"` and `false` for `"automated"`)
  - Result: `{"gate":Gate}`
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`.
- **`verify.record_result`** (write)
  - Params: `{"id?":string,"gate_id":string,"goal_id?":string,"turn_id?":string,"passed":boolean,"subject_sha?":string,"actor?":string,"artifact_refs?":string[],"allow_self_review?":boolean,"evidence?":object,"if_ledger_seq?":number}`
  - Result: `{"result":VerifyResult}` (appends immutable observation; latest row per `gate_id` determines current gate status).
  - Semantics: Validates any `artifact_refs` entry prefixed with `artifact://` against `^artifact://sha256/[0-9a-f]{64}(?:/[A-Za-z0-9._-]+)?$` (`INVALID_ARGUMENT`). **Anti-self-review**: when `gate.require_independent_reviewer === true` (or `gate.kind === "human"`) and `gate.task_id` is set, checks the task owner (`tasks.owner`) and latest turn `agent_id` for that task; if `actor` is missing or matches the author/owner (unless explicit `allow_self_review: true`), rejects with `CONFLICT` (`SELF_REVIEW_FORBIDDEN`).
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`.
- **`verify.decide_human`** (write)
  - Params: `{"gate_id":string,"decision":"approve"|"reject"|"redirect","actor":string,"effect_id":string,"subject_sha?":string,"allow_self_review?":boolean,"note?":string,"task_id?":string,"redirect_task?":{"id?":string,"title":string,"payload?":object,"depends_on?":string[],"max_attempts?":number,"not_before_ms?":number},"if_ledger_seq?":number}`
  - Result: `{"result":VerifyResult,"gate":Gate,"goal?":Goal,"task?":Task,"replacement?":Task,"effect_id":string,"request_digest":string,"replayed":boolean}`
  - Semantics: Checks `idempotency_receipts` by `effect_id` **before** `if_ledger_seq`. Requires `gate.kind === "human"` (else `CONFLICT`). Enforces the same anti-self-review rule when `targetTaskId` exists (`actor` must differ from task owner / latest turn `agent_id` unless `allow_self_review: true`, else `CONFLICT` / `SELF_REVIEW_FORBIDDEN`). Inserts `verifier_results` (`passed = decision === "approve" ? 1 : 0`, storing optional `subject_sha`) and atomically applies the decision to target `task_id = params.task_id ?? gate.task_id` (or goal if task-unscoped):
    - `approve`: wakes `waiting_human` task -> `pending` or `waiting_human` goal -> `active` (clearing `wait_spec` and resetting `no_progress_streak = 0`).
    - `reject`: transitions target task -> `failed` (`last_failure_class = 'fatal'`) or goal -> `failed`.
    - `redirect`: supersedes target task via atomic DAG-checked rewiring (`CYCLE_DETECTED` enforced), or wakes goal -> `active` (resetting `no_progress_streak = 0`) and inserts `redirect_task` if provided.
    Appends `gate.decided` ledger event (waking parked `turn.watch` callers) and persists the idempotency receipt.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `CYCLE_DETECTED`.
- **`verify.list_results`** (read)
  - Params: `{"goal_id":string,"gate_id?":string,"task_id?":string,"limit?":number}`
  - Result: `{"results":VerifyResult[]}` — append-only verification history ordered newest-first, including `subject_sha`, `actor`, `artifact_refs`, `evidence`, `passed`, and `created_at_ms`.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`.
- **`verify.evaluate`** (read)
  - Params: `{"goal_id":string,"task_id?":string,"expected_subject_sha?":string,"strict?":boolean}`
  - Result: `{"goal_id":string,"passed":boolean,"required_total":number,"required_passed":number,"missing_gates":string[],"failed_gates":string[],"gates":GateEval[]}` (each `GateEval` includes `kind`, `task_id`, and `stale?`).
  - Semantics: **Fail-closed**. `passed` is `true` ONLY when every `required = 1` gate in scope (all gates for `goal_id`, or scoped to `task_id` when specified) has a latest result with `passed = 1` AND, if `expected_subject_sha` is supplied, matches `latest.subject_sha === expected_subject_sha` (otherwise the gate is marked `stale: true` and does not count as passed). When `strict: true` and `passed === false`, returns `GATE_FAILED`.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `GATE_FAILED`.

### 5.8 `board.*` (5 RPCs — State-Panel-First Agent Board)

Core design philosophy: **90% deterministic State Panel (Goal, Roster, Task DAG, Leases, Budget) + 10% structured `@mention` Doorbell Notes — NOT an unbounded chatroom**. Deterministic SQLite state remains the sole source of truth; `board.*` adds O(1) presence/roster projection, zero-thundering-herd `@mention` wakeups, truncation-safe cursors, and pointer-first handoffs.

Shared v0.3 value shapes:
- Identifiers (`agent_id`, `sender`, `channel`): `^[a-zA-Z0-9._-]{1,64}$`.
- `MemberState`: `"working" | "waiting" | "stopped" | "killed"`.
- `MessageKind`: `"brief" | "update" | "review" | "blocker" | "handoff" | "done" | "decision"`.
- `Visibility`: `"public" | "agent_only" | "quiet_for_people"`.
- `VisibilityFilter`: `"all" | "human" | "agent"` (default `"all"`; `"human"` hides `agent_only` and `quiet_for_people` messages server-side).
- `BoardMember`: `{"goal_id","agent_id","role","state","channels","parked_since_seq","mentions_only","last_read_seq","last_post_seq","updated_at_ms"}`.
- `BoardMessage`: `{"seq","goal_id","channel","sender","mentions","kind","refs","artifacts","visibility","body","effect_id","created_at_ms","body_cut?":boolean}`.

- **`board.register`** (write)
  - Params: `{"goal_id":string,"agent_id":string,"role?":string,"state?":MemberState,"channels?":string[],"mentions_only?":boolean}` (`role` defaults to `"worker"`, `state` to `"working"`, `channels` to `["main"]`, `mentions_only` to `true`)
  - Result: `{"member":BoardMember}`
  - Semantics: Verifies `goal_id` exists and validates `agent_id` and every channel name; atomically upserts `board_members`.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`.
- **`board.post`** (write)
  - Params: `{"goal_id":string,"sender":string,"channel?":string,"mentions?":string[],"kind?":MessageKind,"refs?":number[],"artifacts?":string[],"visibility?":Visibility,"body":string,"if_channel_seq?":number,"effect_id?":string,"strict_mentions?":boolean}` (`channel` defaults to `"main"`, `kind` to `"update"`, `visibility` to `"public"`, `strict_mentions` to `true`)
  - Result: `{"message":BoardMessage,"replayed":boolean}`
  - Semantics:
    1. Validates non-empty `body` with UTF-8 byte length `<= 65536` (`64 KiB` hard cap), enums (`kind`, `visibility`), `sender`/`channel` identifiers, and any `artifacts` entry starting with `artifact://` against `^artifact://sha256/[0-9a-f]{64}(?:/[A-Za-z0-9._-]+)?$` (`INVALID_ARGUMENT`).
    2. If `effect_id` is provided, checks `idempotency_receipts` **first** (before `if_channel_seq`: exact match returns persisted response with `replayed: true`; digest mismatch fails with `CONFLICT`).
    3. **Channel-scoped FreshnessGate (`if_channel_seq`)**: checks `SELECT COALESCE(MAX(seq), 0) FROM board_messages WHERE goal_id = ? AND channel = ?`; if `current_seq > if_channel_seq`, fails atomically with `CONFLICT` (`{"goal_id","channel","expected_seq","current_seq","missed_count"}`), avoiding sibling-channel false conflicts.
    4. **Invalid `@mention` fail-fast**: strips optional leading `@`; allows `"all"`, `"#<channel>"`, or any registered non-`killed` `agent_id` in `board_members` for `goal_id`. Rejects `killed` members (and unregistered targets when `strict_mentions !== false` and registered members exist; pass `strict_mentions: false` to allow unregistered targets) with `INVALID_ARGUMENT` (`{"invalid_mentions"}`).
    5. Inserts `board_messages`, upserts `sender` in `board_members` (`last_post_seq = seq`, `state = 'working'`), emits a lightweight post-`COMMIT` `BoardCommitNotice` to `LedgerWatchHub` (without duplicating 64 KiB bodies into `ledger_events`), and stores any `effect_id` receipt atomically.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`.
- **`board.read`** (read, or write when `advance_cursor: true`)
  - Params: `{"goal_id":string,"agent_id?":string,"channel?":string,"after_seq?":number,"seqs?":number[],"kinds?":string[],"visibility_filter?":VisibilityFilter,"limit?":number,"max_bytes?":number,"advance_cursor?":boolean}` (`channel` defaults to `"*"`, `after_seq` to `0`, `visibility_filter` to `"all"`, `limit` default `50` / max `200`, `max_bytes` default `32768`, `advance_cursor` default `false`)
  - Result: `{"messages":BoardMessage[],"head_seq":number,"cursor_seq":number,"has_more":boolean}`
  - Semantics:
    - **Point-citation lookup (`seqs`)**: fetches exact `#seq` rows for zero-copy `#seq` referencing without advancing any cursor.
    - **Incremental tail scan (`after_seq`)**: returns messages ordered by `seq ASC`, filtered server-side by optional `channel`, `kinds`, and `visibility_filter` (`"human"` hides `agent_only` and `quiet_for_people`).
    - **`body_cut` & Raft `shownWholeRows` cursor clamping**: applies the `max_bytes` payload budget across returned rows; any row exceeding remaining budget is UTF-8 truncated and flagged `body_cut: true`. When `advance_cursor: true` with `agent_id` (and not `seqs` mode), advances `board_members.last_read_seq` **strictly up to the highest contiguous non-`body_cut` returned `seq` that does not jump past any earlier unread `@agent_id` or `@all` mention in the goal**.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`.
- **`board.watch`** (long-poll with atomic `Park Blocked`)
  - Params: `{"goal_id":string,"agent_id":string,"channels?":string[],"after_seq?":number,"mentions_only?":boolean,"visibility_filter?":VisibilityFilter,"timeout_ms?":number,"limit?":number}` (`after_seq` defaults from `board_members.last_read_seq`; `channels` defaults from `board_members.channels_json`; `mentions_only` defaults to `true`; `visibility_filter` defaults to `"all"`; `timeout_ms` default `25000`, clamped `0..60000`; `limit` default `50`, max `200`)
  - Result: `{"messages":BoardMessage[],"head_seq":number,"timed_out":boolean}`
  - Semantics:
    - **Atomic `Park Blocked`**: atomically sets `board_members(state='waiting', parked_since_seq=after_seq, mentions_only=...)` and registers the waiter in `LedgerWatchHub` **before** the initial matching read, eliminating post-vs-wait lost wakeups.
    - **Targeted anti-thundering-herd & visibility filter**: on post-`COMMIT` `BoardCommitNotice`, `LedgerWatchHub` wakes ONLY waiters with matching `goal_id`, `msg.seq > lastCheckedSeq`, permitted visibility (`visibility_filter: "human"` NEVER wakes on `agent_only` or `quiet_for_people` posts even when mentioned), and either (`msg.mentions` includes `agent_id`, `"all"`, or `"#" + ch` for a subscribed `ch`) OR (`!mentions_only` and channel matches). Unmatched parked agents execute zero SQLite reads and stay asleep.
    - On wakeup with matching messages, updates `board_members.state = 'working'` and returns `{messages, head_seq, timed_out: false}`. On timeout returns `{messages: [], head_seq, timed_out: true}`. Shares the `512` watcher cap and immediate `UNAVAILABLE` shutdown abort with `turn.watch`.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `UNAVAILABLE`.
- **`board.snapshot`** (`< 1ms` read-only State-Panel-First perception view)
  - Params: `{"goal_id":string,"agent_id?":string,"channel?":string,"since_seq?":number,"visibility_filter?":VisibilityFilter,"include_messages?":boolean,"message_limit?":number,"max_bytes?":number}` (`visibility_filter` default `"all"`, `include_messages` default `true`, `message_limit` default `20`, `max_bytes` default `16384`)
  - Result:
    - `goal`: `{"id","title","status","version","no_progress_streak","max_no_progress_turns","wait_spec"}`
    - `board_head_seq`: `MAX(board_messages.seq)` for `goal_id` (or `0`)
    - `roster`: array of `board_members` joined with active `leases` and `claimed` tasks (`agent_id`, `role`, `state`, `channels`, `parked_since_seq`, `last_read_seq`, `last_post_seq`, `claimed_task_ids`, `active_leases`)
    - `all_waiting`: boolean — **O(1) 0-Token Stall Detector**: `true` iff at least one live member (`state NOT IN ('stopped','killed')`) exists and every live member has `state === 'waiting'`.
    - `tasks`: `{"counts_by_status","ready_ids","claimed","waiting_human","waiting_external","failed_ids"}`
    - `budget`: `{"limit_units":number,"spent_units":number,"reserved_units":number,"remaining_units":number} | null`
    - `unread_messages`: incremental `BoardMessage[]` since `since_seq ?? member.last_read_seq` respecting `message_limit`, `max_bytes`, and `body_cut`.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`.

#### Client Anti-Spoof Framing Convention (`RaftFrame` / `│ ` Gutter)

External runners and harnesses (such as `loop-runner --board`) MUST NOT splice raw untrusted `board_messages.body` text directly into LLM prompts without boundary framing:

1. **Closed-ASCII header**: Emit a single header line `[board seq=<seq> ch=<channel> from=<sender> kind=<kind>]` after sanitizing any control, whitespace, bracket, or non-ASCII characters from metadata fields.
2. **All 10 Unicode line-break normalization + `│ ` gutter**: Split untrusted `body` (and any artifact metadata) on CRLF (`\r\n`) and ALL 10 Unicode line breaks — `\n` (`U+000A`), `\r` (`U+000D`), `\v` (`U+000B`), `\f` (`U+000C`), `U+001C`, `U+001D`, `U+001E`, `U+0085` (NEL), `U+2028` (LS), and `U+2029` (PS) — and prefix EVERY content line with the `│ ` (`U+2502` + space) gutter. This guarantees no untrusted message body can forge a `[board ...]` header line.
3. **Runner-enforced sender identity & `WakeLoopGuard`**: Runners lock `board.post.sender` to the runner-owned agent identity (`--owner`), use deterministic `effect_id` values, and bound consecutive no-progress board-triggered rounds (`--max-hops`, escalating with `kind: "blocker"`) to prevent bot-to-bot `@mention` ping-pong.

### 5.9 `auth.*` (3 RPCs — Credential Lease Fencing)

`auth.*` issues short-lived, opaque CSPRNG lease tokens (`loopd_lease_<hex>`) fenced by strictly monotonic `generation` counters. SQLite (`auth_leases`) persists ONLY the SHA-256 hash (`lease_token_sha256`); plaintext tokens or upstream secrets are NEVER persisted to SQLite or echoed by `auth.status`.

- **`auth.status`** (read)
  - Params: `{"principal":string}`
  - Result: `{"principal":string,"status":"none"|"active"|"revoked"|"expired","generation":number,"expires_at_ms":number|null,"scopes":string[]}` (returns `status: "none", generation: 0, expires_at_ms: null, scopes: []` for unknown principals; never returns `lease_token`).
  - Errors: `INVALID_ARGUMENT`.
- **`auth.lease`** (write)
  - Params: `{"principal":string,"scopes?":string[],"min_validity_ms?":number,"ttl_ms?":number}` (`min_validity_ms <= 300_000`; `ttl_ms <= 3_600_000`, default `300_000`)
  - Result: `{"principal":string,"lease_token":string,"generation":number,"expires_at_ms":number,"scopes":string[]}`
  - Semantics: Validates bounds fail-closed (`INVALID_ARGUMENT`), mints a CSPRNG opaque `loopd_lease_<hex>` token, stores only `SHA-256(lease_token)`, `expires_at_ms`, `scopes_json`, and monotonic `generation` in `auth_leases`, and returns the minted token once.
  - Errors: `INVALID_ARGUMENT`.
- **`auth.revoke`** (write)
  - Params: `{"principal":string,"generation?":number}`
  - Result: `{"principal":string,"revoked":true,"generation":number}`
  - Semantics: If `generation` is provided and does not match the current `auth_leases.generation` (`0` for an unknown principal), rejects atomically with `CONFLICT`. Otherwise atomically increments `generation` (initializing to `1` for an unknown principal), clears `lease_token_sha256` to `NULL`, and sets `status = 'revoked'`.
  - Errors: `INVALID_ARGUMENT`, `CONFLICT`.

## 6. CLI, Multi-Worker Runner & Experiment Ratchet Contracts

### 6.1 `loopctl` (Static Go UDS Client)

`loopctl` is a thin static Go client translating subcommands to NDJSON RPC frames over `$LOOPD_SOCKET`:

- **Universal escape hatch**: `loopctl rpc <method> [json-params]` invokes any method in Section 5 directly.
- **`v0.4` CLI surface**: adds `--role`/`--tags`/`--tag` on `task add|list|claim`; `--require-independent-reviewer` on `verify register-gate`; `--subject-sha`/`--actor`/`--artifacts` on `verify record-result`; `--subject-sha`/`--allow-self-review` on `verify decide-human`; `verify list-results` (`--goal`, `--gate`, `--task`, `--limit`); `--expected-subject-sha` on `verify evaluate`; `--visibility all|human|agent` on `board read|watch|snapshot`; and top-level `auth status|lease|revoke`.
- **Long-poll timeout handling**: Default client dial/read timeout is `5s` (`--timeout`). For `loopctl turn watch` and `loopctl board wait`, `loopctl` automatically extends the client read timeout to at least `timeout_ms + 5000ms` (using the `25000ms` server default when `--timeout-ms` is omitted) unless the caller explicitly passes a larger `--timeout`.
- **Exit codes**:
  - `0` — RPC returned `ok: true` (JSON `result` printed to stdout).
  - `1` — RPC returned `ok: false` (JSON `error` printed to stderr).
  - `2` — CLI usage error, invalid JSON argument, socket dial error, or `--timeout` expiry.

### 6.2 `loop-runner` (Multi-Worker Evidence-First Harness)

- **Multi-worker pool (`--workers N`, default `1`)**: Spawns `N` concurrent worker goroutines (`<owner>` when `N=1`, `<owner>-w1..wN` when `N>1`) with per-worker isolated `-pgid` process groups, git worktrees, and clean `SIGINT`/`SIGTERM` waitgroup drain.
- **Capability routing (`--role-filter`, `--tag-filter`)**: Passes `role`/`tag` into `task.list(ready_only:true)` and `role` into `task.claim`.
- **Worktree & artifact preservation (`--preserve-branch-prefix`, `--artifact-dir`)**: Commits edits before worktree removal onto durable local branch `<prefix><task-id>-a<attempt>` (default prefix `"loopd-work/"`), writes `diff.patch`, `stdout.log`, `stderr.log`, and `manifest.json` under `--artifact-dir` (default `".loopd/artifacts"`), and emits content-addressed `artifact://sha256/<hex>/manifest.json` + `artifact://sha256/<hex>/diff.patch` URIs into `turn.settle` evidence and `board.post` `artifacts`.
- **Independent review mode (`--mode builder|reviewer`)**: In `reviewer` mode, frames target `subject_sha`/branch/`artifact_refs` into the reviewer prompt, parses `{passed, summary, issues}` verdict, and records `verify.record_result` under `actor: workerOwner`.
- **Deterministic `progress_probe` emission**: Emits host-computed `action_key`, `result_key`, `state_changed`, `artifact_changed`, and `error_family` via `turn.record_event` before `turn.settle` to drive `RunawayGuard`.

### 6.3 Best-So-Far Experiment Ratchet (`scripts/experiment_ratchet.mjs`)

Zero-dependency Node 24 CLI/module for continuous-metric optimization loops on top of `loopd`: executes each round's `--candidate-cmd` (`--arm-script`) in an isolated git worktree, enforces fail-closed `--verify-cmd` (exit 0), evaluates multi-sample median `--bench-cmd` JSON (`{metric, higher_is_better}`, plus optional `--abba` paired check vs Best-So-Far), promotes `--promote-branch` (`KEEP`) ONLY on verified improvement (`>= --min-delta`) or discards the worktree (`REVERT`) recording structured dead ends, records `verify.record_result` with `subject_sha`, and emits a compact `< 1 KB` Frontier Summary (`Frozen Baseline`, `Best-So-Far`, `Top-K Kept Commits`, `Ruled-Out Dead Ends`) via `board.post`. Supports 0-token deterministic `--self-test`.
