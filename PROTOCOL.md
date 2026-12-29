# loopd Protocol Specification (`v1` pre-1.0, Schema `v5`)

This document specifies the wire framing, durability and trust boundaries, error model, SQLite Schema v5 tables (`PRAGMA user_version = 5`), and RPC methods exposed by `loopd` (`v0.5.1`, **Agent Delivery & Recovery Kernel**) over a local Unix Domain Socket. Wire framing uses `"v1"` (pre-`v1.0` freeze; backward-compatible additions only) across **9 namespaces / 45 RPCs** (`board.*` is optional and frozen). `v0.5` adds `--auth-mode enforce` principal binding, opt-in Candidate Delivery Barrier (`CandidateManifest` + `spec.delivery`), unified expired-lease reclamation, atomic claimed-exit closure, `--sync normal|full`, and UDS `allowHalfOpen` framing; `v0.5.1` adds runner-only streaming Codex/Claude reviewer extraction, Linux `PR_SET_CHILD_SUBREAPER` process-group supervision, and real token metering (zero kernel/schema changes).

## 1. Method Inventory

`loopd` exposes **8 orthogonal kernel primitives** (`board.*` optional/frozen) plus `system` daemon administration (**45 RPCs total across 9 namespaces**: `3` system + `42` core; zero new RPC names in `v0.5`):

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
- **Auth & durability flags**:
  - `--auth-mode trusted_local|enforce` (`LOOPD_AUTH_MODE`, default `trusted_local`). Under `enforce`, `--admin-token <64-hex>` (`LOOPD_ADMIN_TOKEN`, 32 CSPRNG bytes, non-zero) is required; missing/invalid credentials exit with status `2` before opening the DB or socket.
  - `--sync normal|full` (`LOOPD_SYNC`, default `normal`): `normal` sets `PRAGMA synchronous = NORMAL` (process-crash-safe on `SIGKILL`, NOT power-loss-safe for recently committed un-fsynced WAL frames); `full` sets `PRAGMA synchronous = FULL` (power-loss-safe for acknowledged commits).
- **Half-open UDS connections**: The server enables `allowHalfOpen: true`, queues all complete newline-delimited frames received prior to client EOF, drains every matching response with backpressure handling, and only then ends the server write side. Unterminated trailing fragments are never executed.
- **Built-in periodic lease reaper**: `--sweep-interval-ms <int>` (default `5000`; `0` disables the timer for deterministic unit/DST control) runs a lightweight non-overlapping sweep invoking atomic `lease.sweep_expired` reclamation when expired leases or due timer waits exist.

### 2.2 NDJSON Envelopes

Every message is a single UTF-8 JSON object terminated by `\n` (`0x0a`). Maximum request frame size is **4 MiB** (`4,194,304` bytes); maximum response frame size is **8 MiB**.

Request (optional top-level `auth_token` omitted when unset):
```json
{"id":"req-1","method":"task.claim","auth_token":"loopd_lease_0123...","params":{"id":"task-a","fencing_token":17}}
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
- `params` is a JSON object (defaults to `{}` when omitted). `params.auth_token` and caller-supplied `params.request_digest` are rejected with `INVALID_ARGUMENT`.
- `auth_token` (when present) is authenticated independently per NDJSON frame (no connection-scoped auth, no `Bearer ` prefix) and is excluded from `request_digest`.
- Clients MAY pipeline multiple requests on one socket and open many concurrent sockets; responses match by `id` and may complete out of order.
- Malformed JSON, non-object envelopes, missing `method`, or frames exceeding `4 MiB` return `{"id":null,"ok":false,"error":{"code":"INVALID_ARGUMENT",...}}` without crashing the daemon or affecting peer sockets.

## 3. Storage Execution Model and Core Invariants

### 3.1 Single-Writer WAL Group Commit and Read-Only Pool

`loopd` uses Node.js 24 built-in `node:sqlite` (`DatabaseSync`) with zero external file locks (`O_EXCL`, `flock`, and `.ts-effect.lock` are forbidden).

- **Writer handle** (1 dedicated read-write handle):
  `PRAGMA journal_mode = WAL`, `PRAGMA synchronous = NORMAL` (or `FULL` with `--sync full`), `PRAGMA journal_size_limit = 67108864`, `PRAGMA temp_store = MEMORY`, `PRAGMA busy_timeout = 5000`, `PRAGMA foreign_keys = ON`. Write callbacks MUST be synchronous (Promise/thenable returns are rejected before commit and rolled back with `INTERNAL_ERROR`); if an outer `ROLLBACK` fails leaving an active transaction, the writer poisons itself and rejects subsequent writes with `UNAVAILABLE`.
- **Group commit batching**: Concurrent mutating RPCs enqueue into an in-process single-writer actor and flush together inside a single `BEGIN IMMEDIATE ... COMMIT` transaction (default `--max-batch 64`, `--flush-ms 2`; flushes immediately when queue length reaches `maxBatchSize`).
- **Post-commit watch hook**: Immediately after `COMMIT` succeeds (never on rollback), the writer notifies `LedgerWatchHub` with authoritative `COALESCE(MAX(ledger_events.seq), 0)` (never falling back to batch count on query error) and any committed `BoardCommitNotice` records so parked `turn.watch` and targeted `board.watch` calls wake with sub-millisecond latency.
- **Graceful shutdown**: On `system.shutdown`, `SIGTERM`, or `SIGINT`, `loopd` stops accepting new connections, cancels `--sweep-interval-ms`, aborts parked `turn.watch`/`board.watch` waiters with `UNAVAILABLE`, drains regular in-flight requests, flushes queued writes, checkpoints WAL, closes SQLite handles, and unlinks socket/PID files.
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

### 3.3 Idempotent `effect_id` vs. Server-Computed `request_digest` (`INV-4`, `INV-5`)

Callers supply a unique `effect_id` string; the daemon independently computes `request_digest = sha256(canonicalJson(normalized_params))` (excluding `auth_token` and server-injected identities). Supported on `turn.begin`, `turn.settle`, `budget.admit` (`reserve: true`), `budget.spend`, `verify.record_result`, `verify.decide_human`, `task.complete`, `task.fail`, and `board.post` (optional where noted):

- **Authentication before receipt lookup**: Under `--auth-mode enforce`, requests authenticate and authorize BEFORE looking up `idempotency_receipts`, and credentials are revalidated inside the serialized write transaction.
- **Principal/method binding**: Receipts persist `binding_json = canonicalJson([method, principal])` (`principal` is `null` under `trusted_local`). Another principal replaying an `effect_id` fails with `PERMISSION_DENIED` (`RECEIPT_PRINCIPAL_MISMATCH`); legacy unbound receipts are replayable only under `trusted_local`.
- **Exact replay** (same `effect_id`, matching binding & `request_digest`): returns persisted `response_json` (`replayed: true`) with zero side-effect re-execution.
- **Conflicting replay** (same `effect_id`, differing method or `request_digest`): rejected atomically with `CONFLICT` (`EFFECT_ID_REUSED`).
- **Idempotency precedence over freshness gates**: `idempotency_receipts` is checked **before** `if_ledger_seq` / `if_channel_seq` and mutable-state preconditions so exact retries of committed effects succeed after intervening events.
- **`effect_ref` symmetry (`INV-5`)**: `budget.spend` ALWAYS records `effect_ref = effect_id`. `todo_id` and `replan_id` are deprecated for new callers and retained only for backward-compatible request-digest parity.

### 3.4 Monotonic Fencing Tokens (`INV-9`)

- Every `lease.acquire` that grants a lease strictly increments `fencing_token` (`new_token = previous_token + 1`, starting at `1`) per `resource_key`.
- `lease.renew` MUST verify exact `(owner, fencing_token)` match AND `expires_at_ms > now_ms`; it updates `expires_at_ms` in place without allocating a second lease or leaking active ownership (`INV-9`).
- `lease.release` MUST verify exact `(owner, fencing_token)` match and clears active ownership while preserving the high-water `fencing_token`.
- Mutating a leased task (`task.complete`, `task.fail`, `task.supersede`, `task.wait`, `task.requeue`) or settling a turn (`turn.settle` with `fencing_token`) with a stale or mismatched `fencing_token` fails with `LEASE_EXPIRED` or `CONFLICT`.

### 3.5 Optimistic Version CAS and FreshnessGates (`if_ledger_seq`, `if_channel_seq`)

- **Optimistic row version**: `goals.version` and `tasks.version` initialize to `1` and increment by `+1` on every committed mutation. Supplying `expected_version` fails atomically with `CONFLICT` if `current_version !== expected_version`.
- **Goal-wide FreshnessGate (`if_ledger_seq`)**: Optional non-negative integer accepted on `goal.transition`, `task.{add,claim,complete,fail,supersede,wait,requeue}`, `turn.{begin,settle}`, and `verify.{register_gate,record_result,decide_human}`. Checked inside the single-writer SQLite transaction via `SELECT COALESCE(MAX(seq), 0) FROM ledger_events WHERE goal_id = ?`: if `current_seq > if_ledger_seq`, the mutation fails atomically with `CONFLICT` and error details `{"goal_id", "expected_seq", "current_seq"}`.
- **Channel-scoped FreshnessGate (`if_channel_seq`)**: Optional non-negative integer accepted on `board.post`. Checked inside the single-writer SQLite transaction via `SELECT COALESCE(MAX(seq), 0) FROM board_messages WHERE goal_id = ? AND channel = ?`: if `current_seq > if_channel_seq`, the post fails atomically with `CONFLICT` and details `{"goal_id", "channel", "expected_seq", "current_seq", "missed_count"}`, avoiding false conflicts across independent channels. As specified in Section 3.3, `idempotency_receipts` takes precedence before both freshness gates on idempotent RPCs.

### 3.6 Backing SQLite Schema Summary (`Schema v5`, 15 Tables, `PRAGMA user_version = 5`)

`migrateSchema(db)` preflights `PRAGMA user_version` (refusing versions `> 5` or unrecognized non-empty databases) and executes all table creation, column additions, historical author backfill, exhausted-pending repair, and `PRAGMA user_version = 5` inside **one atomic `BEGIN IMMEDIATE` transaction**. Schema v5 adds **0 new tables** and exactly **7 columns**: `tasks(last_owner, last_owner_verified, candidate_json)`, `goals(candidate_json)`, `turns(worktree_path)`, `auth_leases(issued_enforced)`, and `idempotency_receipts(binding_json)`.

| Table | Primary Key / Key Columns |
| --- | --- |
| `goals` | `id PK, title, spec_json, status, version, created_at_ms, updated_at_ms, wait_spec_json, max_no_progress_turns, no_progress_streak, candidate_json` |
| `tasks` | `id PK, goal_id, title, payload_json, status, owner, lease_fencing_token, superseded_by, version, created_at_ms, updated_at_ms, wait_spec_json, attempt_count, max_attempts, not_before_ms, last_failure_class, role, tags_json, last_owner, last_owner_verified, candidate_json` |
| `task_deps` | `(task_id, depends_on_id) PK` |
| `leases` | `resource_key PK, owner, fencing_token, expires_at_ms, updated_at_ms` |
| `turns` | `id PK, goal_id, task_id, agent_id, status (DEFAULT 'running'), effect_id UNIQUE, result_json, started_at_ms, settled_at_ms, failure_class, progress_made, runaway_state_json, worktree_path` |
| `ledger_events` | `seq INTEGER PK AUTOINCREMENT, goal_id, turn_id, kind, payload_json, digest, created_at_ms` |
| `budgets` | `goal_id PK, limit_units, spent_units, reserved_units, updated_at_ms` |
| `budget_entries` | `effect_id PK, goal_id, turn_id, todo_id, replan_id, effect_ref, units, kind, request_digest, voided, created_at_ms` |
| `budget_reservations` | `effect_id PK, goal_id, turn_id, units, status ('active'\|'settled'\|'released'), request_digest, created_at_ms, resolved_at_ms` |
| `verifier_gates` | `id PK, goal_id, name, required, spec_json, created_at_ms, kind ('automated'\|'human'), task_id, require_independent_reviewer (DEFAULT 0)` |
| `verifier_results` | `id PK, gate_id, goal_id, turn_id, passed, evidence_json, created_at_ms, decision ('approve'\|'reject'\|'redirect'), actor, note, effect_id UNIQUE, subject_sha, artifact_refs_json (DEFAULT '[]')` |
| `idempotency_receipts` | `effect_id PK, request_digest, response_json, created_at_ms, binding_json` |
| `board_members` | *(Optional/frozen)* `(goal_id, agent_id) PK, role, state, channels_json, parked_since_seq, mentions_only, last_read_seq, last_post_seq, updated_at_ms` |
| `board_messages` | *(Optional/frozen)* `seq INTEGER PK AUTOINCREMENT, goal_id, channel, sender, mentions_json, kind, refs_json, artifacts_json, visibility, body, effect_id, created_at_ms` |
| `auth_leases` | `principal PK, generation (DEFAULT 1), status (DEFAULT 'active'), scopes_json, lease_token_sha256, expires_at_ms, updated_at_ms, issued_enforced (DEFAULT 0)` |

## 4. Error Codes

| Code | Meaning | Retryable | Primary Triggers & `details.reason` |
| --- | --- | --- | --- |
| `INVALID_ARGUMENT` | Malformed frame, `params.auth_token`/`params.request_digest`, non-boolean (excluding omitted/`null`) `allow_overrun`, `BUDGET_UNITS_OVERFLOW`, invalid `CandidateManifest`, `evidence._loopd`, invalid/killed `@mention`, invalid `artifact://sha256/...` URI, `auth.lease` cap violation, `body > 64 KiB`, frame `> 4 MiB` | No | Any RPC |
| `UNAUTHENTICATED` | Missing, malformed, unknown, expired, revoked, superseded, or non-enforced credential under `--auth-mode enforce` (`INVALID_CREDENTIAL`) | Re-auth | Any protected RPC |
| `PERMISSION_DENIED` | Insufficient scope (`SCOPE_REQUIRED`), explicit/persisted actor mismatch (`PRINCIPAL_MISMATCH`, including ownerless reservation on `budget.spend(..., allow_overrun: true)` under `enforce`), or cross-principal receipt (`RECEIPT_PRINCIPAL_MISMATCH`) | No | Enforced RPCs |
| `NOT_FOUND` | Referenced `goal_id`, `task_id`, `turn_id`, `gate_id`, `resource_key`, `principal`, or `effect_id` does not exist | No | `*.get`, mutations, `auth.revoke` (enforce) |
| `CONFLICT` | `expected_version` / `if_ledger_seq` / `if_channel_seq` mismatch, `EFFECT_ID_REUSED`, `ACTIVE_RESERVATION_REQUIRED`, `RESERVATION_TURN_MISMATCH`, `RUNNING_TURN`, `CLAIM_ACTIVE`, `ATTEMPTS_EXHAUSTED`, `BLOCK_TARGET_NOT_PENDING`, `DEPENDENCY_SUPERSEDED`, `DEPENDENCIES_UNSATISFIED`, `GOAL_NOT_RUNNABLE`, `GOAL_TERMINAL`, `ILLEGAL_GOAL_TRANSITION`, `TURN_NOT_FOUND`/`TURN_GOAL_MISMATCH`/`TURN_NOT_RUNNING`, active peer lease | Re-read first | Mutating RPCs |
| `LEASE_EXPIRED` | Lease expired or supplied `fencing_token` stale/mismatched (`LEASE_NOT_CURRENT`, including same-owner ABA reuse) | Re-acquire | `lease.renew/release`, `task.*`, `turn.settle` |
| `CYCLE_DETECTED` | Dependency edge introduces a cycle (including self-dependency) in `task_deps` | No | `task.add`, `task.supersede`, `verify.decide_human` (`redirect`) |
| `BUDGET_EXCEEDED` | Admission violates `U <= L - S - R` (incl. `U = 0` when `S + R > L`), legacy capped spend (`allow_overrun !== true`) violates `U <= L - S - max(0, R - A)`, or `budget.configure` violates `newL >= S + R` | No | `budget.configure`, `budget.admit` (`reserve: true`), `budget.spend` (capped) |
| `GATE_FAILED` | Delivery/verification barrier failure: `DELIVERY_INPUT_REQUIRED`, `CANDIDATE_REQUIRED`, `REPO_MISMATCH`, `BASE_MISMATCH`, `SUBJECT_MISMATCH`, `ARTIFACT_MISMATCH`, `VERIFIER_MISMATCH`, `INPUTS_MISMATCH`, `INTEGRATION_GATE_REQUIRED`, `RESULT_MISSING`, `RESULT_FAILED`, `SELF_REVIEW_FORBIDDEN`, `AUTHOR_UNKNOWN` | After re-verify | `task.complete`, `verify.record_result`, `verify.decide_human`, `verify.evaluate`, `goal.transition` |
| `METHOD_NOT_FOUND` | Unknown RPC method name | No | Router dispatch |
| `UNAVAILABLE` | Daemon shutting down, poisoned writer rollback, watch head error, or concurrent watcher cap (`512`) reached | Backoff/reconnect | `turn.watch`, `board.watch`, shutdown |
| `INTERNAL_ERROR` | Unexpected storage/runtime error or async write callback violation | Inspect logs | Any RPC |

## 5. RPC Specifications

Timestamps (`*_at_ms`) are integer Unix epoch milliseconds sourced from the daemon's injectable clock (`Date.now` in production; virtual clock in DST).

Shared value shapes:
- `WaitSpec`: `{"resume_at_ms?":number (>0),"condition?":string,"reason?":string,"gate_id?":string}`. For `waiting_external`, `wait_spec` MUST include at least one of `resume_at_ms`, `condition`, or `reason`.
- `FailureClass`: v1 `"retryable" | "fatal" | "outcome_unknown"`, plus v0.5 typed fault classes (`"preserve_failed"`, `"lease_lost"`, `"subject_unresolved"`, `"subject_mismatch"`, `"artifact_invalid"`, `"invalid_verdict"`, `"review_rejected"`, `"review_exec_failed"`, `"task_timeout"`, `"task_wait"`, `"task_requeue"`, `"task_fail"`, `"lease_expired"`, `"begin_rejected"`, `"admit_rejected"`, `"spend_rejected"`, `"settle_rejected"`, `"verification_rejected"`, `"rpc_outcome_unknown"`).
- `CircuitBreakerAction`: `"waiting_human" | "paused" | "failed"` (default `"waiting_human"`).
- `CandidateManifest` (opt-in delivery):
  - Leaf: `{"repo_id":string,"base_sha":hex40|64,"candidate_sha":hex40|64,"artifact_digest":hex64,"verifier_version":string}` (no extra keys; bare 64-hex `artifact_digest`; same Git OID width for `base_sha`/`candidate_sha`).
  - Integrated: leaf fields plus `"integration_of": [{"task_id":string,"candidate_sha":hex40|64}, ...]` (1–256 entries, strictly ascending ASCII `task_id`, no duplicates).
  - Delivery activation is opt-in (triggered when a goal accepts a task `candidate` or registers a required `spec.delivery` gate) and cannot be downgraded.

### 5.1 `system.*` (3 RPCs)

- **`system.health`** (read; sole public exemption under `--auth-mode enforce`)
  - Params: `{}`
  - Result: `{"status":"ok","pid":12345,"uptime_ms":1042,"socket":"/tmp/loopd.sock","db":"/tmp/loopd.sqlite","protocol_version":"v1","schema_version":5,"auth_mode":"trusted_local"|"enforce","synchronous":"NORMAL"|"FULL","sweep_interval_ms":5000}`
- **`system.stats`** (read; requires authentication under `enforce`)
  - Params: `{}`
  - Result: includes `synchronous` (effective SQLite `"NORMAL"|"FULL"`), `sweep_errors` (non-negative counter), `last_sweep_success_ms` (`number|null`), plus existing request/latency/WAL storage stats.
- **`system.shutdown`** (admin; requires `admin` scope under `enforce`)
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
  - Params: `{"id":string,"to_status":string,"expected_version?":number,"reason?":string,"wait_spec?":WaitSpec,"if_ledger_seq?":number,"expected_base_sha?":string,"expected_subject_sha?":string,"candidate?":CandidateManifest}`
  - Result: `{"goal":Goal,"candidate?":CandidateManifest}` (increments `version` by `+1`; appends `goal.transitioned` ledger event).
  - Semantics: Enforces legal edges, `expected_version` CAS, and `if_ledger_seq` freshness. Entering `waiting_external` requires a non-empty `wait_spec`; leaving waiting states clears `wait_spec`. Transitioning `waiting_human` or `paused` -> `active` resets `no_progress_streak = 0`. Transitioning `verifying -> completed` fails closed with `GATE_FAILED` unless all required gates pass. For **delivery goals** (goals that accepted any task candidate or required `spec.delivery` gate), `verifying -> completed` requires `expected_base_sha`, `expected_subject_sha`, and integrated `candidate` `M` together and verifies atomically inside one write tx: `M` matches the goal's pinned `(repo_id, base_sha)`, `M.integration_of` equals the sorted completed non-superseded leaf candidate set `S`, all required task gates pass against their own leaf candidates, at least one required `scope:"integration"` gate exists, and every required integration gate's latest result (`ORDER BY rowid DESC LIMIT 1`) has `passed=1` and canonical equality with `M` (persisting `goals.candidate_json`). Once a delivery goal completes, late task/gate/result mutations return `CONFLICT/GOAL_TERMINAL`.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `GATE_FAILED`.

### 5.3 `task.*` (9 RPCs)

Task statuses (7): `pending`, `claimed`, `waiting_external`, `waiting_human`, `completed`, `failed`, `superseded`. Sibling DAG branches remain independently claimable while another task is in `waiting_external` or `waiting_human`.

Task object shape: `{"id","goal_id","title","payload","status","owner","lease_fencing_token","superseded_by","depends_on","version","created_at_ms","updated_at_ms","wait_spec","attempt_count","max_attempts","not_before_ms","last_failure_class","role","tags"}`.

- **`task.add`** (write)
  - Params: `{"id?":string,"goal_id":string,"title":string,"payload?":object,"depends_on?":string[],"blocks?":string[],"max_attempts?":number,"not_before_ms?":number,"role?":string,"tags?":string[],"if_ledger_seq?":number}`
  - Result: `{"task":Task}` (`status: "pending"`, `version: 1`, `attempt_count: 0`).
  - Semantics: Verifies `goal_id`, `if_ledger_seq`, and same-goal existence of all targets; rejects `depends_on` pointing to `superseded` tasks (`CONFLICT/DEPENDENCY_SUPERSEDED` with `superseded_by`), rejects `blocks` targeting non-`pending` tasks (`CONFLICT/BLOCK_TARGET_NOT_PENDING`), runs DFS acyclicity check (`CYCLE_DETECTED`), and increments each blocked target's `version` by `+1` atomically.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `CYCLE_DETECTED`.
- **`task.get`** (read)
  - Params: `{"id":string}`
  - Result: `{"task":Task}` (includes `candidate` when present)
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`.
- **`task.list`** (read)
  - Params: `{"goal_id?":string,"status?":string,"owner?":string,"role?":string,"tag?":string,"ready_only?":boolean,"limit?":number,"offset?":number}`
  - Result: `{"tasks":Task[]}`
  - Semantics: Optional `role` and `tag` filters compose with `ready_only: true` (`goal.status = 'active' AND task.status = 'pending' AND not_before_ms <= now_ms AND attempt_count < max_attempts` with all upstream `depends_on` tasks `completed`).
  - Errors: `INVALID_ARGUMENT`.
- **`task.claim`** (write)
  - Params: `{"id":string,"owner":string,"role?":string,"fencing_token?":number,"expected_version?":number,"if_ledger_seq?":number}`
  - Result: `{"task":Task}` (`status: "claimed"`, `owner`, `last_owner`, `lease_fencing_token`, `attempt_count + 1`, `version + 1`).
  - Semantics: Enforces `goal.status === "active"` (`CONFLICT/GOAL_NOT_RUNNABLE`), `if_ledger_seq`, upstream `depends_on` all `completed`, `not_before_ms <= now_ms`, `attempt_count < max_attempts`, role match, and lease fencing (`LEASE_EXPIRED/LEASE_NOT_CURRENT` / `CONFLICT`), stamping `last_owner` (and `last_owner_verified = 1` under `enforce`).
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `LEASE_EXPIRED`.
- **`task.complete`** (write)
  - Params: `{"id":string,"owner?":string,"fencing_token?":number,"expected_version?":number,"if_ledger_seq?":number,"effect_id?":string,"candidate?":CandidateManifest,"result?":object}`
  - Result: `{"task":Task,"candidate?":CandidateManifest,"replayed?":boolean}` (`status: "completed"`, `version + 1`).
  - Semantics: Supports optional `effect_id` receipt replay. Requires `claimed` (or `pending` on `active` goal; under `enforce`, pending completion requires current task lease). Rejects with `CONFLICT/RUNNING_TURN` if any running turn exists for the task. Re-verifies upstream dependencies for BOTH `pending` and `claimed` (`CONFLICT/DEPENDENCIES_UNSATISFIED`), checks `expected_version` and fencing, validates optional leaf `candidate` (`integration_of` forbidden; required when a required typed task gate exists -> `GATE_FAILED/CANDIDATE_REQUIRED`; checks goal `(repo_id, base_sha)` pin), persists `tasks.candidate_json`, clears active lease ownership while preserving `last_owner`, and releases the matching lease atomically.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `LEASE_EXPIRED`, `GATE_FAILED`.
- **`task.fail`** (write)
  - Params: `{"id":string,"owner?":string,"fencing_token?":number,"expected_version?":number,"effect_id?":string,"error?":string|object,"reason?":string,"failure_class?":FailureClass,"auto_requeue?":boolean,"delay_ms?":number,"not_before_ms?":number,"if_ledger_seq?":number}`
  - Result: `{"task":Task,"replayed?":boolean}` (`version + 1`).
  - Semantics: Supports optional `effect_id`. Atomically closes any running turns for the task (`status: "failed"`, `failure_class: "task_fail"`) and releases remaining cooperative budget reservations. Preserves `last_owner`, clears active `owner`/`lease_fencing_token`, and releases the matching `task:<id>` lease. When `auto_requeue: true` and `attempt_count < max_attempts` (with retryable failure class), transitions to `pending` with backoff; otherwise transitions to terminal `failed` (supersede-ready without stale lease conflicts).
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `LEASE_EXPIRED`.
- **`task.supersede`** (write)
  - Params: `{"id":string,"new_task_id?":string,"title?":string,"payload?":object,"depends_on?":string[],"rewire_dependents?":boolean,"fencing_token?":number,"expected_version?":number,"if_ledger_seq?":number}`
  - Result: `{"superseded":Task,"replacement":Task,"rewired_dependents":string[]}`
  - Semantics: Checks active ownership (not `last_owner`), marks `id` `superseded`, preserves `last_owner`, enforces DAG acyclicity (`CYCLE_DETECTED`), and rewires downstream dependents atomically.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `LEASE_EXPIRED`, `CYCLE_DETECTED`.
- **`task.wait`** (write)
  - Params: `{"id":string,"status":"waiting_external"|"waiting_human","wait_spec?":WaitSpec,"owner?":string,"fencing_token?":number,"expected_version?":number,"if_ledger_seq?":number,"release_lease?":boolean}`
  - Result: `{"task":Task}` (`version + 1`).
  - Semantics: From `claimed`, atomically closes any running turns (`status: "failed"`, `failure_class: "task_wait"`), releases remaining cooperative budget holds, refunds `attempt_count`, preserves `last_owner`, clears active ownership, and releases the matching lease.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `LEASE_EXPIRED`.
- **`task.requeue`** (write)
  - Params: `{"id":string,"not_before_ms?":number,"delay_ms?":number,"reason?":string,"owner?":string,"fencing_token?":number,"expected_version?":number,"if_ledger_seq?":number,"handover?":boolean,"reset_attempts?":boolean}`
  - Result: `{"task":Task}` (`status: "pending"`, `version + 1`).
  - Semantics: Computes `nextAttempt` (`0` if `reset_attempts: true`, `max(0, attempt_count - 1)` if `handover: true`, else `attempt_count`). If `nextAttempt >= max_attempts`, rejects atomically with `CONFLICT/ATTEMPTS_EXHAUSTED` (no mutation; never creates zombie `pending`). Under `enforce`, `reset_attempts: true` requires `admin`. Exiting `claimed` atomically closes running turns (`status: "failed"`, `failure_class: "task_requeue"`), releases remaining cooperative holds, preserves `last_owner`, clears active ownership, and releases the matching lease.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `LEASE_EXPIRED`.

### 5.4 `lease.*` (4 RPCs)

Lease object shape: `{"resource_key","owner","fencing_token","expires_at_ms","updated_at_ms"}`.

- **`lease.acquire`** (write)
  - Params: `{"resource_key":string,"owner":string,"ttl_ms":number}` (`ttl_ms > 0`)
  - Result: `{"lease":Lease}`
  - Semantics: Succeeds if `resource_key` has no row or existing row has `expires_at_ms <= now_ms`. When replacing an expired `task:<id>` lease, atomically runs the shared `reclaimExpiredTaskLease` helper (identical to `lease.sweep_expired`: closes running turns as `outcome_unknown/lease_expired`, conservatively debits remaining holds, preserves `last_owner`, and moves exhausted tasks to `failed` or retryable tasks to `pending` with backoff) BEFORE granting the replacement lease with `fencing_token = prev + 1`.
  - Errors: `INVALID_ARGUMENT`, `CONFLICT`.
- **`lease.renew`** (write)
  - Params: `{"resource_key":string,"owner":string,"fencing_token":number,"ttl_ms":number}` (`ttl_ms > 0`)
  - Result: `{"lease":Lease}` (same `fencing_token`, extended `expires_at_ms = now_ms + ttl_ms`).
  - Semantics: Requires exact `(owner, fencing_token)` match and `expires_at_ms > now_ms`; updates in place with zero lease leak (`INV-9`).
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `LEASE_EXPIRED`, `CONFLICT`.
- **`lease.release`** (write)
  - Params: `{"resource_key":string,"owner":string,"fencing_token":number}`
  - Result: `{"released":true,"resource_key":string,"fencing_token":number}`
  - Semantics: Requires exact `(owner, fencing_token)` match. Rejects with `CONFLICT/CLAIM_ACTIVE` if a matching `task:<id>` row is still actively `claimed` (exit through a task lifecycle RPC first). Otherwise marks lease inactive while preserving high-water `fencing_token`.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `LEASE_EXPIRED`, `CONFLICT`.
- **`lease.sweep_expired`** (write; also invoked automatically by `--sweep-interval-ms`)
  - Params: `{"now_ms?":number,"backoff_ms?":number}` (`now_ms` defaults to daemon clock; `backoff_ms` base defaults to `5000`)
  - Result: `{"swept":number,"resource_keys":string[],"reclaimed_tasks":string[],"orphaned_turns":string[],"released_reservations":number,"resumed_tasks":string[],"resumed_goals":string[]}`
  - Semantics: Invokes the identical `reclaimExpiredTaskLease` transaction helper as `lease.acquire`: clears expired leases while preserving high-water `fencing_token`, closes orphaned running turns as `status = 'outcome_unknown', failure_class = 'lease_expired'`, conservatively debits unresolved active reservations into the expenditure ledger, updates `goals.no_progress_streak`, reclaims tasks (`failed` when `attempt_count >= max_attempts`, else `pending` with backoff), and wakes timer-only `waiting_external` tasks/goals.
  - Errors: `INVALID_ARGUMENT`.

### 5.5 `turn.*` (6 RPCs)

Turn object shape: `{"id","goal_id","task_id","agent_id","status","effect_id","result","started_at_ms","settled_at_ms","failure_class","progress_made","worktree_path?"}`.
Ledger event shape: `{"seq","goal_id","turn_id","kind","payload","digest","created_at_ms"}`.

- **`turn.begin`** (write)
  - Params: `{"id?":string,"goal_id":string,"task_id?":string,"agent_id":string,"effect_id?":string,"if_ledger_seq?":number}`
  - Result: `{"turn":Turn,"replayed?":boolean}` (`status: "running"`; appends `turn.began` ledger event).
  - Semantics: Enforces `goal.status === "active"` (`CONFLICT/GOAL_NOT_RUNNABLE`) inside the write tx and supports optional `effect_id` receipt replay.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`.
- **`turn.record_event`** (write)
  - Params: `{"goal_id?":string,"turn_id?":string,"kind":string,"payload?":object,"progress_probe?":{"action_key?":string,"result_key?":string,"error_family?":string,"polling?":boolean,"cursor?":number,"state_changed?":boolean,"artifact_changed?":boolean}}`
  - Result: `{"event":LedgerEvent,"runaway_signal":{"triggered":boolean,"kind?":string,"streak?":number}}`
  - Semantics (**6-Signal `RunawayGuard`**): Evaluates `exact_action_repeat` (`>= 3`), `exact_result_repeat` (`>= 3`), `same_error_family` (`>= 3`), `abab_action_cycle`, `polling_repeat` (`>= 4` without cursor advance), and `unchanged_progress_repeat` (`>= 4`). Separates historical alerts from active stalls: `state_changed === true` or advancing `cursor` clears active no-progress stall state.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`.
- **`turn.settle`** (write)
  - Params: `{"turn_id":string,"effect_id":string,"status":"completed"|"failed"|"canceled"|"handover"|"outcome_unknown","failure_class?":FailureClass,"progress?":boolean,"late_outcome?":boolean,"fencing_token?":number,"worktree_path?":string,"result?":object,"if_ledger_seq?":number}`
  - Result: `{"turn":Turn,"effect_id":string,"request_digest":string,"replayed":boolean,"late_outcome_recorded?":boolean,"late_event_seq?":number,"released_reservations?":object,"circuit_breaker?":object}`
  - Semantics: Persists optional absolute `worktree_path` in `turns.worktree_path`. Cooperative failure/canceled/handover releases active turn budget holds; explicit `outcome_unknown` applies conservative expenditure debit for remaining active reservations. Checks `idempotency_receipts` before `if_ledger_seq` (after auth under `enforce`).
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

Invariant (`v0.5.2`): **admission controls future expenditure (`budget.admit`); settlement records incurred expenditure monotonically (`budget.spend`); delivery stays independently governed by `verify.*`/`goal.transition`**. `spent_units` decreases only via admin `budget.void`.

`BudgetStatus`: `{"goal_id","limit_units","spent_units","reserved_units","remaining_units","overrun_units","over_budget","updated_at_ms"}` (`remaining_units = max(0, limit_units - spent_units - reserved_units)`, `overrun_units = max(0, spent_units - limit_units)`, `over_budget = spent_units > limit_units`; debt measures actual `spent_units`, not reservations; frozen `board.snapshot.budget` keeps its 4 fields).

- **`budget.configure`** (write): params `{"goal_id":string,"limit_units":number}` (`>= 0`); result `{"budget":BudgetStatus}`. Rejects `limit_units < spent_units + reserved_units` (`BUDGET_EXCEEDED`, incl. insufficient raises under debt); raising `>= spent + reserved` clears debt. Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `BUDGET_EXCEEDED`.
- **`budget.admit`** (read when `!reserve`, write when `reserve: true`): params `{"goal_id":string,"units":number,"reserve?":boolean,"effect_id?":string,"turn_id?":string}` (`units >= 0`; no `allow_overrun`). Result (read): `{"admitted":boolean,"requested_units":number,"remaining_units":number,"budget":BudgetStatus}`; (`reserve: true`): adds `"reserved":true,"reservation":BudgetReservation,"effect_id","request_digest","replayed"`. Both paths enforce `units <= limit_units - spent_units - reserved_units` (never `<= remaining_units`): when `spent + reserved > limit`, every fresh admission rejects (including `units: 0`); `S === L` admits `0` iff `R === 0`. `reserve: true` checks `idempotency_receipts` first (exact historical replay succeeds under debt), then validates `turn_id` (`TURN_NOT_FOUND`/`TURN_GOAL_MISMATCH`/`TURN_NOT_RUNNING`), ownership/fencing, and freshness. Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `BUDGET_EXCEEDED`.
- **`budget.spend`** (write): params `{"effect_id":string,"goal_id":string,"units":number,"turn_id?":string,"todo_id?":string,"replan_id?":string,"kind?":string,"reservation_effect_id?":string,"allow_overrun?":boolean}` (omitted or `null` defaults to `false`; any other non-boolean -> `INVALID_ARGUMENT`; `todo_id`/`replan_id` deprecated); result `{"entry":BudgetEntry,"budget":BudgetStatus,"settled_reserved_units":number,"request_digest":string,"replayed":boolean}`.
  - **Digest & replay**: `allow_overrun: true` enters `request_digest`; omitted/`null`/`false` omit it for legacy parity (`true` vs omitted/`null`/`false` on same `effect_id` -> `CONFLICT/EFFECT_ID_REUSED`). Checks `idempotency_receipts` **first** in write tx before reservation/ownership/overflow checks; exact replay returns verbatim stored response (`replayed: true`) after settlement/void/reconfigure/restart; rejected fresh calls never consume `effect_id`.
  - **Eligibility & arithmetic**: `reservation_effect_id` settles that hold (`NOT_FOUND` if missing, `CONFLICT` if wrong goal/inactive; never falls back to turn lookup); `turn_id` alone settles active `(goal_id, turn_id)` holds. `allow_overrun: true` requires settling >=1 active reservation row (incl. 0-unit holds; else `CONFLICT/ACTIVE_RESERVATION_REQUIRED`), matching `turn_id` when both selectors are given (`CONFLICT/RESERVATION_TURN_MISMATCH`), and rejects ownerless holds (`turn_id === null`) with `PERMISSION_DENIED` under `enforce`. `effectiveReserved = max(0, reserved - settled)`, `nextSpent = spent + units`: legacy `allow_overrun !== true` enforces `units <= limit - spent - effectiveReserved` (`BUDGET_EXCEEDED`); `allow_overrun === true` bypasses policy cap after safe-int guard `units <= MAX_SAFE_INTEGER - spent - effectiveReserved` (`INVALID_ARGUMENT/BUDGET_UNITS_OVERFLOW`), settles holds, writes `budget_entries` (`effect_ref = effect_id`), appends `budget.spent` (adding `allow_overrun` and cumulative post-tx `overrun_units`, `over_budget`), and stores receipt. Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `PERMISSION_DENIED`, `BUDGET_EXCEEDED`.
- **`budget.void`** (write; `admin` under `enforce`): params `{"effect_id":string,"reason?":string}`; result `{"entry":BudgetEntry,"budget":BudgetStatus,"voided":true}`. Flips `voided: 0 -> 1` and sets `spent_units = max(0, spent_units - entry.units)` at most once without reopening reservations or receipts (double-void -> `CONFLICT`). Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`.
- **`budget.release`** (write): params `{"effect_id?":string,"turn_id?":string,"reason?":string}` (either required); result `{"released_count":number,"released_units":number,"already_released?":boolean,"budget":BudgetStatus|null}`. Releases active holds, preserves `spent_units`/debt, and emits `budget.released` (`NOT_FOUND` missing, `CONFLICT` settled, `already_released: true` if already released). (`outcome_unknown` and `lease.sweep_expired` conservatively debit remaining active sibling holds uncapped under debt.) Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`.
- **`budget.status`** (read): params `{"goal_id":string}`; result `{"budget":BudgetStatus}`. Errors: `INVALID_ARGUMENT`, `NOT_FOUND`.

### 5.7 `verify.*` (5 RPCs)

Gate shape: `{"id","goal_id","name","required","spec","created_at_ms","kind","task_id","require_independent_reviewer"}`.
Result shape: `{"id","gate_id","goal_id","turn_id","passed","evidence","created_at_ms","decision","actor","note","effect_id","subject_sha","artifact_refs"}`.

- **`verify.register_gate`** (write)
  - Params: `{"id?":string,"goal_id":string,"name":string,"required?":boolean,"kind?":"automated"|"human","task_id?":string,"require_independent_reviewer?":boolean,"spec?":{"delivery?":{"scope":"task"|"integration","repo_id":string,"expected_base_sha":string,"verifier_version?":string},...},"if_ledger_seq?":number}`
  - Result: `{"gate":Gate}` (immutable policy echoed in `spec.delivery`)
  - Semantics: Delivery policy lives ONLY in `spec.delivery` (no flat aliases). `scope:"task"` requires same-goal `task_id`; `scope:"integration"` forbids `task_id`. Typed gates are `automated`, default `required: true`, `require_independent_reviewer: false`, and pin/match the goal's `(repo_id, base_sha)`.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `GATE_FAILED`.
- **`verify.record_result`** (write)
  - Params: `{"id?":string,"gate_id":string,"goal_id?":string,"turn_id?":string,"effect_id?":string,"passed":boolean,"subject_sha?":string,"actor?":string,"candidate?":CandidateManifest,"artifact_refs?":string[],"evidence?":object,"if_ledger_seq?":number}`
  - Result: `{"result":VerifyResult,"candidate?":CandidateManifest,"subject_sha?":string,"actor?":string,"passed":boolean,"replayed?":boolean}` (latest row per `gate_id` is selected strictly by `ORDER BY rowid DESC LIMIT 1`, never wall-clock `created_at_ms`).
  - Semantics: Rejects caller-supplied `evidence._loopd` (`INVALID_ARGUMENT`); server stamps `evidence._loopd` with `auth_mode` (and `candidate` for typed results). Supports optional `effect_id` receipt replay. For typed delivery gates, requires `subject_sha === candidate.candidate_sha`, `artifact_refs: ["artifact://sha256/<candidate.artifact_digest>"]`, policy/base/repo/verifier match, exact leaf manifest match (task gates) or exact `integration_of === S` match (integration gates). **Anti-self-review**: when `require_independent_reviewer` is set, derives subject author(s) from historical `tasks.last_owner` (under `enforce`, requires `last_owner_verified = 1`); rejects missing/unverifiable author with `GATE_FAILED/AUTHOR_UNKNOWN` and matching author with `GATE_FAILED/SELF_REVIEW_FORBIDDEN` (`allow_self_review: true` cannot override an explicitly independent gate).
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `GATE_FAILED`.
- **`verify.decide_human`** (write)
  - Params: `{"gate_id":string,"decision":"approve"|"reject"|"redirect","actor":string,"effect_id":string,"subject_sha?":string,"note?":string,"task_id?":string,"redirect_task?":object,"if_ledger_seq?":number}`
  - Result: `{"result":VerifyResult,"gate":Gate,"goal?":Goal,"task?":Task,"replacement?":Task,"effect_id":string,"request_digest":string,"replayed":boolean}`
  - Semantics: Uses the identical `GOAL_TRANSITIONS` helper as `goal.transition` (`CONFLICT/ILLEGAL_GOAL_TRANSITION` on forbidden edges; cannot bypass delivery completion barriers). Enforces `GATE_FAILED/SELF_REVIEW_FORBIDDEN` on independent gates.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `CYCLE_DETECTED`, `GATE_FAILED`.
- **`verify.list_results`** (read)
  - Params: `{"goal_id":string,"gate_id?":string,"task_id?":string,"limit?":number}`
  - Result: `{"results":VerifyResult[]}` ordered by `rowid DESC`.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`.
- **`verify.evaluate`** (read)
  - Params: `{"goal_id":string,"task_id?":string,"expected_base_sha?":string,"expected_subject_sha?":string,"candidate?":CandidateManifest,"strict?":boolean}`
  - Result: `{"goal_id":string,"passed":boolean,"candidate?":CandidateManifest,"required_total":number,"required_passed":number,"missing_gates":string[],"failed_gates":string[],"gates":GateEval[]}`
  - Semantics: **Fail-closed**. For delivery goals (`task_id` omitted), requires `candidate`, `expected_base_sha`, and `expected_subject_sha` (`strict: false` cannot bypass delivery checks), verifies `M.integration_of === S`, all required task gates against their own leaf candidates, at least one required integration gate, and latest (`rowid DESC`) `passed = 1` result canonically equal to `M` (`V(B+A)=1` and `V(B+C)=1` NEVER certify `V(B+A+C)`). Failed delivery evaluation returns `GATE_FAILED` with exact `details.reason`.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `GATE_FAILED`.

### 5.8 `board.*` (5 RPCs — Optional / Frozen State-Panel Bus)

> **Status (`v0.5+`)**: `board.*` is **optional and frozen** (no new methods, fields, projections, or social/attention features). Deterministic SQLite state remains sole truth; `board.*` provides State Panel projection plus structured `@mention` notes.

Shared shapes:
- Identifiers (`agent_id`, `sender`, `channel`): `^[a-zA-Z0-9._-]{1,64}$`.
- `MemberState`: `"working" | "waiting" | "stopped" | "killed"`; `MessageKind`: `"brief" | "update" | "review" | "blocker" | "handoff" | "done" | "decision"`.
- `Visibility`: `"public" | "agent_only" | "quiet_for_people"`; `VisibilityFilter`: `"all" | "human" | "agent"` (default `"all"`; `"human"` hides `agent_only` & `quiet_for_people` server-side).
- `BoardMember`: `{"goal_id","agent_id","role","state","channels","parked_since_seq","mentions_only","last_read_seq","last_post_seq","updated_at_ms"}`.
- `BoardMessage`: `{"seq","goal_id","channel","sender","mentions","kind","refs","artifacts","visibility","body","effect_id","created_at_ms","body_cut?":boolean}`.

- **`board.register`** (write): params `{"goal_id":string,"agent_id":string,"role?":string,"state?":MemberState,"channels?":string[],"mentions_only?":boolean}` (defaults `"worker"`, `"working"`, `["main"]`, `true`); result `{"member":BoardMember}`. Verifies `goal_id` exists, validates `agent_id` and every channel name, and atomically upserts `board_members`. Errors: `INVALID_ARGUMENT`, `NOT_FOUND`.
- **`board.post`** (write): params `{"goal_id":string,"sender":string,"channel?":string,"mentions?":string[],"kind?":MessageKind,"refs?":number[],"artifacts?":string[],"visibility?":Visibility,"body":string,"if_channel_seq?":number,"effect_id?":string,"strict_mentions?":boolean}` (defaults `"main"`, `"update"`, `"public"`, `true`); result `{"message":BoardMessage,"replayed":boolean}`. Semantics:
  1. Validates non-empty `body` with UTF-8 byte length `<= 65536` (`64 KiB`), enums (`kind`, `visibility`), `sender`/`channel` identifiers, and any `artifacts` entry starting with `artifact://` against `^artifact://sha256/[0-9a-f]{64}(?:/[A-Za-z0-9._-]+)?$` (`INVALID_ARGUMENT`).
  2. If `effect_id` is supplied, checks `idempotency_receipts` **first** (before `if_channel_seq`): exact match returns persisted response (`replayed: true`); digest mismatch fails `CONFLICT`.
  3. Channel-scoped `if_channel_seq`: checks `SELECT COALESCE(MAX(seq), 0) FROM board_messages WHERE goal_id = ? AND channel = ?`; if `current_seq > if_channel_seq`, fails atomically with `CONFLICT` (`{"goal_id","channel","expected_seq","current_seq","missed_count"}`).
  4. Mentions: strips optional leading `@`; allows `"all"`, `"#<channel>"`, or any registered non-`killed` `agent_id` in `board_members` for `goal_id`; unconditionally rejects `killed` members, and rejects unregistered targets when `strict_mentions !== false` AND registered members exist (`strict_mentions: false` allows unregistered targets) with `INVALID_ARGUMENT` (`{"invalid_mentions"}`).
  5. Inserts `board_messages`, upserts `sender` in `board_members` (`last_post_seq = seq`, `state = 'working'`), emits post-`COMMIT` `BoardCommitNotice` (without duplicating `64 KiB` bodies into `ledger_events`), and persists any `effect_id` receipt atomically. Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`.
- **`board.read`** (read; write when `advance_cursor: true`): params `{"goal_id":string,"agent_id?":string,"channel?":string,"after_seq?":number,"seqs?":number[],"kinds?":string[],"visibility_filter?":VisibilityFilter,"limit?":number,"max_bytes?":number,"advance_cursor?":boolean}` (defaults `"*"`, `0`, `"all"`, `50`/max `200`, `32768`, `false`); result `{"messages":BoardMessage[],"head_seq":number,"cursor_seq":number,"has_more":boolean}`. Point lookup (`seqs`) fetches exact `#seq` rows without advancing any cursor. Tail scan (`after_seq`) returns `seq ASC` filtered server-side by `channel`, `kinds`, and `visibility_filter` (`"human"` hides `agent_only`/`quiet_for_people`), enforcing `max_bytes` via UTF-8 truncation (`body_cut: true`). When `advance_cursor: true` with `agent_id` (not `seqs` mode), advances `board_members.last_read_seq` strictly to the highest contiguous non-`body_cut` returned `seq` without jumping past earlier unread `@agent_id` or `@all` mentions in the goal. Errors: `INVALID_ARGUMENT`, `NOT_FOUND`.
- **`board.watch`** (long-poll, atomic `Park Blocked`): params `{"goal_id":string,"agent_id":string,"channels?":string[],"after_seq?":number,"mentions_only?":boolean,"visibility_filter?":VisibilityFilter,"timeout_ms?":number,"limit?":number}` (`after_seq` defaults from `board_members.last_read_seq`; `channels` from `board_members.channels_json`; `mentions_only = true`; `visibility_filter = "all"`; `timeout_ms` `25000`, `0..60000`; `limit` `50`, max `200`); result `{"messages":BoardMessage[],"head_seq":number,"timed_out":boolean}`. Atomically sets `board_members(state='waiting', parked_since_seq=after_seq, mentions_only=...)` and registers waiter in `LedgerWatchHub` before initial read. On post-`COMMIT` `BoardCommitNotice`, wakes ONLY waiters matching `goal_id`, `msg.seq > lastCheckedSeq`, permitted visibility (`"human"` never wakes on `agent_only`/`quiet_for_people` even when mentioned), and either (`msg.mentions` includes `agent_id`, `"all"`, or `"#" + ch` for subscribed `ch`) OR (`!mentions_only` and channel matches); unmatched agents run zero SQLite reads. On matching wakeup, sets `board_members.state = 'working'` and returns `{messages, head_seq, timed_out: false}`; on timeout returns `{messages: [], head_seq, timed_out: true}`. Shares `512` watcher cap and `UNAVAILABLE` shutdown abort. Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `UNAVAILABLE`.
- **`board.snapshot`** (`< 1ms` read): params `{"goal_id":string,"agent_id?":string,"channel?":string,"since_seq?":number,"visibility_filter?":VisibilityFilter,"include_messages?":boolean,"message_limit?":number,"max_bytes?":number}` (defaults `"all"`, `true`, `20`, `16384`). Result:
  - `goal`: `{"id","title","status","version","no_progress_streak","max_no_progress_turns","wait_spec"}`; `board_head_seq`: `MAX(board_messages.seq)` for `goal_id` (or `0`).
  - `roster`: `board_members` joined with active `leases` & `claimed` tasks (`agent_id`, `role`, `state`, `channels`, `parked_since_seq`, `last_read_seq`, `last_post_seq`, `claimed_task_ids`, `active_leases`); `all_waiting`: `true` iff live members (`state NOT IN ('stopped','killed')`) exist and all have `state === 'waiting'`.
  - `tasks`: `{"counts_by_status","ready_ids","claimed","waiting_human","waiting_external","failed_ids"}`; `budget`: `{"limit_units":number,"spent_units":number,"reserved_units":number,"remaining_units":number} | null`.
  - `unread_messages`: incremental `BoardMessage[]` since `since_seq ?? member.last_read_seq` respecting `message_limit`, `max_bytes`, and `body_cut`. Errors: `INVALID_ARGUMENT`, `NOT_FOUND`.

#### Client Anti-Spoof Framing Convention (`RaftFrame` / `│ ` Gutter)

External runners and harnesses (`loop-runner --board`) MUST NOT splice raw untrusted `board_messages.body` directly into LLM prompts without boundary framing: (1) emit closed-ASCII header `[board seq=<seq> ch=<channel> from=<sender> kind=<kind>]` after sanitizing control, whitespace, bracket, and non-ASCII characters from metadata fields; (2) split untrusted `body` and artifact metadata on CRLF (`\r\n`) and all 10 Unicode line breaks (`\n`, `\r`, `\v`, `\f`, `U+001C`, `U+001D`, `U+001E`, `U+0085`, `U+2028`, `U+2029`) and prefix every content line with `│ ` (`U+2502` + space); (3) lock `board.post.sender` to `--owner`, use deterministic `effect_id` values, and bound consecutive no-progress board-triggered rounds via `--max-hops` (escalating with `kind: "blocker"`).

### 5.9 `auth.*` (3 RPCs — Credential Lease Fencing & `--auth-mode enforce`)

`auth.*` issues short-lived, opaque CSPRNG lease tokens (`loopd_lease_<48hex>`) fenced by strictly monotonic `generation` counters. SQLite (`auth_leases`) persists ONLY the SHA-256 hash (`lease_token_sha256`) and `issued_enforced` (`1` only when minted under `--auth-mode enforce`); plaintext tokens are NEVER persisted or echoed by `auth.status`.

- **Trust modes**:
  - `trusted_local` (default): unauthenticated local operation; preserves v1 caps (`ttl_ms <= 3_600_000`, `min_validity_ms <= 300_000`).
  - `enforce`: requires 64-hex non-zero `--admin-token` (`@bootstrap`, scope `admin`), authenticates every frame's top-level `auth_token` (only `issued_enforced=1` active unexpired rows qualify; `system.health` is the sole public exemption), revalidates credentials inside queued write transactions, and binds acting identities (`owner`, `agent_id`, `actor`, `sender`: stamped when omitted, rejected `PERMISSION_DENIED/PRINCIPAL_MISMATCH` on mismatch).
  - **Enforced authorization scopes**: `admin` (`@bootstrap` only) for `auth.*`, `system.shutdown`, `lease.sweep_expired`, `budget.void`, `verify.decide_human`, human `verify.record_result`, `task.requeue(reset_attempts:true)`; `integrator` for `goal.*` mutations, `task.add`, `task.supersede`, `verify.register_gate`; `worker` for `lease.*`, `task.claim/complete/wait/fail/requeue`, `turn.*` mutations, `budget.admit/spend/release`, `board.*` mutations; `reviewer` for automated `verify.record_result`; any authenticated principal for read-only RPCs (`system.stats`, `verify.evaluate`, reads/watches).
- **`auth.status`** (read)
  - Params: `{"principal":string}`
  - Result: `{"principal":string,"status":"none"|"active"|"revoked"|"expired","generation":number,"expires_at_ms":number|null,"scopes":string[]}` (never returns `lease_token`).
  - Errors: `INVALID_ARGUMENT`, `UNAUTHENTICATED`, `PERMISSION_DENIED`.
- **`auth.lease`** (write; `admin` under `enforce`)
  - Params: `{"principal":string,"scopes?":string[],"min_validity_ms?":number,"ttl_ms?":number}` (`enforce`: non-empty ordinary scopes, `ttl_ms <= 86_400_000`, default `3_600_000`, no `effect_id`; `trusted_local`: `ttl_ms <= 3_600_000`, `min_validity_ms <= 300_000`, default `300_000`).
  - Result: `{"principal":string,"lease_token":string,"generation":number,"expires_at_ms":number,"scopes":string[]}`
  - Errors: `INVALID_ARGUMENT`, `UNAUTHENTICATED`, `PERMISSION_DENIED`.
- **`auth.revoke`** (write; `admin` under `enforce`)
  - Params: `{"principal":string,"generation?":number}`
  - Result: `{"principal":string,"revoked":true,"generation":number}`
  - Semantics: Under `enforce`, missing principal returns `NOT_FOUND`, supplied generation mismatch returns `CONFLICT`, and revoking an already-revoked current generation is idempotent success. Clears `lease_token_sha256 = NULL` and sets `status = 'revoked'`.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `UNAUTHENTICATED`, `PERMISSION_DENIED`.

## 6. CLI, Multi-Worker Runner & Experiment Ratchet Contracts

### 6.1 `loopctl` (Static Go `>= 1.24.0` UDS Client)

`loopctl` is a thin static Go client translating subcommands to NDJSON RPC frames over `$LOOPD_SOCKET`:

- **Auth & cancellation (`v0.5`)**: Supports `--auth-token` / `LOOPD_AUTH_TOKEN` (top-level `auth_token`, never reads `LOOPD_ADMIN_TOKEN`), registers `context.AfterFunc` immediately post-dial to unblock canceled reads/writes, and rejects unexpected trailing positional arguments on no-arg commands.
- **Universal escape hatch**: `loopctl rpc <method> [json-params]` invokes any method in Section 5 directly.
- **Long-poll timeout handling**: Default client timeout is `5s` (`--timeout`); automatically extends to at least `timeout_ms + 5000ms` for `turn watch` and `board wait`.
- **Exit codes**: `0` (`ok: true`), `1` (`ok: false`), `2` (usage/config/transport error).

### 6.2 `loop-runner` (Fail-Closed Go `>= 1.24.0` Multi-Worker Harness, `v0.5.1`)

- **Flags & isolation**: `--auth-token` (`LOOPD_AUTH_TOKEN`), `--task-timeout` (default `30m`, independent of lease TTL), `--allow-shared-workdir` (`--workers > 1` without isolated worktrees fails before leasing unless set), `--once` (one process-wide scheduling attempt), `--role` (`reviewer` in reviewer mode, `""` else), `--repo-id` (opts builder into `CandidateManifest`), `--verifier-version` (default `v1`), `--artifact-dir` (default `<git-common-dir>/loopd/artifacts`).
- **Private recovery refs & P0-01 worktree retention**: Each turn runs in detached worktree `P = <git-common-dir>/loopd/runs/<K>/worktree` (`K = sha256(task_id || 0x00 || turn_id)`) and publishes private ref `refs/loopd/recovery/<K>` via create-only `git update-ref --no-deref <ref> <sha> <ZERO_OID>` (**never** updating `refs/heads/loopd-work/*`). `cleanup_allowed` starts `false` in `runs/<K>/state.json`; on any preserve/artifact failure, runner NEVER deletes `P` and NEVER calls `task.complete` — it settles `failed/preserve_failed` with `worktree_path: P`, fails task (`auto_requeue: false`), emits stderr JSON `{"event":"recovery_required",...}`, and exits `1`.
- **Heartbeat & reconciliation**: Heartbeat schedules at absolute `lastRenew + TTL/2` and stays active through preserve, verify, spend, settle, and complete. Deterministic effect IDs `v05:<turn_id>:<method>[:<idx>]` support bounded reconciliation on transport `UNKNOWN` without relaunching work.
- **Content-addressed artifact bundle & strict review (`v0.5` + `v0.5.1`)**: Writes canonical `<artifact-dir>/sha256/<D>/manifest.json` (`{base_sha, candidate_sha, diff_bytes, diff_sha256, format: 1, repo_id, verifier_version}`) + streamed `diff.patch`, where `D = sha256(manifest.json bytes)` and URI is `artifact://sha256/<D>`. Formal reviewer resolves exact `SubjectSHA` (no `HEAD` fallback), checks pre- & post-review `HEAD === SubjectSHA`, verifies disk SHA-256 of `manifest.json` + `diff.patch` + git diff via capability-FD `openat(O_NOFOLLOW)` on Linux (fail-closed on non-Linux, rejecting symlinks/path escapes), and requires **process exit `0` AND a valid verdict** across all adapters (`codex`, `claude`, `cmd`; successful envelope extraction never substitutes for exit `0`) fed into unchanged strict `ParseReviewVerdict` (single UTF-8 JSON `{"passed": bool}`, `<= 64 KiB`, no prose/fences/duplicate keys/trailing tokens):
  - `codex`: keeps `--json`, streams NDJSON (`4 MiB`/line cap), requires object+string `item.completed` schema and a single terminal `turn.completed` with zero errors/trailing records, and extracts ONLY the final completed `agent_message.text` (no backward scanning).
  - `claude`: requires a single non-error JSON envelope (`type:"result"`, `subtype:"success"`, `is_error:false`, string `.result`).
- **Linux process-tree supervision (`v0.5.1`)**: On Linux, launches the adapter tree in a dedicated session/PG (`Setsid: true`) supervised by a surviving runner-local self-exec watchdog (`Setsid: true`, fail-closed `PR_SET_CHILD_SUBREAPER`) monitoring an `O_CLOEXEC` death pipe. Graceful cancel sends single-owner `SIGTERM` to `-pgid` with full `KillGrace` (`2s`) for the whole PG; single-PID runner `SIGKILL` triggers immediate `SIGKILL -pgid` plus `/proc/<pid>/stat` reaping of adopted outside-PG descendants until `ESRCH` + `ECHILD`. Non-Linux uses PG kill without subreaper watchdog; remote provider calls or processes escaping before subreaper adoption lie outside single-host PG scope.
- **Real token consumption accounting (`v0.5.1`)**: Charges `U = ceil(T/1000)` once per attempt (`1 unit = 1,000 tokens`, even on preserve failure or invalid review) from Codex `turn.completed.usage` (`input_tokens + output_tokens`), Claude `.usage` (`input + cache_read + cache_creation + output`), or `cmd` runner-created per-attempt `0600` `LOOPD_USAGE_FILE` outside the worktree (anchored by `dirFD` + `(Dev, Ino)` + `Nlink > 0` + `0600` check on Linux, `os.SameFile` + `0600` non-Linux; exact `{"total_tokens":N}`). Missing/invalid/replaced/incomplete-stream usage charges `R = --reserve-units` with `meter:"reserve_fallback"` + non-empty `reason` (in `budget.spend.meta` and `turn.settle.result.usage_accounting`). Overruns (`U > R`) submit full `U` (`overrun:true`, `overrun_units`) with zero silent clipping; kernel spend refusal blocks completion, flags `unreconciled_spend`/`unreconciled_exposure`, and settles `outcome_unknown` (`spend_rejected`) to retain conservative debit.

### 6.3 Best-So-Far Experiment Ratchet (`scripts/experiment_ratchet.mjs`)

Zero-dependency Node 24 CLI/module for continuous-metric optimization loops: executes `--candidate-cmd` in an isolated git worktree, enforces fail-closed `--verify-cmd` (exit 0), evaluates multi-sample median `--bench-cmd` JSON (`{metric, higher_is_better}`), confirms `--abba` across **at least 3 complete matched `A,B,B,A` blocks** requiring improvement in **both** `A->B` and `B->A` directions (rejecting ties and invalid samples), persists the **confirmed ABBA median** (never noisy screening scores) as Best-So-Far, and emits `< 1 KB` Frontier Summaries. Supports 0-token deterministic `--self-test`.
