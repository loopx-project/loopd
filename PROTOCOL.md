# loopd Protocol Specification (`v1`)

This document specifies the wire framing, concurrency and durability semantics, error model, and RPC methods exposed by `loopd` over a local Unix Domain Socket.

## 1. Method Inventory

`loopd` exposes **6 orthogonal kernel primitives** plus `system` daemon administration (**31 RPCs total**: `3` system + `28` core):

| Namespace | Count | Methods |
| --- | --- | --- |
| `system` | 3 | `health`, `stats`, `shutdown` |
| `goal` | 4 | `create`, `get`, `list`, `transition` |
| `task` | 7 | `add`, `get`, `list`, `claim`, `complete`, `fail`, `supersede` |
| `lease` | 4 | `acquire`, `renew`, `release`, `sweep_expired` |
| `turn` | 5 | `begin`, `record_event`, `settle`, `recover`, `ledger` |
| `budget` | 5 | `configure`, `admit`, `spend`, `void`, `status` |
| `verify` | 3 | `register_gate`, `record_result`, `evaluate` |

## 2. Transport and Wire Framing

### 2.1 Unix Domain Socket

- **Address family**: `AF_UNIX`, `SOCK_STREAM`.
- **Socket path resolution**: `--socket <path>` CLI flag, else `$LOOPD_SOCKET`, else `$HOME/.loopd/loopd.sock`.
- **Database path resolution**: `--db <path>` CLI flag, else `$LOOPD_DB`, else `$HOME/.loopd/loopd.sqlite`.
- **Permissions**: The daemon applies `chmod 0600` to the socket path immediately upon bind.
- **Safe stale-socket recovery**: If `socketPath` already exists on startup, `loopd` probes it with `connect()`.
  - If a live daemon accepts the connection, startup MUST fail fast with `EADDRINUSE` and NEVER unlink the live socket.
  - If the probe fails with `ECONNREFUSED`, `loopd` unlinks the stale socket file and binds cleanly.
- **Graceful shutdown**: On `system.shutdown`, `SIGTERM`, or `SIGINT`, `loopd` stops accepting new connections, flushes queued writes, runs `PRAGMA wal_checkpoint(PASSIVE)`, closes SQLite handles, and unlinks the socket and PID files.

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
- **Per-operation savepoint isolation**: Each operation `i` inside a batch executes inside `SAVEPOINT sp_i`. On success `RELEASE sp_i`; on business error `ROLLBACK TO sp_i; RELEASE sp_i`. A rejected write never aborts valid sibling writes in the same batch.
- **Read-only pool**: Read-only RPCs (`system.health`, `system.stats`, `goal.get`, `goal.list`, `task.get`, `task.list`, `turn.recover`, `turn.ledger`, `budget.status`, `verify.evaluate`) execute on a pool of `readOnly: true` handles with `PRAGMA query_only = ON`, `PRAGMA busy_timeout = 5000`, and `PRAGMA temp_store = MEMORY` without blocking behind write flushes.

### 3.2 Locale-Invariant SHA-256 Canonicalization (`INV-4`)

All digests (`request_digest`, `ledger_events.digest`) are computed as lowercase 64-hex `SHA-256(UTF-8(canonicalJson(value)))`:

1. `null`, `boolean`, finite `number` (`-0` normalized to `0`), and `string` serialize via RFC 8259 JSON escaping. Non-finite numbers (`NaN`, `±Infinity`) are rejected with `INVALID_ARGUMENT`.
2. Arrays preserve element order.
3. Objects omit `undefined` properties and sort own enumerable keys strictly by **UTF-16 code unit order**:
   `a < b ? -1 : a > b ? 1 : 0`.
4. No insignificant whitespace is emitted.
5. `String.prototype.localeCompare()` and ICU collation MUST NOT be used. Identical logical payloads MUST produce byte-identical canonical JSON and identical SHA-256 digests under `LC_ALL=C`, `en_US.UTF-8`, `cs_CZ.UTF-8`, `da_DK.UTF-8`, and `tr_TR.UTF-8` regardless of key insertion order.

### 3.3 Idempotent `effect_id` CAS Semantics (`INV-4`, `INV-5`)

Mutating settlement and accounting calls (`turn.settle`, `budget.spend`) require a caller-supplied `effect_id` and compute `request_digest = sha256(canonicalJson(normalized_params))`:

- The mutation and its `idempotency_receipts(effect_id, request_digest, response_json, created_at_ms)` row commit atomically in the same SQLite transaction.
- **Exact replay** (same `effect_id`, identical `request_digest`): returns the persisted `response_json` with zero side-effect re-execution (no double-debit, no duplicate ledger row).
- **Conflicting replay** (same `effect_id`, different `request_digest`): rejected atomically with `CONFLICT`.
- **`effect_ref` symmetry (`INV-5`)**: `budget.spend` ALWAYS records `effect_ref = effect_id` symmetrically whether the caller supplies `todo_id`, `replan_id`, both, or neither.

### 3.4 Monotonic Fencing Tokens (`INV-9`)

- Every `lease.acquire` that grants a lease strictly increments `fencing_token` (`new_token = previous_token + 1`, starting at `1`) per `resource_key`.
- `lease.renew` MUST verify exact `(owner, fencing_token)` match AND `expires_at_ms > now_ms`; it updates `expires_at_ms` in place without allocating a second lease or leaking active ownership (`INV-9`).
- `lease.release` MUST verify exact `(owner, fencing_token)` match.
- Mutating a leased task (`task.complete`, `task.fail`, `task.supersede`) with a stale or mismatched `fencing_token` fails with `LEASE_EXPIRED` or `CONFLICT`.

### 3.5 Optimistic Version CAS

`goals.version` and `tasks.version` initialize to `1` and increment by `+1` on every committed mutation. Supplying `expected_version` fails atomically with `CONFLICT` if `current_version !== expected_version`.

### 3.6 Backing SQLite Schema Summary

| Table | Primary Key / Key Columns |
| --- | --- |
| `goals` | `id PK, title, spec_json, status, version, created_at_ms, updated_at_ms` |
| `tasks` | `id PK, goal_id, title, payload_json, status, owner, lease_fencing_token, superseded_by, version, created_at_ms, updated_at_ms` |
| `task_deps` | `(task_id, depends_on_id) PK` |
| `leases` | `resource_key PK, owner, fencing_token, expires_at_ms, updated_at_ms` |
| `turns` | `id PK, goal_id, task_id, agent_id, status, effect_id UNIQUE, result_json, started_at_ms, settled_at_ms` |
| `ledger_events` | `seq INTEGER PK AUTOINCREMENT, goal_id, turn_id, kind, payload_json, digest, created_at_ms` |
| `budgets` | `goal_id PK, limit_units, spent_units, reserved_units, updated_at_ms` |
| `budget_entries` | `effect_id PK, goal_id, turn_id, todo_id, replan_id, effect_ref, units, kind, request_digest, voided, created_at_ms` |
| `verifier_gates` | `id PK, goal_id, name, required, spec_json, created_at_ms` |
| `verifier_results` | `id PK, gate_id, goal_id, turn_id, passed, evidence_json, created_at_ms` |
| `idempotency_receipts` | `effect_id PK, request_digest, response_json, created_at_ms` |

## 4. Error Codes

| Code | Meaning | Retryable | Primary Triggers |
| --- | --- | --- | --- |
| `INVALID_ARGUMENT` | Malformed frame, unknown method, invalid/missing field, negative units, frame `> 4 MiB` | No | Any RPC |
| `NOT_FOUND` | Referenced `goal_id`, `task_id`, `turn_id`, `gate_id`, `resource_key`, or `effect_id` does not exist | No | `*.get`, `transition`, `claim`, `complete`, `fail`, `supersede`, `renew`, `release`, `settle`, `void`, `record_result` |
| `CONFLICT` | `expected_version` mismatch, illegal state transition, `effect_id` digest mismatch, resource leased by another active owner, unmet upstream task dependencies, already voided | Re-read first | `goal.transition`, `task.*`, `lease.acquire/release`, `turn.settle`, `budget.spend/void` |
| `LEASE_EXPIRED` | Lease past `expires_at_ms` or supplied `fencing_token` stale/mismatched | Re-acquire | `lease.renew`, `lease.release`, `task.complete/fail/supersede` |
| `CYCLE_DETECTED` | Dependency edge introduces a cycle (including self-dependency) in `task_deps` | No | `task.add`, `task.supersede` |
| `BUDGET_EXCEEDED` | Requested spend/admission exceeds `limit_units` (`spent_units + units > limit_units`) | No | `budget.spend`, `budget.admit`, `budget.configure` |
| `GATE_FAILED` | Required verification gate missing or latest result failed (`passed = 0`) | After re-verify | `verify.evaluate` (strict), guarded `goal.transition` |

Unexpected storage/runtime failures return `INTERNAL_ERROR`. Transport/dispatch errors may additionally return `METHOD_NOT_FOUND` (unknown RPC method) or `UNAVAILABLE` (daemon shutting down).

## 5. RPC Specifications

Timestamps (`*_at_ms`) are integer Unix epoch milliseconds sourced from the daemon's injectable clock (`Date.now` in production; virtual clock in DST).

### 5.1 `system.*` (3 RPCs)

- **`system.health`** (read)
  - Params: `{}`
  - Result: `{"status":"ok","pid":12345,"uptime_ms":1042,"socket":"/tmp/loopd.sock","db":"/tmp/loopd.sqlite","protocol_version":"v1"}`
- **`system.stats`** (read)
  - Params: `{}`
  - Result: `{"pid":12345,"uptime_ms":1042,"protocol_version":"v1","socket":"/tmp/loopd.sock","db":"/tmp/loopd.sqlite","total_requests":1200,"total_errors":3,"in_flight":2,"active_connections":4,"latency_ms":{"count":1200,"min":0.1,"max":4.2,"mean":0.5,"p50":0.4,"p95":1.2,"p99":2.8},"storage":{"batchesCommitted":42,"opsCommitted":960,"opsFailed":3,"avgBatchSize":22.8,"maxBatchSize":64,"queueDepth":0,"busyErrors":0,"walMode":"wal","synchronous":"normal","readPoolSize":4,"totalReads":240}}` (storage fields are also surfaced at top level for compatibility).
- **`system.shutdown`** (admin)
  - Params: `{}`
  - Result: `{"status":"shutting_down","pid":12345}` — drains in-flight requests and flushes pending WAL writes before responding, then checkpoints, closes handles, and unlinks the socket and PID files.

### 5.2 `goal.*` (4 RPCs)

Legal goal state transitions:
- `draft` -> `active`, `canceled`
- `active` -> `paused`, `verifying`, `failed`, `canceled`
- `paused` -> `active`, `canceled`
- `verifying` -> `completed`, `active`, `failed`, `canceled`
- Terminal states (`completed`, `failed`, `canceled`): no outgoing transitions (`CONFLICT`).

Goal object shape: `{"id","title","spec","status","version","created_at_ms","updated_at_ms"}`.

- **`goal.create`** (write)
  - Params: `{"id?":string,"title":string,"spec?":object}`
  - Result: `{"goal":Goal}` (`status: "draft"`, `version: 1`; appends `goal.created` ledger event).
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
  - Params: `{"id":string,"to_status":string,"expected_version?":number,"reason?":string}`
  - Result: `{"goal":Goal}` (increments `version` by `+1`; appends `goal.transitioned` ledger event).
  - Semantics: Enforces legal state-machine edges and `expected_version` CAS. Transitioning `verifying -> completed` fails closed with `GATE_FAILED` if required verifier gates exist and have not all passed.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `GATE_FAILED`.

### 5.3 `task.*` (7 RPCs)

Task statuses: `pending`, `claimed`, `completed`, `failed`, `superseded`.
Task object shape: `{"id","goal_id","title","payload","status","owner","lease_fencing_token","superseded_by","depends_on","version","created_at_ms","updated_at_ms"}`.

- **`task.add`** (write)
  - Params: `{"id?":string,"goal_id":string,"title":string,"payload?":object,"depends_on?":string[]}`
  - Result: `{"task":Task}` (`status: "pending"`, `version: 1`).
  - Semantics: Verifies `goal_id` and every `depends_on` task exist; runs DFS over `task_deps` rejecting any cycle or self-dependency with `CYCLE_DETECTED`.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `CYCLE_DETECTED`.
- **`task.get`** (read)
  - Params: `{"id":string}`
  - Result: `{"task":Task}`
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`.
- **`task.list`** (read)
  - Params: `{"goal_id?":string,"status?":string,"owner?":string,"limit?":number}`
  - Result: `{"tasks":Task[]}`
  - Errors: `INVALID_ARGUMENT`.
- **`task.claim`** (write)
  - Params: `{"id":string,"owner":string,"fencing_token?":number,"expected_version?":number}`
  - Result: `{"task":Task}` (`status: "claimed"`, `owner`, `lease_fencing_token`, `version + 1`).
  - Semantics: Rejects with `CONFLICT` unless task is `pending` AND every upstream `depends_on` task is `completed`. If `fencing_token` is supplied (or lease exists for the task), validates active lease ownership (`LEASE_EXPIRED` / `CONFLICT`).
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `LEASE_EXPIRED`.
- **`task.complete`** (write)
  - Params: `{"id":string,"owner?":string,"fencing_token?":number,"expected_version?":number,"result?":object}`
  - Result: `{"task":Task}` (`status: "completed"`, `version + 1`).
  - Semantics: Requires non-terminal task (`claimed` or `pending`), matching `expected_version` if supplied, and matching `fencing_token` when `lease_fencing_token` is set (`LEASE_EXPIRED` on stale token).
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `LEASE_EXPIRED`.
- **`task.fail`** (write)
  - Params: `{"id":string,"owner?":string,"fencing_token?":number,"expected_version?":number,"error?":string|object}`
  - Result: `{"task":Task}` (`status: "failed"`, `version + 1`).
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `LEASE_EXPIRED`.
- **`task.supersede`** (write)
  - Params: `{"id":string,"new_task_id?":string,"title?":string,"payload?":object,"depends_on?":string[],"fencing_token?":number,"expected_version?":number}`
  - Result: `{"superseded":Task,"replacement":Task}`
  - Semantics: Atomically marks `id` as `superseded` (`superseded_by = replacement.id`, `version + 1`) and creates or links `replacement` after checking DAG acyclicity (`CYCLE_DETECTED`) and lease fencing.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `LEASE_EXPIRED`, `CYCLE_DETECTED`.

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
  - Semantics: Requires exact `(owner, fencing_token)` match; marks lease expired/inactive while preserving high-water `fencing_token` so the next `acquire` continues strictly monotonically.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `LEASE_EXPIRED`, `CONFLICT`.
- **`lease.sweep_expired`** (write)
  - Params: `{"now_ms?":number}` (defaults to daemon clock)
  - Result: `{"swept":number,"resource_keys":string[]}`
  - Semantics: Atomically reaps all active leases with `expires_at_ms <= cutoff_ms` while preserving monotonic token monotonicity.
  - Errors: `INVALID_ARGUMENT`.

### 5.5 `turn.*` (5 RPCs)

Turn object shape: `{"id","goal_id","task_id","agent_id","status","effect_id","result","started_at_ms","settled_at_ms"}`.
Ledger event shape: `{"seq","goal_id","turn_id","kind","payload","digest","created_at_ms"}`.

- **`turn.begin`** (write)
  - Params: `{"id?":string,"goal_id":string,"task_id?":string,"agent_id":string}`
  - Result: `{"turn":Turn}` (`status: "running"`; appends `turn.began` ledger event).
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`.
- **`turn.record_event`** (write)
  - Params: `{"goal_id":string,"turn_id?":string,"kind":string,"payload":object}`
  - Result: `{"event":LedgerEvent}` (`digest = sha256(canonicalJson({goal_id, turn_id, kind, payload}))`).
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`.
- **`turn.settle`** (write)
  - Params: `{"turn_id":string,"effect_id":string,"status":"completed"|"failed"|"canceled","result?":object}`
  - Result: `{"turn":Turn,"effect_id":string,"request_digest":string,"replayed":boolean}`
  - Semantics: Computes locale-invariant `request_digest`. Checks `idempotency_receipts` by `effect_id`: matching digest replays persisted result (`replayed: true`); differing digest throws `CONFLICT`. Otherwise atomically marks turn settled, appends `turn.settled` ledger event, and inserts receipt.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`.
- **`turn.recover`** (read)
  - Params: `{"goal_id?":string,"stale_before_ms?":number}`
  - Result: `{"unsettled_turns":Turn[]}` — safe read-only inspection of running/unsettled turns without mutating committed receipts.
  - Errors: `INVALID_ARGUMENT`.
- **`turn.ledger`** (read)
  - Params: `{"goal_id?":string,"turn_id?":string,"after_seq?":number,"limit?":number}`
  - Result: `{"events":LedgerEvent[],"next_seq":number|null}` ordered strictly by ascending `seq`.
  - Errors: `INVALID_ARGUMENT`.

### 5.6 `budget.*` (5 RPCs)

Budget status shape: `{"goal_id","limit_units","spent_units","reserved_units","remaining_units","updated_at_ms"}`.

- **`budget.configure`** (write)
  - Params: `{"goal_id":string,"limit_units":number}` (`limit_units >= 0`)
  - Result: `{"budget":BudgetStatus}`
  - Semantics: Creates or updates budget ceiling for `goal_id`; rejects if `limit_units < spent_units` (`BUDGET_EXCEEDED`).
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `BUDGET_EXCEEDED`.
- **`budget.admit`** (read)
  - Params: `{"goal_id":string,"units":number}` (`units >= 0`)
  - Result: `{"admitted":boolean,"requested_units":number,"remaining_units":number,"budget":BudgetStatus}`
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`.
- **`budget.spend`** (write)
  - Params: `{"effect_id":string,"goal_id":string,"units":number,"turn_id?":string,"todo_id?":string,"replan_id?":string,"kind?":string}` (`units >= 0`)
  - Result: `{"entry":BudgetEntry,"budget":BudgetStatus,"request_digest":string,"replayed":boolean}`
  - Semantics: Checks idempotency receipt by `(effect_id, request_digest)` first (`CONFLICT` on digest mismatch, idempotent replay on match). Verifies `spent_units + units <= limit_units` (`BUDGET_EXCEEDED`). Persists `effect_ref = effect_id` symmetrically for both `todo_id` and `replan_id` (`INV-5`), increments `spent_units`, and records receipt atomically.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`, `BUDGET_EXCEEDED`.
- **`budget.void`** (write)
  - Params: `{"effect_id":string,"reason?":string}`
  - Result: `{"entry":BudgetEntry,"budget":BudgetStatus,"voided":true}`
  - Semantics: Atomically flips `voided: 0 -> 1` and decrements `budgets.spent_units` by `entry.units` **at most once**. Attempting to void an already-voided `effect_id` fails with `CONFLICT` (never double-refunds).
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`.
- **`budget.status`** (read)
  - Params: `{"goal_id":string}`
  - Result: `{"budget":BudgetStatus}`
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`.

### 5.7 `verify.*` (3 RPCs)

Gate shape: `{"id","goal_id","name","required","spec","created_at_ms"}`.
Result shape: `{"id","gate_id","goal_id","turn_id","passed","evidence","created_at_ms"}`.

- **`verify.register_gate`** (write)
  - Params: `{"id?":string,"goal_id":string,"name":string,"required?":boolean,"spec?":object}` (`required` defaults to `true`)
  - Result: `{"gate":Gate}`
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `CONFLICT`.
- **`verify.record_result`** (write)
  - Params: `{"id?":string,"gate_id":string,"goal_id":string,"turn_id?":string,"passed":boolean,"evidence?":object}`
  - Result: `{"result":VerifyResult}` (appends immutable observation; latest row per `gate_id` determines current gate status).
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`.
- **`verify.evaluate`** (read)
  - Params: `{"goal_id":string,"strict?":boolean}`
  - Result: `{"goal_id":string,"passed":boolean,"required_total":number,"required_passed":number,"missing_gates":string[],"failed_gates":string[],"gates":GateEval[]}`
  - Semantics: **Fail-closed**. `passed` is `true` ONLY when every `required = 1` gate registered for `goal_id` has a latest result with `passed = 1`. When `strict: true` and `passed === false`, returns `GATE_FAILED`.
  - Errors: `INVALID_ARGUMENT`, `NOT_FOUND`, `GATE_FAILED`.

## 6. CLI Client Contract (`loopctl`)

`loopctl` is a thin static Go client translating subcommands to NDJSON RPC frames over `$LOOPD_SOCKET`:

- **Universal escape hatch**: `loopctl rpc <method> [json-params]` invokes any method in Section 5 directly.
- **Exit codes**:
  - `0` — RPC returned `ok: true` (JSON `result` printed to stdout).
  - `1` — RPC returned `ok: false` (JSON `error` printed to stderr).
  - `2` — CLI usage error, invalid JSON argument, socket dial error, or `--timeout` expiry (default `5s`).
