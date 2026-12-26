# loopd

`loopd` is a local-first, single-runtime control-plane daemon and Unix Domain Socket CLI (`loopctl`) for long-horizon agent workloads. It persists goals, task DAGs, fenced leases, idempotent turn ledgers, budgets, and fail-closed verification gates in SQLite WAL via a single-writer group-commit engine.

## Scope and Explicit Non-Goals

In scope:
- Pre-compiled Node.js 24 daemon (`loopd`) with zero external runtime dependencies.
- Static zero-dependency Go CLI (`loopctl`) speaking NDJSON over a local Unix Domain Socket (`0600`).
- Six orthogonal kernel primitives (`goal`, `task`, `lease`, `turn`, `budget`, `verify`) plus `system` administration; see [PROTOCOL.md](PROTOCOL.md).
- Single-writer SQLite WAL group commit (`node:sqlite`) and a dedicated read-only connection pool.
- Deterministic simulation testing (DST) with `SIGKILL` crash injection and property-based testing (PBT).

Explicit non-goals:
- No GUI, web dashboard, Workbench, or desktop application.
- No OS/desktop installers, self-updaters, or slash-command installers.
- No chat bots, Lark/Feishu/Slack integrations, or model provider wrappers.
- No multi-language runtime wrappers or indefinite dual-track bridges.
- No unexecuted formal-verification theater detached from live execution.

## Architecture

```text
+-----------------------+       NDJSON / UDS        +--------------------------------------------+
| loopctl (static Go)   | <-----------------------> | loopd (pre-compiled Node 24 daemon)        |
| zero external deps    |   $LOOPD_SOCKET (0600)    |  - 6 primitives + system RPCs              |
+-----------------------+                           |  - Single-Writer Actor + WAL Group Commit  |
                                                    |  - Dedicated Read-Only Pool (query_only)   |
                                                    +---------------------+----------------------+
                                                                          |
                                                                          v
                                                    +--------------------------------------------+
                                                    | SQLite WAL (node:sqlite, zero lockfiles)   |
                                                    | journal_mode=WAL, synchronous=NORMAL       |
                                                    +--------------------------------------------+
```

Design invariants:
- **Zero external file locks**: No `O_EXCL`, `flock`, or `.ts-effect.lock`. Writes serialize inside one in-process actor with per-operation `SAVEPOINT` error isolation.
- **Locale-invariant CAS**: Idempotency digests (`effect_id`) sort keys by UTF-16 code unit order and hash with SHA-256; `.localeCompare()` is forbidden.
- **Monotonic fencing tokens**: Every granted `lease.acquire` strictly advances `fencing_token`; stale holders cannot renew, release, or mutate leased tasks.

## Quickstart

Prerequisites: Node.js `>= 24.21.0` and Go `>= 1.22`.

```bash
# 1. Build pre-compiled loopd (ESM JS, no runtime TS stripping) and static Go loopctl
npx tsc -p loopd/tsconfig.json && mkdir -p bin && (cd cmd/loopctl && go build -o ../../bin/loopctl .)

# 2. Start loopd on a Unix Domain Socket (defaults: ~/.loopd/loopd.sock, ~/.loopd/loopd.sqlite)
node loopd/dist/server/daemon.js --socket /tmp/loopd.sock --db /tmp/loopd.sqlite &

# 3. Verify health, create a goal, and add a task over UDS
LOOPD_SOCKET=/tmp/loopd.sock ./bin/loopctl health
LOOPD_SOCKET=/tmp/loopd.sock ./bin/loopctl goal create --title "harden-wal-engine"
LOOPD_SOCKET=/tmp/loopd.sock ./bin/loopctl task add --goal <goal_id> --title "run-dst-crash-suite"
```

Any protocol method can also be invoked directly via `./bin/loopctl rpc <method> '<json-params>'` or the zero-dependency Node fallback `node loopd/dist/server/cli_fallback.js <method> '<json-params>'`.

## Kernel Primitives

| Namespace | Methods | Responsibility |
| --- | --- | --- |
| `system` | `health`, `stats`, `shutdown` | Liveness, WAL/RPC histograms, graceful flush and unlink |
| `goal` | `create`, `get`, `list`, `transition` | Optimistic-CAS goal lifecycle state machine |
| `task` | `add`, `get`, `list`, `claim`, `complete`, `fail`, `supersede` | Acyclic task DAG (`CYCLE_DETECTED`), dependency readiness, leased mutation |
| `lease` | `acquire`, `renew`, `release`, `sweep_expired` | Mutual exclusion with strictly monotonic `fencing_token` and TTL reaping |
| `turn` | `begin`, `record_event`, `settle`, `recover`, `ledger` | Idempotent `effect_id` settlement and append-only SHA-256 event ledger |
| `budget` | `configure`, `admit`, `spend`, `void`, `status` | Atomic bounded spend, `effect_id` CAS, symmetric `effect_ref`, single refund |
| `verify` | `register_gate`, `record_result`, `evaluate` | Fail-closed required verification gate evaluation |

Full wire framing, request/response schemas, and error codes are specified in [PROTOCOL.md](PROTOCOL.md).

## Scoreboard

<!-- SCOREBOARD:START -->
> Pending live integration run (`node scripts/bench_loopd.mjs --markdown --ci-gate` and full verification gates on `feat/loopd-v0.1`).

### CLI Latency and Multi-Agent Contention

| Benchmark | Baseline | `loopd` / `loopctl` | Speedup / Result |
| --- | --- | --- | --- |
| CLI cold start (P50 / P95 / P99, 25 runs) | `TBD` (`legacy loopx`) | `TBD` (`Go loopctl`, target `< 10 ms`) | `TBD` |
| Warm persistent UDS RPC (1,000 sequential) | `TBD` | `TBD` | `TBD` |
| 16-agent concurrent writes (WAL Group Commit vs `O_EXCL`) | `TBD` ops/s | `TBD` ops/s (`0` `SQLITE_BUSY`) | `TBD` |
| 32-agent concurrent writes (WAL Group Commit vs `O_EXCL`) | `TBD` ops/s | `TBD` ops/s (`0` `SQLITE_BUSY`) | `TBD` |
| 64-agent concurrent writes (WAL Group Commit vs `O_EXCL`) | `TBD` ops/s | `TBD` ops/s (`0` `SQLITE_BUSY`) | `TBD` |

### Codebase Footprint and Verification Gates

| Metric / Gate | Result |
| --- | --- |
| Total repository LOC / `loopd` core LOC | `TBD` / `TBD` (final target `< 50,000` total) |
| Legacy `.py`/`.ts` twins / `README.md` size | `TBD` / `TBD` bytes (`<= 10 KB` ratchet) |
| Engine unit tests + Go `go test -race ./...` | `TBD` |
| DST fault-injection (`tests/dst/`, incl. `SIGKILL`) | `TBD` |
| Property-based core (`tests/property_core/`, TS + Py) | `TBD` |
| Hard ratchet gate (`scripts/ratchet_check.py`) | `TBD` |
<!-- SCOREBOARD:END -->

## Documentation and License

- [PROTOCOL.md](PROTOCOL.md) — Canonical UDS NDJSON wire protocol, 6 kernel primitives, schemas, and invariants.
- [ROADMAP.md](ROADMAP.md) — 4-week `loopd` roadmap, `< 50k` LOC target, and 4 engineering laws.
- [AGENTS.md](AGENTS.md) — Repository rules for automated and human contributors.
- [CONTRIBUTING.md](CONTRIBUTING.md) — Build, verification, blocking CI, and DCO sign-off workflow.
- [LICENSE](LICENSE) — Apache License 2.0.
