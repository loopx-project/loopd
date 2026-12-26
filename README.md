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
> Live verified on `feat/loopd-v0.1` (`2026-12-26T16:01:58Z`, Linux x64, 4 vCPU AMD EPYC 7K62, Node `v24.23.0`, Go `1.26.6`, Python `3.12.3`) via `node scripts/bench_loopd.mjs --markdown --ci-gate` (`PASS`, exit `0`).

### CLI Cold-Start & Warm UDS Latency (1 warmup + 25 cold runs/cmd; 1,000 sequential warm UDS RPCs)

| Surface / Command | Runs | P50 | P95 | P99 | P95 Speedup vs Legacy |
| --- | ---: | ---: | ---: | ---: | --- |
| Legacy `loopx --help` | 25 | `77.49 ms` | `84.86 ms` | `95.71 ms` | `1.0x` (help baseline) |
| Legacy `loopx doctor --format json` | 25 | `243.53 ms` | `259.97 ms` | `264.95 ms` | — |
| Legacy `loopx todo add` (stateful) | 25 | `331.04 ms` | `353.13 ms` | `355.33 ms` | `1.0x` (stateful baseline) |
| Go `loopctl health` (UDS) | 25 | `2.73 ms` | `3.62 ms` | `4.15 ms` | **`23.4x`** vs `loopx --help` |
| Go `loopctl goal create` (UDS) | 25 | `5.43 ms` | `5.76 ms` | `5.76 ms` | **`61.3x`** vs `loopx todo add` |
| Go `loopctl task add` (UDS) | 25 | `5.42 ms` | `5.76 ms` | `5.84 ms` | **`61.3x`** vs `loopx todo add` |
| Go `loopctl lease acquire` (UDS) | 25 | `5.33 ms` | `6.34 ms` | `6.87 ms` | **`55.7x`** vs `loopx todo add` |
| **Go `loopctl` (All UDS Commands)** | **100** | **`5.30 ms`** | **`5.76 ms`** | **`6.34 ms`** | **`61.3x`** (CI gate `< 15 ms`) |
| Node `cli_fallback.js system.health` | 25 | `36.78 ms` | `41.18 ms` | `45.29 ms` | `2.1x` vs `loopx --help` |
| **Warm Persistent UDS (1,000 mixed)** | **1000** | **`2.35 ms`** | **`2.67 ms`** | **`3.64 ms`** | **`132.3x`** (`goal.get` P95 `0.31 ms` = **`1128.2x`**) |

### Multi-Agent Concurrent Write Contention (20 ops/agent, mixed task/budget/lease)

Legacy baseline: real `withFileMutationLock` (`O_EXCL` 25 ms poll) + SQLite `journal_mode=DELETE, synchronous=FULL`. New engine: `loopd` Single-Writer SQLite WAL Group Commit (`synchronous=NORMAL`, zero external locks).

| Agents (Ops) | Legacy `O_EXCL` Throughput (P95) | `loopd` WAL Group Commit (P50 / P95) | Avg / Max Batch | `SQLITE_BUSY` | Speedup |
| --- | ---: | ---: | ---: | ---: | ---: |
| 16 (`320/320`) | `72.5 ops/s` (`819.06 ms`) | **`3576.7 ops/s`** (`4.81 / 5.92 ms`) | `14.6 / 16` | **`0`** | **`49.3x`** |
| 32 (`640/640`) | `69.2 ops/s` (`1876.53 ms`) | **`5041.7 ops/s`** (`6.38 / 9.49 ms`) | `26.8 / 32` | **`0`** | **`72.9x`** |
| 64 (`1280/1280`) | `71.0 ops/s` (`4420.40 ms`) | **`5641.0 ops/s`** (`9.06 / 17.56 ms`) | `42.7 / 64` | **`0`** | **`79.5x`** |

### Codebase Footprint & Live Verification Gates (`47e733b` -> `feat/loopd-v0.1`)

| Metric / Gate | Measured Result |
| --- | --- |
| Total repo LOC / tracked files | `869,968 -> 842,386` (`-27,582` LOC) / `2,572 -> 2,418` (`-154` files) |
| Legacy `loopx/` LOC / `.py`/`.ts` twins / RPCs | `493,086 -> 470,951` (`-22,135`) / `31 -> 20` (`-11`) / `394 -> 300` (`-94`) |
| `loopd/src/` core LOC / Go `cmd/loopctl/` LOC | `4,561` (`storage 1,033` + `primitives 1,647` + `server 1,881`) / `2,565` (0 ext mods) |
| Compile + Unit Tests (`tsc` + Node 24 + Go `-race`) | `0` TS errors, `30/30` `loopd` tests (`812 ms`), `4/4` Go suites (`45/45`, `1.72 s`) |
| DST Fault-Injection (`tests/dst/`, incl. `SIGKILL`) | **`5/5` PASS** (`3.59 s`, 5 `SIGKILL` cycles, 16-agent virtual-clock leases, multi-locale CAS) |
| Legacy Core (`tsc` + `property_core` + `architecture`) | `0` TS errors, **`17/17`** PBT (`10` TS + `7` Py), **`174/174`** arch tests |
| Hard Ratchet Gate (`scripts/ratchet_check.py`) | **PASS (exit `0`)** — `0` binaries/SVGs/non-goals/file-locks/`localeCompare`, `README <= 10 KB` |
<!-- SCOREBOARD:END -->

## Documentation and License

- [PROTOCOL.md](PROTOCOL.md) — Canonical UDS NDJSON wire protocol, 6 kernel primitives, schemas, and invariants.
- [ROADMAP.md](ROADMAP.md) — 4-week `loopd` roadmap, `< 50k` LOC target, and 4 engineering laws.
- [AGENTS.md](AGENTS.md) — Repository rules for automated and human contributors.
- [CONTRIBUTING.md](CONTRIBUTING.md) — Build, verification, blocking CI, and DCO sign-off workflow.
- [LICENSE](LICENSE) — Apache License 2.0.
