# loopd

`loopd` is a pure Node.js 24 + Go control-plane daemon and static Unix Domain Socket CLI (`loopctl`) for long-horizon agent workloads. Modeled after focused Unix daemons (`containerd`, `etcd`, `tailscaled`), it runs with zero Python runtime, zero external runtime dependencies, seven orthogonal kernel primitives (`41` RPCs, Schema v3), and a single-writer SQLite WAL group-commit engine.

## Scope and Explicit Non-Goals

In scope:
- Pre-compiled Node.js 24 daemon (`loopd/src/` -> `loopd/dist/`) with zero runtime npm deps, plus static Go CLI (`cmd/loopctl/`) over NDJSON/UDS (`0600`).
- Seven orthogonal kernel primitives (`goal`, `task`, `lease`, `turn`, `budget`, `verify`, `board`) plus `system` RPCs; see [PROTOCOL.md](PROTOCOL.md).
- Single-writer SQLite WAL group commit (`node:sqlite`, zero `O_EXCL`/`flock` lockfiles) and a dedicated `query_only` read pool.
- Deterministic simulation testing (`tests/dst/`): live `SIGKILL` crashes, virtual-clock leases, multi-locale CAS, budget/DAG invariants, and black-box `loopctl` contracts.

Explicit non-goals:
- No GUI, web dashboard, Workbench, desktop app, OS/slash-command installers, self-updaters, or telemetry pings.
- No chat bots, Lark/Feishu/Slack integrations, model provider wrappers, Python/`pytest` harnesses, dual-runtime bridges, or unexecuted formal-proof theater.

## Architecture

```text
+-----------------------+       NDJSON / UDS        +--------------------------------------------+
| loopctl (static Go)   | <-----------------------> | loopd (pre-compiled Node 24 daemon)        |
| zero external deps    |   $LOOPD_SOCKET (0600)    |  - 7 primitives + system RPCs (41 total)   |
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

Enforced invariants:
- **Zero file locks**: No `O_EXCL`, `flock`, or `.ts-effect.lock` in `loopd/src/`; writes batch inside one actor with per-op `SAVEPOINT` isolation.
- **Locale-invariant CAS**: `effect_id` digests sort keys by UTF-16 code-unit order + SHA-256; `.localeCompare()` is banned by CI ratchet.
- **Monotonic fencing tokens**: Every granted `lease.acquire` strictly advances `fencing_token`; stale holders cannot renew, release, or mutate tasks.
- **Bounded execution control**: Zero-polling `turn.watch` long-poll, `if_ledger_seq` freshness CAS, `waiting_external`/`waiting_human` gates (`verify.decide_human`), atomic `lease.sweep_expired` reclamation with no-progress circuit breakers, and concurrent `reserved_units` budget holds.
- **State-Panel-First Agent Board (`v0.3`)**: `board.{register,post,read,watch,snapshot}` targeted `@mention` wakeup (zero thundering herd, `all_waiting` stall detection) and 15-line `│ ` gutter anti-spoof framing in `loop-runner`.

## Quickstart

Prerequisites: Node.js `>= 24.21.0` and Go `>= 1.26` (system `python3` stdlib only for `scripts/ratchet_check.py`).

```bash
npm ci
make build-loopd build-loopctl
node loopd/dist/server/daemon.js --socket /tmp/loopd.sock --db /tmp/loopd.sqlite &
LOOPD_SOCKET=/tmp/loopd.sock ./bin/loopctl health
LOOPD_SOCKET=/tmp/loopd.sock ./bin/loopctl goal create --title "harden-wal-engine"
LOOPD_SOCKET=/tmp/loopd.sock ./bin/loopctl task add --goal <goal_id> --title "run-dst-crash-suite"
LOOPD_SOCKET=/tmp/loopd.sock ./bin/loopctl shutdown
make test dst bench ratchet
```

## Kernel Primitives & Layout

| Namespace | Methods | Responsibility |
| --- | --- | --- |
| `system` | `health`, `stats`, `shutdown` | Liveness (`schema_version: 3`), WAL/RPC histograms, watch-abort shutdown |
| `goal` | `create`, `get`, `list`, `transition` | Optimistic-CAS goal FSM, wait states, no-progress circuit breakers |
| `task` | `add`, `get`, `list`, `claim`, `complete`, `fail`, `supersede`, `wait`, `requeue` | Acyclic DAG (`CYCLE_DETECTED`), wait/backoff gates, failure taxonomy |
| `lease` | `acquire`, `renew`, `release`, `sweep_expired` | Monotonic `fencing_token` leases, atomic expiry reclamation & timer wake |
| `turn` | `begin`, `record_event`, `settle`, `recover`, `ledger`, `watch` | Idempotent `effect_id`, non-clobbering `late_outcome`, long-poll `watch` |
| `budget` | `configure`, `admit`, `spend`, `void`, `release`, `status` | Concurrent `reserved_units` holds, atomic settle/release, single refund |
| `verify` | `register_gate`, `record_result`, `decide_human`, `evaluate` | Fail-closed automated & human (`approve`/`reject`/`redirect`) gates |
| `board` | `register`, `post`, `read`, `watch`, `snapshot` | State-Panel-First board, channel CAS, `body_cut`, targeted wakeup |

Layout: `loopd/` (Schema v3 `storage/`, 7 `primitives/`, UDS `server/`) · `cmd/loopctl/` & `cmd/loop-runner/` (Go) · `tests/dst/` · `scripts/`.

## Scoreboard

<!-- SCOREBOARD:START -->
> Verified live (`2026-12-26`, Linux x64, 4 vCPU AMD EPYC 7K62, Node `v24.23.0`, Go `1.26.6`) via `node --no-warnings scripts/bench_loopd.mjs --markdown --ci-gate` (`PASS`, exit `0`). Legacy comparison rows use the frozen pre-purge `loopx@09706894` baseline on the same host.

### CLI Cold-Start & Warm UDS Latency (25 cold runs/cmd; 1,000 sequential warm UDS RPCs)

| Surface / Command | Runs | P50 | P95 | P99 | P95 Speedup vs `loopx@09706894` |
| --- | ---: | ---: | ---: | ---: | --- |
| Frozen `loopx@09706894` `--help` / `doctor --format json` | 25 | `77.49 / 243.53 ms` | `84.86 / 259.97 ms` | `95.71 / 264.95 ms` | `1.0x` (help baseline) |
| Frozen `loopx@09706894` `todo add` (stateful) | 25 | `331.04 ms` | `353.13 ms` | `355.33 ms` | `1.0x` (stateful baseline) |
| Go `loopctl health` (UDS) | 25 | `2.81 ms` | `3.73 ms` | `4.32 ms` | **`22.7x`** vs `--help` |
| Go `loopctl task add` / `goal create` (UDS) | 25 | `5.22 / 5.28 ms` | `6.15 / 6.05 ms` | `7.25 / 6.42 ms` | **`57.4x`** vs `todo add` |
| Go `loopctl lease acquire` (UDS) | 25 | `5.12 ms` | `5.61 ms` | `5.64 ms` | **`62.9x`** vs `todo add` |
| **Go `loopctl` (All UDS Commands)** | **100** | **`5.09 ms`** | **`5.86 ms`** | **`6.42 ms`** | **`60.2x`** (CI gate `< 15 ms`) |
| **Warm Persistent UDS (1,000 mixed)** | **1,000** | **`2.29 ms`** | **`2.53 ms`** | **`4.53 ms`** | **`139.5x`** (`goal.get` P95 `0.30 ms` = **`1,181.0x`**) |

### Multi-Agent Concurrent Write Contention (20 ops/agent; Frozen `loopx@09706894` `O_EXCL` vs `loopd` WAL)

| Agents (Ops) | Frozen `loopx@09706894` `O_EXCL` (P95) | `loopd` WAL Group Commit (P50 / P95) | Avg / Max Batch | `SQLITE_BUSY` | Speedup |
| --- | ---: | ---: | ---: | ---: | ---: |
| 16 (`320/320`) | `72.5 ops/s` (`819.06 ms`) | **`5,375.3 ops/s`** (`2.73 / 4.55 ms`) | `14.6 / 16` | **`0`** | **`74.1x`** |
| 32 (`640/640`) | `69.2 ops/s` (`1,876.53 ms`) | **`7,416.0 ops/s`** (`4.24 / 6.11 ms`) | `27.9 / 32` | **`0`** | **`107.2x`** |
| 64 (`1,280/1,280`) | `71.0 ops/s` (`4,420.40 ms`) | **`8,268.9 ops/s`** (`4.82 / 27.27 ms`) | `42.7 / 64` | **`0`** | **`116.5x`** |

### Footprint & Verification Gates (`54156d7` -> `v0.3` `loopd`)

| Metric / Gate | Verified Result |
| --- | --- |
| Tracked files / core / repo | `2,418 -> 101` files (`-95.8%`) · `6,400` core LOC · `<= 26,584` non-eval LOC (`<= 1.15 MiB`) |
| Runtime & CI stack | Pure Node 24 + Go (`0` runtime deps, `4` blocking CI jobs + DCO, zero `pytest`) |
| Build, Unit, DST & Chaos | `tsc` `0` errors · `65/65` unit + Go `-race` + `19/19` DST + `5/5` long-horizon chaos |
| Hard Ratchet (`ratchet_check.py`) | **PASS** — `v0.3`: `6,400` core (`8k` cap), `26,584` LOC (`32k` cap), `1.15 MiB` (`1.5 MiB` cap), `0` banned paths/locks |
<!-- SCOREBOARD:END -->

## Documentation and License

[PROTOCOL.md](PROTOCOL.md) · [ROADMAP.md](ROADMAP.md) · [AGENTS.md](AGENTS.md) · [CONTRIBUTING.md](CONTRIBUTING.md) · [LICENSE](LICENSE) (Apache-2.0)
