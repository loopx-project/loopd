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

Prerequisites: Node.js `>= 24.21.0` and Go `>= 1.22` (system `python3` stdlib only for `scripts/ratchet_check.py`).

```bash
make build-loopd build-loopctl
node loopd/dist/server/daemon.js --socket /tmp/loopd.sock --db /tmp/loopd.sqlite &
LOOPD_SOCKET=/tmp/loopd.sock ./bin/loopctl health
LOOPD_SOCKET=/tmp/loopd.sock ./bin/loopctl goal create --title "harden-wal-engine"
LOOPD_SOCKET=/tmp/loopd.sock ./bin/loopctl task add --goal <goal_id> --title "run-dst-crash-suite"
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
| Go `loopctl health` (UDS) | 25 | `2.88 ms` | `3.34 ms` | `4.81 ms` | **`25.4x`** vs `--help` |
| Go `loopctl task add` / `goal create` (UDS) | 25 | `5.06 / 5.12 ms` | `5.48 / 5.67 ms` | `5.92 / 5.90 ms` | **`64.5x`** vs `todo add` |
| Go `loopctl lease acquire` (UDS) | 25 | `4.99 ms` | `5.53 ms` | `5.86 ms` | **`63.9x`** vs `todo add` |
| **Go `loopctl` (All UDS Commands)** | **100** | **`4.97 ms`** | **`5.55 ms`** | **`5.90 ms`** | **`63.6x`** (CI gate `< 15 ms`) |
| **Warm Persistent UDS (1,000 mixed)** | **1,000** | **`2.33 ms`** | **`2.62 ms`** | **`3.85 ms`** | **`135.0x`** (`goal.get` P95 `0.26 ms` = **`1,347.8x`**) |

### Multi-Agent Concurrent Write Contention (20 ops/agent; Frozen `loopx@09706894` `O_EXCL` vs `loopd` WAL)

| Agents (Ops) | Frozen `loopx@09706894` `O_EXCL` (P95) | `loopd` WAL Group Commit (P50 / P95) | Avg / Max Batch | `SQLITE_BUSY` | Speedup |
| --- | ---: | ---: | ---: | ---: | ---: |
| 16 (`320/320`) | `72.5 ops/s` (`819.06 ms`) | **`3,837.8 ops/s`** (`4.30 / 6.12 ms`) | `14.6 / 16` | **`0`** | **`52.9x`** |
| 32 (`640/640`) | `69.2 ops/s` (`1,876.53 ms`) | **`5,094.9 ops/s`** (`6.33 / 9.44 ms`) | `27.9 / 32` | **`0`** | **`73.6x`** |
| 64 (`1,280/1,280`) | `71.0 ops/s` (`4,420.40 ms`) | **`7,254.5 ops/s`** (`8.64 / 13.68 ms`) | `53.4 / 64` | **`0`** | **`102.2x`** |

### Footprint & Verification Gates (`54156d7` -> Pure `loopd`)

| Metric / Gate | Verified Result |
| --- | --- |
| Tracked files / LOC / repo bytes | `2,418 -> 73` files (`-97.0%`) · `842,379 -> 15,583` LOC (`-98.2%`) · `36.61 MiB -> 0.60 MiB` (`-98.4%`) |
| Runtime & CI stack | Pure Node 24 + Go (`0` runtime deps, `4` blocking CI jobs, zero `setup-python` / `pytest`) |
| Build, Unit & DST (`tests/dst/`) | `tsc` `0` errors · `30/30` unit + Go `-race` + `9/9` DST (`SIGKILL`, 16-agent leases, CAS, budget/DAG, CLI) |
| Hard Ratchet (`scripts/ratchet_check.py`) | **PASS (exit `0`)** — `<= 25k` LOC, `< 1 MiB`, `0` banned legacy dirs/files/binaries/SVGs/locks/`localeCompare` |
<!-- SCOREBOARD:END -->

## Documentation and License

[PROTOCOL.md](PROTOCOL.md) · [ROADMAP.md](ROADMAP.md) · [AGENTS.md](AGENTS.md) · [CONTRIBUTING.md](CONTRIBUTING.md) · [LICENSE](LICENSE) (Apache-2.0)
