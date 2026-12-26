# loopd

`loopd` is a pure Node.js 24 + Go control-plane daemon and static Unix Domain Socket CLI (`loopctl`) for long-horizon agent workloads. Modeled after focused Unix daemons (`containerd`, `etcd`, `tailscaled`), the repository fits in `~60` files, `~15k` LOC, and **`< 1 MiB`** with zero Python runtime, zero external runtime dependencies, six kernel primitives, and a single-writer SQLite WAL group-commit engine.

## Scope and Explicit Non-Goals

In scope:
- Pre-compiled Node.js 24 daemon (`loopd/src/` -> `loopd/dist/`) with zero runtime npm deps, plus static Go CLI (`cmd/loopctl/`) over NDJSON/UDS (`0600`).
- Six orthogonal kernel primitives (`goal`, `task`, `lease`, `turn`, `budget`, `verify`) plus `system` RPCs; see [PROTOCOL.md](PROTOCOL.md).
- Single-writer SQLite WAL group commit (`node:sqlite`, zero `O_EXCL`/`flock` lockfiles) and a dedicated `query_only` read pool.
- Deterministic simulation testing (`tests/dst/`): live `SIGKILL` crashes, virtual-clock leases, multi-locale CAS, budget/DAG invariants, and black-box `loopctl` contracts.

Explicit non-goals:
- No GUI, web dashboard, Workbench, desktop app, OS/slash-command installers, self-updaters, or telemetry pings.
- No chat bots, Lark/Feishu/Slack integrations, model provider wrappers, Python/`pytest` harnesses, dual-runtime bridges, or unexecuted formal-proof theater.

## Architecture

```text
+-----------------------+       NDJSON / UDS        +--------------------------------------------+
| loopctl (static Go)   | <-----------------------> | loopd (pre-compiled Node 24 daemon)        |
| zero external deps    |   $LOOPD_SOCKET (0600)    |  - 6 primitives + system RPCs (31 total)   |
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
| `system` | `health`, `stats`, `shutdown` | Liveness, WAL/RPC histograms, graceful flush and socket unlink |
| `goal` | `create`, `get`, `list`, `transition` | Optimistic-CAS goal lifecycle state machine |
| `task` | `add`, `get`, `list`, `claim`, `complete`, `fail`, `supersede` | Acyclic task DAG (`CYCLE_DETECTED`), dependency readiness, leased mutation |
| `lease` | `acquire`, `renew`, `release`, `sweep_expired` | Mutual exclusion with strictly monotonic `fencing_token` and TTL reaping |
| `turn` | `begin`, `record_event`, `settle`, `recover`, `ledger` | Idempotent `effect_id` settlement and append-only SHA-256 event ledger |
| `budget` | `configure`, `admit`, `spend`, `void`, `status` | Atomic bounded spend, `effect_id` CAS, symmetric `effect_ref`, single refund |
| `verify` | `register_gate`, `record_result`, `evaluate` | Fail-closed required verification gate evaluation |

Layout (`~60` files, `~15k` LOC, `< 1 MiB`): `loopd/` (`4,561` LOC: `storage/`, `primitives/`, `server/`) · `cmd/loopctl/` (`2,565` LOC static Go CLI) · `tests/dst/` (`SIGKILL`, fencing, CAS, DAG/budget & CLI suites) · `scripts/` (`bench_loopd.mjs`, `ratchet_check.py`).

## Scoreboard

<!-- SCOREBOARD:START -->
> Verified live (`2026-12-26`, Linux x64, 4 vCPU AMD EPYC 7K62, Node `v24.23.0`, Go `1.26.6`) via `node --no-warnings scripts/bench_loopd.mjs --markdown --ci-gate` (`PASS`, exit `0`). Legacy comparison rows use the frozen pre-purge `loopx@09706894` baseline on the same host.

### CLI Cold-Start & Warm UDS Latency (25 cold runs/cmd; 1,000 sequential warm UDS RPCs)

| Surface / Command | Runs | P50 | P95 | P99 | P95 Speedup vs `loopx@09706894` |
| --- | ---: | ---: | ---: | ---: | --- |
| Frozen `loopx@09706894` `--help` / `doctor --format json` | 25 | `77.49 / 243.53 ms` | `84.86 / 259.97 ms` | `95.71 / 264.95 ms` | `1.0x` (help baseline) |
| Frozen `loopx@09706894` `todo add` (stateful) | 25 | `331.04 ms` | `353.13 ms` | `355.33 ms` | `1.0x` (stateful baseline) |
| Go `loopctl health` (UDS) | 25 | `2.73 ms` | `3.62 ms` | `4.15 ms` | **`23.4x`** vs `--help` |
| Go `loopctl task add` / `goal create` (UDS) | 25 | `5.42 / 5.43 ms` | `5.76 / 5.76 ms` | `5.84 / 5.76 ms` | **`61.3x`** vs `todo add` |
| Go `loopctl lease acquire` (UDS) | 25 | `5.33 ms` | `6.34 ms` | `6.87 ms` | **`55.7x`** vs `todo add` |
| **Go `loopctl` (All UDS Commands)** | **100** | **`5.30 ms`** | **`5.76 ms`** | **`6.34 ms`** | **`61.3x`** (CI gate `< 15 ms`) |
| **Warm Persistent UDS (1,000 mixed)** | **1,000** | **`2.35 ms`** | **`2.67 ms`** | **`3.64 ms`** | **`132.3x`** (`goal.get` P95 `0.31 ms` = **`1,128.2x`**) |

### Multi-Agent Concurrent Write Contention (20 ops/agent; Frozen `loopx@09706894` `O_EXCL` vs `loopd` WAL)

| Agents (Ops) | Frozen `loopx@09706894` `O_EXCL` (P95) | `loopd` WAL Group Commit (P50 / P95) | Avg / Max Batch | `SQLITE_BUSY` | Speedup |
| --- | ---: | ---: | ---: | ---: | ---: |
| 16 (`320/320`) | `72.5 ops/s` (`819.06 ms`) | **`3,576.7 ops/s`** (`4.81 / 5.92 ms`) | `14.6 / 16` | **`0`** | **`49.3x`** |
| 32 (`640/640`) | `69.2 ops/s` (`1,876.53 ms`) | **`5,041.7 ops/s`** (`6.38 / 9.49 ms`) | `26.8 / 32` | **`0`** | **`72.9x`** |
| 64 (`1,280/1,280`) | `71.0 ops/s` (`4,420.40 ms`) | **`5,641.0 ops/s`** (`9.06 / 17.56 ms`) | `42.7 / 64` | **`0`** | **`79.5x`** |

### Footprint & Verification Gates (`47e733b` -> Pure `loopd`)

| Metric / Gate | Verified Result |
| --- | --- |
| Tracked files / LOC / repo bytes | `2,572 -> ~60` files · `869,968 -> ~15k` LOC (`-98%+`) · `36.6 MiB -> < 1 MiB` |
| Runtime & CI stack | Pure Node 24 + Go (`0` runtime deps, `4` blocking CI jobs, zero `setup-python` / `pytest`) |
| Build, Unit & DST (`tests/dst/`) | `tsc` `0` errors · Node 24 + Go `-race` · live `SIGKILL`, 16-agent leases, CAS, budget/DAG & CLI |
| Hard Ratchet (`scripts/ratchet_check.py`) | **PASS (exit `0`)** — `<= 25k` LOC, `< 1 MiB`, `0` banned legacy dirs/files/binaries/SVGs/locks/`localeCompare` |
<!-- SCOREBOARD:END -->

## Documentation and License

[PROTOCOL.md](PROTOCOL.md) · [ROADMAP.md](ROADMAP.md) · [AGENTS.md](AGENTS.md) · [CONTRIBUTING.md](CONTRIBUTING.md) · [LICENSE](LICENSE) (Apache-2.0)
