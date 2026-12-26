# loopd Roadmap

This document records the execution plan and anti-entropy boundaries for `loopd`, a single-runtime Node.js 24 + Go control-plane daemon governed by `.github/ratchet.json` (`v0.3`: `<= 6,400` core LOC / `HARD_KERNEL_CAP_LOC = 8,000`, `<= 26,584` non-eval LOC / `32,000` hard cap, `<= 1.15 MiB` / `HARD_TOTAL_CAP_BYTES = 1.5 MiB`).

## Execution Milestones

- **Phase 1 — Hard Boundaries & Ratchet CI**: Purged explicit non-goals (GUI/Workbench, installers, skills, unexecuted `.lean` theater), replaced sprawling docs with Unix manuals (`README.md`, `PROTOCOL.md`, `ROADMAP.md`, `AGENTS.md`, `CONTRIBUTING.md`), and installed stdlib-only `scripts/ratchet_check.py` + `.github/ratchet.json`.
- **Phase 2 — Daemon, Primitives & Go CLI**: Pre-compiled Node 24 ESM `loopd` (`loopd/dist/`) over NDJSON/UDS (`0600`, graceful `SIGTERM`/`SIGINT`), 7 orthogonal kernel primitives (`goal`, `task`, `lease`, `turn`, `budget`, `verify`, `board`) + `system` (`41` RPCs, Schema v3), and static zero-dep Go `loopctl` + `loop-runner`.
- **Phase 3 — Single-Writer WAL Group Commit**: Replaced `O_EXCL` 25 ms-poll lockfiles with an in-process single-writer actor (`WAL`, `synchronous = NORMAL`, per-op `SAVEPOINT`), dedicated `query_only = ON` read pool, and CI bans on file locks and `.localeCompare()` in `loopd/src/`.
- **Phase 4 — DST, Chaos, Perf & Legacy Purge**: Consolidated seeded `tests/dst/` (`INV-4`/`INV-5`/`INV-9`, live `SIGKILL`, `loopctl`, `board.*`), 0-token `tests/long_horizon/` chaos, `bench_loopd.mjs --ci-gate` (`P95 < 15 ms`, `0 SQLITE_BUSY`), quiet ABBA (`scripts/perf/`), and permanently banned legacy `loopx/` + Python/`pytest`.

## Permanent Budget and Ceilings (`v0.3`)

| Surface | Ceiling (`v0.3` / Hard Cap) | Enforcement |
| --- | --- | --- |
| `loopd/src/` | `<= 6,400` LOC (`HARD_KERNEL_CAP_LOC = 8,000`) | `max_loopd_core_loc` ratchet |
| `README.md` | `<= 8,500 B` authored / `<= 10 KB` (`<= 200` lines) | `max_readme_bytes`, `max_readme_lines` |
| `AGENTS.md`, `CONTRIBUTING.md` | `< 4 KB` each | Review discipline |
| Legacy `loopx/`, `docs/`, `packages/`, `man/`, Python packaging | `0` files (permanently banned) | `forbidden_dirs` & `forbidden_files` |
| Total tracked repo bytes (non-eval) | **`<= 1,207,638` B (`1.15 MiB`; `HARD_TOTAL_CAP_BYTES = 1.5 MiB`)** | `max_total_bytes` ratchet |
| Total repository LOC (non-eval) | **`<= 26,584` LOC (`HARD_TOTAL_CAP_LOC = 32,000`)** | `max_total_loc` ratchet |

## Four Non-Negotiable Engineering Laws

1. **Single Authoritative Runtime & Anti-Entropy** — Never reintroduce a dual-language bridge or legacy directory. Ratchet ceilings in `.github/ratchet.json` never increase within a milestone and stay under hard caps.
2. **Zero File Locks & Locale-Invariant Digests** — Writes serialize via SQLite WAL single-writer group commit (`O_EXCL`, `flock`, `.ts-effect.lock` banned in `loopd/src/`). CAS digests use UTF-16 code-unit sort + SHA-256 (`.localeCompare()` banned).
3. **Live Verification Over Formal Theater** — Every bug fix starts with a reproducible failing trace in `tests/dst/` against the real SQLite WAL engine, live `loopd` UDS daemon, or compiled `loopctl` binary.
4. **Blocking CI & Zero Bypass** — Every PR merges strictly via green blocking CI (`ci.yml` + `dco.yml`). `wait_for_ci=false`, `--admin` bypasses, and `runtime-main-*` / `desktop-main-*` tags are forbidden.
