# Agent Instructions

`CLAUDE.md` imports this file (`@AGENTS.md`). Keep this document compact (`< 4 KB`).

## Repository Map

- `loopd/` — Authoritative Node.js 24 TypeScript control-plane daemon (`storage/`, `primitives/`, `server/`), compiled to gitignored `loopd/dist/`.
- `cmd/loopctl/` — Static zero-dependency Go UDS CLI, compiled to gitignored `bin/loopctl`.
- `tests/dst/` — Deterministic simulation, live `SIGKILL` crash-injection, invariant, and black-box `loopctl` CLI tests against the real engine.
- `scripts/` — `bench_loopd.mjs` (UDS latency/WAL contention benchmark & `--ci-gate`) and `ratchet_check.py` (stdlib-only anti-entropy ratchet).
- Entry specs: [README.md](README.md), [PROTOCOL.md](PROTOCOL.md), [ROADMAP.md](ROADMAP.md), [CONTRIBUTING.md](CONTRIBUTING.md).

## Blocking CI and Merge Rules (No Bypass)

- Every PR MUST wait for and pass all 4 blocking jobs in `.github/workflows/ci.yml` (`ratchet-gate`, `loopd-build-and-dst`, `loopctl-go`, `latency-gate`) and `.github/workflows/dco.yml` (`Sign-off`).
- **`wait_for_ci=false` is forbidden.** Never treat local checks as a substitute for green CI.
- **`--admin` self-merge and branch-protection bypasses are forbidden.**
- **`runtime-main-*` and `desktop-main-*` tags are forbidden.** Tag hygiene is mechanically enforced by `scripts/ratchet_check.py`.

## Engineering Invariants

1. **DST-first bug fixes, zero formal theater**: Never commit unexecuted standalone proofs (e.g., `.lean` files). Every bug fix or state-machine change starts with a deterministic failing trace in `tests/dst/` exercising the real SQLite WAL engine, live `loopd` UDS daemon, or compiled `loopctl` binary.
2. **Hard anti-entropy ratchet and zero legacy resurgence**: `loopx/`, `packages/`, `docs/`, `man/`, `tests/control_plane/`, `tests/control_plane_ts/`, `tests/property_core/`, `pyproject.toml`, `setup.py`, `MANIFEST.in`, `tsconfig.control-plane.json`, and `sonar-project.properties` are permanently forbidden in `.github/ratchet.json`. Never raise any `v0.3` ceiling (`max_loopd_core_loc <= 6,400` / `HARD_KERNEL_CAP_LOC = 8,000`, `max_total_loc <= 26,584`, `max_total_bytes <= 1,207,638 B` / `HARD_TOTAL_CAP_BYTES = 1.5 MiB`, `max_readme_*`) or add a dual-language bridge.
3. **Storage, wire, and dependency hygiene**:
   - Zero `O_EXCL`, `flock`, `.ts-effect.lock`, or `.localeCompare()` inside `loopd/src/`.
   - Zero external runtime dependencies in `loopd/` and `cmd/loopctl/` (only `typescript` and `@types/node` devDeps in `package.json`).
   - Zero committed binaries (`bin/`, `loopd/dist/`) and zero `.svg` files.
   - Respect explicit non-goals: no GUI/Workbench, installers, chat bots, Python runtime harnesses, or multi-language wrappers.

## Git, DCO, and Public/Private Hygiene

- Work in a clean `git worktree`; stage explicit pathspecs only (never `git add .`).
- Sign off every commit with `git commit -s` (`Signed-off-by:` required by DCO).
- Never commit credentials, local absolute paths, raw logs, `.local/`, `.loopd/`, `*.sock`, or `*.sqlite*`.

## Pre-Push Local Checks

```bash
npm ci && make build test dst bench ratchet
git diff --check
```
