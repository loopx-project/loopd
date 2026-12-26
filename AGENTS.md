# Agent Instructions

`CLAUDE.md` imports this file (`@AGENTS.md`). Keep this document compact (`< 4 KB`).

## Repository Map

- `loopd/` — Authoritative Node.js 24 TypeScript control-plane daemon (`storage/`, `primitives/`, `server/`), compiled to gitignored `loopd/dist/`.
- `cmd/loopctl/` — Static zero-dependency Go UDS CLI, compiled to gitignored `bin/loopctl`.
- `tests/dst/` — Deterministic simulation and `SIGKILL` fault-injection tests against the real engine.
- `tests/property_core/` — Property-based invariant suites (TS + Python).
- `loopx/` — Legacy control plane under net-negative retirement; do not add features or parallel bridges here.
- Entry specs: [README.md](README.md), [PROTOCOL.md](PROTOCOL.md), [ROADMAP.md](ROADMAP.md), [CONTRIBUTING.md](CONTRIBUTING.md).

## Blocking CI and Merge Rules (No Bypass)

- Every PR MUST wait for and pass all blocking checks in `.github/workflows/ci.yml` (`ratchet-gate`, `loopd-build-and-test`, `loopctl-go`, `core-property-tests`, `latency-gate`) and `.github/workflows/dco.yml` (`Sign-off`).
- **`wait_for_ci=false` is forbidden.** Never treat local checks as a substitute for green CI.
- **`--admin` self-merge and branch-protection bypasses are forbidden.**
- **`runtime-main-*` and `desktop-main-*` tags are forbidden.** Tag hygiene is mechanically enforced by `scripts/ratchet_check.py`.

## Engineering Invariants

1. **DST/PBT-first bug fixes, zero formal theater**: Never commit unexecuted standalone proofs (e.g., `.lean` files). Every bug fix or state-machine change starts with a deterministic failing trace in `tests/dst/` or `tests/property_core/` exercising the real SQLite WAL engine or live `loopd` UDS daemon.
2. **Net-negative legacy deletion**: Any PR touching `loopx/` must delete more lines than it adds, retire superseded twins/wrappers in the same commit, and ratchet ceilings downward in `.github/ratchet.json`. Never raise a ratchet ceiling or add a dual-language bridge.
3. **Storage, wire, and dependency hygiene**:
   - Zero `O_EXCL`, `flock`, `.ts-effect.lock`, or `.localeCompare()` inside `loopd/src/`.
   - Zero external runtime dependencies in `loopd/` and `cmd/loopctl/`.
   - Zero committed binaries (`bin/`, `loopd/dist/`) and zero `.svg` files.
   - Respect explicit non-goals: no GUI/Workbench, installers, chat bots, or multi-language wrappers.

## Git, DCO, and Public/Private Hygiene

- Work in a clean `git worktree`; stage explicit pathspecs only (never `git add .`).
- Sign off every commit with `git commit -s` (`Signed-off-by:` required by DCO).
- Never commit credentials, local absolute paths, raw logs, `.local/`, `.loopd/`, `.loopx/`, `*.sock`, or `*.sqlite*`.

## Pre-Push Local Checks

```bash
npx tsc -p loopd/tsconfig.json
node --experimental-strip-types --test loopd/test/*.test.ts
node --experimental-strip-types --test tests/dst/*.test.ts
(cd cmd/loopctl && go vet ./... && go test -race ./...)
npx tsc -p tsconfig.control-plane.json --noEmit
python3 scripts/ratchet_check.py
git diff --check
```
