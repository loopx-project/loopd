## Summary

<!-- Describe the problem, observable before -> after behavior, and link any related issue. -->

- Problem / motivation:
- Observable before -> after:
- Related issue (use `Closes #...` only when fully resolved):

## Area

- [ ] `loopd/` daemon (WAL storage actor, 8 primitives + `system`, NDJSON/UDS server)
- [ ] `cmd/loopctl/` & `cmd/loop-runner/` static Go CLI / multi-worker supervisor
- [ ] `tests/dst/` deterministic simulation, `SIGKILL`, or CLI invariant tests
- [ ] `scripts/` (`bench_loopd.mjs`, `ratchet_check.py`) or `.github/` CI
- [ ] Documentation (`README.md`, `PROTOCOL.md`, `ROADMAP.md`, `AGENTS.md`, `CONTRIBUTING.md`)

## Verification

<!-- Public-safe summaries only: no raw logs, credentials, local paths, or private state. -->

| Gate | Command | Result |
| --- | --- | --- |
| Build & unit tests | `make build test` | |
| DST & invariants | `make dst` | |
| Latency & WAL gate | `make bench` (`P95 < 15 ms`, `0 SQLITE_BUSY`) | |
| Anti-entropy ratchet | `python3 scripts/ratchet_check.py` | |

- Notes / `DST_SEED` (if applicable):

## Boundary & Policy Checklist

- [ ] No credentials, local absolute paths, raw logs, `.local/`, `.loopd/`, `*.sock`, or `*.sqlite*` files are included.
- [ ] No binaries (`bin/`, `loopd/dist/`), `.svg` outside `assets/` (`<= 3` pure-vector SVGs), or forbidden legacy dirs/files (`loopx/`, `docs/`, `packages/`, `man/`, `pyproject.toml`, etc.) were added.
- [ ] Zero `O_EXCL`, `flock`, `.ts-effect.lock`, or `.localeCompare()` introduced in `loopd/src/` or eval suites.
- [ ] No `.github/ratchet.json` ceiling was raised or forbidden entry removed (`v0.5` hard caps `<= 12k` core / `<= 2.2 MiB` hold).
- [ ] Every commit includes a DCO `Signed-off-by` trailer (`git commit -s`).
