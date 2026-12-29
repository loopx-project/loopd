# loopd Roadmap

**English** · [简体中文](ROADMAP.zh-CN.md)

`loopd` is a single-runtime **Agent Delivery & Recovery Kernel** (Node.js `>= 24.19.0` + Go `>= 1.24.0`, `AF_UNIX 0600`, single-writer SQLite WAL, zero runtime dependencies) governed by `.github/ratchet.json`.

**Contracted Thesis**: Strong models can organize their own exploration, task splits, and scratch notes. They cannot self-grant authority, unilaterally alter external Git reality, or certify that their combined changes form a valid deliverable. `loopd` freezes public protocol expansion at **9 namespaces / 45 RPCs** (`board.*` optional and frozen) and invests strictly in trustworthy authority, crash recovery, and integrated delivery verification.

---

## Shipped Baseline (`v0.1`–`v0.5.1`)

| Release | Delivered Capabilities | Verified Baseline |
| --- | --- | --- |
| **`v0.1`** | Hard scope boundaries, Unix-manual docs, stdlib-only `scripts/ratchet_check.py` + `.github/ratchet.json` | Purged legacy GUI/Workbench/installers/skills/`.lean` theater |
| **`v0.2`** | Pre-compiled Node 24 daemon (`loopd/dist/`), static Go `loopctl`/`loop-runner`, single-writer SQLite WAL group commit (`64-op / 2 ms`, per-op `SAVEPOINT`), `4x query_only` read pool | `4.94 ms` CLI P95 (`71.5x`), `0.32 ms` warm `goal.get`, `12,291 ops/s` @ 64 agents (`0 SQLITE_BUSY`) |
| **`v0.3`** | Optional `board.*` bus (`if_channel_seq`, `body_cut`, `Park Blocked`, `@mention` watch, `│ ` gutter), seeded DST (`tests/dst/`), 0-token chaos (`tests/long_horizon/`), legacy `loopx/` + Python purge | Zero `O_EXCL`/`flock`/`.localeCompare()` in `loopd/src/`, quiet ABBA harness (`scripts/perf/`) |
| **`v0.4`** | Built-in `--sweep-interval-ms` lease reaper, multi-worker `loop-runner --workers N`, `artifact://sha256` bundles, `SELF_REVIEW_FORBIDDEN`, `auth.{status,lease,revoke}`, 6-signal `RunawayGuard`, `scripts/experiment_ratchet.mjs` | `7,250` core LOC baseline, `0` runtime deps, 5 required CI checks + DCO |
| **`v0.5`** *(PR #12)* | **Agent Delivery & Recovery Kernel** (Schema v5 / `PRAGMA user_version = 5`, still 9 namespaces / 45 RPCs): `--auth-mode enforce` + `--admin-token` + principal binding + `UNAUTHENTICATED`/`PERMISSION_DENIED`/`GATE_FAILED` (`SELF_REVIEW_FORBIDDEN`/`AUTHOR_UNKNOWN`); opt-in **Candidate Delivery Barrier** (`CandidateManifest`, `spec.delivery` task/integration gates, atomic `goal.transition` proving `V(B+A)=1 & V(B+C)=1` never satisfies `V(B+A+C)`); all 5 kernel P1 fixes + `allowHalfOpen` + `--sync normal\|full` + `rowid DESC` latest verify; fail-closed Go runner (P0 worktree retention, private `refs/loopd/recovery/<K>`, end-to-end SHA-256 + strict JSON verdict, Go `1.24.0`); commit-only fail-closed ratchet + forbidden-set monotonicity + 4 oracle/negative-control DST suites | `8,282 / 8,750` core LOC (`<= 12k` hard cap), `84` kernel unit tests, `58` DSTs, `5` long-horizon, `45` ratchet self-tests, `14` bench neg controls, 3-block ABBA, trailer DCO |
| **`v0.5.1`** *(PR #13)* | **Runner P1 Fixes Driven by Live Testing** (`cmd/loop-runner/**` only; zero kernel/schema/ratchet changes): (1) streaming Codex NDJSON & strict Claude JSON reviewer verdict extraction feeding unchanged `ParseReviewVerdict` (still requiring exit `0`); (2) Linux `PR_SET_CHILD_SUBREAPER` process-group watchdog with single-owner `SIGTERM`, immediate parent-death `SIGKILL -pgid`, and `/proc` adopted-child reaping (honest OS/escaped-PG boundary); (3) real token consumption accounting (`U = ceil(T/1000)`, descriptor-anchored `0600` `LOOPD_USAGE_FILE` outside worktree, `meter=reserve_fallback` + reason, full overrun spend with zero silent clipping + `unreconciled_exposure`/`outcome_unknown` on kernel refusal) | `<= 1,950,000 B` unchanged ratchet PASS, Go `-race` Linux + `CGO_ENABLED=0` Linux/Darwin + `84` unit / `58` DST PASS, runner-specific `v0.5.1` live re-verification PASS (distinct from Week 4 `n=1` A/B pilot **CONDITIONAL PASS**; 18–72h multi-sample autonomy and hardened A+ superiority proof remain open for `v0.6`) |

---

## `v0.6` — Multi-Sample 18–72h A/B vs. Hardened A+, Private Verifier Handoff & Bounded Delta Recovery

**Theme**: Run multi-sample 18–72h real multi-harness A/B validation against a **hardened A+ control baseline** (not only a DIY control) before expanding any protocol surface.

- **Multi-sample 18–72h controlled A/B validation** *(primary go/no-go gate)*:
  - Run heterogeneous harnesses (e.g., Codex + Claude Code) across multiple multi-branch repos with moving baselines, real process kills, verifier timeouts, and lost ACKs, comparing **Arm A+ (hardened Git worktrees + protected branch + CI + SQL/scripts with immutable refs and auth)** vs. **Arm B (`loopd`)**.
  - Required thresholds: `0` lost artifacts, `0` stale-lease publications, `0` wrong-subject approvals, `0` unexplained budget/token drift, plus statistically credible reduction in manual recovery interventions and total delivery cost (`C_delivery`) without claiming unmeasured raw token savings.
- **Minimal external Private Verifier handoff contract**:
  - Formalize external handoff over existing `verify.*` RPCs (immutable candidate ref, rule/verifier version, request ID, deadline, explicit distinction between test failure vs. verifier unavailable/timeout/unknown) without embedding domain test runners inside `loopd`.
- **Bounded incremental recovery projection (`context.project`)**:
  - Deterministic, byte-bounded delta projection (`since_seq`, `budget_bytes`, truncation cursor) covering active goal, ready tasks, blockers, budget, pending gates, and latest candidate refs.
- **OS-level local credential boundary & deferred P2 ergonomics**:
  - Linux `SO_PEERCRED` peer check + FD-based token handoff (never argv/env); deferred P2 ergonomics from `v0.5` live runs (early `sun_path > 107` validation, configurable `--sweep-backoff-ms`, bounded invalid-verdict retry policy, successor-goal workflow ergonomics — explicitly rejecting in-place `goal.rebase`).

*Exit criteria*: Multi-sample 18–72h A/B passes zero-data-loss and zero-false-approval redlines against hardened A+; `loopd/src/ <= 9,500` LOC; `board.*` remains frozen.

---

## `v0.7+` — Conditional Scale & Streaming *(Gated on `v0.6` A/B Evidence)*

- **`history-300` linear scaling stress**: Verify bounded memory and linear read/watch latency over 300+ historical turns/events before enabling larger pools.
- **Optional zero-polling streaming & CAS mirror**: Consider `SSE` (`Last-Event-ID`) and pluggable remote CAS mirrors for `artifact://sha256/<D>` only after single-host multi-repo delivery reliability is proven.

### Explicitly Deferred Until Proven Necessary by Multi-Sample 18–72h A/B Runs

- **Meta Model (3B–9B) & Bellman auto-pruning**: Frozen until trustworthy delivery ground-truth labels and counterfactual traces exist; local difficulty estimates must not prematurely prune hard routes.
- **Board social/attention features (`FOCUS_LIMIT`, `channelUnmuteWindow`, `to_answer_list`)**: Deferred/out-of-kernel; exploration coordination belongs to general tools, not the delivery ledger.
- **Remote worker federation / distributed consensus / multi-region HA**: Single-host cross-system correctness (`SQLite + Git + Verifier`) must hold first.
- **Go/Rust daemon rewrite**: Deferred until `PROTOCOL.md` v1 stabilizes and real demand justifies maintaining a second daemon implementation.

---

## `v1.0` — Wire Protocol Freeze & Black-Box Conformance

- Freeze `PROTOCOL.md` v1 NDJSON wire schemas, error taxonomy, and idempotent `effect_id` / `request_digest` rules under formal compatibility guarantees.
- Maintain an automated cross-version SQLite migration matrix (`v1 -> vN`) with mid-migration rollback tests and a runtime-agnostic black-box `loopd-conformance` test suite.

---

## Permanent Budgets, Engineering Laws & Explicit Non-Goals

### Ratchet Ceilings (`v0.5` Active / Hard Caps)

| Surface | Active Ceiling / Hard Cap | Enforcement |
| --- | --- | --- |
| `loopd/src/` kernel | `<= 8,750` LOC (`HARD_KERNEL_CAP_LOC = 12,000`) | `max_loopd_core_loc` |
| `README.md` / `README.zh-CN.md` | `<= 10,240 B` / `<= 12,288 B` (`<= 200` lines each, non-increasing) | `max_readme_*`, `max_readme_zh_*` |
| `ROADMAP.md` / `ROADMAP.zh-CN.md` | `<= 16,384 B` / `<= 18,432 B` (`<= 260` lines each, non-increasing) | `max_roadmap_*`, `max_roadmap_zh_*` |
| `AGENTS.md`, `CONTRIBUTING.md` | `< 4 KB` each | Review discipline |
| Vector diagrams (`assets/*.svg`) | `<= 3` files, `<= 32 KiB` each (pure vector; banned elsewhere) | `allowed_svg_prefix`, `max_svg_*` |
| Legacy `loopx/`, `docs/`, `packages/`, `man/`, Python packaging | `0` files (monotonic forbidden sets; removals CI-rejected) | `forbidden_dirs`, `forbidden_files` |
| Total non-eval tracked repo (incl. `tests/dst/`) | `<= 42,000` LOC / `<= 1,950,000 B` (`45k` LOC / `2.2 MiB` hard cap) | `max_total_loc`, `max_total_bytes` |
| Eval suites (`tests/long_horizon/`, `benchmarks/`) | `<= 2,200` LOC / `<= 163,840 B` (`5,000` LOC / `256 KiB` hard cap) | `max_eval_suite_*` |

### Four Non-Negotiable Engineering Laws

1. **Single Authoritative Runtime & Fail-Closed Anti-Entropy** — No dual-language bridges or legacy directories. `scripts/ratchet_check.py` resolves `${base_ref}^{commit}`, fails closed on unreadable `--base-ref`, enforces monotonic forbidden sets across milestones, and blocks same-milestone ceiling raises.
2. **Zero File Locks & Locale-Invariant Digests** — All mutations serialize through the SQLite WAL single-writer actor (`O_EXCL`, `flock`, `.ts-effect.lock`, `.localeCompare()` banned in `loopd/src/` and eval suites).
3. **Independent Oracles & Negative Controls Over Formal Theater** — Every correctness claim requires executable DSTs with real SQLite/UDS/Git processes, independent reference oracles, and negative controls proving mutations are caught.
4. **Blocking CI & Strict DCO** — Every PR merges strictly via green blocking CI (`ci.yml` + trailer-parsed author-matched `dco.yml`). `--admin` bypasses and `runtime-main-*` / `desktop-main-*` tags are forbidden.

### Permanent Non-Goals (Never Entering `loopd`)

- **No UI, desktop shells, or installers**: No web dashboard, Workbench, Electron/Tauri app, or self-updaters.
- **No chat bots, model SDKs, or KV-cache engines**: No IM connectors, vendor LLM wrappers, or GPU/SSD KV-cache offloading/paging inside `loopd`.
- **No forced exploration ceremony or heavy distributed infra**: No mandatory Planner/Reviewer workflows for exploratory tasks, no mandatory Postgres/Redis/Kafka clusters, no Python bridges, no telemetry, and no unexecuted `.lean` theater.
