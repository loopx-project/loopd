# loopd Roadmap

**English** · [简体中文](ROADMAP.zh-CN.md)

`loopd` is a single-runtime **Agent Delivery & Recovery Kernel** (Node.js `>= 24.19.0` + Go `>= 1.24.0`, `AF_UNIX 0600`, single-writer SQLite WAL, zero runtime dependencies) governed by `.github/ratchet.json`.

**Contracted Thesis**: Strong models continue to absorb planning, exploration, and context curation. They cannot self-grant authority, prove external Git reality by text alone, or preserve evidence after a process crash. Until empirical evidence proves expansion necessary, `loopd` stays frozen at **9 namespaces / 45 RPCs / Schema v5 / `<= 8,750` core LOC / 0 runtime dependencies** (`board.*` optional and permanently frozen) and invests strictly in proving whether this architecture beats a genuinely hardened baseline.

---

## Shipped Baseline (`v0.1`–`v0.5.2`)

| Release | Delivered Capabilities | Verified Baseline |
| --- | --- | --- |
| **`v0.1`** | Hard scope boundaries, Unix-manual docs, stdlib-only `scripts/ratchet_check.py` + `.github/ratchet.json` | Purged legacy GUI/Workbench/installers/skills/`.lean` theater |
| **`v0.2`** | Pre-compiled Node 24 daemon (`loopd/dist/`), static Go `loopctl`/`loop-runner`, single-writer SQLite WAL group commit (`64-op / 2 ms`, per-op `SAVEPOINT`), `4x query_only` read pool | `4.94 ms` CLI P95 (`71.5x`), `0.32 ms` warm `goal.get`, `12,291 ops/s` @ 64 agents (`0 SQLITE_BUSY`) |
| **`v0.3`** | Optional `board.*` bus (`if_channel_seq`, `body_cut`, `Park Blocked`, `@mention` watch, `│ ` gutter), seeded DST (`tests/dst/`), 0-token chaos (`tests/long_horizon/`), legacy `loopx/` + Python purge | Zero `O_EXCL`/`flock`/`.localeCompare()` in `loopd/src/`, quiet ABBA harness (`scripts/perf/`) |
| **`v0.4`** | Built-in `--sweep-interval-ms` lease reaper, multi-worker `loop-runner --workers N`, `artifact://sha256` bundles, `SELF_REVIEW_FORBIDDEN`, `auth.{status,lease,revoke}`, 6-signal `RunawayGuard`, `scripts/experiment_ratchet.mjs` | `7,250` core LOC baseline, `0` runtime deps, 5 required CI checks + DCO |
| **`v0.5`** *(PR #12)* | **Agent Delivery & Recovery Kernel** (Schema v5 / `PRAGMA user_version = 5`, 9 namespaces / 45 RPCs): `--auth-mode enforce` + `--admin-token` + principal binding + `UNAUTHENTICATED`/`PERMISSION_DENIED`/`GATE_FAILED`; opt-in **Candidate Delivery Barrier** (`CandidateManifest`, `spec.delivery` task/integration gates, atomic `goal.transition` proving `V(B+A)=1 & V(B+C)=1` never satisfies `V(B+A+C)`); 5 kernel P1 fixes + `allowHalfOpen` + `--sync normal\|full` + `rowid DESC` latest verify; fail-closed Go runner (P0 worktree retention, private `refs/loopd/recovery/<K>`, end-to-end SHA-256 + strict JSON verdict, Go `1.24.0`); commit-only fail-closed ratchet + forbidden-set monotonicity + 4 oracle/negative-control DST suites | `8,282 / 8,750` core LOC (`<= 12k` hard cap), `84` kernel unit tests, `58` DSTs, `5` long-horizon, `45` ratchet self-tests, `14` bench neg controls, 3-block ABBA, trailer DCO |
| **`v0.5.1`** *(PR #13)* | **Runner P1 Fixes Driven by Live Testing** (`cmd/loop-runner/**` only; zero kernel/schema/ratchet changes): (1) streaming Codex NDJSON & strict Claude JSON reviewer extraction feeding unchanged `ParseReviewVerdict` (still requiring exit `0`); (2) Linux `PR_SET_CHILD_SUBREAPER` PG watchdog with single-owner `SIGTERM`, immediate parent-death `SIGKILL -pgid`, and `/proc` adopted-child reaping (honest OS/escaped-PG boundary); (3) real token metering (`U = ceil(T/1000)`, descriptor-anchored `0600` `LOOPD_USAGE_FILE`, `meter=reserve_fallback` + reason, full overrun spend without clipping + `unreconciled_exposure`/`outcome_unknown` on refusal) | Unchanged ratchet PASS, Go `-race` Linux + `CGO_ENABLED=0` Linux/Darwin + `84` unit / `58` DST PASS, runner-specific `v0.5.1` live re-verification PASS (distinct from Week 4 `n=1` A/B pilot **CONDITIONAL PASS**; 18–72h multi-sample autonomy and hardened A+ superiority proof remain open for `v0.6`) |
| **`v0.5.2`** *(PR #16)* | **Monotonic Post-Turn Budget Settlement** (`0` new RPCs / Schema v5 / unchanged ratchet): opt-in reservation-backed `budget.spend(..., allow_overrun: true)`, derived `overrun_units`/`over_budget` status & ledger fields (frozen `board.snapshot.budget` untouched), strict `budget.admit` rejection under debt (incl. `0`-unit), `loop-runner` opt-in & `loopctl budget spend --allow-overrun` | Unchanged ratchet PASS, K01–K12 kernel + Go `-race` + overrun shadow oracle + compiled C4a (`1094/150`) & Row 7 (`2071/2000` delivery) DSTs PASS |

---

## Revised Phase Plan (`v0.5.1` Maintenance → `v1.0`)

| Phase | Allowed Deliverables | Gate to Advance |
| --- | --- | --- |
| **`v0.5.1` Maintenance** | Experimental `v0.5.1` GitHub Release + About/Topics, `>= 32 KiB` lossless byte trim under unchanged ratchet, UDS client parity verification, `--auth-token-fd` / controlled out-of-worktree `0600` credential hygiene | Reproducible experimental baseline with restored byte headroom |
| **`v0.6-alpha`** | Thin external 4-authority integration reference path, 4-state Private Verifier handoff contract over existing `verify.*`, independent external delivery oracle | All 6 mandatory counterexamples and negative controls pass |
| **`v0.6-beta`** | Multi-repo (`>= 3` repos), multi-harness (Codex + Claude Code), 3-stage (0-token -> 18h exploratory -> locked confirmatory incl. 72h tail) paired validation vs. **Hardened A+** (with Runner-vs-Daemon ablation) | Safety redlines (`0/N`) AND economic/delivery GO thresholds pass jointly |
| **`v0.6`** | Fix only defects surfaced by empirical validation; publish reproducible paired results | Independent repeat adoption (`>= 2` external users) |
| **`v0.7+`** | *(Unscheduled / evidence-gated)* No pre-committed features; only evidence-backed optimizations | Explicit baseline and measured gain per change |
| **`v1.0`** | Formal wire compatibility freeze, complete black-box conformance, migration matrix across supported versions | Real external consumers requiring long-term compatibility |

---

## `v0.6` — Verified Integrated Delivery vs. Hardened A+

**Theme**: Prove whether `loopd` delivers measurable reliability and total-delivery-cost gains over a genuinely **Hardened A+** stack (Git worktrees + immutable refs + principal separation + protected branches + deterministic CI + SQLite + conservative crash-reservation scripts) before authorizing any kernel or protocol expansion.

- **Strict 4-Authority External Integration Reference Path (`v0.6-alpha`)** — *Rejects monolithic `--mode integrator`*:
  - Separate the four authorities cleanly outside `loopd/src/`: **(1) External Integrator** merges recovery refs into an isolated worktree and freezes immutable integrated commit OID `I` before verification (holds no verifier or publisher credentials); **(2) Independent Private Verifier** runs trusted domain config on frozen `I` under an independent `reviewer` principal, jointly binding `repo + goal/spec identity + base OID + input candidate digests + integrated OID + verifier/rule version` (plus request identity, deadline, and evidence digest) across the existing manifest and external handoff evidence; **(3) `loopd` Delivery Barrier** adjudicates local ledger admission over existing 9 NS / 45 RPC / Schema v5; **(4) External Protected Publisher / Merge Gate** updates protected target branches via CAS/CI/DCO and records auditable publish provenance (local `goal.transition(completed)` never claims remote push succeeded).
- **4-State Private Verifier Handoff Contract (`PASS` / `FAIL` / `UNAVAILABLE` / `UNKNOWN`)**:
  - Formalized as an external contract reusing existing `verify.*` (zero new RPCs or schema changes). `UNAVAILABLE` (confirmed unstarted) permits bounded retry within original budget/deadline; `UNKNOWN` covers both unknown verification outcome (e.g., `TIMEOUT`, which is never a domain verdict) and unknown `verify.record_result` commit ACK (result already produced; do not blindly re-run tests). `UNKNOWN` NEVER yields `PASS`/`FAIL`, NEVER releases holds or creates duplicate requests, and reconciles via query or idempotent replay with original `effect_id` and identical request content.
  - Must pass all **6 mandatory counterexamples** (plus negative controls): (1) `V(B+A)=1 & V(B+C)=1` fails `V(B+A+C)=0`; (2) base advances `B0 -> B1` after `PASS` so old evidence cannot approve the new combo; (3) crash after `PASS` before `verify.record_result`; (4) committed result with dropped ACK replays exact `effect_id` + identical request; (5) remote push succeeds, local crashes before receipt, remote advances `P -> P+1` reconciled via provenance; (6) conflicting result (`EFFECT_ID_REUSED`) or stale/wrong-principal/wrong-candidate late result rejected.
- **Credential Hygiene (`--auth-token-fd` first; `SO_PEERCRED` deferred to P2)**:
  - Prioritize `--auth-token-fd` (and secure daemon admin-token handoff) plus controlled out-of-worktree `0600` token files so secrets stay out of argv/env/logs/untrusted children. Honest boundary: FD/`0600` narrows credential exposure without sandboxing hostile same-UID processes; add Linux `SO_PEERCRED` policy only when real multi-UID deployments require it.
- **Hardened A+ Paired Validation & Runner-vs-Daemon Ablation (`v0.6-beta`)**:
  - Stratified randomized AB/BA pairs across `>= 3` real multi-branch repos with moving baselines and real merge conflicts, matched controls (same repo, starting commit, goal, model versions, role configs, resource ceilings; Arm B explicitly running `--auth-mode enforce` + delivery barrier), both Codex and Claude Code, and an independent external judge. Report normal and fault-injected cohorts (`kill`, `timeout`, `lost ACK` at matched semantic boundaries) separately. Run a **Runner-vs-Daemon ablation** giving A+ equivalent process supervision, metering, and verdict parsing to isolate pure daemon value.

### `v0.6` Exit Criteria (Safety AND Economic/Delivery Go/Pivot/Stop Gate)

All three groups MUST pass jointly; protocol stays frozen at **9 namespaces / 45 RPCs / Schema v5 / `loopd/src/ <= 8,750` LOC** (`board.*` frozen):

1. **Safety redlines & immediate Safety STOP (reported with actual exposure counts `0/N`; an unexercised hazard `0/0` is NOT passing safety evidence)**: `0/N` lost committed artifacts, `0/N` unauthorized/stale-lease publications, `0/N` wrong-subject/candidate/rule approvals, `0/N` unverified-integration passes, `0/N` unexplained budget/consumption drift. Any real safety violation triggers immediate **Safety STOP** (halt expansion -> write failing DST -> fix -> revalidate; economic gains never compensate for safety defects).
2. **Economic & delivery thresholds vs. Hardened A+**:
   - On-time independently accepted delivery rate non-inferior to A+ (no drop `> 5pp`);
   - Total delivery cost `C_delivery = (C_model + C_compute/CI + C_human + C_maintenance) / N_accepted` reduced `>= 20%`, where `N_accepted` counts only unique, complete, independently accepted deliveries **within the deadline**, the numerator includes failed, retried, timed-out, and abandoned attempt costs, zero successful deliveries never qualify as low cost, and raw token savings are NOT assumed;
   - Unplanned manual recovery interventions per assigned goal reduced `>= 30%`;
   - Paired-ratio **95% CI upper bound `< 1`** on both `C_delivery` and manual recovery, holding across repos/models/realistic fault rates, with Runner-vs-Daemon ablation confirming daemon value.
3. **Independent repeat adoption & Investment STOP**: `>= 2` independent users deploy and deliver on their own repos, recover from a failure without author intervention, and choose a second use. Failing economic or adoption thresholds (separate from Safety STOP) triggers **Pivot** or **Investment STOP** (freeze as a compact maintained tool without further expansion).

---

## `v0.7+` — Unscheduled / Evidence-Gated & Long-Term Deferred Scope

No feature is pre-committed for `v0.7+`; any work requires a measured baseline and proven payoff:

- **Wait for empirical evidence before deciding**: `context.project` / recovery projections (measure P95 recovery latency, bytes read, and rework first; try client-side composition before any read-RPC change — even new params break protocol freeze), thin UDS transport sharing (after parity audit), official runner candidate-assembly mode, `sun_path > 107` diagnostics, `--sweep-backoff-ms`, bounded invalid-verdict retry, successor-goal UX, and large scaling work (cheap `history-300` regression checks remain active now without requiring a release).
- **Cut or long-frozen**: monolithic `--mode integrator`, in-place `goal.rebase`, `SSE`, Remote CAS mirrors, Meta Model / Bellman pruning, `board.*` social/attention features, remote worker federation / distributed consensus / multi-region HA, Go/Rust daemon rewrite, and general-purpose Go SDKs.

## `v1.0` — Wire Protocol Freeze & Black-Box Conformance

- Freeze `PROTOCOL.md` v1 NDJSON schemas, error taxonomy, and `effect_id` / `request_digest` compatibility guarantees once real external consumers exist; pull minimal black-box conformance and mid-migration rollback tests forward as needed.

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

*Capacity policy*: reclaim byte headroom via lossless deduplication first (`>= 32 KiB` in `v0.5.1` maintenance) without weakening negative controls or moving DSTs into eval suites. Any future categorized budget (production / tests / other) requires a new milestone with preserved global hard caps and anti-circumvention checks.

### Four Non-Negotiable Engineering Laws

1. **Single Authoritative Runtime & Fail-Closed Anti-Entropy** — No dual-language bridges or legacy directories. `scripts/ratchet_check.py` resolves `${base_ref}^{commit}`, fails closed on unreadable `--base-ref`, enforces monotonic forbidden sets, and blocks same-milestone ceiling raises.
2. **Zero External Application File Locks & Locale-Invariant Digests** — Mutations serialize through the SQLite WAL single-writer actor (`O_EXCL`, `flock`, `.ts-effect.lock`, `.localeCompare()` banned in `loopd/src/` and eval suites).
3. **Independent Oracles & Negative Controls Over Formal Theater** — Every correctness claim requires executable DSTs against real SQLite/UDS/Git processes with independent reference oracles and negative controls proving regressions are caught.
4. **Blocking CI & Strict DCO** — Every PR merges strictly via green blocking CI (`ci.yml` + trailer-parsed author-matched `dco.yml`). `--admin` bypasses and `runtime-main-*` / `desktop-main-*` tags are forbidden.

### Permanent Non-Goals (Never Entering `loopd`)

- **No UI, desktop shells, or installers**: No web dashboard, Workbench, Electron/Tauri app, or self-updaters.
- **No chat bots, model SDKs, or KV-cache engines**: No IM connectors, vendor LLM wrappers, or GPU/SSD KV-cache offloading/paging inside `loopd`.
- **No forced exploration ceremony or heavy distributed infra**: No mandatory Planner/Reviewer workflows for exploratory tasks, no mandatory Postgres/Redis/Kafka clusters, no Python bridges, no telemetry, and no unexecuted `.lean` theater.
