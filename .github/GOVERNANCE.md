# loopd Project Governance

This document defines the public project roles, code-owner roster, review
targets, and branch-protection policy for `loopd` (`loopx-project/loopd`). It
governs the repository and its releases, separate from runtime primitives
(`goal`, `task`, `lease`, `turn`, `budget`, `verify`).

## Maintainer and Review Roster

The accounts below can satisfy code-owner review on protected branches; matching
routes live in [`CODEOWNERS`](CODEOWNERS) and updates to either file ship in the
same pull request.

| Account | Role | Scope | `CODEOWNERS` route |
| --- | --- | --- | --- |
| [`@huangruiteng`](https://github.com/huangruiteng) | Creator and lead maintainer | Whole repository; governance, CI, releases, security handling, final tie-break | Every path (`*`, `loopd/`, `cmd/loopctl/`, `tests/dst/`, `scripts/`, `.github/`) |
| [`@songoow`](https://github.com/songoow) | Technical code owner (Maintain) | Whole repository; technical review across daemon, CLI, DST, CI, and governance | Every path |
| [`@loopx-agent`](https://github.com/loopx-agent) | Automated technical code owner | Whole repository; evidence-backed technical review (counts as one reviewer; no self-approval) | Every path |

Approval from any listed owner satisfies a code-owner review requirement, and
GitHub does not allow self-approval on author-owned pull requests. Code
ownership does not by itself grant release, security-handling, or bypass
authority.

### Code Owner Eligibility

A new `CODEOWNERS` route is added by pull request only when:

1. the account holds repository write access;
2. the account publicly accepts a cohesive path scope; and
3. the account has completed at least three substantive cross-author reviews in
   that scope naming the reviewed head, governing invariant, and validation
   performed.

## Review Service Levels

Targets apply on business days (Monday–Friday, UTC+8) starting when a pull
request is opened or marked ready for review:

| Event | Target |
| --- | --- |
| First maintainer response (review, routing comment, or close with rationale) | Within 2 business days |
| Re-review after the author pushes updates and re-requests review | Within 2 business days |
| Merge/close decision once all required CI checks pass and review threads are resolved | Within 5 business days |
| Security report acknowledgement (per [`SECURITY.md`](SECURITY.md)) | Within 5 business days |

These are best-effort review targets, not a commercial SLA. Support requests
follow [`SUPPORT.md`](SUPPORT.md).

## Main Branch Merge Gates

Every pull request targeting `main` must pass all required checks before merge:

- `.github/workflows/ci.yml`: `ratchet-gate`, `loopd-build-and-dst`,
  `loopctl-go`, and `latency-gate`.
- `.github/workflows/dco.yml`: `Sign-off` (requiring `Signed-off-by` on every
  contribution commit).

Hard policy rules (enforced in CI and [`AGENTS.md`](../AGENTS.md)):

- `wait_for_ci=false`, `--admin` self-merges, and branch-protection bypasses are
  forbidden.
- `runtime-main-*` and `desktop-main-*` tags are forbidden and blocked by
  `scripts/ratchet_check.py`.
- Ratchet ceilings in `.github/ratchet.json` (`max_total_loc`,
  `max_total_bytes` `<= 2.2 MiB` hard cap, `max_loopd_core_loc` `<= 12,000` hard
  cap, `max_readme_*`) may never increase within a milestone.

## Project Roles

- **Maintainers**: Review and merge pull requests, publish releases, triage
  security advisories, and uphold protocol stability and anti-entropy
  boundaries. Authority comes from repository permissions and this charter.
- **Contributors**: Anyone improving code, tests, benchmarks, documentation,
  issues, or reviews. All contributions follow [`CONTRIBUTING.md`](../CONTRIBUTING.md)
  and [DCO 1.1](../DCO).
- **Agents and Automation**: May author changes, run verification, and submit
  evidence-backed reviews, but cannot grant themselves repository authority;
  human maintainers remain accountable for releases and governance decisions.

## Decision Process and Accountability

- Routine changes proceed via pull-request review and green blocking CI.
- Protocol, storage, or governance changes require public rationale in an issue
  or pull request and proportionate regression coverage in `tests/dst/` or
  `loopd/test/`.
- Security reports must use GitHub Private Vulnerability Reporting per
  [`SECURITY.md`](SECURITY.md) and never public issues.
- When consensus is not reached, the lead maintainer records the decision and
  rationale publicly in the relevant issue or pull request.
- This charter creates no legal entity, employment relationship, or copyright
  assignment.
