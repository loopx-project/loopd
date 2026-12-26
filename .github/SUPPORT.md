# loopd Support

`loopd` is an open-source project supported on a best-effort community basis.
The project does not provide a commercial support SLA. Pull-request review
targets are documented in [Review Service Levels](GOVERNANCE.md#review-service-levels).

## Choose a Channel

| Need | Channel | Use it for |
| --- | --- | --- |
| Reproducible bug | [GitHub Issues](https://github.com/loopx-project/loopd/issues/new/choose) | Public, sanitized reproduction steps for daemon, CLI, WAL storage, or CI behavior. |
| Feature request | [GitHub Issues](https://github.com/loopx-project/loopd/issues/new/choose) | A concrete problem, desired protocol/CLI outcome, and explicit non-goals. |
| Usage or design question | [GitHub Discussions: Q&A](https://github.com/loopx-project/loopd/discussions/categories/q-a) | Protocol questions, UDS deployment help, and design discussion. |
| Security vulnerability | [Private Vulnerability Reporting](https://github.com/loopx-project/loopd/security/advisories/new) | Suspected unpatched vulnerabilities. Never post them publicly. See [`SECURITY.md`](SECURITY.md). |

Start with [README.md](../README.md), [PROTOCOL.md](../PROTOCOL.md),
[ROADMAP.md](../ROADMAP.md), and [CONTRIBUTING.md](../CONTRIBUTING.md) before
opening a new issue or pull request.

## Official Publication Sources

- [GitHub Releases](https://github.com/loopx-project/loopd/releases) — authoritative source for tagged versions and release notes.
- [GitHub Discussions: Announcements](https://github.com/loopx-project/loopd/discussions/categories/announcements) — authoritative source for project announcements.
- [GitHub Security Advisories](https://github.com/loopx-project/loopd/security/advisories) — authoritative source for coordinated vulnerability disclosures.

## Make a Useful Request

Include the `loopd` commit SHA or release tag, Node.js and Go versions, OS/arch,
exact `loopd` / `loopctl` commands, expected behavior, actual behavior, and a
minimal public-safe reproduction (plus `DST_SEED` if reproducing a DST failure).

Remove credentials, private repository content, local absolute paths, `.loopd/`
databases/sockets, and sensitive logs before posting.
