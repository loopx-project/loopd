# Security Policy

## Supported Versions

Security fixes are developed on `main` and released in the latest published
version of `loopd`. Earlier releases are not maintained as separate security
branches; upgrade to the latest release before reporting a version-specific
regression.

## Reporting a Vulnerability

Please report suspected vulnerabilities through
[GitHub Private Vulnerability Reporting](https://github.com/loopx-project/loopd/security/advisories/new).
Do not open a public issue, discussion, or pull request for an unpatched
vulnerability.

A useful report includes:

- the affected `loopd` version or commit SHA;
- the affected surface (`loopd/`, `cmd/loopctl/`, UDS `0600` socket boundary, SQLite WAL storage, or CI) and expected security boundary;
- minimal reproduction steps or a proof of concept;
- the potential impact and any known mitigations; and
- a way to contact the reporter for follow-up.

Do not include credentials, private user data, `.loopd/` state files, or
unrelated internal material. If a reproduction requires sensitive evidence,
describe how maintainers can obtain it privately instead of attaching it.

Maintainers aim to acknowledge reports within five business days and coordinate
scope, remediation, release, and disclosure with the reporter.

## Scope

This policy covers `loopd` daemon source code (`loopd/`), the static Go
`loopctl` CLI (`cmd/loopctl/`), test and benchmark harnesses (`tests/dst/`,
`scripts/`), and repository-owned CI workflows (`.github/`). Upstream
Node.js, SQLite, or Go runtime vulnerabilities should also be reported upstream;
report them here when `loopd`'s usage or configuration introduces additional
risk.
