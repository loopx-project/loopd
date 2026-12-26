# Standalone core distribution candidate

This opt-in source build installs the existing CLI and TypeScript task runtime
without the Chat package, web assets, canary fleet, or extracted vertical
packages. It uses the same state, authority, validation and recovery owners as
the ordinary distribution. It does not start a workspace, install a model host
or change existing defaults.

Build from a source checkout, then install into a **new** virtual environment:

```sh
uv run --extra test python packages/loopx-core/prepare.py --output /tmp/loopx-core-source
uv build /tmp/loopx-core-source --out-dir /tmp/loopx-core-dist
uv venv /tmp/loopx-core-env
uv pip install --python /tmp/loopx-core-env/bin/python /tmp/loopx-core-dist/loopx_core-*.whl
/tmp/loopx-core-env/bin/loopx --help
/tmp/loopx-core-env/bin/loopx doctor --installation-only --deep --format json
```

For a fresh project with Codex CLI on PATH and an approved independent check,
start a read-only task from the goal text. The existing Codex installation
supplies the model and login.

```sh
loopx start-goal --execute --host codex-cli --project . \
  --goal-text "Read the inventory and check the total." \
  --validation-command-json '["./check-inventory"]'
```

Use an existing project check that independently verifies the result. A
Codex CLI installation with permission-profile support can also write a first
artifact in a selected directory.

```sh
loopx start-goal --execute --host codex-cli --project . --write-dir reports \
  --goal-text "Write a checked inventory total to reports/total.txt." \
  --validation-command-json '["./check-inventory-report"]'
```

Keep the checker and its verification rules outside the writable directory.
The Codex filesystem sandbox allows writes in that directory. Core keeps the
registration, task state and settlement outside the write grant. Repeat the
same directory and check when recovering the original task.

A configured generic CLI caller can still supply its approved v1 adapter.

```sh
loopx start-goal --execute --project . --goal-text "Create and check an inventory report." \
  --host-adapter-command-json "$adapter_argv" --validation-command-json "$validator_argv"
```

Core registers the local Goal and worker, creates one task, then runs the
existing checked Turn. It checks for the selected Codex binary and checks the
configured command paths before the first registration on POSIX. For generic
adapter and check commands on Windows it checks absolute paths. Correct an
unavailable program in the launch configuration and repeat the same goal.
Repeat the original invocation after an interruption, including during
registration. It continues the saved attempt or returns the checked result.
If the worker finished but the independent check did not pass, the command
retains the worker's result and reports the original Turn key. Once the checker
is ready, repeat the same command with `--retry-failed-turn`. This continues
checking and settling the original Turn without rerunning the worker or
registering new work. Repeating a completed retry returns the existing receipt.
The `--guided` route remains available for an existing project or an interactive
host.

Python 3.11+ is required. Import and help work before Node is installed.
Without Node or a running Effect daemon, `loopx status --format json` in a
fresh project or with a valid empty registry reports zero Goals and
`node_unavailable`. Registered Goal status, projection-cache operations and
governed tasks require the TypeScript runtime. The first
task checks the caller's Node before creating Goal state, including when the
Effect daemon is already running. If it reports `node_unavailable`, install or
activate Node.js 24.21.0+ on PATH, run `loopx doctor --deep`, and repeat the
same start command.
Execution also requires the existing SQLite reliability checks and the selected
host's prerequisites.
Use the existing `turn run-once --host generic-cli` entry, a separate validation
command, `turn inspect-journal` and `--resume-turn-key` for execution and recovery.

When recovering a generic CLI Turn with a saved result, use the original
`--resume-turn-key`, Goal, Agent, and approved project path. Omit
`--host-adapter-command-json` and `--host-adapter-request-schema`. If the result
still needs validation, supply its independent `--validation-command-json`.
An already settled result can be read back without either command. The recovery
decision asks for the adapter if the original Turn needs another Host attempt.

Start with one natural-language goal in your existing model host:

```sh
loopx start-goal --guided --project . --goal-text "Create and check an inventory report."
```

Follow its returned host choice and ordered transaction. The preview preserves
the exact goal text and writes no state. Its project bootstrap, fresh identity
registration, session binding and subsequent Todo/guard commands execute in
this standalone distribution through their existing owners. Generated commands
use this environment's Python with `-I -m loopx.entrypoint`, so continuation and
installation diagnosis keep using the same core even when PATH or PYTHONPATH
points to another installation. An explicit global `--cli-bin` retains the
caller's selected executable. Deep diagnosis still requires recorded module and
console entrypoints; redirected or missing records fail. The host supplies
the model, tools and scheduler; the wheel does not provide them or activate an
optional capability from goal wording. `connect` and `configure-goal` remain
available for explicit setup. Create work through `todo add`. With an explicitly
selected `generic-cli` v1 adapter and an independent validator, `turn run-once
--execute` prepares a missing lease for the eligible Todo before dispatch.
Completion and recovery use the original captured lease generation. Recovery
refuses a renewed, released or replaced lease. The ordinary `todo claim`
command is available for explicit preparation.
No model service, credentials or paid task execution is supplied by this wheel.

The candidate owns the same `loopx` import namespace and console command as the
ordinary distribution. Do not co-install or overlay them. Return to the ordinary
installation by switching back to its environment; preserve task state and
reconcile the original attempt before changing an execution owner. Doctor
rejects ordinary/Core installations that claim the same runtime files, even
when both packages have the same version. Recover in a clean environment;
uninstalling one overlapping package can remove files owned by the other.
