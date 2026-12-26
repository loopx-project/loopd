"""High-density black-box CLI contract tests against real temp SQLite workspaces."""
from __future__ import annotations

import io
import json
import os
import random
import subprocess
import sys
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from loopx.entrypoint import main as cli_main
from tests.property_core.pbt_runner import Gen, for_all, list_gen

REPO_ROOT = Path(__file__).resolve().parents[2]


def _run_cli_json(registry: Path, runtime: Path, *args: str) -> tuple[int, dict[str, Any]]:
    argv = ["--registry", str(registry), "--runtime-root", str(runtime), "--format", "json", *args]
    out_buf, err_buf = io.StringIO(), io.StringIO()
    with redirect_stdout(out_buf), redirect_stderr(err_buf):
        try:
            rc = cli_main(argv)
        except SystemExit as exc:
            rc = int(exc.code) if isinstance(exc.code, int) else 1
    out = out_buf.getvalue()
    assert out.strip(), f"empty CLI stdout for {args} (rc={rc}, stderr={err_buf.getvalue()!r})"
    return int(rc or 0), json.loads(out)


def test_cli_blackbox_subprocess_entrypoint_smoke() -> None:
    """Real parallel subprocess smoke for core CLI flags & doctor TS readiness."""
    base = [sys.executable, "-m", "loopx.entrypoint"]
    env = {**os.environ, "PYTHONPATH": str(REPO_ROOT)}
    specs = [
        (["--version"], "loopx "), (["--help"], "loopx todo --help"),
        (["todo", "--help"], "--goal-id"), (["quota", "--help"], "--goal-id"),
        (["--format", "json", "doctor", "--installation-only"], None),
    ]
    procs = [(subprocess.Popen([*base, *a], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env), n) for a, n in specs]
    for proc, needle in procs:
        stdout, stderr = proc.communicate(timeout=30)
        if needle is not None:
            assert proc.returncode == 0 and needle in stdout, stderr
        else:
            assert json.loads(stdout)["typescript_control_plane"]["ready"] is True


ActionKind = Literal["add", "claim", "claim_no_actor", "claim_rogue", "bad_resume", "complete", "lease_cycle", "status_quota"]


@dataclass(frozen=True)
class CliAction:
    kind: ActionKind
    idx: int
    priority: str
    agent: str
    title: str


def _action_gen() -> Gen[CliAction]:
    kinds: tuple[ActionKind, ...] = ("add", "claim", "claim_no_actor", "claim_rogue", "bad_resume", "complete", "lease_cycle", "status_quota")

    def _sample(rng: random.Random) -> CliAction:
        kind = rng.choices(kinds, weights=[28, 18, 8, 8, 8, 12, 10, 8], k=1)[0]
        return CliAction(kind=kind, idx=rng.randint(0, 9), priority=rng.choice(["P0", "P1", "P2", "P3"]),
                         agent=rng.choice(["agent-alpha", "agent-beta"]), title=f"Contract task {rng.randint(100, 9999)}")

    return Gen(sample=_sample)


def test_prop_cli_blackbox_stateful_workspace_contracts(tmp_path: Path) -> None:
    """Randomized multi-step CLI traces on real SQLite workspaces obey black-box contracts."""
    run_counter = [0]

    def check(actions: list[CliAction]) -> None:
        run_counter[0] += 1
        ws = tmp_path / f"ws-{run_counter[0]}"
        proj, runtime, registry = ws / "proj", ws / "runtime", ws / "registry.json"
        proj.mkdir(parents=True, exist_ok=True)
        runtime.mkdir(parents=True, exist_ok=True)
        goal_id = f"goal-cli-{run_counter[0]}"

        rc, boot = _run_cli_json(registry, runtime, "bootstrap", "--project", str(proj), "--goal-id", goal_id,
                                 "--objective", "Verify real CLI black-box contracts", "--no-global-sync")
        assert rc == 0 and boot["storage_selection"]["provider"] == "sqlite" and boot["storage_selection"]["authority_initialized"] is True

        reg_data = json.loads(registry.read_text(encoding="utf-8"))
        for g in reg_data["goals"]:
            if g["id"] == goal_id:
                g.setdefault("coordination", {})["registered_agents"] = ["agent-alpha", "agent-beta"]
        registry.write_text(json.dumps(reg_data, indent=2), encoding="utf-8")

        model: dict[str, dict[str, Any]] = {}
        todo_ids: list[str] = []

        def ensure_lease(tid: str, owner: str, key_hint: str) -> dict[str, Any]:
            rc_i, insp = _run_cli_json(registry, runtime, "task-lease", "inspect", "--goal-id", goal_id, "--todo-id", tid)
            assert rc_i == 0
            if insp.get("active") is True and insp.get("lease"):
                return insp["lease"]
            rc_a, acq = _run_cli_json(registry, runtime, "task-lease", "acquire", "--goal-id", goal_id, "--todo-id", tid,
                                      "--owner", owner, "--idempotency-key", key_hint, "--ttl-seconds", "300")
            assert rc_a == 0 and acq.get("ok") is True, acq
            return acq["lease"]

        for step, act in enumerate(actions):
            if act.kind == "add" or not todo_ids:
                rc, res = _run_cli_json(registry, runtime, "todo", "add", "--goal-id", goal_id, "--role", "agent",
                                        "--text", act.title, "--priority", act.priority, "--task-class", "advancement_task")
                assert rc == 0 and res["ok"] is True and res["todo_id"] not in model, res
                model[res["todo_id"]] = {"status": "open", "claimed_by": None}
                todo_ids.append(res["todo_id"])
            elif act.kind == "claim":
                tid = todo_ids[act.idx % len(todo_ids)]
                state = model[tid]
                rc, res = _run_cli_json(registry, runtime, "todo", "claim", "--goal-id", goal_id, "--todo-id", tid,
                                        "--agent-id", act.agent, "--claimed-by", act.agent)
                if state["status"] != "open" or state["claimed_by"] not in (None, act.agent):
                    assert rc != 0 and res.get("ok") is False, res
                else:
                    assert rc == 0 and res.get("ok") is True, res
                    state["claimed_by"] = act.agent
            elif act.kind == "claim_no_actor":
                rc, res = _run_cli_json(registry, runtime, "todo", "claim", "--goal-id", goal_id, "--todo-id", todo_ids[act.idx % len(todo_ids)], "--claimed-by", act.agent)
                assert rc != 0 and res.get("error_code") == "actor_required"
            elif act.kind == "claim_rogue":
                rc, res = _run_cli_json(registry, runtime, "todo", "claim", "--goal-id", goal_id, "--todo-id", todo_ids[act.idx % len(todo_ids)],
                                        "--agent-id", "agent-rogue", "--claimed-by", "agent-rogue")
                assert rc != 0 and res.get("error_code") == "actor_not_registered"
            elif act.kind == "bad_resume":
                rc, res = _run_cli_json(registry, runtime, "todo", "update", "--goal-id", goal_id, "--todo-id", todo_ids[act.idx % len(todo_ids)], "--resume-when", "invalid_clause:foo")
                assert rc != 0 and res.get("ok") is False
            elif act.kind == "complete":
                open_ids = [t for t in todo_ids if model[t]["status"] == "open"]
                if not open_ids:
                    continue
                tid = open_ids[act.idx % len(open_ids)]
                owner = model[tid]["claimed_by"]
                if owner is None:
                    owner = act.agent
                    rc_c, cl = _run_cli_json(registry, runtime, "todo", "claim", "--goal-id", goal_id, "--todo-id", tid, "--agent-id", owner, "--claimed-by", owner)
                    assert rc_c == 0 and cl.get("ok") is True, cl
                    model[tid]["claimed_by"] = owner
                rc_f, fail = _run_cli_json(registry, runtime, "todo", "complete", "--goal-id", goal_id, "--todo-id", tid, "--agent-id", owner, "--evidence", f"no-lease-{step}", "--no-follow-up")
                assert rc_f != 0 and fail.get("error_code") == "lease_fence_required", fail
                lease = ensure_lease(tid, owner, f"pbt-done-{step}")
                rc_d, done = _run_cli_json(registry, runtime, "todo", "complete", "--goal-id", goal_id, "--todo-id", tid, "--agent-id", owner,
                                           "--task-lease-idempotency-key", lease["idempotency_key"], "--task-lease-expected-version", str(lease["version"]),
                                           "--evidence", f"pbt-{step}", "--no-follow-up")
                assert rc_d == 0 and done.get("changed") is True, done
                model[tid]["status"] = "done"
            elif act.kind == "lease_cycle":
                claimed = [t for t in todo_ids if model[t]["status"] == "open" and model[t]["claimed_by"] is not None]
                if not claimed:
                    continue
                tid = claimed[act.idx % len(claimed)]
                owner = model[tid]["claimed_by"]
                lease = ensure_lease(tid, owner, f"pbt-lease-{step}")
                v0 = int(lease["version"])
                rc_rn, ren = _run_cli_json(registry, runtime, "task-lease", "renew", "--goal-id", goal_id, "--todo-id", tid, "--owner", owner,
                                           "--idempotency-key", lease["idempotency_key"], "--expected-version", str(v0), "--ttl-seconds", "600")
                assert rc_rn == 0 and ren.get("ok") is True and int(ren["lease"]["version"]) == v0 + 1, ren
                rc_rl, rel = _run_cli_json(registry, runtime, "task-lease", "release", "--goal-id", goal_id, "--todo-id", tid, "--owner", owner,
                                           "--idempotency-key", lease["idempotency_key"], "--expected-version", str(v0 + 1))
                assert rc_rl == 0 and rel.get("ok") is True, rel
            elif act.kind == "status_quota":
                rc_s, st = _run_cli_json(registry, runtime, "status", "--goal-id", goal_id)
                assert rc_s == 0 and st.get("ok") is True and st.get("goal_count") == 1, st
                rc_q, qt = _run_cli_json(registry, runtime, "quota", "should-run", "--goal-id", goal_id, "--context-delivery", "off")
                assert rc_q == 0 and isinstance(qt.get("should_run"), bool), qt

        rc_l, listed = _run_cli_json(registry, runtime, "todo", "list", "--goal-id", goal_id)
        assert rc_l == 0 and listed["ok"] is True and listed["source"] == "sqlite_v0"
        by_id = {item["todo_id"]: item for item in listed["todos"]}
        assert set(by_id.keys()) == set(model.keys()), "no lost or phantom todos"
        for tid, expected in model.items():
            assert by_id[tid]["status"] == expected["status"] and by_id[tid].get("claimed_by") == expected["claimed_by"]
        rc_bad, bad = _run_cli_json(registry, runtime, "todo", "list", "--goal-id", "../escape")
        assert rc_bad != 0 and bad.get("ok") is False

    for_all("cli_blackbox_stateful_workspace", list_gen(_action_gen(), 5, 8), check, trials=2)
