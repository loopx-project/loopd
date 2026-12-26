"""INV-6 Property Tests: Python/TS differential twin parity & Todo resume invariants."""
from __future__ import annotations

import json
import os
import random
import shutil
import subprocess
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

from loopx.control_plane.todos.resume_condition import (
    normalize_supported_todo_resume_when,
    normalize_todo_resume_when,
    todo_resume_dependency_id,
)
from loopx.control_plane.work_items.delivery_outcome import normalize_delivery_outcome
from tests.property_core.pbt_runner import Gen, for_all

REPO_ROOT = Path(__file__).resolve().parents[2]


class _TsTwinOracle:
    """Persistent Node 24 subprocess evaluating real TS twins for differential fuzzing."""

    def __init__(self) -> None:
        node = os.environ.get("LOOPX_NODE_BIN") or shutil.which("node") or "node"
        r_uri = (REPO_ROOT / "loopx/control_plane/todos/resume_condition.ts").as_uri()
        d_uri = (REPO_ROOT / "loopx/control_plane/work_items/delivery_outcome.ts").as_uri()
        script = (
            "import {createInterface} from 'node:readline';"
            f"import {{normalizeTodoResumeWhen,normalizePersistedTodoResumeWhen,"
            f"TODO_RESUME_NORMALIZE_REQUEST_SCHEMA_VERSION}} from {json.dumps(r_uri)};"
            f"import {{decodeOptionalDeliveryOutcome}} from {json.dumps(d_uri)};"
            "for await (const l of createInterface({input:process.stdin})) {"
            "  if (!l) continue; const req = JSON.parse(l);"
            "  if (req.op === 'resume') {"
            "    const persisted = normalizePersistedTodoResumeWhen(req.value);"
            "    const supported = normalizeTodoResumeWhen({schema_version:TODO_RESUME_NORMALIZE_REQUEST_SCHEMA_VERSION,resume_when:req.value});"
            "    process.stdout.write(JSON.stringify({persisted, supported})+'\\n');"
            "  } else {"
            "    let out = null; try { out = decodeOptionalDeliveryOutcome(req.value); } catch { out = null; }"
            "    process.stdout.write(JSON.stringify({out})+'\\n');"
            "  }"
            "}"
        )
        self._proc = subprocess.Popen(
            [node, "--no-warnings", "--experimental-strip-types", "--input-type=module", "-e", script],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )

    def _call(self, payload: dict[str, object]) -> dict[str, object]:
        assert self._proc.stdin and self._proc.stdout
        self._proc.stdin.write(json.dumps(payload) + "\n")
        self._proc.stdin.flush()
        line = self._proc.stdout.readline()
        assert line, f"TS twin worker exited: {self._proc.stderr.read() if self._proc.stderr else ''}"
        return json.loads(line)

    def eval_resume(self, value: str) -> tuple[str | None, str | None]:
        res = self._call({"op": "resume", "value": value})
        return res["persisted"], res["supported"]  # type: ignore[return-value]

    def eval_delivery(self, value: str) -> str | None:
        return self._call({"op": "delivery", "value": value})["out"]  # type: ignore[return-value]

    def close(self) -> None:
        if self._proc.stdin:
            self._proc.stdin.close()
        self._proc.terminate()
        self._proc.wait(timeout=5)


def _resume_input_gen() -> Gen[str]:
    def _sample(rng: random.Random) -> str:
        kind = rng.choice(["todo_done", "monitor_changed", "pr_merged", "capacity_available", "resume_at", "resume_at_spaced", "junk"])
        lead, trail = " " * rng.randint(0, 2), " " * rng.randint(0, 2)
        if kind == "todo_done":
            return f"{lead}{rng.choice(['todo_done:', 'TODO_DONE:'])}todo_{rng.randint(10, 9999)}{trail}"
        if kind == "monitor_changed":
            return f"{lead}monitor_changed:todo_m{rng.randint(1, 99)}{f'@scope_{rng.randint(1, 9)}' if rng.random() < 0.5 else ''}{trail}"
        if kind == "pr_merged":
            return f"{lead}pr_merged:org/repo#{rng.randint(1, 9999)}{trail}"
        if kind == "capacity_available":
            return f"{lead}capacity_available:cap_{rng.randint(1, 9)}{trail}"
        if kind in ("resume_at", "resume_at_spaced"):
            dt = datetime(2026, rng.randint(1, 12), rng.randint(1, 28), rng.randint(0, 23), rng.randint(0, 59), rng.randint(0, 59), tzinfo=UTC)
            iso = dt.astimezone(timezone(timedelta(minutes=rng.choice([-420, 0, 330, 480])))).isoformat().replace("+00:00", "Z")
            gap = " " * rng.randint(1, 2) if kind == "resume_at_spaced" else ""
            return f"{lead}{rng.choice(['resume_at:', 'RESUME_AT:'])}{gap}{iso}{trail}"
        return rng.choice(["", "   ", "resume_at:not-a-date", "resume_at:2026-12-26T10:00:00", "bad::token"])

    return Gen(sample=_sample, shrink=lambda s: [x for x in (s.strip(), s.replace("  ", " ")) if x != s])


def test_prop_inv6_resume_condition_python_ts_parity() -> None:
    """INV-6 differential property: Python & TS resume_condition normalizers must agree."""
    oracle = _TsTwinOracle()
    try:
        def check(raw: str) -> None:
            py_p, py_s = normalize_todo_resume_when(raw), normalize_supported_todo_resume_when(raw)
            ts_p, ts_s = oracle.eval_resume(raw)
            assert py_p == ts_p, f"persisted parity drift on {raw!r}: py={py_p!r} vs ts={ts_p!r}"
            assert py_s == ts_s, f"supported parity drift on {raw!r}: py={py_s!r} vs ts={ts_s!r}"

        for_all("inv6_resume_condition_py_ts_parity", _resume_input_gen(), check, trials=80, is_sequence=False)
    finally:
        oracle.close()


def test_prop_inv6_delivery_outcome_python_ts_parity() -> None:
    """INV-6 differential property: Python & TS delivery_outcome normalizers must agree."""
    choices = ["surface_only", "outcome_gap", "outcome_progress", "primary_goal_outcome", "invalid_outcome", ""]

    def _sample(rng: random.Random) -> str:
        base = rng.choice(choices)
        return (" " * rng.randint(0, 2)) + (base.upper() if rng.random() < 0.35 else base) + (" " * rng.randint(0, 2))

    oracle = _TsTwinOracle()
    try:
        def check(raw: str) -> None:
            py_enum = normalize_delivery_outcome(raw)
            py_val = py_enum.value if py_enum is not None else None
            ts_val = oracle.eval_delivery(raw)
            assert py_val == ts_val, f"delivery_outcome parity drift on {raw!r}: py={py_val!r} vs ts={ts_val!r}"

        for_all(
            "inv6_delivery_outcome_py_ts_parity",
            Gen(sample=_sample, shrink=lambda s: [x for x in (s[1:] if s.startswith("  ") else s, s[:-1] if s.endswith("  ") else s) if x != s]),
            check, trials=60, is_sequence=False,
        )
    finally:
        oracle.close()


def test_prop_python_resume_idempotence_and_dependency_extraction() -> None:
    """Python resume normalization is idempotent, UTC-canonical, and strips monitor @scope."""
    def _sample(rng: random.Random) -> tuple[str, str | None]:
        kind = rng.choice(["todo_done", "monitor_changed", "pr_merged", "capacity_available", "resume_at"])
        if kind == "todo_done":
            tid = f"todo_dep_{rng.randint(1, 9999)}"
            return f"  TODO_DONE:{tid} ", tid
        if kind == "monitor_changed":
            tid = f"todo_mon_{rng.randint(1, 999)}"
            return f"monitor_changed:{tid}@scope_{rng.randint(1, 9)}", tid
        if kind == "pr_merged":
            return f"pr_merged:org/repo#{rng.randint(1, 9999)}", None
        if kind == "capacity_available":
            return f"capacity_available:cap_{rng.randint(1, 9)}", None
        dt = datetime(2026, rng.randint(1, 12), rng.randint(1, 28), rng.randint(0, 23), rng.randint(0, 59), tzinfo=UTC)
        iso = dt.astimezone(timezone(timedelta(minutes=rng.choice([-300, 0, 330, 480])))).isoformat().replace("+00:00", "Z")
        return f"resume_at:{iso}", None

    def check(pair: tuple[str, str | None]) -> None:
        raw, expected_dep = pair
        norm = normalize_supported_todo_resume_when(raw)
        assert norm is not None and normalize_supported_todo_resume_when(norm) == norm and normalize_todo_resume_when(norm) == norm
        assert todo_resume_dependency_id(raw) == expected_dep

    for_all("python_resume_idempotence_and_dep_id", Gen(sample=_sample), check, trials=100, is_sequence=False)
