"""INV-3 Property Tests: Python JSONL commit-by-newline durability & crash recovery."""
from __future__ import annotations

import json
import random
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from loopx.rollout_event_log import (
    ROLLOUT_EVENT_SCHEMA_VERSION,
    append_rollout_event,
    append_rollout_event_once,
    build_rollout_event,
    iter_rollout_events,
    load_rollout_events,
    rollout_event_log_path,
)
from tests.property_core.pbt_runner import Gen, for_all, list_gen

OpKind = Literal["append", "append_once", "replay_last", "torn_complete", "torn_partial", "torn_bad_utf8"]


@dataclass(frozen=True)
class JsonlOp:
    kind: OpKind
    seq: int
    summary: str
    cut_ratio: float


def _op_gen() -> Gen[JsonlOp]:
    kinds: tuple[OpKind, ...] = ("append", "append_once", "replay_last", "torn_complete", "torn_partial", "torn_bad_utf8")
    alpha = "abcdefghijklmnopqrstuvwxyz0123456789-_ "

    def _sample(rng: random.Random) -> JsonlOp:
        kind = rng.choices(kinds, weights=[30, 20, 12, 16, 14, 8], k=1)[0]
        summary = "".join(rng.choice(alpha) for _ in range(rng.randint(4, 24))).strip() or "ok"
        return JsonlOp(kind=kind, seq=rng.randint(1, 10_000), summary=summary, cut_ratio=rng.uniform(0.15, 0.85))

    return Gen(sample=_sample)


def _make_event(goal_id: str, run_id: str, summary: str, idx: int) -> dict[str, object]:
    return build_rollout_event(
        goal_id=goal_id, event_kind="quota_should_run", agent_id="agent-pbt",
        run_id=run_id, summary=summary,
        recorded_at=f"2026-12-26T10:{(idx // 60) % 60:02d}:{idx % 60:02d}Z",
    )


def test_prop_python_jsonl_commit_by_newline_and_torn_tail_truncation(tmp_path: Path) -> None:
    """Randomized valid/torn-tail/replay interleavings preserve exact committed prefix."""
    counter = [0]

    def check(ops: list[JsonlOp]) -> None:
        counter[0] += 1
        goal_id = f"goal-jsonl-py-{counter[0]}"
        log_path = rollout_event_log_path(tmp_path, goal_id)
        if log_path.exists():
            log_path.unlink()
        expected: list[dict[str, object]] = []
        has_torn_tail = False

        for step, op in enumerate(ops):
            run_id = f"run-{step}-{op.seq}"
            if op.kind == "append":
                ev = _make_event(goal_id, run_id, op.summary, step)
                assert append_rollout_event(log_path, ev)["event_id"] == ev["event_id"]
                expected.append(ev)
                has_torn_tail = False
            elif op.kind == "append_once":
                ev = _make_event(goal_id, run_id, op.summary, step)
                written, created = append_rollout_event_once(log_path, ev, identity_fields=("goal_id", "run_id", "event_kind"))
                assert created is True and written["event_id"] == ev["event_id"]
                expected.append(ev)
                has_torn_tail = False
                replayed, created_again = append_rollout_event_once(log_path, ev, identity_fields=("goal_id", "run_id", "event_kind"))
                assert created_again is False and replayed["event_id"] == ev["event_id"]
            elif op.kind == "replay_last" and expected:
                assert append_rollout_event(log_path, expected[-1])["event_id"] == expected[-1]["event_id"]
            elif op.kind in ("torn_complete", "torn_partial", "torn_bad_utf8"):
                log_path.parent.mkdir(parents=True, exist_ok=True)
                ev = _make_event(goal_id, f"uncommitted-{step}-{op.seq}", op.summary, step)
                raw = json.dumps(ev, sort_keys=True, ensure_ascii=False).encode("utf-8")
                frag = (
                    raw if op.kind == "torn_complete"
                    else raw[: max(1, int(len(raw) * op.cut_ratio))] if op.kind == "torn_partial"
                    else b'{"schema_version":"' + ROLLOUT_EVENT_SCHEMA_VERSION.encode() + b'","bad":"\xff\xfe'
                )
                with log_path.open("ab") as fh:
                    fh.write(frag)
                has_torn_tail = True

            committed = list(iter_rollout_events(log_path, committed_only=True))
            assert [e["event_id"] for e in committed] == [e["event_id"] for e in expected]
            if not has_torn_tail:
                strict_rows = list(iter_rollout_events(log_path, strict=True, committed_only=True))
                assert [e["event_id"] for e in strict_rows] == [e["event_id"] for e in expected]
                assert [e["event_id"] for e in load_rollout_events(log_path)] == [e["event_id"] for e in expected]

        final_ev = _make_event(goal_id, f"final-{counter[0]}", "recovery-commit", len(ops) + 1)
        append_rollout_event(log_path, final_ev)
        expected.append(final_ev)
        assert [e["event_id"] for e in iter_rollout_events(log_path, strict=True, committed_only=True)] == [
            e["event_id"] for e in expected
        ]
        assert log_path.read_bytes().endswith(b"\n")

    for_all("python_jsonl_commit_by_newline", list_gen(_op_gen(), 2, 14), check, trials=35)


def test_prop_python_jsonl_reverse_tail_matches_full_scan(tmp_path: Path) -> None:
    """Reverse chunk reader (spanning >64KiB boundaries) matches full forward scan."""
    spec_gen = Gen(sample=lambda rng: (rng.randint(1, 220), rng.randint(1, 60), rng.randint(40, 420)))
    idx = [0]

    def check(spec: tuple[int, int, int]) -> None:
        idx[0] += 1
        row_count, limit, pad_len = spec
        log_path = rollout_event_log_path(tmp_path, f"goal-tail-{idx[0]}")
        log_path.parent.mkdir(parents=True, exist_ok=True)
        pad = "x" * pad_len
        expected_ids: list[str] = []
        chunks: list[bytes] = []
        for i in range(row_count):
            ev = _make_event(f"goal-tail-{idx[0]}", f"r-{i}", f"row-{i}-{pad}", i)
            expected_ids.append(str(ev["event_id"]))
            chunks.append(json.dumps(ev, sort_keys=True).encode("utf-8") + b"\n")
        log_path.write_bytes(b"".join(chunks))
        assert [e["event_id"] for e in load_rollout_events(log_path)] == expected_ids
        assert [e["event_id"] for e in load_rollout_events(log_path, limit=limit)] == expected_ids[-limit:]

    for_all("python_jsonl_reverse_tail_parity", spec_gen, check, trials=25, is_sequence=False)
