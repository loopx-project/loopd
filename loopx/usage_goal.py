"""No-op compatibility hooks; usage telemetry is a Non-Goal removed from loopd."""
from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any


@contextmanager
def observe_goal_execution(
    runtime_root: Path, goal_id: str, *, host: str = "unknown"
) -> Iterator[None]:
    yield


def observe_quota_result(*args: Any, **kwargs: Any) -> None:
    return None
