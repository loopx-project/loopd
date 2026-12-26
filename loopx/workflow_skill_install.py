"""No-op compatibility hook; workflow skill installation is a Non-Goal removed from loopd."""
from __future__ import annotations

from pathlib import Path


def prepare_codex_workflow_skills(codex_home: Path) -> None:
    return None
