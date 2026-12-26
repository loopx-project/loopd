"""Retired offline migration from legacy ~/.codex/loopx to ~/.loopx state paths."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from ...paths import DEFAULT_RUNTIME_ROOT, LEGACY_RUNTIME_ROOT

LOCAL_STATE_MIGRATION_SCHEMA = "loopx_local_state_migration_v1"
RECEIPT_NAME = "migration-receipt.json"
_RETIRED_MESSAGE = "legacy .codex/loopx local state migration has been retired; use ~/.loopx directly"


def migrate_local_state(
    *,
    source_runtime_root: Path = LEGACY_RUNTIME_ROOT,
    target_runtime_root: Path = DEFAULT_RUNTIME_ROOT,
    backup_dir: Path | None = None,
    expected_plan_id: str | None = None,
    execute: bool = False,
) -> dict[str, Any]:
    del expected_plan_id
    return {
        "ok": False,
        "schema_version": LOCAL_STATE_MIGRATION_SCHEMA,
        "dry_run": not execute,
        "status": "retired",
        "reason_code": "local_state_migration_retired",
        "error": _RETIRED_MESSAGE,
        "source_runtime_root": str(source_runtime_root),
        "target_runtime_root": str(target_runtime_root),
        "backup_dir": str(backup_dir) if backup_dir is not None else None,
        "project_count": 0,
        "goal_directory_count": 0,
    }


def rollback_local_state_migration(receipt_path: Path, *, execute: bool = False) -> dict[str, Any]:
    return {
        "ok": False,
        "schema_version": LOCAL_STATE_MIGRATION_SCHEMA,
        "dry_run": not execute,
        "status": "retired",
        "reason_code": "local_state_migration_retired",
        "error": _RETIRED_MESSAGE,
        "receipt": str(receipt_path),
    }


def render_local_state_migration_markdown(payload: dict[str, Any]) -> str:
    lines = [
        "# LoopX Local State Migration",
        f"- status: `{payload.get('status') or ('preview' if payload.get('ok') else 'failed')}`",
        f"- dry_run: `{payload.get('dry_run')}`",
    ]
    if payload.get("error"):
        lines.append(f"- error: {payload['error']}")
    return "\n".join(lines) + "\n"
