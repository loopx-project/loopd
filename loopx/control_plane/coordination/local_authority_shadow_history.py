"""Retired file-shadow outbox metadata and cursor decoder.

The legacy file-shadow outbox drainer is retired; SQLite is the single
canonical coordination authority. Retained helpers preserve schema constants,
cursor validation, and read-only status summaries for CLI compatibility.
"""
from __future__ import annotations

import math
import os
import re
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from ..content_digest import ENVELOPED_SHA256_PATTERN
from .coordination_state_contract_generated import (
    LOCAL_AUTHORITY_SHADOW_DRAIN_CURSOR_SCHEMA,
    LOCAL_AUTHORITY_SHADOW_OUTBOX_COMMIT_SCHEMA,
    LOCAL_AUTHORITY_SHADOW_OUTBOX_ENTRY_SCHEMA,
)
from .local_authority_shadow_projection import PARTITIONS, text_digest

OUTBOX_ENTRY_SCHEMA = LOCAL_AUTHORITY_SHADOW_OUTBOX_ENTRY_SCHEMA
OUTBOX_COMMIT_SCHEMA = LOCAL_AUTHORITY_SHADOW_OUTBOX_COMMIT_SCHEMA
DRAIN_CURSOR_SCHEMA = LOCAL_AUTHORITY_SHADOW_DRAIN_CURSOR_SCHEMA
MAX_OUTBOX_SEQUENCE = 9_999_999_999
_CURSOR_FIELDS = frozenset({
    "schema_version", "partition", "last_seq", "last_entry_id",
    "last_partition_digest", "last_cursor", "last_provider_revision", "updated_at",
})


class OutboxError(RuntimeError):
    """Typed outbox failure; never escapes into a primary write."""

    def __init__(self, reason_code: str, message: str) -> None:
        super().__init__(message)
        self.reason_code = reason_code


def outbox_root(runtime_root: Path, goal_id: str) -> Path:
    return runtime_root / "authority-shadow" / "outbox" / goal_id


def partition_directory(runtime_root: Path, goal_id: str, partition: str) -> Path:
    if partition not in PARTITIONS:
        raise OutboxError("invalid_partition", f"unknown outbox partition {partition!r}")
    return outbox_root(runtime_root, goal_id) / partition


def runtime_root_digest(runtime_root: Path) -> str:
    return text_digest(os.path.abspath(str(runtime_root)))


def decode_cursor(value: object, *, partition: str) -> dict[str, Any]:
    """Decode the shared wire cursor. It is a hint, never a delivery receipt."""

    def invalid() -> OutboxError:
        return OutboxError("outbox_file_invalid", "drain cursor binding is invalid")

    if not isinstance(value, dict) or set(value) != _CURSOR_FIELDS:
        raise invalid()
    seq = value.get("last_seq")
    if (
        isinstance(seq, bool)
        or not isinstance(seq, (int, float))
        or not 1 <= seq <= MAX_OUTBOX_SEQUENCE
        or not math.isfinite(seq)
        or seq != int(seq)
    ):
        raise invalid()
    entry_id = value.get("last_entry_id")
    digest = value.get("last_partition_digest")
    if (
        value.get("schema_version") != DRAIN_CURSOR_SCHEMA
        or partition not in PARTITIONS
        or value.get("partition") != partition
        or not isinstance(entry_id, str)
        or re.fullmatch(r"local-shadow-tx-[0-9a-f]{64}", entry_id) is None
        or (
            digest is not None
            and (not isinstance(digest, str) or ENVELOPED_SHA256_PATTERN.fullmatch(digest) is None)
        )
        or any(
            not isinstance(value.get(key), str) or not value[key].strip()
            for key in ("last_cursor", "last_provider_revision")
        )
    ):
        raise invalid()
    timestamp = value.get("updated_at")
    if (
        not isinstance(timestamp, str)
        or re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|\+00:00)", timestamp) is None
    ):
        raise invalid()
    try:
        parsed = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
    except ValueError as error:
        raise invalid() from error
    if parsed.utcoffset() != timedelta(0):
        raise invalid()
    return {**value, "last_seq": int(seq)}


def outbox_summary(runtime_root: Path, goal_id: str) -> dict[str, Any]:
    """Read-only empty/retired summary per partition."""
    return {
        partition: {
            "committed_pending": 0, "prepared_only": 0, "retired_residue": 0,
            "next_seq": 0, "cursor_last_seq": None, "cursor_last_entry_id": None,
            "invalid": None,
        }
        for partition in PARTITIONS
    }
