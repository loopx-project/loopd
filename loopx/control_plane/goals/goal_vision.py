from __future__ import annotations

from collections.abc import Mapping, Sequence
from enum import Enum
import json
from pathlib import Path
import re
from typing import Any, NoReturn, cast

from ..effect_runtime import EffectRuntimeRejected, effect_runtime_result
from ..runtime.time import chronology_key
from .goal_vision_read_model import latest_agent_vision_from_runs

VISION_CHECKPOINT_SCHEMA_VERSION = "vision_checkpoint_v0"
VISION_REFRESH_REQUEST_SCHEMA = "loopx_vision_refresh_request_v0"
VISION_REFRESH_PREPARED_SCHEMA_VERSION = "vision_refresh_prepared_v0"
VISION_CHECKPOINT_REQUEST_SCHEMA = VISION_REFRESH_REQUEST_SCHEMA
GOAL_VISION_BUDGET_ERROR = "vision_budget_exceeded"
_VISION_BUDGET_MESSAGE = re.compile(
    r"^vision_budget_exceeded: (?P<field>.+) uses (?P<used>\d+) chars; limit is (?P<limit>\d+)"
)
_VISION_BUDGET_SUGGESTION_MARKER = "; suggested compact value: "


class GoalVisionBudgetError(ValueError):
    """A typed compatibility error for TypeScript-owned Vision budgets."""

    def __init__(
        self, *, field: str, used: int, limit: int,
        suggestion: str | None = None, message: str | None = None,
    ) -> None:
        self.field = field
        self.used = used
        self.limit = limit
        self.suggestion = suggestion
        super().__init__(
            message or f"{GOAL_VISION_BUDGET_ERROR}: {field} uses {used} chars; "
            f"limit is {limit}; shorten one or more vision fields before retrying"
        )


def _raise_vision_rejection(exc: EffectRuntimeRejected) -> NoReturn:
    message = "\n".join((str(exc), *exc.details))
    if exc.diagnostic_code == GOAL_VISION_BUDGET_ERROR:
        matched = _VISION_BUDGET_MESSAGE.match(message)
        if matched:
            suggestion = None
            prefix = matched.group(0) + _VISION_BUDGET_SUGGESTION_MARKER
            if message.startswith(prefix):
                try:
                    candidate = json.loads(message[len(prefix):].split("\n", 1)[0])
                except json.JSONDecodeError:
                    candidate = None
                if isinstance(candidate, str):
                    suggestion = candidate
            raise GoalVisionBudgetError(
                field=matched.group("field"), used=int(matched.group("used")),
                limit=int(matched.group("limit")), suggestion=suggestion, message=message,
            ) from None
    raise ValueError(message) from None


def vision_writeback_history(
    runs: Sequence[Mapping[str, object]], *, goal_id: str, agent_id: str, goal_ref: Mapping[str, object] | None,
) -> tuple[list[dict[str, object]], dict[str, Any] | None]:
    """Use the same source order and ownership for the read and the refresh."""
    newest = [dict(row) for _, row in sorted(
        enumerate(runs), key=lambda item: (*chronology_key(item[1].get("generated_at")), item[0]), reverse=True,
    )]
    for row in newest:
        if row.get("goal_ref") != goal_ref or (goal_ref is None and "goal_ref" in row):
            continue
        vision = row.get("agent_vision")
        if not isinstance(vision, dict):
            continue
        if any(source.get("goal_id", goal_id) != goal_id for source in (row, vision)):
            continue
        actors = [source.get("agent_id") for source in (row, vision) if source.get("agent_id") is not None]
        if not actors or any(actor != agent_id for actor in actors):
            continue
        baseline = latest_agent_vision_from_runs([row], goal_id=goal_id, agent_id=agent_id)
        if baseline is not None:
            return newest, baseline
    return newest, None


def prepare_vision_refresh(
    packet: dict[str, Any], *, goal_id: str, agent_id: str | None,
    existing_agent_vision: dict[str, Any] | None, merge_patch: bool,
    require_path_delta_for_durable_change: bool,
) -> dict[str, Any]:
    """Run the TS-owned Vision preflight before semantic-replan qualification."""
    try:
        result = effect_runtime_result("goal.vision_checkpoint.evaluate", {
            "schema_version": VISION_REFRESH_REQUEST_SCHEMA, "phase": "prepare",
            "goal_id": goal_id, "agent_id": agent_id, "agent_vision_packet": packet,
            "existing_agent_vision": existing_agent_vision, "merge_patch": bool(merge_patch),
            "require_path_delta_for_durable_change": bool(require_path_delta_for_durable_change),
        })
    except EffectRuntimeRejected as exc:
        _raise_vision_rejection(exc)
    if not isinstance(result, dict):
        raise RuntimeError("TypeScript Vision prepared result must be an object")
    av = result.get("agent_vision")
    if (
        result.get("schema_version") != VISION_REFRESH_PREPARED_SCHEMA_VERSION
        or not isinstance(av, dict)
        or av.get("schema_version") != "goal_vision_replan_contract_v0"
        or not all(isinstance(av.get(k), str) for k in ("goal_id", "agent_id", "state"))
        or not all(isinstance(av.get(k), dict) for k in ("vision_patch", "vision_budget", "validation"))
        or not isinstance(av.get("todo_delta"), list)
    ):
        raise RuntimeError("TypeScript Vision prepared result shape mismatch")
    return av


def build_vision_checkpoint(
    *, agent_id: str | None, agent_vision: dict[str, Any] | None,
    existing_agent_vision: dict[str, Any] | None, vision_unchanged_reason: str | None,
    delivery_outcome: str | None, active_state_next_action_update: dict[str, Any] | None,
    delivery_boundary: str | None = None, todo_id: str | None = None,
    completion_todo_id: str | None = None, autonomous_replan_recorded: bool = False,
    blocked_retry: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Finalize the TS-owned Vision transaction after replan qualification."""
    try:
        result = effect_runtime_result("goal.vision_checkpoint.evaluate", {
            "schema_version": VISION_REFRESH_REQUEST_SCHEMA, "phase": "finalize",
            "agent_id": agent_id, "agent_vision": agent_vision,
            "existing_agent_vision": existing_agent_vision,
            "vision_unchanged_reason": vision_unchanged_reason,
            "delivery_outcome": delivery_outcome,
            "active_state_next_action_would_update": bool(
                active_state_next_action_update and active_state_next_action_update.get("would_update")
            ),
            "delivery_boundary": delivery_boundary, "todo_id": todo_id,
            "completion_todo_id": completion_todo_id,
            "autonomous_replan_recorded": bool(autonomous_replan_recorded),
            "blocked_retry": blocked_retry,
        })
    except EffectRuntimeRejected as exc:
        _raise_vision_rejection(exc)
    if not isinstance(result, dict):
        raise RuntimeError("TypeScript vision checkpoint result must be an object")
    if (
        result.get("schema_version") != VISION_CHECKPOINT_SCHEMA_VERSION
        or result.get("decision") not in {"patched", "unchanged_with_reason", "missing_required", "not_required"}
        or not isinstance(result.get("required"), bool) or not isinstance(result.get("satisfied"), bool)
        or not isinstance(result.get("triggers"), list) or not isinstance(result.get("delivery_boundary"), str)
    ):
        raise RuntimeError("TypeScript vision checkpoint result shape mismatch")
    cb = result.get("continuity_basis")
    if cb is not None and not (
        isinstance(cb, dict) and cb.get("kind") == "existing_vision_unchanged"
        and isinstance(cb.get("vision_generated_at"), str) and cb["vision_generated_at"].strip()
    ):
        raise RuntimeError("TypeScript vision checkpoint result shape mismatch")
    return result

GOAL_VISION_PACKET_COMPACT_METHOD = "goal.vision_packet.compact"
GOAL_VISION_PACKET_COMPACT_REQUEST_SCHEMA = "goal_vision_packet_compact_request_v0"
GOAL_VISION_PACKET_COMPACT_RESULT_SCHEMA = "goal_vision_packet_compact_result_v0"

GOAL_VISION_REPLAN_SCHEMA_VERSION = "goal_vision_replan_contract_v0"
GOAL_PATH_DELTA_SCHEMA_VERSION = "goal_path_delta_v0"
GOAL_VISION_TOTAL_LIMIT = 1800


GOAL_VISION_FIELD_LIMITS: dict[str, int] = {
    "vision_summary": 420,
    "role_scope": 280,
    "acceptance_summary": 420,
    "advancement_policy": 32,
    "replan_trigger_summary": 240,
    "dreaming_policy": 240,
    "last_patch_summary": 240,
}
GOAL_PATH_DELTA_OUTCOMES = frozenset(
    {"continue", "replan", "wait", "no_change", "ask_human", "stop"}
)
GOAL_PATH_DELTA_SCALAR_LIMITS: dict[str, int] = {
    "prior_assumption": 320,
    "observed_reality": 320,
    "reentry_condition": 180,
}
GOAL_PATH_DELTA_LIST_LIMITS: dict[str, tuple[int, int]] = {
    "retained": (3, 120),
    "changed": (3, 120),
    "stopped": (3, 120),
    "unresolved_questions": (2, 140),
    "evidence_refs": (4, 140),
}
GOAL_VISION_BUDGET_COMPACT_FIELDS = (
    "schema_version",
    "status",
    "field_usage",
    "total_limit",
    "total_usage",
)
# Mirrors the TS-owned prepare contract for bounded typed fallback
# declarations so compaction cannot drop a declared fallback direction.
GOAL_VISION_FALLBACK_DECLARATION_ENTRY_LIMIT = 4
GOAL_VISION_FALLBACK_DECLARATION_ID_LIMIT = 120
GOAL_VISION_FALLBACK_DECLARATION_FIELDS = ("target_todo_id", "successor_todo_id")


def _wire_value(value: Any) -> Any:
    if isinstance(value, Enum):
        return _wire_value(value.value)
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, Mapping):
        return {str(key): _wire_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_wire_value(item) for item in value]
    return value


def compact_goal_vision_packet(value: Any) -> dict[str, Any] | None:
    """Return the public read-path shape of an agent goal-vision packet."""
    if not isinstance(value, dict):
        return None
    response = effect_runtime_result(
        GOAL_VISION_PACKET_COMPACT_METHOD,
        {
            "schema_version": GOAL_VISION_PACKET_COMPACT_REQUEST_SCHEMA,
            "packet": _wire_value(value),
        },
    )
    if (
        not isinstance(response, Mapping)
        or response.get("schema_version") != GOAL_VISION_PACKET_COMPACT_RESULT_SCHEMA
    ):
        raise RuntimeError(
            "TypeScript goal.vision_packet.compact returned an invalid response"
        )
    packet = response.get("packet")
    return cast(dict[str, Any], packet) if isinstance(packet, dict) else None


def normalize_goal_vision_packet(
    packet: dict[str, Any],
    *,
    goal_id: str,
    agent_id: str | None,
) -> dict[str, Any]:
    return prepare_vision_refresh(
        packet,
        goal_id=goal_id,
        agent_id=agent_id,
        existing_agent_vision=None,
        merge_patch=False,
        require_path_delta_for_durable_change=False,
    )
