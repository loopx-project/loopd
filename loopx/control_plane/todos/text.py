"""Lower-level Todo text, token, status, and task-class normalization helpers."""

from __future__ import annotations

from collections.abc import Callable, Iterable
import hashlib
import json
from pathlib import Path
import re
from typing import Any, TypedDict

from ...repository_identity import normalize_repository_identity
from ..coordination.coordination_state_contract_generated import COORDINATION_STATE_CONTRACT
from .cli_constants import (
    TODO_CONTINUATION_POLICY_VALUES as TODO_CONTINUATION_POLICY_VALUES,
    TodoContinuationPolicy as TodoContinuationPolicy,
)


_READ_LEGACY_CODEC = json.loads(
    Path(__file__).with_name("read_legacy_codec.json").read_text(encoding="utf-8")
)

TODO_TASK_PATTERN = re.compile(r"^\s*[-*]\s+\[([ xX-])\]\s+(.+?)\s*$")
TODO_ACTION_KIND_PATTERN = re.compile(r"^[a-z][a-z0-9_-]{0,63}$")
TODO_TASK_DOMAIN_PATTERN = re.compile(r"^[a-z][a-z0-9_.-]{0,63}$")
TODO_ID_PATTERN = re.compile(r"^todo_[a-z0-9_-]{3,64}$")
TODO_AGENT_CLAIM_PATTERN = re.compile(r"^[a-z][a-z0-9_.:@-]{0,79}$")
TODO_CAPABILITY_PATTERN = re.compile(r"^[a-z][a-z0-9_:-]{0,63}$")
TODO_CAPABILITY_BINDING_REF_PATTERN = re.compile(
    r"^[a-z][a-z0-9_.-]{0,31}:[a-z][a-z0-9_.:-]{2,95}$"
)
TODO_REPLAN_OBLIGATION_ID_PATTERN = re.compile(r"^replan-[a-f0-9]{16}$")
TODO_EXPLORE_RESULT_NODE_REF_PATTERN = re.compile(r"^[A-Za-z][A-Za-z0-9_.:-]{0,95}$")
TODO_WRITE_SCOPE_MAX_CHARS = 160
TODO_MONITOR_METADATA_FIELDS = (
    "target_key",
    "monitor_effect_id",
    "cadence",
    "next_due_at",
    "expires_at",
    "last_checked_at",
    "result_hash",
    "consecutive_no_change",
    "material_change",
    "material_change_generation",
    "material_change_scope",
    "material_change_scope_generations",
    "max_no_change_before_replan",
    "watch_only",
)


def normalize_todo_watch_only(value: object) -> bool | None:
    if value is True or str(value or "").strip().lower() == "true":
        return True
    if value is False or str(value or "").strip().lower() == "false":
        return False
    return None


TODO_TASK_CLASS_ADVANCEMENT = "advancement_task"
TODO_TASK_CLASS_MONITOR = "continuous_monitor"
TODO_TASK_CLASS_USER_GATE = "user_gate"
TODO_TASK_CLASS_USER_ACTION = "user_action"
TODO_TASK_CLASS_BLOCKER = "blocker"
TODO_TASK_CLASS_VALUES = {
    TODO_TASK_CLASS_ADVANCEMENT,
    TODO_TASK_CLASS_MONITOR,
    TODO_TASK_CLASS_USER_GATE,
    TODO_TASK_CLASS_USER_ACTION,
    TODO_TASK_CLASS_BLOCKER,
}


def resolve_next_user_task_class(
    next_user_todo: str | None,
    next_user_task_class: str | None,
) -> str | None:
    if not next_user_todo:
        if next_user_task_class:
            raise ValueError("--next-user-task-class requires --next-user-todo")
        return None
    if not next_user_task_class:
        raise ValueError(
            "--next-user-todo requires explicit --next-user-task-class "
            "user_action|user_gate"
        )
    if next_user_task_class not in {
        TODO_TASK_CLASS_USER_GATE,
        TODO_TASK_CLASS_USER_ACTION,
    }:
        raise ValueError(
            "next_user_task_class must be one of: user_action, user_gate"
        )
    return next_user_task_class


TODO_STATUS_OPEN = "open"
TODO_STATUS_DONE = "done"
TODO_STATUS_BLOCKED = "blocked"
TODO_STATUS_DEFERRED = "deferred"
TODO_STATUS_VALUES = {
    TODO_STATUS_OPEN,
    TODO_STATUS_DONE,
    TODO_STATUS_BLOCKED,
    TODO_STATUS_DEFERRED,
}
TODO_TERMINAL_STATUS_VALUES = {TODO_STATUS_DONE, TODO_STATUS_DEFERRED}
TODO_LEGACY_TERMINAL_STATUS_VALUES = {"completed", "closed", "archived"}

TODO_ACTION_KIND_ADVANCEMENT_VALUES = set(_READ_LEGACY_CODEC["advancement_actions"])
TODO_ACTION_KIND_MONITOR_VALUES = set(_READ_LEGACY_CODEC["monitor_actions"])


TODO_REMOVED_REVIEW_CONTINUATION_POLICY_VALUES = {
    "primary_review",
    "review_handoff",
}


TODO_HARD_MONITOR_PATTERNS = tuple(
    re.compile(pattern) for pattern in _READ_LEGACY_CODEC["TODO_HARD_MONITOR_PATTERNS"]
)
TODO_ADVANCEMENT_OVERRIDE_PATTERNS = tuple(
    re.compile(pattern)
    for pattern in _READ_LEGACY_CODEC["TODO_ADVANCEMENT_OVERRIDE_PATTERNS"]
)
TODO_BLOCKED_MONITOR_PATTERNS = tuple(
    re.compile(pattern)
    for pattern in _READ_LEGACY_CODEC["TODO_BLOCKED_MONITOR_PATTERNS"]
)
TODO_MONITOR_PATTERNS = tuple(
    re.compile(pattern) for pattern in _READ_LEGACY_CODEC["TODO_MONITOR_PATTERNS"]
)
TODO_ADVANCEMENT_PATTERNS = tuple(
    re.compile(pattern) for pattern in _READ_LEGACY_CODEC["TODO_ADVANCEMENT_PATTERNS"]
)

NEXT_ACTION_HARD_MONITOR_PATTERNS = (
    re.compile(r"(?i)\bdo not\b.*\b(?:launch|run|execute|start)\b.*\buntil\b"),
    re.compile(
        r"(?i)\b(?:waiting|blocked|gated)\b.*\b(?:owner|user|credential|approval|prerequisite|evidence)\b"
    ),
)
NEXT_ACTION_ADVANCEMENT_HINT_PATTERNS = (
    re.compile(r"(?i)\bplanning/self[- ]?repair\b"),
    re.compile(r"(?i)\bplanning[- ]?self[- ]?repair\b"),
    re.compile(r"(?i)\bself[- ]?repair capability\b"),
    re.compile(r"(?i)\badvance(?:ment)?[- ]class\b"),
    re.compile(r"(?i)\badvance primary backlog\b"),
    re.compile(r"(?i)\bnext eligible advancement turn\b"),
    re.compile(r"(?i)\bpackage\b.*\b(?:adapter|contract|artifact)\b"),
    re.compile(r"(?i)\bselect\b.*\b(?:task|validation hypothesis|validation step)\b"),
    re.compile(
        r"(?i)\b(?:local-material-ready|material-ready)\b.*\b(?:task|run|validation)\b"
    ),
    re.compile(r"(?i)\b(?:run|test)\b.*\bvalidation hypothesis\b"),
    re.compile(
        r"(?i)\b(?:collect|aggregate|generate|produce|materialize)\b.*\b(?:then|and)\b.*\b"
        r"(?:run|rerun|repeat|rebuild|score|scorer|gate|eval|evaluate|validate)\b"
    ),
    re.compile(
        r"(?i)(?:^|[.;:：]\s*)(?:run|execute|test|validate|rebuild|compare|implement|fix|"
        r"write|package|collect|aggregate|generate|produce|materialize|rerun|repeat|"
        r"eval|evaluate|score)\b"
    ),
)


def compact_todo_text(value: object) -> str:
    return " ".join(str(value or "").strip().split())


def normalize_new_todo(text: str) -> str:
    if not isinstance(text, str):
        raise TypeError("todo text must be a string")
    compact = " ".join(text.strip().split())
    if not compact:
        raise ValueError("todo text must not be empty")
    return compact


_TODO_PRIORITY_CONTRACT = COORDINATION_STATE_CONTRACT["todo_priority"]
_TODO_PRIORITIES = tuple(_TODO_PRIORITY_CONTRACT["values"])
_TODO_LEGACY_PREFIX_RE = re.compile(_TODO_PRIORITY_CONTRACT["legacy_prefix_pattern"], re.IGNORECASE)
_TODO_LEGACY_LABEL_RE = re.compile(_TODO_PRIORITY_CONTRACT["legacy_label_pattern"], re.IGNORECASE)


def _normalize_todo_priority_value(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or value.strip().upper() not in _TODO_PRIORITIES:
        raise ValueError("priority must be P0, P1, P2, P3, P4 or null")
    return value.strip().upper()


def _legacy_todo_priority(text: str) -> tuple[str | None, str]:
    matched = _TODO_LEGACY_PREFIX_RE.search(text)
    if not matched:
        return None, text
    label_match = _TODO_LEGACY_LABEL_RE.search(matched.group(1))
    return (label_match.group(1).upper() if label_match else None), matched.group(2).strip()


def _read_todo_priority_value(todo: dict[str, Any]) -> str | None:
    if "priority" in todo:
        raw = todo["priority"]
        if not isinstance(raw, str):
            return None
        matched = _TODO_LEGACY_LABEL_RE.search(raw.strip())
        return matched.group(1).upper() if matched else None
    raw_text = todo.get("text") if todo.get("text") is not None else todo.get("title")
    return _legacy_todo_priority("" if raw_text is None else str(raw_text))[0]


def plan_todo_priority(
    todo: dict[str, Any], intent: dict[str, Any], *, create: bool = False,
) -> dict[str, Any]:
    if not isinstance(todo, dict) or not isinstance(intent, dict):
        raise ValueError("Todo priority plan requires todo and intent objects")
    if create:
        default_priority = (
            "P0"
            if intent.get("task_class") in {"user_gate", "blocker"} or intent.get("status") == "blocked"
            else "P1"
        )
        todo = {"priority": default_priority}
    has_priority = "priority" in intent
    if intent.get("clear_priority") is not None and not isinstance(intent.get("clear_priority"), bool):
        raise ValueError("clear_priority must be a boolean")
    if has_priority and intent.get("clear_priority") is True:
        raise ValueError("provide either priority or clear_priority, not both")
    has_text = "text" in intent
    if not has_text and not has_priority and intent.get("clear_priority") is not True:
        return {}
    raw_text = intent.get("text") if has_text else todo.get("text")
    if not isinstance(raw_text, str) or not compact_todo_text(raw_text):
        raise ValueError("todo text must not be empty")
    parsed_priority, parsed_title = _legacy_todo_priority(compact_todo_text(raw_text))
    if has_priority:
        declared: Any = _normalize_todo_priority_value(intent["priority"])
        has_declared = True
    elif intent.get("clear_priority") is True:
        declared = None
        has_declared = True
    else:
        declared = None
        has_declared = False
    if has_text and has_declared and parsed_priority is not None and parsed_priority != declared:
        raise ValueError("priority conflicts with the legacy text prefix; remove the prefix")
    if has_declared:
        priority = declared
    elif has_text and parsed_priority is not None:
        priority = parsed_priority
    else:
        priority = _read_todo_priority_value(todo)
    return {
        "text": parsed_title if priority is None else f"[{priority}] {parsed_title}",
        "title": parsed_title,
        "priority": priority,
    }


def _match_token(
    value: object,
    pattern: re.Pattern[str],
    *,
    lower: bool = True,
    full: bool = False,
) -> str | None:
    candidate = str(value or "").strip()
    if lower:
        candidate = candidate.lower()
    if not candidate:
        return None
    matched = pattern.fullmatch(candidate) if full else pattern.match(candidate)
    return candidate if matched else None


def _choice_token(value: object, choices: set[str] | frozenset[str]) -> str | None:
    candidate = str(value or "").strip().lower()
    return candidate if candidate in choices else None


def _split_delimited_items(value: object, *, split_regex: bool = True) -> list[object]:
    if value is None:
        return []
    if isinstance(value, (list, tuple, set)):
        return list(value)
    if split_regex:
        return list(re.split(r"[,;|]", str(value or "")))
    if isinstance(value, str):
        return list(value.split(","))
    return [value]


def _dedupe_normalized(
    raw_items: Iterable[object],
    normalize: Callable[[object], str | None],
) -> list[str]:
    seen: set[str] = set()
    items: list[str] = []
    for raw in raw_items:
        item = normalize(raw)
        if item and item not in seen:
            seen.add(item)
            items.append(item)
    return items


def normalize_todo_action_kind(value: object) -> str | None:
    return _match_token(value, TODO_ACTION_KIND_PATTERN)


def normalize_todo_task_domain(value: object) -> str | None:
    return _match_token(value, TODO_TASK_DOMAIN_PATTERN, full=True)


def normalize_todo_replan_obligation_id(value: object) -> str | None:
    return _match_token(value, TODO_REPLAN_OBLIGATION_ID_PATTERN, lower=False, full=True)


def normalize_todo_capability_binding_ref(value: object) -> str | None:
    return _match_token(value, TODO_CAPABILITY_BINDING_REF_PATTERN, full=True)


def normalize_todo_task_repository(value: object) -> str | None:
    candidate = str(value or "").strip()
    if not candidate:
        return None
    try:
        return normalize_repository_identity(candidate)
    except ValueError:
        return None


def normalize_todo_continuation_policy(value: object) -> str | None:
    return _choice_token(value, TODO_CONTINUATION_POLICY_VALUES)


def normalize_removed_todo_continuation_policy(value: object) -> str | None:
    return _choice_token(value, TODO_REMOVED_REVIEW_CONTINUATION_POLICY_VALUES)


def normalize_todo_claimed_by(value: object) -> str | None:
    candidate = compact_todo_text(value).lower().replace(" ", "-")
    return candidate if candidate and TODO_AGENT_CLAIM_PATTERN.match(candidate) else None


def normalize_todo_blocks_agent(value: object) -> str | None:
    return normalize_todo_claimed_by(value)


def normalize_todo_bound_agent(value: object) -> str | None:
    return normalize_todo_claimed_by(value)


def normalize_todo_goal_bound(value: object) -> bool | None:
    return normalize_todo_global_gate(value)


def _normalize_todo_excluded_agents(
    value: object,
    *,
    strict: bool,
    field: str = "excluded_agents",
) -> list[str]:
    normalized: set[str] = set()
    for candidate in _split_delimited_items(value, split_regex=False):
        agent_id = normalize_todo_claimed_by(candidate)
        if not agent_id:
            if strict:
                raise ValueError(
                    f"{field} must contain public-safe agent tokens such as codex-side-bypass"
                )
            continue
        normalized.add(agent_id)
    return sorted(normalized)


def normalize_todo_excluded_agents(value: object) -> list[str]:
    return _normalize_todo_excluded_agents(value, strict=False)


def require_todo_excluded_agents(
    value: object,
    *,
    field: str = "excluded_agents",
) -> list[str]:
    return _normalize_todo_excluded_agents(value, strict=True, field=field)


def normalize_todo_global_gate(value: object) -> bool | None:
    if isinstance(value, bool):
        return value
    candidate = compact_todo_text(value).lower()
    if candidate in {"1", "true", "yes", "y", "global_gate", "global-gate"}:
        return True
    if candidate in {"0", "false", "no", "n"}:
        return False
    return None


def normalize_todo_id(value: object) -> str | None:
    return _match_token(value, TODO_ID_PATTERN)


def normalize_todo_id_list(value: object) -> list[str]:
    if value is None:
        return []
    raw_values = value if isinstance(value, (list, tuple, set)) else [value]
    todo_ids: list[str] = []
    for raw_value in raw_values:
        for match in re.findall(r"\btodo_[A-Za-z0-9_-]+\b", str(raw_value or "")):
            todo_id = normalize_todo_id(match)
            if todo_id and todo_id not in todo_ids:
                todo_ids.append(todo_id)
        todo_id = normalize_todo_id(raw_value)
        if todo_id and todo_id not in todo_ids:
            todo_ids.append(todo_id)
    return todo_ids


def merge_todo_id_lists(*values: object) -> list[str]:
    todo_ids: list[str] = []
    for value in values:
        for todo_id in normalize_todo_id_list(value):
            if todo_id not in todo_ids:
                todo_ids.append(todo_id)
    return todo_ids


def _normalize_single_write_scope(raw: object) -> str | None:
    scope = compact_todo_text(raw)
    if (
        not scope
        or len(scope) > TODO_WRITE_SCOPE_MAX_CHARS
        or scope.startswith(("/", "~"))
        or ".." in scope.split("/")
        or re.search(r"[\s<>]", scope)
    ):
        return None
    return scope


def _normalize_single_capability(raw: object) -> str | None:
    capability = compact_todo_text(raw).lower().replace("-", "_").replace(" ", "_")
    return capability if capability and TODO_CAPABILITY_PATTERN.match(capability) else None


def _normalize_single_explore_ref(raw: object) -> str | None:
    ref = compact_todo_text(raw)
    return ref if ref and TODO_EXPLORE_RESULT_NODE_REF_PATTERN.match(ref) else None


def normalize_required_write_scopes(value: object) -> list[str]:
    return _dedupe_normalized(_split_delimited_items(value), _normalize_single_write_scope)


def normalize_required_capabilities(value: object) -> list[str]:
    return _dedupe_normalized(_split_delimited_items(value), _normalize_single_capability)


def normalize_target_capabilities(value: object) -> list[str]:
    return normalize_required_capabilities(value)


def normalize_explore_result_node_refs(value: object) -> list[str]:
    """Normalize explicit public-safe Explore node ids attached to a todo."""

    return _dedupe_normalized(_split_delimited_items(value), _normalize_single_explore_ref)


class ReplanSuccessorSemanticBinding(TypedDict, total=False):
    action_kind: str
    target_key: str
    explore_result_node_refs: list[str]


def replan_successor_semantic_binding(
    *,
    action_kind: object,
    target_key: object,
    explore_result_node_refs: object,
) -> ReplanSuccessorSemanticBinding | None:
    """Return the typed executable identity of a replan successor.

    An obligation id establishes causality, but it does not turn a planning
    instruction into executable work.  A successor also needs an explicit
    action and at least one stable target identity.
    """

    safe_action_kind = normalize_todo_action_kind(action_kind)
    safe_target_key = compact_todo_text(target_key) or None
    safe_explore_refs = normalize_explore_result_node_refs(
        explore_result_node_refs
    )
    if not safe_action_kind or not (safe_target_key or safe_explore_refs):
        return None
    binding: ReplanSuccessorSemanticBinding = {"action_kind": safe_action_kind}
    if safe_target_key:
        binding["target_key"] = safe_target_key
    if safe_explore_refs:
        binding["explore_result_node_refs"] = safe_explore_refs
    return binding


def build_todo_id(
    *,
    role: object,
    source_section: object,
    index: object,
    text: object,
) -> str:
    identity = "|".join(
        str(part or "") for part in (role, source_section, index, compact_todo_text(text))
    )
    return f"todo_{hashlib.sha1(identity.encode('utf-8')).hexdigest()[:12]}"


def normalize_explicit_todo_task_class(value: object) -> str | None:
    return _choice_token(value, TODO_TASK_CLASS_VALUES)


def normalize_todo_status(value: object) -> str | None:
    return _choice_token(value, TODO_STATUS_VALUES)


def normalize_todo_role(value: object) -> str | None:
    return _choice_token(value, {"user", "agent"})


def todo_done_for_status(status: object) -> bool:
    return normalize_todo_status(status) in TODO_TERMINAL_STATUS_VALUES


def todo_terminal_for_status(status: object) -> bool:
    candidate = str(status or "").strip().lower()
    return (
        normalize_todo_status(candidate) in TODO_TERMINAL_STATUS_VALUES
        or candidate in TODO_LEGACY_TERMINAL_STATUS_VALUES
    )


def todo_status_from_marker(marker: object) -> str:
    candidate = str(marker or "").strip().lower()
    if candidate == "x":
        return TODO_STATUS_DONE
    if candidate == "-":
        return TODO_STATUS_DEFERRED
    return TODO_STATUS_OPEN


def todo_marker_for_status(status: object) -> str:
    normalized = normalize_todo_status(status) or TODO_STATUS_OPEN
    if normalized == TODO_STATUS_DEFERRED:
        return "-"
    if normalized == TODO_STATUS_DONE:
        return "x"
    return " "


_TODO_TEXT_CLASS_RULES: tuple[tuple[tuple[re.Pattern[str], ...], str], ...] = (
    (TODO_HARD_MONITOR_PATTERNS, TODO_TASK_CLASS_MONITOR),
    (TODO_ADVANCEMENT_OVERRIDE_PATTERNS, TODO_TASK_CLASS_ADVANCEMENT),
    (TODO_BLOCKED_MONITOR_PATTERNS, TODO_TASK_CLASS_MONITOR),
    (TODO_MONITOR_PATTERNS, TODO_TASK_CLASS_MONITOR),
    (TODO_ADVANCEMENT_PATTERNS, TODO_TASK_CLASS_ADVANCEMENT),
)


def todo_task_class_for_text(text: str) -> str:
    compact = compact_todo_text(text)
    for patterns, task_class in _TODO_TEXT_CLASS_RULES:
        if any(pattern.search(compact) for pattern in patterns):
            return task_class
    return TODO_TASK_CLASS_ADVANCEMENT


def normalize_todo_task_class(
    value: object, *, text: str, action_kind: object = None
) -> str:
    candidate = normalize_explicit_todo_task_class(value)
    if candidate:
        return candidate
    normalized_action_kind = normalize_todo_action_kind(action_kind)
    if normalized_action_kind in TODO_ACTION_KIND_ADVANCEMENT_VALUES:
        return TODO_TASK_CLASS_ADVANCEMENT
    if normalized_action_kind in TODO_ACTION_KIND_MONITOR_VALUES:
        return TODO_TASK_CLASS_MONITOR
    return todo_task_class_for_text(text)


def next_action_requires_advancement_text(text: str) -> bool:
    compact = compact_todo_text(text)
    if not compact:
        return False
    if any(pattern.search(compact) for pattern in NEXT_ACTION_HARD_MONITOR_PATTERNS):
        return False
    return any(pattern.search(compact) for pattern in NEXT_ACTION_ADVANCEMENT_HINT_PATTERNS)
