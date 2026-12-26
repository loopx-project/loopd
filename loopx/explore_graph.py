"""Compatibility adapters for the typed Explore Harness mode owner."""

from __future__ import annotations

from collections.abc import Mapping
from functools import lru_cache
from typing import Any

_EXPLORE_MODES = ("off", "evidence", "planning")


def _require_mode(value: Any) -> str:
    if not isinstance(value, str) or value not in _EXPLORE_MODES:
        raise ValueError("explore_mode must be off, evidence or planning")
    return value


@lru_cache(maxsize=4)
def _resolve(evidence: bool, planning: bool) -> dict[str, Any]:
    planning_enabled = planning is True
    evidence_enabled = evidence is True or planning_enabled
    return {
        "mode": "planning" if planning_enabled else ("evidence" if evidence_enabled else "off"),
        "evidence_enabled": evidence_enabled,
        "planning_enabled": planning_enabled,
    }


def explore_configuration(graph: Any, harness: Any = None) -> dict[str, Any]:
    graph = graph if isinstance(graph, Mapping) else {}
    harness = harness if isinstance(harness, Mapping) else {}
    return dict(_resolve(graph.get("enabled") is True, harness.get("enabled") is True))


def compact_explore_graph_policy(value: Any, harness: Any = None) -> dict[str, bool]:
    """Graph is the evidence layer, including for legacy planning-only policies."""
    return {"enabled": explore_configuration(value, harness)["evidence_enabled"]}


def plan_explore_configuration(
    current: Mapping[str, Any], changes: Mapping[str, Any]
) -> dict[str, Any]:
    desired = changes.get("mode")
    graph = changes.get("evidence_enabled")
    harness = changes.get("planning_enabled")
    if desired is not None and (graph is not None or harness is not None):
        raise ValueError("Use --explore-mode or legacy Explore flags, not both")
    if desired is not None:
        selected = _require_mode(desired)
        return {
            "mode": selected,
            "evidence_enabled": selected != "off",
            "planning_enabled": selected == "planning",
        }
    for value in (graph, harness):
        if value is not None and not isinstance(value, bool):
            raise ValueError("Explore enable flags must be boolean")
    planning = harness if harness is not None else (current.get("planning_enabled") is True)
    if graph is False and planning:
        raise ValueError(
            "Explore planning requires its evidence graph; use --explore-mode off to "
            "disable both, or --explore-mode evidence to keep evidence only"
        )
    evidence = graph if graph is not None else (current.get("evidence_enabled") is True)
    return dict(_resolve(evidence, planning))
