from __future__ import annotations

from collections.abc import Callable, Mapping
from importlib import import_module
from pathlib import Path
from typing import Any

from .contract import MachineConfigurationNamespace, MachineConfigurationRegistry

_BUILTIN_NAMESPACES = (
    (
        "context_delivery",
        "loopx.capabilities.machine_configuration.context_delivery",
        "context_delivery_machine_configuration_namespace",
    ),
    (
        "explore_harness",
        "loopx.capabilities.explore.machine_defaults",
        "explore_machine_configuration_namespace",
    ),
    (
        "goal_storage",
        "loopx.capabilities.machine_configuration.goal_storage",
        "goal_storage_machine_configuration_namespace",
    ),
    (
        "goal_closeout",
        "loopx.capabilities.goal_closeout.machine_defaults",
        "goal_closeout_machine_configuration_namespace",
    ),
    (
        "turn_memory",
        "loopx.capabilities.turn_memory.contract",
        "turn_memory_machine_configuration_namespace",
    ),
    (
        "todo_replan_cadence",
        "loopx.capabilities.todo_replan_cadence.machine_defaults",
        "todo_replan_cadence_machine_configuration_namespace",
    ),
    (
        "verify_tree_packs",
        "loopx.capabilities.machine_configuration.verify_tree_config",
        "verify_tree_packs_machine_configuration_namespace",
    ),
)


def _owner(module: str, factory: str) -> Callable[[], MachineConfigurationNamespace]:
    def load() -> MachineConfigurationNamespace:
        contract: MachineConfigurationNamespace = getattr(
            import_module(module), factory
        )()
        return contract

    return load


def build_builtin_machine_configuration_registry() -> MachineConfigurationRegistry:
    from .compaction_memory import normalize_compaction_memory

    registry = MachineConfigurationRegistry()
    registry.register_retired("compaction_memory", normalize_compaction_memory)
    for namespace, module, factory in _BUILTIN_NAMESPACES:
        registry.register_deferred(namespace, _owner(module, factory))
    return registry


def read_builtin_goal_machine_configuration(runtime_root: Path) -> dict[str, Any] | None:
    """Read the owners composed by project_goal_with_builtin_machine_configuration."""
    from .store import read_machine_configuration

    return read_machine_configuration(
        runtime_root,
        registry=build_builtin_machine_configuration_registry(),
        namespace_ids=("explore_harness", "todo_replan_cadence"),
    )


def project_goal_with_builtin_machine_configuration(
    goal: Mapping[str, Any],
    machine_configuration: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Compose capability-owned live defaults into one read-only Goal projection."""
    from ..explore.machine_defaults import apply_explore_machine_default
    from ..todo_replan_cadence.machine_defaults import (
        apply_todo_replan_cadence_machine_default,
    )

    goal = apply_explore_machine_default(goal, machine_configuration)
    return dict(apply_todo_replan_cadence_machine_default(goal, machine_configuration))


def builtin_machine_inheritable_goal_overrides(
    goal: Mapping[str, Any],
) -> dict[str, dict[str, Any]]:
    """Project explicit Goal values for capabilities with live machine defaults."""
    from ..explore.machine_defaults import configuration_summary as explore_summary
    from ..todo_replan_cadence.goal_configuration import (
        configuration_summary as cadence_summary,
    )

    summaries = {
        "explore_harness": explore_summary(goal),
        "todo_replan_cadence": cadence_summary(goal),
    }
    return {
        capability_id: summary
        for capability_id, summary in summaries.items()
        if summary is not None
    }


__all__ = [
    "build_builtin_machine_configuration_registry",
    "read_builtin_goal_machine_configuration",
    "builtin_machine_inheritable_goal_overrides",
    "project_goal_with_builtin_machine_configuration",
]
