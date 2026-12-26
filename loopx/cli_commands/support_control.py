from __future__ import annotations

import argparse
from collections.abc import Callable
from importlib import import_module
from pathlib import Path
from typing import Any

_LAZY_IMPORTS: dict[str, tuple[str, str]] = {
    "_handle_registry_inspection_command": (
        "..cli_runtime",
        "_handle_registry_inspection_command",
    ),
    "_register_registry_inspection_commands": (
        "..cli_runtime",
        "_register_registry_inspection_commands",
    ),
    "render_heartbeat_pre_quota_markdown": (
        "..heartbeat_prequota",
        "render_heartbeat_pre_quota_markdown",
    ),
    "run_heartbeat_pre_quota": ("..heartbeat_prequota", "run_heartbeat_pre_quota"),
    "inspect_registry": ("..registry", "inspect_registry"),
    "inspect_registry_boundary": ("..registry", "inspect_registry_boundary"),
    "render_registry_boundary_markdown": (
        "..registry",
        "render_registry_boundary_markdown",
    ),
    "render_registry_markdown": ("..registry", "render_registry_markdown"),
    "handle_backup_state_command": (
        ".support_control_backup",
        "handle_backup_state_command",
    ),
    "register_backup_state_command": (
        ".support_control_backup",
        "register_backup_state_command",
    ),
    "register_heartbeat_control_commands": (
        ".support_control_heartbeat_registration",
        "register_heartbeat_control_commands",
    ),
    "explicit_global_registry": (
        ".support_control_registry",
        "explicit_global_registry",
    ),
    "SUPERVISOR_CONTROL_COMMANDS": (
        ".support_control_supervisor",
        "SUPERVISOR_CONTROL_COMMANDS",
    ),
    "handle_supervisor_control_command": (
        ".support_control_supervisor",
        "handle_supervisor_control_command",
    ),
    "register_supervisor_control_commands": (
        ".support_control_supervisor",
        "register_supervisor_control_commands",
    ),
    "UPDATE_CONTROL_COMMANDS": (
        ".support_control_update",
        "UPDATE_CONTROL_COMMANDS",
    ),
    "handle_update_command": (".support_control_update", "handle_update_command"),
    "register_update_command": (".support_control_update", "register_update_command"),
}


def _resolve(name: str) -> Any:
    if name in globals():
        return globals()[name]
    module_name, attr_name = _LAZY_IMPORTS[name]
    return getattr(import_module(module_name, __package__), attr_name)


def __getattr__(name: str) -> Any:
    if name in _LAZY_IMPORTS:
        return _resolve(name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


PrintPayload = Callable[
    [dict[str, object], str, Callable[[dict[str, object]], str]],
    None,
]
FormatSelector = Callable[..., str]
AddFormat = Callable[[argparse.ArgumentParser], None]

_SUPERVISOR_CONTROL_COMMANDS = frozenset({
    "supervisor-event",
    "supervisor-observe",
    "supervisor-prompt",
})
_UPDATE_CONTROL_COMMANDS = frozenset({"update", "upgrade"})

SUPPORT_CONTROL_COMMANDS = {
    "configuration-backup",
    "automation-prompts",
    "backup-state",
    "heartbeat-prequota",
    "update",
    "upgrade",
    "registry",
    "registry-boundary",
} | _SUPERVISOR_CONTROL_COMMANDS


def register_support_control_commands(
    subparsers: argparse._SubParsersAction,
    add_subcommand_format: AddFormat,
) -> None:
    from .automation_prompts import register_automation_prompts

    register_automation_prompts(subparsers, add_subcommand_format)
    _resolve("register_backup_state_command")(subparsers, add_subcommand_format)
    from .configuration_backup import register_configuration_backup

    register_configuration_backup(subparsers, add_subcommand_format)
    _resolve("register_heartbeat_control_commands")(subparsers, add_subcommand_format)
    _resolve("register_supervisor_control_commands")(subparsers, add_subcommand_format)
    _resolve("register_update_command")(subparsers, add_subcommand_format)
    _resolve("_register_registry_inspection_commands")(subparsers)


def handle_support_control_command(
    args: argparse.Namespace,
    *,
    registry_path: Path,
    registry_was_supplied: bool,
    print_payload: PrintPayload,
    output_format: FormatSelector,
) -> int | None:
    if args.command not in SUPPORT_CONTROL_COMMANDS:
        return None

    if args.command == "automation-prompts":
        from .automation_prompts import render, run

        try:
            payload = run(args, registry_path)
        except Exception as error:
            payload = {"ok": False, "error": str(error)}
        print_payload(payload, output_format(args), render)
        return 0 if payload.get("ok") else 1

    if args.command == "configuration-backup":
        from .configuration_backup import handle_configuration_backup

        return handle_configuration_backup(
            args,
            registry_path=registry_path,
            print_payload=print_payload,
            output_format=output_format,
        )

    if args.command == "backup-state":
        return _resolve("handle_backup_state_command")(
            args,
            registry_path=registry_path,
            print_payload=print_payload,
            output_format=output_format,
        )

    if args.command == "heartbeat-prequota":
        from .support_control_heartbeat import handle_heartbeat_prequota_command

        return handle_heartbeat_prequota_command(
            args,
            registry_path=registry_path,
            registry_was_supplied=registry_was_supplied,
            print_payload=print_payload,
            output_format=output_format,
            runner=_resolve("run_heartbeat_pre_quota"),
            markdown_renderer=_resolve("render_heartbeat_pre_quota_markdown"),
            global_registry_resolver=_resolve("explicit_global_registry"),
        )

    if args.command in _SUPERVISOR_CONTROL_COMMANDS:
        supervisor_result = _resolve("handle_supervisor_control_command")(
            args,
            registry_path=registry_path,
            registry_was_supplied=registry_was_supplied,
            print_payload=print_payload,
            output_format=output_format,
        )
        if supervisor_result is not None:
            return supervisor_result

    if args.command in _UPDATE_CONTROL_COMMANDS:
        return _resolve("handle_update_command")(
            args,
            registry_path=registry_path,
            registry_was_supplied=registry_was_supplied,
            print_payload=print_payload,
            output_format=output_format,
        )

    if args.command in {"registry", "registry-boundary"}:
        return _resolve("_handle_registry_inspection_command")(
            args,
            registry_path=registry_path,
            print_payload=print_payload,
            inspect_registry=_resolve("inspect_registry"),
            render_registry_markdown=_resolve("render_registry_markdown"),
            inspect_registry_boundary=_resolve("inspect_registry_boundary"),
            render_registry_boundary_markdown=_resolve("render_registry_boundary_markdown"),
        )

    return None
