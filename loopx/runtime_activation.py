"""Make an installed LoopX runtime serve LaunchAgent-managed services.

Replacing the release snapshot does not move the status/chat services that are
already running; this module owns that transition so the update boundary stays
about what was installed, not about how it starts serving.
"""

from __future__ import annotations

from contextlib import ExitStack, contextmanager
import os
from pathlib import Path
import plistlib
import re
import shlex
import signal
import subprocess
import sys
import time
from typing import Any
from xml.parsers.expat import ExpatError


class RuntimeActivationDeferred(Exception):
    """The installed runtime is ready, but its existing consumers must survive."""

    def __init__(self, reason: str, labels: list[str]) -> None:
        super().__init__(reason)
        self.labels = labels


class RuntimeActivationIdentityUnverified(Exception):
    """Service activation could no longer verify the selected Python package."""

    def __init__(self, pending: list[str] | None = None) -> None:
        super().__init__()
        self.pending = pending or []


class RuntimeActivationFailed(Exception):
    def __init__(self, restarted: list[str], pending: list[str]) -> None:
        super().__init__("service_restart_unverified")
        self.restarted = restarted
        self.pending = pending


def _chat_runtime_root(plist: Path) -> Path:
    """Read an explicit LaunchAgent route, including the installer's shell wrapper.

    Never execute a plist's shell or expand arbitrary shell expressions while
    discovering the state protected by an update. Unresolved routes stay running.
    """
    payload = plistlib.loads(plist.read_bytes())
    if not isinstance(payload, dict):
        raise ValueError("chat_service_route_unresolved")
    arguments = payload.get("ProgramArguments")
    if not isinstance(arguments, list) or not all(
        isinstance(arg, str) for arg in arguments
    ):
        raise ValueError("chat_service_route_unresolved")
    if arguments and Path(arguments[0]).name in {"sh", "bash", "zsh"}:
        for index, argument in enumerate(arguments[1:], 1):
            if (
                argument.startswith("-")
                and "c" in argument[1:]
                and index + 1 < len(arguments)
            ):
                arguments = shlex.split(arguments[index + 1])
                break
        else:
            raise ValueError("chat_service_route_unresolved")
        if "exec" not in arguments:
            raise ValueError("chat_service_route_unresolved")
        arguments = arguments[arguments.index("exec") + 1 :]
    candidates = [
        argument.split("=", 1)[1]
        if argument.startswith("--runtime-root=")
        else arguments[index + 1]
        if index + 1 < len(arguments)
        else ""
        for index, argument in enumerate(arguments)
        if argument == "--runtime-root" or argument.startswith("--runtime-root=")
    ]
    if (
        len(candidates) != 1
        or not candidates[0]
        or any(c in candidates[0] for c in "$`\n")
    ):
        raise ValueError("chat_service_route_unresolved")
    root = Path(candidates[0]).expanduser()
    if not root.is_absolute():
        raise ValueError("chat_service_route_unresolved")
    return root.resolve()


def _managed_service_plists() -> list[Path]:
    return []


def _managed_service_state(plist: Path, *, label: str | None = None,
        payload: dict[str, Any] | None = None) -> tuple[bool | None, int | None]:
    result = subprocess.run(
        ["launchctl", "print", f"gui/{os.getuid()}/{label or plist.stem}"],
        capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=5,
    )
    if result.returncode != 0:
        return None, None
    payload = payload if payload is not None else plistlib.loads(plist.read_bytes())
    if not isinstance(payload, dict):
        return False, None
    configured = payload.get("ProgramArguments")
    arguments = re.findall(r"^\s*arguments = \{\n(.*?)^\s*\}", result.stdout, re.MULTILINE | re.DOTALL)
    if (not isinstance(configured, list) or not all(isinstance(arg, str) for arg in configured)
            or len(arguments) != 1
            or [line.strip() for line in arguments[0].splitlines()] != configured):
        return False, None
    pids = re.findall(r"^\s*pid = ([0-9]+)\s*$", result.stdout, re.MULTILINE)
    return True, int(pids[0]) if len(pids) == 1 else None


def _managed_service_pid(plist: Path, *, label: str | None = None) -> int | None:
    return _managed_service_state(plist, label=label)[1]


@contextmanager
def managed_chat_activation_guard(
    plists: list[Path], *, expected_services: dict[Path, tuple[str, int]] | None = None,
):
    """Legacy Python Chat service activation guard (retired from LoopX core)."""
    yield


def replace_managed_loopx_chat(
    host: str, port: int, *, timeout_seconds: float = 5.0,
    restart_managed: bool = False,
) -> str:
    """Legacy Python Chat server replacement is retired from LoopX core."""
    return "unavailable"


def activate_runtime_services(*, service: str = "all", port: int = 8767,
        runtime_executable: str | None = None) -> dict[str, Any]:
    """Retry installed-service adoption without reinstalling or running work.

    The desktop Chat caller uses the existing verified listener/manager/store
    owner. A version mismatch is not permission to kill a busy worker.
    Readiness and the selected artifact's identity still need a fresh HTTP read.
    """
    if service not in {"all", "chat"} or not 1 <= port <= 65535:
        raise ValueError("select all or chat with a valid loopback port")
    payload: dict[str, Any] = {
        "schema_version": "loopx_runtime_service_activation_v1",
        "service": service, "readiness_verified": False,
    }
    if sys.platform != "darwin":
        return {**payload, "ok": False, "status": "unsupported",
            "reason": "managed_service_activation_unavailable"}
    try:
        if runtime_executable is not None:
            from .hosts.managed_service_runtime import align_managed_runtime
            return {**payload, "ok": True, **align_managed_runtime(runtime_executable, service=service)}
        if service == "chat":
            observed = replace_managed_loopx_chat("127.0.0.1", port, restart_managed=True)
            status = "not_running" if observed == "unavailable" else "restart_requested"
        else:
            restarted = restart_managed_loopx_services()
            payload["restarted_services"] = restarted
            status = "restart_requested" if restarted else "not_running"
        return {**payload, "ok": True, "status": status}
    except RuntimeActivationDeferred as exc:
        return {**payload, "ok": False, "status": "deferred", "reason": str(exc)}
    except (RuntimeActivationFailed, OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        # Public diagnostics carry a coarse cause, never manager commands,
        # local paths or the contents of accepted messages.
        reason = str(exc) if str(exc) in {
            "service_runtime_unverified", "service_runtime_route_unverified",
            "service_runtime_alignment_failed", "service_runtime_rollback_failed",
        } else "chat_service_unverified"
        return {**payload, "ok": False, "status": "failed", "reason": reason}


def restart_managed_loopx_services(
    *,
    plists: list[Path] | None = None,
    expected_python_installation: tuple[Path | None, dict[str, Any]] | None = None,
) -> list[str]:
    """Switch managed macOS services only with no accepted Chat work outstanding.

    After ``loopx update`` replaces the installed release, running status/chat
    services still belong to the previous release. Restarting the managed
    LaunchAgents makes them run the new ``loopx`` immediately, so the dashboard
    and desktop shell keep working without a release-identity mismatch.
    """
    if sys.platform != "darwin":
        return []
    service_plists = _managed_service_plists() if plists is None else plists
    labels = [plist.stem for plist in service_plists]
    chat_plists = [plist for plist in service_plists if plist.stem.lower().endswith(".chat")]
    restarted: list[str] = []
    uid = os.getuid() if hasattr(os, "getuid") else 0
    try:
        with managed_chat_activation_guard(chat_plists):
            # Keep admission fenced until launchctl has replaced the old process.
            # Existing workers need no new lock: any accepted queued/active work
            # was checked above, including completing and orphaned queued Turns.
            if labels and expected_python_installation is not None:
                from .hosts.managed_service_runtime import (
                    _verify_services, legacy_restart_endpoint, qualify_expected_python_runtime,
                )

                try:
                    launcher, identity, _ = qualify_expected_python_runtime(*expected_python_installation)
                except RuntimeActivationIdentityUnverified as exc:
                    raise RuntimeActivationIdentityUnverified(labels) from exc
                try:
                    endpoints = {plist: legacy_restart_endpoint(plist, launcher) for plist in service_plists}
                except (OSError, ValueError, plistlib.InvalidFileException, ExpatError,
                        subprocess.SubprocessError) as exc:
                    raise RuntimeActivationDeferred("service_runtime_route_unverified", labels) from exc
            else:
                endpoints = {}
            for plist in service_plists:
                label = plist.stem
                try:
                    result = subprocess.run(
                        ["launchctl", "kickstart", "-k", f"gui/{uid}/{label}"],
                        capture_output=True,
                        text=True,
                        encoding="utf-8",
                        errors="replace",
                        timeout=30,
                    )
                    if result.returncode != 0:
                        raise RuntimeActivationFailed(
                            restarted, [s for s in labels if s not in restarted]
                        )
                    if plist in endpoints:
                        _verify_services({plist: endpoints[plist]}, identity)
                    restarted.append(label)
                except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
                    raise RuntimeActivationFailed(
                        restarted, [s for s in labels if s not in restarted]
                    ) from exc
    except RuntimeActivationDeferred as exc:
        # The shared Chat guard names its participants; an update still defers
        # the complete original status/chat activation batch.
        raise RuntimeActivationDeferred(str(exc), labels) from exc
    except (
        OSError,
        ValueError,
        plistlib.InvalidFileException,
        ExpatError,
        TimeoutError,
    ) as exc:
        raise RuntimeActivationDeferred("chat_state_unverified", labels) from exc
    return restarted


def restart_services_for_runtime_activation(
    *,
    changes_applied: bool,
    runtime_ready: bool,
    installed_bin: Path | None = None,
    installed_python_identity: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Report and perform the restart that moves services onto the new release.

    Restarting is what makes the installed behavior actually reach the operator,
    so it follows the runtime install plus its core doctor readback instead of
    the health of unrelated enabled extension providers. Tying the restart to
    full extension health left status/chat silently serving the previous release
    while the update reported a rollback-only outcome.

    Archive installs can select a separate bin directory. Those installs do not
    own the user's default managed services. Compare directories, not launcher
    targets: a symlink still belongs to the directory the installer updates.
    Package-manager callers can reconcile stale services after a successful
    no-op install, and keep a service that already serves the verified package.
    """

    if not runtime_ready or not (changes_applied or installed_python_identity):
        return {
            "restarted_services": [],
            "restart_status": "skipped_runtime_not_activated",
        }
    if (
        installed_bin is not None
        and installed_python_identity is None
        and installed_bin.parent.resolve() != (Path.home() / ".local/bin").resolve()
    ):
        return {
            "restarted_services": [],
            "restart_status": "skipped_custom_installation",
        }
    aligned_restarts: list[str] = []
    try:
        from .hosts.managed_service_runtime import (
            align_managed_runtime,
            has_chat_listener,
            has_runtime_binding,
            managed_services_match_runtime,
        )
        plists = _managed_service_plists() if sys.platform == "darwin" else []
        if sys.platform == "darwin" and has_runtime_binding():
            # Preserve the existing pending-work result even when the new
            # installation cannot yet be qualified. Alignment rechecks under
            # its own lock before any manager mutation.
            if changes_applied and not has_chat_listener(plists):
                with managed_chat_activation_guard([p for p in plists if p.stem.endswith(".chat")]):
                    pass
            if installed_bin is None:
                if installed_python_identity is not None:
                    raise RuntimeActivationIdentityUnverified()
                from .doctor import current_script_invocation_path
                installed_bin = current_script_invocation_path()
            if installed_bin is None:
                raise RuntimeActivationDeferred("service_runtime_unverified", ["com.loopx.status", "com.loopx.chat"])
            aligned = align_managed_runtime(
                str(installed_bin), expected_python_identity=installed_python_identity,
            )
            aligned_restarts = aligned["restarted_services"]
            other = [p for p in plists if p.stem not in {"com.loopx.status", "com.loopx.chat"}]
            expected = (installed_bin, installed_python_identity) if installed_python_identity is not None else None
            restarted = list(aligned_restarts)
            if other:
                restarted.extend(restart_managed_loopx_services(
                    plists=other, expected_python_installation=expected,
                ))
            no_restart_status = "already_active" if aligned["readiness_verified"] else "not_running"
            return {"restarted_services": restarted, "activation_pending": False,
                "restart_status": "restarted" if restarted else no_restart_status}
        if (installed_python_identity and not changes_applied
                and managed_services_match_runtime(plists, installed_python_identity)):
            return {"restarted_services": [], "restart_status": "already_active", "activation_pending": False}
        if plists and installed_python_identity is not None:
            restarted = restart_managed_loopx_services(
                plists=plists, expected_python_installation=(installed_bin, installed_python_identity),
            )
        else:
            restarted = restart_managed_loopx_services()
        return {
            "restarted_services": restarted,
            "restart_status": "restarted" if restarted else "not_running",
            "activation_pending": False,
        }
    except RuntimeActivationIdentityUnverified as exc:
        return {
            "restarted_services": aligned_restarts,
            "deferred_services": exc.pending,
            "restart_status": "skipped_runtime_not_activated",
            "restart_reason": "service_runtime_unverified",
            "package_identity_verified": False,
            "activation_pending": bool(exc.pending),
        }
    except RuntimeActivationDeferred as exc:
        return {
            "restarted_services": aligned_restarts,
            "deferred_services": exc.labels,
            "restart_status": "deferred",
            "restart_reason": str(exc),
            "activation_pending": True,
        }
    except RuntimeActivationFailed as exc:
        return {
            "restarted_services": [*aligned_restarts, *exc.restarted],
            "deferred_services": exc.pending,
            "restart_status": "failed",
            "restart_reason": str(exc),
            "activation_pending": True,
        }
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
        return {"restarted_services": aligned_restarts, "restart_status": "failed",
            "restart_reason": "service_runtime_alignment_failed", "activation_pending": True}
