"""Prepare the standalone LoopX Core source distribution.

Build the returned directory with a PEP 517 frontend. No runtime code is copied
back into the repository and the ordinary distribution remains unchanged.
"""
from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import tomllib
from pathlib import Path
from runpy import run_path

REPOSITORY = Path(__file__).resolve().parents[2]
CORE_METER_WORKER = Path("loopx/control_plane/measure-worker.cjs")
CLI_COMPAT_FILES = {
    Path("loopx/cli.py"),
    Path("loopx/cli_commands/canary.py"),
    Path("loopx/cli_commands/canary_release_qualification.py"),
    Path("loopx/cli_commands/goal_channel.py"),
    Path("loopx/cli_commands/goal_channel_operation.py"),
}
CLI_COMPAT_TREES = (Path("loopx/canary"), Path("loopx/control_plane/testing"))
# Read the installer's stdlib-only manifest without importing the checkout.
_INSTALL_OWNER_PATH = REPOSITORY / "loopx/python_install_owner.py"
WORKSPACE_NATIVE_CHAT_MODULES = (
    run_path(str(_INSTALL_OWNER_PATH)).get("WORKSPACE_NATIVE_CHAT_MODULES", ())
    if _INSTALL_OWNER_PATH.is_file()
    else ()
)
WORKSPACE_MODULES = {
    "loopx/chat.py",
    *(module.replace(".", "/") + ".py" for module in WORKSPACE_NATIVE_CHAT_MODULES),
    "loopx/dashboard_launcher.py",
    "loopx/cli_commands/support_control.py",
    "loopx/cli_commands/support_control_chat.py",
    "loopx/cli_commands/support_control_chat_endpoint.py",
    "loopx/attached_session.py",
    "loopx/attached_session_api.py",
    "loopx/cli_commands/worker_bridge.py",
    "loopx/control_plane/collaboration/steward_reports.ts",
    "loopx/extensions/lark/steward_reports.py",
    # HTTP adapters that require the Workspace Chat package at import time.
    "loopx/presentation/codex_attached_api.py",
    "loopx/presentation/configuration_api.py",
    "loopx/presentation/explore_results_api.py",
    "loopx/presentation/goal_amendment_api.py",
    "loopx/presentation/goal_direction_api.py",
    "loopx/presentation/request_control_api.py",
    "loopx/presentation/research_analysis_api.py",
    "loopx/presentation/runtime_workspace.py",
}
BENCHMARK_EXECUTION_PREFIXES = (
    "loopx/capabilities/benchmark_toolkit/",
    "loopx/cli_commands/benchmark_",
)
# Keep the catalog in a namespace package so discovery skips the execution facade.
BENCHMARK_CATALOG_FILES = {
    "loopx/capabilities/benchmark_toolkit/README.md",
    "loopx/capabilities/benchmark_toolkit/catalog_entry.py",
    "loopx/capabilities/benchmark_toolkit/four_arm_contract.py",
}
SOURCE_SUFFIXES = {".py", ".ts", ".json", ".mjs", ".js", ".md", ".toml"}
PR_REVIEW_DIRECTORY = Path("loopx/capabilities/pr_review_queue")
PR_REVIEW_CORE_FILES = {
    "__init__.py", "catalog_entry.py", "goal_configuration.py", "machine_defaults.py",
    "markdown_images.py", "order.py", "review_body.py", "scheduling.py", "README.md",
}
ISSUE_FIX_DIRECTORY = Path("loopx/capabilities/issue_fix")
# Generic PR dependencies and existing acknowledgements retain their readback
# and continuation even when the authoring workflow is absent.
ISSUE_FIX_CORE_FILES = {
    "__init__.py", "catalog_entry.py", "command_templates.py", "correction_settlement.py",
    "correction_settlement_gates.py", "correction_settlement_input.py",
    "README.md", "README.zh-CN.md", "github_public.py", "metadata_preview.py",
    "pr_gate_reconcile.py", "pr_lifecycle.py", "pr_lifecycle_rollout.py",
    "pr_review_ack.py", "pr_wait_hook.py", "pr_wait_reconcile.py",
}
EXPLORE_DIRECTORY = Path("loopx/capabilities/explore")
# Core retains Explore's result event schema, lightweight projection, machine/goal
# configuration adapters, and Goal permission/settlement interfaces.
EXPLORE_CORE_FILES = {
    "__init__.py", "activation.py", "candidate_content.py", "catalog_entry.py",
    "composition_frontier.py", "execution_observation.py", "harness_gate.py",
    "machine_defaults.py", "measurements.py", "research_evidence.py",
    "recent_findings.py", "research_frontier.py", "result_log.py", "result_writeback.py",
    "turn_context.py", "README.md", "README.zh-CN.md",
}
RESEARCH_FILES = {
    Path("loopx/cli_commands/explore.py"),
    Path("loopx/cli_commands/explore_planning_commands.py"),
    Path("loopx/cli_commands/explore_feishu_commands.py"),
    Path("loopx/capabilities/deep_research/runtime.py"),
    Path("loopx/capabilities/external_research/cli.py"),
    Path("loopx/capabilities/external_research/projection.py"),
    Path("loopx/capabilities/external_research/provider_probe.py"),
    Path("loopx/cli_commands/deepresearch.py"),
    Path("loopx/control_plane/capabilities/external_evidence.ts"),
    Path("loopx/extensions/public_github_research.py"),
    EXPLORE_DIRECTORY / "harness_runtime.py",
    EXPLORE_DIRECTORY / "harness_frontier.py",
    EXPLORE_DIRECTORY / "replay_runtime.py",
    EXPLORE_DIRECTORY / "research_bridge.py",
    EXPLORE_DIRECTORY / "todo_branch_plan.py",
    EXPLORE_DIRECTORY / "worker_branch_plan.py",
}
CAPABILITY_ENTRY_MODULES = {
    "benchmark-toolkit": {
        Path("loopx/cli_commands/benchmark_dispatch.py"),
        Path("loopx/capabilities/benchmark_toolkit/trajectory_assessment_store.py"),
    },
    "agent-turn-recall": {
        Path("loopx/capabilities/agent_turn_recall/cli.py"),
        Path("loopx/capabilities/agent_turn_recall/core.py"),
        Path("loopx/capabilities/agent_turn_recall/turn_memory.py"),
    },
    "pull-request-review": {
        Path("loopx/cli_commands/pr_review.py"),
        Path("loopx/pr_review.py"),
        Path("loopx/pr_review_merge_readiness.py"),
        PR_REVIEW_DIRECTORY / "core.py",
    },
    "issue-fix": {
        ISSUE_FIX_DIRECTORY / name for name in ("cli.py", "candidate_preflight.py", "workflow_plan.py", "acceptance_loop.py")
    },
    "research": RESEARCH_FILES,
}


def _implementation_paths(sources: list[Path], directory: Path, core_files: set[str]) -> set[Path]:
    return {
        path for path in sources
        if path.is_relative_to(directory)
        and path.relative_to(directory).as_posix() not in core_files
        and path.suffix in SOURCE_SUFFIXES
    }


def _optional_capability_sources(sources: list[Path]) -> dict[str, set[Path]]:
    tracked = set(sources)
    return {
        "benchmark-toolkit": {
            path for path in sources
            if path.suffix in SOURCE_SUFFIXES and _benchmark_execution_source(path)
        },
        "agent-turn-recall": tracked & CAPABILITY_ENTRY_MODULES["agent-turn-recall"],
        "pull-request-review": (
            _implementation_paths(sources, PR_REVIEW_DIRECTORY, PR_REVIEW_CORE_FILES)
            | (tracked & CAPABILITY_ENTRY_MODULES["pull-request-review"])
        ),
        "issue-fix": _implementation_paths(sources, ISSUE_FIX_DIRECTORY, ISSUE_FIX_CORE_FILES),
        "research": (
            _implementation_paths(sources, EXPLORE_DIRECTORY, EXPLORE_CORE_FILES)
            | (tracked & RESEARCH_FILES)
        ),
    }


def _workspace_source(path: Path) -> bool:
    return (
        path.as_posix() in WORKSPACE_MODULES
        or path.is_relative_to("loopx/chat")
        or path.is_relative_to("loopx/managed_runtime")
        or (path.parent == Path("loopx") and path.name.startswith("chat_"))
    )


def _benchmark_execution_source(path: Path) -> bool:
    name = path.as_posix()
    return name.startswith(BENCHMARK_EXECUTION_PREFIXES) and name not in BENCHMARK_CATALOG_FILES


def _cli_compat_source(path: Path) -> bool:
    return path in CLI_COMPAT_FILES or any(path.is_relative_to(tree) for tree in CLI_COMPAT_TREES)


def prepare_core_source(output: Path, *, repository: Path = REPOSITORY) -> Path:
    repository = repository.resolve()
    sources = _tracked_loopx_sources(repository)
    optional = set().union(*_optional_capability_sources(sources).values())
    sources = [
        path for path in sources
        if (
            path.suffix in SOURCE_SUFFIXES
            or path == CORE_METER_WORKER
        )
        and path not in optional
        and not _cli_compat_source(path)
        and not _workspace_source(path)
        and not path.is_relative_to("loopx/web")
    ]
    if not sources or not (repository / "loopx/entrypoint.py").is_file():
        raise ValueError("a complete LoopX source checkout is required")
    with (repository / "pyproject.toml").open("rb") as project:
        release_data_files = tomllib.load(project)["tool"]["setuptools"]["data-files"]
    skill_data_files = {
        target: files for target, files in release_data_files.items()
        if target.startswith("share/loopx/skills/")
    }
    skill_sources = {Path(filename) for files in skill_data_files.values() for filename in files}
    output = _stage_source(output, repository, sorted(set(sources) | skill_sources))
    # Core starts the same OAR host as the ordinary distribution. Keep staging
    # cheap; the shared build-time helper prepares or verifies its locked bundle.
    shutil.copyfile(repository / "packages/loopx-core/setup.py", output / "setup.py")
    for name in ("package.json", "package-lock.json"):
        shutil.copyfile(repository / name, output / name)
    with (output / "MANIFEST.in").open("a", encoding="utf-8") as manifest:
        manifest.write("include package.json package-lock.json\n")
    # The normal release and Core deliver the same declared host skill data.
    with (output / "pyproject.toml").open("a", encoding="utf-8") as project:
        project.write("\n[tool.setuptools.data-files]\n")
        for target, files in skill_data_files.items():
            project.write(f"{json.dumps(target, ensure_ascii=False)} = {json.dumps(files, ensure_ascii=False)}\n")
    return output


def _stage_source(output: Path, repository: Path, sources: list[Path]) -> Path:
    output = output.resolve()
    if output == repository or output.is_relative_to(repository):
        raise ValueError("prepare the distribution outside the source checkout")
    if output.exists() and any(output.iterdir()):
        raise ValueError("the output directory must be empty")
    output.mkdir(parents=True, exist_ok=True)
    for relative in sources:
        source = repository / relative
        if source.is_symlink() or not source.resolve().is_relative_to(repository):
            raise ValueError("distribution source must stay inside the checkout")
        target = output / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)
    package = repository / "packages/loopx-core"
    for name in ("pyproject.toml", "README.md"):
        shutil.copyfile(package / name, output / name)
    for name in ("LICENSE", "LICENSE-MIT", "NOTICE"):
        shutil.copyfile(repository / name, output / name)
    manifest = (
        "recursive-include loopx *.py *.ts *.json *.mjs *.js *.md *.toml\n"
        f"include {CORE_METER_WORKER.as_posix()}\n"
    )
    (output / "MANIFEST.in").write_text(manifest, encoding="utf-8")
    return output


def _tracked_loopx_sources(repository: Path) -> list[Path]:
    names = subprocess.check_output(
        ["git", "ls-files", "--cached", "-z", "--", "loopx"], cwd=repository,
    ).split(b"\0")
    return [Path(name.decode("utf-8")) for name in names if name]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--distribution",
        choices=["loopx-core"],
        default="loopx-core",
    )
    args = parser.parse_args()
    print(prepare_core_source(args.output))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
