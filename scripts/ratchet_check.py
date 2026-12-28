#!/usr/bin/env python3
"""Hard blocking anti-entropy ratchet gate for loopd (stdlib-only)."""
from __future__ import annotations

import argparse
import fnmatch
import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

JS_EXTS = {".ts", ".mts", ".cts", ".js", ".mjs", ".cjs"}
JS_TOKEN_RE = re.compile(
    r'"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\'|`(?:\\.|[^`\\])*`|//[^\n]*|/\*[\s\S]*?\*/'
)
LOCK_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("withFileMutationLock", re.compile(r"\bwithFileMutationLock\b")),
    ("flock", re.compile(r"\bflock\b")),
    (".ts-effect.lock", re.compile(r"\.ts-effect\.lock")),
    ("O_EXCL", re.compile(r"\bO_EXCL\b")),
)
LOCALE_COMPARE_RE = re.compile(r"(?:\?\.|\.)\s*localeCompare\b")
HARD_KERNEL_CAP_LOC = 12000
HARD_TOTAL_CAP_LOC = 45000
HARD_TOTAL_CAP_BYTES = 2306867
EVAL_SUITE_PREFIXES = ("tests/long_horizon/", "benchmarks/")
HARD_EVAL_SUITE_CAP_LOC = 5000
HARD_EVAL_SUITE_CAP_BYTES = 262144
MILESTONE_HARD_CAPS = {
    "max_loopd_core_loc": ("HARD_KERNEL_CAP_LOC", HARD_KERNEL_CAP_LOC),
    "max_total_loc": ("HARD_TOTAL_CAP_LOC", HARD_TOTAL_CAP_LOC),
    "max_total_bytes": ("HARD_TOTAL_CAP_BYTES", HARD_TOTAL_CAP_BYTES),
    "max_eval_suite_loc": ("HARD_EVAL_SUITE_CAP_LOC", HARD_EVAL_SUITE_CAP_LOC),
    "max_eval_suite_bytes": ("HARD_EVAL_SUITE_CAP_BYTES", HARD_EVAL_SUITE_CAP_BYTES),
}
EVAL_SUITE_HARD_CAPS = {
    "max_eval_suite_loc": HARD_EVAL_SUITE_CAP_LOC,
    "max_eval_suite_bytes": HARD_EVAL_SUITE_CAP_BYTES,
}
ALLOWED_SVG_ROOT = "assets/"
HARD_MAX_SVG_FILES = 3
HARD_MAX_SVG_BYTES_EACH = 32768
SVG_HARD_CAPS = {
    "max_svg_files": HARD_MAX_SVG_FILES,
    "max_svg_bytes_each": HARD_MAX_SVG_BYTES_EACH,
}
HARD_MAX_ROADMAP_BYTES, HARD_MAX_ROADMAP_LINES = 16384, 260
HARD_MAX_README_ZH_BYTES, HARD_MAX_README_ZH_LINES = 12288, 200
HARD_MAX_ROADMAP_ZH_BYTES, HARD_MAX_ROADMAP_ZH_LINES = 18432, 260
BOUNDED_DOCS = (
    ("ROADMAP.md", "roadmap", "max_roadmap_bytes", "max_roadmap_lines", HARD_MAX_ROADMAP_BYTES, HARD_MAX_ROADMAP_LINES),
    ("README.zh-CN.md", "readme_zh", "max_readme_zh_bytes", "max_readme_zh_lines", HARD_MAX_README_ZH_BYTES, HARD_MAX_README_ZH_LINES),
    ("ROADMAP.zh-CN.md", "roadmap_zh", "max_roadmap_zh_bytes", "max_roadmap_zh_lines", HARD_MAX_ROADMAP_ZH_BYTES, HARD_MAX_ROADMAP_ZH_LINES),
)
DOC_HARD_CAPS = {k: (tag, cap) for _, tag, bk, lk, hb, hl in BOUNDED_DOCS for k, cap in ((bk, hb), (lk, hl))}
SVG_FORBIDDEN_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("<script", re.compile(r"<\s*script\b", re.IGNORECASE)),
    ("<foreignObject", re.compile(r"<\s*foreignobject\b", re.IGNORECASE)),
    ("data:image/", re.compile(r"data:image/", re.IGNORECASE)),
    ("href=\"http", re.compile(r"""(?:xlink:)?href\s*=\s*['"]?\s*(?:https?:|//)""", re.IGNORECASE)),
    ("url(http", re.compile(r"""url\(\s*['"]?\s*(?:https?:|//)""", re.IGNORECASE)),
    ("@import", re.compile(r"@import\b", re.IGNORECASE)),
)
DEFAULT_KERNEL_MILESTONE = "v0.1"
MILESTONE_RE = re.compile(r"^v(\d+)\.(\d+)$")
MONOTONIC_KEYS = (
    "max_readme_bytes", "max_readme_lines", "max_readme_zh_bytes", "max_readme_zh_lines",
    "max_roadmap_bytes", "max_roadmap_lines", "max_roadmap_zh_bytes", "max_roadmap_zh_lines",
    "max_total_loc", "max_total_bytes", "max_loopd_core_loc",
    "max_eval_suite_loc", "max_eval_suite_bytes", "max_svg_files", "max_svg_bytes_each",
)
FORBIDDEN_SET_KEYS: tuple[str, ...] = (
    "forbidden_dirs",
    "forbidden_files",
    "forbidden_binary_extensions",
    "forbidden_tag_patterns",
)


def parse_nonneg_int(cfg: dict[str, Any], key: str) -> tuple[int | None, str | None]:
    if key not in cfg:
        return None, f"missing required ceiling key '{key}'"
    val = cfg[key]
    if isinstance(val, bool) or not isinstance(val, int) or val < 0:
        return None, f"invalid ceiling key '{key}': expected non-negative integer, got {val!r}"
    return val, None


def parse_forbidden_set(cfg: dict[str, Any], key: str) -> set[str] | None:
    raw = cfg.get(key)
    if not isinstance(raw, list) or not all(isinstance(x, str) and len(x) > 0 for x in raw):
        return None
    return set(raw)


def is_valid_milestone_step(base_ver: tuple[int, int], head_ver: tuple[int, int]) -> bool:
    if head_ver == base_ver:
        return True
    return head_ver == (base_ver[0], base_ver[1] + 1) or head_ver == (base_ver[0] + 1, 0)


def parse_kernel_milestone(cfg: dict[str, Any]) -> tuple[str, tuple[int, int] | None]:
    raw = cfg.get("kernel_milestone", DEFAULT_KERNEL_MILESTONE)
    if not isinstance(raw, str):
        return str(raw), None
    m = MILESTONE_RE.fullmatch(raw)
    if not m:
        return raw, None
    return raw, (int(m.group(1)), int(m.group(2)))


def git_out(repo: Path, *args: str) -> bytes:
    proc = subprocess.run(["git", "-C", str(repo), *args], capture_output=True, check=False)
    if proc.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed: {proc.stderr.decode('utf-8', 'replace').strip()}")
    return proc.stdout


def count_lines(raw: bytes) -> int:
    return 0 if not raw else raw.count(b"\n") + (0 if raw.endswith(b"\n") else 1)


def strip_js_comments(text: str) -> str:
    return JS_TOKEN_RE.sub(lambda m: "\n" * m.group(0).count("\n") if m.group(0).startswith(("//", "/*")) else m.group(0), text)


def check_doc_budget(
    repo: Path, filename: str, tag: str, cfg: dict[str, Any],
    bytes_key: str, lines_key: str, hard_caps: dict[str, int] | None = None,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    doc = repo / filename
    if not doc.is_file():
        return {f"{tag}_bytes": None, f"{tag}_lines": None}, [{"check": tag, "message": f"{filename} missing"}]
    raw = doc.read_bytes()
    nbytes, nlines = len(raw), count_lines(raw)
    violations: list[dict[str, Any]] = []
    for key, actual, unit in ((bytes_key, nbytes, " B"), (lines_key, nlines, "")):
        lim, err = parse_nonneg_int(cfg, key)
        if err is not None or lim is None:
            violations.append({"check": "config_key", "key": key, "message": err or f"invalid '{key}'"})
            continue
        if hard_caps and (lim <= 0 or lim > hard_caps[key]):
            violations.append({"check": f"{tag}_hard_cap", "key": key, "ceiling": lim, "hard_cap": hard_caps[key],
                               "message": f"{key} ({lim}) outside 1..{hard_caps[key]}"})
        if actual > lim:
            chk = f"{tag}_{'bytes' if unit else 'lines'}"
            violations.append({"check": chk, "actual": actual, "max": lim,
                               "message": f"{filename} {'size' if unit else 'lines'} {actual}{unit} exceeds {lim}{unit}"})
    return {f"{tag}_bytes": nbytes, f"{tag}_lines": nlines}, violations


def check_readme(repo: Path, cfg: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    return check_doc_budget(repo, "README.md", "readme", cfg, "max_readme_bytes", "max_readme_lines")


def check_bounded_docs(repo: Path, cfg: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    metrics: dict[str, Any] = {}
    violations: list[dict[str, Any]] = []
    for fn, tag, bk, lk, hb, hl in BOUNDED_DOCS:
        if bk in cfg or lk in cfg:
            dm, dv = check_doc_budget(repo, fn, tag, cfg, bk, lk, {bk: hb, lk: hl})
            metrics.update(dm)
            violations.extend(dv)
    return metrics, violations


def scan_code_hygiene(repo: Path, pathspecs: tuple[str, ...]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    raw_list = git_out(repo, "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", *pathspecs)
    lock_hits: list[dict[str, Any]] = []
    locale_hits: list[dict[str, Any]] = []
    for entry in raw_list.split(b"\0"):
        if not entry:
            continue
        rel = entry.decode("utf-8")
        full = repo / rel
        if not full.is_file() or full.is_symlink():
            continue
        raw = full.read_bytes()
        if b"\x00" in raw:
            continue
        text = raw.decode("utf-8", errors="replace")
        scanned = strip_js_comments(text) if Path(rel).suffix.lower() in JS_EXTS else text
        for lineno, line in enumerate(scanned.splitlines(), 1):
            for name, pat in LOCK_PATTERNS:
                if pat.search(line):
                    lock_hits.append({"path": rel, "line": lineno, "pattern": name})
            if LOCALE_COMPARE_RE.search(line):
                locale_hits.append({"path": rel, "line": lineno})
    return lock_hits, locale_hits


def scan_repo(repo: Path, cfg: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    tracked = [p.decode("utf-8") for p in git_out(repo, "ls-files", "-z").split(b"\0") if p]
    bin_exts = {e.lower() for e in cfg["forbidden_binary_extensions"]}
    forbid_dirs = [d.strip("/") for d in cfg["forbidden_dirs"]]
    forbid_files = set(cfg["forbidden_files"])
    svg_prefix = cfg.get("allowed_svg_prefix", "")
    max_svg_files = int(cfg.get("max_svg_files", 0))
    max_svg_bytes_each = int(cfg.get("max_svg_bytes_each", 0))
    svg_prefix_valid = (
        isinstance(svg_prefix, str)
        and svg_prefix.startswith(ALLOWED_SVG_ROOT)
        and svg_prefix.endswith("/")
        and ".." not in Path(svg_prefix).parts
    )
    svgs: list[str] = []
    allowed_svgs: list[str] = []
    disallowed_svgs: list[str] = []
    svg_oversize: list[dict[str, Any]] = []
    svg_unsafe: list[dict[str, Any]] = []
    binaries: list[dict[str, str]] = []
    dir_hits: dict[str, int] = {}
    file_hits: list[str] = []
    bounded_doc_paths = {
        fn for fn, _, bk, lk, hb, hl in BOUNDED_DOCS
        if bk in cfg and lk in cfg and 0 < int(cfg[bk]) <= hb and 0 < int(cfg[lk]) <= hl
    }
    total_loc = total_bytes = loopd_loc = eval_suite_loc = eval_suite_bytes = 0

    for rel in tracked:
        is_svg = rel.lower().endswith(".svg")
        if is_svg:
            svgs.append(rel)
        is_ext_bin = Path(rel).suffix.lower() in bin_exts
        if is_ext_bin:
            binaries.append({"path": rel, "reason": "extension"})
        for d in forbid_dirs:
            if rel == d or rel.startswith(d + "/"):
                dir_hits[d] = dir_hits.get(d, 0) + 1
        if rel in forbid_files:
            file_hits.append(rel)
        full = repo / rel
        if not full.is_file() or full.is_symlink():
            if is_svg:
                disallowed_svgs.append(rel)
            continue
        raw = full.read_bytes()
        if raw and b"\x00" in raw:
            if not is_ext_bin:
                binaries.append({"path": rel, "reason": "nul_byte"})
            if is_svg:
                disallowed_svgs.append(rel)
            continue
        if is_svg:
            if max_svg_files > 0 and svg_prefix_valid and rel.startswith(svg_prefix):
                allowed_svgs.append(rel)
                if len(raw) > max_svg_bytes_each:
                    svg_oversize.append({"path": rel, "bytes": len(raw), "max": max_svg_bytes_each})
                svg_text = raw.decode("utf-8", errors="replace")
                for pat_name, pat in SVG_FORBIDDEN_PATTERNS:
                    if pat.search(svg_text):
                        svg_unsafe.append({"path": rel, "pattern": pat_name})
            else:
                disallowed_svgs.append(rel)
        if not is_ext_bin:
            lines = count_lines(raw)
            if rel in bounded_doc_paths:
                continue
            if rel.startswith(EVAL_SUITE_PREFIXES):
                eval_suite_bytes += len(raw)
                eval_suite_loc += lines
            else:
                total_bytes += len(raw)
                total_loc += lines
                if rel.startswith("loopd/src/"):
                    loopd_loc += lines

    lock_hits, locale_hits = scan_code_hygiene(repo, ("loopd/src",))
    eval_lock_hits, eval_locale_hits = scan_code_hygiene(repo, tuple(p.rstrip("/") for p in EVAL_SUITE_PREFIXES))
    tags = [t for t in git_out(repo, "tag", "--list").decode("utf-8", "replace").splitlines() if t]
    bad_tags = [t for t in tags if any(fnmatch.fnmatchcase(t, pat) for pat in cfg["forbidden_tag_patterns"])]

    violations: list[dict[str, Any]] = []
    if binaries:
        violations.append({"check": "binary_files", "count": len(binaries), "sample": binaries[:10],
                           "message": f"found {len(binaries)} tracked binary file(s)"})
    if max_svg_files < 0 or max_svg_files > HARD_MAX_SVG_FILES:
        violations.append({"check": "svg_hard_cap", "key": "max_svg_files", "ceiling": max_svg_files,
                           "hard_cap": HARD_MAX_SVG_FILES,
                           "message": f"max_svg_files ({max_svg_files}) outside 0..{HARD_MAX_SVG_FILES}"})
    if max_svg_bytes_each < 0 or max_svg_bytes_each > HARD_MAX_SVG_BYTES_EACH:
        violations.append({"check": "svg_hard_cap", "key": "max_svg_bytes_each", "ceiling": max_svg_bytes_each,
                           "hard_cap": HARD_MAX_SVG_BYTES_EACH,
                           "message": f"max_svg_bytes_each ({max_svg_bytes_each}) outside 0..{HARD_MAX_SVG_BYTES_EACH}"})
    if max_svg_files > 0 and not svg_prefix_valid:
        violations.append({"check": "svg_allowlist_prefix", "value": svg_prefix,
                           "message": f"invalid allowed_svg_prefix '{svg_prefix}': must live under '{ALLOWED_SVG_ROOT}'"})
    if disallowed_svgs:
        reason = f"outside '{svg_prefix}'" if (max_svg_files > 0 and svg_prefix_valid) else "disallowed by ratchet policy"
        violations.append({"check": "svg_files", "count": len(disallowed_svgs), "sample": disallowed_svgs[:10],
                           "message": f"found {len(disallowed_svgs)} tracked .svg file(s) ({reason})"})
    if len(allowed_svgs) > max_svg_files:
        violations.append({"check": "svg_file_ceiling", "actual": len(allowed_svgs), "max": max_svg_files,
                           "sample": allowed_svgs[:10],
                           "message": f"allowed .svg file count {len(allowed_svgs)} exceeds max_svg_files ({max_svg_files})"})
    if svg_oversize:
        violations.append({"check": "svg_bytes_ceiling", "count": len(svg_oversize), "sample": svg_oversize[:10],
                           "message": f"found {len(svg_oversize)} .svg file(s) exceeding {max_svg_bytes_each} B"})
    if svg_unsafe:
        violations.append({"check": "svg_unsafe_content", "count": len(svg_unsafe), "sample": svg_unsafe[:10],
                           "message": f"found {len(svg_unsafe)} forbidden pattern(s) in tracked .svg file(s)"})
    for d, cnt in sorted(dir_hits.items()):
        violations.append({"check": "forbidden_dir", "path": d, "count": cnt,
                           "message": f"forbidden Non-Goal/legacy dir '{d}' has {cnt} tracked file(s)"})
    for f in sorted(file_hits):
        violations.append({"check": "forbidden_file", "path": f, "message": f"forbidden legacy/packaging file '{f}'"})
    if lock_hits:
        violations.append({"check": "loopd_file_locks", "count": len(lock_hits), "sample": lock_hits[:10],
                           "message": f"found {len(lock_hits)} forbidden file-lock primitive(s) in loopd/src/"})
    if locale_hits:
        violations.append({"check": "loopd_locale_compare", "count": len(locale_hits), "sample": locale_hits[:10],
                           "message": f"found {len(locale_hits)} bare .localeCompare() call(s) in loopd/src/"})
    if eval_lock_hits:
        violations.append({"check": "eval_suite_file_locks", "count": len(eval_lock_hits), "sample": eval_lock_hits[:10],
                           "message": f"found {len(eval_lock_hits)} forbidden file-lock primitive(s) in eval suites"})
    if eval_locale_hits:
        violations.append({"check": "eval_suite_locale_compare", "count": len(eval_locale_hits), "sample": eval_locale_hits[:10],
                           "message": f"found {len(eval_locale_hits)} bare .localeCompare() call(s) in eval suites"})
    milestone_str, milestone_ver = parse_kernel_milestone(cfg)
    if milestone_ver is None:
        violations.append({"check": "kernel_milestone", "value": milestone_str,
                           "message": f"invalid kernel_milestone '{milestone_str}': expected 'v<major>.<minor>'"})
    for key, actual, hard_cap in (
        ("max_total_loc", total_loc, HARD_TOTAL_CAP_LOC),
        ("max_loopd_core_loc", loopd_loc, HARD_KERNEL_CAP_LOC),
        ("max_eval_suite_loc", eval_suite_loc, HARD_EVAL_SUITE_CAP_LOC),
    ):
        ceiling, err = parse_nonneg_int(cfg, key)
        if err is not None or ceiling is None:
            violations.append({"check": "config_key", "key": key, "message": err or f"invalid '{key}'"})
            continue
        if hard_cap is not None and ceiling > hard_cap:
            chk = "kernel_hard_cap" if key == "max_loopd_core_loc" else ("total_hard_cap" if key == "max_total_loc" else "eval_suite_hard_cap")
            violations.append({"check": chk, "key": key, "ceiling": ceiling, "hard_cap": hard_cap,
                               "message": f"{key} ceiling {ceiling} exceeds hard cap ({hard_cap})"})
        if actual > ceiling:
            violations.append({"check": "loc_ceiling", "key": key, "actual": actual, "max": ceiling,
                               "message": f"{key} exceeded: {actual} > {ceiling}"})
    for key, actual, hard_cap in (
        ("max_total_bytes", total_bytes, HARD_TOTAL_CAP_BYTES),
        ("max_eval_suite_bytes", eval_suite_bytes, HARD_EVAL_SUITE_CAP_BYTES),
    ):
        max_bytes, err = parse_nonneg_int(cfg, key)
        if err is not None or max_bytes is None:
            violations.append({"check": "config_key", "key": key, "message": err or f"invalid '{key}'"})
            continue
        if hard_cap is not None and max_bytes > hard_cap:
            chk = "total_hard_cap" if key == "max_total_bytes" else "eval_suite_hard_cap"
            violations.append({"check": chk, "key": key, "ceiling": max_bytes, "hard_cap": hard_cap,
                               "message": f"{key} ceiling {max_bytes} B exceeds hard cap ({hard_cap} B)"})
        if actual > max_bytes:
            violations.append({"check": "bytes_ceiling", "key": key, "actual": actual, "max": max_bytes,
                               "message": f"{key} exceeded: {actual} B > {max_bytes} B"})
    if bad_tags:
        violations.append({"check": "tag_hygiene", "count": len(bad_tags), "sample": bad_tags[:10],
                           "message": f"found {len(bad_tags)} forbidden tag(s): {', '.join(bad_tags[:5])}"})

    metrics = {
        "tracked_files": len(tracked), "total_loc": total_loc, "total_bytes": total_bytes,
        "eval_suite_loc": eval_suite_loc, "eval_suite_bytes": eval_suite_bytes,
        "loopd_core_loc": loopd_loc, "binary_files": len(binaries), "svg_files": len(svgs),
        "allowed_svg_files": len(allowed_svgs), "disallowed_svg_files": len(disallowed_svgs),
        "forbidden_dir_files": sum(dir_hits.values()), "forbidden_files": len(file_hits),
        "loopd_file_lock_hits": len(lock_hits), "loopd_locale_compare_hits": len(locale_hits),
        "eval_suite_file_lock_hits": len(eval_lock_hits), "eval_suite_locale_compare_hits": len(eval_locale_hits),
        "forbidden_tags": len(bad_tags),
    }
    return metrics, violations


def check_base_ref(
    repo: Path,
    cfg_rel: str,
    cfg: dict[str, Any],
    base_ref: str,
    keys: tuple[str, ...],
    check_forbidden_sets: bool = True,
) -> list[dict[str, Any]]:
    proc = subprocess.run(["git", "-C", str(repo), "show", f"{base_ref}:{cfg_rel}"], capture_output=True, check=False)
    if proc.returncode != 0:
        stderr = proc.stderr.decode("utf-8", "replace").strip()
        return [{
            "check": "base_ref_unavailable",
            "base_ref": base_ref,
            "config": cfg_rel,
            "message": f"failed to read base ratchet config '{base_ref}:{cfg_rel}': {stderr or f'git show exited {proc.returncode}'}",
        }]
    try:
        base_cfg = json.loads(proc.stdout.decode("utf-8"))
    except Exception as exc:
        return [{
            "check": "base_ref_invalid",
            "base_ref": base_ref,
            "config": cfg_rel,
            "message": f"invalid JSON in base ratchet config '{base_ref}:{cfg_rel}': {exc}",
        }]
    if not isinstance(base_cfg, dict):
        return [{
            "check": "base_ref_invalid",
            "base_ref": base_ref,
            "config": cfg_rel,
            "message": f"base ratchet config '{base_ref}:{cfg_rel}' must be a JSON object",
        }]
    base_ms_str, base_ms_ver = parse_kernel_milestone(base_cfg)
    head_ms_str, head_ms_ver = parse_kernel_milestone(cfg)
    violations: list[dict[str, Any]] = []
    if head_ms_ver is None:
        violations.append({"check": "kernel_milestone", "value": head_ms_str,
                           "message": f"invalid kernel_milestone '{head_ms_str}': expected 'v<major>.<minor>'"})
    elif base_ms_ver is None:
        violations.append({"check": "base_ref_invalid", "value": base_ms_str,
                           "message": f"invalid base kernel_milestone '{base_ms_str}': expected 'v<major>.<minor>'"})
    elif head_ms_ver < base_ms_ver:
        violations.append({"check": "ratchet_milestone_regression", "base": base_ms_str, "current": head_ms_str,
                           "message": f"refusing kernel_milestone regression: {base_ms_str} -> {head_ms_str}"})
    elif not is_valid_milestone_step(base_ms_ver, head_ms_ver):
        violations.append({"check": "ratchet_milestone_skip", "base": base_ms_str, "current": head_ms_str,
                           "message": f"refusing multi-step kernel_milestone jump: {base_ms_str} -> {head_ms_str}"})
    milestone_advanced = (
        base_ms_ver is not None
        and head_ms_ver is not None
        and head_ms_ver > base_ms_ver
        and is_valid_milestone_step(base_ms_ver, head_ms_ver)
    )
    if check_forbidden_sets:
        for fk in FORBIDDEN_SET_KEYS:
            if fk not in base_cfg:
                continue
            base_set = parse_forbidden_set(base_cfg, fk)
            if base_set is None:
                violations.append({
                    "check": "base_ref_invalid",
                    "key": fk,
                    "message": f"base ratchet forbidden set '{fk}' must be an array of non-empty strings",
                })
                continue
            head_set = parse_forbidden_set(cfg, fk)
            if head_set is None:
                violations.append({
                    "check": "ratchet_forbidden_set_monotonicity",
                    "key": fk,
                    "removed": sorted(base_set),
                    "message": f"refusing removal or invalid type of forbidden set '{fk}'",
                })
                continue
            removed = sorted(base_set - head_set)
            if removed:
                violations.append({
                    "check": "ratchet_forbidden_set_monotonicity",
                    "key": fk,
                    "removed": removed,
                    "message": f"refusing removal from '{fk}': {', '.join(removed)}",
                })
    for k in keys:
        if k not in base_cfg:
            if k in EVAL_SUITE_HARD_CAPS:
                head_val, err = parse_nonneg_int(cfg, k)
                if err is not None or head_val is None:
                    violations.append({"check": "config_key", "key": k, "message": err or f"invalid '{k}'"})
                elif head_val > EVAL_SUITE_HARD_CAPS[k]:
                    violations.append({"check": "eval_suite_hard_cap", "key": k, "current": head_val,
                                       "hard_cap": EVAL_SUITE_HARD_CAPS[k],
                                       "message": f"refusing newly introduced {k}={head_val} exceeding hard cap ({EVAL_SUITE_HARD_CAPS[k]})"})
            elif k in SVG_HARD_CAPS and k in cfg:
                head_val, err = parse_nonneg_int(cfg, k)
                if err is not None or head_val is None:
                    violations.append({"check": "config_key", "key": k, "message": err or f"invalid '{k}'"})
                elif head_val > SVG_HARD_CAPS[k]:
                    violations.append({"check": "svg_hard_cap", "key": k, "current": head_val,
                                       "hard_cap": SVG_HARD_CAPS[k],
                                       "message": f"refusing newly introduced {k}={head_val} exceeding hard cap ({SVG_HARD_CAPS[k]})"})
            elif k in DOC_HARD_CAPS and k in cfg:
                tag, hard_cap = DOC_HARD_CAPS[k]
                head_val, err = parse_nonneg_int(cfg, k)
                if err is not None or head_val is None:
                    violations.append({"check": "config_key", "key": k, "message": err or f"invalid '{k}'"})
                elif head_val <= 0 or head_val > hard_cap:
                    violations.append({"check": f"{tag}_hard_cap", "key": k, "current": head_val, "hard_cap": hard_cap,
                                       "message": f"refusing newly introduced {k}={head_val} outside 1..{hard_cap}"})
            continue
        base_val, base_err = parse_nonneg_int(base_cfg, k)
        if base_err is not None or base_val is None:
            violations.append({"check": "base_ref_invalid", "key": k, "message": f"base {base_err}"})
            continue
        head_val, head_err = parse_nonneg_int(cfg, k)
        if head_err is not None or head_val is None:
            if k not in cfg:
                violations.append({"check": "ratchet_monotonicity", "key": k, "base": base_val, "current": None,
                                   "message": f"refusing removal of ceiling key {k} (base={base_val})"})
            else:
                violations.append({"check": "config_key", "key": k, "message": head_err or f"invalid '{k}'"})
            continue
        if k in MILESTONE_HARD_CAPS and milestone_advanced:
            cap_name, hard_cap = MILESTONE_HARD_CAPS[k]
            if head_val > hard_cap:
                violations.append({"check": "ratchet_monotonicity", "key": k, "base": base_val, "current": head_val,
                                   "hard_cap": hard_cap,
                                   "message": f"refusing milestone ceiling increase on {k} ({base_ms_str} -> {head_ms_str}): {head_val} exceeds {cap_name} ({hard_cap})"})
            continue
        if head_val > base_val:
            violations.append({"check": "ratchet_monotonicity", "key": k, "base": base_val, "current": head_val,
                               "message": f"refusing ceiling increase on {k}: {base_val} -> {head_val}"})
    return violations


def ratchet_ceilings(cfg_path: Path, cfg: dict[str, Any], metrics: dict[str, Any], dry_run: bool) -> tuple[dict[str, Any], dict[str, dict[str, int]], list[dict[str, Any]]]:
    updated, changes, errors = dict(cfg), {}, []
    for key, actual, allow_zero in (
        ("max_total_loc", metrics["total_loc"], True),
        ("max_loopd_core_loc", metrics["loopd_core_loc"], False),
        ("max_eval_suite_loc", metrics["eval_suite_loc"], True),
        ("max_eval_suite_bytes", metrics["eval_suite_bytes"], True),
    ):
        if key not in cfg:
            continue
        cur = int(cfg[key])
        if actual > cur:
            errors.append({"check": "update_ceilings", "key": key, "actual": actual, "max": cur,
                           "message": f"cannot raise {key}: actual {actual} > ceiling {cur}"})
        elif actual < cur and (allow_zero or actual > 0):
            changes[key] = {"old": cur, "new": actual}
            updated[key] = actual
    if changes and not errors and not dry_run:
        cfg_path.write_text(json.dumps(updated, indent=2) + "\n", encoding="utf-8")
        return updated, changes, errors
    return cfg, changes, errors


def run_self_test() -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="ratchet-selftest-") as td:
        repo = Path(td)
        git_out(repo, "init", "-q")
        git_out(repo, "config", "user.name", "ratchet-selftest")
        git_out(repo, "config", "user.email", "ratchet-selftest@loopd.local")
        git_out(repo, "config", "commit.gpgsign", "false")
        (repo / ".github").mkdir(parents=True, exist_ok=True)
        (repo / "README.md").write_text("# test\n", encoding="utf-8")
        base_cfg: dict[str, Any] = {
            "kernel_milestone": "v0.4",
            "max_readme_bytes": 10240,
            "max_readme_lines": 200,
            "max_readme_zh_bytes": 12288,
            "max_readme_zh_lines": 200,
            "max_roadmap_bytes": 16384,
            "max_roadmap_lines": 260,
            "max_roadmap_zh_bytes": 18432,
            "max_roadmap_zh_lines": 260,
            "max_total_loc": 33400,
            "max_total_bytes": 1518000,
            "max_loopd_core_loc": 7275,
            "max_eval_suite_loc": 1649,
            "max_eval_suite_bytes": 114478,
            "allowed_svg_prefix": "assets/",
            "max_svg_files": 3,
            "max_svg_bytes_each": 32768,
            "forbidden_dirs": ["loopx", "docs"],
            "forbidden_files": ["pyproject.toml", "setup.py"],
            "forbidden_binary_extensions": [".png", ".exe"],
            "forbidden_tag_patterns": ["runtime-main-*", "desktop-main-*"],
        }
        cfg_rel = ".github/ratchet.json"
        (repo / cfg_rel).write_text(json.dumps(base_cfg, indent=2) + "\n", encoding="utf-8")
        git_out(repo, "add", "README.md", cfg_rel)
        git_out(repo, "commit", "-q", "-m", "base")
        base_sha = git_out(repo, "rev-parse", "HEAD").decode("utf-8").strip()

        # Commit a malformed base JSON on a separate branch to test fail-closed parse failure.
        git_out(repo, "checkout", "-q", "-b", "bad-json-base")
        (repo / cfg_rel).write_text("{not-valid-json\n", encoding="utf-8")
        git_out(repo, "commit", "-q", "-am", "bad json")
        bad_json_sha = git_out(repo, "rev-parse", "HEAD").decode("utf-8").strip()
        git_out(repo, "checkout", "-q", base_sha)

        checks = 0
        # 1. Valid same-milestone and valid v0.4 -> v0.5 advance within all 5 hard caps pass cleanly.
        assert check_base_ref(repo, cfg_rel, base_cfg, base_sha, MONOTONIC_KEYS) == []
        ms_ok = dict(
            base_cfg,
            kernel_milestone="v0.5",
            max_loopd_core_loc=8750,
            max_total_loc=42000,
            max_total_bytes=1950000,
            max_eval_suite_loc=2200,
            max_eval_suite_bytes=163840,
        )
        assert check_base_ref(repo, cfg_rel, ms_ok, base_sha, MONOTONIC_KEYS) == []
        checks += 2

        # 2. Missing and malformed base_ref MUST fail CLOSED.
        v_missing = check_base_ref(repo, cfg_rel, base_cfg, "refs/heads/does-not-exist-999", MONOTONIC_KEYS)
        assert any(v["check"] == "base_ref_unavailable" for v in v_missing), f"expected base_ref_unavailable, got {v_missing}"
        v_badjson = check_base_ref(repo, cfg_rel, base_cfg, bad_json_sha, MONOTONIC_KEYS)
        assert any(v["check"] == "base_ref_invalid" for v in v_badjson), f"expected base_ref_invalid, got {v_badjson}"
        checks += 2

        # 3. Same-milestone increases for EACH of the 5 milestone caps MUST fail.
        for key in MILESTONE_HARD_CAPS:
            raised = dict(base_cfg, **{key: int(base_cfg[key]) + 1})
            v = check_base_ref(repo, cfg_rel, raised, base_sha, MONOTONIC_KEYS)
            assert any(x["check"] == "ratchet_monotonicity" and x["key"] == key for x in v), f"same-ms raise missed {key}: {v}"
            checks += 1

        # 4. Hard-cap violations for EACH of the 5 caps (even on valid v0.4 -> v0.5 advance) MUST fail.
        for key, (_, hard_cap) in MILESTONE_HARD_CAPS.items():
            over = dict(base_cfg, kernel_milestone="v0.5", **{key: hard_cap + 1})
            v = check_base_ref(repo, cfg_rel, over, base_sha, MONOTONIC_KEYS)
            assert any(x["check"] == "ratchet_monotonicity" and x["key"] == key for x in v), f"hard-cap breach missed {key}: {v}"
            checks += 1

        # 5. Bounded doc cap increases MUST fail even across milestone advance.
        for doc_key in ("max_readme_bytes", "max_readme_lines", "max_roadmap_bytes", "max_roadmap_zh_bytes"):
            doc_up = dict(base_cfg, kernel_milestone="v0.5", **{doc_key: int(base_cfg[doc_key]) + 1})
            v = check_base_ref(repo, cfg_rel, doc_up, base_sha, MONOTONIC_KEYS)
            assert any(x["check"] == "ratchet_monotonicity" and x["key"] == doc_key for x in v), f"doc raise missed {doc_key}: {v}"
            checks += 1

        # 6. Invalid, regressed, or multi-step skipped milestones MUST fail; bool-as-int MUST fail.
        for bad_ms, expected_chk in (("v0.3", "ratchet_milestone_regression"), ("v0.6", "ratchet_milestone_skip"), ("v0.5.0", "kernel_milestone")):
            v = check_base_ref(repo, cfg_rel, dict(base_cfg, kernel_milestone=bad_ms), base_sha, MONOTONIC_KEYS)
            assert any(x["check"] == expected_chk for x in v), f"milestone {bad_ms} missed {expected_chk}: {v}"
            checks += 1
        v_bool = check_base_ref(repo, cfg_rel, dict(base_cfg, max_total_loc=True), base_sha, MONOTONIC_KEYS)
        assert any(x["check"] == "config_key" and x["key"] == "max_total_loc" for x in v_bool), f"bool ceiling not rejected: {v_bool}"
        checks += 1

        # 7. Removing 1 member (or deleting key) from EACH forbidden set MUST fail even on milestone advance.
        for fk in FORBIDDEN_SET_KEYS:
            weakened = dict(base_cfg, kernel_milestone="v0.5", **{fk: list(base_cfg[fk][1:])})
            v_rm = check_base_ref(repo, cfg_rel, weakened, base_sha, MONOTONIC_KEYS)
            assert any(v["check"] == "ratchet_forbidden_set_monotonicity" and v["key"] == fk for v in v_rm), f"missed {fk} removal: {v_rm}"
            dropped = dict(base_cfg)
            del dropped[fk]
            v_drop = check_base_ref(repo, cfg_rel, dropped, base_sha, MONOTONIC_KEYS)
            assert any(v["check"] == "ratchet_forbidden_set_monotonicity" and v["key"] == fk for v in v_drop), f"missed {fk} deletion: {v_drop}"
            checks += 2

    return {"self_test": "PASS", "checks_verified": checks}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Hard blocking anti-entropy ratchet gate for loopd.")
    ap.add_argument("--config", default=".github/ratchet.json")
    ap.add_argument("--check-readme", action="store_true", help="Run only README bytes/lines gate")
    ap.add_argument("--update-ceilings", action="store_true", help="Lower LOC ceilings only (never raises)")
    ap.add_argument("--base-ref", default="", help="Git ref whose ratchet ceilings cannot be raised")
    ap.add_argument("--dry-run", action="store_true", help="Report findings without modifying config or failing exit")
    ap.add_argument("--json", action="store_true", help="Emit JSON only")
    ap.add_argument("--self-test", action="store_true", help="Run ratchet gate negative-control self-tests")
    args = ap.parse_args(argv)

    if args.self_test:
        res = run_self_test()
        print(json.dumps(res, indent=2))
        return 0

    repo = Path(git_out(Path.cwd(), "rev-parse", "--show-toplevel").decode("utf-8").strip())
    cfg_path = (repo / args.config).resolve()
    cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
    cfg_rel = cfg_path.relative_to(repo).as_posix()
    metrics, violations = check_readme(repo, cfg)
    ceiling_updates: dict[str, dict[str, int]] = {}
    if args.check_readme:
        if args.base_ref:
            violations.extend(
                check_base_ref(repo, cfg_rel, cfg, args.base_ref, ("max_readme_bytes", "max_readme_lines"), check_forbidden_sets=False)
            )
    else:
        doc_metrics, doc_violations = check_bounded_docs(repo, cfg)
        metrics.update(doc_metrics)
        violations.extend(doc_violations)
        repo_metrics, repo_violations = scan_repo(repo, cfg)
        metrics.update(repo_metrics)
        violations.extend(repo_violations)
        if args.base_ref:
            violations.extend(check_base_ref(repo, cfg_rel, cfg, args.base_ref, MONOTONIC_KEYS, check_forbidden_sets=True))
        if args.update_ceilings:
            cfg, ceiling_updates, upd_errors = ratchet_ceilings(cfg_path, cfg, metrics, args.dry_run)
            violations.extend(upd_errors)

    milestone_str, _ = parse_kernel_milestone(cfg)
    report = {
        "passed": not violations, "dry_run": args.dry_run,
        "mode": "readme-only" if args.check_readme else "full",
        "kernel_milestone": milestone_str, "hard_kernel_cap_loc": HARD_KERNEL_CAP_LOC,
        "hard_total_cap_loc": HARD_TOTAL_CAP_LOC,
        "hard_total_cap_bytes": HARD_TOTAL_CAP_BYTES,
        "hard_eval_suite_cap_loc": HARD_EVAL_SUITE_CAP_LOC, "hard_eval_suite_cap_bytes": HARD_EVAL_SUITE_CAP_BYTES,
        "hard_max_svg_files": HARD_MAX_SVG_FILES, "hard_max_svg_bytes_each": HARD_MAX_SVG_BYTES_EACH,
        "hard_max_roadmap_bytes": HARD_MAX_ROADMAP_BYTES, "hard_max_roadmap_lines": HARD_MAX_ROADMAP_LINES,
        "hard_max_readme_zh_bytes": HARD_MAX_README_ZH_BYTES, "hard_max_readme_zh_lines": HARD_MAX_README_ZH_LINES,
        "hard_max_roadmap_zh_bytes": HARD_MAX_ROADMAP_ZH_BYTES, "hard_max_roadmap_zh_lines": HARD_MAX_ROADMAP_ZH_LINES,
        "metrics": metrics, "ceilings": {k: int(cfg[k]) for k in MONOTONIC_KEYS if k in cfg},
        "ceiling_updates": ceiling_updates, "violation_count": len(violations), "violations": violations,
    }
    if args.json:
        print(json.dumps(report, indent=2))
    else:
        print(f"{'[DRY-RUN] ' if args.dry_run else ''}loopd ratchet gate: {'PASS' if report['passed'] else 'FAIL'} ({len(violations)} violation(s))")
        for v in violations:
            print(f"  [FAIL] {v['check']}: {v['message']}")
        for k, d in ceiling_updates.items():
            print(f"  [RATCHET] {'would lower' if args.dry_run else 'lowered'} {k}: {d['old']} -> {d['new']}")
        print(json.dumps(report, indent=2))
    return 0 if (report["passed"] or args.dry_run) else 1


if __name__ == "__main__":
    sys.exit(main())
