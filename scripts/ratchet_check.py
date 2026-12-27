#!/usr/bin/env python3
"""Hard blocking anti-entropy ratchet gate for loopd (stdlib-only)."""
from __future__ import annotations

import argparse
import fnmatch
import json
import re
import subprocess
import sys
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
MILESTONE_HARD_CAPS = {
    "max_loopd_core_loc": ("HARD_KERNEL_CAP_LOC", HARD_KERNEL_CAP_LOC),
    "max_total_loc": ("HARD_TOTAL_CAP_LOC", HARD_TOTAL_CAP_LOC),
    "max_total_bytes": ("HARD_TOTAL_CAP_BYTES", HARD_TOTAL_CAP_BYTES),
}
EVAL_SUITE_PREFIXES = ("tests/long_horizon/", "benchmarks/")
HARD_EVAL_SUITE_CAP_LOC = 5000
HARD_EVAL_SUITE_CAP_BYTES = 262144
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
        if key not in cfg:
            violations.append({"check": "config_key", "key": key, "message": f"missing required ceiling key '{key}'"})
            continue
        lim = int(cfg[key])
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
        if key not in cfg:
            violations.append({"check": "config_key", "key": key, "message": f"missing required ceiling key '{key}'"})
            continue
        ceiling = int(cfg[key])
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
        if key not in cfg:
            violations.append({"check": "config_key", "key": key,
                               "message": f"missing required ceiling key '{key}'"})
            continue
        max_bytes = int(cfg[key])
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


def check_base_ref(repo: Path, cfg_rel: str, cfg: dict[str, Any], base_ref: str, keys: tuple[str, ...]) -> list[dict[str, Any]]:
    proc = subprocess.run(["git", "-C", str(repo), "show", f"{base_ref}:{cfg_rel}"], capture_output=True, check=False)
    if proc.returncode != 0:
        return []
    base_cfg = json.loads(proc.stdout.decode("utf-8"))
    base_ms_str, base_ms_ver = parse_kernel_milestone(base_cfg)
    head_ms_str, head_ms_ver = parse_kernel_milestone(cfg)
    violations: list[dict[str, Any]] = []
    if head_ms_ver is None:
        violations.append({"check": "kernel_milestone", "value": head_ms_str,
                           "message": f"invalid kernel_milestone '{head_ms_str}': expected 'v<major>.<minor>'"})
    elif base_ms_ver is not None and head_ms_ver < base_ms_ver:
        violations.append({"check": "ratchet_milestone_regression", "base": base_ms_str, "current": head_ms_str,
                           "message": f"refusing kernel_milestone regression: {base_ms_str} -> {head_ms_str}"})
    milestone_advanced = base_ms_ver is not None and head_ms_ver is not None and head_ms_ver > base_ms_ver
    for k in keys:
        if k not in base_cfg:
            if k in EVAL_SUITE_HARD_CAPS:
                if k not in cfg:
                    violations.append({"check": "config_key", "key": k, "message": f"missing required ceiling key '{k}'"})
                elif int(cfg[k]) > EVAL_SUITE_HARD_CAPS[k]:
                    violations.append({"check": "eval_suite_hard_cap", "key": k, "current": int(cfg[k]),
                                       "hard_cap": EVAL_SUITE_HARD_CAPS[k],
                                       "message": f"refusing newly introduced {k}={cfg[k]} exceeding hard cap ({EVAL_SUITE_HARD_CAPS[k]})"})
            elif k in SVG_HARD_CAPS and k in cfg:
                if int(cfg[k]) > SVG_HARD_CAPS[k]:
                    violations.append({"check": "svg_hard_cap", "key": k, "current": int(cfg[k]),
                                       "hard_cap": SVG_HARD_CAPS[k],
                                       "message": f"refusing newly introduced {k}={cfg[k]} exceeding hard cap ({SVG_HARD_CAPS[k]})"})
            elif k in DOC_HARD_CAPS and k in cfg:
                tag, hard_cap = DOC_HARD_CAPS[k]
                if int(cfg[k]) <= 0 or int(cfg[k]) > hard_cap:
                    violations.append({"check": f"{tag}_hard_cap", "key": k, "current": int(cfg[k]), "hard_cap": hard_cap,
                                       "message": f"refusing newly introduced {k}={cfg[k]} outside 1..{hard_cap}"})
            continue
        if k not in cfg:
            violations.append({"check": "ratchet_monotonicity", "key": k, "base": int(base_cfg[k]), "current": None,
                               "message": f"refusing removal of ceiling key {k} (base={base_cfg[k]})"})
            continue
        base_val, head_val = int(base_cfg[k]), int(cfg[k])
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


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Hard blocking anti-entropy ratchet gate for loopd.")
    ap.add_argument("--config", default=".github/ratchet.json")
    ap.add_argument("--check-readme", action="store_true", help="Run only README bytes/lines gate")
    ap.add_argument("--update-ceilings", action="store_true", help="Lower LOC ceilings only (never raises)")
    ap.add_argument("--base-ref", default="", help="Git ref whose ratchet ceilings cannot be raised")
    ap.add_argument("--dry-run", action="store_true", help="Report findings without modifying config or failing exit")
    ap.add_argument("--json", action="store_true", help="Emit JSON only")
    args = ap.parse_args(argv)

    repo = Path(git_out(Path.cwd(), "rev-parse", "--show-toplevel").decode("utf-8").strip())
    cfg_path = (repo / args.config).resolve()
    cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
    cfg_rel = cfg_path.relative_to(repo).as_posix()
    metrics, violations = check_readme(repo, cfg)
    ceiling_updates: dict[str, dict[str, int]] = {}
    if args.check_readme:
        if args.base_ref:
            violations.extend(check_base_ref(repo, cfg_rel, cfg, args.base_ref, ("max_readme_bytes", "max_readme_lines")))
    else:
        doc_metrics, doc_violations = check_bounded_docs(repo, cfg)
        metrics.update(doc_metrics)
        violations.extend(doc_violations)
        repo_metrics, repo_violations = scan_repo(repo, cfg)
        metrics.update(repo_metrics)
        violations.extend(repo_violations)
        if args.base_ref:
            violations.extend(check_base_ref(repo, cfg_rel, cfg, args.base_ref, MONOTONIC_KEYS))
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
