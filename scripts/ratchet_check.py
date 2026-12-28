#!/usr/bin/env python3
"""Hard blocking anti-entropy ratchet gate for loopd (stdlib-only)."""
from __future__ import annotations

import argparse, fnmatch, json, re, subprocess, sys, tempfile
from pathlib import Path
from typing import Any

JS_EXTS = {".ts", ".mts", ".cts", ".js", ".mjs", ".cjs"}
JS_TOKEN_RE = re.compile(r'"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\'|`(?:\\.|[^`\\])*`|//[^\n]*|/\*[\s\S]*?\*/')
LOCK_PATTERNS = tuple((n, re.compile(p)) for n, p in (
    ("withFileMutationLock", r"\bwithFileMutationLock\b"), ("flock", r"\bflock\b"),
    (".ts-effect.lock", r"\.ts-effect\.lock"), ("O_EXCL", r"\bO_EXCL\b"),
))
LOCALE_COMPARE_RE = re.compile(r"(?:\?\.|\.)\s*localeCompare\b")
HARD_KERNEL_CAP_LOC, HARD_TOTAL_CAP_LOC, HARD_TOTAL_CAP_BYTES = 12000, 45000, 2306867
EVAL_SUITE_PREFIXES = ("tests/long_horizon/", "benchmarks/")
HARD_EVAL_SUITE_CAP_LOC, HARD_EVAL_SUITE_CAP_BYTES = 5000, 262144
MILESTONE_HARD_CAPS = {
    "max_loopd_core_loc": ("HARD_KERNEL_CAP_LOC", HARD_KERNEL_CAP_LOC),
    "max_total_loc": ("HARD_TOTAL_CAP_LOC", HARD_TOTAL_CAP_LOC),
    "max_total_bytes": ("HARD_TOTAL_CAP_BYTES", HARD_TOTAL_CAP_BYTES),
    "max_eval_suite_loc": ("HARD_EVAL_SUITE_CAP_LOC", HARD_EVAL_SUITE_CAP_LOC),
    "max_eval_suite_bytes": ("HARD_EVAL_SUITE_CAP_BYTES", HARD_EVAL_SUITE_CAP_BYTES),
}
ALLOWED_SVG_ROOT, HARD_MAX_SVG_FILES, HARD_MAX_SVG_BYTES_EACH = "assets/", 3, 32768
SVG_HARD_CAPS = {"max_svg_files": HARD_MAX_SVG_FILES, "max_svg_bytes_each": HARD_MAX_SVG_BYTES_EACH}
HARD_MAX_ROADMAP_BYTES, HARD_MAX_ROADMAP_LINES = 16384, 260
HARD_MAX_README_ZH_BYTES, HARD_MAX_README_ZH_LINES = 12288, 200
HARD_MAX_ROADMAP_ZH_BYTES, HARD_MAX_ROADMAP_ZH_LINES = 18432, 260
BOUNDED_DOCS = (
    ("ROADMAP.md", "roadmap", "max_roadmap_bytes", "max_roadmap_lines", HARD_MAX_ROADMAP_BYTES, HARD_MAX_ROADMAP_LINES),
    ("README.zh-CN.md", "readme_zh", "max_readme_zh_bytes", "max_readme_zh_lines", HARD_MAX_README_ZH_BYTES, HARD_MAX_README_ZH_LINES),
    ("ROADMAP.zh-CN.md", "roadmap_zh", "max_roadmap_zh_bytes", "max_roadmap_zh_lines", HARD_MAX_ROADMAP_ZH_BYTES, HARD_MAX_ROADMAP_ZH_LINES),
)
DOC_HARD_CAPS = {k: (tag, cap) for _, tag, bk, lk, hb, hl in BOUNDED_DOCS for k, cap in ((bk, hb), (lk, hl))}
SVG_FORBIDDEN_PATTERNS = tuple((n, re.compile(p, re.IGNORECASE)) for n, p in (
    ("<script", r"<\s*script\b"), ("<foreignObject", r"<\s*foreignobject\b"), ("data:image/", r"data:image/"),
    ('href="http', r"""(?:xlink:)?href\s*=\s*['"]?\s*(?:https?:|//)"""),
    ("url(http", r"""url\(\s*['"]?\s*(?:https?:|//)"""), ("@import", r"@import\b"),
))
MILESTONE_RE = re.compile(r"^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$", re.ASCII)
AUTHORIZED_MILESTONE_ADVANCES: frozenset[tuple[tuple[int, int], tuple[int, int]]] = frozenset({((0, 4), (0, 5))})
MONOTONIC_KEYS = (
    "max_readme_bytes", "max_readme_lines", "max_readme_zh_bytes", "max_readme_zh_lines",
    "max_roadmap_bytes", "max_roadmap_lines", "max_roadmap_zh_bytes", "max_roadmap_zh_lines",
    "max_total_loc", "max_total_bytes", "max_loopd_core_loc",
    "max_eval_suite_loc", "max_eval_suite_bytes", "max_svg_files", "max_svg_bytes_each",
)
FORBIDDEN_SET_KEYS = ("forbidden_dirs", "forbidden_files", "forbidden_binary_extensions", "forbidden_tag_patterns")


def _v(check: str, message: str, **kw: Any) -> dict[str, Any]:
    return {"check": check, **kw, "message": message}


def parse_nonneg_int(cfg: dict[str, Any], key: str) -> tuple[int | None, str | None]:
    if key not in cfg:
        return None, f"missing required ceiling key '{key}'"
    val = cfg[key]
    if isinstance(val, bool) or not isinstance(val, int) or val < 0:
        return None, f"invalid ceiling key '{key}': expected non-negative int, got {val!r}"
    return val, None


def parse_forbidden_set(cfg: dict[str, Any], key: str) -> set[str] | None:
    raw = cfg.get(key)
    return set(raw) if isinstance(raw, list) and all(isinstance(x, str) and x for x in raw) else None


def is_valid_svg_prefix(p: Any) -> bool:
    return isinstance(p, str) and p.startswith(ALLOWED_SVG_ROOT) and p.endswith("/") and ".." not in Path(p).parts


def is_valid_milestone_step(base_ver: tuple[int, int], head_ver: tuple[int, int]) -> bool:
    return head_ver == base_ver or (base_ver, head_ver) in AUTHORIZED_MILESTONE_ADVANCES


def parse_kernel_milestone(cfg: dict[str, Any]) -> tuple[str | None, tuple[int, int] | None]:
    if "kernel_milestone" not in cfg:
        return None, None
    raw = cfg["kernel_milestone"]
    if not isinstance(raw, str):
        return repr(raw), None
    m = MILESTONE_RE.fullmatch(raw)
    return (raw, (int(m.group(1)), int(m.group(2)))) if m else (raw, None)


def validate_config_schema(cfg: Any, label: str, is_base: bool = False) -> list[dict[str, Any]]:
    chk = "base_ref_invalid" if is_base else "config_key"
    if not isinstance(cfg, dict):
        return [_v(chk, f"{label} ratchet config must be a JSON object")]
    out: list[dict[str, Any]] = []
    ms_str, ms_ver = parse_kernel_milestone(cfg)
    if ms_ver is None:
        out.append(_v("base_ref_invalid" if is_base else "kernel_milestone",
                      f"{label}: missing/invalid kernel_milestone {ms_str!r}", key="kernel_milestone", value=ms_str))
    for k in MONOTONIC_KEYS:
        val, err = parse_nonneg_int(cfg, k)
        if err is not None or val is None:
            out.append(_v(chk, f"{label}: {err or k}", key=k))
            continue
        if k in ("max_readme_bytes", "max_readme_lines") and val <= 0:
            out.append(_v(chk, f"{label}: {k} must be > 0", key=k))
        elif k in DOC_HARD_CAPS:
            tag, cap = DOC_HARD_CAPS[k]
            if val <= 0 or val > cap:
                out.append(_v(chk if is_base else f"{tag}_hard_cap", f"{label}: {k} ({val}) outside 1..{cap}", key=k, ceiling=val, hard_cap=cap))
        elif k in SVG_HARD_CAPS and val > SVG_HARD_CAPS[k]:
            out.append(_v(chk if is_base else "svg_hard_cap", f"{label}: {k} ({val}) outside 0..{SVG_HARD_CAPS[k]}", key=k, ceiling=val, hard_cap=SVG_HARD_CAPS[k]))
        elif k in MILESTONE_HARD_CAPS and val > MILESTONE_HARD_CAPS[k][1]:
            cn, hc = MILESTONE_HARD_CAPS[k]
            hchk = "kernel_hard_cap" if k == "max_loopd_core_loc" else ("total_hard_cap" if k in ("max_total_loc", "max_total_bytes") else "eval_suite_hard_cap")
            out.append(_v(chk if is_base else hchk, f"{label}: {k} ({val}) exceeds {cn} ({hc})", key=k, ceiling=val, hard_cap=hc))
    if not isinstance(cfg.get("allowed_svg_prefix"), str):
        out.append(_v(chk, f"{label}: missing/invalid 'allowed_svg_prefix'", key="allowed_svg_prefix"))
    else:
        msf, msf_err = parse_nonneg_int(cfg, "max_svg_files")
        if msf_err is None and msf and not is_valid_svg_prefix(cfg["allowed_svg_prefix"]):
            out.append(_v(chk if is_base else "svg_allowlist_prefix", f"{label}: invalid allowed_svg_prefix {cfg['allowed_svg_prefix']!r}", key="allowed_svg_prefix", value=cfg["allowed_svg_prefix"]))
    for fk in FORBIDDEN_SET_KEYS:
        if parse_forbidden_set(cfg, fk) is None:
            out.append(_v(chk, f"{label}: missing/invalid forbidden set '{fk}'", key=fk))
    return out


def git_out(repo: Path, *args: str) -> bytes:
    proc = subprocess.run(["git", "-C", str(repo), *args], capture_output=True, check=False)
    if proc.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed: {proc.stderr.decode('utf-8', 'replace').strip()}")
    return proc.stdout


def count_lines(raw: bytes) -> int:
    return 0 if not raw else raw.count(b"\n") + (0 if raw.endswith(b"\n") else 1)


def strip_js_comments(text: str) -> str:
    return JS_TOKEN_RE.sub(lambda m: "\n" * m.group(0).count("\n") if m.group(0).startswith(("//", "/*")) else m.group(0), text)


def check_doc_budget(repo: Path, fn: str, tag: str, cfg: dict[str, Any], bk: str, lk: str) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    doc = repo / fn
    if not doc.is_file():
        return {f"{tag}_bytes": None, f"{tag}_lines": None}, [_v(tag, f"{fn} missing")]
    raw = doc.read_bytes()
    nb, nl = len(raw), count_lines(raw)
    out: list[dict[str, Any]] = []
    for k, act, u in ((bk, nb, " B"), (lk, nl, "")):
        lim, err = parse_nonneg_int(cfg, k)
        if err is None and lim is not None and act > lim:
            out.append(_v(f"{tag}_{'bytes' if u else 'lines'}", f"{fn} {act}{u} exceeds {lim}{u}", actual=act, max=lim))
    return {f"{tag}_bytes": nb, f"{tag}_lines": nl}, out


def check_readme(repo: Path, cfg: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    return check_doc_budget(repo, "README.md", "readme", cfg, "max_readme_bytes", "max_readme_lines")


def check_bounded_docs(repo: Path, cfg: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    m: dict[str, Any] = {}
    out: list[dict[str, Any]] = []
    for fn, tag, bk, lk, _, _ in BOUNDED_DOCS:
        dm, dv = check_doc_budget(repo, fn, tag, cfg, bk, lk)
        m.update(dm)
        out.extend(dv)
    return m, out


def scan_code_hygiene(repo: Path, pathspecs: tuple[str, ...]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    locks: list[dict[str, Any]] = []
    locales: list[dict[str, Any]] = []
    for entry in git_out(repo, "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", *pathspecs).split(b"\0"):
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
                    locks.append({"path": rel, "line": lineno, "pattern": name})
            if LOCALE_COMPARE_RE.search(line):
                locales.append({"path": rel, "line": lineno})
    return locks, locales


def scan_repo(repo: Path, cfg: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    tracked = [p.decode("utf-8") for p in git_out(repo, "ls-files", "-z").split(b"\0") if p]
    bin_exts = {e.lower() for e in (parse_forbidden_set(cfg, "forbidden_binary_extensions") or set())}
    forbid_dirs = [d.strip("/") for d in (parse_forbidden_set(cfg, "forbidden_dirs") or set())]
    forbid_files = parse_forbidden_set(cfg, "forbidden_files") or set()
    forbid_tags = parse_forbidden_set(cfg, "forbidden_tag_patterns") or set()
    svg_prefix = cfg.get("allowed_svg_prefix", "")
    max_svg_files = parse_nonneg_int(cfg, "max_svg_files")[0] or 0
    max_svg_bytes = parse_nonneg_int(cfg, "max_svg_bytes_each")[0] or 0
    svg_ok = is_valid_svg_prefix(svg_prefix)
    svgs: list[str] = []
    allowed_svgs: list[str] = []
    disallowed_svgs: list[str] = []
    svg_big: list[dict[str, Any]] = []
    svg_bad: list[dict[str, Any]] = []
    binaries: list[dict[str, str]] = []
    dir_hits: dict[str, int] = {}
    file_hits: list[str] = []
    bounded_paths = {fn for fn, _, bk, lk, hb, hl in BOUNDED_DOCS if (parse_nonneg_int(cfg, bk)[0] or 0) in range(1, hb + 1) and (parse_nonneg_int(cfg, lk)[0] or 0) in range(1, hl + 1)}
    total_loc = total_bytes = loopd_loc = eval_loc = eval_bytes = 0

    for rel in tracked:
        is_svg = rel.lower().endswith(".svg")
        if is_svg:
            svgs.append(rel)
        is_bin = Path(rel).suffix.lower() in bin_exts
        if is_bin:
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
            if not is_bin:
                binaries.append({"path": rel, "reason": "nul_byte"})
            if is_svg:
                disallowed_svgs.append(rel)
            continue
        if is_svg:
            if max_svg_files > 0 and svg_ok and rel.startswith(svg_prefix):
                allowed_svgs.append(rel)
                if len(raw) > max_svg_bytes:
                    svg_big.append({"path": rel, "bytes": len(raw), "max": max_svg_bytes})
                stxt = raw.decode("utf-8", errors="replace")
                for pn, pat in SVG_FORBIDDEN_PATTERNS:
                    if pat.search(stxt):
                        svg_bad.append({"path": rel, "pattern": pn})
            else:
                disallowed_svgs.append(rel)
        if not is_bin and rel not in bounded_paths:
            lines = count_lines(raw)
            if rel.startswith(EVAL_SUITE_PREFIXES):
                eval_bytes += len(raw); eval_loc += lines
            else:
                total_bytes += len(raw); total_loc += lines
                if rel.startswith("loopd/src/"):
                    loopd_loc += lines

    lock_h, loc_h = scan_code_hygiene(repo, ("loopd/src",))
    ev_lock_h, ev_loc_h = scan_code_hygiene(repo, tuple(p.rstrip("/") for p in EVAL_SUITE_PREFIXES))
    bad_tags = [t for t in git_out(repo, "tag", "--list").decode("utf-8", "replace").splitlines() if t and any(fnmatch.fnmatchcase(t, p) for p in forbid_tags)]

    out: list[dict[str, Any]] = []
    if binaries: out.append(_v("binary_files", f"found {len(binaries)} tracked binary file(s)", count=len(binaries), sample=binaries[:10]))
    if disallowed_svgs: out.append(_v("svg_files", f"found {len(disallowed_svgs)} disallowed .svg file(s)", count=len(disallowed_svgs), sample=disallowed_svgs[:10]))
    if len(allowed_svgs) > max_svg_files: out.append(_v("svg_file_ceiling", f"allowed .svg count {len(allowed_svgs)} > {max_svg_files}", actual=len(allowed_svgs), max=max_svg_files))
    if svg_big: out.append(_v("svg_bytes_ceiling", f"found {len(svg_big)} oversized .svg file(s)", count=len(svg_big), sample=svg_big[:10]))
    if svg_bad: out.append(_v("svg_unsafe_content", f"found {len(svg_bad)} unsafe .svg pattern(s)", count=len(svg_bad), sample=svg_bad[:10]))
    for d, cnt in sorted(dir_hits.items()): out.append(_v("forbidden_dir", f"forbidden dir '{d}' has {cnt} file(s)", path=d, count=cnt))
    for f in sorted(file_hits): out.append(_v("forbidden_file", f"forbidden file '{f}'", path=f))
    for chk, h, desc in (
        ("loopd_file_locks", lock_h, "file locks in loopd/src/"), ("loopd_locale_compare", loc_h, ".localeCompare() in loopd/src/"),
        ("eval_suite_file_locks", ev_lock_h, "file locks in eval suites"), ("eval_suite_locale_compare", ev_loc_h, ".localeCompare() in eval suites"),
    ):
        if h: out.append(_v(chk, f"found {len(h)} {desc}", count=len(h), sample=h[:10]))
    for k, act, chk, u in (
        ("max_total_loc", total_loc, "loc_ceiling", ""), ("max_loopd_core_loc", loopd_loc, "loc_ceiling", ""),
        ("max_eval_suite_loc", eval_loc, "loc_ceiling", ""), ("max_total_bytes", total_bytes, "bytes_ceiling", " B"),
        ("max_eval_suite_bytes", eval_bytes, "bytes_ceiling", " B"),
    ):
        ceil, err = parse_nonneg_int(cfg, k)
        if err is None and ceil is not None and act > ceil:
            out.append(_v(chk, f"{k} exceeded: {act}{u} > {ceil}{u}", key=k, actual=act, max=ceil))
    if bad_tags: out.append(_v("tag_hygiene", f"found {len(bad_tags)} forbidden tag(s)", count=len(bad_tags), sample=bad_tags[:10]))

    metrics = {
        "tracked_files": len(tracked), "total_loc": total_loc, "total_bytes": total_bytes,
        "eval_suite_loc": eval_loc, "eval_suite_bytes": eval_bytes, "loopd_core_loc": loopd_loc,
        "binary_files": len(binaries), "svg_files": len(svgs), "allowed_svg_files": len(allowed_svgs),
        "disallowed_svg_files": len(disallowed_svgs), "forbidden_dir_files": sum(dir_hits.values()),
        "forbidden_files": len(file_hits), "loopd_file_lock_hits": len(lock_h), "loopd_locale_compare_hits": len(loc_h),
        "eval_suite_file_lock_hits": len(ev_lock_h), "eval_suite_locale_compare_hits": len(ev_loc_h), "forbidden_tags": len(bad_tags),
    }
    return metrics, out


def check_base_ref(
    repo: Path, cfg_rel: str, cfg: dict[str, Any], base_ref: str,
    keys: tuple[str, ...] = MONOTONIC_KEYS, check_forbidden_sets: bool = True,
) -> list[dict[str, Any]]:
    if not isinstance(base_ref, str) or not base_ref.strip():
        return [_v("base_ref_invalid", "blank --base-ref is forbidden", base_ref=base_ref)]
    rev = subprocess.run(["git", "-C", str(repo), "rev-parse", "--verify", "--end-of-options", f"{base_ref}^{{commit}}"], capture_output=True, check=False)
    if rev.returncode != 0:
        err = rev.stderr.decode("utf-8", "replace").strip() or f"git rev-parse exited {rev.returncode}"
        return [_v("base_ref_unavailable", f"failed to resolve base commit '{base_ref}': {err}", base_ref=base_ref, config=cfg_rel)]
    resolved_sha = rev.stdout.decode("utf-8", "replace").strip()
    proc = subprocess.run(["git", "-C", str(repo), "show", f"{resolved_sha}:{cfg_rel}"], capture_output=True, check=False)
    if proc.returncode != 0:
        err = proc.stderr.decode("utf-8", "replace").strip() or f"git show exited {proc.returncode}"
        return [_v("base_ref_unavailable", f"failed to read '{resolved_sha}:{cfg_rel}': {err}", base_ref=base_ref, config=cfg_rel)]
    try:
        base_cfg = json.loads(proc.stdout.decode("utf-8"))
    except Exception as exc:
        return [_v("base_ref_invalid", f"invalid JSON in '{base_ref}:{cfg_rel}': {exc}", base_ref=base_ref, config=cfg_rel)]
    if not isinstance(base_cfg, dict):
        return [_v("base_ref_invalid", f"base '{base_ref}:{cfg_rel}' must be a JSON object", base_ref=base_ref, config=cfg_rel)]

    out = validate_config_schema(base_cfg, f"base '{base_ref}'", is_base=True) + validate_config_schema(cfg, "head", is_base=False)
    b_str, b_ver = parse_kernel_milestone(base_cfg)
    h_str, h_ver = parse_kernel_milestone(cfg)
    if b_ver is not None and h_ver is not None:
        if h_ver < b_ver: out.append(_v("ratchet_milestone_regression", f"refusing milestone regression: {b_str} -> {h_str}", base=b_str, current=h_str))
        elif not is_valid_milestone_step(b_ver, h_ver): out.append(_v("ratchet_milestone_skip", f"refusing unauthorized milestone jump: {b_str} -> {h_str}", base=b_str, current=h_str))
    ms_adv = b_ver is not None and h_ver is not None and h_ver > b_ver and is_valid_milestone_step(b_ver, h_ver)

    if check_forbidden_sets:
        for fk in FORBIDDEN_SET_KEYS:
            bs = parse_forbidden_set(base_cfg, fk)
            if bs is None: continue
            hs = parse_forbidden_set(cfg, fk)
            if hs is None: out.append(_v("ratchet_forbidden_set_monotonicity", f"refusing removal/invalid '{fk}'", key=fk, removed=sorted(bs)))
            else:
                rem = sorted(bs - hs)
                if rem: out.append(_v("ratchet_forbidden_set_monotonicity", f"refusing removal from '{fk}': {', '.join(rem)}", key=fk, removed=rem))

    for k in keys:
        bv, berr = parse_nonneg_int(base_cfg, k)
        if berr is not None or bv is None: continue
        hv, herr = parse_nonneg_int(cfg, k)
        if herr is not None or hv is None:
            if k not in cfg: out.append(_v("ratchet_monotonicity", f"refusing removal of {k} (base={bv})", key=k, base=bv, current=None))
            continue
        if k in MILESTONE_HARD_CAPS and ms_adv:
            cn, hc = MILESTONE_HARD_CAPS[k]
            if hv > hc: out.append(_v("ratchet_monotonicity", f"milestone raise {k}={hv} > {cn} ({hc})", key=k, base=bv, current=hv, hard_cap=hc))
        elif hv > bv:
            out.append(_v("ratchet_monotonicity", f"refusing ceiling increase on {k}: {bv} -> {hv}", key=k, base=bv, current=hv))
    return out


def ratchet_ceilings(cfg_path: Path, cfg: dict[str, Any], metrics: dict[str, Any], dry_run: bool) -> tuple[dict[str, Any], dict[str, dict[str, int]], list[dict[str, Any]]]:
    upd, changes, errs = dict(cfg), {}, []
    for k, act, az in (("max_total_loc", metrics["total_loc"], True), ("max_loopd_core_loc", metrics["loopd_core_loc"], False),
                       ("max_eval_suite_loc", metrics["eval_suite_loc"], True), ("max_eval_suite_bytes", metrics["eval_suite_bytes"], True)):
        cur, err = parse_nonneg_int(cfg, k)
        if err is not None or cur is None: continue
        if act > cur: errs.append(_v("update_ceilings", f"cannot raise {k}: {act} > {cur}", key=k, actual=act, max=cur))
        elif act < cur and (az or act > 0): changes[k] = {"old": cur, "new": act}; upd[k] = act
    if changes and not errs and not dry_run:
        cfg_path.write_text(json.dumps(upd, indent=2) + "\n", encoding="utf-8")
        return upd, changes, errs
    return cfg, changes, errs


def _req(cond: bool, msg: str) -> None:
    if not cond: raise RuntimeError(f"ratchet self-test failed: {msg}")


def run_self_test() -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="ratchet-selftest-") as td:
        repo = Path(td)
        git_out(repo, "init", "-q"); git_out(repo, "config", "user.name", "st"); git_out(repo, "config", "user.email", "st@loopd.local"); git_out(repo, "config", "commit.gpgsign", "false")
        (repo / ".github").mkdir(parents=True, exist_ok=True); (repo / "README.md").write_text("# test\n", encoding="utf-8")
        base_cfg: dict[str, Any] = {
            "kernel_milestone": "v0.4", "max_readme_bytes": 10240, "max_readme_lines": 200, "max_readme_zh_bytes": 12288, "max_readme_zh_lines": 200,
            "max_roadmap_bytes": 16384, "max_roadmap_lines": 260, "max_roadmap_zh_bytes": 18432, "max_roadmap_zh_lines": 260,
            "max_total_loc": 33400, "max_total_bytes": 1518000, "max_loopd_core_loc": 7275, "max_eval_suite_loc": 1649, "max_eval_suite_bytes": 114478,
            "allowed_svg_prefix": "assets/", "max_svg_files": 3, "max_svg_bytes_each": 32768,
            "forbidden_dirs": ["loopx", "docs"], "forbidden_files": ["pyproject.toml", "setup.py"],
            "forbidden_binary_extensions": [".png", ".exe"], "forbidden_tag_patterns": ["runtime-main-*", "desktop-main-*"],
        }
        cfg_rel = ".github/ratchet.json"
        (repo / cfg_rel).write_text(json.dumps(base_cfg, indent=2) + "\n", encoding="utf-8")
        git_out(repo, "add", "README.md", cfg_rel); git_out(repo, "commit", "-q", "-m", "base")
        base_sha = git_out(repo, "rev-parse", "HEAD").decode().strip()

        def commit_cfg(branch: str, raw: str) -> str:
            git_out(repo, "checkout", "-q", "-B", branch, base_sha)
            (repo / cfg_rel).write_text(raw, encoding="utf-8")
            git_out(repo, "commit", "-q", "-am", branch)
            sha = git_out(repo, "rev-parse", "HEAD").decode().strip()
            git_out(repo, "checkout", "-q", base_sha)
            return sha

        v05_cfg = dict(base_cfg, kernel_milestone="v0.5", max_loopd_core_loc=8750, max_total_loc=42000, max_total_bytes=1950000, max_eval_suite_loc=2200, max_eval_suite_bytes=163840)
        bad_json_sha = commit_cfg("bad-json", "{bad\n")
        v05_sha = commit_cfg("v05-base", json.dumps(v05_cfg) + "\n")
        inc_shas = [(commit_cfg(f"no-{k}", json.dumps({x: y for x, y in base_cfg.items() if x != k}) + "\n"), k) for k in ("kernel_milestone", "max_total_loc", "forbidden_dirs")]

        checks = 0
        _req(check_base_ref(repo, cfg_rel, base_cfg, base_sha) == [], "same base pass")
        _req(check_base_ref(repo, cfg_rel, v05_cfg, base_sha) == [], "v0.4->v0.5 pass")
        checks += 2
        for ref, want in (("refs/heads/nope-999", "base_ref_unavailable"), (f"{base_sha}^{{tree}}", "base_ref_unavailable"), ("HEAD^{tree}", "base_ref_unavailable"), ("", "base_ref_invalid"), ("   ", "base_ref_invalid"), (bad_json_sha, "base_ref_invalid")):
            _req(any(v["check"] == want for v in check_base_ref(repo, cfg_rel, base_cfg, ref)), f"bad base {ref!r}")
            checks += 1
        for sha, mk in inc_shas:
            _req(any(v["check"] == "base_ref_invalid" and v.get("key") == mk for v in check_base_ref(repo, cfg_rel, base_cfg, sha)), f"missing base key {mk}")
            checks += 1
        for k, (_, hc) in MILESTONE_HARD_CAPS.items():
            _req(any(v["check"] == "ratchet_monotonicity" and v.get("key") == k for v in check_base_ref(repo, cfg_rel, dict(base_cfg, **{k: int(base_cfg[k]) + 1}), base_sha)), f"same-ms {k}")
            _req(any(v["check"] == "ratchet_monotonicity" and v.get("key") == k for v in check_base_ref(repo, cfg_rel, dict(base_cfg, kernel_milestone="v0.5", **{k: hc + 1}), base_sha)), f"hardcap {k}")
            checks += 2
        for dk in ("max_readme_bytes", "max_readme_lines", "max_roadmap_bytes", "max_roadmap_zh_bytes"):
            _req(any(v["check"] == "ratchet_monotonicity" and v.get("key") == dk for v in check_base_ref(repo, cfg_rel, dict(base_cfg, kernel_milestone="v0.5", **{dk: int(base_cfg[dk]) + 1}), base_sha)), f"doc {dk}")
            checks += 1
        for bsha, ms, want in (
            (base_sha, "v0.3", "ratchet_milestone_regression"), (base_sha, "v0.6", "ratchet_milestone_skip"),
            (base_sha, "v1.0", "ratchet_milestone_skip"), (v05_sha, "v0.6", "ratchet_milestone_skip"),
            (v05_sha, "v1.0", "ratchet_milestone_skip"), (base_sha, "v0.5.0", "kernel_milestone"),
            (base_sha, "v04.5", "kernel_milestone"), (base_sha, "v0.05", "kernel_milestone"), (base_sha, "v\uff10.5", "kernel_milestone"),
        ):
            _req(any(v["check"] == want for v in check_base_ref(repo, cfg_rel, dict(v05_cfg if bsha == v05_sha else base_cfg, kernel_milestone=ms), bsha)), f"ms {ms}")
            checks += 1
        _req(any(v["check"] == "config_key" and v.get("key") == "max_total_loc" for v in check_base_ref(repo, cfg_rel, dict(base_cfg, max_total_loc=True), base_sha)), "bool ceiling")
        checks += 1
        for fk in FORBIDDEN_SET_KEYS:
            _req(any(v["check"] == "ratchet_forbidden_set_monotonicity" and v.get("key") == fk for v in check_base_ref(repo, cfg_rel, dict(base_cfg, kernel_milestone="v0.5", **{fk: list(base_cfg[fk][1:])}), base_sha)), f"rm {fk}")
            _req(any(v["check"] == "ratchet_forbidden_set_monotonicity" and v.get("key") == fk for v in check_base_ref(repo, cfg_rel, {x: y for x, y in base_cfg.items() if x != fk}, base_sha)), f"drop {fk}")
            checks += 2
        (repo / cfg_rel).write_text(json.dumps(dict(base_cfg, forbidden_dirs=base_cfg["forbidden_dirs"][1:])) + "\n", encoding="utf-8")
        p1 = subprocess.run([sys.executable, __file__, "--check-readme", "--base-ref", base_sha, "--json"], cwd=repo, capture_output=True, text=True)
        _req(p1.returncode != 0 and "ratchet_forbidden_set_monotonicity" in p1.stdout, "--check-readme bypass")
        p2 = subprocess.run([sys.executable, __file__, "--check-readme", "--base-ref", "", "--json"], cwd=repo, capture_output=True, text=True)
        _req(p2.returncode != 0 and "base_ref_invalid" in p2.stdout, "blank --base-ref")
        checks += 2
    return {"self_test": "PASS", "checks_verified": checks}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Hard blocking anti-entropy ratchet gate for loopd.")
    ap.add_argument("--config", default=".github/ratchet.json")
    ap.add_argument("--check-readme", action="store_true")
    ap.add_argument("--update-ceilings", action="store_true")
    ap.add_argument("--base-ref", default=None)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--self-test", action="store_true")
    args = ap.parse_args(argv)
    if args.self_test:
        print(json.dumps(run_self_test(), indent=2))
        return 0
    repo = Path(git_out(Path.cwd(), "rev-parse", "--show-toplevel").decode("utf-8").strip())
    cfg_path = (repo / args.config).resolve()
    cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
    cfg_rel = cfg_path.relative_to(repo).as_posix()
    violations = validate_config_schema(cfg, "head", is_base=False)
    metrics, rv = check_readme(repo, cfg); violations.extend(rv)
    updates: dict[str, dict[str, int]] = {}
    if not args.check_readme:
        dm, dv = check_bounded_docs(repo, cfg); metrics.update(dm); violations.extend(dv)
        rm, rev = scan_repo(repo, cfg); metrics.update(rm); violations.extend(rev)
    if args.base_ref is not None:
        violations.extend(check_base_ref(repo, cfg_rel, cfg, args.base_ref, MONOTONIC_KEYS, check_forbidden_sets=True))
    if not args.check_readme and args.update_ceilings:
        cfg, updates, ue = ratchet_ceilings(cfg_path, cfg, metrics, args.dry_run); violations.extend(ue)
    ms_str, _ = parse_kernel_milestone(cfg)
    ceilings = {k: v for k in MONOTONIC_KEYS for v, e in (parse_nonneg_int(cfg, k),) if e is None and v is not None}
    report = {
        "passed": not violations, "dry_run": args.dry_run, "mode": "readme-only" if args.check_readme else "full",
        "kernel_milestone": ms_str, "hard_kernel_cap_loc": HARD_KERNEL_CAP_LOC, "hard_total_cap_loc": HARD_TOTAL_CAP_LOC,
        "hard_total_cap_bytes": HARD_TOTAL_CAP_BYTES, "hard_eval_suite_cap_loc": HARD_EVAL_SUITE_CAP_LOC,
        "hard_eval_suite_cap_bytes": HARD_EVAL_SUITE_CAP_BYTES, "hard_max_svg_files": HARD_MAX_SVG_FILES,
        "hard_max_svg_bytes_each": HARD_MAX_SVG_BYTES_EACH, "hard_max_roadmap_bytes": HARD_MAX_ROADMAP_BYTES,
        "hard_max_roadmap_lines": HARD_MAX_ROADMAP_LINES, "hard_max_readme_zh_bytes": HARD_MAX_README_ZH_BYTES,
        "hard_max_readme_zh_lines": HARD_MAX_README_ZH_LINES, "hard_max_roadmap_zh_bytes": HARD_MAX_ROADMAP_ZH_BYTES,
        "hard_max_roadmap_zh_lines": HARD_MAX_ROADMAP_ZH_LINES, "metrics": metrics, "ceilings": ceilings,
        "ceiling_updates": updates, "violation_count": len(violations), "violations": violations,
    }
    if args.json: print(json.dumps(report, indent=2))
    else:
        print(f"{'[DRY-RUN] ' if args.dry_run else ''}loopd ratchet gate: {'PASS' if report['passed'] else 'FAIL'} ({len(violations)} violation(s))")
        for v in violations: print(f"  [FAIL] {v['check']}: {v['message']}")
        for k, d in updates.items(): print(f"  [RATCHET] {'would lower' if args.dry_run else 'lowered'} {k}: {d['old']} -> {d['new']}")
        print(json.dumps(report, indent=2))
    return 0 if (report["passed"] or args.dry_run) else 1


if __name__ == "__main__":
    sys.exit(main())
