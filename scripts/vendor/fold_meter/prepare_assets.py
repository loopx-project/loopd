"""Hydrate the LoopX fold-meter tokenizer subset on demand for builds or dev checkouts.

Supports build-time hydration from an installed ``node_modules/gpt-tokenizer``
package or from the SHA-512-pinned upstream npm archive without committing
~206.7K LOC of generated BPE rank tables into git.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import importlib.util
import os
import shutil
import tarfile
from pathlib import Path
from tempfile import TemporaryDirectory

METER_ASSETS_REL = Path("loopx") / "control_plane" / "meter_assets"
ENV_ARCHIVE = "LOOPX_FOLD_METER_ARCHIVE"
ENV_NODE_PACKAGE = "LOOPX_GPT_TOKENIZER_DIR"


def _load_verify_vendor():
    verify_path = Path(__file__).resolve().with_name("verify_vendor.py")
    spec = importlib.util.spec_from_file_location("_loopx_fold_meter_verify_vendor", verify_path)
    if spec is None or spec.loader is None:
        raise ImportError(f"unable to load verifier module from {verify_path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _expected_assets() -> list[str]:
    expected = Path(__file__).resolve().with_name("assets.txt").read_text(encoding="utf-8").splitlines()
    for key in expected:
        rel = Path(key)
        if not key or rel.is_absolute() or ".." in rel.parts:
            raise ValueError(f"invalid relative asset path: {key!r}")
    return expected


def _asset_inventory(assets_dir: Path) -> list[str]:
    if not assets_dir.is_dir():
        return []
    return sorted(
        p.relative_to(assets_dir).as_posix()
        for p in assets_dir.rglob("*")
        if p.is_file() or p.is_symlink()
    )


def _matches_source_tree(source_dir: Path, dest_dir: Path, expected: list[str]) -> bool:
    if _asset_inventory(dest_dir) != expected:
        return False
    for key in expected:
        src = source_dir / key
        dst = dest_dir / key
        if dst.is_symlink() or not src.is_file() or dst.read_bytes() != src.read_bytes():
            return False
    return True


def _replace_directory(staging: Path, dest: Path) -> None:
    backup: Path | None = None
    if dest.exists() or dest.is_symlink():
        backup = dest.with_name(f".{dest.name}.old.{os.getpid()}")
        if backup.exists() or backup.is_symlink():
            shutil.rmtree(backup) if backup.is_dir() and not backup.is_symlink() else backup.unlink()
        dest.rename(backup)
    try:
        staging.rename(dest)
    except Exception:
        if backup is not None and backup.exists() and not dest.exists():
            backup.rename(dest)
        raise
    finally:
        if backup is not None and (backup.exists() or backup.is_symlink()):
            shutil.rmtree(backup) if backup.is_dir() and not backup.is_symlink() else backup.unlink()


def _resolve_package_dir(candidate: Path) -> Path:
    resolved = candidate.resolve()
    nested = resolved / "gpt-tokenizer"
    if nested.is_dir() and (nested / "cjs").is_dir():
        return nested
    return resolved


def prepare(archive_path: Path, checkout: Path, *, dest: Path | None = None) -> Path:
    """Hydrate ``meter_assets`` from the SHA-512-pinned upstream npm ``.tgz`` archive."""
    verifier = _load_verify_vendor()
    dest_dir = (dest if dest is not None else checkout / METER_ASSETS_REL).resolve()
    if dest_dir.exists():
        verifier.verify(archive_path, dest_dir)
        return dest_dir
    expected = _expected_assets()
    dest_dir.parent.mkdir(parents=True, exist_ok=True)
    with archive_path.open("rb") as infile:
        if base64.b64encode(hashlib.file_digest(infile, "sha512").digest()).decode() != verifier.PINNED_SHA512:
            raise ValueError("archive integrity mismatch")
        infile.seek(0)
        with TemporaryDirectory(dir=dest_dir.parent) as tmp, tarfile.open(fileobj=infile) as archive:
            staging = Path(tmp) / "meter_assets"
            for key in expected:
                entry = archive.getmember("package/" + key)
                if not entry.isfile():
                    raise ValueError(f"unexpected archive member: {key}")
                extracted = archive.extractfile(entry)
                if extracted is None:
                    raise ValueError(f"unreadable archive member: {key}")
                output = staging / key
                output.parent.mkdir(parents=True, exist_ok=True)
                output.write_bytes(extracted.read())
            verifier.verify(archive_path, staging)
            _replace_directory(staging, dest_dir)
    return dest_dir


def prepare_from_node_modules(
    package_dir: Path,
    checkout: Path | None = None,
    *,
    dest: Path | None = None,
) -> Path:
    """Hydrate ``meter_assets`` from an installed ``node_modules/gpt-tokenizer`` directory."""
    source_root = _resolve_package_dir(package_dir)
    if not source_root.is_dir():
        raise FileNotFoundError(f"gpt-tokenizer package directory not found: {source_root}")
    expected = _expected_assets()
    dest_dir = (dest if dest is not None else (checkout or Path.cwd()) / METER_ASSETS_REL).resolve()
    if dest_dir.exists() and _matches_source_tree(source_root, dest_dir, expected):
        return dest_dir
    dest_dir.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=dest_dir.parent) as tmp:
        staging = Path(tmp) / "meter_assets"
        for key in expected:
            src = source_root / key
            if src.is_symlink():
                resolved_src = src.resolve()
                if not resolved_src.is_relative_to(source_root):
                    raise ValueError(f"symlink escapes package directory: {key}")
                src = resolved_src
            if not src.is_file():
                raise FileNotFoundError(f"missing required gpt-tokenizer asset: {key}")
            output = staging / key
            output.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(src, output)
        _replace_directory(staging, dest_dir)
    return dest_dir


def hydrate_meter_assets(
    checkout: Path,
    *,
    target_root: Path | None = None,
    archive_path: Path | None = None,
    node_modules_dir: Path | None = None,
    optional: bool = False,
) -> Path | None:
    """Build-time hydration hook for wheels, sdists, and local checkouts.

    Resolution order:
    1. Explicit ``archive_path`` or ``LOOPX_FOLD_METER_ARCHIVE`` (pinned ``.tgz``).
    2. Explicit ``node_modules_dir``, ``LOOPX_GPT_TOKENIZER_DIR``, or
       ``<checkout>/node_modules/gpt-tokenizer``.
    3. Pre-hydrated ``<checkout>/loopx/control_plane/meter_assets`` (copied into
       ``target_root`` when staging a wheel outside the git checkout).
    """
    checkout_root = Path(checkout).resolve()
    dest_dir = ((Path(target_root).resolve() if target_root is not None else checkout_root) / METER_ASSETS_REL)

    resolved_archive = archive_path or (
        Path(os.environ[ENV_ARCHIVE]) if os.environ.get(ENV_ARCHIVE) else None
    )
    if resolved_archive is not None:
        return prepare(resolved_archive, checkout_root, dest=dest_dir)

    candidates: list[Path] = []
    if node_modules_dir is not None:
        candidates.append(Path(node_modules_dir))
    if os.environ.get(ENV_NODE_PACKAGE):
        candidates.append(Path(os.environ[ENV_NODE_PACKAGE]))
    candidates.append(checkout_root / "node_modules" / "gpt-tokenizer")

    for candidate in candidates:
        pkg = _resolve_package_dir(candidate)
        if pkg.is_dir() and (pkg / "cjs" / "encoding" / "o200k_base.js").is_file():
            return prepare_from_node_modules(pkg, checkout_root, dest=dest_dir)

    existing = checkout_root / METER_ASSETS_REL
    expected = _expected_assets()
    if _asset_inventory(existing) == expected and all(not (existing / k).is_symlink() for k in expected):
        if existing.resolve() == dest_dir.resolve():
            return dest_dir
        return prepare_from_node_modules(existing, checkout_root, dest=dest_dir)

    if optional:
        return None
    raise FileNotFoundError(
        "Unable to hydrate loopx/control_plane/meter_assets: install gpt-tokenizer@4.1.2 into "
        "node_modules, set LOOPX_GPT_TOKENIZER_DIR / LOOPX_FOLD_METER_ARCHIVE, or pass --archive."
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", nargs="?", type=Path, help="Pinned gpt-tokenizer-4.1.2.tgz archive")
    parser.add_argument("checkout_pos", nargs="?", type=Path, help="Repository checkout directory")
    parser.add_argument("--checkout", type=Path, default=None, help="Repository checkout directory (default: .)")
    parser.add_argument("--target-root", type=Path, default=None, help="Optional build staging root (e.g. build/lib)")
    parser.add_argument("--archive", dest="archive_opt", type=Path, default=None, help="Pinned npm .tgz archive")
    parser.add_argument(
        "--from-node-modules",
        nargs="?",
        const="",
        default=None,
        help="Hydrate from node_modules/gpt-tokenizer (optional explicit path)",
    )
    parser.add_argument("--hydrate", action="store_true", help="Auto-hydrate from archive or node_modules")
    parser.add_argument("--optional", action="store_true", help="Return 0 if no upstream tokenizer source is found")
    args = parser.parse_args(argv)

    checkout = args.checkout or args.checkout_pos or Path(".")
    dest = (args.target_root / METER_ASSETS_REL) if args.target_root is not None else None

    if args.from_node_modules is not None:
        pkg_dir = Path(args.from_node_modules) if args.from_node_modules else (checkout / "node_modules" / "gpt-tokenizer")
        hydrated = prepare_from_node_modules(pkg_dir, checkout, dest=dest)
        print(hydrated)
        return 0

    if args.hydrate or args.archive_opt is not None or (args.archive is None and args.checkout_pos is None):
        hydrated = hydrate_meter_assets(
            checkout,
            target_root=args.target_root,
            archive_path=args.archive_opt,
            optional=args.optional,
        )
        if hydrated is not None:
            print(hydrated)
        return 0

    if args.archive is None or args.checkout_pos is None:
        parser.error("Provide <archive.tgz> <checkout>, --from-node-modules, or --hydrate")
    hydrated = prepare(args.archive, args.checkout_pos, dest=dest)
    print(hydrated)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
