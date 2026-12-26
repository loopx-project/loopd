from __future__ import annotations

from pathlib import Path

import pytest

from loopx import paths


def _simulate_installed_package(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> tuple[Path, Path]:
    site_packages = tmp_path / "venv" / "lib" / "python3.12" / "site-packages"
    package_root = site_packages / "loopx"
    monkeypatch.setattr(paths, "__file__", str(package_root / "paths.py"))
    return site_packages, package_root


def test_default_public_scan_root_is_the_installed_loopx_package(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    site_packages, package_root = _simulate_installed_package(monkeypatch, tmp_path)

    resolved = Path(paths.default_public_scan_root())

    assert resolved == package_root
    assert resolved != site_packages
