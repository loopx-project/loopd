from __future__ import annotations

from pathlib import Path


BUNDLED_EXTENSION_PACKAGES: dict[str, str] = {}
BUNDLED_EXTENSION_IDS = tuple(BUNDLED_EXTENSION_PACKAGES)


def bundled_extension_manifest(extension_id: str) -> Path:
    from importlib import resources

    wanted = str(extension_id or "").strip()
    package = BUNDLED_EXTENSION_PACKAGES.get(wanted)
    if package is None:
        raise ValueError(
            f"unknown bundled extension `{wanted}`; expected one of "
            f"{list(BUNDLED_EXTENSION_IDS)}"
        )
    manifest = resources.files(package).joinpath("extension.toml")
    return Path(str(manifest))
