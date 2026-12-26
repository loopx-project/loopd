"""Package LoopX distributions with locked OAR runtime assets, while editable setup stays cheap."""

import importlib.util
import shutil
from contextlib import contextmanager
from pathlib import Path

from setuptools import setup
from setuptools.command.bdist_wheel import bdist_wheel
from setuptools.command.build_py import build_py
from setuptools.command.sdist import sdist


@contextmanager
def oar_dependencies():
    root = Path(__file__).parent
    if not (root / "loopx/control_plane/oar/session_host_server.ts").is_file():
        yield lambda _destination: None
        return
    spec = importlib.util.spec_from_file_location(
        "oar_distribution", root / "loopx/hosts/oar_distribution.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    with module.prepared_oar_bundle(root) as bundle:
        yield lambda destination: module.copy_oar_bundle(bundle, Path(destination))


def clear_built_package(directory):
    stale = Path(directory) / "loopx"
    source = (Path(__file__).parent / "loopx").resolve()
    destination = stale.resolve()
    if destination.is_relative_to(source) or source.is_relative_to(destination):
        raise RuntimeError("build destination must be outside the LoopX source package")
    if stale.exists():
        shutil.rmtree(stale)


class BuildLoopX(build_py):
    def run(self):
        if self.editable_mode:
            super().run()
            return
        with oar_dependencies() as copy_dependencies:
            # setuptools copies changed files but does not remove deleted modules or
            # package data. Rebuild only our package cleanly before staging OAR assets.
            clear_built_package(self.build_lib)
            super().run()
            copy_dependencies(self.build_lib)


class WheelLoopX(bdist_wheel):
    def run(self):
        if not self.skip_build:
            self.run_command("build")
        # Failed or --keep-temp builds can retain a second copy of deleted files.
        clear_built_package(self.bdist_dir)
        super().run()


class SourceLoopX(sdist):
    def make_release_tree(self, base_dir, files):
        with oar_dependencies() as copy_dependencies:
            super().make_release_tree(base_dir, files)
            copy_dependencies(base_dir)


setup(
    cmdclass={
        "build_py": BuildLoopX,
        "bdist_wheel": WheelLoopX,
        "sdist": SourceLoopX,
    }
)
