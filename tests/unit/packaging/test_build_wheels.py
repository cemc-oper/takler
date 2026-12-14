"""Check that release probes fail closed on stale artifacts or an unrelated install."""

from pathlib import Path
import runpy
import sys
from types import SimpleNamespace

import pytest


@pytest.fixture
def builder():
    return runpy.run_path(str(Path(__file__).parents[3] / "scripts/build_wheels.py"))


def test_reject_existing_directory(builder, tmp_path):
    with pytest.raises(FileExistsError):
        builder["build"](tmp_path, True)


@pytest.mark.parametrize("name", ["takler_core_native", "takler_summary_kernel"])
def test_probe_requires_matched_interface(builder, tmp_path, monkeypatch, name):
    module = SimpleNamespace(
        __file__=str(tmp_path / "lib" / name / "__init__.py"),
        SERVICE_API=0,
        API_VERSION=0,
        LiveCore=object,
    )
    monkeypatch.setitem(sys.modules, name, module)
    monkeypatch.setattr(builder["metadata"], "version", lambda _: "0.1")
    monkeypatch.setattr(sys, "prefix", str(tmp_path / "other"))
    probe = builder["inspect_install"]
    with pytest.raises(ValueError):
        probe([name])
    monkeypatch.setattr(sys, "prefix", str(tmp_path))
    with pytest.raises(RuntimeError, match="incompatible"):
        probe([name])
    module.SERVICE_API = 4
    module.API_VERSION = 1
    assert probe([name])[name]["origin"] == f"lib/{name}/__init__.py"
