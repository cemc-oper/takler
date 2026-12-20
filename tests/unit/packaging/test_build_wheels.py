"""Check that release probes fail closed on stale artifacts or an unrelated install."""

import json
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
    module.SERVICE_API = 10
    module.API_VERSION = 1
    assert probe([name])[name]["origin"] == f"lib/{name}/__init__.py"


@pytest.fixture
def bundle(tmp_path, builder):
    packages = {}
    for name in builder["PROJECTS"]:
        wheel = tmp_path / f"{name}-1.whl"
        wheel.write_bytes(b"wheel")
        packages[name] = {"wheel": wheel.name, "sha256": builder["sha256"](wheel)}
    manifest = tmp_path / "manifest.json"
    manifest.write_text(
        json.dumps({"packages": packages, "target": builder["native_target"]()}),
        encoding="utf-8",
    )
    return tmp_path


def test_client_is_portable_but_extensions_are_specific(bundle, builder):
    verify = builder["verify"]
    verify(bundle, True)
    manifest = bundle / "manifest.json"
    record = json.loads(manifest.read_text(encoding="utf-8"))
    record["target"]["abi"] = "other"
    manifest.write_text(json.dumps(record), encoding="utf-8")
    with pytest.raises(ValueError, match="target Python"):
        verify(bundle, False)
    verify(bundle, True, client_only=True)
    assert list(builder["selected_packages"](True, True)) == ["takler"]


def test_summary_can_be_omitted_and_client_needs_no_core(bundle, builder):
    verify = builder["verify"]
    (bundle / "takler_summary_kernel-1.whl").unlink()
    with pytest.raises(ValueError, match="takler_summary_kernel"):
        verify(bundle, True)
    verify(bundle, False)
    (bundle / "takler_core_native-1.whl").unlink()
    with pytest.raises(ValueError, match="takler_core_native"):
        verify(bundle, False)
    verify(bundle, False, client_only=True)


def test_reject_changed_or_ambiguous_wheel(bundle, builder):
    verify = builder["verify"]
    (bundle / "takler-1.whl").write_bytes(b"modified")
    with pytest.raises(ValueError, match="Cannot verify takler"):
        verify(bundle, True)
    (bundle / "takler-2.whl").write_bytes(b"other")
    with pytest.raises(ValueError, match="one matching takler"):
        verify(bundle, True)
