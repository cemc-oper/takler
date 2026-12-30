"""Exercise format, ABI, interface and payload checks without compiling wheels."""

import json
from pathlib import Path
import runpy
import sys
from types import SimpleNamespace
from zipfile import ZipFile

import pytest


@pytest.fixture
def builder():
    return runpy.run_path(str(Path(__file__).parents[3] / "scripts/build_wheels.py"))


def test_reject_existing_directory(builder, tmp_path):
    with pytest.raises(FileExistsError):
        builder["build"](tmp_path)


def test_probe_requires_matched_interface(builder, tmp_path, monkeypatch):
    name = builder["CORE"]
    module = SimpleNamespace(__file__=str(tmp_path / name / "__init__.py"))
    monkeypatch.setitem(sys.modules, name, module)
    monkeypatch.setattr(builder["metadata"], "version", lambda _: "0.1.8")
    monkeypatch.setattr(sys, "prefix", str(tmp_path / "other"))
    probe = builder["inspect_install"]
    with pytest.raises(ValueError):
        probe([name])
    monkeypatch.setattr(sys, "prefix", str(tmp_path))
    with pytest.raises(RuntimeError, match="incompatible Core"):
        probe([name])
    from takler._native import capabilities

    monkeypatch.setattr(capabilities, "supports_service", lambda module: True)
    module.API_VERSION = 1
    with pytest.raises(RuntimeError, match="incompatible combined Summary"):
        probe([name])
    monkeypatch.setattr(capabilities, "supports_summary", lambda module: True)
    with pytest.raises(RuntimeError, match="incompatible embedded"):
        probe([name])


@pytest.fixture
def bundle(tmp_path, builder):
    packages = {}
    py = sys.implementation.cache_tag.replace("cpython-", "cp")
    for name in builder["PROJECTS"]:
        native = name != "takler"
        version = "0.1.8" if native else "1"
        tag = f"{py}-{py}-linux_x86_64" if native else "py3-none-any"
        wheel = tmp_path / f"{name}-{version}-{tag}.whl"
        metadata = f"Name: {name}\nVersion: {version}\n"
        if not native:
            for extra in ("server", "native"):
                metadata += (
                    f'Requires-Dist: takler-core-native==0.1.8; extra == "{extra}"\n'
                )
        with ZipFile(wheel, "w") as archive:
            archive.writestr(f"{name}-{version}.dist-info/METADATA", metadata)
            archive.writestr(f"{name}-{version}.dist-info/WHEEL", f"Tag: {tag}\n")
            if native:
                archive.writestr(f"{name}/binding.so", b"library")
        row = packages[name] = dict(
            wheel=wheel.name, sha256=builder["sha256"](wheel), version=version
        )
        if native:
            import hashlib

            row.update(
                service_api=10,
                summary_api=1,
                embedded_api=2,
                library=f"{name}/binding.so",
                library_sha256=hashlib.sha256(b"library").hexdigest(),
            )
    manifest = dict(format=2, packages=packages, target=builder["native_target"]())
    (tmp_path / "manifest.json").write_text(json.dumps(manifest))
    (tmp_path / "SHA256SUMS").write_text(
        "".join(f"{r['sha256']}  {r['wheel']}\n" for r in packages.values())
    )
    return tmp_path


def test_client_is_portable_but_extensions_are_specific(bundle, builder):
    verify = builder["verify"]
    verify(bundle)
    manifest = bundle / "manifest.json"
    record = json.loads(manifest.read_text())
    record["target"]["abi"] = "other"
    manifest.write_text(json.dumps(record))
    with pytest.raises(ValueError, match="target Python"):
        verify(bundle)
    verify(bundle, client_only=True)
    assert builder["selected_packages"](True) == ("takler",)


def test_legacy_and_incomplete_sets_are_not_release_candidates(bundle, builder):
    verify = builder["verify"]
    with pytest.raises(ValueError, match="manifest format"):
        verify(bundle, legacy=True)
    rogue = bundle / "takler_summary_kernel-1.whl"
    rogue.write_bytes(b"old")
    with pytest.raises(ValueError, match="takler_summary_kernel"):
        verify(bundle)
    rogue.unlink()
    next(bundle.glob("takler_core_native-*.whl")).unlink()
    with pytest.raises(ValueError, match="takler_core_native"):
        verify(bundle)
    verify(bundle, client_only=True)


@pytest.mark.parametrize(
    "field, bad",
    [
        ("version", "0.1.5"),
        ("summary_api", True),
        ("embedded_api", True),
        ("embedded_api", 1),
        ("embedded_api", 2.0),
        ("service_api", 9),
        ("library_sha256", "0" * 64),
        ("library", "../bad.so"),
    ],
)
def test_incompatible_core_record(bundle, builder, field, bad):
    path = bundle / "manifest.json"
    manifest = json.loads(path.read_text())
    manifest["packages"]["takler_core_native"][field] = bad
    path.write_text(json.dumps(manifest))
    with pytest.raises(ValueError):
        builder["verify"](bundle)


def test_reject_changed_or_ambiguous_wheel(bundle, builder):
    verify = builder["verify"]
    (bundle / "SHA256SUMS").write_text("stale")
    with pytest.raises(ValueError, match="SHA256SUMS"):
        verify(bundle)
    next(bundle.glob("takler-*.whl")).write_bytes(b"modified")
    with pytest.raises(ValueError, match="Cannot verify takler"):
        verify(bundle)
    (bundle / "takler-2.whl").write_bytes(b"other")
    with pytest.raises(ValueError, match="one matching takler"):
        verify(bundle)


def test_combined_extra_and_workspace_follow_one_version(builder):
    import tomllib

    root = Path(__file__).parents[3]

    def read(path):
        with (root / path).open("rb") as stream:
            return tomllib.load(stream)

    native = read("native/crates/takler-py/pyproject.toml")["project"]
    assert native["name"] == "takler-core-native"
    assert native["version"] == builder["CORE_VERSION"]
    assert set(read("native/Cargo.toml")["workspace"]["members"]) == {
        "crates/takler-core",
        "crates/takler-protocol",
        "crates/takler-query",
        "crates/takler-runtime",
        "crates/takler-py",
    }
    assert set(builder["PROJECTS"]) == {"takler", "takler_core_native"}
