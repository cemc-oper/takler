"""Trusted S6 media and installed packages must match byte for byte."""

import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
from zipfile import ZipFile

import pytest


@pytest.fixture
def release(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "scripts"))
    import check_offline_release

    return check_offline_release


@pytest.mark.parametrize(
    "change", ["new", "absent", "changed", "rewritten", "alias", "dirlink"]
)
def test_only_the_pinned_tree_is_accepted(release, tmp_path, change):
    wheels = tmp_path / "3.14"
    wheels.mkdir()
    item = wheels / "one.whl"
    item.write_bytes(b"expected")
    index = tmp_path / "SHA256SUMS"
    index.write_bytes(f"{release.digest(item)}  3.14/one.whl\n".encode())
    pins = dict(index_sha256=release.digest(index), files=1)
    release.verify_media(tmp_path, pins)
    if change == "new":
        (wheels / "old.whl").touch()
    elif change == "absent":
        item.unlink()
    elif change in ("changed", "rewritten"):
        item.write_bytes(b"different")
        if change == "rewritten":
            index.write_bytes(f"{release.digest(item)}  3.14/one.whl\n".encode())
    elif change == "alias":
        (wheels / "alias").symlink_to(item)
    else:
        (tmp_path / "alias").symlink_to(wheels)
    with pytest.raises(ValueError):
        release.verify_media(tmp_path, pins)


@pytest.mark.parametrize("change", ["extra", "missing", "modified", "link", "wheel"])
def test_installed_files_must_match_the_archive(tmp_path, release, change):
    package = tmp_path / "site/takler"
    package.mkdir(parents=True)
    origin = package / "__init__.py"
    origin.write_bytes(b"import sys")
    module = package / "client.py"
    module.write_bytes(b"import os")
    wheel = tmp_path / "takler.whl"
    with ZipFile(wheel, "w") as z:
        z.write(origin, "takler/__init__.py")
        z.write(module, "takler/client.py")
    record = dict(wheel=wheel.name, sha256=release.digest(wheel))
    cache = package / "__pycache__"
    cache.mkdir()
    (cache / "client.cpython-314.pyc").touch()
    assert release.verify_payload(tmp_path, record, "takler", origin) == 2
    if change == "extra":
        (package / "stale.py").touch()
    elif change == "missing":
        module.unlink()
    elif change == "modified":
        module.write_bytes(b"import sys")
    elif change == "link":
        target = module.rename(tmp_path / "copy")
        module.symlink_to(target)
    else:
        wheel.write_bytes(b"replaced")
    with pytest.raises(ValueError):
        release.verify_payload(tmp_path, record, "takler", origin)


@pytest.mark.parametrize(
    "error", ["abi", "pin", "shadow", "legacy", "duplicate", "not-isolated"]
)
def test_bad_installation_fails_before_import(tmp_path, release, monkeypatch, error):
    prefix = tmp_path / "env"
    root = tmp_path / "linux-x86_64/3.14"
    root.mkdir(parents=True)
    origin = "site/takler/__init__.py"
    package = prefix / origin
    package.parent.mkdir(parents=True)
    package.write_bytes(b"")
    archive = root / "takler.whl"
    with ZipFile(archive, "w") as z:
        z.write(package, "takler/__init__.py")
    record = dict(
        origin=origin, version="1", wheel=archive.name, sha256=release.digest(archive)
    )
    abi = release.sysconfig.get_config_var("SOABI")
    manifest = dict(
        target=dict(abi="wrong" if error == "abi" else abi), packages={"takler": record}
    )
    raw = json.dumps(manifest).encode()
    (root / "manifest.json").write_bytes(raw)
    checksum = hashlib.sha256(raw).hexdigest()
    pins = dict(
        platform="linux-x86_64",
        targets={"3.14": {"S6": "0" * 64 if error == "pin" else checksum}},
    )
    monkeypatch.setattr(
        release,
        "sys",
        SimpleNamespace(
            flags=SimpleNamespace(isolated=error != "not-isolated"),
            version_info=SimpleNamespace(major=3, minor=14),
            prefix=str(prefix),
        ),
    )

    def find_spec(name):
        if name == "takler":
            return SimpleNamespace(
                origin=str(tmp_path if error == "shadow" else package)
            )
        return None

    def distributions(name):
        if name == "takler":
            return [SimpleNamespace(version="1")] * (2 if error == "duplicate" else 1)
        if name == "takler_summary_kernel" and error == "legacy":
            return [SimpleNamespace(version="0.1.0")]
        return []

    monkeypatch.setattr(
        release, "metadata", SimpleNamespace(distributions=distributions)
    )
    monkeypatch.setattr(release, "util", SimpleNamespace(find_spec=find_spec))
    monkeypatch.setattr(
        release,
        "import_module",
        lambda name: pytest.fail("imported before verification"),
    )
    with pytest.raises(ValueError):
        release.verify_install(tmp_path, "client", pins)
