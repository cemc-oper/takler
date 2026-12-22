"""The portable build, source distribution and all ABI pairs are one release."""

import hashlib
from io import BytesIO
import json
from pathlib import Path
import tarfile

import pytest

SHA = "a" * 40


@pytest.fixture
def release(tmp_path, monkeypatch):
    root = Path(__file__).resolve().parents[3]
    monkeypatch.syspath_prepend(str(root / "scripts"))
    import release_bundle as release

    monkeypatch.chdir(tmp_path)
    (tmp_path / "native").mkdir()
    locks = {}
    for name in ("uv.lock", "native/Cargo.lock"):
        (tmp_path / name).write_text(name)
        locks[name] = release.sha256(tmp_path / name)
    main = tmp_path / "main"
    main.mkdir()
    (main / "takler-1-py3-none-any.whl").write_bytes(b"main")
    with tarfile.open(main / "takler-1.tar.gz", "w:gz") as archive:
        info = tarfile.TarInfo("takler-1/PKG-INFO")
        data = b"Name: takler\nVersion: 1\n"
        info.size = len(data)
        archive.addfile(info, BytesIO(data))
    for minor in release.MINORS:
        target = release.target_for(minor)
        directory = tmp_path / minor
        directory.mkdir()
        manifest = dict(
            commit=SHA,
            target=target,
            python=minor + ".1",
            locks=locks,
            packages={
                "takler": dict(version="1", sha256=hashlib.sha256(b"main").hexdigest()),
                release.CORE: dict(
                    wheel="native-linux_x86_64.whl",
                    library=f"lib.{target['abi']}.so",
                ),
            },
        )
        (directory / "manifest.json").write_text(json.dumps(manifest))

    # The individual wheel checks run in test_build_wheels.py.
    def checked(directory, *, expected_target):
        manifest = json.loads((directory / "manifest.json").read_text())
        assert expected_target == manifest["target"]
        return manifest

    monkeypatch.setattr(release, "verify", checked)
    return release


def test_complete_release_and_tag_proof(tmp_path, release):
    data = release.collect(tmp_path, SHA)
    assert tuple(data["targets"]) == release.MINORS
    assert len(data["main"]) == 2
    proof = tmp_path / "main/release-manifest.json"
    with pytest.raises(FileNotFoundError):
        release.collect(tmp_path, SHA, tagged=True)
    proof.write_text(json.dumps({"commit": SHA, "artifacts": data["main"]}))
    assert len(release.collect(tmp_path, SHA, tagged=True)["main"]) == 3
    proof.write_text(json.dumps({"commit": SHA, "artifacts": {}}))
    with pytest.raises(ValueError, match="Tagged"):
        release.collect(tmp_path, SHA, tagged=True)


@pytest.mark.parametrize(
    "field", ["source", "missing", "abi", "commit", "python", "main", "lock", "extra"]
)
def test_incomplete_or_mixed_release(tmp_path, release, field):
    path = tmp_path / "3.13/manifest.json"
    manifest = json.loads(path.read_text())
    if field == "source":
        (tmp_path / "main/takler-1.tar.gz").unlink()
    elif field == "missing":
        path.unlink()
    elif field == "abi":
        manifest["packages"][release.CORE]["library"] = "lib.other.so"
    elif field == "commit":
        manifest["commit"] = "b" * 40
    elif field == "python":
        manifest["python"] = "3.12.2"
    elif field == "main":
        manifest["packages"]["takler"]["sha256"] = "abc"
    elif field == "lock":
        (tmp_path / "uv.lock").write_bytes(b"changed")
    elif field == "extra":
        (tmp_path / "main/unlisted.whl").touch()
    if field != "missing":
        path.write_text(json.dumps(manifest))
    with pytest.raises((ValueError, FileNotFoundError)):
        release.collect(tmp_path, SHA)
