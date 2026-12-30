"""An independently saved journal position can detect a coherent old directory."""

import json
import shutil

import pytest

import takler as tk


def files(directory):
    return {p.name: p.read_bytes() for p in directory.iterdir()}


def test_empty_or_unmarked_directory_cannot_replace_the_expected_journal(tmp_path):
    source, target = tmp_path / "source", tmp_path / "target"
    for root in (source, target):
        root.mkdir(mode=0o700)
    with tk.Server(journal=source) as owner:
        expected = owner.status()["journal"]
    original = files(source)
    for with_copies in (False, True):
        if with_copies:
            for name in ("primary", "backup"):
                shutil.copy2(source / name, target / name)
        before = files(target)
        with pytest.raises(RuntimeError, match="missing recovery journal file"):
            tk.Server(journal=target, recover=True, expected_journal=expected)
        assert files(target) == before
        assert files(source) == original


def test_refuse_another_owner_or_an_older_position_before_repair(tmp_path):
    directory = tmp_path / "owner"
    other = tmp_path / "other"
    for root in [directory, other]:
        root.mkdir(mode=0o700)
    with tk.Server(journal=other) as second:
        unrelated = second.status()["journal"]
    # Each stale directory contains a perfectly consistent marker and pair.
    # Copy only at a quiescent cut for this isolated test.
    with tk.Server(journal=directory) as first:
        first.halt()
        before = first.status()["journal"]
        old = tmp_path / "old"
        shutil.copytree(directory, old)
        flow = tk.Flow("delivery")
        flow.noop("send")
        handle = first.load(flow)
        latest = first.status()["journal"]
        assert latest["position"] > before["position"]
        assert latest["generation"] == before["generation"] == 0
        same_position = tmp_path / "before_rotation"
        shutil.copytree(directory, same_position)
        first.checkpoint()
        rotated = first.status()["journal"]
        assert rotated["position"] == latest["position"] and rotated["generation"] == 1
        assert rotated["instance"] == before["instance"]
        with pytest.raises(RuntimeError, match="in use"):
            tk.Server(journal=directory, recover=True, expected_journal=rotated)
    for root, expected in [
        (old, latest),
        (same_position, rotated),
        (directory, unrelated),
    ]:
        snapshot = files(root)
        with pytest.raises(RuntimeError, match="unexpected recovery journal"):
            tk.Server(journal=root, recover=True, expected_journal=expected)
        assert files(root) == snapshot
    (directory / "primary.1").write_bytes(b"interrupted")
    before_wrong = files(directory)
    with pytest.raises(RuntimeError, match="unexpected recovery journal"):
        tk.Server(journal=directory, recover=True, expected_journal=unrelated)
    assert files(directory) == before_wrong
    with tk.Server(journal=directory, recover=True, expected_journal=latest) as same:
        current = same.status()["journal"]
        assert current["repaired"] == "primary"
        assert current["position"] > rotated["position"]
        assert current["instance"] == latest["instance"]
        assert same.status()["flows"][0]["handle"] == handle.document()
        assert same.status()["recovering"] and not same.status()["running"]


@pytest.mark.parametrize("field", ["instance", "generation", "through", "image_bytes"])
def test_reject_marker_not_bound_to_the_saved_image(tmp_path, field):
    root = tmp_path / "owner"
    root.mkdir(mode=0o700)
    with tk.Server(journal=root) as owner:
        owner.halt()
        owner.checkpoint()
    path = root / "head"
    head = json.loads(path.read_bytes())
    if field == "instance":
        head[field] = "b" * 64
    else:
        head[field] += 1
    if field == "generation":
        for side in ["primary", "backup"]:
            (root / f"{side}.1").rename(root / f"{side}.2")
    path.write_text(json.dumps(head, separators=(",", ":")))
    snapshot = files(root)
    with pytest.raises(RuntimeError):
        tk.Server(journal=root, recover=True)
    assert files(root) == snapshot


def test_invalid_journal_expectation_never_initializes_a_directory(tmp_path):
    directory = tmp_path / "blank"
    directory.mkdir(mode=0o700)
    with pytest.raises(ValueError):
        tk.Server(journal=directory, expected_journal={})
    with pytest.raises(TypeError):
        tk.Server(journal=directory, expected_journal=True, recover=True)
    for bad in [{}, {"instance": "a" * 64, "generation": True, "position": 0}]:
        with pytest.raises(ValueError):
            tk.Server(journal=directory, expected_journal=bad, recover=True)
    assert not files(directory)
