"""Counts are deterministic. Timings are reported separately by the benchmark."""

import pytest
import takler_core_native as native

from native.benches.binding import trial
from native.benches.schedule import fixture
from takler._native.tree import LiveTree
from takler.core import Bunch, NodeStatus


def test_idle_scan_uses_batches_and_only_one_callback_crosses():
    data = fixture(1000).encode()
    result = trial(data, "rust", 256)
    assert result["registration"][0] == 1
    idle, released = result["scans"]
    assert idle["methods"] == {"walk": 1, "visit": 4, "commit": 4}
    assert released["callbacks"] == 1
    assert released["methods"]["visit"] == 5
    assert released["counts"][0] < 60
    assert [s["callbacks"] for s in trial(data, "python", 256)["scans"]] == [0, 1]


def test_failed_selection_override_and_foreign_walk_are_reusable(monkeypatch):
    b = Bunch()
    f = b.add_flow("f")
    t = f.add_task("t")
    tree = LiveTree(b, native)
    f.begin()
    with monkeypatch.context() as patch:
        patch.setattr(t, "run", lambda: 1 / 0)
        with pytest.raises(ZeroDivisionError):
            list(tree.steps(f, 1))
    assert not tree.core.pending() and not t.try_no
    with pytest.raises(RuntimeError, match="empty budget"):
        list(tree.steps(f, 0))
    old = tree.core.walk(0)
    b.add_flow("g")
    with pytest.raises(RuntimeError, match="foreign cursor"):
        tree.core.visit(old, 1)
    list(tree.steps(f, 1))
    assert t.try_no == 1 and t.state.node_status is NodeStatus.submitted


def test_malformed_layout_never_discloses_private_values():
    with pytest.raises(ValueError) as exc:
        native.LiveCore(b'{"private":"not-for-the-log"}')
    assert "not-for-the-log" not in str(exc.value)
