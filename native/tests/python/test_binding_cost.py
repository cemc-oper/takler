"""Counts are deterministic. Timings are reported separately by the benchmark."""

import json

import pytest
import takler_core_native as native

from native.benches import binding, schedule
from native.benches.binding import trial
from native.benches.schedule import fixture
from takler._native.tree import LiveTree
from takler.core import Bunch, NodeStatus


def test_idle_scan_uses_batches_and_only_one_callback_crosses():
    data = fixture(1000).encode()
    result = trial(data, 256)
    assert result["registration"][0] == 1
    idle, released = result["scans"]
    assert idle["methods"] == {"walk": 1, "visit": 4, "commit_schedule": 4}
    assert released["callbacks"] == 1
    assert released["methods"]["visit"] == 5
    assert released["counts"][0] < 60
    assert [s["callbacks"] for s in result["scans"]] == [0, 1]


def test_timed_scan_counts_one_prepare_per_launch(capsys):
    # A single trial never forks the test process.
    schedule.trial(fixture(10).encode(), [], profile=[10], local=True)
    result = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert result["profile"] and result["local"] and result["released"] == 10
    assert result["methods"]["walk"] == 1
    assert result["methods"]["prepare"] == result["methods"]["authorize"] == 10
    assert result["methods"].keys() == result["ffi_ns"].keys()
    assert all(count > 0 for count in result["traffic"])


def test_profiling_propagates_and_counts_core_errors(monkeypatch):
    class FailingCore:
        def visit(self):
            raise ValueError("expired")

    times = iter([100, 135])
    monkeypatch.setattr(binding, "perf_counter_ns", lambda: next(times))
    probe = binding.Probe(FailingCore(), timing=True)
    with pytest.raises(ValueError, match="expired"):
        probe.visit()
    assert probe.calls == {"visit": 1} and probe.durations == {"visit": 35}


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


@pytest.mark.parametrize(
    "pure", [True, False], ids=["python-receiver", "native-receiver"]
)
def test_live_costs_track_the_first_pin_and_each_client_page(tmp_path, pure):
    from native.benches.live import query

    result = query(tmp_path, pure)
    assert result["server"] == "rust"
    assert result["source"] == ("python" if pure else "combined")
    assert result["pin_calls"] == result["capture_calls"] == 1
    assert result["decode_calls"] == result["rpc_calls"] == result["page_lookup_calls"]
    assert result["native"] == (0 if pure else result["rpc_calls"])
    assert result["fallback"] == 0
    assert result["checkpoint_pin_calls"] == result["publish_calls"] == 1


def test_scenario_launch_checks_the_installed_core_and_summary(monkeypatch):
    import takler
    from native.benches.candidate import installed_modules

    assert installed_modules() == (takler, native.takler_core_native)
    monkeypatch.setattr(native, "SUMMARY_API", -1)
    with pytest.raises(RuntimeError, match="combined receiver"):
        installed_modules()


def test_prepared_fields_are_visible_without_rewriting_identity(monkeypatch):
    root = Bunch()
    flow = root.add_flow("f")
    job = flow.add_task("work")
    tree = LiveTree(root, native)
    flow.begin()
    tree.core = probe = binding.Probe(tree.core)
    generated = job.generated_parameters
    seen = []

    def before():
        assert generated.task.value == "work"
        assert generated.takler_name.value == "/f/work"
        assert generated.takler_try_no.value == job.try_no
        assert generated.takler_attempt_id.value == job.attempt_id
        assert generated.takler_rid.value is None
        if not job.job_password or generated.takler_pass.value != job.job_password:
            pytest.fail("prepared credential is missing")
        seen.append(job.try_no)

    monkeypatch.setattr(job, "before_run", before)
    assert job.run()
    assert seen == [1]
    assert probe.calls["prepare"] == probe.calls["authorize"] == 1
    assert probe.calls["ready"] == 0
    assert probe.calls["write"] == 1  # submitted_at
    job.complete()
    original = job.update_generated_parameters

    def override():
        seen.append("custom")
        original()

    monkeypatch.setattr(job, "update_generated_parameters", override)
    assert job.run()
    assert seen == [1, "custom", 2]
