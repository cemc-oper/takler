"""Only the live Rust scheduler can own the Python service."""

from datetime import datetime

import pytest

from takler.core import Flow
from takler.serialization import build_definition, export_definition
from takler.server import TaklerServer


def test_default_replays_the_archived_submission_trace(monkeypatch, tmp_path):
    monkeypatch.delenv("TAKLER_CORE_BACKEND", raising=False)
    flow = Flow("comparison")
    flow.add_task("job")
    document = export_definition(flow).model_dump_json()
    now = datetime(2026, 12, 14, 8)
    server = TaklerServer(checkpoint_file=tmp_path / "server.check")
    scheduler = server.scheduler
    current = server.bunch.add_flow(build_definition(document))
    current.begin()
    job = current.children[0]
    trace = []
    for _ in range(2):
        scheduler._process_flow(current.name, current, now)
        trace.append((job.state.node_status.name, job.try_no))
    job.complete()
    trace.append((job.state.node_status.name, job.try_no))
    assert trace == [("submitted", 1), ("submitted", 1), ("complete", 1)]
    assert scheduler.core_backend.name == "rust"


def test_removed_scheduler_rejected_before_creating_files(monkeypatch, tmp_path):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "python")
    with pytest.raises(
        ValueError, match="no longer supported.*Unset TAKLER_CORE_BACKEND"
    ):
        TaklerServer(checkpoint_file=tmp_path / "state.check")
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("invalid", ["", "RUST", "auto", " python "])
def test_no_implicit_normalization(monkeypatch, invalid):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", invalid)
    with pytest.raises(ValueError, match="TAKLER_CORE_BACKEND"):
        TaklerServer()
