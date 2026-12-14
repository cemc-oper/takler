"""The temporary reference scheduler is an explicit construction-time choice."""

from datetime import datetime
import sys

import pytest

from takler.core import Flow
from takler.serialization import build_definition, export_definition
from takler.server import TaklerServer
from takler.server.scheduler import Scheduler


def test_isolated_selection_replay(monkeypatch, tmp_path):
    flow = Flow("comparison")
    flow.add_task("job")
    document = export_definition(flow).model_dump_json()
    now = datetime(2026, 12, 14, 8)

    def replay(name, patch):
        directory = tmp_path / name
        directory.mkdir()
        patch.chdir(directory)
        patch.delenv("TAKLER_CORE_BACKEND", raising=False)
        if name == "python":
            patch.setenv("TAKLER_CORE_BACKEND", "python")
            patch.setitem(sys.modules, "takler_core_native", None)
        server = TaklerServer(checkpoint_file=directory / "server.check")
        scheduler = server.scheduler
        assert scheduler.core_backend.name == name
        current = server.bunch.add_flow(build_definition(document))
        current.begin()
        job = current.children[0]
        trace = []
        for _ in range(2):
            scheduler._process_flow(current.name, current, now)
            trace.append((job.state.node_status.name, job.try_no))
        job.complete()
        trace.append((job.state.node_status.name, job.try_no))
        return server, trace

    with monkeypatch.context() as patch:
        control, expected = replay("python", patch)
    monkeypatch.delenv("TAKLER_CORE_BACKEND", raising=False)
    with pytest.raises(RuntimeError, match="cannot change backend"):
        Scheduler(control.bunch)
    candidate, actual = replay("rust", monkeypatch)
    assert actual == expected == [("submitted", 1), ("submitted", 1), ("complete", 1)]
    assert control.scheduler.core_backend.name == "python"
    assert candidate.scheduler.core_backend.name == "rust"


@pytest.mark.parametrize("invalid", ["", "RUST", "auto", " python "])
def test_no_implicit_normalization(monkeypatch, invalid):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", invalid)
    with pytest.raises(ValueError, match="TAKLER_CORE_BACKEND"):
        TaklerServer()
