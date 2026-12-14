"""A fixed-clock forecast with a cross-flow trigger and one shared worker."""

from datetime import datetime, timedelta

import pytest

from takler.core import Bunch, NodeStatus, RepeatDate, Task
from takler.exceptions import AttemptMismatchError
from takler.protocol.commands import CompleteCommand
from takler.serialization import build_definition, export_definition
from takler.server.scheduler import Scheduler


def forecast_document():
    root = Bunch()
    ingest = root.add_flow("ingest")
    ingest.add_limit("worker", 1)
    source = ingest.add_task("source")
    source.add_event("ready")
    source.add_meter("rows", 0, 2)
    source.add_in_limit("worker")
    forecast = root.add_flow("forecast")
    check = forecast.add_task("check")
    check.add_trigger("/ingest/source:ready == set and /ingest/source:rows >= 2")
    daily = forecast.add_task("daily")
    daily.add_trigger("./check == complete")
    daily.add_in_limit("worker", "/ingest")
    daily.add_repeat(RepeatDate("DAY", 20261214, 20261215))
    archive = forecast.add_task("archive")
    archive.add_trigger("./daily == complete")
    archive.add_in_limit("worker", "/ingest")
    return export_definition(root).model_dump_json()


@pytest.mark.parametrize("backend", ["default", "python"])
def test_two_flow_forecast(monkeypatch, backend):
    monkeypatch.delenv("TAKLER_CORE_BACKEND", raising=False)
    if backend == "python":
        monkeypatch.setenv("TAKLER_CORE_BACKEND", backend)
    base = datetime(2026, 12, 14, 6)
    root = build_definition(forecast_document())
    for flow in root.flows.values():
        flow.begin()
        flow.calendar.begin(base)
        flow.calendar.initial_real_time = flow.calendar.last_real_time = base

    scheduler = Scheduler(root)
    assert scheduler.core_backend.name == ("rust" if backend == "default" else backend)
    source = root.find_node("/ingest/source")
    pool = root.find_flow("ingest").find_limit("worker")
    check, daily, archive = root.find_flow("forecast").children
    starts = []
    attempts = set()

    def observe(job):
        assert job.attempt_id and job.attempt_id not in attempts
        assert job.definition_generation == job.get_flow().definition_generation
        attempts.add(job.attempt_id)
        starts.append((job.node_path, job.repeat.value() if job is daily else None))
        return True

    monkeypatch.setattr(Task, "do_run", observe)

    def scan(minute, holder):
        now = base + timedelta(minutes=minute)
        for name, flow in root.flows.items():
            scheduler._process_flow(name, flow, now)
            assert flow.calendar.flow_time == now
        expected = {holder.node_path} if holder else set()
        assert pool.node_paths == expected and pool.value == len(expected)

    def finish(job):
        assert job.state.node_status is NodeStatus.submitted
        scheduler.run_command_complete(
            CompleteCommand(node_path=job.node_path, attempt_id=job.attempt_id)
        )

    scan(0, source)
    source.init("ingest-job")
    source.set_event("ready", True)
    source.set_meter("rows", 1)
    scan(1, source)
    assert not check.try_no
    source.set_meter("rows", 2)
    scan(2, source)
    finish(check)
    scan(3, source)
    assert not daily.try_no
    source.complete()
    previous_attempt = None
    for minute, day in ((4, 20261214), (5, 20261215)):
        scan(minute, daily)
        assert not archive.try_no and daily.repeat.value() == day
        if previous_attempt:
            with pytest.raises(AttemptMismatchError):
                scheduler.run_command_complete(
                    CompleteCommand(
                        node_path=daily.node_path, attempt_id=previous_attempt
                    )
                )
            assert pool.node_paths == {daily.node_path} and pool.value == 1
        previous_attempt = daily.attempt_id
        finish(daily)
        assert not pool.value and not pool.node_paths
    scan(6, archive)
    finish(archive)
    scan(7, None)
    assert root.get_node_status() is NodeStatus.complete
    assert starts == [
        ("/ingest/source", None),
        ("/forecast/check", None),
        ("/forecast/daily", 20261214),
        ("/forecast/daily", 20261215),
        ("/forecast/archive", None),
    ]
