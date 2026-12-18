"""Keep the old summary, live-detail and export contracts independent."""

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from takler.core import Flow, NodeStatus
from takler.protocol.query_v1 import (
    CancelFullSnapshotRequest,
    FullSnapshotRequest,
    WireError,
    decode_query_document,
)
from takler.server import wait_server_until_complete
from takler.server.query_changes import QueryChanges
from takler.tasks.shell import ShellScriptTask, check_job_creation
from tests.unit.server.test_query_changes import _scheduler
from tests.unit.server.test_query_lease import _detail, _page, _since


def test_no_monitor_flag_on_strict_v1_capabilities():
    fixture = Path(__file__).parents[2] / "protocol/fixtures/legacy_capabilities.json"
    raw = fixture.read_bytes()
    assert _scheduler()[0].query_service.capabilities().model_dump() == json.loads(raw)
    assert decode_query_document(raw).full_snapshot_v1
    with pytest.raises(WireError):
        decode_query_document(json.dumps({**json.loads(raw), "monitor_v1": True}))


def test_runtime_changes_advance_summary_watermark_without_operations():
    async def check():
        scheduler, flow, task = _scheduler()
        service = scheduler.query_service
        page = await service.page(_page("/f"))
        export = await service.full_snapshots.page(
            FullSnapshotRequest(kind="full_snapshot_request", schema_version=1)
        )
        request = _since(page, "/f")
        detail = _detail(page, flow)
        assert (
            await service.detail(
                detail.model_copy(update={"query_id": export.full_snapshot_id})
            )
        ).code == "snapshot_expired"
        for update in (
            lambda: task.set_event("e", True),
            lambda: task.set_meter("m", 80),
        ):
            update()
            delta = await service.since(request)
            assert delta.complete and delta.operations == []
            assert delta.target_revision == request.since_revision + 1
            request = request.model_copy(
                update={"since_revision": delta.target_revision}
            )
        assert export.state_version == page.base_revision
        cancelled = await service.full_snapshots.cancel(
            CancelFullSnapshotRequest(
                kind="cancel_full_snapshot_request",
                schema_version=1,
                session_id=export.session_id,
                full_snapshot_id=export.full_snapshot_id,
            )
        )
        assert cancelled.cancelled
        current = await service.detail(detail)
        assert current.sample_mode == "live"
        assert current.groups.runtime.events == [{"name": "e", "value": True}]
        assert current.groups.runtime.meters[0]["value"] == 80

    asyncio.run(check())


def test_legacy_history_edges():
    journal = QueryChanges()
    for _ in range(1024):
        journal.mark("/f/t", "runtime")
    assert len(journal.since(1)) == 1024
    journal.mark("/f/t", "runtime")
    assert journal.since(1) is None and len(journal.since(2)) == 1024
    for count in (2048, 2049):
        start = journal.revision
        journal.begin()
        for number in range(count):
            journal.mark(f"/f/t{number}", "summary")
        journal.end()
        changes = journal.since(start)[0].changes
        if count == 2048:
            assert len(changes) == count and not any(c.invalidate for c in changes)
        else:
            assert (
                len(changes) == 1 and changes[0].invalidate and changes[0].path == "/"
            )


def test_check_job_creation_writes_even_with_an_undefined_value(tmp_path):
    template = tmp_path / "job.takler"
    template.write_text("echo {{ ABSENT }}end\n")
    flow = Flow("f")
    flow.add_parameter("TAKLER_HOME", str(tmp_path))
    flow.add_task(ShellScriptTask("t", script_path=str(template)))
    check_job_creation(flow)
    assert (tmp_path / "f/t.job0").read_text().strip() == "echo end"


def test_legacy_wait_ignores_abort():
    read = Mock(
        side_effect=[NodeStatus.aborted, NodeStatus.queued, NodeStatus.complete]
    )
    server = SimpleNamespace(bunch=SimpleNamespace(get_node_status=read))
    asyncio.run(wait_server_until_complete(server, check_interval=0))
    assert read.call_count == 3
