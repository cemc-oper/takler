"""Deadline, current identity, authenticated monitor and child lifecycle checks."""

import asyncio
from dataclasses import replace
import time

import pytest

from takler.client.monitor import MonitorSession, MonitorStatus
from takler.client.results import ResultTarget, wait_for_result, _Observation
from takler.core import NodeStatus
from takler.exceptions import PermissionDeniedError, TransportError
from takler.protocol import monitor_v1 as wire
from takler.protocol.commands import ServerHaltCommand
from tests.full_snapshot_fixtures import _service
from tests.unit.client.test_monitor_session import Peer
from tests.unit.server.test_monitor_session import request


class Client:
    def __init__(self, peer):
        self.peer = peer

    def open_monitor(self, *, scope_path, **kwargs):
        return MonitorSession(
            self.peer, request(path=scope_path).selection, **kwargs
        ).open()


@pytest.fixture()
def case():
    server, flow = _service(3)
    flow.add_limit("shared", 2)
    flow.children[0].add_in_limit("shared")
    flow.begin()
    peer = Peer(server)
    target = ResultTarget(
        scope_path="/f",
        definition_generation=flow.definition_generation,
        exits=("/f/t0002",),
        required=("/f/t0000", "/f/t0001"),
    )
    try:
        yield Client(peer), flow, target
    finally:
        assert not server.query_service.monitors.readers
        assert all(
            doc.op in {"capabilities", "open", "page", "chunk", "ack", "poll", "close"}
            for doc in peer.calls
        )
        server.query_service.close()


def finish(task, reason=None):
    task.run()
    task.init("child")
    if reason is None:
        task.complete()
    else:
        task.abort(reason)


def read(case):
    client, _, _ = case
    with client.open_monitor(scope_path="/f") as reader:
        return reader.refresh(2)


def test_fresh_complete_evidence_for_every_task(case):
    client, flow, target = case
    for task in flow.children:
        finish(task)
    old = (client.peer.scheduler.query_changes.revision, flow.to_dict())
    result = wait_for_result(client, target, timeout=3)
    assert result.status == "success" and result.reason == "required_complete"
    assert (
        result.target == target
        and result.started_at
        <= result.last.sampled_at
        <= result.finished_at
        < result.deadline
    )
    assert result.last.position.tree == old[0] and result.last.as_of
    assert result.last.status == "success"
    assert {item.path: item.attempt_id for item in result.last.tasks} == {
        task.node_path: task.attempt_id for task in flow.children
    }
    assert all(
        item.reason == "reported_complete" and item.try_no == 1
        for item in result.last.tasks
    )
    assert old == (client.peer.scheduler.query_changes.revision, flow.to_dict())
    assert client.peer.count("close") == 1


def test_aborted_required_branch_without_exit_attempt(case):
    client, flow, target = case
    left, right, merge = flow.children
    finish(left)
    finish(right, "controlled shell exit=7 PRIVATE_TEXT")
    assert merge.attempt_id is None
    result = wait_for_result(client, target, timeout=2)
    assert result.status == "failed" and result.reason == "required_failed"
    failed = [item for item in result.last.tasks if item.reason == "reported_abort"]
    assert [(item.path, item.attempt_id) for item in failed] == [
        (right.node_path, right.attempt_id)
    ]
    assert "PRIVATE_TEXT" not in repr(result)
    assert not client.peer.scheduler.should_stop and merge.attempt_id is None


def test_timeout_does_not_release_a_token_and_original_attempt_can_finish(case):
    client, flow, target = case
    left, right, merge = flow.children
    left.run()
    left.init("child")
    finish(right)
    identity = left.attempt_id
    selected = replace(target, attempts={left.node_path: identity})
    progress = []
    result = wait_for_result(
        client, selected, timeout=0.2, interval=0.05, on_progress=progress.append
    )
    assert result.status == "timeout" and result.finished_at >= result.deadline
    assert 0.19 < result.deadline - result.started_at < 0.21
    assert progress and progress[-1].status == "waiting"
    assert result.last.position == progress[-1].position
    assert result.last.sampled_at < result.deadline
    assert left.attempt_id == identity and left.state.node_status == NodeStatus.active
    assert flow.limits[0].value == 1 and flow.limits[0].node_paths == {left.node_path}
    assert not client.peer.scheduler.should_stop
    left.complete()
    finish(merge)
    again = wait_for_result(client, selected, timeout=2)
    assert again.status == "success" and left.attempt_id == identity
    assert flow.limits[0].value == 0


@pytest.mark.parametrize(
    ("advance", "outcome"), [(0.999, "success"), (1.0, "timeout"), (1.001, "timeout")]
)
def test_deadline_is_exclusive_and_last_sample_survives_late_publication(
    case, advance, outcome
):
    _, flow, target = case
    before = read(case)
    for task in flow.children:
        finish(task)
    after = read(case)
    current = [10.0]
    observation = _Observation(target, 1, clock=lambda: current[0])

    def confirm(view):
        observation.update(
            MonitorStatus(
                state="current",
                stale=False,
                checked_at=current[0],
                position=view.position,
            ),
            view,
        )

    confirm(before)
    current[0] += advance
    confirm(after)
    current[0] = 12.0
    result = observation.poll()[0]
    assert result.status == outcome and result.last.sampled_at < 11
    assert result.last.position == (after if outcome == "success" else before).position


@pytest.mark.parametrize(
    "change",
    [
        "parent",
        "all",
        "active",
        "abort",
        "no_init",
        "unknown",
        "suspended",
        "halt",
        "recovery",
    ],
)
def test_incomplete_or_untrusted_evidence_cannot_succeed(case, change):
    client, flow, target = case
    server = client.peer.scheduler
    left, right, merge = flow.children
    finish(right)
    finish(merge)
    if change == "parent":
        flow.set_node_status(NodeStatus.complete)
    elif change == "all":
        server._force_path("/f", state="complete", recursive=True)
    elif change == "active":
        left.run()
        left.init("id")
        server._force_path(left.node_path, state="complete", recursive=False)
    elif change == "abort":
        finish(left, "bad")
        server._force_path(left.node_path, state="complete", recursive=False)
    elif change == "no_init":
        left.run()
        left.complete()
    elif change == "unknown":
        left.run()
        left.mark_submission_unknown("not certain")
    elif change == "suspended":
        finish(left)
        flow.suspend()
    elif change == "halt":
        finish(left)
        server.run_command_server_halt(ServerHaltCommand())
    else:
        from takler.core import HaltCause

        finish(left)
        from takler.core.bunch import ServerState

        server.bunch.server_state = ServerState.from_causes([HaltCause.recovery])
    result = wait_for_result(client, target, timeout=0.15)
    assert result.status == "timeout" and result.last.status == "waiting"
    sample = next(item for item in result.last.tasks if item.path == left.node_path)
    if change == "unknown":
        assert (
            sample.reason == "submission_unknown"
            and sample.attempt_id == left.attempt_id
        )
    if change in {"recovery", "halt", "suspended"}:
        assert (
            result.last.reason
            == {
                "recovery": "recovery_halt",
                "halt": "service_halt",
                "suspended": "suspended",
            }[change]
        )


def test_retry_uses_a_real_second_attempt_not_a_parameter(case):
    client, flow, target = case
    left = flow.children[0]
    left.add_parameter("TAKLER_TRIES", 3)
    finish(left, "aborted once")
    first = left.attempt_id
    assert wait_for_result(client, target, timeout=1).status == "failed"
    left.run()
    assert left.try_no == 2 and left.attempt_id != first
    result = wait_for_result(client, target, timeout=0.15)
    assert result.status == "timeout" and result.last.status == "retrying"
    assert (
        wait_for_result(
            client, replace(target, attempts={left.node_path: first}), timeout=1
        ).status
        == "attempt_changed"
    )


@pytest.mark.parametrize(
    ("error", "status"),
    [
        ("permission_denied", "denied"),
        ("stopped", "stopped"),
        ("disconnect", "disconnected"),
        ("session_changed", "session_changed"),
        ("scope_missing", "definition_changed"),
        ("unsupported_projection", "unavailable"),
        ("expired", "unavailable"),
    ],
)
def test_stop_on_first_unsafe_read_without_rebuilding_or_replaying_commands(
    case, error, status
):
    client, _, target = case

    async def intercept(doc):
        if doc.op == "poll":
            if error == "disconnect":
                raise TransportError("do not include this")
            if error == "permission_denied":
                raise PermissionDeniedError()
            return wire.failure(error)

    client.peer.before = intercept
    result = wait_for_result(client, target, timeout=2)
    assert result.status == status
    assert (result.last is None) == (status == "denied")
    assert client.peer.count("open") == 1 and client.peer.count("poll") == 1
    assert "do not include this" not in repr(result)


def test_unacknowledged_terminal_and_late_reply_are_ineligible(case):
    client, flow, target = case
    for task in flow.children:
        finish(task)

    async def stall(doc):
        if doc.op == "ack":
            await asyncio.sleep(10)

    client.peer.before = stall
    start = time.monotonic()
    result = wait_for_result(client, target, timeout=0.2)
    assert result.status == "timeout" and result.last is None
    assert time.monotonic() - start < 2
    assert client.peer.count("ack") == 1


def test_scope_mismatch_and_session_changes(case):
    client, _, target = case
    for values, status in [
        (dict(definition_generation="another"), "definition_changed"),
        (dict(session_id="another"), "session_changed"),
        (dict(exits=("/f/other",)), "unavailable"),
        (dict(exits=("/f",)), "unavailable"),
    ]:
        result = wait_for_result(client, replace(target, **values), timeout=1)
        assert result.status == status and result.last is None


def test_progress_error_still_releases_only_the_reader(case):
    client, _, target = case

    def bad(_):
        raise RuntimeError("caller")

    with pytest.raises(RuntimeError, match="caller"):
        wait_for_result(client, target, timeout=1, on_progress=bad)
    assert client.peer.count("close") == 1
    assert not client.peer.scheduler.should_stop


def test_invalid_request_never_opens_a_reader(case):
    client, _, target = case
    for timeout in (0, False, -1, float("nan"), float("inf"), None):
        with pytest.raises(ValueError):
            wait_for_result(client, target, timeout=timeout)
    for values in (
        dict(scope_path="/"),
        dict(exits=()),
        dict(required="/f/t"),
        dict(exits=("/f2/task",)),
        dict(required=("/f/t0002",)),
        dict(definition_generation=""),
        dict(attempts={"/f/not-in-list": "a"}),
        dict(attempts={"/f/t0000": ""}),
        dict(attempts=(("/f/t0000", "id"), ("/f/t0000", "id2"))),
    ):
        with pytest.raises(ValueError):
            replace(target, **values)
    assert not client.peer.calls


def test_unbegun_and_ancestor_guards_on_leaf_monitor():
    server, flow = _service(1)
    client = Client(Peer(server))
    task = flow.children[0]
    target = ResultTarget(
        task.node_path, flow.definition_generation, exits=[task.node_path]
    )
    try:
        assert wait_for_result(client, target, timeout=0.15).last.reason == "not_begun"
        flow.begin()
        finish(task)
        flow.suspend()
        assert (
            wait_for_result(client, target, timeout=0.15).last.reason
            == "ancestor_suspended"
        )
        flow.resume()
        assert wait_for_result(client, target, timeout=1).status == "success"
    finally:
        server.query_service.close()


def test_force_abort_is_not_a_failure_receipt(case):
    client, flow, target = case
    left = flow.children[0]
    left.run()
    client.peer.scheduler._force_path(left.node_path, state="aborted", recursive=False)
    result = wait_for_result(client, target, timeout=0.15)
    assert result.status == "timeout"
    assert result.last.tasks[0].reason == "unverified_failure"


def test_ignore_stale_and_partial_publications(case):
    _, flow, target = case
    for task in flow.children:
        finish(task)
    view = read(case)
    observation = _Observation(target, 1)
    status = MonitorStatus(
        state="current",
        stale=False,
        position=view.position,
        checked_at=time.monotonic(),
    )
    observation.update(replace(status, stale=True), view)
    observation.update(replace(status, state="confirming"), view)
    assert observation.poll()[:2] == (None, None)
    observation.update(status, replace(view, field_groups=("summary",)))
    assert observation.poll()[0].reason == "incomplete_scope"
    observation.update(status, view)
    assert observation.poll()[0].status == "unavailable"
    other = _Observation(target, 1)
    other.update(replace(status, position=None), view)
    assert other.poll()[0].reason == "invalid_view"
