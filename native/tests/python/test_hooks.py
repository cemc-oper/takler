"""Run trusted Python hooks between bounded engine calls without holding Rust borrows."""

import pytest

from native.tests.python.test_binding import Host
from native.tests.python.test_node_api import Marker, document, registered
from takler.core import Bunch, ServerStatus
from takler.exceptions import FlowStateError
from takler.serialization.builder import build_definition


class Hook(Marker):
    def before_run(self):
        super().before_run()
        assert self.attempt_id and self.job_password
        self.events_seen.append("before")
        if self.tag == "halt":
            self.get_bunch().server_state.status = ServerStatus.halted
            self.host("halt", value=True)
        elif self.tag == "capacity":
            self.get_flow().find_limit("work").limit = 0
            self.host("capacity", path="/f", name="work", value=0)
        # At the return boundary, immediately before any body may run.
        if self.tag in ("halt", "capacity"):
            with pytest.raises(RuntimeError, match="start blocked"):
                self.host("authorize", ticket=self.ticket)
        else:
            self.host("authorize", ticket=self.ticket)

    def do_run(self):
        self.events_seen.append("body")
        if self.tag == "reject":
            self.abort("rejected")
            return False
        return True

    def after_run(self):
        self.events_seen.append("after")
        super().after_run()
        self.host("settle", ticket=self.ticket, outcome="submitted")
        self.init("inline")

        def report(op, **extra):
            self.host(
                "report",
                path=self.node_path,
                attempt=self.ticket["attempt"],
                report=dict(op=op, **extra),
            )

        report("init", task_id="inline")
        assert self.host("inspect", path=self.node_path)["status"] == "active"
        self.complete()
        report("complete")


def setup_hook(tag):
    registry = registered(Hook)
    bunch = Bunch()
    flow = bunch.add_flow("f")
    flow.add_limit("work", 1)
    hook = flow.add_task(Hook("a", tag))
    hook.add_in_limit("work")
    flow.add_task("b").add_trigger("./a == complete")
    data = document(bunch, registry)
    root = build_definition(data, registry=registry)
    # Select the registered host executor explicitly. Only its scheduling
    # attributes are schema-compatible with the built-in task.
    spec = data["root"]["flows"][0]["children"][0]
    assert spec["type_id"] == "example.marker"
    spec.pop("type_data")
    spec["type_id"] = "takler.task"
    host = Host(data)
    host("begin")
    root.find_flow("f").begin()
    task = root.find_node("/f/a")
    task.events_seen = []
    task.host = host
    actions = host.tickets()
    task.ticket = next(actions)
    assert task.ticket["path"] == task.node_path
    return task, host, actions


@pytest.mark.parametrize("tag", ["capacity", "halt"])
def test_unused_identity_is_restored(tag):
    task, host, actions = setup_hook(tag)
    before = (task.try_no, task.attempt_id, task.job_password)
    with pytest.raises(FlowStateError):
        task.run()
    assert task.events_seen == ["before"]
    assert before == (task.try_no, task.attempt_id, task.job_password)
    assert host("inspect", path=task.node_path)["execution"]["attempt"] is None
    assert host("usage", path="/f", name="work") == [0, []]
    assert list(actions) == []


def test_rejected_submission():
    task, host, actions = setup_hook("reject")
    assert task.run() is False
    host(
        "settle", ticket=task.ticket, outcome="not_started", detail=task.aborted_reason
    )
    assert task.events_seen == ["before", "body"]
    assert (
        host("inspect", path=task.node_path)["status"]
        == task.state.node_status.name
        == "aborted"
    )
    assert list(actions) == []


def test_inline_callback_releases_next_task_in_same_round():
    task, host, actions = setup_hook("inline")
    assert task.run() is True
    assert task.events_seen == ["before", "body", "after"]
    assert (
        host("inspect", path=task.node_path)["status"]
        == task.state.node_status.name
        == "complete"
    )
    following = next(actions)
    assert following["path"] == "/f/b"
    host("cancel", ticket=following)
    assert list(actions) == []
