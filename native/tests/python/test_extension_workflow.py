"""Public Python extension hooks in the same scheduling pass."""

from datetime import datetime

import pytest

from takler.core import Bunch, Flow, NodeStatus, Task, task
from takler.exceptions import FlowStateError
from takler.protocol.commands import ReplaceCommand
from takler.serialization import export_definition
from takler.server.scheduler import Scheduler


@pytest.mark.parametrize("backend", ["default", "python"])
def test_custom_then_inline_and_replacement(monkeypatch, backend):
    monkeypatch.delenv("TAKLER_CORE_BACKEND", raising=False)
    if backend == "python":
        monkeypatch.setenv("TAKLER_CORE_BACKEND", backend)
    calls = []

    class Producer(Task):
        def before_run(self):
            super().before_run()
            assert self is producer and self.attempt_id and self.try_no == 1
            calls.append("before")

        def do_run(self):
            calls.append("submit")
            return True

        def after_run(self):
            super().after_run()
            self.init("local")
            assert pool.node_paths == {self.node_path}
            with pytest.raises(FlowStateError, match="capacity"):
                consumer.run()
            assert not consumer.try_no and not consumer.attempt_id
            calls.append("report")
            self.complete()

    @task("consumer")
    def consume(self):
        assert self is consumer and self.state.node_status is NodeStatus.active
        assert producer.state.node_status is NodeStatus.complete
        assert pool.node_paths == {self.node_path}
        calls.append("consume")

    root = Bunch()
    flow = root.add_flow("custom")
    pool = flow.add_limit("one", 1)
    producer = flow.add_task(Producer("producer"))
    consumer = flow.add_task(consume())
    consumer.add_trigger("./producer == complete")
    for job in (producer, consumer):
        job.add_in_limit("one")

    service = Scheduler(root)
    flow.begin()
    for _ in range(2):
        service._process_flow("custom", flow, datetime.now())
    assert calls == ["before", "submit", "report", "consume"]
    assert pool.value == 0 and not pool.node_paths
    assert producer.try_no == consumer.try_no == 1
    assert producer.attempt_id and consumer.attempt_id
    assert producer.attempt_id != consumer.attempt_id
    assert flow.state.node_status is NodeStatus.complete

    flow.suspend()
    replacement = Flow("custom")
    replacement.add_task("consumer")
    command = ReplaceCommand(
        target_path="/custom",
        flow_bytes=export_definition(replacement).model_dump_json().encode(),
    )
    assert service.run_command_replace(command).flag == 0
    current = root.find_node("/custom/consumer")
    assert current is not consumer
    consumer.suspend()
    assert not current.state.suspended and not current.try_no
    assert not current.attempt_id
