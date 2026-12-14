"""Complete, in-process flow batches register and publish once."""

import asyncio

import pytest

from takler.core import Bunch, Flow, NodeStatus
from takler.exceptions import FlowStateError
from takler.server import TaklerServer


def workflow():
    producer = Flow("producer")
    producer.add_limit("worker", 1)
    producer.add_task("gate").add_event("ready")
    consumer = Flow("consumer")
    task = consumer.add_task("job")
    task.add_trigger("/producer/gate:ready == set")
    task.add_in_limit("worker", "/producer")
    return producer, consumer


def test_forward_references_original_objects_and_one_revision():
    server = TaklerServer()
    producer, consumer = workflow()
    pool = producer.find_limit("worker")
    task = consumer.children[0]
    original = server.scheduler.version_store.pin()
    revision = server.scheduler.query_changes.revision
    order = (consumer, producer)
    result = server.add_flows(iter(order))
    assert all(a is b for a, b in zip(result, order, strict=True))
    assert tuple(server.bunch.flows.values()) == order
    assert not any(flow.begun for flow in order)
    assert server.scheduler.query_changes.revision == revision + 1
    assert len(original.index) == 1
    assert len(server.scheduler.version_store.pin().index) == 5
    assert task.in_limit_manager.in_limit_list[0].limit is pool
    assert task.definition_generation == consumer.definition_generation
    for flow in order:
        flow.begin()
    assert not task.check_dependencies()
    producer.children[0].set_event("ready", True)
    assert task.trigger_expression.evaluate()
    assert task.check_dependencies()
    task.run()
    assert task.state.node_status is NodeStatus.submitted
    assert pool.node_paths == {task.node_path}
    task.complete()
    assert not pool.node_paths and not pool.value


@pytest.mark.parametrize(
    "problem", ["name", "duplicate", "syntax", "limit", "owner", "type"]
)
def test_rejected_batch_preserves_an_active_attempt_and_detached_builder(problem):
    server = TaklerServer()
    root = server.add_flow("active")
    pool = root.add_limit("worker", 1)
    holder = root.add_task("holder")
    holder.add_in_limit("worker")
    root.begin()
    holder.run()
    attempt = holder.attempt_id
    before = server.scheduler.version_store.pin()
    core = server.bunch._native_tree.core
    source = Bunch()
    first = source.add_flow("first")
    second = Flow("second")
    leaf = second.add_task("job")
    if problem == "name":
        second = Flow("active")
    if problem == "duplicate":
        second = Flow("first")
    if problem == "syntax":
        leaf.add_trigger("???")
    if problem == "limit":
        leaf.add_in_limit("missing", "/first")
    if problem == "owner":
        other = TaklerServer()
        other.add_flow(second)
    if problem == "type":
        second = "second"
    with pytest.raises((ValueError, FlowStateError, TypeError)):
        server.add_flows([first, second])
    assert source.find_flow("first") is first and first.bunch is source
    assert tuple(server.bunch.flows) == ("active",)
    assert server.scheduler.version_store.pin() is before
    assert server.bunch._native_tree.core is core
    assert holder.attempt_id == attempt and pool.node_paths == {holder.node_path}
    holder.complete()
    assert not pool.value
    if problem == "syntax":
        assert leaf.definition_generation is second.definition_generation is None
        assert second.bunch is None and leaf.trigger_expression.ast is None


def test_batch_transfers_builders_and_preserves_running_limit():
    server = TaklerServer()
    producer, consumer = workflow()
    server.add_flow(producer)
    source = Bunch()
    source.add_flow(consumer)
    source.add_flow("sibling")
    producer.children[0].add_in_limit("worker")
    producer.begin()
    producer.children[0].run()
    attempt = producer.children[0].attempt_id
    pool = producer.find_limit("worker")
    assert server.add_flows([]) == ()
    assert server.add_flows(source.flows.values()) == (
        consumer,
        server.bunch.find_flow("sibling"),
    )
    assert not source.flows
    assert producer.children[0].attempt_id == attempt
    assert pool.node_paths == {"/producer/gate"}
    assert consumer.children[0].in_limit_manager.in_limit_list[0].limit is pool
    assert not consumer.children[0].check_in_limit_up()
    producer.children[0].complete()
    assert consumer.children[0].check_in_limit_up()


def test_incomplete_local_trigger_stays_deferred_outside_the_new_batch():
    server = TaklerServer()
    incomplete = server.add_flow("under_construction")
    incomplete.add_task("job").add_trigger("./pending == complete")
    producer, consumer = workflow()
    server.add_flows([producer, consumer])
    assert incomplete.children[0].trigger_expression.ast is None
    incomplete.add_task("pending")
    incomplete.begin()
    assert not incomplete.children[0].check_dependencies()


def test_batch_survives_checkpoint_and_refuses_stopped_server(tmp_path):
    def service():
        return TaklerServer(
            host="127.0.0.1",
            bind_host="127.0.0.1",
            port=0,
            checkpoint_file=tmp_path / "service.check",
        )

    async def scenario():
        server = service()
        server.add_flows(workflow())
        async with server:
            assert tuple(server.bunch.flows) == ("producer", "consumer")
        assert server.shutdown_checkpoint_ok
        with pytest.raises(FlowStateError, match="stopped"):
            server.add_flows([Flow("late")])
        async with service() as restarted:
            job = restarted.bunch.find_node("/consumer/job")
            pool = restarted.bunch.find_flow("producer").find_limit("worker")
            assert not job.trigger_expression.evaluate()
            assert job.in_limit_manager.in_limit_list[0].limit is pool
            assert not job.try_no and not pool.node_paths

    asyncio.run(scenario())
