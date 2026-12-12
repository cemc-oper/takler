"""Compatibility checks with the private binding installed beside Takler."""

from inspect import signature

import pytest

from takler.core import Bunch, Flow, NodeContainer, Task, async_task
from takler.exceptions import NodeNotFoundError, UnsupportedValueError
from takler.schema.definition import DefinitionModel
from takler.serialization import NodeRegistration
from takler.serialization.builder import build_definition, walk
from takler.serialization.definition import export_definition
from takler.serialization.registry import builtin_registry
from native.tests.python.test_binding import Host


def document(root, registry=None):
    return export_definition(root, registry=registry).model_dump(
        mode="json", exclude_defaults=True
    )


def test_public_api_and_detached_reads():
    for method, args in [
        (Bunch.add_flow, ("self", "flow")),
        (Flow.add_container, ("self", "container")),
        (NodeContainer.add_task, ("self", "task")),
        (Task.run, ("self",)),
        (Task.init, ("self", "task_id")),
        (Task.complete, ("self",)),
    ]:
        assert tuple(signature(method).parameters) == args
    assert signature(Task.init).parameters["task_id"].default == ""
    root = Bunch()
    flow = root.add_flow("f")
    group = flow.add_container("g")
    child = Task("a")
    assert group.add_task(child) is child
    assert root.find_node("/f/g/a") is child and child.parent is group
    assert root.find_node("/f/missing") is None
    with pytest.raises(NodeNotFoundError):
        group.delete_child("missing")
    host = Host(document(root))
    assert flow.begin() is host("begin") is None
    assert [n.node_path for n in walk(root) if n is not root] == [
        v["path"] for v in host("inspect")
    ]
    path = child.node_path
    old = host("inspect", path=path)
    child.state.suspended = True
    assert child.is_suspended() and not host("inspect", path=path)["suspended"]
    host("suspend", path=path)
    assert host("inspect", path=path)["suspended"] and not old["suspended"]
    new = Task("a")
    assert group.update_child(child, new) is child and child.parent is None
    assert root.find_node(path) is new
    child.state.suspended = True
    host("replace", path="/f", flow=document(flow)["root"])
    current = host("inspect", path=path)
    assert old["generation"] != current["generation"]
    assert not new.is_suspended() and not current["suspended"]


class Marker(Task):
    def __init__(self, name, tag):
        super().__init__(name)
        self.tag = tag


class MarkerData(DefinitionModel):
    tag: str


class Empty(DefinitionModel):
    pass


def registered(task_type=Marker):
    registry = builtin_registry()
    registry.register(
        NodeRegistration(
            type_id="example.marker",
            python_type=task_type,
            kind="task",
            definition_schema=MarkerData,
            export_definition=lambda t: {"tag": t.tag},
            construct=lambda name, data: task_type(name, data.tag),
            runtime_schema=Empty,
            export_runtime=lambda t: {},
            restore_runtime=lambda t, data: None,
            query=lambda t: {"tag": t.tag},
        )
    )
    return registry


def test_registered_codec_and_unsupported_inputs():
    registry = registered()
    bunch = Bunch()
    bunch.add_flow("f").add_task(Marker("a", "checked"))
    data = document(bunch, registry)
    restored = build_definition(data, registry=registry).find_node("/f/a")
    assert type(restored) is Marker and restored.tag == "checked"
    with pytest.raises(ValueError, match="type_data|example.marker"):
        Host(data)
    with pytest.raises(UnsupportedValueError):
        async_task("a")(lambda: None)
