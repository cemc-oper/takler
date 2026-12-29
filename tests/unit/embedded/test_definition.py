import json
import math

import pytest

from takler.embedded import Flow, Task, TaskRef, task
from takler.embedded.definition import binding, encode


@task(type_id="post.input", version=2)
def prepare(ctx, cycle):
    raise AssertionError("loading must not execute a task")


class Check(Task):
    type_id = "post.check"
    files: list[str]

    async def execute(self, ctx):
        return len(self.files)


def test_definition_contains_data_dependencies_and_no_code():
    flow = Flow("post").limit("disk", 1)
    inputs = flow.task("inputs", prepare, cycle="00").event("ready").meter("progress")
    group = flow.group("outputs", after=inputs)
    validation = group.task("check", Check(files=["science.nc"])).needs(
        "disk", owner=flow
    )
    group.noop("finish", after=validation).when("/post/inputs:ready == set").at("03:15")
    doc = flow.document()
    assert doc["actions"] == [
        [
            "/post/inputs",
            {
                "kind": "python",
                "implementation": {"type_id": "post.input", "version": 2},
                "inputs": {"cycle": "00"},
            },
        ],
        [
            "/post/outputs/check",
            {
                "kind": "python",
                "implementation": {"type_id": "post.check", "version": 1},
                "inputs": {"files": ["science.nc"]},
            },
        ],
        ["/post/outputs/finish", {"kind": "inline"}],
    ]
    assert "prepare" not in json.dumps(doc)
    spec = doc["flow"]["children"][1]
    assert spec["trigger"] == "/post/inputs == complete"
    assert spec["children"][0]["in_limits"][0]["node_path"] == "/post"
    assert (
        spec["children"][1]["trigger"]
        == "(/post/outputs/check == complete) and (/post/inputs:ready == set)"
    )
    inputs.event("later")
    assert len(doc["flow"]["children"][0]["events"]) == 1


def test_named_references_need_no_local_implementation():
    flow = Flow("post")
    flow.task("a", TaskRef("post.input", 2), cycle="00")
    local = Flow("post")
    local.task("a", prepare, cycle="00")
    assert local.document() == flow.document()
    assert not flow._bindings


def test_ephemeral_function_is_local_and_does_not_escape_the_definition():
    private = object()

    @task
    async def read(ctx):
        return private

    flow = Flow("f")
    flow.task("a", read)
    with pytest.raises(ValueError, match="in-process"):
        flow.document()
    assert binding(read).ephemeral
    assert b"private" not in encode(flow._document(local=True))


def test_missing_arguments_conflicts_and_invalid_after_are_atomic():
    flow = Flow("f")
    with pytest.raises(TypeError):
        flow.task("a", prepare)
    with pytest.raises(TypeError):
        flow.task("a", Check)
    with pytest.raises(TypeError):
        flow.noop("a", after=["bad"])
    flow.task("a", prepare, cycle="00")
    with pytest.raises(ValueError, match="duplicate"):
        flow.noop("a")

    @task(type_id="post.input", version=2)
    def other(ctx):
        pass

    with pytest.raises(ValueError, match="conflicting"):
        flow.task("b", other)
    flow.task("b", Check, files=[])
    assert len(flow.document()["actions"]) == 2


@pytest.mark.parametrize("value", [math.inf, math.nan, object(), b"code"])
def test_unsupported_payload_is_rejected_before_load(value):
    f = Flow("f")
    f.task("a", prepare, cycle=value)
    with pytest.raises((ValueError, TypeError)):
        f.document()


def test_reject_generator_and_reserved_task_names():
    def stream(ctx):
        yield 1

    with pytest.raises(TypeError):
        task(stream)
    for name in ("plain", "takler.builtin", "a..b", "name@version"):
        with pytest.raises(ValueError):
            TaskRef(name)
    with pytest.raises(ValueError):
        TaskRef("post.input", True)
    with pytest.raises(ValueError):
        Flow("a/b")
