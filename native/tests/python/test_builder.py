"""The private builder projection leaves the public wire schema unchanged."""

import json
from pathlib import Path

import pytest
import takler_core_native as native

from takler._native.builder import Layout
from takler.core import Bunch, Flow, Task
from takler.exceptions import ExpressionSyntaxError
from takler.schema.definition import DefinitionError
from takler.serialization import build_definition, export_definition


@pytest.mark.parametrize("register_first", [False, True])
def test_construction_order_and_codec(register_first):
    bunch = Bunch()
    flow = bunch.add_flow("f") if register_first else Flow("f")
    group = flow.add_container("z")
    first = group.add_task("b")
    second = group.add_task("a")
    second.add_trigger("./b == complete")
    group.add_event("ready")
    group.add_meter("count", 0, 9)
    flow.add_limit("workers", 2)
    group.add_in_limit("workers")
    if not register_first:
        assert bunch.add_flow(flow) is flow
    layout = Layout(bunch)
    assert layout.nodes == [flow, group, first, second]
    assert layout.paths == ["/f", "/f/z", "/f/z/b", "/f/z/a"]
    engine = native.LiveCore(layout.encode())
    assert engine.paths() == layout.paths
    assert not engine.evaluate(3, False)
    restored = build_definition(export_definition(bunch))
    assert native.LiveCore(Layout(restored).encode()).paths() == layout.paths
    assert export_definition(restored) == export_definition(bunch)


def test_local_display_name_does_not_relax_definition_input():
    bunch = Bunch()
    flow = bunch.add_flow("f")
    flow.add_task("item:local")
    layout = Layout(bunch)
    assert native.LiveCore(layout.encode()).paths() == ["/f", "/f/item:local"]
    with pytest.raises(ValueError, match="invalid_structure"):
        native.Core(json.dumps(layout.definition).encode())
    with pytest.raises(DefinitionError):
        build_definition(layout.definition)


def test_incremental_limit_is_blocking_until_bound():
    bunch = Bunch()
    f = bunch.add_flow("f")
    group = f.add_container("g")
    group.add_in_limit("pool")
    group.add_task("t")
    pending = Layout(bunch)
    assert not native.LiveCore(pending.encode()).ready(2)
    with pytest.raises(ValueError):
        native.Core(json.dumps(pending.definition).encode())
    with pytest.raises(DefinitionError):
        build_definition(export_definition(bunch))
    f.add_limit("pool", 1)
    assert native.LiveCore(Layout(bunch).encode()).ready(2)


def test_deferred_expression_and_local_subclass():
    class Local(Task):
        def do_run(self):
            pytest.fail("construction must not invoke hooks")

    b = Bunch()
    f = b.add_flow("f")
    t = Local("worker")
    assert f.add_task(t) is t
    parameter = t.add_parameter("home", Path("jobs"))
    with pytest.raises(ExpressionSyntaxError):
        t.add_trigger("bad", parse=True)
    assert t.trigger_expression is None
    t.add_trigger("bad")
    layout = Layout(b)
    assert layout.nodes[1] is t
    assert parameter.value == Path("jobs")
    core = native.LiveCore(layout.encode())
    with pytest.raises(ValueError):
        core.evaluate(1, False)
    with pytest.raises(DefinitionError):
        export_definition(b)
