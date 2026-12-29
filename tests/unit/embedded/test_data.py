"""Task inputs and results pass through the same JSON model in both directions."""

import random

import pytest

import takler as tk


@tk.task(type_id="payload.echo")
def echo(ctx, value):
    return value


@pytest.mark.parametrize("value", [2**64, -(2**63) - 1, {1: 1, "1": 2}, {None: False}])
def test_lossy_input_rejected_even_after_definition(value):
    data = []
    flow = tk.Flow("example")
    flow.task("task", echo, value=data)
    data.append({"inner": value})
    with pytest.raises(ValueError, match="64-bit|string keys"):
        flow.document()
    with tk.Server(listen="127.0.0.1:0") as server, server.connect() as client:
        for owner in (client, server):
            with pytest.raises(ValueError, match="64-bit|string keys"):
                owner.load(flow)
            assert not server.status()["flows"]


@pytest.mark.parametrize("value", [2**64, -(2**63) - 1, {1: 1, "1": 2}])
def test_lossy_output_fails_once_and_releases_the_worker_and_limit(value):
    calls = []

    @tk.task
    def emit(ctx):
        calls.append(ctx.attempt_id)
        return [{"inner": value}]

    flow = tk.Flow("example").limit("work", 1)
    flow.task("task", emit).needs("work")
    with tk.Server(workers=1) as server:
        result = server.begin(server.load(flow)).wait(4)
        assert result.state == "failed" and not result.outputs
        assert "ValueError" in result.failure["reason"]
        assert server.status()["inflight"] == 0 and server.status()["python_free"] == 1
        assert server.inspect("/example")["limits"]["work"] == 0
        assert len(calls) == 1


def test_nested_containers_and_cycles_fail_locally():
    flow = tk.Flow("example")
    values = []
    flow.task("task", echo, value=values)
    values.append(values)
    with pytest.raises(ValueError, match="nesting"):
        flow.document()
    values.clear()
    inner = values
    for _ in range(130):
        inner.append([])
        inner = inner[0]
    with pytest.raises(ValueError, match="nesting"):
        flow.document()


def test_valid_numbers_survive_a_remote_round_trip_and_recovery(tmp_path):
    store = tmp_path / "saved"
    store.mkdir(mode=0o700)
    rng = random.Random(10849)
    numbers = [rng.uniform(-1, 1) * 10.0 ** rng.randint(-250, 250) for _ in range(512)]
    values = [
        -(2**63),
        2**64 - 1,
        0,
        False,
        5e-324,
        -0.0,
        1.7976931348623157e308,
        *numbers,
    ]
    flow = tk.Flow("example")
    flow.task("task", echo, value=values)
    with (
        tk.Server(journal=store, listen="127.0.0.1:0") as server,
        server.connect() as client,
    ):
        server.register(echo)
        run = client.begin(client.load(flow))
        result = run.wait(4).outputs["/example/task"]
        assert result == values
        assert [type(x) for x in result] == [type(x) for x in values]
        assert result[5].hex() == values[5].hex()
    with tk.Server(journal=store, recover=True) as restored:
        assert restored.attach(run.handle).result().outputs["/example/task"] == values
