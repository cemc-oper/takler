"""Task inputs and results pass through the same JSON model in both directions."""

import random

import takler as tk


@tk.task(type_id="payload.echo")
def echo(ctx, value):
    return value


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
