"""Run with the matching installed core wheel, independently of client extras."""

from collections import Counter
import json
from pathlib import Path

import pytest
import takler_core_native as native

DATA = json.loads((Path(__file__).parents[1] / "fixtures/chain.json").read_bytes())


def encode(obj):
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False).encode()


class Host:
    def __init__(self, definition):
        self.core = native.Core(encode(definition))

    def __call__(self, op, **kwargs):
        return json.loads(self.core.apply(encode(dict(op=op, **kwargs))))

    def tickets(self, budget=2):
        self("start")
        while True:
            action = self("next", budget=budget)
            if action == "done":
                return
            if action != "yield":
                yield action["submit"]

    def step(self, command):
        op = command["op"]
        if op == "begin":
            self("begin")
        elif op == "scan":
            for ticket in self.tickets():
                self("authorize", ticket=ticket)
                self("settle", ticket=ticket, outcome="submitted")
                yield ticket["path"]
        else:
            report = dict(command)
            self(
                "report",
                path=report.pop("path"),
                attempt=report.pop("attempt"),
                report=report,
            )


def snapshot(host, submitted, error):
    flow, *tasks = host("inspect")
    nodes = {}
    for node in tasks:
        execution = node["execution"]
        nodes[node["path"]] = {
            "status": node["status"],
            "generation": node["generation"],
            **{
                key: execution[key]
                for key in ("attempt", "try_no", "task_id", "reason")
            },
            "timestamps": [execution[k] for k in ("submitted", "started", "ended")],
        }
    used, holders = host("usage", path="/chain", name="work")
    return dict(
        error=error,
        submitted=submitted,
        flow=flow["status"],
        nodes=nodes,
        used=used,
        holders=holders,
    )


def test_every_step_through_binding():
    assert native.API_VERSION == 1
    totals = Counter()
    for case in DATA["cases"]:
        host = Host(case["definition"])
        for index, step in enumerate(case["steps"], 1):
            submitted = []
            error = None
            try:
                submitted.extend(host.step(step["command"]))
            except (native.AttemptMismatchError, native.ZombieError) as exc:
                error = type(exc).__name__
            assert snapshot(host, submitted, error) == step["expect"], (
                case["name"],
                index,
            )
            totals["steps"] += 1
        totals.update(
            dict(
                zip(
                    ("calls", "input_bytes", "output_bytes"),
                    host.core.counts(),
                    strict=True,
                )
            )
        )
    assert totals["steps"] == 80
    print(dict(totals))


def test_invalid_inputs():
    with pytest.raises(ValueError, match=DATA["rejected"]["error"]):
        Host(DATA["rejected"]["definition"])
    host = Host(DATA["cases"][0]["definition"])
    with pytest.raises(LookupError):
        host("inspect", path="/missing")
    with pytest.raises(ValueError):
        host("begin", typo="field")
    with pytest.raises(RuntimeError):
        host("next", budget=0)
