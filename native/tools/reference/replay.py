"""In-memory replay adapter. No jobs, hooks, sockets or persistence."""

import json
import takler_core_native as native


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
