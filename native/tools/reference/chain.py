"""Generate or check the offline scheduling traces against the pinned Python tree."""

import argparse
import asyncio
import json
import subprocess
from datetime import timedelta
from pathlib import Path

import takler
from takler.core import Bunch
from takler.exceptions import AttemptMismatchError, ZombieError
from takler.protocol.commands import (
    AbortCommand,
    BeginCommand,
    CompleteCommand,
    InitCommand,
)
from takler.schema.definition import DefinitionError
from takler.serialization.builder import build_definition
from takler.serialization.definition import export_definition
from takler.server.scheduler import Scheduler

BASELINE = "16e11efc9b09c70f59d56f4f0bb162095216852f"
FIXTURE = Path(__file__).resolve().parents[2] / "tests/fixtures/chain.json"
STALE = "00000000-0000-4000-8000-000000000000"


def definition(capacity=1, reverse=False):
    bunch = Bunch()
    flow = bunch.add_flow("chain")
    flow.add_limit("work", capacity)
    flow.add_task("prepare")
    for name in ("right", "left") if reverse else ("left", "right"):
        task = flow.add_task(name)
        task.add_trigger("./prepare == complete")
        task.add_in_limit("work")
    flow.add_task("join").add_trigger("./left == complete and ./right == complete")
    return export_definition(bunch).model_dump(mode="json", exclude_defaults=True)


def cases():
    prefix = ["begin", "scan", "init prepare", "complete prepare", "scan"]
    tail = ["scan", "init join", "complete join", "scan"]
    serial = [
        "init left",
        "scan",
        "complete left",
        "scan",
        "init right",
        "complete right",
    ]
    yield "serial", definition(), prefix + serial + tail
    yield (
        "parallel",
        definition(2),
        prefix
        + ["init left", "init right", "complete right", "scan", "complete left"]
        + tail,
    )
    yield (
        "reverse",
        definition(reverse=True),
        prefix
        + ["init right", "complete right", "scan", "init left", "complete left"]
        + tail,
    )
    yield (
        "duplicate",
        definition(),
        prefix + ["init left", "init left", "init left conflict", "complete left"],
    )
    yield (
        "stale",
        definition(),
        prefix
        + [
            "init left",
            "complete left stale",
            "complete left",
            "scan",
            "complete left",
            "init right",
            "complete right",
            "abort right",
        ]
        + tail,
    )
    yield (
        "abort",
        definition(),
        prefix
        + ["init left", "abort left", "scan", "init right", "complete right", "scan"],
    )


def trace(document, commands, *, record_slices=False):
    bunch = build_definition(document)
    scheduler = Scheduler(bunch)
    # The pinned pre-migration Scheduler only has a Python writer.
    backend = getattr(scheduler, "core_backend", None)
    if record_slices and backend is not None and backend.name != "python":
        raise RuntimeError("shadow capture requires a Python writer")
    flow = bunch.find_flow("chain")
    limit = flow.find_limit("work")
    attempts = {}
    generations = {flow.definition_generation: 1}
    for tick, text in enumerate(commands):
        op, *args = text.split()
        command = {"op": op}
        submitted = []
        error = None
        try:
            if op == "begin":
                scheduler.run_command_begin(BeginCommand(flow_name="chain"))
            elif op == "scan":
                command["tick"] = tick
                when = flow.calendar.initial_real_time + timedelta(seconds=tick)
                if record_slices:
                    command["slices"] = []
                for _ in scheduler._flow_work(flow.name, flow, when):
                    outcomes = []
                    for t in flow.children:
                        if t.attempt_id and t.attempt_id not in attempts:
                            attempts[t.attempt_id] = len(attempts) + 1
                            submitted.append(t.node_path)
                            if record_slices:
                                outcomes.append([t.node_path, t.state.node_status.name])
                    if record_slices:
                        command["slices"].append({"budget": 1, "outcomes": outcomes})
                if record_slices:
                    command["clock"] = flow.calendar.flow_time.isoformat()
            else:
                path = "/chain/" + args[0]
                attempt = STALE if "stale" in args else bunch.find_node(path).attempt_id
                command.update(path=path, attempt=attempts.get(attempt, 0))
                fields = dict(node_path=path, attempt_id=attempt)
                if op == "init":
                    rid = "other" if "conflict" in args else "job-" + args[0]
                    command["task_id"] = rid
                    asyncio.run(
                        scheduler.run_command_init(InitCommand(task_id=rid, **fields))
                    )
                elif op == "complete":
                    scheduler.run_command_complete(CompleteCommand(**fields))
                elif op == "abort":
                    command["reason"] = "failed"
                    scheduler.run_command_abort(AbortCommand(reason="failed", **fields))
                else:
                    raise ValueError(op)
        except (AttemptMismatchError, ZombieError) as exc:
            error = type(exc).__name__
        nodes = {}
        for t in flow.children:
            gen = t.definition_generation
            nodes[t.node_path] = {
                "status": t.state.node_status.name,
                "try_no": t.try_no,
                "generation": generations.setdefault(gen, len(generations) + 1)
                if gen
                else None,
                "attempt": attempts[t.attempt_id] if t.attempt_id else None,
                "task_id": t.task_id,
                "reason": t.aborted_reason,
                "timestamps": [
                    t.submitted_at is not None,
                    t.started_at is not None,
                    t.ended_at is not None,
                ],
            }
        yield {
            "command": command,
            "expect": {
                "error": error,
                "submitted": submitted,
                "nodes": nodes,
                "flow": flow.state.node_status.name,
                "holders": sorted(limit.node_paths),
                "used": limit.value,
            },
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    root = Path(takler.__file__).resolve().parents[2]
    revision = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=root, text=True
    ).strip()
    if revision != BASELINE or subprocess.check_output(
        ["git", "status", "--porcelain", "--", "src"], cwd=root
    ):
        raise SystemExit(
            f"Use the clean reference checkout at {BASELINE}, got {revision} in {root}"
        )
    print(f"Reference: {root} at {revision}")
    traces = []
    for name, document, commands in cases():
        steps = list(trace(document, commands))
        traces.append({"name": name, "definition": document, "steps": steps})
        print(name, len(steps), steps[-1]["expect"]["flow"])
    missing = definition()
    missing["root"]["flows"][0]["children"][1]["trigger"] = "./missing == complete"
    try:
        build_definition(missing)
    except DefinitionError as exc:
        rejected = {"definition": missing, "error": exc.code}
    else:
        raise AssertionError("unresolved reference accepted")
    # One line per step keeps the command and its expected state together.
    data = json.dumps(
        {"revision": revision, "rejected": rejected, "cases": traces},
        separators=(",", ": "),
    )
    data = data.replace('{"command":', '\n{"command":').replace(
        '{"name": "', '\n{"name": "'
    )
    if args.write:
        FIXTURE.parent.mkdir(exist_ok=True, parents=True)
        FIXTURE.write_text(data + "\n")
    elif json.loads(FIXTURE.read_text()) != json.loads(data):
        raise SystemExit("Reference changed")


if __name__ == "__main__":
    main()
