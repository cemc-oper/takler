"""Generate and check private, synthetic S4/S5 v3 compatibility inputs.

Run with the chosen writer interpreter and a new private output directory.
Use the same source files for every reader, including readers of an older
build. Nothing in a file selects Python types. This script never submits work.
"""

import argparse
from collections import Counter
from datetime import datetime, timedelta
from hashlib import file_digest, sha256
from hmac import compare_digest
import json
import os
from pathlib import Path
from stat import S_IMODE

from takler.core import Bunch, HaltCause, NodeStatus, RepeatDate, Task
from takler.core.bunch import ServerState
from takler.logging import configure
from takler.schema.definition import DefinitionModel
from takler.serialization import NodeRegistration
from takler.serialization.registry import builtin_registry, using_registry
from takler.server.checkpoint import CheckpointManager
from takler.server.scheduler import Scheduler
from takler.tasks.shell import ShellScriptTask

KINDS = ("T1", "T2", "T3")
SIZES = (8, 100_000)
TAG = "区域-β/测试"
BIG = 2**80 + 3
NESTED = {"readings": [BIG, None, -BIG]}
CLOCK = datetime.fromisoformat("2026-12-04T08:15:00.123456+08:00")
START = CLOCK - timedelta(minutes=15)
FAMILY = "/suite/family"
ACTIVE = FAMILY + "/active"
UNKNOWN = FAMILY + "/unknown"
STATION = FAMILY + "/station"
NAMES = ("active", "unknown", "station", "daily", "shell", "next")
TYPE_ID = "fixture.station"


def registry_for(kind, *, fail=None):
    """Register fresh local types, also for the registered-only case."""
    assert kind in KINDS
    calls = Counter()
    registry = builtin_registry()
    if kind == "T1":
        return registry, None, calls

    class Station(Task):
        def __init__(self, name, tag):
            super().__init__(name)
            self.tag = tag
            self.readings = {}

        def do_run(self):
            raise AssertionError("the checkpoint probe must not run an extension")

    class Config(DefinitionModel):
        tag: str

    class Runtime(DefinitionModel):
        readings: dict[str, list[int | None]]

    def called(key):
        calls[key] += 1
        if key == fail:
            raise RuntimeError("injected codec fault")

    def construct(name, config):
        called("construct")
        return Station(name, config.tag)

    def restore(node, data):
        called("restore_runtime")
        node.readings = data.readings

    def definition(node):
        called("export_definition")
        return {"tag": node.tag}

    def runtime(node):
        called("export_runtime")
        return {"readings": node.readings}

    registry.register(
        NodeRegistration(
            type_id=TYPE_ID,
            kind="task",
            python_type=Station,
            definition_schema=Config,
            export_definition=definition,
            construct=construct,
            runtime_schema=Runtime,
            export_runtime=runtime,
            restore_runtime=restore,
        )
    )
    return registry, Station, calls


def layout(leaves):
    assert leaves in SIZES
    remaining = leaves - len(NAMES)
    for block, offset in enumerate(range(0, remaining, 1000)):
        yield f"batch{block:03d}", min(1000, remaining - offset)


def source(kind, leaves, station_type):
    root = Bunch("root")
    root.add_parameter("LABEL", TAG)
    root.add_event("available")
    root.add_meter("progress", 0, 9)
    root.add_limit("global", 2)
    root.add_time("09:30")
    root.add_repeat(RepeatDate("ROOT_DAY", 20261201, 20261231))
    flow = root.add_flow("suite")
    flow.add_limit("slots", 2)
    family = flow.add_container("family")
    active = family.add_task("active")
    active.add_event("ready")
    active.add_meter("percent", 0, 100)
    unknown = family.add_task("unknown")
    for node in (active, unknown):
        node.add_in_limit("slots", "/suite")
    if kind == "T3":
        station = family.add_task(station_type("station", TAG))
        station.readings = {"readings": [BIG, None, -BIG]}
    else:
        family.add_task("station")
    daily = family.add_task("daily")
    daily.add_repeat(RepeatDate("DAY", 20261201, 20261231))
    daily.add_time("18:30")
    daily.add_parameter("REGION", TAG)
    family.add_task(ShellScriptTask("shell", script_path="unused.sh"))
    successor = family.add_task("next")
    successor.add_trigger("./active:percent >= 40")
    successor.add_in_limit("slots", "/suite")
    for name, count in layout(leaves):
        block = root.add_flow(name)
        for i in range(count):
            block.add_task(f"task{i:04d}")
        block.begin()
    flow.begin()
    flow.calendar.initial_real_time = flow.calendar.initial_time = START
    flow.calendar.last_real_time = flow.calendar.flow_time = CLOCK
    flow.calendar.duration = CLOCK - START
    flow.calendar.increment = timedelta(minutes=1)
    root.set_event("available", True)
    root.set_meter("progress", 4)
    # Ordinary in-memory Tasks have no external submit hook.
    assert type(active) is type(unknown) is Task
    assert active.run() and unknown.run()
    active.init("fixture")
    active.set_event("ready", True)
    active.set_meter("percent", 31)
    unknown.mark_submission_unknown("unconfirmed")
    root.server_state = ServerState.from_causes([HaltCause.manual])
    return root


def check_tree(root, kind, leaves, station_type, meter, *, held, credentials):
    """Derive control values and every expected path without a second writer."""
    assert root.name == "root" and root.find_parameter("LABEL").value == TAG
    assert root.find_event("available").value and root.find_meter("progress").value == 4
    assert root.repeat.value() == 20261201
    assert set(root.server_state.halt_causes) == (
        {HaltCause.manual, HaltCause.recovery} if held else {HaltCause.manual}
    )
    assert list(root.flows) == ["suite", *(name for name, _ in layout(leaves))]
    flow = root.find_flow("suite")
    # Old and current readers convert checkpoint instants to local wall time.
    assert flow.begun
    assert flow.calendar.flow_time.astimezone() == CLOCK
    assert flow.calendar.last_real_time.astimezone() == CLOCK
    assert flow.calendar.initial_time.astimezone() == START
    assert flow.calendar.initial_real_time.astimezone() == START
    assert flow.calendar.increment == timedelta(minutes=1)
    assert flow.calendar.duration == CLOCK - START
    family = root.find_node(FAMILY)
    assert tuple(node.name for node in family.children) == NAMES
    daily = root.find_node(FAMILY + "/daily")
    assert daily.repeat.value() == 20261201
    assert daily.find_parameter("REGION").value == TAG
    assert type(root.find_node(FAMILY + "/shell")) is ShellScriptTask
    station = root.find_node(STATION)
    if kind == "T3":
        assert type(station) is station_type and station.tag == TAG
        assert station.readings == NESTED
    else:
        assert type(station) is Task
    assert set(credentials) == {ACTIVE, UNKNOWN}
    a = root.find_node(ACTIVE)
    u = root.find_node(UNKNOWN)
    assert a.state.node_status == NodeStatus.active and a.task_id == "fixture"
    assert a.find_event("ready").value and a.find_meter("percent").value == meter
    assert u.state.node_status == NodeStatus.submitted
    assert u.submission_unknown_reason == "unconfirmed"
    assert a.attempt_id != u.attempt_id
    for task in (a, u):
        entry = credentials[task.node_path]
        assert task.definition_generation == flow.definition_generation
        assert task.try_no == 1 and entry["attempt_id"] == task.attempt_id
        if not compare_digest(entry["password"], task.job_password):
            raise AssertionError("credential changed")
    assert root.find_limit("global").value == 0
    slots = flow.find_limit("slots")
    assert slots.value == 2 and slots.node_paths == {ACTIVE, UNKNOWN}
    checked = len(NAMES)
    for name, count in layout(leaves):
        block = root.find_flow(name)
        assert block.begun and len(block.children) == count
        for i, task in enumerate(block.children):
            assert type(task) is Task and task.name == f"task{i:04d}"
            assert task.node_path == f"/{name}/{task.name}"
            assert task.state.node_status == NodeStatus.queued and not task.attempt_id
            checked += 1
    assert checked == leaves


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def seal(path, *, leaves, kind):
    """Keep exact input digests private, including both independent credentials."""
    assert S_IMODE(path.stat().st_mode) == 0o600
    raw = path.read_bytes()
    doc = json.loads(raw)
    assert doc["format_version"] == 3
    nodes = doc["runtime"]["nodes"]
    assert len(nodes) == leaves + 3 + len(list(layout(leaves)))
    assert nodes[ACTIVE]["meter_values"]["percent"] == 31
    assert nodes["/"]["time_free"].keys() == {"09:30"}
    assert nodes[FAMILY + "/daily"]["time_free"].keys() == {"18:30"}
    children = doc["definition"]["root"]["flows"][0]["children"][0]["children"]
    assert children[-1]["trigger"] == "./active:percent >= 40"
    if kind == "T3":
        assert children[2]["type_data"]["tag"] == TAG
        assert nodes[STATION]["runtime_data"]["readings"] == NESTED
    passwords = doc["secrets"]["job_passwords"]
    assert set(passwords) == {ACTIVE, UNKNOWN}
    for key, secret in passwords.items():
        assert secret["attempt_id"] == nodes[key]["attempt_id"]
        assert secret["password"] and raw.count(secret["password"].encode()) == 1
    return dict(
        kind=kind, leaves=leaves, nodes=len(nodes), sha256=sha256(raw).hexdigest()
    )


class PinnedManager(CheckpointManager):
    """Remember the save input before publication advances the status version."""

    def _pin_fixed_for_write(self):
        result = super()._pin_fixed_for_write()
        self.pinned = result[1]
        return result


def freeze(folder, kind, leaves):
    folder.mkdir(mode=0o700)
    registry, station_type, calls = registry_for(kind)
    path = folder / "source.check"
    with using_registry(registry):
        root = source(kind, leaves, station_type)
        scheduler = Scheduler(root)
        try:
            manager = PinnedManager(root, path)
            manager.query_scheduler = scheduler
            fixed = scheduler.version_store.pin()
            before = calls.copy()
            assert manager.write_checkpoint()
            assert fixed is manager.pinned
            assert before == calls
            record = seal(path, leaves=leaves, kind=kind)
            expected = {
                key: dict(
                    password=root.find_node(key).job_password,
                    attempt_id=root.find_node(key).attempt_id,
                )
                for key in (ACTIVE, UNKNOWN)
            }
            check_tree(
                root, kind, leaves, station_type, 31, held=False, credentials=expected
            )
            if json.loads(path.read_bytes())["secrets"]["job_passwords"] != expected:
                raise AssertionError("credential table mismatch")
            assert bool(calls) == (kind == "T3")
            record["hooks"] = calls
            (folder / "manifest.json").write_text(json.dumps(record))
            return record
        finally:
            scheduler.query_service.close()


def corruptions(data, kind):
    """One mutation per specimen. Use only the eight-leaf fixture here."""
    doc = json.loads(data)
    assert len(doc["runtime"]["nodes"]) == 12
    root = ("runtime", "nodes")
    definition = ("definition", "root", "flows", 0, "children", 0, "children")
    jobs = ("secrets", "job_passwords")
    cases = {
        "wrong-generation": (
            root + (ACTIVE, "definition_generation"),
            "00000000-0000-4000-8000-000000000001",
        ),
        "bad-status": (root + (UNKNOWN, "state", "status"), 99),
        "extra-root-event": (
            root + ("/", "event_values"),
            {"available": True, "ghost": True},
        ),
        "root-limit": (root + ("/", "limit_usage", "global", "value"), 1),
        "wrong-capacity": (root + ("/suite", "limit_usage", "slots", "value"), 1),
        "wrong-reference": (definition + (5, "trigger"), "/missing == complete"),
        "wrong-credential": (
            jobs + (ACTIVE, "attempt_id"),
            doc["secrets"]["job_passwords"][UNKNOWN]["attempt_id"],
        ),
        "wrong-type": (definition + (2, "type_id"), "fixture.missing"),
        "time-zone": (root + ("/suite", "calendar", "flow_time"), "not-an-instant"),
        "bad-repeat": (root + (FAMILY + "/daily", "repeat_value"), 20260231),
        "unknown-private": (root + (ACTIVE, "unexpected"), True),
        "unknown-reason": (root + (ACTIVE, "submission_unknown_reason"), "mismatch"),
        "unbound-limit": (definition + (0, "in_limits", 0, "node_path"), "/missing"),
    }
    if kind == "T3":
        cases.update(
            {
                "extension-config": (definition + (2, "type_data", "tag"), 1),
                "extension-runtime": (
                    root + (STATION, "runtime_data", "readings", "readings", 0),
                    str(BIG),
                ),
                "extension-float": (
                    root + (STATION, "runtime_data", "readings", "readings", 0),
                    float(BIG),
                ),
                "extension-private": (root + (STATION, "runtime_data", "opaque"), 0),
            }
        )
    for key, (path, value) in cases.items():
        item = sample = json.loads(data)
        for part in path[:-1]:
            item = item[part]
        item[path[-1]] = value
        yield key, json.dumps(sample).encode()
    marker = b'"format_version":3'
    assert data.count(marker) == 1
    yield "duplicate-key", data.replace(marker, marker + b"," + marker)
    yield "truncated", data[:-1]


def reject(folder, source_path, kind):
    """Exercise the service decoder, including atomic installation on rejection."""
    from takler.server.checkpoint import CheckpointRestoreError

    data = source_path.read_bytes()
    bad = dict(corruptions(data, kind))
    if kind == "T3":
        bad["unregistered"] = data
        bad["constructor-failure"] = data
        bad["restore-failure"] = data
    rejected = []
    for key, raw in bad.items():
        fail = {
            "constructor-failure": "construct",
            "restore-failure": "restore_runtime",
        }.get(key)
        registry, _, calls = registry_for(
            "T1" if key == "unregistered" else kind, fail=fail
        )
        path = folder / f"{key}.check"
        with path.open("xb") as f:
            f.write(raw)
        with using_registry(registry):
            initial = Bunch()
            untouched = initial.add_flow("original")
            manager = CheckpointManager(initial, path)
            try:
                manager.restore()
            except CheckpointRestoreError:
                assert list(initial.flows) == ["original"]
                assert initial.find_flow("original") is untouched
                assert manager.restore_summary is None
                if fail:
                    assert calls[fail] == 1
                rejected.append(key)
            else:
                raise AssertionError(f"accepted damaged input {key}")
    return rejected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", type=Path)
    parser.add_argument("kind", choices=KINDS)
    parser.add_argument("leaves", choices=SIZES, type=int)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions must be enabled")
    os.umask(0o077)
    configure(level="CRITICAL")
    result = freeze(args.target, args.kind, args.leaves)
    print(json.dumps({k: v for k, v in result.items() if k != "sha256"}))


if __name__ == "__main__":
    main()
