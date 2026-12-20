"""Exercise one cross-version checkpoint writer or one isolated reader.

Use -IB and this script's absolute path with each installed release. The
caller owns the synthetic source directory and a fresh private output.
Measurements instrument the test process and its spawned worker only.
"""

import argparse
import asyncio
from collections import Counter, OrderedDict
from datetime import datetime
from hashlib import sha256
import inspect
import json
import os
from pathlib import Path
from runpy import run_path
from stat import S_IMODE
import sys
import tempfile
import threading
import time
from types import SimpleNamespace

import takler
import takler_core_native
from takler.core import Bunch, HaltCause
from takler.exceptions import AttemptMismatchError
from takler.logging import configure
from takler.protocol.commands import CompleteCommand, InitCommand
from takler.schema import definition
from takler.serialization import version
from takler.serialization.checkpoint import NodeRuntime, restore_checkpoint
from takler.serialization.registry import using_registry
from takler.server.checkpoint import CheckpointManager, CheckpointRestoreError
from takler.server.scheduler import Scheduler

corpus = SimpleNamespace(
    **run_path(str(Path(__file__).with_name("checkpoint_corpus.py")))
)
local = threading.local()


def now():
    if hasattr(time, "CLOCK_MONOTONIC_RAW"):
        return time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)
    return time.monotonic_ns()


def unpack(args, before, packed):
    start = now()
    value = version._unpickle_checkpoint_shards(*args)
    end = now()
    local.transfer = dict(
        pack_ns=packed - before,
        handoff_ns=start - packed,
        unpack_ns=end - start,
        shards=len(args[2]),
        compressed_bytes=sum(map(len, args[2])),
    )
    return value


def observe(directory):
    """Count actual decoder invocations inside the real background call."""
    encode = version.CheckpointTransfer.__reduce__
    stream = version.StateVersion.checkpoint_stream
    parse = definition.parse_definition
    validate = NodeRuntime.model_validate_json

    def reduce(transfer):
        before = now()
        original, args = encode(transfer)
        assert original is version._unpickle_checkpoint_shards
        return unpack, (args, before, now())

    def parse_tree(*args, **kwargs):
        if getattr(local, "count", None) is not None:
            local.count["parsed_trees"] += 1
        return parse(*args, **kwargs)

    def validate_row(cls, data, **kwargs):
        if getattr(local, "count", None) is not None:
            local.count["validated_rows"] += 1
        return validate(data, **kwargs)

    def measured(fixed, *args, **kwargs):
        # Transferred roots rebuild the index once, then recurse.
        if not fixed.index:
            return stream(fixed, *args, **kwargs)
        local.count = Counter()
        before = now()
        try:
            result = stream(fixed, *args, **kwargs)
            row = dict(
                pid=os.getpid(),
                tid=threading.get_native_id(),
                stream_ns=now() - before,
                transfer=getattr(local, "transfer", None),
                **local.count,
            )
            with (directory / "counts.jsonl").open("a") as sink:
                print(json.dumps(row), file=sink)
            return result
        finally:
            local.count = local.transfer = None

    version.CheckpointTransfer.__reduce__ = reduce
    version.StateVersion.checkpoint_stream = measured
    definition.parse_definition = parse_tree
    NodeRuntime.model_validate_json = classmethod(validate_row)


def reject_bad_inputs(dest, path, kind):
    """Observe the same restore once per sample. Keep only stable error codes."""
    original = CheckpointManager._restore_into_bunch
    failures = {}

    def record(manager, snapshot):
        try:
            return original(manager, snapshot)
        except Exception as exc:
            key = manager.checkpoint_file.stem
            assert key not in failures
            failures[key] = (
                exc.code
                if isinstance(exc, definition.DefinitionError)
                else type(exc).__name__
            )
            raise

    CheckpointManager._restore_into_bunch = record
    try:
        rejected = corpus.reject(dest, path, kind)
    finally:
        CheckpointManager._restore_into_bunch = original
    assert set(rejected) - failures.keys() == {"duplicate-key", "truncated"}
    return {key: failures.get(key, "parse") for key in rejected}


def expected(fixed):
    """Simulate an empty 128-entry LRU without copying or normalizing keys."""
    cache = OrderedDict()
    hits = 0
    for row in fixed.iter_nodes():
        shard, offset = fixed.index[row.path]
        if (
            fixed.secrets[shard][offset] is not None
            or len(row.runtime) > 4096
            or json.loads(row.runtime).get("attempt_id") is not None
        ):
            continue
        if row.runtime in cache:
            cache.move_to_end(row.runtime)
            hits += 1
        else:
            cache[row.runtime] = None
            if len(cache) > 128:
                cache.popitem(last=False)
    return hits


def semantic(path, meter=None):
    doc = json.loads(path.read_bytes())
    assert datetime.fromisoformat(doc.pop("saved_at")).tzinfo is not None
    if meter is not None:
        doc["runtime"]["nodes"][corpus.ACTIVE]["meter_values"]["percent"] = meter
    canonical = json.dumps(doc, allow_nan=False, sort_keys=True, separators=(",", ":"))
    return sha256(canonical.encode()).digest()


def source(directory):
    manifest = json.loads((directory / "manifest.json").read_bytes())
    path = directory / "source.check"
    assert S_IMODE(path.stat().st_mode) == 0o600
    assert corpus.digest(path) == manifest["sha256"]
    return path, manifest


async def write(folder, dest, validation):
    path, manifest = source(folder)
    kind, leaves = manifest["kind"], manifest["leaves"]
    dest.mkdir(mode=0o700)
    registry, station_type, calls = corpus.registry_for(kind)
    observe(dest)
    with using_registry(registry):
        root = restore_checkpoint(path.read_bytes())
        scheduler = Scheduler(root)
        options = {}
        if "validation" in inspect.signature(CheckpointManager).parameters:
            options["validation"] = validation
        elif validation != "python":
            raise ValueError("writer lacks the requested validation mode")
        manager = corpus.PinnedManager(root, dest / "state.check", **options)
        manager.query_scheduler = scheduler
        rows = []
        try:
            for label, meter, output in (
                ("backup", 31, manager.backup_file),
                ("primary", 32, manager.checkpoint_file),
            ):
                if meter == 32:
                    root.find_node(corpus.ACTIVE).set_meter("percent", meter)
                fixed = scheduler.version_store.pin()
                before = calls.copy()
                hits = expected(fixed)
                assert len(fixed.index) == manifest["nodes"]
                assert (corpus.TYPE_ID in scheduler.version_store.registry._ids) == (
                    kind != "T1"
                )
                assert (type(root.find_node(corpus.STATION)) is station_type) == (
                    kind == "T3"
                )
                start = now()
                assert await manager.write_checkpoint_async()
                elapsed = now() - start
                assert fixed is manager.pinned and calls == before
                assert (manager._background_pool is not None) == (kind == "T1")
                rows.append(
                    dict(
                        source=label,
                        file=output.name,
                        elapsed_ns=elapsed,
                        lru_hits=hits,
                        nodes=len(fixed.index),
                        retained=fixed.retained_bytes,
                        digest=corpus.digest(manager.checkpoint_file),
                        bytes=manager.checkpoint_file.stat().st_size,
                    )
                )
        finally:
            if manager._background_pool is not None:
                await asyncio.to_thread(manager._background_pool.shutdown, wait=True)
            scheduler.query_service.close()
    samples = [
        json.loads(row) for row in (dest / "counts.jsonl").read_text().splitlines()
    ]
    for sample, row, meter in zip(samples, rows, (31, 32), strict=True):
        output = dest / row["file"]
        assert S_IMODE(output.stat().st_mode) == 0o600
        assert corpus.digest(output) == row["digest"]
        assert semantic(output) == semantic(path, meter)
        process = sample["pid"] != os.getpid()
        assert process == (kind == "T1") == bool(sample["transfer"])
        assert process or sample["tid"] != threading.get_native_id()
        assert sample["parsed_trees"] == 2 + len(list(corpus.layout(leaves)))
        active = validation if kind == "T1" else "python"
        hits = row["lru_hits"] if active == "reuse" else 0
        assert sample["validated_rows"] == row["nodes"] - hits
        row.update(validation=active, reused_rows=hits)
        row.update(sample, worker="process" if process else "thread")
    assert samples[0]["pid"] == samples[1]["pid"]
    assert corpus.digest(path) == manifest["sha256"]
    assert calls == (
        {
            key: 1
            for key in (
                "construct",
                "restore_runtime",
                "export_definition",
                "export_runtime",
            )
        }
        if kind == "T3"
        else {}
    )
    rejected = reject_bad_inputs(dest, path, kind) if leaves == 8 else {}
    return dict(rows=rows, rejected=rejected, hooks=calls)


def damaged_pair(manager, dest, rows):
    """Truncate both isolated copies and prove that no partial tree is installed."""
    for row in rows:
        original = dest / row["file"]
        assert corpus.digest(original) == row["digest"]
        with original.open("rb") as source:
            (manager.checkpoint_file.parent / row["file"]).write_bytes(source.read(64))
    try:
        manager.restore()
    except CheckpointRestoreError:
        assert not manager.bunch.flows and manager.restore_summary is None
    else:
        raise AssertionError("accepted two truncated files")
    return corpus.digest(manager.checkpoint_file)


async def read(folder, dest, selection):
    label = "backup" if selection == "fallback" else selection
    path, manifest = source(folder)
    kind, leaves = manifest["kind"], manifest["leaves"]
    record = json.loads((dest / "write.json").read_bytes())
    assert record["input"] == manifest["sha256"]
    (row,) = [r for r in record["rows"] if r["source"] == label]
    selected = dest / row["file"]
    assert row["digest"] == corpus.digest(selected)
    assert (
        S_IMODE(selected.stat().st_mode) == 0o600
        and selected.stat().st_size == row["bytes"]
    )
    meter = 31 if label == "backup" else 32
    assert semantic(selected) == semantic(path, meter)
    expected_secrets = json.loads(path.read_bytes())["secrets"]["job_passwords"]
    registry, station_type, calls = corpus.registry_for(kind)
    with using_registry(registry), tempfile.TemporaryDirectory(dir=dest) as temp:
        root = Bunch()
        scheduler = Scheduler(root)
        try:
            manager = CheckpointManager(root, Path(temp) / "state.check")
            manager.query_scheduler = scheduler
            if selection == "fallback":
                corrupt = damaged_pair(manager, dest, record["rows"])
                assert not calls
            copy = manager.backup_file if label == "backup" else manager.checkpoint_file
            copy.write_bytes(selected.read_bytes())
            assert corpus.digest(copy) == row["digest"]
            assert sum(p.is_file() for p in Path(temp).iterdir()) == (
                2 if selection == "fallback" else 1
            )
            start = now()
            assert manager.restore()
            elapsed = now() - start
            assert manager.restore_summary["source"] == label
            assert manager.restore_summary["in_flight_count"] == 2
            assert calls == (
                {"construct": 1, "restore_runtime": 1} if kind == "T3" else {}
            )
            corpus.check_tree(
                root,
                kind,
                leaves,
                station_type,
                meter,
                held=True,
                credentials=expected_secrets,
            )
            active = expected_secrets[corpus.ACTIVE]["attempt_id"]
            unknown = expected_secrets[corpus.UNKNOWN]["attempt_id"]
            try:
                scheduler.run_command_complete(
                    CompleteCommand(node_path=corpus.ACTIVE, attempt_id=unknown)
                )
            except AttemptMismatchError:
                pass
            else:
                raise AssertionError("wrong attempt accepted")
            slots = root.find_flow("suite").find_limit("slots")
            assert slots.value == 2
            await scheduler.run_command_init(
                InitCommand(
                    node_path=corpus.UNKNOWN, task_id="accepted", attempt_id=unknown
                )
            )
            assert root.find_node(corpus.UNKNOWN).submission_unknown_reason is None
            for key, attempt, left in (
                (corpus.ACTIVE, active, 1),
                (corpus.UNKNOWN, unknown, 0),
            ):
                scheduler.run_command_complete(
                    CompleteCommand(node_path=key, attempt_id=attempt)
                )
                assert slots.value == left and key not in slots.node_paths
            assert set(root.server_state.halt_causes) == {
                HaltCause.recovery,
                HaltCause.manual,
            }
            assert corpus.digest(path) == manifest["sha256"]
            assert corpus.digest(copy) == corpus.digest(selected) == row["digest"]
            if selection == "fallback":
                assert corpus.digest(manager.checkpoint_file) == corrupt
                assert all(
                    corpus.digest(dest / r["file"]) == r["digest"]
                    for r in record["rows"]
                )
        finally:
            scheduler.query_service.close()
    return dict(
        source=label,
        selection=selection,
        rejected_pair=selection == "fallback",
        bytes=row["bytes"],
        restore_ns=elapsed,
        held=True,
        reports=3,
        wrong=1,
        hooks=calls,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("write", "primary", "backup", "fallback"))
    parser.add_argument("fixture", type=Path)
    parser.add_argument("dest", type=Path)
    parser.add_argument("result", type=Path)
    parser.add_argument("--validation", choices=("python", "reuse"), default="python")
    args = parser.parse_args()
    if args.action != "write" and args.validation != "python":
        parser.error("validation mode only applies to the writer")
    if not __debug__:
        parser.error("require assertions")
    os.umask(0o077)
    configure(level="CRITICAL")
    _, manifest = source(args.fixture)
    result = asyncio.run(
        write(args.fixture, args.dest, args.validation)
        if args.action == "write"
        else read(args.fixture, args.dest, args.action)
    )
    result.update(
        kind=manifest["kind"],
        leaves=manifest["leaves"],
        input=manifest["sha256"],
        pid=os.getpid(),
        python=sys.version.split()[0],
        package=takler.__file__,
        native=takler_core_native.__file__,
        api=takler_core_native.SERVICE_API,
    )
    with args.result.open("x") as sink:
        print(json.dumps(result), file=sink)
    print(args.action, manifest["kind"], manifest["leaves"], "passed")


if __name__ == "__mp_main__" and sys.argv[1:2] == ["write"]:
    observe(Path(sys.argv[3]))
elif __name__ == "__main__":
    main()
