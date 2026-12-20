"""Compare the optional within-save decoder with a fresh full stream."""

import asyncio
from collections import Counter
from dataclasses import replace
from datetime import timedelta
from io import StringIO
import json
from pathlib import Path
from runpy import run_path
from types import SimpleNamespace

import pytest
from hypothesis import given, settings, strategies as st
from pydantic import ValidationError

from takler.core import Bunch
from takler.schema.definition import DefinitionError, DefinitionModel
from takler.serialization import version
from takler.serialization.checkpoint import restore_checkpoint
from takler.serialization.registry import builtin_registry, using_registry
from takler.server.checkpoint import CheckpointManager, CheckpointTrace
from takler.server.scheduler import Scheduler

corpus = SimpleNamespace(
    **run_path(
        str(Path(__file__).resolve().parents[3] / "scripts" / "checkpoint_corpus.py")
    )
)


def write(fixed, policy="reuse", registry=None):
    out = StringIO()
    try:
        fixed.checkpoint_stream(out.write, registry=registry, validation=policy)
    except Exception:
        assert not out.getvalue()
        raise
    return out.getvalue()


def identical(fixed, registry=None):
    full = write(fixed, "python", registry)
    assert write(fixed, registry=registry) == full
    return full


def tasks(count):
    root = Bunch()
    flow = root.add_flow("f")
    for i in range(count):
        flow.add_task(f"n{i}")
    flow.begin()
    scheduler = Scheduler(root)
    try:
        return scheduler.version_store.pin()
    finally:
        scheduler.query_service.close()


def rewrite(fixed, updates):
    rows = [list(q) for q in fixed.nodes]
    for path, fields in updates.items():
        i, j = fixed.index[path]
        rows[i][j] = replace(rows[i][j], **fields)
    return replace(fixed, nodes=tuple(tuple(q) for q in rows))


@pytest.fixture
def decoded(monkeypatch):
    counts = Counter()
    original = version.NodeRuntime.model_validate_json

    def observe(cls, data, **kwargs):
        counts[data] += 1
        return original(data, **kwargs)

    monkeypatch.setattr(
        version.NodeRuntime, "model_validate_json", classmethod(observe)
    )
    return counts


def test_registration_and_each_new_save_force_revalidation(decoded):
    fixed = tasks(10)
    # Ignore validation while capturing the inputs to the stream.
    decoded.clear()
    raw = fixed.node("/f/n0").runtime
    registry = builtin_registry()
    first = write(fixed, registry=registry)
    assert decoded[raw] == 1
    assert write(fixed, registry=registry) == first
    assert decoded[raw] == 2
    # Even a local type with no instances disables reuse before validation.
    other, _, calls = corpus.registry_for("T2")
    registry.register(other.by_id(corpus.TYPE_ID))
    assert write(fixed, registry=registry) == first
    assert decoded[raw] == 12 and not calls
    assert write(fixed, "python") == first
    assert decoded[raw] == 22


def test_only_exact_bytes_fit_and_lru_eviction_is_bounded(decoded):
    fixed = tasks(134)
    decoded.clear()
    raw = fixed.node("/f/n0").runtime
    spaced = raw + b" "
    at = raw.ljust(4096)
    over = raw.ljust(4097)
    inputs = (
        [raw, spaced, at, at, over, over]
        + [raw + b" " * i for i in range(2, 129)]
        + [raw]
    )
    assert len(inputs) == 134
    fixed = rewrite(
        fixed, {f"/f/n{i}": dict(runtime=data) for i, data in enumerate(inputs)}
    )
    result = write(fixed)
    assert (decoded[raw], decoded[spaced], decoded[at], decoded[over]) == (2, 1, 1, 2)
    assert result == write(fixed, "python")


def test_128th_key_still_fits_and_access_refreshes_recency(decoded):
    fixed = tasks(132)
    raw = fixed.node("/f/n0").runtime
    keys = [raw + b" " * i for i in range(129)]
    inputs = keys[:128] + [keys[0], keys[128], keys[1], keys[0]]
    varied = rewrite(fixed, {f"/f/n{i}": dict(runtime=b) for i, b in enumerate(inputs)})
    decoded.clear()
    result = write(varied)
    assert decoded[keys[0]] == 1 and decoded[keys[1]] == 2
    assert result == write(varied, "python")


def test_repeated_attempt_identifiers_are_never_cached(decoded):
    fixed = tasks(2)
    data = json.loads(fixed.node("/f/n0").runtime)
    data.update(
        try_no=1,
        attempt_id="00000000-0000-4000-8000-000000000001",
        definition_generation="00000000-0000-4000-8000-000000000002",
    )
    raw = json.dumps(data).encode()
    damaged = rewrite(fixed, {f"/f/n{i}": dict(runtime=raw) for i in range(2)})
    for policy in ("python", "reuse"):
        decoded.clear()
        with pytest.raises(DefinitionError, match="invalid_runtime"):
            write(damaged, policy)
        # Both rows were parsed independently before the generation mismatch.
        assert decoded[raw] == 2


def test_reused_task_bytes_still_check_distinct_definitions_and_secrets():
    fixed = tasks(3)
    identical(fixed)
    last = "/f/n2"
    node = fixed.node(last)
    definition = json.loads(node.definition)
    definition["events"] = [{"name": "unmatched"}]
    wrong_definition = rewrite(
        fixed, {last: dict(definition=json.dumps(definition).encode())}
    )
    table = [list(q) for q in fixed.secrets]
    i, j = fixed.index[last]
    table[i][j] = (
        b'{"attempt_id":"00000000-0000-4000-8000-000000000001","password":"orphan"}'
    )
    orphan = replace(fixed, secrets=tuple(tuple(q) for q in table))
    for bad in (wrong_definition, orphan):
        with pytest.raises(DefinitionError) as full:
            write(bad, "python")
        with pytest.raises(DefinitionError) as opt:
            write(bad)
        assert full.value.code == opt.value.code
    assert identical(fixed)


def test_definition_revision_calendar_and_runtime_values_remain_local():
    registry, _, _ = corpus.registry_for("T1")
    with using_registry(registry):
        root = corpus.source("T1", 8, None)
        scheduler = Scheduler(root)
        try:
            before = scheduler.version_store.pin()
            original = identical(before)
            root.find_node(corpus.ACTIVE).set_meter("percent", 44)
            flow = root.find_flow("suite")
            flow.calendar.flow_time = corpus.CLOCK + timedelta(hours=1)
            scheduler.notify_query_change("/suite", "runtime")
            root.find_node(corpus.FAMILY + "/daily").add_parameter("NEW", "value")
            after = scheduler.version_store.pin()
            current = identical(after)
            assert after.state_version > before.state_version
            doc = json.loads(current)
            assert (
                doc["runtime"]["nodes"][corpus.ACTIVE]["meter_values"]["percent"] == 44
            )
            assert (
                restore_checkpoint(doc)
                .find_node(corpus.FAMILY + "/daily")
                .find_parameter("NEW")
                .value
                == "value"
            )
            assert (
                doc["runtime"]["nodes"]["/suite"]["calendar"]
                != json.loads(original)["runtime"]["nodes"]["/suite"]["calendar"]
            )
            assert original == identical(before)
        finally:
            scheduler.query_service.close()


def test_extension_schema_changes_fail_before_output_without_rerunning_codecs():
    registry, station_type, calls = corpus.registry_for("T3")
    with using_registry(registry):
        root = corpus.source("T3", 8, station_type)
        scheduler = Scheduler(root)
        try:
            fixed = scheduler.version_store.pin()
            before = calls.copy()
            text = identical(fixed, registry)
            data = json.loads(text)
            assert (
                data["runtime"]["nodes"][corpus.STATION]["runtime_data"]["readings"]
                == corpus.NESTED
            )
            assert calls == before
            entry = registry.by_id(corpus.TYPE_ID)

            class Changed(DefinitionModel):
                readings: str

            for alternate in (
                replace(entry, runtime_schema=Changed),
                replace(entry, definition_schema=Changed),
                replace(entry, restore_runtime=None),
                replace(entry, secret_fields=frozenset({"readings"})),
                None,
            ):
                fresh = builtin_registry()
                if alternate:
                    fresh.register(alternate)
                with pytest.raises((DefinitionError, ValidationError)) as baseline:
                    write(fixed, "python", fresh)
                with pytest.raises(type(baseline.value)) as candidate:
                    write(fixed, "reuse", fresh)
                assert getattr(candidate.value, "code", None) == getattr(
                    baseline.value, "code", None
                )
                assert calls == before
            assert identical(fixed, registry) == text and calls == before
        finally:
            scheduler.query_service.close()


@settings(max_examples=24, deadline=None)
@given(st.lists(st.integers(0, 4), min_size=2, max_size=20))
def test_equivalent_runtime_spellings_preserve_exact_output(padding):
    fixed = tasks(len(padding))
    raw = fixed.node("/f/n0").runtime
    varied = rewrite(
        fixed, {f"/f/n{i}": dict(runtime=raw + b" " * n) for i, n in enumerate(padding)}
    )
    assert json.loads(identical(varied)) == json.loads(write(fixed, "python"))


@pytest.mark.parametrize("registered", [True, False])
def test_failed_preparation_stops_at_the_selected_decoder(
    tmp_path, monkeypatch, registered
):
    kind = "T3" if registered else "T1"
    registry, station, calls = corpus.registry_for(kind)
    with using_registry(registry):
        root = corpus.source(kind, 8, station)
        scheduler = Scheduler(root)
        trace = CheckpointTrace("failure")
        m = CheckpointManager(root, tmp_path / "state", validation="reuse", trace=trace)
        m.query_scheduler = scheduler
        try:
            assert m.write_checkpoint()
            before = m.checkpoint_file.read_bytes()
            frozen = scheduler.version_store.pin()
            counts = calls.copy()
            if registered:
                schema = registry.by_id(corpus.TYPE_ID).runtime_schema

                def fail(cls, value, **kwargs):
                    calls["check"] += 1
                    raise RuntimeError("codec failure")

                monkeypatch.setattr(schema, "model_validate", classmethod(fail))
                counts["check"] += 1
            else:
                # Damage one of two originally identical records.
                bad = rewrite(frozen, {"/batch000/task0001": {"runtime": b"{}"}})
                monkeypatch.setattr(scheduler.version_store, "pin", lambda: bad)
            assert not asyncio.run(m.write_checkpoint_async())
            assert calls == counts and m.checkpoint_failure_reason
            assert (
                m.checkpoint_file.read_bytes() == before and not m.backup_file.exists()
            )
            assert not m._temporary_fds and not m._background_reserved
            stages = [q["stage"] for q in trace.events if q["sequence"] == 2]
            assert stages.count("prepare") == stages.count("runtime") == 1
            assert ("thread_submit" in stages) == registered
            assert "published" not in stages and "encode_definitions" not in stages
        finally:
            if m._background_pool:
                m._background_pool.shutdown()
            scheduler.query_service.close()
