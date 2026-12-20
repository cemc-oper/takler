"""Startup intent and the identity of the bytes chosen for R01-R03, R16-R18."""

import asyncio
from hashlib import sha256
import json
import os
from unittest.mock import AsyncMock

import pytest
from typer.testing import CliRunner

from takler.core import Bunch
from takler.server import TaklerServer, cli
from takler.server.checkpoint import CheckpointManager, CheckpointRestoreError
from takler.server.connect_config import CheckpointSettings, ConnectConfig


def make_config(path, **fields):
    return ConnectConfig(
        server={
            "address": {"hostname": "localhost", "ip": "127.0.0.1", "port": "9111"}
        },
        checkpoint={"file": str(path), **fields},
    )


def write_sample(path):
    server = TaklerServer(checkpoint_file=path, host="localhost", port=9111)
    try:
        flow = server.add_flow("demo")
        flow.add_task("x")
        flow.begin()
        assert server.checkpoint_manager.write_checkpoint()
        return path.read_bytes()
    finally:
        server.scheduler.query_service.close()


@pytest.mark.parametrize("value", ["false", 1, 0, [], "yes"])
def test_expectation_requires_a_boolean(value):
    with pytest.raises(ValueError):
        CheckpointSettings(expect_recovery=value)
    with pytest.raises(ValueError):
        CheckpointManager(Bunch(), expect_recovery=value)


def test_config_and_cli_precedence(tmp_path, monkeypatch):
    path = tmp_path / "state"
    config = make_config(path, expect_recovery=True)
    assert CheckpointManager(Bunch(), connect_config=config).expect_recovery
    assert not CheckpointManager(
        Bunch(), connect_config=config, expect_recovery=False
    ).expect_recovery
    pin = "f" * 64
    config = make_config(path, expected_sha256=pin)
    assert CheckpointManager(Bunch(), connect_config=config).expect_recovery
    with pytest.raises(ValueError):
        CheckpointManager(Bunch(), expected_sha256="invalid")
    captured = []
    monkeypatch.setattr(cli, "serve_forever", captured.append)
    monkeypatch.setattr(
        cli, "resolve_connect_config", lambda _: make_config(path, expect_recovery=True)
    )
    for args in ([], ["--expect-recovery", "--checkpoint-sha256", pin]):
        result = CliRunner().invoke(cli.app, args)
        assert result.exit_code == 0, result.output
        server = captured.pop()
        try:
            manager = server.checkpoint_manager
            assert manager.expect_recovery
            assert manager.expected_sha256 == (pin if args else None)
        finally:
            server.scheduler.query_service.close()


@pytest.mark.parametrize(
    "case",
    [
        "absent",
        "wrong_mount",
        "both_bad",
        "ops",
        "pending",
        "wrong_pin",
        "fifo",
        "symlink",
    ],
)
def test_failure_precedes_scheduler_listeners_and_final_save(tmp_path, case):
    path = tmp_path / "state"
    opts = dict(expect_recovery=True)
    if case == "wrong_mount":
        path = tmp_path / "absent" / "state"
    elif case == "both_bad":
        path.write_text("bad")
        path.with_suffix(".b").write_text("bad")
    elif case in ("ops", "pending"):
        opts.clear()
        path.with_suffix(".ops" if case == "ops" else ".ops.pending").touch()
    elif case == "wrong_pin":
        write_sample(path)
        opts = dict(expected_sha256="0" * 64)
    elif case == "fifo":
        if not hasattr(os, "mkfifo"):
            pytest.skip("requires FIFO")
        os.mkfifo(path)
    elif case == "symlink":
        if not hasattr(os, "O_NOFOLLOW"):
            pytest.skip("requires O_NOFOLLOW")
        write_sample(tmp_path / "other")
        path.symlink_to("other")

    def contents():
        return {
            p.name: p.read_bytes() if p.is_file() else None for p in tmp_path.iterdir()
        }

    before = contents()
    server = TaklerServer(checkpoint_file=path, **opts)
    server.scheduler.start = AsyncMock()
    server.grpc_transport.start = AsyncMock()
    server.checkpoint_manager.start = AsyncMock()
    server.checkpoint_manager.stop = AsyncMock()

    async def start():
        try:
            with pytest.raises(
                CheckpointRestoreError, match="no valid primary or backup"
            ):
                await server.start()
        finally:
            await server.stop()

    try:
        asyncio.run(start())
        server.scheduler.start.assert_not_called()
        server.grpc_transport.start.assert_not_called()
        server.checkpoint_manager.start.assert_not_called()
        server.checkpoint_manager.stop.assert_not_called()
        assert contents() == before
        assert server.checkpoint_manager.recovery_source is None
    finally:
        server.scheduler.query_service.close()


@pytest.mark.parametrize(
    "reason", ["primary", "primary_absent", "primary_invalid", "primary_mismatch"]
)
def test_backup_selection_hashes_original_bytes_once(tmp_path, reason, monkeypatch):
    path = tmp_path / "state"
    backup = path.with_suffix(".b")
    original = write_sample(path)
    raw = original + b"\r\n"
    expected = sha256(raw).hexdigest()
    selected = path if reason == "primary" else backup
    selected.write_bytes(raw)
    if reason == "primary_invalid":
        path.write_bytes(b"{invalid")
    elif reason == "primary_absent":
        path.unlink()
    manager = CheckpointManager(Bunch(), path, expected_sha256=expected)
    saved = manager._restore_into_bunch

    def race(tree):
        selected.write_bytes(b"replaced")
        return saved(tree)

    monkeypatch.setattr(manager, "_restore_into_bunch", race)
    assert manager.restore()
    source = manager.recovery_source
    assert source.source == ("primary" if selected == path else "backup")
    assert source.reason == reason and source.sha256 == expected
    assert source.saved_at == json.loads(raw)["saved_at"]
    assert manager.restore_summary["in_flight_count"] == 0
    assert manager.restore_summary["effective_status"] == "halted"
    assert "sha256" not in manager.restore_summary
    assert selected.read_bytes() == b"replaced"
    selected.write_bytes(raw)
    another = CheckpointManager(Bunch(), path, expected_sha256=expected)
    assert another.restore() and another.recovery_source.session != source.session
    assert selected.read_bytes() == raw


def test_isolated_first_start_is_distinct(tmp_path):
    manager = CheckpointManager(Bunch(), tmp_path / "fresh")
    assert not manager.restore()
    assert manager.restore_summary is None and manager.recovery_source is None
    assert manager.bunch.server_state.status.value == "running"
