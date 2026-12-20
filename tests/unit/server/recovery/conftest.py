"""Owner-only local evidence and two definitions sharing one quota."""

import asyncio
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
import time
from uuid import uuid4

import pytest

from takler.server import TaklerServer
from takler.server.connect_config import ConnectConfig


def checksum(obj):
    return sha256(
        json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


class Fixture:
    def __init__(self, root):
        self.root = root
        self.path = root / "state"
        self.file = root / "journal"
        self.boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        self.ticket = str(uuid4())
        self.servers = []
        self.process = None
        self.rows = []
        self.config = ConnectConfig(
            server={
                "address": {"hostname": "localhost", "ip": "127.0.0.1", "port": "9111"}
            },
            recovery={
                "receipt_file": str(self.file),
                "submitter": "executor",
                "scope": "cycle-00Z/1",
            },
        )

    def enable_cancellation(self):
        directory = self.root / "controlled"
        directory.mkdir(mode=0o700)
        self.config.recovery = self.config.recovery.model_copy(
            update=dict(cancel_directory=str(directory))
        )
        return self.config.recovery

    def new(self):
        server = TaklerServer(checkpoint_file=self.path, connect_config=self.config)
        self.servers.append(server)
        return server

    def seed(self, state="active", *, with_task=True, live=False, shell=False):
        server = self.new()
        if live:
            assert not server.checkpoint_manager.restore()
        owner = server.add_flow("f")
        owner.add_limit("work", 1)
        other = server.add_flow("other")
        other.add_task("wait").add_in_limit("work", node_path="/f")
        if with_task:
            if shell:
                from takler.tasks.shell import ShellScriptTask

                owner.add_parameter("TAKLER_HOME", str(self.root))
                a = owner.add_task(ShellScriptTask("a"))
            else:
                a = owner.add_task("a")
            a.add_in_limit("work")
            a.add_event("ready")
            a.add_meter("level", 0, 10)
        owner.add_task("b").add_in_limit("work")
        other.begin()
        owner.begin()
        self.gen = owner.definition_generation
        if live:
            assert server.checkpoint_manager.write_checkpoint()
            self.queued = self.path.read_bytes()
        self.attempt = str(uuid4())
        if with_task and state != "queued":
            a.run()
            self.attempt = a.attempt_id
            if state == "unknown":
                a.mark_submission_unknown("lost response")
            elif state != "submitted":
                self.spawn()
                a.init(self.job)
                if state == "complete":
                    a.complete()
        assert server.checkpoint_manager.write_checkpoint()
        self.raw = self.path.read_bytes()
        if live:
            self.server = server
            self.manager = server.checkpoint_manager
            return self.attach()
        return self.restart()

    def restart(self):
        self.server = self.new()
        self.manager = self.server.checkpoint_manager
        assert self.manager.restore()
        return self.attach()

    def attach(self):
        self.server.bunch._native_tree.flush()
        scheduler = self.server.scheduler
        scheduler.version_store.rebuild(state_version=scheduler.query_changes.revision)
        self.a = self.server.bunch.find_node("/f/a")
        self.limit = self.server.bunch.find_flow("f").find_limit("work")
        return self.server

    def spawn(self, *, managed=False, code=0):
        if self.process is not None:
            return
        self.process = subprocess.Popen(
            [
                sys.executable,
                "-IB",
                "-c",
                f"import sys; sys.stdin.read(); sys.exit({code})",
            ],
            stdin=subprocess.PIPE,
            start_new_session=managed,
        )
        self.job = str(self.process.pid)
        stat = Path(f"/proc/{self.job}/stat").read_text()
        self.unit = f"{self.boot}:{self.job}:{stat[stat.rfind(')') + 2 :].split()[19]}"

    def end(self):
        if self.process is not None:
            self.process.stdin.close()
            self.process.wait(timeout=5)

    def add(self, *events, **overrides):
        for event in events:
            accepted = event not in ("intent", "not_started")
            if accepted:
                self.spawn()
            item = dict(
                seq=len(self.rows) + 1,
                path="/f/a",
                generation=self.gen,
                attempt=self.attempt,
                ticket=self.ticket,
                event=event,
                job=self.job if accepted else "",
                unit=self.unit if accepted else "",
                operation="",
                proof=checksum([event, len(self.rows)]),
            )
            self.rows.append(dict(item, **overrides))

    def publish(self, **changes):
        data = dict(
            format=1,
            source="local",
            scope="cycle-00Z/1",
            submitter="executor",
            boot_id=self.boot,
            fenced=True,
            first=1,
            through=len(self.rows),
            pages=[dict(number=1, last=True, rows=self.rows)],
        )
        data.update(changes)
        data.update(
            revision=checksum(data),
            observed_ns=time.clock_gettime_ns(time.CLOCK_BOOTTIME),
            utc_ns=time.time_ns(),
        )
        self.file.write_text(json.dumps(data))
        self.file.chmod(0o600)
        return data

    def inspect(self):
        return asyncio.run(self.manager.inspect_recovery())

    def close(self):
        self.end()
        for server in self.servers:
            if pool := server.checkpoint_manager._background_pool:
                pool.shutdown(wait=True, cancel_futures=True)
            server.scheduler.query_service.close()


@pytest.fixture
def lab(tmp_path):
    if not sys.platform.startswith("linux"):
        pytest.skip("Linux receipt source")
    tmp_path.chmod(0o700)
    fixture = Fixture(tmp_path)
    try:
        yield fixture
    finally:
        fixture.close()
