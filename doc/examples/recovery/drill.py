"""Run only against a new private, in-process fixture. No address or state arguments."""

import argparse
import asyncio
import getpass
from hashlib import sha256
import json
from pathlib import Path
import secrets
import sys
from tempfile import TemporaryDirectory
import time
from uuid import uuid4

from takler.client.service_client import TaklerServiceClient
from takler.server import TaklerServer
from takler.server.connect_config import ConnectConfig


def private(path, data):
    with path.open("x") as f:
        path.chmod(0o600)
        f.write(data)
    return str(path)


def inventory(directory, fenced):
    # This fixture never starts a flow. Only its isolated test executor has
    # this empty history. Never synthesize a receipt for an existing service.
    data = dict(
        format=1,
        source="local",
        scope="isolated-demo",
        submitter="demo",
        boot_id=Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
        fenced=fenced,
        first=1,
        through=0,
        pages=[dict(number=1, last=True, rows=[])],
    )
    raw = json.dumps(data, sort_keys=True, separators=(",", ":")).encode()
    data.update(
        revision=sha256(raw).hexdigest(),
        observed_ns=time.clock_gettime_ns(time.CLOCK_BOOTTIME),
        utc_ns=time.time_ns(),
    )
    return private(directory / "receipts", json.dumps(data))


async def verify(server, secret, fenced):
    client = TaklerServiceClient(
        host="127.0.0.1",
        port=server.port,
        secret_file=secret,
        retry_window=0,
        single_timeout=5,
    )
    api = client.recovery
    call = asyncio.to_thread
    try:
        assert (await call(api.capabilities)).access == "operator"
        assert (await call(client.server_resume)).flag == 33
        view = await call(api.inspect)
        assert not view.approved and not view.next_cursor and not view.total
        if not fenced:
            assert "submitter_unfenced" in view.issues and view.unresolved
            assert server.bunch.recovery_held
            print("BLOCKED submitter_unfenced")
            return
        assert not view.unresolved and not view.issues
        request = str(uuid4())
        decision = await call(
            api.confirm,
            session=view.session,
            revision=view.revision,
            manifest=view.manifest,
            evidence=view.evidence,
            operation=request,
        )
        assert decision.verified and decision.phase == "approved"
        assert await call(api.operation, request) == decision
        assert (await call(api.inspect)).approved and server.bunch.recovery_held
        assert (await call(client.server_resume)).flag == 0
        assert not server.bunch.recovery_held
        print("RESUMED verified")
    finally:
        client.close_channel()


async def exercise(directory, fenced):
    state = directory / "checkpoint"
    secret = private(directory / "operator", secrets.token_hex(32))
    config = ConnectConfig(
        server={"address": {"hostname": "localhost", "ip": "127.0.0.1", "port": "0"}},
        security={
            "auth_mode": "enabled",
            "operator_secret_file": secret,
            "operator_whitelist_file": private(directory / "users", getpass.getuser()),
        },
        recovery={
            "receipt_file": inventory(directory, fenced),
            "scope": "isolated-demo",
            "submitter": "demo",
        },
    )

    def server(digest=None):
        return TaklerServer(
            host="127.0.0.1",
            bind_host="127.0.0.1",
            port=0,
            connect_config=config,
            checkpoint_file=state,
            expect_recovery=digest is not None,
            expected_sha256=digest,
        )

    async with server() as seed:
        seed.add_flow("unstarted").add_task("example")
    assert seed.shutdown_checkpoint_ok and state.is_file()
    digest = sha256(state.read_bytes()).hexdigest()
    async with server(digest) as recovered:
        assert recovered.bunch.recovery_held
        await verify(recovered, secret, fenced)
    assert recovered.shutdown_checkpoint_ok


if __name__ == "__main__":
    if not __debug__ or not sys.platform.startswith("linux"):
        raise SystemExit("Use Linux and enable assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--blocked", action="store_true", help="Simulate an unfenced submitter"
    )
    args = parser.parse_args()
    with TemporaryDirectory() as root:
        asyncio.run(exercise(Path(root), not args.blocked))
