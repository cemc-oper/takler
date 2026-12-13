"""Run disposable old/new/old service processes in sequence on one loopback port."""

import argparse
import hashlib
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import tempfile
import time


def pair(root):
    return {
        file: hashlib.sha256((root / file).read_bytes()).digest()
        for file in ("state.check", "state.check.b")
    }


def freeze(root, folder):
    folder.mkdir(mode=0o700)
    for name in pair(root):
        shutil.copyfile(root / name, folder / name)
    assert pair(root) == pair(folder)


def run_worker(python, root, port, stage, backend="python"):
    log = root / f"{stage}.log"
    command = [
        str(python),
        "-I",
        "-B",
        str(Path(__file__).with_name("worker.py").resolve()),
        str(root),
        str(port),
        stage,
        backend,
    ]
    with (
        log.open("x") as output,
        subprocess.Popen(
            command, stdout=output, stderr=subprocess.STDOUT, cwd=root
        ) as child,
    ):
        try:
            if stage == "crash":
                deadline = time.monotonic() + 30
                while not (root / "kill-ready").exists():
                    if child.poll() is not None or time.monotonic() > deadline:
                        raise RuntimeError(f"Missing crash barrier in {log}")
                    time.sleep(0.02)
                child.kill()
                assert child.wait(timeout=10) == -signal.SIGKILL
            elif child.wait(timeout=50) != 0:
                raise RuntimeError(f"Failed service check, see {log}")
        finally:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=10)
    with socket.socket() as probe:
        probe.settimeout(1)
        assert probe.connect_ex(("127.0.0.1", port)) != 0
    assert len((root / "started").read_text().splitlines()) == 1
    print("PASS", root.name, stage, backend, flush=True)


def bidirectional(old, new, work):
    """Both services write an identical mixture and consume the other's v3 file."""
    for src, writer, dst, reader in (
        ("python", old, "rust", new),
        ("rust", new, "python", old),
    ):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        root = work / f"{src}-to-{dst}"
        root.mkdir(mode=0o700)
        run_worker(writer, root, port, "seed", src)
        freeze(root, root / "seeded")
        run_worker(reader, root, port, "restore-before", dst)
        assert pair(root)["state.check"] != pair(root / "seeded")["state.check"]
        run_worker(writer, root, port, "verify", src)


def rehearse(old, new, work):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    for phase in ("before", "written", "crash", "failed", "damage"):
        root = work / phase
        root.mkdir(mode=0o700)
        run_worker(old, root, port, "seed")
        freeze(root, root / "frozen")
        if phase in {"before", "damage"}:
            stage = root / "staging"
            freeze(root, stage)
        if phase == "damage":
            (stage / "state.check").write_bytes(b"damaged primary")
            run_worker(new, root, port, "backup", "rust")
            assert (
                pair(stage)["state.check.b"] == pair(root / "frozen")["state.check.b"]
            )
            (stage / "state.check").write_bytes(b"damaged primary")
            (stage / "state.check.b").write_bytes(b"damaged backup")
            invalid = pair(stage)
            run_worker(new, root, port, "corrupt", "rust")
            assert pair(stage) == invalid
            assert pair(root) == pair(root / "frozen")
            continue
        latest = root / "frozen"
        if phase == "failed":
            # Include a newer durable change so reverting to the original pair
            # would lose an acknowledged transition before the failed save.
            run_worker(new, root, port, "persisted", "rust")
            assert pair(root)["state.check"] != pair(latest)["state.check"]
            assert pair(root)["state.check.b"] == pair(latest)["state.check"]
            latest = root / "latest"
            freeze(root, latest)
        run_worker(new, root, port, phase, "rust")
        if phase == "written":
            assert pair(root)["state.check"] != pair(latest)["state.check"]
        else:
            assert pair(root) == pair(latest)
        freeze(root, root / "rollback")
        run_worker(old, root, port, "restore-" + phase)
        run_worker(old, root, port, "verify")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--bidirectional", action="store_true")
    args = parser.parse_args()
    if not __debug__:
        raise RuntimeError("the rehearsal requires assertions")
    os.umask(0o077)
    dist = args.directory.resolve()
    work = Path(tempfile.mkdtemp(dir=dist, prefix="rehearsal."))
    print("Evidence", work, flush=True)
    old = dist / "env/bin/python"
    target = work / "candidate"
    new = target / "bin/python"
    subprocess.run(
        ["uv", "venv", "--offline", "--python", str(old), str(target)], check=True
    )
    subprocess.run(
        [
            "uv",
            "pip",
            "install",
            "--offline",
            "--python",
            str(new),
            "-r",
            str(dist.parent / "runtime.txt"),
            *map(str, (dist.parent / "candidate").glob("takler-*.whl")),
            *map(str, (dist / "candidate").glob("*.whl")),
        ],
        check=True,
    )
    if args.bidirectional:
        bidirectional(old, new, work)
    else:
        rehearse(old, new, work)
