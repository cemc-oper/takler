"""Probe client migrations and damaged bindings against an independent service."""

import asyncio
from hashlib import sha256
from importlib.util import find_spec
import json
from pathlib import Path
import runpy
import shutil
import subprocess
import sys

HOST = "127.0.0.1"
TASKS = tuple(f"task-{i:04d}" for i in range(2050))
EXPECTED = ("/", "/migration", *(f"/migration/{name}" for name in TASKS))
CORE = "takler_core_native"
OLD = "takler_summary_kernel"


def damage(mode):
    from importlib.machinery import SourceFileLoader

    if mode in ("ImportError", "OSError"):
        assert find_spec(CORE) and find_spec(OLD) and CORE not in sys.modules
        error = ImportError if mode == "ImportError" else OSError
        # The package remains discoverable. Fail the actual import in this
        # disposable process, including the independent installation probe.
        load = SourceFileLoader.exec_module

        def broken(loader, module):
            if module.__name__ == CORE:
                raise error("probe load failure")
            return load(loader, module)

        SourceFileLoader.exec_module = broken
    elif mode == "legacy-api":
        import takler_summary_kernel as legacy

        legacy.API_VERSION = -1
    elif mode in (
        "service-api",
        "service-method",
        "summary-api",
        "summary-method",
        "no-summary",
    ):
        import takler_core_native as core

        assert core.API_VERSION == 1
        if mode == "service-api":
            core.SERVICE_API = -1
        elif mode == "service-method":
            del core.delta_paths
        elif mode == "summary-api":
            core.SUMMARY_API = -1
        elif mode == "no-summary":
            del core.SUMMARY_API
        else:
            del core.summary.Kernel


def check_pair(dist, mode):
    builder = runpy.run_path("scripts/build_wheels.py")
    expected = json.loads((dist / "manifest.json").read_text())["packages"]
    if mode == "binary":
        expected[CORE]["library_sha256"] = "0" * 64
    try:
        actual = builder["inspect_install"](["takler", CORE])
        for name, fields in actual.items():
            if any(expected[name].get(key) != value for key, value in fields.items()):
                raise ValueError(f"Wrong installed artifact for {name}")
    except (ValueError, RuntimeError, ImportError, OSError) as exc:
        assert mode not in ("paired", "reinstalled")
        return str(exc)
    assert mode in ("paired", "reinstalled")
    return "paired"


async def probe(work, dist, port, case, mode, receiver, service):
    if mode == "shadow":
        sys.path.insert(0, str(Path("src").resolve()))
    from takler.client.service_client import TaklerServiceClient
    from takler.server import TaklerServer

    damage(mode)
    client = TaklerServiceClient(host=HOST, port=port, retry_window=0)
    try:
        client.start()
        snapshot = client.run_query_snapshot()
        assert snapshot.ordered_paths == EXPECTED
        usage = client.query_client._last_summary
        assert usage.source == receiver and usage.fallback_pages == 0
        assert usage.python_pages + usage.native_pages >= 2
        assert not (usage.python_pages if receiver != "python" else usage.native_pages)
        if receiver != "standalone" and mode != "legacy-api":
            assert OLD not in sys.modules
    finally:
        client.close_channel()
    checkpoint = work / f"{case}-{mode}.check"
    try:
        server = TaklerServer(
            host=HOST, bind_host=HOST, port=0, checkpoint_file=checkpoint
        )
    except RuntimeError as exc:
        assert service == "reject" and not checkpoint.exists()
        assert "takler[server]" in str(exc)
        if mode in ("ImportError", "OSError"):
            assert type(exc.__cause__).__name__ == mode
            assert str(exc.__cause__) == "probe load failure"
        status = str(exc)
    else:
        assert service == "start"
        async with server:
            status = server.scheduler.core_backend.state_owner
            assert status == "takler_core_native.LiveCore"
        assert server.shutdown_checkpoint_ok
    pair = check_pair(dist, mode) if find_spec(CORE) else "no Core"
    print(
        "TRANSITION",
        json.dumps(
            dict(
                case=case,
                mode=mode,
                receiver=usage._asdict(),
                service=service,
                status=status,
                pairing=pair,
                paths=sha256(json.dumps(snapshot.ordered_paths).encode()).hexdigest(),
            )
        ),
    )


def transitions(work, dist, old, port):
    def wheel(folder, name):
        (path,) = folder.glob(f"{name}-*.whl")
        return path

    def run(*args):
        subprocess.run(args, check=True, timeout=90)

    def install(*wheels):
        run(
            "uv",
            "pip",
            "install",
            "--offline",
            "--python",
            python,
            "--no-deps",
            "--reinstall",
            *wheels,
        )

    def test(case, mode, receiver="python", service="reject"):
        run(
            python,
            "-IB",
            __file__,
            "probe",
            work,
            dist,
            str(port),
            case,
            mode,
            receiver,
            service,
        )

    for case in ("U01", "U02", "U03"):
        target = work / case
        run("uv", "venv", "--offline", "--python", sys.executable, target)
        python = target / "bin/python"
        wheels = [wheel(old, "takler")]
        if case != "U01":
            wheels.append(wheel(old, OLD))
        if case == "U03":
            wheels.append(wheel(old, CORE))
        run(
            "uv",
            "pip",
            "install",
            "--offline",
            "--python",
            python,
            "-r",
            dist.parent / "runtime.txt",
            *wheels,
        )
        install(wheel(dist, "takler"))
        if case == "U01":
            test(case, "clean")
        elif case == "U02":
            test(case, "retained", "standalone")
            test("N06", "legacy-api")
            run("uv", "pip", "uninstall", "--python", python, OLD)
            test(case, "removed")
        else:
            test("N05", "s5-core", service="start")
            install(wheel(dist, CORE))
            test(case, "paired", "combined", "start")
            for mode in ("service-api", "service-method"):
                test("N02", mode, "combined")
            for mode in ("summary-api", "no-summary", "summary-method"):
                test("N03", mode, service="start")
            for mode in ("ImportError", "OSError"):
                test("N04", mode)
            for mode in ("binary", "shadow"):
                test("N05", mode, "combined", "start")
            run("uv", "pip", "uninstall", "--python", python, OLD)
            test(case, "reinstalled", "combined", "start")
            run("uv", "pip", "uninstall", "--python", python, CORE)
            test("U04", "missing")
            install(wheel(dist, CORE))
            test("U04", "reinstalled", "combined", "start")
        run("uv", "pip", "check", "--python", python)


def reject_invalid(work, dist, old):
    verify = runpy.run_path("scripts/build_wheels.py")["verify"]
    for defect in ("abi", "missing", "tamper", "extra"):
        bad = shutil.copytree(dist, work / defect)
        (core,) = bad.glob(f"{CORE}-*.whl")
        if defect == "abi":
            path = bad / "manifest.json"
            manifest = json.loads(path.read_text())
            manifest["target"]["abi"] = "wrong"
            path.write_text(json.dumps(manifest))
        elif defect == "missing":
            core.unlink()
        elif defect == "tamper":
            core.write_bytes(b"bad")
        else:
            shutil.copyfile(next(old.glob(f"{OLD}-*.whl")), bad / f"{OLD}-old.whl")
        try:
            verify(bad)
        except ValueError as exc:
            print("INVALID", defect, str(exc))
        else:
            raise AssertionError(f"accepted {defect}")


async def serve(work, dist, old):
    from takler.server import TaklerServer

    reject_invalid(work, dist, old)
    server = TaklerServer(
        host=HOST, bind_host=HOST, port=0, checkpoint_file=work / "peer.check"
    )
    flow = server.add_flow("migration")
    for name in TASKS:
        flow.add_task(name)
    async with server:
        await asyncio.to_thread(transitions, work, dist, old, server.port)


if __name__ == "__main__":
    assert __debug__ and sys.flags.isolated
    if sys.argv[1] == "probe":
        asyncio.run(probe(Path(sys.argv[2]), Path(sys.argv[3]), *sys.argv[4:]))
    else:
        asyncio.run(serve(*map(Path, sys.argv[1:])))
