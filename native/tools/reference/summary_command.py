"""Observe publication of an installed show command on CPython 3.12+.

The official trials enable a single local return event. Dispatch, validation,
construction, receiver selection and the installed console entry stay intact.
"""

import json
from pathlib import Path
import runpy
import sys
import time


def now():
    return time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)


def observe(path, diagnose):
    from takler.client.query_client import QueryClient

    monitor = sys.monitoring
    tool = monitor.PROFILER_ID
    monitor.use_tool_id(tool, "summary publication")
    details = []
    results = []
    start = {}
    labels = {}

    def begin(code, offset):
        start[code] = now()

    def finish(code, offset, value):
        if code in labels:
            details.append((labels[code], now() - start.pop(code)))
            return
        client = sys._getframe(1).f_locals["self"]
        assert client.current is value
        results.append(
            dict(
                session_id=value.session_id,
                snapshot_id=value.snapshot_id,
                query_id=value.query_id,
                base_revision=value.revision,
                as_of=value.as_of,
                expires_at=value.expires_at,
                root_name=value.root_name,
                scope=value.scope_path,
                nodes=len(value.ordered_paths),
                usage=client._last_summary._asdict(),
            )
        )

    events = monitor.events
    monitor.register_callback(tool, events.PY_RETURN, finish)
    monitor.set_local_events(tool, QueryClient.read_snapshot.__code__, events.PY_RETURN)
    if diagnose:
        from takler.client._summary_receiver import _Receiver
        from takler.client.query_client import QueryNode
        from takler.protocol.query_v1 import decode_query_document

        monitor.register_callback(tool, events.PY_START, begin)
        for label, function in (
            ("python_decode", decode_query_document),
            ("node", QueryNode.from_wire),
            ("native_decode", _Receiver.decode),
            ("append", _Receiver.append),
            ("finish", _Receiver.finish),
        ):
            code = function.__code__
            labels[code] = label
            monitor.set_local_events(tool, code, events.PY_START | events.PY_RETURN)

    def save():
        monitor.free_tool_id(tool)
        modules = {
            name: module.__file__
            for name, module in tuple(sys.modules.items())
            if name in {"takler", "takler.client.query_client", "takler._native.query"}
            or name.startswith(("takler_core_native.", "takler_summary_kernel."))
            and getattr(module, "__file__", None)
        }
        with path.open("x") as f:
            json.dump(
                dict(
                    executable=sys.executable,
                    command=sys.argv[0],
                    modules=modules,
                    results=results,
                    timings=details,
                ),
                f,
            )

    return save


if __name__ == "__main__":
    report, mode = sys.argv[1:3]
    entry = Path(sys.executable).with_name("takler-client-py")
    sys.argv = [str(entry), *sys.argv[3:]]
    save = observe(Path(report), mode == "diagnostic")
    try:
        runpy.run_path(str(entry), run_name="__main__")
    finally:
        save()
