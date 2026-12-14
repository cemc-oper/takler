"""Measure registration, pure slices and one callback in a fresh process."""

import argparse
from collections import Counter
from contextlib import nullcontext
import json
from pathlib import Path
import resource
from time import perf_counter, perf_counter_ns
from unittest.mock import patch

from takler.core import Bunch, Flow, Task
from takler.logging import configure
from takler.serialization.builder import build_definition, walk


class Probe:
    """Count the real Python calls, including unsuccessful and empty batches."""

    def __init__(self, core, *, timing=False):
        self.core = core
        self.calls = Counter()
        self.timing = timing
        self.durations = Counter()

    def __getattr__(self, name):
        method = getattr(self.core, name)

        def measured(*args, **kwargs):
            self.calls[name] += 1
            if not self.timing:
                return method(*args, **kwargs)
            start = perf_counter_ns()
            try:
                return method(*args, **kwargs)
            finally:
                self.durations[name] += perf_counter_ns() - start

        return measured


def local_builder(raw):
    """Build the fixed schedule.fixture through the public API in one script."""
    shape = json.loads(raw)["root"]["flows"][0]
    flow = Flow(shape["name"])
    limit = shape["limits"][0]
    flow.add_limit(limit["name"], limit["limit"])
    source, *groups = shape["children"]
    meter = source["meters"][0]
    flow.add_task(source["name"]).add_meter(
        meter["name"], meter["min_value"], meter["max_value"]
    )
    for group in groups:
        family = flow.add_container(group["name"])
        for spec in group["children"]:
            waiter = family.add_task(spec["name"])
            waiter.add_trigger(spec["trigger"])
            waiter.add_in_limit(spec["in_limits"][0]["limit_name"])
    root = Bunch()
    assert root.add_flow(flow) is flow
    return root


def trial(raw, mode, budget, *, local=False):
    configure(level="WARNING")
    started = perf_counter()
    b = local_builder(raw) if local else build_definition(raw)
    f = b.find_flow("f")
    source = f.children[0]
    built = perf_counter()
    stats = {"backend": mode, "budget": budget, "build_ms": (built - started) * 1000}
    tree = None
    if mode == "rust":
        import takler_core_native
        from takler._native.tree import LiveTree

        before = perf_counter()
        tree = LiveTree(b, takler_core_native)
        stats["register_ms"] = (perf_counter() - before) * 1000
        stats["registration"] = tree.core.counts()
        stats["bound_components"] = len(tree.components)
        tree.core = Probe(tree.core)
    stats["nodes"] = sum(1 for _ in walk(f))
    start = perf_counter()
    f.begin()
    stats["begin_ms"] = (perf_counter() - start) * 1000

    def scan():
        if tree is None:
            f.resolve_dependencies()
        else:
            assert sum(tree.steps(f, budget)) == stats["nodes"] - 1

    start = perf_counter()
    scan()
    stats["first_scan_ms"] = (perf_counter() - start) * 1000
    source.init("producer")
    assert f.find_limit("work").value == 0
    results = []
    for release in (0, 1):
        callbacks = []
        if release:
            source.set_meter("step", release)
        if tree:
            probe = tree.core
            probe.calls.clear()
            previous = probe.core.counts()
        with (
            patch.object(
                Task, "do_run", lambda node: callbacks.append(node.node_path) or True
            )
            if release
            else nullcontext()
        ):
            start = perf_counter()
            scan()
            elapsed = (perf_counter() - start) * 1000
        result = {"ms": elapsed, "callbacks": len(callbacks)}
        if tree:
            result["methods"] = dict(probe.calls)
            result["counts"] = [
                b - a for a, b in zip(previous, probe.core.counts(), strict=True)
            ]
            assert not probe.core.pending()
        assert callbacks == (["/f/g0/t1"] if release else [])
        assert f.find_limit("work").value == release
        results.append(result)
    stats["scans"] = results
    stats["peak_kib"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return stats


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("definition", type=Path)
    parser.add_argument("backend", choices=("python", "rust"))
    parser.add_argument("--budget", type=int, default=256)
    parser.add_argument("--local", action="store_true")
    args = parser.parse_args()
    print(
        json.dumps(
            trial(
                args.definition.read_bytes(),
                args.backend,
                args.budget,
                local=args.local,
            )
        )
    )
