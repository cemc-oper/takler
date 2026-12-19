"""Read a confirmed scope and optionally wait for specific tasks on an existing service."""

import argparse
from dataclasses import replace
import math
import time

from takler.client import TaklerServiceClient
from takler.client.results import ResultTarget, wait_for_result
from takler.exceptions import PermissionDeniedError, QueryResponseError


def inspect_scope(client, scope, exits, required):
    deadline = time.monotonic() + 30
    with client.open_monitor(scope_path=scope) as reader:
        first = reader.wait_ready(timeout=max(0, deadline - time.monotonic()))
        view = reader.wait_until(
            first.session_id,
            first.position,
            timeout=max(0, deadline - time.monotonic()),
        )
        version = view.position
        print("current", scope, version.tree, version.observation, view.as_of)
        print("nodes", len(view.nodes), "groups", *view.field_groups)
        if not exits:
            return None
        attempts = {}
        for path in required + exits:
            node = view.get(path)
            if node is None or node.node_kind != "task":
                raise ValueError("choose task paths inside the scope")
            if node.attempt_id:
                attempts[path] = node.attempt_id
        return ResultTarget(
            scope,
            view.get(scope).definition_generation,
            exits,
            required,
            attempts=attempts,
            session_id=view.session_id,
        )


def observe(client, target, seconds):
    result = wait_for_result(client, target, timeout=seconds)
    print("result", result.status, result.reason, flush=True)
    if result.last:
        sample = result.last
        print("sample", sample.status, sample.reason, sample.as_of)
        print("position", sample.position.tree, sample.position.observation)
        for task in sample.tasks:
            print(task.path, task.status, task.try_no, task.reason)
            if task.last_check:
                check = task.last_check
                print("last check", check.reason, check.tree, check.checked_at)
    return result


def wait_for_target(client, target, timeout, again=None):
    result = observe(client, target, timeout)
    if result.status == "timeout" and result.last and again is not None:
        pins = {t.path: t.attempt_id for t in result.last.tasks if t.attempt_id}
        result = observe(client, replace(target, attempts=pins), again)
    return result


def seconds(value):
    number = float(value)
    if not math.isfinite(number) or number <= 0:
        raise argparse.ArgumentTypeError("expected positive finite seconds")
    return number


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=33083)
    parser.add_argument("--transport", choices=["grpc", "http"], default="grpc")
    parser.add_argument("--scope", required=True)
    parser.add_argument("--exit", dest="exits", action="append", default=[])
    parser.add_argument("--required", action="append", default=[])
    parser.add_argument("--timeout", type=seconds, default=30)
    parser.add_argument(
        "--again", type=seconds, help="one more wait after a sampled timeout"
    )
    args = parser.parse_args()
    if (args.required or args.again) and not args.exits:
        parser.error("--required and --again need at least one --exit")
    if args.exits and args.scope == "/":
        parser.error("choose a flow or subtree to wait for")

    client = TaklerServiceClient(
        host=args.host, port=args.port, transport_name=args.transport
    )
    try:
        target = inspect_scope(client, args.scope, args.exits, args.required)
        if target is None:
            return 0
        result = wait_for_target(client, target, args.timeout, args.again)
        return {"success": 0, "failed": 1, "timeout": 3}.get(result.status, 4)
    except ValueError:
        parser.error("check scope, exits and required paths")
    except PermissionDeniedError:
        print("monitor denied")
    except QueryResponseError as exc:
        print("monitor", exc.code)
    except TimeoutError:
        print("monitor timeout")
    return 4


if __name__ == "__main__":
    raise SystemExit(main())
