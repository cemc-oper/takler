# takler

![Maturity-Sandbox](https://img.shields.io/badge/Maturity-Sandbox-F9D71C)
![GitHub Release](https://img.shields.io/github/v/release/cemc-oper/takler)
![PyPI - Version](https://img.shields.io/pypi/v/takler)
[![Documentation Status](https://readthedocs.org/projects/takler/badge/?version=latest)](https://takler.readthedocs.io/zh_CN/latest/?badge=latest)
![ci](https://github.com/cemc-oper/takler/actions/workflows/ci.yml/badge.svg)
[![Codacy Badge](https://app.codacy.com/project/badge/Grade/9900bc93e2a540d0926aca37a62c4a62)](https://app.codacy.com/gh/cemc-oper/takler/dashboard?utm_source=gh&utm_medium=referral&utm_content=&utm_campaign=Badge_grade)

> :construction: takler is under construction.

Takler is a workflow scheduler for numerical weather prediction (NWP). Define
workflows in Python, run jobs as their dependencies are met, and monitor their
status from the command line or a terminal interface.

## Quick Start

From a source checkout, use Python 3.11 or newer, uv and a Rust toolchain
with edition 2024 support. The server runs the Rust scheduler inside Python.
Run [one Python file](doc/examples/getting_started/first_workflow.py) with
an attached Flow, then try the same service with a client loading the Flow.
Both commands run a local shell job using the bundled Python client, query
its status, stop the server and restart from its checkpoint.

```bash
uv sync --locked --no-default-groups --extra server
uv run --no-sync python doc/examples/getting_started/first_workflow.py
uv run --no-sync python doc/examples/getting_started/first_workflow.py --empty
```

Each run uses a fresh temporary directory and a loopback port. Look for
`Restored /demo/hello complete` and `Hello from Takler`. To leave a server
running for interactive use on a local machine, start it separately.

```bash
uv run --no-sync takler-server --host 127.0.0.1 --bind-host 127.0.0.1
```

In another terminal, verify the connection with the bundled Python client.

```bash
uv run --no-sync takler-client-py ping --host 127.0.0.1
```

Stop the server with `Ctrl+C`, then define and run your first workflow in the
[getting-started tutorial](https://takler.readthedocs.io/zh-cn/latest/tutorial/getting-started/index.html).

### Try the embedded Python API

The experimental Linux runtime supports in-process Python functions, task
classes, coroutines and shell jobs. The [same example](doc/examples/embedded/workflow.py)
runs directly or loads into an empty Rust listener on loopback.

```bash
uv run --locked --all-groups python doc/examples/embedded/workflow.py
uv run --locked --all-groups python doc/examples/embedded/workflow.py --empty
uv run --locked --all-groups takler-server --empty
```

See the [Python API guide](doc/source/guide/embedded.rst) for registration,
job reports, cancellation and the current limits of this service.

For flows that reference each other, use `server.load_many(flows)` followed
by `server.begin_many(handles)`. The [two-flow example](doc/examples/embedded/flow_batch.py)
shares a resource limit and waits for both runs. Add `--empty` to try the
same calls from a loopback client.

## Choose a wheel installation

| Install | Use |
| --- | --- |
| `takler` or `takler[tui]` | Define Flows and query a remote service using the Python receiver. The TUI extra provides the terminal interface. |
| `takler[native]` or `takler[tui,native]` | Accelerate the built-in initial summary read with the combined Core binding. |
| `takler[server]` or `takler[server,http]` | Run the Rust scheduler in the Python service. The HTTP extra adds the optional transport dependencies. |

The native and server extras both select `takler-core-native==0.1.7`.
Installing this binding makes service construction possible. Reading a
summary does not start a service. The Go client is available separately
from [takler-client](https://github.com/cemc-oper/takler-client).

See the [local build instructions](native/README.md#build-a-local-wheel-set)
and [installation matrix](native/tests/installation-matrix.md). For the
pinned Linux wheel set, follow the [offline installation and verification guide](doc/source/operation/packages.rst).
Keep the previous environment intact and review the
[handoff procedure](doc/source/operation/handoff.rst) before switching a running service.

## Event-driven scheduling

The server checks dependencies after state changes, at built-in minute
boundaries and during periodic checks every ten seconds by default. Try
[the two-job example](doc/examples/getting_started/event_wakeup.py) with
`uv run --no-sync python doc/examples/getting_started/event_wakeup.py`.
The second local job starts after the first reports completion. Both finish
in one attempt. The [operations guide](doc/source/operation/scheduling.rst)
covers Shell capacity, Python hooks and checkpoint-based upgrades and rollback.

## Observe a workflow

Run a strict read-only preflight on the tutorial templates. With the server
dependencies installed, the second example checks the definition, runs one
local Shell job, waits for its reported outcome and verifies the output file.

```bash
uv run --no-sync python -B doc/examples/monitoring/check_flow.py
uv run --no-sync python -B doc/examples/getting_started/observe_result.py
```

For an existing service, [open a monitor](doc/source/guide/monitoring.rst)
or [wait for specific tasks](doc/source/guide/results.rst). An observation
timeout leaves the service and jobs running. See the
[upgrade and rollback guide](doc/source/operation/monitor-upgrade.rst) before
switching services with jobs in flight.

## Documentation (中文文档)

- [User guide](https://takler.readthedocs.io/zh-cn/latest/guide/index.html) for workflow definitions, client commands, and queries.
- [Operations guide](https://takler.readthedocs.io/zh-cn/latest/operation/index.html) for deployment, service control, and checkpoint recovery.
- [Contributing guide](https://takler.readthedocs.io/zh-cn/latest/develop/contributing.html) for development, testing, and releases.

## LICENSE

Copyright &copy; 2022-2026, developers at cemc-oper.

*takler* is licensed under [Apache License, Version 2.0](./LICENSE)

<span style="color:#01665e">t</span><span style="color:#5ab4ac">a</span><span style="color:#c7eae5">k</span><span style="color:#f6e8c3">l</span><span style="color:#d8b365">e</span><span style="color:#8c510a">r</span>
