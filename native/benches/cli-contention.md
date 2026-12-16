# Child process startup under four-way contention

The [third large monitor](checkpoint-retest.md#repeatability-of-the-live-equal-revision-control)
exceeded the whole-run child p95 by 0.661458 ms. Two Init processes
spent over 148 ms reaching their first RPC. The [two-hour tracer](child-retest.md#uninterrupted-traced-cap-003)
also identified Init as the only command above 200 ms in that run.

## Isolate interpreter work

Use a fresh CPython 3.14.3 virtual environment on the same WSL2 host
with the locked runtime dependencies and matching application, Core
and Summary wheels. Keep it outside the checkout. The diagnostic
[child_contention.py](child_contention.py) runs a small local Python
server and submits four tasks. Report through four real installed
console processes at a time, with one Init, seven Meter commands
and one Complete per task. Each group waits for all four previous
calls to exit. This creates more sustained process contention than
the large monitor. There is no Shell body, periodic load or TUI.

Run from the scheduler root with `ENV` set to the installed environment.
Set `TRACER` to the absolute path of the pinned scenario suite's
`monitor_child.py`. The [driver](child_contention.py) checks its SHA-256
before running it. The tracer executes the console script with `-B` and
times the entire process.
That flag suppresses bytecode writes. Existing caches can still be read.
Use separate runs before and after compiling the installed packages.

```bash
umask 077
export TAKLER_CORE_BACKEND=rust
unset PYTHONPATH
for n in 1 2 3
do
    "$ENV/bin/python" -B -m native.benches.child_contention "$TRACER"
done
"$ENV/bin/python" -I -m compileall -q "$ENV/lib/python3.14/site-packages"
for n in 1 2 3 4 5
do
    "$ENV/bin/python" -B -m native.benches.child_contention "$TRACER"
done
```

Require 36 successful commands, ordered meter values, one RPC per
command, matching attempts and worker paths, a single execution per
task and successful shutdown. Report milliseconds by batch. The
component percentiles may come from different calls. Do not pool
the cold and cached measurements or replace a service test with a
microbenchmark.

## Checkpoint repair

All batches used [the same installed build](checkpoint-repair.sha256).
Repeat the last condition once after sharing receipt validation with
the mixed-service tracer. The [15 receipt tests](../tests/python/test_mixed_receipts.py)
and the archived 3,840 receipts also passed this check.

| Condition | CLI median | p95 | p99 | Max | Before p95 | RPC p95 | After p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Empty 1 | 356.724 | 391.482 | 395.420 | 395.420 | 327.697 | 24.533 | 45.469 |
| Empty 2 | 369.751 | 407.811 | 413.040 | 413.040 | 351.521 | 24.925 | 49.822 |
| Empty 3 | 386.234 | 970.552 | 1019.019 | 1019.019 | 896.402 | 26.620 | 136.702 |
| Cached 1 | 164.145 | 176.276 | 179.154 | 179.154 | 133.048 | 29.610 | 37.751 |
| Cached 2 | 154.185 | 172.496 | 173.736 | 173.736 | 118.617 | 32.173 | 36.004 |
| Cached 3 | 154.565 | 168.808 | 171.373 | 171.373 | 126.613 | 31.614 | 34.262 |
| Cached 4 | 163.301 | 201.229 | 202.626 | 202.626 | 153.225 | 31.070 | 44.387 |
| Cached 5 | 160.157 | 172.069 | 174.060 | 174.060 | 123.688 | 29.616 | 37.656 |
| Cached recheck | 159.683 | 173.227 | 174.131 | 174.131 | 119.252 | 29.719 | 41.321 |

In a fresh install without cached package bytecode, all three batches
spent over 300 ms at p95 before the RPC. The third batch had a
1,019.019 ms outlier. One of the first five cached batches still
crossed 200 ms at p95. The absolute pre-RPC cost and its variability
warrant reducing the application code loaded on each receipt. An
installation that suppresses cache writes needs separate validation.

## Generated connection settings

The [CLI settings reader](../../src/takler/client/_config.py) accepts
a narrow JSON representation of the existing YAML input before
importing PyYAML. Require the same string, null and bounded integer
checks as the previous projection and an exact ASCII round trip.
Escapes, non-ASCII text, duplicate keys, other layouts, unsupported
fields and coercions follow the previous loader. Both paths use the
same read of the connection file. The fallback retains the filename
on parser errors.

[Generated and regression tests](../../tests/unit/client/test_cli_startup.py)
compare the projection to the canonical YAML model, including security
settings. They cover replacement of the file during parsing and check
module imports in a fresh interpreter. The initial check had four
skips due to the missing sibling Go path. With that path supplied,
1,327 client, protocol, packaging, configuration, credential and
transport tests passed and one HTTP-specific case was skipped.

Repeat the [eight batches](#isolate-interpreter-work) with a development
wheel containing only the settings change relative to the checkpoint
application. Keep the same locked dependencies and native wheels.

| Condition | CLI median | p95 | p99 | Max | Before p95 | RPC p95 | After p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Empty 1 | 311.745 | 337.138 | 349.150 | 349.150 | 299.160 | 26.901 | 36.825 |
| Empty 2 | 322.986 | 347.989 | 349.093 | 349.093 | 303.683 | 18.599 | 41.190 |
| Empty 3 | 385.888 | 927.279 | 959.511 | 959.511 | 801.566 | 33.206 | 120.565 |
| Cached 1 | 143.780 | 157.550 | 161.524 | 161.524 | 113.084 | 31.716 | 32.109 |
| Cached 2 | 149.059 | 163.706 | 165.055 | 165.055 | 119.736 | 25.363 | 39.083 |
| Cached 3 | 146.089 | 161.460 | 164.360 | 164.360 | 120.042 | 30.084 | 33.329 |
| Cached 4 | 148.284 | 159.281 | 161.477 | 161.477 | 118.909 | 30.252 | 34.536 |
| Cached 5 | 153.540 | 184.207 | 192.649 | 192.649 | 131.010 | 28.533 | 56.892 |

The median of the five cached p95 values fell from 172.496 to
161.460 ms. The worst reached 184.207 ms. Empty-cache runs still
exceeded 200 ms, including a third batch with a pre-RPC p95 above
800 ms. Keep those observations separate from the service verdict.

## Dispatch of job receipts

The [console entry](../../src/takler/client/_console.py) recognizes
unambiguous pairs of string options for Init, Meter, Event, Abort and
Complete on POSIX. It requires the attempt from the environment and a
worker path. Help, completion, Windows expansion, ignored calls, missing
values, overrides, repeated flags and other commands go through the
[Typer app](../../src/takler/client/cli.py). Both share client creation,
credential resolution, attempt validation, transport, failure mapping
and argument construction. Selection finishes before opening a client.
An attempted call never goes back through the parser for a retry.

Three initial packaging tests caught a missing `takler.client.__main__.app`
export. Restoring that import kept the same Typer object. The module
and console script both use the new entry for actual execution.
The [regressions](../../tests/unit/client/test_cli_dispatch.py) compare
requests, timeout, metadata, response, stderr and exit status. They
also cover invalid attempts, interruption, ambiguous options and
avoiding a second dispatch on failure. The wider tests including
the client, server, packaging, docs and both transports passed 2,640
cases. One HTTP-specific case was skipped.

Compared the installed development wheel with the checkpoint repair
using the same local unary stub. Across five commands, two response
flags, explicit and inherited paths and 14 argument and environment
variations, all 280 observations matched. Each side sent 170 requests.
None sent more than one per invocation. Checked the method, serialized
request, timeout, metadata, output streams and exit status.

Repeat [the contention batches](#isolate-interpreter-work) with both
optimizations. No tracer, package version constraint or native extension
change was required.

| Condition | CLI median | p95 | p99 | Max | Before p95 | RPC p95 | After p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Empty 1 | 242.593 | 259.304 | 263.613 | 263.613 | 227.822 | 19.985 | 33.974 |
| Empty 2 | 264.589 | 294.694 | 303.538 | 303.538 | 252.243 | 20.987 | 37.399 |
| Empty 3 | 254.620 | 536.611 | 552.111 | 552.111 | 495.141 | 28.069 | 33.408 |
| Cached 1 | 136.660 | 155.049 | 157.878 | 157.878 | 111.612 | 32.510 | 33.816 |
| Cached 2 | 132.315 | 147.530 | 148.784 | 148.784 | 105.002 | 29.666 | 25.165 |
| Cached 3 | 132.859 | 153.595 | 158.893 | 158.893 | 108.029 | 28.547 | 28.206 |
| Cached 4 | 132.273 | 180.635 | 181.818 | 181.818 | 122.427 | 33.798 | 38.378 |
| Cached 5 | 129.969 | 144.722 | 145.402 | 145.402 | 98.979 | 34.015 | 29.666 |

The median cached p95 moved from 172.496 ms on the checkpoint repair
to 153.595 ms. All three uncached p95s remain over 200 ms. Python
still imports gRPC and the generated protocol for every fresh child.
The uncached figures come from installed packages without bytecode
and a tracer suppressing writes. They do not measure a cold disk.

Run [child_startup.py](child_startup.py) with `--rounds 6 --config`
on both builds. It invokes the matching application entry point and
separates 18 serial calls into stages. The median application import
interval fell from 32.526 to 21.651 ms and the setup interval from
18.115 to 7.044 ms. The gRPC import alone took 44.600 ms by median.
Median wall time fell from 135.724 to 106.645 ms. A separate run
without a connection file gave 105.820 ms. Retest the full workloads
on a fresh frozen installation.

## Frozen CLI installation

Use [the same wheels as the service](dispatch-repair.sha256) in a
separate virtual environment and [repeat the two cache states](#isolate-interpreter-work).
All 288 calls made exactly one successful RPC.

| Condition | CLI median | p95 | p99 | Max | Before p95 | RPC p95 | After p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Empty 1 | 262.877 | 294.127 | 297.271 | 297.271 | 261.828 | 21.219 | 39.714 |
| Empty 2 | 255.221 | 284.357 | 289.046 | 289.046 | 255.028 | 25.296 | 33.569 |
| Empty 3 | 260.902 | 279.147 | 279.783 | 279.783 | 239.621 | 25.761 | 38.567 |
| Cached 1 | 149.110 | 196.511 | 206.202 | 206.202 | 132.824 | 30.088 | 52.352 |
| Cached 2 | 157.238 | 457.004 | 464.595 | 464.595 | 326.594 | 29.225 | 88.162 |
| Cached 3 | 140.746 | 154.511 | 161.622 | 161.622 | 118.857 | 29.618 | 33.372 |
| Cached 4 | 139.776 | 157.860 | 161.105 | 161.105 | 103.848 | 33.469 | 35.527 |
| Cached 5 | 134.858 | 149.598 | 150.820 | 150.820 | 105.890 | 34.318 | 30.954 |

The median cached batch p95 was 157.860 ms. The second cached
batch reached 457.004 ms. Its pre-RPC p95 alone was 326.594 ms.
A documentation commit ran during the diagnostic series. The
available samples cannot attribute the delay to one cause.
All three empty-cache batches exceeded 200 ms.

With cached bytecode, the [serial diagnostic](child_startup.py)
measured a median of 108.833 ms over 18 invocations with a connection
file and 108.186 ms over 18 without. In the first case gRPC import
alone took 44.612 ms by median. The other imports and client setup
took 21.494 ms and 6.974 ms respectively.

### Repeat with cached bytecode

Kept the same installation and repeated the cached command ten times
with no other test or checkout activity initiated during the runs.
Every batch completed all 36 calls and passed the attempt and RPC
checks. Batch p95 was between 149.954 and 197.959 ms. The earlier
outlier remains unexplained.

| Batch | CLI median | p95 | p99 | Max | Before p95 | RPC p95 | After p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 148.405 | 166.588 | 167.113 | 167.113 | 120.195 | 32.146 | 41.238 |
| 2 | 144.105 | 197.959 | 198.871 | 198.871 | 134.984 | 31.108 | 55.433 |
| 3 | 143.470 | 160.157 | 166.449 | 166.449 | 116.805 | 26.780 | 38.819 |
| 4 | 137.216 | 153.224 | 157.512 | 157.512 | 107.909 | 31.838 | 30.476 |
| 5 | 145.525 | 163.493 | 164.441 | 164.441 | 109.516 | 32.904 | 40.120 |
| 6 | 137.287 | 153.131 | 154.959 | 154.959 | 102.674 | 33.764 | 29.699 |
| 7 | 137.506 | 151.747 | 158.738 | 158.738 | 110.980 | 34.150 | 30.994 |
| 8 | 136.155 | 152.472 | 156.416 | 156.416 | 117.103 | 30.485 | 30.328 |
| 9 | 136.294 | 149.954 | 153.744 | 153.744 | 109.922 | 29.542 | 29.948 |
| 10 | 139.305 | 156.692 | 159.711 | 159.711 | 114.735 | 30.750 | 31.796 |

For deployments that suppress bytecode writes, precompile the **installed**
packages using the target interpreter as shown above and recheck actual
job scripts under load. A read-only fresh installation with no package
cache has no passing four-way result here. The service measurements use
the existing suite environment after functional checks. The suite
already had bytecode for Takler, gRPC and protobuf. The explicit
`compileall` step ran only in the diagnostic environment.
