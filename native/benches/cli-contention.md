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

Run from the scheduler root with `ENV` set to the installed environment
and `SUITE` to the pinned scenario checkout. The original suite tracer
executes the console script with `-B` and times the entire process.
That flag suppresses bytecode writes. Existing caches can still be read.
Use separate runs before and after compiling the installed packages.

```bash
umask 077
export TAKLER_CORE_BACKEND=rust
unset PYTHONPATH
for n in 1 2 3
do
    "$ENV/bin/python" -B -m native.benches.child_contention "$SUITE/assets/monitor_child.py"
done
"$ENV/bin/python" -I -m compileall -q "$ENV/lib/python3.14/site-packages"
for n in 1 2 3 4 5
do
    "$ENV/bin/python" -B -m native.benches.child_contention "$SUITE/assets/monitor_child.py"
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
