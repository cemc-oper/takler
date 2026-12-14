# Live writer, concurrent reads and loop delays

Run `TAKLER_CORE_BACKEND=rust .venv/bin/python -B native/benches/service_loop.py --size 100000`. The [driver](service_loop.py) uses the existing command handler, query service and scheduler on the same event loop. It sends one 11,383,726-byte Flow, an explicit Begin and depth-zero root summary reads at 40 ms intervals after each response. A 5 ms timer measures excess wakeup time. The clock for a read starts before its worker is selected. The source is an in-memory task. No operating system job or network latency is included.

The initial Load of a built-in definition at least 128 KiB in size can be prepared off-loop when the active registry is empty. The same v1 schema, strict duplicate-key checks and resource references are used. Rust binds the expressions before publication. The public Python AST is materialized on access. Other definitions, extension registries and conflicting concurrent edits retain the ordinary path. A cancelled request drains its private worker and leaves the old version untouched. The prepared registration and its version are installed together only if the host, revision and service state still agree.

The scheduler can examine 256 waiting children per Rust slice and returns at each host effect. It retains the 16-action and 5 ms limits, yielding between slices. For a bulk command the writer retains its asyncio lock while it prepares the next version in bounded intervals. Readers can still pin the complete previous summary. The final worker receives frozen row data and captured metadata. A direct local write invalidates unfinished work and the normal commit path reconciles the change. Python hooks remain synchronous and can exceed the soft time budget.

## Development measurements

These Linux x86-64, CPython 3.14.3 observations are single runs. The 100,102 nodes include one Flow, one producer, 100 containers and 100,000 waiting tasks. Root-only queries exercise scheduler responsiveness. Full pages, sparse synchronization and the combined R3-14 targets require the separate acceptance runs.

Earlier runs exposed a 3,637 ms timer delay while Begin repeatedly copied Python state and an 8,683 ms read delay even after large copies were eliminated. Built-in Begin, Suspend and Resume now use the native change serial for effect checks. An explicit selector poll gives a worker a chance to reserve page bytes during bulk projection. The previous summary stays pinned until the complete next version is available.

| Phase | Wall time | Timer samples | Lag p99 / max | Root queries | Read p99 / max |
| --- | ---: | ---: | ---: | ---: | ---: |
| Load | 31.19 s | 2,872 | 11.11 / 163.27 ms | 707 | 0.46 / 3.40 ms |
| Begin | 19.21 s | 1,407 | 9.34 / 191.46 ms | 422 | 0.37 / 42.66 ms |
| Four scans | 13.31, 9.27, 15.40, 13.20 ms | 13 | 1.10 / 1.10 ms | 1 | 5.46 / 5.46 ms |

The first scan used 393 visits and started just the producer. Subsequent scans used 392 visits each. No job remained pending and the shared limit was free. Peak RSS was 1,365,148 KiB. At this stage the complete Python projections still take many seconds to build. In particular Begin held the writer lock for 19.21 s, much longer than the 20 ms scheduling interval. Mutating RPCs can queue during that time. These results alone cannot qualify a default switch. Recheck the costs with the final fixed-version adapter.
