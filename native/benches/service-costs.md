# M12 scheduling, query and checkpoint costs

The installed [revised pair](../tests/revalidation.md#revised-pair) used the
[frozen fixture and machine](candidate.md) with CPython 3.14.3. These
diagnostics use the Python host and one selected scheduler per Bunch.
The standalone executable is an offline control. No server binary or
second writer is needed for either Python entry point.

## Findings

When the script defined the Flow directly, the median idle scan took
1,046.93 ms on the candidate Python backend and 6.29 ms on Rust.
Releasing 1,000 tasks took 1,140.99 ms and 172.37 ms respectively. Publishing the fixed read version still
took another 187.19 ms on the Rust path.

Strict import still pays for eager Python binding. With the local Python
API, the sum of build, setup and warmup fell from 228.14 s to 14.02 s. The same sum for strict import
was 228.62 s versus 226.35 s. These are single observations. They exclude
interpreter startup, network requests and process creation.

The three strict candidate Python medians exceeded the original scan
medians by about 10–19%. The sample is too small to establish a stable
regression. Keep the default implementation in the comparison when
profiling release overhead.

## Cold costs

Each host built the 11,383,773-byte input once. The [driver](schedule.py)
used the same 100,000 tasks, 100 groups, 1,000-token limit and active
meter source for every path. The first three rows used
`build_definition` on the serialized Bunch. The local rows use the
[public Python builder](binding.py), including JSON decoding to reconstruct
the same shape, with lazy `add_trigger`. Binding can move into the first
scan. The original package is the frozen Python reference.

Times are seconds. Binding is inside build. Setup includes starting the
detached Flow, constructing the scheduler, registration where applicable
and the first service version. Warmup includes the first scan, source
initialization and pin. Peak RSS from GNU time is in KiB. The original
driver from the M12-03 checkout had no separate Begin timer. Two
small instrumentation checks shared part of its cold build interval. One cold observation per row gives
no tail estimate.

| Host | Build | Binding | Begin | Register | Setup | Warmup | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Original | 208.688 | 201.966 | — | — | 15.546 | 0.915 | 1201136 |
| Candidate Python | 213.194 | 205.483 | 1.492 | — | 14.411 | 1.012 | 990004 |
| Candidate Rust | 216.093 | 208.318 | 1.622 | 2.425 | 10.253 | 0.007 | 1395036 |
| Local Python | 4.573 | — | 1.679 | — | 14.637 | 208.931 | 1072988 |
| Local Rust | 4.706 | — | 1.574 | 1.954 | 9.277 | 0.033 | 1197736 |

The strict and local Rust registries respectively used
24,064,975 and 24,453,987 bytes of private registration data
and 300,207 registry entries each. The standalone release
[admission example](../crates/takler-core/examples/admission.rs) parsed
the fixture in 49.07–59.03 ms and built its bound tree in
97.68–128.26 ms over nine new processes. It uses
local numeric attempts, performs no Python callbacks or real I/O in
the measured scan and omits live service publication.

## Scheduling

Every trial checked the order and count of actual task hooks or offline
launches, distinct attempts, one try per launched task and exact limit
holders. Hosted trials also checked the queued remainder and fixed versions.
A zero-release scan cannot change any waiting task. All 45 hosted, 9 standalone and 18 additional profiled trials passed.
Each hosted trial ran in its own sequential child forked from a warmed,
single-threaded Linux process. The child touched inherited state in an
additional untimed pass. No socket server was forked. The serial Rust
iterator used the fresh service budget of 256 visits and stopped at each
host action. No event-loop delay was induced between slices.

Times are milliseconds. Each cell has three observations. Scan max is also
the nearest-rank p95 and p99 for this sample size.
The hook includes recording the path and runs inside the scan. Publish
covers commit, flush and pin. Total is the median of per-trial sums
of report, scan and publication. Component medians need not add up.

| Host | Released | Report | Scan | Scan max | Hook | Publish | Total |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Original | 0 | — | 914.96 | 947.29 | — | 0.53 | 915.48 |
| Original | 10 | 0.0860 | 891.98 | 899.45 | 0.036 | 4.17 | 896.22 |
| Original | 1000 | 0.1141 | 1000.54 | 1026.55 | 3.367 | 208.58 | 1212.14 |
| Candidate Python | 0 | — | 1010.90 | 1024.75 | — | 0.49 | 1011.47 |
| Candidate Python | 10 | 0.0744 | 1042.16 | 1043.01 | 0.055 | 4.69 | 1047.18 |
| Candidate Python | 1000 | 0.0671 | 1187.87 | 1274.49 | 3.681 | 188.92 | 1376.86 |
| Candidate Rust | 0 | — | 5.81 | 5.90 | — | 0.87 | 6.64 |
| Candidate Rust | 10 | 0.1420 | 8.22 | 9.10 | 0.075 | 5.19 | 14.44 |
| Candidate Rust | 1000 | 0.1567 | 191.25 | 191.96 | 6.594 | 201.79 | 393.90 |
| Local Python | 0 | — | 1046.93 | 1047.14 | — | 0.58 | 1047.48 |
| Local Python | 10 | 0.0656 | 1044.49 | 1073.98 | 0.035 | 3.65 | 1048.55 |
| Local Python | 1000 | 0.0712 | 1140.99 | 1248.06 | 3.429 | 184.39 | 1328.98 |
| Local Rust | 0 | — | 6.29 | 6.30 | — | 0.74 | 7.01 |
| Local Rust | 10 | 0.1670 | 9.63 | 10.12 | 0.076 | 6.36 | 16.25 |
| Local Rust | 1000 | 0.1510 | 172.37 | 194.42 | 5.944 | 187.19 | 359.82 |
| Standalone | 0 | — | 6.07 | 6.33 | — | — | — |
| Standalone | 10 | 0.0012 | 6.53 | 7.07 | — | — | — |
| Standalone | 1000 | 0.0010 | 7.40 | 10.58 | — | — | — |

## Boundary costs

Nine additional trials for each Rust host timed each LiveCore call.
These are separate from the scans above. Visit wall time includes the
native traversal, decisions, argument handling and conversion to the
returned Python tuple. The column for all calls includes visits and
service checks, reads, edits, attempt preparation and cleanup. The two
byte counts are the core's scalar, path and payload counters, with
[the same exclusions as the binding study](binding.md). Method counts
come from the Python probe, including `service` calls excluded by the
core counter. No credential values are recorded.

| Host | Released | Visits | Calls | Input bytes | Output bytes | Visit ms | All calls ms | Timed scan ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Strict | 0 | 392 | 790 | 0 | 5105 | 6.16 | 6.27 | 6.99 |
| Strict | 10 | 401 | 1188 | 2522 | 7249 | 6.01 | 6.73 | 9.64 |
| Strict | 1000 | 1388 | 40782 | 255786 | 223844 | 8.72 | 55.40 | 227.64 |
| Local | 0 | 392 | 790 | 0 | 5105 | 6.61 | 6.71 | 7.33 |
| Local | 10 | 401 | 1188 | 2522 | 7249 | 6.00 | 6.65 | 9.29 |
| Local | 1000 | 1388 | 40782 | 255786 | 223844 | 8.21 | 51.31 | 216.81 |

The idle scan avoids individual reads of all 100,000 waiters. Each of
1,000 launches still calls the host to generate identity, set parameters
and run hooks. The other work in a timed scan includes counters,
allocation, hook preparation and Python traversal. Subtracting the
standalone time would conflate two different operations.

## Empty server and event loop

The [live handler probe](service_loop.py) loaded the same waiting tasks
as a single Flow, without the enclosing serialized Bunch. It started an
empty scheduler with the Rust owner, issued Load and Begin and polled a
root-only query alongside a 5 ms heartbeat. Each scan checked the writer
lock. Only the source launched and no holder or pending ticket remained.
Peak RSS was 1,564,540 KiB. Times are milliseconds.

| Phase | Wall | Ticks | Lag p99 | Lag max | Queries | Read p99 | Read max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| load | 17878.2 | 1617 | 17.859 | 119.727 | 402 | 0.406 | 5.247 |
| begin | 7478.14 | 558 | 9.524 | 111.704 | 162 | 0.334 | 73.638 |
| scan | — | 12 | 1.081 | 1.081 | 2 | 5.138 | 5.138 |

The first four scans used 393, 392, 392, 392 batches and took
12.9, 9.53, 19.09, 14.06 ms respectively. This accelerated first Load
stages the built-in Flow and validates expressions in Rust. Begin still
holds the writer lock through bulk publication. A quick root read does
not bound the queueing time for a command. The acceptance runs use
an independent absolute 10 ms heartbeat.

## Live gRPC queries and checkpoint

The [loopback probe](live.py) ran 18 times with fresh servers, three
observations per cell. It loaded one 2,048-task Flow. Every read matched
the same 2,050 ordered paths, retained its old view after a change and
verified the detail value and full version. All 24 intended native pages
used their kernel with zero fallbacks. The 12 pure pages used Python.
No read, save or launch failed. Medians are in milliseconds. For each
three-sample cell the p95 and p99 equal its maximum.

| Host | Receiver | Startup | Load | First | First max | Pin | Rows | Validate | Paging | Lookup | RPC remainder | Decode | Objects |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| python | python | 45.12 | 396.02 | 53.12 | 57.89 | 0.007 | 2.71 | 4.82 | 13.35 | 0.008 | 10.20 | 10.32 | 6.98 |
| rust | python | 49.19 | 415.54 | 35.44 | 42.81 | 0.013 | 0.31 | 5.01 | 1.37 | 0.004 | 8.88 | 13.20 | 2.06 |
| python | old | 48.83 | 397.74 | 41.62 | 43.77 | 0.013 | 3.29 | 5.13 | 13.62 | 0.007 | 9.11 | 5.99 | 1.65 |
| rust | old | 55.22 | 432.39 | 19.56 | 28.66 | 0.006 | 0.40 | 5.32 | 0.84 | 0.010 | 7.78 | 3.32 | 1.93 |
| python | new | 45.53 | 388.61 | 39.94 | 42.88 | 0.007 | 3.07 | 6.71 | 13.98 | 0.004 | 10.35 | 4.37 | 1.71 |
| rust | new | 55.33 | 420.74 | 19.65 | 25.00 | 0.007 | 0.35 | 5.53 | 0.86 | 0.008 | 8.52 | 2.16 | 1.58 |

Startup ends at the bound listener. Load includes the client request.
Row timing wraps 2,050 Python summary lookups or two native page
constructions. The latter also packs the rows. Validation checks the
complete pages. Paging is remaining capture time including framing and
page reservation. The RPC remainder subtracts pinned server work,
page lookup and decode from measured client transport time. It includes
dispatch, queues, framing and loopback transfer. Pure object work times
`QueryNode.from_wire`. Native object work includes cross-page assembly
in `append`. The counters add overhead, particularly for per-row calls.

| Host | Receiver | Unchanged | Sparse | Detail | Full assembly | Save pin | Serialize and write | File overhead | Publish |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| python | python | 4.99 | 5.14 | 2.61 | 235.24 | 0.035 | 48.27 | 28.16 | 14.85 |
| rust | python | 6.85 | 7.58 | 3.38 | 245.86 | 0.032 | 50.95 | 21.41 | 14.19 |
| python | old | 5.08 | 6.15 | 2.82 | 240.46 | 0.025 | 51.19 | 23.98 | 16.27 |
| rust | old | 6.15 | 5.25 | 2.07 | 234.47 | 0.020 | 54.93 | 22.55 | 14.53 |
| python | new | 6.06 | 6.93 | 3.79 | 243.42 | 0.033 | 48.31 | 25.77 | 15.88 |
| rust | new | 4.76 | 7.38 | 2.51 | 221.28 | 0.033 | 47.44 | 31.44 | 16.61 |

The full read assembled all details at the original revision. A later
suspension of one task required a sparse update. The idle synchronous
save wrote 1,574,143 bytes. The stream timer includes
validation, serialization and buffered writes. File overhead covers
preparation outside the stream, including flush and fsync. Publication
includes the atomic replacement. Periodic writes are assessed in the
capacity runs.

The same runs give the following upper tails. Each entry is the largest of
the three measurements, also the nearest-rank p95 and p99. Prepare covers
the stream and file overhead together.

| Host | Receiver | Startup | Load | Unchanged | Sparse | Detail | Full | Save pin | Prepare | Publish |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| python | python | 46.52 | 397.73 | 5.00 | 7.88 | 4.36 | 245.35 | 0.048 | 77.44 | 15.62 |
| rust | python | 55.33 | 417.11 | 7.18 | 7.96 | 3.72 | 252.90 | 0.047 | 78.96 | 16.50 |
| python | old | 50.00 | 404.93 | 7.87 | 8.16 | 3.79 | 255.29 | 0.027 | 84.92 | 17.94 |
| rust | old | 60.77 | 453.96 | 6.42 | 6.84 | 2.90 | 234.62 | 0.021 | 83.07 | 17.66 |
| python | new | 47.47 | 390.26 | 7.64 | 6.98 | 4.15 | 246.18 | 0.084 | 78.17 | 16.27 |
| rust | new | 56.87 | 423.14 | 7.59 | 8.30 | 3.92 | 245.24 | 0.038 | 78.87 | 16.82 |

## Real submission

A separate Python server used a 30 ms loop period with a Shell task
waiting on a source completion. Each of the six runs verified the
process entered the script exactly once and accepted the correct child
completion. The interval starts at the client completion command and
ends at successful process creation. It excludes the later marker check.
The acknowledgement can overlap execution. Native time is nested within
admission and includes a median of 46 calls.
Times below are milliseconds.

| Host | Ingress | Apply | Wait | Admission | Native | Hook | Deferred | Spawn | Total | Total max | RPC ack |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| python | 1.12 | 0.48 | 24.44 | 0.79 | — | 6.43 | 1.08 | 1.33 | 33.90 | 36.16 | 2.67 |
| rust | 2.02 | 0.37 | 15.62 | 0.85 | 0.091 | 6.04 | 0.98 | 1.67 | 29.42 | 32.65 | 3.69 |

## Reproduction

Use installed, locked CPython 3.14 environments. The baseline contains
only the original application and runtime dependencies. The candidate
contains the revised application, test dependencies and both extensions.
Run from the scheduler checkout with `PYTHONPATH` unset and Python
assertions enabled. Keep logs in a private directory. These examples use
Bash and GNU time. Each Python variable names an absolute executable path.

```bash
set -eu
umask 077
file="$PRIVATE/waiters100k.json"
"$NEW_PY" -B native/benches/schedule.py "$file" --make 100000
trials=(0 10 1000 0 10 1000 0 10 1000)
TAKLER_CORE_BACKEND=python /usr/bin/time -v "$OLD_PY" -B native/benches/schedule.py "$file" --release "${trials[@]}"
for backend in python rust; do
    extra=()
    if [ "$backend" = rust ]; then extra=(--profile "${trials[@]}"); fi
    for path in strict local; do
        mode=()
        if [ "$path" = local ]; then mode=(--local); fi
        TAKLER_CORE_BACKEND="$backend" /usr/bin/time -v "$NEW_PY" -B native/benches/schedule.py "$file" --release "${trials[@]}" "${extra[@]}" "${mode[@]}"
    done
done
cargo build --manifest-path native/Cargo.toml --locked --release -p takler-core --example admission
for n in "${trials[@]}"; do
    native/target/release/examples/admission "$file" "$n"
done
TAKLER_CORE_BACKEND=rust "$NEW_PY" -B native/benches/service_loop.py --size 100000
"$NEW_PY" -B -m zipfile -e "$OLD_SUMMARY_WHEEL" "$PRIVATE/old"
"$NEW_PY" -B -m zipfile -e "$NEW_SUMMARY_WHEEL" "$PRIVATE/new"
for order in "python old new" "old new python" "new python old"; do
    for receiver in $order; do
        for backend in python rust; do
            TAKLER_CORE_BACKEND="$backend" "$NEW_PY" -B -m native.benches.live "$receiver" --kernel-dir "$PRIVATE/$receiver"
        done
    done
done
```

For the pure client the kernel path is ignored. All other rows check the
extracted module path. Use only trusted matching wheels. The [diagnostic
regressions](../tests/python/test_binding_cost.py) check call counts and
exception propagation independently of machine speed.
