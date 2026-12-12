# Measured costs before rollout

Measured on the M5-04 checkout `e23397547d7c` with the accompanying diagnostics, CPython 3.14.3, Linux x86-64 WSL, 16 logical CPUs and 31 GiB RAM. The Python reference was `16e11efc9b09`. See the [frozen protocol](acceptance.md). These are development measurements. The service still has a Python state owner and Python predicates.

## Scheduling

On the same 100,000-waiter tree the opt-in service scan was 26%, 31% and 32% slower than the branch's Python implementation at 0, 10 and 1,000 releases respectively. The standalone engine was fast on its restricted task model. The service would need to move more bound state and evaluation into Rust to realize that advantage. Avoid a default switch on these results.

Each path consumed the same 11,383,773 bytes, SHA-256 `c52127e30aba06abf8af993c95a3f855d59ba873c4d2f90c020a8be6b340a7d3`. The fixture has 100 groups of 1,000 waiters. Each compares the active source meter with its own ordinal and requests one of 1,000 tokens. Fresh trials checked ordered launches, distinct attempts, try counts and all resource holders. The service paths also checked fixed version data. The standalone path uses deterministic local attempts, simulates acceptance and has no Python hooks, UUIDs, live version publication or I/O. Neither scan starts a real process.

Cold costs in seconds, one setup per Python host. Binding is included in definition time. Setup includes begin and creating the initial service version.

| Host | Decode, build and validate | Expression binding inside build | Setup | First scan, source init and pin |
| --- | ---: | ---: | ---: | ---: |
| Reference Python | 201.526 | 195.000 | 15.059 | 0.837 |
| Branch Python | 201.556 | 194.849 | 14.932 | 0.912 |
| Branch Rust | 200.864 | 194.160 | 15.192 | 1.050 |

The standalone release build parsed the bytes in 45–47 ms and built the tree with bound expressions in 78–85 ms across group medians. It accepts a narrower definition subset.

Warm times in milliseconds, three independent trials per cell, no failures. The scan includes hook and binding call timing. The meter update and version publication are outside it. At n=3 the nearest-rank p95 and p99 are both the maximum.

| Implementation | Released | Meter median | Scan median | Scan max | Native select calls | Inside call median | Hook median | Commit, flush and pin median |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Reference | 0 | — | 850.72 | 939.00 | 0 | — | — | 0.49 |
| Reference | 10 | 0.068 | 852.46 | 865.31 | 0 | — | 0.033 | 4.11 |
| Reference | 1,000 | 0.079 | 982.82 | 1,048.30 | 0 | — | 3.51 | 191.09 |
| Branch Python | 0 | — | 840.54 | 860.47 | 0 | — | — | 0.48 |
| Branch Python | 10 | 0.078 | 835.45 | 841.52 | 0 | — | 0.034 | 4.30 |
| Branch Python | 1,000 | 0.065 | 969.30 | 988.74 | 0 | — | 3.43 | 189.87 |
| Branch Rust | 0 | — | 1,056.03 | 1,111.35 | 200,102 | 39.46 | — | 0.55 |
| Branch Rust | 10 | 0.064 | 1,091.75 | 1,116.70 | 200,112 | 39.61 | 0.034 | 4.21 |
| Branch Rust | 1,000 | 0.071 | 1,281.41 | 1,287.48 | 201,102 | 44.03 | 3.41 | 194.32 |
| Standalone Rust | 0 | — | 4.64 | 5.68 | 0 | — | — | — |
| Standalone Rust | 10 | <0.001 | 4.43 | 4.61 | 0 | — | — | — |
| Standalone Rust | 1,000 | <0.001 | 5.45 | 5.50 | 0 | — | — | — |

Each native select received one row. Its duration includes PyO3 conversion, the decision and the returned tuple. It excludes Python row construction, callbacks, traversal and the instrumentation counters. Timing every call also adds asymmetric overhead. The observed 39–44 ms cannot explain the entire gap. The hook timer includes recording its path. These serial diagnostic scans do not measure the event loop's sliced scheduling latency.

## Real gRPC traffic and checkpoint

Each pair ran three times, each on a fresh local service with one 2,048-task flow. All 18 reads returned the same ordered 2,050 paths in two pages. All 24 intended native pages were decoded natively with zero fallbacks. The other 12 were pure Python. Both original and new client kernels run against each backend. Times are milliseconds, medians except for the snapshot maximum. No errors. At this size first-read timing varies enough that these three samples cannot establish which native client is faster.

| Service | Receiver | First | Max | Pin | Capture and encode pages | Page lookup | RPC remainder | Decode | Object work |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Python | Pure | 50.24 | 55.24 | .006 | 20.85 | .006 | 9.05 | 13.75 | 1.56 |
| Rust | Pure | 41.62 | 43.89 | .006 | 9.07 | .006 | 11.57 | 15.12 | 1.48 |
| Python | Old | 27.67 | 28.94 | .010 | 14.52 | .004 | 7.27 | 3.57 | 1.44 |
| Rust | Old | 25.75 | 26.55 | .012 | 5.97 | .004 | 9.17 | 4.81 | 1.57 |
| Python | New | 37.79 | 40.48 | .007 | 21.74 | .007 | 9.83 | 3.90 | 2.14 |
| Rust | New | 24.09 | 28.58 | .010 | 8.67 | .005 | 9.56 | 4.84 | 2.43 |

The RPC remainder includes loopback transfer, dispatch, locking and framing after subtracting instrumented server work and client decode. It is an estimate. Native object work includes cross-page assembly in `append`. Pure object work measures `QueryNode.from_wire`, leaving order and budget checks in the rest of the client. Component medians need not add to an end-to-end median.

| Service | Receiver | Unchanged | One change | Detail | Full | Save pin | Prepare and write | Publish |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Python | Pure | 4.60 | 6.14 | 3.20 | 212.48 | .039 | 71.41 | 17.41 |
| Rust | Pure | 4.21 | 5.06 | 2.08 | 228.57 | .032 | 76.39 | 15.43 |
| Python | Old | 3.24 | 5.80 | 2.74 | 214.14 | .020 | 70.34 | 14.33 |
| Rust | Old | 5.47 | 4.53 | 1.55 | 220.97 | .033 | 72.92 | 14.19 |
| Python | New | 5.20 | 4.24 | 1.49 | 218.83 | .019 | 71.29 | 14.80 |
| Rust | New | 6.07 | 5.34 | 3.01 | 219.53 | .021 | 67.48 | 17.14 |

The client fully assembled the detailed snapshot and verified its revision against the initial read. After a single suspension the old and new views differed only as expected. Save used the synchronous fixed-version path while idle. Periodic background saves are measured in the capacity runs.

## Completion to Shell process

A separate local service used a 30 ms loop interval and a real Shell task waiting on a producer. Three trials per backend completed over gRPC. Each script wrote its marker exactly once and the client reported the matching attempt complete. Medians in ms, with maximum of the total. Start is the client call, end is successful process creation. The RPC acknowledgement overlaps later stages. Admission includes host checks and attempt preparation through entry to `do_run`. Native time is nested in that interval.

| Service | Ingress | Apply | Wait for scan | Admission | Native | Hook | Deferred queue | Spawn | Total | Max | RPC ack |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Python | 1.48 | .45 | 20.90 | .73 | — | 6.95 | 2.09 | 1.67 | 36.23 | 36.88 | 3.84 |
| Rust | 1.66 | .50 | 20.51 | .88 | .022 | 5.22 | 1.34 | 1.35 | 32.29 | 35.25 | 3.68 |

## Reproduction

Use a locked development environment with both optional wheels. Create a fresh private destination and run from the checkout root. Each Python scheduling process forks sequential children from one warmed, single-threaded Linux fixture. Each child first touches its own inherited state. The standalone executable starts fresh for each release. Keep the original Python checkout at the reference commit.

```bash
set -eu
file="$PRIVATE/waiters100k.json"
python -B -m native.benches.schedule "$file" --make 100000
cargo build --manifest-path native/Cargo.toml --locked --release -p takler-core --example admission
for n in 0 10 1000 10 1000 0 1000 0 10; do
    native/target/release/examples/admission "$file" "$n"
done
PYTHONPATH="$REFERENCE/src" python -B -m native.benches.schedule "$file" --release 0 10 1000 10 1000 0 1000 0 10
for backend in python rust; do
    TAKLER_CORE_BACKEND="$backend" python -B -m native.benches.schedule "$file" --release 0 10 1000 10 1000 0 1000 0 10
done
python -B -m zipfile -e "$OLD_WHEEL" "$PRIVATE/old"
python -B -m zipfile -e "$NEW_WHEEL" "$PRIVATE/new"
for order in "python old new" "old new python" "new python old"; do
    for receiver in $order; do
        for backend in python rust; do
            PYTHONPATH="$PRIVATE/$receiver" TAKLER_CORE_BACKEND="$backend" python -B -m native.benches.live "$receiver"
        done
    done
done
```

Verify the printed kernel path for each native receiver. Only use trusted local wheels. Timings in the JSON lines are nanoseconds. Preserve full output privately. Run the live diagnostic without Python optimization so assertions execute.
