# Performance decisions for the Python service

These targeted experiments follow the [single-core regression](../tests/single-core.md#installed-single-core-regression).
They use the local Linux x86-64 WSL 2 host, CPython 3.14.3, isolated
environments and installed wheels from `3192a62d1071` with Core API 4
unless a comparison identifies another build. The benchmark scripts run
from the checkout. Keep raw files private. The times below use a monotonic
clock and nearest-rank tail percentiles. Small populations describe
these runs only. Do not combine them with the historical capacity results.

## CLI process costs

**Question.** Four concurrent cold processes exceeded the 200 ms child
p95 in [all three previous batches](cli-contention.md#frozen-cli-installation).
One cached batch reached 457 ms. The successful traced
[CAP-003 run](child-retest.md#uninterrupted-traced-cap-003) recorded
a 180.014 ms CLI p95 overall and 194.826 ms across 50 possible save
overlaps. For Init alone the corresponding p95s were 196.122 ms and
205.849 ms. Those overlap counts are small.

**Plan and stopping rule.** Use the same suite tracer for three batches
without installed package bytecode and five with bytecode, each with four
concurrent jobs and 36 real commands. Keep the interpreter and the wheels
fixed. Measure launch, imports, preparation, RPC, response and exit separately
in a second diagnostic with four concurrent Init, Meter and Complete
commands per round. Run three rounds per cache state with and without
explicit saves. Partition the actual overlaps. Stop if identity, state,
retry or cleanup checks fail. Prefer a change to installation instructions
if imports dominate and precompilation reduces the median batch p95 by
at least 20%. Investigate application work if the cached median batch
still exceeds 200 ms. Retain all slow batches and separate the small
diagnostic from the original mixed workload.

**Follow-up control.** On the small tree only four of 36 RPCs per cache
state actually intersected a write, although all processes did. To
exercise concurrent Init during a long save, repeat one round per cache
state with 100,000 dormant complete tasks in 100 additional flows.
Stop after that pair. Report actual overlap counts, individual Init times,
terminal states and write outcomes. Four Init calls cannot qualify a tail.

### Reproduction

Verify the [wheel hashes](product.sha256), then create two empty virtual
environments with the same interpreter. Install all three wheels with
the `uv.lock` runtime constraints. Keep bytecode writes disabled with
`-B` in both. Run `"$CACHED/bin/python" -IB -m compileall -q "$CACHED/lib"`
once, before starting the measurements. Here `COLD` contained zero
package bytecode files before and after the runs. `CACHED` had 1,042.
The operating system page cache and interpreter standard library were
left in place. These labels refer to installed package bytecode only.

```bash
umask 077
unset TAKLER_CORE_BACKEND PYTHONPATH
for env in "$COLD" "$CACHED" "$COLD" "$CACHED" "$COLD" "$CACHED" "$CACHED" "$CACHED"
do
    "$env/bin/python" -B -m native.benches.child_contention ../takler-test-suite/assets/monitor_child.py
done
for env in "$COLD" "$CACHED"
do
    "$env/bin/python" -IB native/benches/child_startup.py --config --workers 4 --rounds 3
    "$env/bin/python" -IB native/benches/child_startup.py --config --workers 4 --rounds 3 --save
    "$env/bin/python" -IB native/benches/child_startup.py --config --workers 4 --rounds 1 --save --background 100000
done
```

The [original tracer](child_contention.py) runs the installed script.
The [stage probe](child_startup.py) invokes its Python entry point
directly, marks the child process on a shared monotonic clock and
intercepts gRPC in the child. Both check one successful RPC per process,
path, attempt, order, terminal state and shutdown. No credentials are
included in the results. Each command group joins before the next starts.

### Results in milliseconds

Each row is one tracer batch. The first three pairs alternated cache
states. Every batch ran four Init, 28 Meter and four Complete commands.
There were 288 successes and no retries. For four Init samples the
nearest-rank p95 is the largest value.

| Bytecode | CLI p95 | Before RPC p95 | RPC p95 | After RPC p95 | Init max | CLI max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Missing 1 | 279.299 | 234.995 | 29.967 | 33.857 | 285.943 | 285.943 |
| Missing 2 | 271.527 | 247.029 | 23.430 | 28.564 | 268.715 | 277.595 |
| Missing 3 | 300.687 | 268.007 | 21.897 | 38.424 | 271.590 | 312.939 |
| Present 1 | 145.230 | 100.081 | 33.632 | 24.140 | 140.462 | 148.675 |
| Present 2 | 146.942 | 101.768 | 31.842 | 26.623 | 139.189 | 149.233 |
| Present 3 | 158.193 | 105.817 | 32.083 | 38.047 | 157.248 | 161.179 |
| Present 4 | 156.827 | 112.811 | 32.197 | 30.097 | 144.066 | 159.221 |
| Present 5 | 143.674 | 105.940 | 34.245 | 24.616 | 143.674 | 145.222 |

The diagnostic ran 36 commands per row with 12 Init. Stage p95s
are independent and cannot be summed. Launch ends at the first Python
mark. Imports covers the console and its dependencies after gRPC. Setup
includes connection preparation. Exit ends at parent collection.

| Bytecode, save | Launch | gRPC import | Imports | Setup | RPC | Response | Exit | CLI p95 | Init max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Missing, off | 13.789 | 113.820 | 111.426 | 33.802 | 24.890 | 0.241 | 28.943 | 295.170 | 298.156 |
| Missing, on | 14.746 | 112.746 | 116.902 | 34.935 | 20.786 | 0.210 | 34.755 | 279.651 | 284.228 |
| Present, off | 12.706 | 61.886 | 32.549 | 9.862 | 31.127 | 0.164 | 24.674 | 144.215 | 143.630 |
| Present, on | 11.890 | 62.490 | 30.761 | 11.248 | 33.227 | 0.184 | 28.166 | 154.710 | 158.751 |

The two save rows each issued nine explicit checkpoint writes 40 ms
after launching each group. All 36 processes per row intersected a
write. Only four RPCs per row did, with maxima of 8.746 ms without
bytecode and 17.592 ms with bytecode. These are separate small-tree
timings. The 144 calls all succeeded without a retry.

### Concurrent Init during a large save

With 100,000 completed tasks outside the four reporting jobs, each
command group overlapped an explicit save. All 24 RPCs themselves
intersected a save. The six writes and both shutdown saves succeeded.
All reports had the original path and attempt, one successful RPC,
a final Meter of 10 and completion on the first attempt.

| Bytecode | Init times in task order (ms) | Slowest of 12 commands (ms) | Slowest RPC (ms) |
| --- | --- | ---: | ---: |
| Present | 169.582, 175.691, 182.883, 156.920 | 182.883 | 30.637 |
| Missing | 287.323, 252.660, 278.411, 269.800 | 299.824 | 31.963 |

**Decision.** Offer [install-time compilation](../../doc/source/operation/deployment.rst)
for concurrent job clients. With bytecode the median of the tracer batch
p95s fell from 279.299 to 146.942 ms (47.4%). The stage probe points
to imports. Keep the existing command, retry and service behavior.
A separate clean install using `uv pip install --compile-bytecode`
produced 1,042 bytecode files. The documented `compileall` command and
the installed Init help also succeeded. Missing bytecode still exceeded
200 ms in each tracer batch. The earlier cached outlier remains unexplained.
No representative production or cluster tail follows from this sample.
