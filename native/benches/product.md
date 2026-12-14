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

## Workflow registration and Load

**Question.** Preparing the two 100-flow CLI controls took much longer
than the twelve timed reports. Each in-process addition currently
registers all previous flows again. The [application regression](../tests/default-core.md#application-regression)
also identified a 10,000-task fixture. Its roughly 34-second test duration
includes changes and verification. Separate those from Load and Begin.

**Plan and stopping rule.** Time the fixture, registration, document
creation, handler and verification separately. On one host compare
three runs on ten flows of 1,000 tasks in the same order. Track local
construction, attachment, validation and binding, boundary transfer,
publication, Begin and maximum delay of a 5 ms event-loop probe. For the
client path use the same serialized definitions in the normal command
handler. Include a cross-flow gate, a shared limit and a failed candidate.
Accept a batch registration path if median attachment cost and the
corresponding worst loop delay both drop by at least 20% without losing
original object identity, definition order or failure atomicity. Otherwise
retain the current path. Keep structural writes separate from load times.

### Loading results

The original [structural regression](../../tests/extended/scripts/test_r3_14_perf04_completion.py)
spent 0.712 s in the 10k fixture, 0.916 s in scheduler construction,
0.255 s generating the documents and 0.166 / 0.175 s in the two
Load handlers (2.252 s total). In the 32.705 s event-set test,
the Force handler alone took 30.885 s. Keep that case for the
scheduling and write investigation.

For this experiment all three paths used the same new Python wheel
built over `3227bafada91` with the M17-02 edits
(SHA-256 `2189f93dcacb362e3a7760422feb4d73e1777ad9cec0de28f1cf531db49223e6`)
and the unchanged [native wheels](product.sha256). Run
`python -B -m native.benches.workflow_load` and repeat with
`--plain` to omit triggers. Rotate the order of the three methods.
Each has ten flows, 10,000 tasks, a shared limit, one claim per flow
and 4,999 trigger expressions when enabled. Exported definitions total
2,927,338 bytes with expressions or 2,842,355 bytes without them.

The [probe](workflow_load.py) compares direct Python attachment with
the actual Load command handler in memory, excluding transport.
Attachment ends at the first pinned version. All paths use the same
Begin handler. Total includes construction, attachment and Begin, plus
export only for Load. Duration columns are medians in milliseconds.
Lag columns show the largest delay in the three trials, including a
synchronous call which did not yield to the probe.

| Path | Build | Attach and pin | Attach lag | Begin | Begin lag | Total |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Single | 443.53 | 2,353.80 | 2,387.45 | 1,340.25 | 57.94 | 4,158.72 |
| Batch | 432.55 | 1,251.06 | 1,296.65 | 1,346.32 | 37.14 | 3,040.86 |
| Load | 433.88 | 2,193.67 | 35.74 | 1,306.36 | 30.86 | 4,105.00 |
| Single without triggers | 415.74 | 1,963.23 | 1,993.43 | 1,326.18 | 36.46 | 3,736.59 |
| Batch without triggers | 435.19 | 1,255.89 | 1,305.33 | 1,335.14 | 34.48 | 3,014.44 |
| Load without triggers | 424.00 | 2,165.05 | 39.79 | 1,256.59 | 27.65 | 4,023.60 |

With triggers, individual registrations bound references across the
builder in Python before attaching. Expression binding took 320.33 ms.
Batch registration validated the trigger strings in Rust and deferred
Python AST materialization. Its native registration cost includes
binding and transfer. The no-trigger control isolates the change in
input and is not a pure binding timer. Selected median spans follow.
Some are nested, so they cannot be added.

| Stage (ms) | Single | Batch | Load |
| --- | ---: | ---: | ---: |
| Validate limit claims | 33.78 | 32.97 | 47.01 |
| Project scheduling fields | 224.18 | 27.07 | 28.87 |
| Encode initial or replacement arenas | 54.80 | 12.10 | 1.09 |
| Construct Rust arenas | 125.59 | 28.96 | 2.51 |
| Activate Python handles | 239.36 | 42.28 | 3.83 |
| Final pin | 1,032.73 | 1,030.38 | 0.003 |

Load exported in 174.42 ms. Document construction took 741.04 ms,
including 77.31 ms of schema checks. The first version rebuild took
109.44 ms. The remaining nine publications took 102.09 ms including
17.29 ms of native appends. Async bulk version preparation took
1,148.34 ms across all calls. The local paths paid much of this
cost on their first pin.

### Begin at 100,000 tasks

A separate batch check with `--flows 100 --size 1000 --rounds 1 --modes batch`
kept the same gate and resource checks. Construction took 4.681 s.
Attachment through the first pin took 13.509 s, including 11.028 s for
that pin. Begin took 13.746 s and delayed the loop by up to 269.49 ms.
A 20,000-task profile before the first yield found 20,020 calls to
`QueryChanges.mark`, even after the bounded journal had collapsed to
one root invalidation. The version store still needs every notification.

**Additional decision rule.** Keep a shortcut for subsequent native
batches only when the root is already invalidated, each state notification
still arrives, the same 100,000-task check improves its largest Begin
delay by at least 10% and total Begin time stays within 10%. Count all
runs. The isolated comparison cannot certify a mixed-load latency bound.

The experimental shortcut kept every fixed-version callback and skipped
repeated journal validation after root invalidation. Begin took 13.816 s
with a 286.155 ms peak, missing the delay criterion. **Discarded.**
The follow-up on the original wheel took 13.848 s with 276.215 ms
maximum delay. The first event-loop callback arrived at 278.169 ms.
The largest delay ended at 281.215 ms, with 22.562 ms of overlapping
GC. The longest collection anywhere in Begin took 195.786 ms.
Keep the 100-flow Begin pause open. This synthetic case exceeds the
historical 250 ms maximum reference even without other requests.

**Decision.** Keep synchronous [batch registration](../../doc/source/develop/api/server.rst)
for complete local definitions before starting the listener. With
expressions it reduced median attachment through first pin by 46.8%
and the largest delay by 45.7%. Individual construction remains available
for incomplete definitions. Use the existing client Load command to
add complete definitions to a running service. The [regressions](../tests/python/test_flow_batch.py)
check input order, forward references, a single visible revision, transfer
from detached builders, live reservations, failed candidates, restart
and unrelated deferred triggers. We also checked the 162 API signatures,
307 binding cases and a further selection of 641 checks including the
strict documentation build. Test selections overlap.

## Wide fields and reader lifetime

**Question.** In the [previous reader controls](reader-retest.md)
100,101 ordinary records could be assembled, but the wide assembly
reached its 640 MiB client estimate on page 713. A caller may also
retain a rejection or cancellation exception for diagnosis. Check
whether that keeps an abandoned tree or an open iterator alive.

**Plan and stopping rule.** First hold a traceback and an iterator
reference across a small deliberate rejection. Require immediate stream
closure and no reference to previously assembled rows. On the same
candidate run the existing loopback driver in separate processes with
10,000 and 100,000 tasks, ordinary and wide, streamed and assembled.
Count JSON reply bytes and RPCs including cleanup, completion nodes,
wall time, peak process RSS, leases and waiting workers. Check cancellation
and early close separately. Retain a cleanup change only if the rejected
tree is released while the caller holds the exception and successful
paths still validate completion. Stop on any partial success, unexpected
budget change, lost cancellation or leak. Keep all existing limits.

### Measurements and decision

The reduced test keeps a generator reference and a caught exception
alive. With a 4 MiB assembly budget and 2,048 ASCII characters per
value, both installed clients rejected row 674. The earlier client
kept 674 rows and did not close the generator. With the cleanup, weak
references found zero live rows and the generator closed once.
[The regression](../../tests/unit/client/test_full_snapshot.py) uses a
smaller budget and also holds a successful stream open from the caller.

Use the Python changes on `2806ef9d5743` before the annotation-only
refinement (wheel SHA-256
`1e57b8197f836564a1d76b86458048937106bc489d259372f8a924f4ba9f0f2b`)
with the [same native wheels](product.sha256). Run
`python -B -m native.benches.full_service --size 10000 --mode stream`
with both sizes and modes below, adding `--wide` for the second shape.
Each row is one fresh process with gRPC on loopback. Record bytes
come from the completion proof. Reply bytes count all JSON payloads
including metadata, excluding gRPC framing. RPC totals include one
capabilities request and one cancellation. RSS shows the process high
water marks before and after the read, including the service, tree and
client. The node cache reports its own peak accounting in MiB.

| Tasks | Fields | Client | Nodes | Record bytes | Reply bytes | Pages / RPCs | Read ms | RSS MiB | Cache MiB |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10000 | ordinary | stream | 10011 | 4756618 | 4787607 | 31 / 33 | 875.3 | 176.2 / 189.4 | 7.7 |
| 10000 | ordinary | assemble | 10011 | 4756618 | 4787607 | 31 / 33 | 1112.9 | 176.3 / 236.1 | 7.7 |
| 10000 | wide | stream | 10011 | 25436618 | 25523329 | 114 / 116 | 1669.1 | 270.0 / 305.7 | 27.4 |
| 10000 | wide | assemble | 10011 | 25436618 | 25523329 | 114 / 116 | 1915.3 | 270.2 / 368.2 | 27.4 |
| 100000 | ordinary | stream | 100101 | 47559448 | 47866139 | 307 / 309 | 10003.9 | 1044.7 / 1120.5 | 77.2 |
| 100000 | ordinary | assemble | 100101 | 47559448 | 47866139 | 307 / 309 | 10289.2 | 1044.6 / 1597.6 | 77.2 |
| 100000 | wide | stream | 100101 | 254359448 | 255223113 | 1134 / 1136 | 15141.1 | 1933.5 / 2133.3 | 192.0 |
| 100000 | wide | assemble | refused | – | 160570463 | 713 / 715 | 11397.6 | 1933.6 / 2523.4 | 172.6 |

All seven completed reads validated their digest, revision 1, node
counts and endpoint values. The wide 100,000-task assembly returned
`resource_exhausted` on page 713. Its time, bytes and peak cover only
the refused attempt. All eight runs ended with zero leases and waiters.
Closing the service freed its node cache. Peak RSS still includes the
temporary cost of constructing a mapping that will be rejected.

As a separate control run `python -B -m native.benches.live_full --size
10000 --wide`. The stream and assembly read 10,011 nodes each from
revisions 1 and 2 respectively during edits and a 28,249,079-byte save.
Closing after one node and cancelling after 83 nodes each sent one
cancellation. The two-worker, two-waiter and per-owner guards refused
excess work. All 20 observed obsolete versions were released.

**Decision.** Close the owned iterator on every path and clear incomplete
assemblies and the stream's path index on failure. Keep the existing
640 MiB assembly estimate and 512 MiB encoded budget. Use streaming with
a completion check or a smaller scope for the wide 100,000-task shape.
The measurements establish object lifetime and limits. They do not
establish a smaller peak or guarantee a drop in process RSS after a read.

The installed snapshot, pressure, example and strict documentation
selection passed 209 tests. All six client tests passed again on the
final source. Both checks used a host with working asyncio socket pairs.
