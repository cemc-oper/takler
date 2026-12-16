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

Set `TRACER` to the absolute path of the original scenario tracer, as in
the [four-process experiment](cli-contention.md#isolate-interpreter-work).

```bash
umask 077
unset TAKLER_CORE_BACKEND PYTHONPATH
for env in "$COLD" "$CACHED" "$COLD" "$CACHED" "$COLD" "$CACHED" "$CACHED" "$CACHED"
do
    "$env/bin/python" -B -m native.benches.child_contention "$TRACER"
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

## Scheduling under batch event pressure

This section records the original WARNING-only experiment. The later
[single-task control regression](single-task-controls.md) also covers
managed INFO output and individual leaf resets on a 106,300-task tree.

**Trigger.** The 10,000-task PERF-04 structural regression took about
34 s each for a 100-target set and clear. A split control on the frozen
build measured 30.885 s in the set handler out of 32.705 s total.
Fixture construction, scheduler construction, definition generation
and verification took 0.613, 0.940, 0.261 and 0.006 s. Each target
can cause two whole-tree copies to classify the effect. This synchronous
work blocks scheduling even when all triggered jobs are ready.

**Plan and stopping rule.** Compare a pre-change installed client
and service with the same native wheels and a candidate on the same
host. Keep logging at WARNING in both, so no INFO sinks run user code.
Repeat the 10,000-task set and clear. Require identical item order,
effects, visible changes and pinned history. Separately release 32
local shell tasks at once using one batch, with a shared four-slot
limit, eight admission waves and 1,000 background tasks. Use three
fresh processes per build, the same order, one current attempt per task
and the same resource checks. Measure the batch, scan, native admission,
hook, process creation, time to submission and report latency. Check real
script entry, every acknowledgement and final cleanup.

Keep a specialized path only if the large batch handler time drops at
least 50%, with no missed or duplicate jobs, incorrect effects, identity
or capacity differences. For this experiment, exclude extensions,
enabled INFO sinks and unproven targets. Investigate any repeatable scan
or launch slowdown above 20% separately. Stop after a decision on this
workload. The historical sustained mixed load stays a separate test.

**Tail control.** In the first three shell rounds, pooled scan p95
rose from 7.654 to 9.447 ms and hook p95 rose from 1.756 to 2.346 ms.
One hook took 12.780 ms. Check repeatability with six more paired
rounds, reversing the order of builds on alternate pairs, and record
collections during the scans. Keep these samples separate. Compare pooled
p95 and the median of per-process p95 values. Retain the initial outlier.

### Event and submission results

Use the M17-03 wheel above and the candidate based on `7078119d9ac3`
(SHA-256 `cf01190c3c12d868d5b7188b4fbedacb1da25e9163c7ee1e9368ee9abf56e076`).
Both used the [same Core and Summary](product.sha256). Run
`python -B -m native.benches.event_pressure set`, then repeat with
`clear`. The [driver](event_pressure.py) builds the original dispersed
PERF-04 fixture and times the in-process Force handler. Both runs for
each client applied all 100 events in order. Both preserved the original
values at revision 1, exposed the new values at revision 2 and passed
the limit audit.

| Operation | Copies before / after | Handler ms before / after | Targets/s before / after |
| --- | ---: | ---: | ---: |
| Set | 200 / 0 | 28,428.766 / 163.859 | 3.5 / 610.3 |
| Clear | 200 / 0 | 28,948.598 / 153.486 | 3.5 / 651.5 |

Run `python -B -m native.benches.shell_waves` three times per build.
[The driver](shell_waves.py) warms a blocked scan, releases 32 distinct
gates, then drives the normal Rust cursor from Python. Each wave must
hold exactly the next four paths. It checks the order of the hooks and
subprocess creation requests, successful wrapper exits, one actual
script entry for each task and attempt, its current generation, and
the Init and Complete acknowledgements through the local handler.
Random credentials and attempt IDs are never fixed or printed. The
entry order of the four concurrent scripts may vary. Each completion
must release its slot. A final scan must leave no pending work.

Times are in ms, shown as median / p95 / max across each group. The
scan includes native visits, preparation, authorization and synchronous
hooks. The admission row sums the timed prepare and authorize calls
within a wave. Hook time includes rendering and enqueueing. Spawn time
runs from the subprocess request to process creation. Concurrent spawns
overlap. Do not sum these rows.

| Interval | Samples per build | Before | After |
| --- | ---: | ---: | ---: |
| Batch of 32 | 3 | 897.397 / 925.011 / 925.011 | 46.883 / 48.438 / 48.438 |
| Native visits per wave | 24 | 0.069 / 0.082 / 0.119 | 0.070 / 0.123 / 0.185 |
| Whole scan per wave | 24 | 6.021 / 7.654 / 7.747 | 6.142 / 9.447 / 17.358 |
| Native admission per wave | 24 | 0.011 / 0.014 / 0.026 | 0.012 / 0.014 / 0.028 |
| Shell hook | 96 | 1.145 / 1.756 / 3.120 | 1.165 / 2.346 / 12.780 |
| Spawn | 96 | 2.163 / 4.133 / 4.985 | 2.161 / 4.465 / 5.217 |
| Batch start to process creation | 96 | 1,000.812 / 1,075.162 / 1,091.880 | 144.220 / 213.953 / 232.263 |
| Child report | 192 | 0.909 / 2.761 / 4.698 | 0.871 / 2.620 / 4.437 |

Pooled throughput from batch start to last creation rose from 29.8 to
146.7 jobs/s. Including the final reports gave 29.4 and 139.4 jobs/s.
Excluding the initial batch gave 188.3 and 186.8 jobs/s through last
creation. Dividing the 96 admissions by time spent in each synchronous
stage gives these rates in jobs per second of stage time.

| Stage | Before | After |
| --- | ---: | ---: |
| Whole scan | 635.7 | 574.9 |
| Native prepare + authorize | 328,185 | 321,360 |
| Shell hook | 805.6 | 716.2 |

In the six alternating pairs per build (192 jobs, 48 scans each),
pooled scan / hook / spawn p95 changed from 9.290 / 2.362 / 4.165 to
8.053 / 2.035 / 4.015 ms. The medians of the six per-process p95s
changed from 9.097 / 2.377 / 4.198 to 8.050 / 2.017 / 3.984 ms. A
`gc.callbacks` observer timed collections whose stack included the scan.
It saw eight and eleven collections, all under 0.026 ms. This did not
explain the initial outlier. Time to process creation p95 fell from
1,095.154 to 215.255 ms and throughput including reports rose from
29.3 to 140.3 jobs/s. All 576 entries across the two sets of comparisons
matched their attempts. The scan and hook slowdown did not recur.

**Original decision.** Use the native commit serial to classify eligible
event writes. Qualify each target independently. An identical write
leaves the serial unchanged. A changed value publishes before the next
target. The tested build retained whole snapshots for node force, other
attributes, dirty trees, extensions, overridden lookups, custom tracking
and active INFO sinks. The results support shorter synchronous release
time with suppressed INFO. Subprocess creation and sustained throughput
in an external scheduler need separate measurements.

The installed regression selection passed 232 tests, including the
original PERF-04 cases. With INFO handling enabled the complete set
and clear cases still took 31.10 and 33.22 seconds respectively.
The isolated effect selection passed 139 tests on source. The strict
documentation build also passed.

### Follow-up on managed logging and leaf resets

The [later regression](single-task-controls.md#measured-results) used the
same native Service API. It exercised named events with standard library
logging and Loguru 0.7.3 at INFO and WARNING. All 7,440 measured event
requests returned successful receipts matching public state. The service
rechecks the active logging chain and live registration on every target.
Unknown callbacks and custom serializers retain full snapshot evidence.

A native commit can clear private attempt data while leaving a leaf's
serialized state unchanged. The [reset proof](../../src/takler/server/run_effect.py)
compares visible fields before and after dispatch. All six measured idle
resets returned `none`. These timings cover the original service commands.
They do not measure dependency release, job launch or production capacity.

## Checkpoint save and recovery

**Trigger.** The [historical checkpoint probe](checkpoint-retest.md#cap-004-checkpoint-probe)
measured a 127.695 ms maximum loop delay and 6.090 ms during a write
after the original repair. The [large Init control](#concurrent-init-during-a-large-save)
exercised 24 overlapping RPCs, with a 31.963 ms maximum. Neither
measurement separates the current worker, publication and recovery
costs. A fresh clean build of `dea9c7a0ddb0` supplies the
[three installed wheels](product-final.sha256).

**Plan and stopping rule.** Use the same Python server, loopback gRPC
and a private local directory. Test 10,000 and 100,000 completed
background tasks plus a submitted and an active task sharing two slots.
Sample Pings at rest and across the first and second background writes.
Separate pinning, worker validation and encoding, temporary output and
fsync, publication and the remaining time. Measure the real restart,
including file load, tree reconstruction and query version rebuild.
Check that both attempts and claims survive, resume does not submit
again and only matching reports release the slots. Check queue drain,
worker exit and private files. Reuse earlier in-flight and crash evidence
and rerun the targeted failure cases. Stop on a wrong revision, unexpected
retry, duplicated work, silent fallback or retained worker. Investigate
repeated save-time Ping p95 above 50 ms or a writer-side pin or
publication above 100 ms before changing the save path. Record any
large restart cost separately from online response time.

**Follow-up.** The first 10,000-task cold save had 22 overlapping
Pings but none wholly within the worker. Add maximum gaps between
requests to the probe. The first 100,000-task restart took 23.941 s.
The manager and decoder both validate the complete v3 document.
Before changing this path, count and time those calls on three
additional 10,000-task restarts. Compare three candidate runs using
the same interpreter and native wheels. Accept a single validation
only with unchanged strict JSON and format checks, complete schema and
runtime validation before publication, and matching fault coverage.
Require a lower median restart time at 10,000 tasks and confirm the
direction at 100,000. Otherwise retain the original implementation.

### Recovery decision

The manager decoded the JSON, checked the format and constructed a
complete v3 model, then discarded it. The recovery codec validated the
same dictionary again before building any node. Keep the strict JSON,
integer version and definition envelope checks in the manager. Let the
codec validate the model once per candidate. The manager still verifies
the detached tree, secrets, native recovery state and artifact ownership
before replacing the live root. An invalid primary can still fall back
to the backup. The [regression](../../tests/unit/server/test_checkpoint_restore_unit.py)
counts validation attempts on a bad primary and a valid backup and
requires only the latter to enter the builder.

The candidate uses the Python wheel with SHA-256
`7e17f7bbd40e4da7aca5be87e22baa65a49b7feb7497c896a489734274aa65b7`
and the same two [native wheels](product-final.sha256). The following
restart comparisons used a local observer thread during the preceding
saves. Times are milliseconds. The schema probes include only the
full-document validation. They are contained in the overall times.

| Background tasks | Build | Schema calls and durations | Restart |
| ---: | --- | --- | ---: |
| 10,000 | Original | 81.57 + 85.85, 77.09 + 85.50, 86.76 + 95.25 | 2,269.37 / 2,250.25 / 2,296.61 |
| 10,000 | Candidate | 75.15, 77.60, 79.64 | 2,147.50 / 2,154.63 / 2,187.02 |
| 100,000 | Original | Before schema probe | 23,940.98 |
| 100,000 | Candidate | 742.16 | 22,717.75 |

The median restart at 10,000 fell by 5.1%. The larger sample moved in
the same direction. Keep the single validation. Most of the remaining
time goes into tree reconstruction and the initial query version.

### Independent reader during saves

The first threaded control had no wholly contained Ping in the cold
10,000-task worker window. All six additional controls at that size
had contained samples with gaps up to 12.496 ms. At 100,000 the first
candidate cold save showed a 955.435 ms gap between Pings. Its cause
remains uncertain. A request latency percentile cannot measure a gap in
which the client sent nothing.

For the final control start a separate Python client process. Run
`python -B -m native.benches.checkpoint_stages --size 10000`, then
repeat with `100000`. The [driver](checkpoint_stages.py) runs
`async with TaklerServer(...)` on loopback and checks one RPC per Ping.
It records time from the client, waits 10 ms between replies and the
next call, and measures gaps with no outstanding request. It compares
the revision without pre-pinning the store, so capture includes any
pending version work.

Measure both real background saves in each fresh server. The second
save reuses the spawned worker. Inside the worker, validation and
streaming JSON generation exclude the measured chunk writes. Output
covers the remaining worker work, including UTF-8 conversion, temporary
file creation, writes, flush and fsync. Publication includes backup
rotation, primary replacement, and directory sync. Other time includes
worker startup, transfer, scheduling and instrumentation. All stage
times below are in milliseconds.

| Background tasks | Save | Bytes | Pin | Encode | Output | Publish | Other | Total |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | First | 7,480,793 | 0.032 | 302.275 | 56.542 | 13.566 | 769.405 | 1,141.820 |
| 10,000 | Reused | 7,480,793 | 0.016 | 274.013 | 56.605 | 14.732 | 37.533 | 382.900 |
| 100,000 | First | 74,774,693 | 0.037 | 2,983.338 | 339.406 | 13.679 | 966.164 | 4,302.624 |
| 100,000 | Reused | 74,774,694 | 0.024 | 2,842.420 | 369.289 | 14.861 | 342.835 | 3,569.428 |

The full window includes each Ping overlapping any part of the
asynchronous write. The worker window requires a Ping to start and
finish during validation, encoding or output. Rest records the first
25 Pings before saving. The gap column covers the full window.

| Background tasks | Window | Pings | Median / p95 / max ms | Max gap ms | Inside worker | Inside p95 ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 10,000 | Rest | 25 | 2.566 / 3.465 / 12.002 | 10.708 | – | – |
| 10,000 | First | 90 | 2.111 / 2.823 / 3.424 | 11.779 | 28 | 3.023 |
| 10,000 | Reused | 31 | 2.121 / 3.634 / 14.294 | 10.631 | 26 | 3.225 |
| 100,000 | Rest | 25 | 2.874 / 6.703 / 9.824 | 10.757 | – | – |
| 100,000 | First | 336 | 2.282 / 3.024 / 4.504 | 10.882 | 259 | 3.002 |
| 100,000 | Reused | 278 | 2.287 / 3.173 / 47.325 | 10.715 | 250 | 3.034 |

Both files were mode 0600. The worker revision matched the revision
selected on the service thread. Each rotated backup matched the
previous primary by SHA-256. Creating a hard link to retain the first
primary during setup had changed the backup algorithm. The driver now
compares content and copies the rotated second save only after shutdown.

Restart on the same address using that second background checkpoint
as primary. The first server's clean shutdown includes a separate final
synchronous save which took place after draining the worker. Restore
includes load and reconstruction. Startup includes restore and the
first query version. Times are milliseconds.

| Background tasks | First shutdown | Load | Reconstruct | Restore | Query version | Start |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 524.90 | 181.00 | 1,336.31 | 1,532.58 | 526.03 | 2,134.30 |
| 100,000 | 4,765.70 | 2,128.49 | 13,875.94 | 16,164.82 | 5,869.99 | 22,748.50 |

Each service restored in recovery halt. After resume and a fresh scan,
the submitted and active tasks still held the same generation, attempt,
credential, try count, status and two slots. Completing one task using
the other's attempt failed. The correct reports released both slots.
The queues drained, reservations returned to zero, both worker and
observer exited cleanly and no temporary checkpoint remained.

**Decision.** Keep the background encoding and ordered publication
path. All 735 overlapping Pings had one RPC each. All four p95 values
were below 4 ms. The largest observation was 47.325 ms. These Pings
measure local service responsiveness, separate from full reads or
workflow startup. The 100,000-task rebuild remains substantial. Measure
it against a concrete recovery-time objective before changing the
checkpoint format or construction semantics.

The installed selection passed 247 tests covering the new measurements,
v3 validation, failed publication and halt, damaged primary and backup,
backup preservation after fallback, cancellation and timeout, in-flight
and uncertain attempts, and worker exit on owner crash. The earlier
[local recovery scenarios](../tests/single-core.md) remain the basis for
the broader failover cases.
