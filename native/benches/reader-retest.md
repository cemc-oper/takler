# M12 full reads after the repairs

Use the [query repair](../tests/performance-revalidation.md#query-publication-repair)
with the [same installed packages](query-repair.sha256) as the
[joint monitor](joint-retest.md). Follow the [original commands](joint.md#reproduction)
and [control protocol](joint.md#fixed-tree-controls) on the same
WSL2 CPython 3.14.3 host. Run sequentially in fresh processes with
`TAKLER_CORE_BACKEND=rust` and assertions enabled. The Python host and
the loopback client share one process. High-water RSS includes fixture
construction and excludes the checkpoint subprocess. Use the
[capacity tests](capacity-retest.md) for owned process totals.

Times are milliseconds unless specified. Use midpoint medians and
nearest upper ranks. The rest and save groups are disjoint. The
[fixed driver](full_service.py) observes the actual temporary inode,
checks the installed file and verifies that publication advances the
service revision. A request that starts in the write counts as overlapping.
Containment requires the same temporary file before and after the call.

## Unchanged versions and ordinary details

| Operation | Condition | n | Median | p95 | p99 | Max | Inside |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Equal revision | rest | 10 | 3.897 | 5.219 | 5.219 | 5.219 | 0 |
| Detail | rest | 10 | 2.546 | 3.111 | 3.111 | 3.111 | 0 |
| Equal revision | save | 10 | 3.258 | 5.217 | 5.217 | 5.217 | 10 |
| Detail | save | 10 | 1.838 | 2.331 | 2.331 | 2.331 | 10 |

Both processes retained revision 1 across all reads. Each performed
ten capability calls, ten deltas and ten details after loading the
100,101-node summary. Both received 11,110 JSON bytes. All 20 operations
in the second process fit inside the same 74,783,600-byte write.
Publication advanced the service to revision 2. Each maximum was higher
than in the [initial control](joint.md#equal-revision-control). The
largest unchanged refresh at 5.219 ms and the largest detail at
3.111 ms remained below 100 and 200 ms respectively.

## Fixed full snapshots

Each row includes three fresh processes. Counts and bytes are per
attempt. Reply bytes include the capability and cancellation responses.
For a refusal, time, traffic and memory stop at the failed operation
and cleanup. The 5 s target applies to summary reads only.

| Fields | API | Condition | n | Median | p95 | p99 | Max | Refused | Overlap / inside | RPCs | Reply bytes | Peak RSS median MiB | Peak RSS max MiB |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | stream | rest | 3 | 9592.812 | 9831.688 | 9831.688 | 9831.688 | 0 | 0 / 0 | 309 | 47866139 | 1120.523 | 1120.875 |
| Standard | stream | save | 3 | 9673.394 | 9803.702 | 9803.702 | 9803.702 | 0 | 3 / 0 | 309 | 47866139 | 1125.621 | 1125.691 |
| Standard | assemble | rest | 3 | 10336.955 | 10459.000 | 10459.000 | 10459.000 | 0 | 0 / 0 | 309 | 47866139 | 1597.441 | 1597.820 |
| Standard | assemble | save | 3 | 9828.395 | 10120.355 | 10120.355 | 10120.355 | 0 | 3 / 0 | 309 | 47866139 | 1602.961 | 1603.563 |
| Wide | stream | rest | 3 | 16227.730 | 16494.678 | 16494.678 | 16494.678 | 0 | 0 / 0 | 1136 | 255223113 | 2126.148 | 2127.176 |
| Wide | stream | save | 3 | 15762.686 | 15920.310 | 15920.310 | 15920.310 | 0 | 3 / 0 | 1136 | 255223113 | 2358.609 | 2364.500 |
| Wide | assemble | rest | 3 | 11463.431 | 11699.705 | 11699.705 | 11699.705 | 3 | 0 / 0 | 715 | 160570463 | 2523.238 | 2524.109 |
| Wide | assemble | save | 3 | 10406.187 | 10666.553 | 10666.553 | 10666.553 | 3 | 3 / 0 | 715 | 160570463 | 2717.195 | 2717.527 |

The twelve standard reads and six wide streams consumed 100,101 nodes
each at revision 1. The client verified total count, digest, record
bytes and endpoint values. Complete streams carried 47,559,448 standard
or 254,359,448 wide record bytes. The latter shape adds a distinct
2,048-character value per task. All twelve save runs started reading
during the intended write and finished after publication. The standard
and wide checkpoints contained 74,783,600 and 282,483,600 bytes.

Each attempt made one capability call, 307, 1,134 or 713 full page
calls and one cancellation. No chunk request, retry, transport error
or retained full lease was observed. All six wide assemblies stopped
with `resource_exhausted` after 160,570,463 reply bytes. They remain
**incomplete**. The [client](../../src/takler/client/full_snapshot.py)
charges three times the expanded canonical size against 640 MiB.
For this shape consume `iter_full_snapshot()` through its
`FullSnapshotComplete` proof. The [original results](joint.md#full-detail-control)
had the same outcomes, calls and bytes.

The median standard stream at rest moved from 9,497.766 to
9,592.812 ms. The wide stream during a save moved from 15,195.708 to
15,762.686 ms. All six completed groups were slightly slower by
median in this sample. Three measurements per cell do not establish
a persistent regression. The extra query checks protect the consistency
of concurrent reads. They do not reduce the volume of a full snapshot.

## Two readers while state changes

Use [live_full.py](live_full.py) with the [same barriers and queue checks](repairs.md#concurrent-full-readers-on-a-changing-version).
Under the same installed host, run
`python -B -m native.benches.live_full` in seven fresh processes in
the order shown. Add `--wide` for wide fields. The first five runs
leave the default 200 ms between a completed change and the next
command. The last two use `--write-ms 10`. This is a delay between
commands, so achieved rates depend on response time.

Before opening the two readers, occupy both path selection workers and
both waiting slots. A fifth request must fail with the worker limit.
Check the owner limit on a third lease. Close one client after the
root and cancel another after its first page, then reuse the capacity.
Open the stream at revision 1 and the assembler at revision 2. Hold
their first replies until the suspended version is being saved. Alternate
Suspend and Resume while both readers continue. The stream must see
the original state, a completed assembly must see the suspension,
the live service must finish resumed and recovery must retain suspension.

Loop delays are measured against the 10 ms grid from queue checks
through the final live scoped read and drain. Fixture construction,
independent restore and shutdown lie outside this interval. The save
subset extends from the last absence check through publication of
the matched file. Each gap and all timings below are in milliseconds
unless explicitly marked.

### Loop wakeups

| Run · fields · gap | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 · Standard · 200 | 1997 | 1.763 | 8.463 | 14.427 | 92.389 | 318 | 2.101 | 7.946 | 10.641 | 18.721 |
| 2 · Wide · 200 | 2896 | 0.897 | 3.330 | 5.471 | 86.392 | 441 | 0.917 | 3.477 | 5.357 | 5.995 |
| 3 · Standard · 200 | 1985 | 1.789 | 9.189 | 13.988 | 132.511 | 317 | 1.817 | 9.633 | 13.227 | 18.054 |
| 4 · Wide · 200 | 2940 | 0.877 | 3.448 | 5.439 | 75.260 | 432 | 0.962 | 3.841 | 5.772 | 7.529 |
| 5 · Standard · 200 | 1986 | 1.813 | 8.601 | 13.883 | 107.007 | 313 | 2.054 | 8.908 | 15.236 | 20.112 |
| 6 · Wide · 10 | 3666 | 0.819 | 2.921 | 4.792 | 92.698 | 487 | 0.838 | 2.854 | 4.596 | 15.293 |
| 7 · Standard · 10 | 2383 | 1.519 | 8.753 | 13.494 | 95.667 | 317 | 1.943 | 9.865 | 15.703 | 20.536 |

### Control command wall time

| Run · fields · gap | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 · Standard · 200 | 90 | 11.524 | 33.150 | 39.198 | 39.198 | 15 | 17.452 | 38.556 | 38.556 | 38.556 |
| 2 · Wide · 200 | 124 | 6.928 | 11.887 | 16.538 | 18.111 | 22 | 6.857 | 11.327 | 18.111 | 18.111 |
| 3 · Standard · 200 | 90 | 13.073 | 32.224 | 37.751 | 37.751 | 16 | 12.548 | 33.542 | 33.542 | 33.542 |
| 4 · Wide · 200 | 126 | 7.712 | 13.447 | 15.365 | 17.256 | 21 | 6.782 | 13.962 | 17.256 | 17.256 |
| 5 · Standard · 200 | 90 | 13.040 | 28.091 | 35.627 | 35.627 | 15 | 13.404 | 35.627 | 35.627 | 35.627 |
| 6 · Wide · 10 | 1802 | 6.508 | 11.390 | 14.241 | 24.494 | 261 | 6.275 | 12.300 | 15.290 | 24.494 |
| 7 · Standard · 10 | 856 | 11.141 | 31.590 | 40.476 | 43.462 | 118 | 12.316 | 32.627 | 40.873 | 42.123 |

### Overlapping readers and retained state

The reader times include the barriers. The peak retained charge includes
cache and lease reservations. Host RSS includes independent recovery.
Each field size uses the same page sizes and limits as the fixed controls.

| Run · fields · gap | Stream s | Assembly or refusal s | Final revision | Released | Peak reserved MiB | Peak cache MiB | Host RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 · Standard · 200 | 20.521 | 19.890 | 92 | 90 | 521.23 | 77.15 | 2328.59 |
| 2 · Wide · 200 | 28.758 | 23.130 refused | 126 | 124 | 1409.01 | 192.00 | 4030.48 |
| 3 · Standard · 200 | 20.695 | 20.074 | 92 | 90 | 521.23 | 77.15 | 2329.46 |
| 4 · Wide · 200 | 29.235 | 23.051 refused | 128 | 126 | 1409.01 | 192.00 | 4021.66 |
| 5 · Standard · 200 | 20.628 | 19.735 | 92 | 90 | 521.23 | 77.15 | 2329.12 |
| 6 · Wide · 10 | 36.718 | 29.442 refused | 1804 | 1802 | 1409.01 | 192.00 | 3852.51 |
| 7 · Standard · 10 | 24.627 | 24.077 | 858 | 856 | 521.23 | 77.15 | 2331.24 |

All seven streams and four standard assemblies verified 100,101 nodes.
The streams used the same RPC counts and bytes as the fixed controls.
The standard assemblies took 309 RPCs and 47,866,138 reply bytes at
revision 2. The three wide assemblies again stopped at 713 pages,
715 total RPCs and 160,570,463 reply bytes. These are refusals. The
two early release tests consumed one node and one page respectively,
the latter at 296 standard or 82 wide nodes. No transport retry or
unexpected RPC failure occurred.

Of 3,178 successful edits, 468 overlapped saves. The maximum loop
delay was 132.511 ms overall and 20.536 ms during saves. The two
shortest-gap runs added 2,658 edits with a maximum delay of 95.667 ms.
The largest measured generation 0 and 1 collections were 113.555 and
0.002 ms respectively. No generation 2 collection was recorded. All
seven loop p99s and maxima in each population were below the original
50 and 250 ms limits. The [two earlier file synchronization anomalies](repairs.md#separating-file-synchronization-from-loop-delay)
did not recur here. Their original causes remain unresolved.

At peak the sampled charge was 1,477,456,422 bytes against 1,610,612,736.
The maximum cache charge was 201,323,829 bytes, just 2,763 bytes below
the limit. No expansion of either budget was needed. All 3,178 tracked
old versions released before recovery. The final scoped read, checkpoint
restore, original GC thresholds, absence of active or waiting readers
and release of the cache on close were checked each time. Checkpoints
contained 74,783,599 or 282,483,599 bytes. These two-client tests do
not quantify other field shapes, offered rates or filesystem stalls.

## Fixed reads with the checkpoint repair

Use the [checkpoint repair](../tests/performance-revalidation.md#checkpoint-process-lifetime-repair)
and its [14 wheel hashes](checkpoint-repair.sha256) with the
[fixed-tree protocol](joint.md#fixed-tree-controls). All 26 fresh
processes matched the [query repair](#fixed-full-snapshots) on outcome,
record and reply lengths, RPC counts and checkpoint bytes. Times are
milliseconds. Each timed operation in the save group began during the
write. Inside requires the same temporary inode at the end.

| Operation | Condition | n | Median | p95 | p99 | Max | Overlap | Inside |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Equal revision | rest | 10 | 2.632 | 5.164 | 5.164 | 5.164 | 0 | 0 |
| Detail | rest | 10 | 1.297 | 2.312 | 2.312 | 2.312 | 0 | 0 |
| Equal revision | save | 10 | 2.733 | 4.418 | 4.418 | 4.418 | 10 | 10 |
| Detail | save | 10 | 1.576 | 2.945 | 2.945 | 2.945 | 10 | 10 |

The two fixed services started at revision 1 with 100,101 nodes.
All 20 deltas held the same revision and all 20 details matched the
requested path and parameter group. The 20 save operations finished
during one 74,783,600-byte write. The final revision advanced to 2.
Both groups met the 100 ms equal and 200 ms detail limits.

| Fields | API | Condition | n | Median | p95 | p99 | Max | Refused | Overlap / inside | RPCs | Reply bytes | Peak RSS median MiB | Peak RSS max MiB |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | stream | rest | 3 | 9597.940 | 9757.981 | 9757.981 | 9757.981 | 0 | 0 / 0 | 309 | 47866139 | 1120.672 | 1120.941 |
| Standard | stream | save | 3 | 9408.771 | 9692.484 | 9692.484 | 9692.484 | 0 | 3 / 0 | 309 | 47866139 | 1126.285 | 1126.410 |
| Standard | assemble | rest | 3 | 10282.649 | 10305.425 | 10305.425 | 10305.425 | 0 | 0 / 0 | 309 | 47866139 | 1597.629 | 1601.406 |
| Standard | assemble | save | 3 | 10205.956 | 10417.222 | 10417.222 | 10417.222 | 0 | 3 / 0 | 309 | 47866139 | 1603.582 | 1606.957 |
| Wide | stream | rest | 3 | 16147.019 | 16549.175 | 16549.175 | 16549.175 | 0 | 0 / 0 | 1136 | 255223113 | 2110.801 | 2111.320 |
| Wide | stream | save | 3 | 15067.644 | 15414.645 | 15414.645 | 15414.645 | 0 | 3 / 0 | 1136 | 255223113 | 2343.023 | 2343.328 |
| Wide | assemble | rest | 3 | 11729.017 | 12768.596 | 12768.596 | 12768.596 | 3 | 0 / 0 | 715 | 160570463 | 2522.887 | 2524.258 |
| Wide | assemble | save | 3 | 10946.477 | 11041.292 | 11041.292 | 11041.292 | 3 | 3 / 0 | 715 | 160570463 | 2716.961 | 2721.934 |

Eighteen full reads completed at the original revision. The 12 standard
reads and six wide streams verified 100,101 nodes each. Each save trial
ended after its temporary file disappeared. There were 307 standard
pages or 1,134 wide streaming pages plus one capability and one
cancellation call. The median wide stream overlapping a save took
15,067.644 ms, down from 15,762.686 ms on the query repair. Standard
assembly in this group increased from 9,828.395 to 10,205.956 ms.

All six wide assemblies returned `resource_exhausted` after 713 pages.
No partial tree qualified as complete. The time and RSS shown for these
requests measure the refusal and cleanup. The existing 640 MiB client
budget still applies. For this shape use `iter_full_snapshot()` through
the completion proof. Neither the transport nor the checkpoint failed,
and no full lease remained open.

## Concurrent reads with the checkpoint repair

Run [live_full.py](live_full.py) with the [same seven two-reader
workloads](#two-readers-while-state-changes) and the [same checkpoint
build as the fixed controls](#fixed-reads-with-the-checkpoint-repair).
Each service held a revision 1 stream and a revision 2 assembly while
a background checkpoint saved the suspension and the live task kept
changing. Include the pressure, early close and cancellation checks.
Gaps and latency values are in milliseconds.

### Loop delay during the two reads

| Run · fields · gap | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 · Standard · 200 | 1997 | 1.682 | 8.964 | 14.016 | 89.082 | 294 | 1.926 | 9.384 | 14.039 | 18.069 |
| 2 · Wide · 200 | 2927 | 0.882 | 3.320 | 5.321 | 82.000 | 424 | 0.933 | 3.877 | 5.949 | 6.932 |
| 3 · Standard · 200 | 1973 | 1.725 | 8.881 | 14.826 | 98.404 | 318 | 1.931 | 10.714 | 19.000 | 24.540 |
| 4 · Wide · 200 | 2927 | 0.901 | 3.300 | 5.537 | 87.440 | 435 | 1.015 | 3.845 | 6.166 | 7.025 |
| 5 · Standard · 200 | 1963 | 1.792 | 9.172 | 15.076 | 93.531 | 324 | 1.782 | 9.037 | 16.296 | 22.917 |
| 6 · Wide · 10 | 3630 | 0.788 | 3.010 | 4.917 | 80.949 | 611 | 0.886 | 3.485 | 4.980 | 8.011 |
| 7 · Standard · 10 | 2352 | 1.405 | 8.695 | 13.683 | 91.793 | 316 | 1.644 | 10.035 | 15.855 | 19.476 |

All seven loop p99s were at most 15.076 ms overall and 19.000 ms during
a save. The largest delay fell from 132.511 to 98.404 ms. The largest
save delay rose from 20.536 to 24.540 ms. The [earlier file synchronization
delays](repairs.md#separating-file-synchronization-from-loop-delay)
did not recur. This leaves storage stalls on other runs open. The
longest recorded generation 0 and 1 collections were 97.384 and
0.002 ms. No generation 2 collection occurred.

### Suspend and Resume while reading

| Run · fields · gap | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 · Standard · 200 | 90 | 11.808 | 28.721 | 38.261 | 38.261 | 15 | 9.615 | 26.847 | 26.847 | 26.847 |
| 2 · Wide · 200 | 126 | 7.871 | 12.591 | 16.661 | 18.982 | 21 | 6.957 | 16.661 | 18.982 | 18.982 |
| 3 · Standard · 200 | 90 | 11.454 | 30.589 | 35.750 | 35.750 | 16 | 9.733 | 27.947 | 27.947 | 27.947 |
| 4 · Wide · 200 | 126 | 6.949 | 12.380 | 15.313 | 15.866 | 21 | 6.950 | 14.464 | 15.866 | 15.866 |
| 5 · Standard · 200 | 90 | 13.134 | 30.401 | 40.199 | 40.199 | 16 | 11.237 | 30.401 | 30.401 | 30.401 |
| 6 · Wide · 10 | 1800 | 6.267 | 11.686 | 13.710 | 22.375 | 331 | 6.371 | 12.436 | 15.042 | 22.375 |
| 7 · Standard · 10 | 860 | 10.740 | 30.820 | 37.767 | 50.099 | 122 | 10.904 | 33.778 | 43.273 | 45.882 |

All 3,182 edits were applied, including 542 overlapping a write.
The two 10 ms gap runs contributed 2,660 edits. The final scoped
read saw the resumed state, and every restored file retained the
earlier suspension. Each applied edit had a distinct revision.
All 3,182 tracked predecessors were released.

### Fixed views and reader budgets

| Run · fields · gap | Stream s | Assembly or refusal s | Final revision | Released | Peak reserved MiB | Peak cache MiB | Peak RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 · Standard · 200 | 20.657 | 19.818 | 92 | 90 | 521.23 | 77.15 | 2329.38 |
| 2 · Wide · 200 | 29.084 | 23.204 refused | 128 | 126 | 1409.01 | 192.00 | 4052.37 |
| 3 · Standard · 200 | 20.471 | 19.635 | 92 | 90 | 521.23 | 77.15 | 2331.11 |
| 4 · Wide · 200 | 29.095 | 23.423 refused | 128 | 126 | 1409.01 | 192.00 | 4019.01 |
| 5 · Standard · 200 | 20.456 | 19.890 | 92 | 90 | 521.23 | 77.15 | 2331.10 |
| 6 · Wide · 10 | 36.333 | 29.141 refused | 1802 | 1800 | 1409.01 | 192.00 | 3856.89 |
| 7 · Standard · 10 | 24.350 | 23.959 | 862 | 860 | 521.23 | 77.15 | 2335.46 |

All seven streams and four standard assemblies delivered 100,101
nodes each. The three wide assemblies again stopped at 713 pages.
RPC counts, reply bytes, cancellation positions, checkpoints and
the two expected pressure errors matched the [prior runs](#overlapping-readers-and-retained-state).
The fifth worker request and third reader lease were denied. Both
active readers could proceed after a close and an early cancellation.

Peak retention reached 1,477,456,422 of 1,610,612,736 bytes including
the cache. The cache reached 201,323,829 bytes, 2,763 below its
limit before rounding. The original GC thresholds were restored.
No active reader, waiting work or pending checkpoint remained after
drain. The cache was cleared on close.
