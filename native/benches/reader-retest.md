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
