# M12 joint latency after the repairs

Use the [installed query repair](../tests/performance-revalidation.md#query-publication-repair)
on CPython 3.14.3 with the [14 frozen wheels](query-repair.sha256).
These runs extend the [five service loads](capacity-retest.md#repeat-on-the-query-repair)
on the same Linux x86-64 WSL2 host. Python starts the server with the
Rust owner selected explicitly. Python remains the default.

## Method

Follow the [original commands](joint.md#reproduction) with the new wheels,
the same workload files, the [probe hash and limits](candidate.md#workloads-and-decision)
and the original [observer](observe.py). Run sequentially in fresh private
directories with no competing load. Verify the scenario verdict, ownership,
checkpoints, all attempts, cleanup and listener closure. Use
[review.py](review.py) and the [same definitions](joint.md#how-to-read-the-monitor)
for the timing tables. Count scheduled dispatch, every RPC and full process
exit where applicable. Retain failures, retries and delays outside windows.

Times are milliseconds unless specified. The median uses the midpoint and
the tails use the nearest upper rank. The save columns give the subset with
possible overlap from temporary file creation through primary rename.
Count each event once. Zero samples leave the measurement open.
Check containment separately using the upper creation and lower rename
bounds on a matched file. Compare control command walls with the
[previous runs](joint.md#results) using the same start and end events.

## CAP-004 checkpoint probe

All 37 window operations ran, including four disconnects and the expected
denial. No unexpected failures, retries or resets occurred. All four cold
opens and their 244 pages fit entirely inside the write. Each of three
requested marker waves qualified on the first attempt. Twelve of the 20
changed refreshes fit inside writes, including all of their RPCs.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 22177 | 1.351 | 5.309 | 6.231 | 121.109 | 6743 | 1.271 | 4.365 | 6.018 | 96.538 |
| Loop in windows | 9091 | 1.256 | 2.178 | 2.352 | 6.320 | 2997 | 1.180 | 2.128 | 2.818 | 6.320 |
| Scheduled first summary | 4 | 953.235 | 1072.685 | 1072.685 | 1072.685 | 4 | 953.235 | 1072.685 | 1072.685 | 1072.685 |
| Textual first paint | 1 | 1414.973 | 1414.973 | 1414.973 | 1414.973 | 1 | 1414.973 | 1414.973 | 1414.973 | 1414.973 |
| Scheduled unchanged marker | 4 | 6.995 | 11.849 | 11.849 | 11.849 | 0 | — | — | — | — |
| Scheduled sparse | 20 | 9.978 | 15.684 | 20.176 | 20.176 | 12 | 11.478 | 20.176 | 20.176 | 20.176 |
| Catch-up | 4 | 8.234 | 11.642 | 11.642 | 11.642 | 0 | — | — | — | — |
| Marker detail bound | 24 | 2.559 | 4.013 | 4.473 | 4.473 | 12 | 2.992 | 4.013 | 4.013 | 4.013 |
| Detail RPC | 60 | 2.259 | 11.120 | 33.823 | 33.823 | 29 | 2.509 | 11.120 | 21.618 | 21.618 |
| Expected denial | 1 | 8.845 | 8.845 | 8.845 | 8.845 | 0 | — | — | — | — |
| Child CLI | 24 | 129.133 | 171.354 | 172.661 | 172.661 | 0 | — | — | — | — |
| Before first RPC | 24 | 103.938 | 127.988 | 133.436 | 133.436 | 0 | — | — | — | — |
| Child RPC | 24 | 5.128 | 8.439 | 13.180 | 13.180 | 0 | — | — | — | — |
| After last RPC | 24 | 19.816 | 31.493 | 35.678 | 35.678 | 0 | — | — | — | — |

The whole-run loop maximum fell from 31,603.293 to 121.109 ms. The
largest delay was during Load. No sample exceeded 250 ms. During saves
the maximum was 96.538 ms. The 24 CLI calls included four Init, 16 Meter
and four Complete commands, each with one successful RPC. CLI p95 fell
from 543.356 to 171.354 ms and p99 from 690.668 to 172.661 ms. None
overlapped a save. All four unchanged marker reads advanced the service
revision. They cannot qualify equal-revision latency.

| Control | Count | Old total s | New total s | Old max ms | New median ms | New p95 / p99 / max ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| load | 11 | 191.307 | 16.513 | 21137.473 | 1526.940 | 1871.754 |
| begin | 1 | 38.616 | 7.684 | 38615.994 | 7684.165 | 7684.165 |
| suspend | 3 | 10.029 | 0.558 | 3559.376 | 186.743 | 189.845 |
| resume | 3 | 9.884 | 0.578 | 3333.597 | 189.861 | 200.224 |

Seven writes matched published files, five after loading. An
81,459,913-byte periodic checkpoint restored four completed attempts,
meter 3 and an unsuspended marker. The service stopped cleanly.

## Live equal-revision control

Follow the original [extra refresh protocol](joint.md#additional-live-equal-revision-protocol)
using [sync_control.py](sync_control.py). The 157 operations included
four disconnects and one expected denial. No unexpected failures,
retries or resets occurred. The four new opens and all 244 pages again
fit inside the write. All three changed waves qualified on their first
attempt. All 12 changed refreshes in those waves were fully contained.

| Meter | Sent | Equal | Entire operation inside | Equal and inside | Meter CLIs inside |
| --- | ---: | ---: | ---: | ---: | ---: |
| 61 | 40 | 25 | 20 | 16 | 4 |
| 62 | 40 | 28 | 20 | 16 | 4 |
| 63 | 40 | 28 | 20 | 16 | 4 |

The original four unchanged marker reads and 39 additional reads
advanced revisions. The other 81 had matching revisions and successful
delta calls. Of those, 48 fit inside writes from the scheduled start
through the last RPC and return. The save subset contains three bursts
of 16 observations.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 31186 | 1.309 | 4.122 | 6.109 | 128.235 | 9611 | 1.233 | 3.696 | 5.878 | 99.387 |
| Loop in windows | 18275 | 1.254 | 2.195 | 2.329 | 7.811 | 6108 | 1.174 | 2.092 | 2.185 | 7.811 |
| Scheduled first summary | 4 | 919.552 | 1028.985 | 1028.985 | 1028.985 | 4 | 919.552 | 1028.985 | 1028.985 | 1028.985 |
| Textual first paint | 1 | 1280.968 | 1280.968 | 1280.968 | 1280.968 | 1 | 1280.968 | 1280.968 | 1280.968 | 1280.968 |
| Scheduled unchanged marker | 124 | 6.790 | 11.030 | 11.471 | 11.823 | 60 | 6.652 | 10.873 | 11.471 | 11.471 |
| Scheduled equal | 81 | 6.788 | 10.882 | 11.823 | 11.823 | 48 | 6.750 | 10.869 | 10.898 | 10.898 |
| Scheduled sparse | 20 | 8.789 | 13.018 | 13.224 | 13.224 | 12 | 8.557 | 13.224 | 13.224 | 13.224 |
| Catch-up | 4 | 7.999 | 11.166 | 11.166 | 11.166 | 0 | — | — | — | — |
| Marker detail bound | 114 | 2.236 | 3.378 | 3.846 | 4.203 | 57 | 2.348 | 3.378 | 3.846 | 3.846 |
| Detail RPC | 271 | 1.782 | 3.326 | 13.134 | 19.987 | 136 | 1.847 | 3.531 | 13.134 | 19.987 |
| Expected denial | 1 | 4.608 | 4.608 | 4.608 | 4.608 | 0 | — | — | — | — |
| Child CLI | 36 | 131.400 | 168.441 | 169.368 | 169.368 | 12 | 140.995 | 168.441 | 168.441 | 168.441 |
| Before first RPC | 36 | 105.016 | 126.068 | 133.861 | 133.861 | 12 | 113.191 | 133.861 | 133.861 | 133.861 |
| Child RPC | 36 | 5.446 | 10.808 | 17.049 | 17.049 | 12 | 5.790 | 6.807 | 6.807 | 6.807 |
| After last RPC | 36 | 20.446 | 32.670 | 34.406 | 34.406 | 12 | 20.928 | 29.813 | 29.813 | 29.813 |

All joint latency limits passed in both populations. The largest
whole-run delay again occurred during loading. The maximum fell from
33,357.499 to 128.235 ms overall and from 21,285.192 to 99.387 ms during
saves. The 36 CLIs included four Init, 28 Meter and four Complete calls.
Each made one successful RPC. All 12 extra Meter commands and their
RPCs ran entirely inside writes. Whole-run CLI p95 fell from 596.838 to
168.441 ms and p99 from 707.400 to 169.368 ms. Save CLI p95 and p99
both fell from 479.265 to 168.441 ms. With only 12 observations the
save p95 is also the maximum. The p95 before the first RPC fell from
393.887 to 126.068 ms overall.

The loop p99 increased from 2.287 to 6.109 ms overall and from 2.208 to
5.878 ms during writes. Both remain below the 50 ms ceiling. The 10 ms
grid skips missed targets, so shorter pauses produce more observations
while loading. Even in the load phase the p99 was 9.784 ms.

| Control | Count | Old total s | New total s | Old max ms | New median ms | New p95 / p99 / max ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| load | 11 | 192.040 | 16.261 | 21297.565 | 1537.679 | 1658.804 |
| begin | 1 | 40.538 | 7.668 | 40538.263 | 7668.105 | 7668.105 |
| suspend | 3 | 10.452 | 0.578 | 3698.256 | 193.427 | 194.387 |
| resume | 3 | 10.303 | 0.577 | 3473.843 | 190.086 | 197.006 |

Ten writes matched published files, eight after loading. Recovery from
an 81,459,896-byte periodic file restored four completed attempts, meter
63 and the unsuspended marker. The server exited normally and released
its listener.

## Resource checks

The first table gives sampled peaks, minimum free resources and maximum
swap growth from startup. Peak RSS sums owned processes, including
shared memory. The second shows distinct sampled versions and peak /
last counts. Short-lived peaks may fall between samples.

| Load | Samples | RSS MiB | Artifact MiB | Processes | FDs | Threads | Free RAM GiB | Free disk GiB | Swap rise MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Probe | 218 | 3723.28 | 182.72 | 25 | 164 | 142 | 26.71 | 800.36 | 0.00 |
| Extra refreshes | 306 | 3762.72 | 183.50 | 25 | 168 | 143 | 26.66 | 800.11 | 0.00 |

| Load | Samples | Seen | Old roots | Snapshots | Captures | Query leases | Full leases | Active or waiting | Reserved |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Probe | 222 | 41 | 1 / 0 | 5 / 0 | 0 / 0 | 5 / 4 | 0 / 0 | 0 / 0 | 0 / 0 |
| Extra refreshes | 312 | 52 | 1 / 0 | 5 / 0 | 0 / 0 | 5 / 4 | 0 / 0 | 0 / 0 | 0 / 0 |

Both final live samples still had four query leases. Neither had an
older root, summary snapshot, full reader or waiting request. Neither
short run included a lease expiry interval. The [two-hour service
run](capacity-retest.md#repeat-on-the-query-repair) separately checked
expiry after settling. These local observations establish no guarantee
for a deployment with other storage, readers or submitters.

## Full stream during real child reports

Supplementary protocol recorded before running this control. Keep the
original [live equal-revision control](#live-equal-revision-control) as
an independent measurement. Repeat the same CAP-004 invocation in a
new private directory, adding `--full-stream` to
[sync_control.py](sync_control.py). Keep the same installed packages,
identity, tree, four live jobs, resource limits, observer, checkpoint
cadence, retry policy, 15 s per RPC and all joint latency thresholds.
Retain all runs. The full stream has a 300 s completion limit as in
CAP-001 and no 5 s summary target.

At each of the three additional writes, open a fifth authenticated
gRPC client in a thread in the suite process. Start the four real Meter
commands as soon as that client consumes the root. Leave it streaming
while the regular windows refresh five times each. Require the last
page to return after these refreshes. Check all four original worker
attempts and prior meter values, plus the full 104,728-node completion
proof. Include setup, page retrieval, validation, cancellation and
close in the stream wall time. The harness checks live worker values
and checkpoint recovery independently.

Inspect each `joint-stream-*.json` alongside the original receipts,
window and checkpoint logs. Count commands and scheduled refreshes
wholly between the first and last page responses **and** inside the
conservative write bounds, including all their RPCs. Report pages
inside the write separately from complete streams. The suite's
resource sampler includes the reader in the existing runner process.
A single concurrent stream exercises one additional client and leaves
other reader counts, transports and fault rates open.

### Simultaneous read and write results

The supplemental run passed. Every full stream from open through close
and all 1,161 of its combined full pages fit entirely inside the three
observed writes. Each consumed 104,728 nodes with the correct prior
values, identity and completion proof. Each issued 389 successful RPCs,
including one capability request and one cancellation, with no retries.
All 12 extra Meter CLIs and 60 scheduled writing refreshes completed
inside both the page response interval and the conservative write
bounds. Save length measures the latter interval in milliseconds.

| Meter change | Revision | Save length | Stream wall | Summed RPC | Pages inside / total | Reply bytes | Record bytes | CLI inside | Refreshes inside |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 → 61 | 199 | 9841.57 | 9021.409 | 5763.221 | 387 / 387 | 60627495 | 60261563 | 4 | 20 |
| 61 → 62 | 237 | 9887.382 | 5245.418 | 2110.234 | 387 / 387 | 60627528 | 60261596 | 4 | 20 |
| 62 → 63 | 275 | 10093.194 | 5128.016 | 1994.92 | 387 / 387 | 60627528 | 60261596 | 4 | 20 |

All 157 original and supplemental window operations ran, including
four disconnects and one expected denial. All four first summaries
and 244 summary pages were inside their intended checkpoint. Three
changed waves qualified in three attempts. There were 88 equal
revisions, including 48 inside writes. The four original unchanged
marker reads and 32 of the 120 additional ones advanced revisions.
There were no unexpected errors, retries or resets.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 31148 | 1.289 | 4.677 | 6.181 | 132.248 | 9513 | 1.149 | 4.957 | 6.152 | 94.965 |
| Loop in windows | 18220 | 1.247 | 2.242 | 5.629 | 7.299 | 6060 | 1.082 | 4.183 | 6.120 | 7.299 |
| Scheduled first summary | 4 | 972.041 | 1080.517 | 1080.517 | 1080.517 | 4 | 972.041 | 1080.517 | 1080.517 | 1080.517 |
| Textual first paint | 1 | 1434.865 | 1434.865 | 1434.865 | 1434.865 | 1 | 1434.865 | 1434.865 | 1434.865 | 1434.865 |
| Scheduled unchanged marker | 124 | 7.231 | 16.537 | 18.723 | 20.318 | 60 | 8.201 | 17.693 | 20.318 | 20.318 |
| Scheduled equal | 88 | 7.290 | 16.036 | 20.318 | 20.318 | 48 | 7.390 | 16.537 | 20.318 | 20.318 |
| Scheduled sparse | 20 | 9.086 | 13.088 | 14.409 | 14.409 | 12 | 9.375 | 13.088 | 13.088 | 13.088 |
| Catch-up | 4 | 8.409 | 11.886 | 11.886 | 11.886 | 0 | — | — | — | — |
| Marker detail bound | 114 | 2.585 | 6.118 | 7.167 | 7.708 | 57 | 4.394 | 6.840 | 7.708 | 7.708 |
| Detail RPC | 267 | 1.763 | 3.873 | 10.691 | 11.951 | 134 | 1.747 | 3.878 | 10.841 | 11.951 |
| Expected denial | 1 | 6.013 | 6.013 | 6.013 | 6.013 | 0 | — | — | — | — |
| Child CLI | 36 | 132.212 | 193.768 | 210.795 | 210.795 | 12 | 152.070 | 167.394 | 167.394 | 167.394 |
| Before first RPC | 36 | 105.246 | 144.777 | 149.563 | 149.563 | 12 | 119.485 | 135.445 | 135.445 | 135.445 |
| Child RPC | 36 | 5.265 | 21.315 | 22.697 | 22.697 | 12 | 5.723 | 10.374 | 10.374 | 10.374 |
| After last RPC | 36 | 21.461 | 43.321 | 43.543 | 43.543 | 12 | 24.376 | 28.422 | 28.422 | 28.422 |

All measured joint limits passed in both populations. The 193.768 ms
CLI p95 leaves 6.232 ms of headroom. One of 36 observations exceeded
200 ms. The slowest was an Init, before the supplemental streams.
Its 210.795 ms consisted of 144.777 ms before the RPC, 22.697 ms in
the RPC and 43.321 ms afterwards. The 12 Meter commands concurrent
with full reads peaked at 167.394 ms. The 200 ms limit applies to
p95. The p99 and maximum limits are 500 and 1,000 ms.

| Load | Samples | RSS MiB | Artifact MiB | Processes | FDs | Threads | Free RAM GiB | Free disk GiB | Swap rise MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| With streams | 305 | 3796.21 | 183.77 | 25 | 173 | 162 | 26.62 | 800.74 | 0.00 |

| Load | Samples | Seen | Old roots | Snapshots | Captures | Query leases | Full leases | Active or waiting | Reserved |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| With streams | 311 | 56 | 1 / 0 | 5 / 0 | 4 / 0 | 5 / 4 | 1 / 0 | 1 / 0 | 4 / 0 |

There were ten observed saves, eight after load. An 81,459,959-byte
periodic file restored four completed attempts, meter 63 and the
unsuspended marker. The last sample had four query leases and no
full lease, waiter or old root. The service and helpers stopped
normally. These three streams add evidence for the measured field
mix and read frequency only.
