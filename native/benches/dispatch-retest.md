# M12 service retest with the CLI repair

Run the [frozen CLI build](../tests/performance-revalidation.md#cli-startup-repair)
`0.1.1.dev364+g568599757` with the [verified artifacts](dispatch-repair.sha256).
The Python API still starts the service. All measured starts here
selected Rust service API 3 on CPython 3.14.3, Linux x86-64 under WSL2.
The [installation checks](../tests/performance-revalidation.md#installed-scenarios-with-the-cli-repair)
preceded the timed runs. The suite already had bytecode in its environment.
[Missing bytecode](cli-contention.md#frozen-cli-installation) remains a risk.
The [M12-P09 evidence table](performance-evidence.md) places these
measurements alongside the traced attempts and identifies gaps by build.

## Method

Follow the [same procedure](checkpoint-retest.md#method), including
the original [commands](service-capacity.md#reproduction) and
[frozen thresholds](acceptance.md). Use a separate private directory
per run, one workload at a time. Verify the installed owner, all
attempts, retries, errors, listener closure, resources and process exit.
Use [unrounded comparisons](repairs.md#unrounded-latency-checks).

All times below are milliseconds unless labeled otherwise. Use midpoint
medians and nearest upper ranks. Each Save population is the subset
that could overlap a file write. A dash means unmeasured. Report
confirmed containment separately. Loop measurements include loading
and shutdown. Resource tables give peak usage, minimum availability
and maximum swap growth. Retention tables report sampled peak / final
counts before shutdown. The observer holds weak references and samples
once a second. It cannot detect every transient reference.

## Three live equal-revision runs

The [previous third run](checkpoint-retest.md#repeatability-of-the-live-equal-revision-control)
missed the 200 ms CLI p95 threshold by 0.661458 ms. Repeat the
[additional live protocol](joint.md#additional-live-equal-revision-protocol)
three times with fresh services and four real Shell jobs per service.
All three reports passed. Each passed 20 comparisons including the
additional individual detail RPC checks. No required population in
this control was empty.

| Run | Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Loop | 31837 | 1.424 | 4.123 | 6.251 | 121.269 | 10158 | 1.352 | 3.419 | 6.009 | 114.922 |
| 1 | First | 4 | 948.323 | 1064.698 | 1064.698 | 1064.698 | 4 | 948.323 | 1064.698 | 1064.698 | 1064.698 |
| 1 | Detail bound | 114 | 2.250 | 3.967 | 4.694 | 4.784 | 57 | 2.242 | 3.303 | 3.667 | 3.667 |
| 1 | Detail RPC | 267 | 1.832 | 3.365 | 12.540 | 14.173 | 134 | 1.845 | 2.845 | 7.363 | 12.540 |
| 1 | Equal | 84 | 6.986 | 10.833 | 12.238 | 12.238 | 48 | 7.081 | 10.762 | 11.111 | 11.111 |
| 1 | Sparse | 20 | 9.509 | 13.383 | 13.493 | 13.493 | 12 | 9.420 | 13.493 | 13.493 | 13.493 |
| 1 | Child CLI | 36 | 111.435 | 155.327 | 156.252 | 156.252 | 12 | 112.618 | 127.635 | 127.635 | 127.635 |
| 1 | Child RPC | 36 | 5.275 | 11.173 | 14.763 | 14.763 | 12 | 5.208 | 7.561 | 7.561 | 7.561 |
| 2 | Loop | 31433 | 1.410 | 4.131 | 6.286 | 124.979 | 9875 | 1.317 | 3.560 | 5.924 | 103.342 |
| 2 | First | 4 | 935.462 | 1027.362 | 1027.362 | 1027.362 | 4 | 935.462 | 1027.362 | 1027.362 | 1027.362 |
| 2 | Detail bound | 114 | 2.212 | 2.867 | 3.102 | 3.296 | 57 | 2.238 | 3.036 | 3.296 | 3.296 |
| 2 | Detail RPC | 268 | 1.810 | 3.256 | 10.381 | 11.476 | 135 | 1.876 | 2.845 | 11.276 | 11.476 |
| 2 | Equal | 85 | 6.890 | 10.599 | 11.808 | 11.808 | 48 | 6.515 | 10.565 | 10.825 | 10.825 |
| 2 | Sparse | 20 | 8.729 | 13.422 | 16.156 | 16.156 | 12 | 8.979 | 13.422 | 13.422 | 13.422 |
| 2 | Child CLI | 36 | 112.703 | 164.783 | 167.636 | 167.636 | 12 | 118.255 | 127.612 | 127.612 | 127.612 |
| 2 | Child RPC | 36 | 5.527 | 17.895 | 21.276 | 21.276 | 12 | 5.249 | 8.068 | 8.068 | 8.068 |
| 3 | Loop | 31529 | 1.407 | 3.938 | 6.264 | 144.250 | 9889 | 1.310 | 3.168 | 5.990 | 90.179 |
| 3 | First | 4 | 933.100 | 1048.665 | 1048.665 | 1048.665 | 4 | 933.100 | 1048.665 | 1048.665 | 1048.665 |
| 3 | Detail bound | 114 | 2.374 | 3.077 | 3.988 | 4.106 | 57 | 2.445 | 3.077 | 3.376 | 3.376 |
| 3 | Detail RPC | 267 | 1.920 | 3.239 | 7.947 | 13.675 | 134 | 2.031 | 3.187 | 7.947 | 13.675 |
| 3 | Equal | 85 | 7.131 | 11.575 | 14.167 | 14.167 | 48 | 7.174 | 11.905 | 14.167 | 14.167 |
| 3 | Sparse | 20 | 9.704 | 14.955 | 15.090 | 15.090 | 12 | 10.524 | 14.955 | 14.955 | 14.955 |
| 3 | Child CLI | 36 | 113.206 | 144.655 | 147.711 | 147.711 | 12 | 115.981 | 131.247 | 131.247 | 131.247 |
| 3 | Child RPC | 36 | 5.420 | 17.029 | 18.466 | 18.466 | 12 | 5.420 | 8.142 | 8.142 | 8.142 |

The [original run](joint.md#live-equal-revision-results) had a loop
maximum of 33,357.499 ms overall and 21,285.192 ms in the save subset.
The worst maxima over these three runs were 144.250 and 114.922 ms.
The worst CLI p95 was 164.783 ms overall and 131.247 ms during possible
saves, down from 596.838 and 479.265 ms. The slowest four calls in
each run were Init. The pre-RPC column includes interpreter startup.

| Run | Command | Before RPC | RPC | After RPC | Total |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | init | 115.061 | 14.763 | 26.428 | 156.252 |
| 1 | init | 115.997 | 11.133 | 28.196 | 155.327 |
| 1 | init | 118.237 | 7.767 | 24.303 | 150.307 |
| 1 | init | 110.958 | 11.173 | 27.712 | 149.843 |
| 2 | init | 122.007 | 21.276 | 24.354 | 167.636 |
| 2 | init | 122.408 | 17.895 | 24.480 | 164.783 |
| 2 | init | 107.737 | 15.928 | 25.997 | 149.662 |
| 2 | init | 106.973 | 5.516 | 20.144 | 132.633 |
| 3 | init | 109.777 | 11.108 | 26.826 | 147.711 |
| 3 | init | 101.588 | 18.466 | 24.600 | 144.655 |
| 3 | init | 112.679 | 4.585 | 23.345 | 140.610 |
| 3 | init | 99.890 | 12.110 | 25.581 | 137.581 |

Each run completed all 157 window operations, four disconnects and
one expected denial. No calls required a retry, reset or rebuild.
All four scheduled opens and their 244 pages fit inside the first
write. Of 124 unchanged markers per run only those with the same
revision count as Equal. Each of the three extra waves put 16 equal
reads, four changed reads and four Meter calls fully inside writes.
Only the 12 extra Meter calls were in the CLI save population.
Each process made exactly one successful RPC.

| Run | Waves | Equal / same markers | Equal inside | Sparse inside | Meter inside | Observed / counted saves | Recovery bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 3 | 84 / 124 | 48 | 12 | 12 | 10 / 8 | 81460012 |
| 2 | 3 | 85 / 124 | 48 | 12 | 12 | 10 / 8 | 81460009 |
| 3 | 3 | 85 / 124 | 48 | 12 | 12 | 10 / 8 | 81460023 |

The following wall times include client startup. Compare the original
run with the **first** repeat. Begin still takes seconds to finish
while the event loop serves other work.

| Command | Runs old / new | Total old | Total new | Median old | Median new | p95 old | p95 new |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| load | 11 / 11 | 192040.370 | 16997.786 | 19238.315 | 1580.806 | 21297.565 | 1740.020 |
| begin | 1 / 1 | 40538.263 | 7907.145 | 40538.263 | 7907.145 | 40538.263 | 7907.145 |
| suspend | 3 / 3 | 10452.418 | 559.353 | 3403.021 | 185.692 | 3698.256 | 190.460 |
| resume | 3 / 3 | 10302.494 | 555.180 | 3437.509 | 186.212 | 3473.843 | 187.731 |

| Load | Samples | RSS MiB | Artifact MiB | Processes | FDs | Threads | Free RAM GiB | Free disk GiB | Swap rise MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 312 | 3754.30 | 261.08 | 25 | 167 | 144 | 26.65 | 796.95 | 0.00 |
| 2 | 308 | 3714.69 | 183.56 | 25 | 162 | 129 | 26.68 | 796.69 | 0.00 |
| 3 | 309 | 3762.19 | 183.56 | 25 | 169 | 144 | 26.64 | 796.44 | 0.00 |

| Load | Samples | Seen | Old roots | Snapshots | Captures | Query leases | Full leases | Active or waiting | Reserved |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 318 | 63 | 1 / 0 | 5 / 0 | 3 / 0 | 5 / 4 | 0 / 0 | 0 / 0 | 3 / 0 |
| 2 | 314 | 61 | 1 / 0 | 5 / 0 | 0 / 0 | 5 / 4 | 0 / 0 | 0 / 0 | 0 / 0 |
| 3 | 315 | 57 | 1 / 0 | 5 / 0 | 1 / 0 | 5 / 4 | 0 / 0 | 0 / 0 | 1 / 0 |

The four query leases at the last sample had no retained old root,
summary snapshot or active capture. All three services closed their
listeners and exited normally within the resource limits. Verified
each final checkpoint against the recorded digest and mode 0600.
Recovery found 104,728 nodes including 100,000 tasks, four completed
attempts, meter 63 and the resumed marker.

## Checkpoint probe

Repeat the [four-window checkpoint probe](checkpoint-retest.md#cap-004-checkpoint-probe)
without the extra unchanged bursts or Meter waves. All 37 actions
ran. Four disconnects and one expected denial occurred. There were no
retries, resets or unexpected failures. All four opens and all 244
summary pages fit entirely inside the initial write. Each of the
three changed waves qualified on its first attempt, with 12 changed
refreshes inside writes.

All 15 observed threshold checks passed. The four unchanged markers
all moved to a newer revision, and none of the 24 child calls overlapped
a write. Those gaps remain unmeasured here. See the
[separate live runs](#three-live-equal-revision-runs) for both populations.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 22254 | 1.474 | 5.344 | 6.381 | 121.252 | 6689 | 1.372 | 4.498 | 6.086 | 94.620 |
| Loop in windows | 9134 | 1.358 | 2.287 | 2.504 | 6.438 | 3041 | 1.242 | 2.187 | 2.401 | 6.438 |
| Scheduled first summary | 4 | 967.876 | 1063.761 | 1063.761 | 1063.761 | 4 | 967.876 | 1063.761 | 1063.761 | 1063.761 |
| Textual first paint | 1 | 1315.168 | 1315.168 | 1315.168 | 1315.168 | 1 | 1315.168 | 1315.168 | 1315.168 | 1315.168 |
| Marker detail bound | 24 | 2.498 | 3.230 | 3.806 | 3.806 | 12 | 2.580 | 3.230 | 3.230 | 3.230 |
| Detail RPC | 58 | 2.024 | 8.092 | 13.969 | 13.969 | 29 | 2.143 | 6.898 | 7.167 | 7.167 |
| Unchanged marker | 4 | 6.587 | 10.824 | 10.824 | 10.824 | 0 | — | — | — | — |
| Scheduled sparse | 20 | 9.236 | 14.799 | 14.838 | 14.838 | 12 | 9.947 | 14.838 | 14.838 | 14.838 |
| Catch-up | 4 | 9.211 | 13.420 | 13.420 | 13.420 | 0 | — | — | — | — |
| Expected denial | 1 | 6.121 | 6.121 | 6.121 | 6.121 | 0 | — | — | — | — |
| Child CLI | 24 | 106.325 | 147.399 | 158.335 | 158.335 | 0 | — | — | — | — |
| Before first RPC | 24 | 84.728 | 113.322 | 129.449 | 129.449 | 0 | — | — | — | — |
| Child RPC | 24 | 5.006 | 8.816 | 8.844 | 8.844 | 0 | — | — | — | — |
| After last RPC | 24 | 15.360 | 25.717 | 33.720 | 33.720 | 0 | — | — | — | — |

Wall times of the same control commands before and after the repairs
include launching the client.

| Command | Runs old / new | Total old | Total new | Median old | Median new | p95 old | p95 new |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| load | 11 / 11 | 191306.843 | 16790.555 | 19156.895 | 1568.720 | 21137.473 | 1748.645 |
| begin | 1 / 1 | 38615.994 | 7633.879 | 38615.994 | 7633.879 | 38615.994 | 7633.879 |
| suspend | 3 / 3 | 10029.037 | 567.014 | 3244.861 | 189.914 | 3559.376 | 192.047 |
| resume | 3 / 3 | 9883.598 | 540.378 | 3297.850 | 179.336 | 3333.597 | 186.562 |

| Load | Samples | RSS MiB | Artifact MiB | Processes | FDs | Threads | Free RAM GiB | Free disk GiB | Swap rise MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Probe | 218 | 3727.47 | 182.76 | 25 | 161 | 127 | 26.67 | 796.18 | 0.00 |

| Load | Samples | Seen | Old roots | Snapshots | Captures | Query leases | Full leases | Active or waiting | Reserved |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Probe | 223 | 44 | 1 / 0 | 5 / 0 | 0 / 0 | 5 / 4 | 0 / 0 | 0 / 0 | 0 / 0 |

Five of seven observed publications counted toward the periodic check.
All 24 commands ran once with matching identity and a successful RPC.
The service stopped normally. The 81,460,021-byte file passed digest
and permission checks. Recovery verified the 104,728 nodes, four
completed attempts, meter 3 and the resumed marker.

## Full streams during saves and job updates

Use the [fifth reader](joint-retest.md#full-stream-during-real-child-reports)
with `--full-stream`. Three complete streams fit inside three
checkpoint writes. Each verified a stable view of 104,728 nodes,
all four worker identities, the prior Meter values and the completion
proof. All 389 RPCs per stream succeeded, including capability and
cancellation. All 12 extra Meter calls and 60 scheduled refreshes,
including their RPCs, fit inside the write and between the first
and last full page replies.

| Meter | Prior | Write ms | Stream ms | Pages inside / all | Commands | Refreshes | Record bytes | Reply bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 61 | 3 | 10479.037 | 9706.313 | 387 / 387 | 4 | 20 | 60261763 | 60627695 |
| 62 | 61 | 10321.869 | 6114.719 | 387 / 387 | 4 | 20 | 60261773 | 60627705 |
| 63 | 62 | 9922.962 | 6255.794 | 387 / 387 | 4 | 20 | 60261771 | 60627703 |

All 157 operations completed, including four disconnects and one
expected denial. No retry, reset or unexpected failure occurred.
All four scheduled opens with their 244 pages fit inside the initial
write. Three changed waves qualified on three attempts. Twelve of
20 changed refreshes and 48 of 84 equal-revision refreshes completed
inside writes. The other 40 unchanged markers had a newer revision.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 31431 | 1.376 | 4.869 | 6.303 | 138.407 | 9743 | 1.235 | 5.092 | 6.218 | 82.841 |
| Loop in windows | 18434 | 1.290 | 2.342 | 5.652 | 7.610 | 6255 | 1.166 | 4.233 | 6.134 | 7.610 |
| Scheduled first summary | 4 | 919.857 | 1027.059 | 1027.059 | 1027.059 | 4 | 919.857 | 1027.059 | 1027.059 | 1027.059 |
| Textual first paint | 1 | 1350.707 | 1350.707 | 1350.707 | 1350.707 | 1 | 1350.707 | 1350.707 | 1350.707 | 1350.707 |
| Marker detail bound | 114 | 2.486 | 4.581 | 6.237 | 8.137 | 57 | 2.766 | 5.837 | 8.137 | 8.137 |
| Detail RPC | 268 | 1.813 | 3.755 | 11.085 | 14.389 | 135 | 1.805 | 4.576 | 11.085 | 12.734 |
| Unchanged marker | 124 | 7.400 | 23.627 | 26.792 | 27.354 | 60 | 8.386 | 25.513 | 27.354 | 27.354 |
| Scheduled equal | 84 | 7.214 | 25.039 | 27.354 | 27.354 | 48 | 8.386 | 26.252 | 27.354 | 27.354 |
| Scheduled sparse | 20 | 10.169 | 96.618 | 101.159 | 101.159 | 12 | 10.934 | 101.159 | 101.159 | 101.159 |
| Catch-up | 4 | 8.529 | 12.728 | 12.728 | 12.728 | 0 | — | — | — | — |
| Expected denial | 1 | 7.929 | 7.929 | 7.929 | 7.929 | 0 | — | — | — | — |
| Child CLI | 36 | 111.537 | 147.807 | 153.314 | 153.314 | 12 | 125.173 | 138.021 | 138.021 | 138.021 |
| Before first RPC | 36 | 88.667 | 109.954 | 110.055 | 110.055 | 12 | 101.768 | 109.954 | 109.954 | 109.954 |
| Child RPC | 36 | 5.200 | 15.681 | 22.488 | 22.488 | 12 | 4.887 | 11.656 | 11.656 | 11.656 |
| After last RPC | 36 | 17.485 | 25.607 | 28.509 | 28.509 | 12 | 18.795 | 21.246 | 21.246 | 21.246 |

All 20 measured latency checks passed. Sparse refresh reached
101.159 ms, compared with a worst 16.156 ms across the three
[controls without the full stream](#three-live-equal-revision-runs).
The limit is 200 ms. This comparison alone cannot isolate the
reader's contribution. The longest full stream took 9.706 seconds.

| Load | Samples | RSS MiB | Artifact MiB | Processes | FDs | Threads | Free RAM GiB | Free disk GiB | Swap rise MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Full | 307 | 3752.40 | 183.84 | 24 | 167 | 148 | 26.64 | 795.92 | 0.00 |

| Load | Samples | Seen | Old roots | Snapshots | Captures | Query leases | Full leases | Active or waiting | Reserved |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Full | 314 | 60 | 1 / 0 | 5 / 0 | 0 / 0 | 5 / 4 | 1 / 0 | 1 / 0 | 0 / 0 |

Eight of ten observed publications counted toward the periodic check.
The last sample had zero full leases, waiting readers or old roots.
The service shut down normally. Verified the 81,460,069-byte checkpoint
digest, permissions, tree shape, four completed attempts, meter 63 and
the resumed marker.

## CAP-001 halted trees

All 18 reads across 1k, 10k and 100k tasks succeeded without retry.
The five field groups and 90,000-byte wide field were verified.
Each read matched the [previous build](checkpoint-retest.md#cap-001-halted-tree)
in node count, RPC count and reply bytes. All six 100k reads returned
101,051 nodes. The first summary took 934.006 ms and the first full
stream took 11,970.205 ms. The 5 s target applies to the summary.
Of seven observed publications, one overlapped a full stream. No
summary overlapped a write. This scenario starts no jobs.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 19194 | 1.546 | 5.972 | 7.843 | 166.103 | 1322 | 1.060 | 2.227 | 2.411 | 2.527 |
| 1k summary | 3 | 8.224 | 22.368 | 22.368 | 22.368 | 0 | — | — | — | — |
| 1k full | 3 | 82.873 | 162.197 | 162.197 | 162.197 | 0 | — | — | — | — |
| 10k summary | 3 | 64.508 | 123.188 | 123.188 | 123.188 | 0 | — | — | — | — |
| 10k full | 3 | 733.300 | 1280.362 | 1280.362 | 1280.362 | 0 | — | — | — | — |
| 100k summary | 3 | 919.202 | 934.006 | 934.006 | 934.006 | 0 | — | — | — | — |
| 100k full | 3 | 6966.589 | 11970.205 | 11970.205 | 11970.205 | 1 | 6140.770 | 6140.770 | 6140.770 | 6140.770 |

| Read | RPCs | Reply bytes |
| --- | ---: | ---: |
| 1k summary | 3 | 341421 |
| 1k full | 27 | 2674329 |
| 10k summary | 15 | 3404748 |
| 10k full | 162 | 23448282 |
| 100k summary | 150 | 34049058 |
| 100k full | 1488 | 231184089 |

| Phase | n | Median | p95 | p99 | Max | Over 250 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| setup | 139 | 1.455 | 6.355 | 7.684 | 8.867 | 0 |
| measure-1000 | 4052 | 1.490 | 2.467 | 2.760 | 44.041 | 0 |
| build-10000 | 417 | 3.777 | 6.693 | 11.429 | 19.283 | 0 |
| measure-10000 | 3641 | 1.472 | 2.501 | 5.721 | 140.505 | 0 |
| build-100000 | 4141 | 3.965 | 6.667 | 20.528 | 166.103 | 0 |
| measure-100000 | 6804 | 1.223 | 2.556 | 6.572 | 16.908 | 0 |

The highest loop delay occurred while building the large tree. It
fell from 4,720.774 to 166.103 ms. Whole-run p99 increased from
6.264 to 7.843 ms. No sample exceeded 250 ms. All five available
comparisons met the limits.

| Load | Samples | RSS MiB | Artifact MiB | Processes | FDs | Threads | Free RAM GiB | Free disk GiB | Swap rise MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Halted | 190 | 1962.33 | 287.26 | 4 | 60 | 47 | 28.28 | — | — |

| Load | Samples | Seen | Old roots | Snapshots | Captures | Query leases | Full leases | Active or waiting | Reserved |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Halted | 195 | 58 | 0 / 0 | 3 / 2 | 0 / 0 | 1 / 1 | 1 / 0 | 1 / 0 | 0 / 0 |

At the last sample there were two cached summaries, one query
lease, zero predecessors and zero full leases. This scenario has
no expiry interval. The server shut down without intervention.

## CAP-002 mixed load

Four rounds over 120.0005 seconds completed 16 distinct Shell jobs,
32 Meter updates and 64 successful child commands. Both job
concurrency bounds were four. The two timed readers completed 59
summaries and 59 full streams with zero failures or retries. They
use a two-second cadence and reconnect after 30 reads. Neither
reader overlapped the five observed writes. Both loop populations
passed their p99 and maximum checks. Save p99 is the maximum of
only 45 samples.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 12065 | 1.411 | 2.382 | 2.562 | 29.771 | 45 | 1.329 | 2.398 | 2.630 | 2.630 |
| Summary | 59 | 13.457 | 27.697 | 32.658 | 32.658 | 0 | — | — | — | — |
| Full stream | 59 | 73.709 | 95.493 | 103.168 | 103.168 | 0 | — | — | — | — |

| Read | RPCs | Reply bytes |
| --- | ---: | ---: |
| Summary | 59 | 6630457 |
| Full stream | 413 | 45574671 |

| Load | Samples | RSS MiB | Artifact MiB | Processes | FDs | Threads | Free RAM GiB | Free disk GiB | Swap rise MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| CAP-002 | 117 | 334.82 | 3.46 | 25 | 140 | 75 | 29.93 | — | — |

| Load | Samples | Seen | Old roots | Snapshots | Captures | Query leases | Full leases | Active or waiting | Reserved |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| CAP-002 | 121 | 33 | 0 / 0 | 20 / 20 | 0 / 0 | 1 / 1 | 1 / 0 | 0 / 0 | 0 / 0 |

The short run retained 20 cached summaries and one query lease at
the final sample with no predecessors or full leases. It includes
no expiry phase. The service stopped normally. The original workload
counts child outcomes. The [traced workloads](child-retest.md#method)
measure individual CLI times separately.

## CAP-003 endurance

A single uninterrupted run covered 7200.0046 seconds including 600
seconds of warmup. The suite process used `-X faulthandler` for
diagnostics after the [earlier interrupted run](child-retest.md#interrupted-traced-cap-003).
The workload and service commands were unchanged. There were
240 rounds, 960 distinct Shell attempts, 1,920 real Meter reports
and 3,840 successful commands. Both process concurrency bounds were
four. There were 364 periodic publications through settling.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 733253 | 1.331 | 2.324 | 2.487 | 34.910 | 4234 | 1.255 | 2.276 | 2.438 | 18.757 |
| Summary | 3532 | 10.031 | 19.090 | 23.836 | 39.850 | 25 | 9.902 | 15.018 | 16.164 | 16.164 |
| Full stream | 3532 | 76.632 | 99.622 | 113.961 | 146.155 | 22 | 73.513 | 103.471 | 117.820 | 117.820 |
| Slow cancellation | 48 | 2019.686 | 2027.361 | 2039.414 | 2039.414 | 6 | 2020.685 | 2039.414 | 2039.414 | 2039.414 |

| Read | RPCs | Reply bytes |
| --- | ---: | ---: |
| Summary | 3532 | 396943139 |
| Full stream | 24724 | 2728417850 |
| Slow cancellation | 144 | 7506328 |

The two concurrent readers issued 3,531 summaries and 3,532 full
streams. Median gaps between consecutive starts were 2.001 s for
both, with maximum gaps of 2.655 and 2.653 s including reconnects.
After settling, one final summary started 7,335.166 s from the
beginning of the workload. All 48 intentionally slow reads were
cancelled and none reported completion. All other reads completed.
No RPC failed or required a retry. All four loop limits passed.

| Phase | n | Median | p95 | p99 | Max | Over 250 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| setup | 144 | 1.458 | 6.251 | 6.685 | 9.694 | 0 |
| warmup | 59900 | 1.334 | 2.327 | 2.494 | 28.790 | 0 |
| steady | 659565 | 1.328 | 2.322 | 2.485 | 34.910 | 0 |
| settle | 13644 | 1.449 | 2.374 | 2.509 | 3.551 | 0 |

### Growth and expiry

Recomputed medians for the first and last 600 seconds of steady
state using 580 and 581 resource samples. The median timestamps were
1.667040 hours apart. The table uses owned process totals. The
[server alone](performance-evidence.md#endurance-and-exceptions)
grew by 3.632 MiB/h over those same windows.

| Measure | First | Last | Change | Limit |
| --- | ---: | ---: | ---: | ---: |
| RSS MiB | 260.95 | 296.46 | 21.301 MiB/h | 64 MiB/h |
| FDs | 62 | 62 | 0 | 32 |
| Threads | 50 | 51 | 1 | 32 |

| Load | Samples | RSS MiB | Artifact MiB | Processes | FDs | Threads | Free RAM GiB | Free disk GiB | Swap rise MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| CAP-003 | 7089 | 525.80 | 63.53 | 25 | 145 | 108 | 29.82 | — | — |

| Load | Samples | Seen | Old roots | Snapshots | Captures | Query leases | Full leases | Active or waiting | Reserved |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| CAP-003 | 7295 | 1904 | 1 / 0 | 28 / 1 | 1 / 0 | 1 / 1 | 2 / 0 | 1 / 0 | 1 / 0 |

There were 133 quiet samples in the 135-second settling interval.
The last was 732.171 ms before the final query. Old roots, cached
summaries, captures, query and full leases, waiting work and
reservations were all zero then. The probe created one new
snapshot and one query lease. All owned listeners closed and the
server exited normally. This run bounds growth over two hours only.

## CAP-004 small monitor

The 34-node service executed all 25 scheduled actions across four
windows including four disconnects and the expected denial. No
retries, resets or unexpected failures occurred. One real Shell job
completed Init, Meter and Complete in one successful RPC each. Both
observed publications missed all CLI and window operations. Only
loop delay has a save subset. All 12 available checks passed.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 2112 | 1.386 | 2.393 | 3.202 | 65.954 | 31 | 1.137 | 2.354 | 2.367 | 2.367 |
| Loop in windows | 239 | 1.152 | 2.179 | 2.339 | 2.366 | 0 | — | — | — | — |
| Scheduled first summary | 4 | 26.165 | 205.057 | 205.057 | 205.057 | 0 | — | — | — | — |
| Textual first paint | 1 | 500.681 | 500.681 | 500.681 | 500.681 | 0 | — | — | — | — |
| Marker detail bound | 15 | 1.794 | 4.661 | 4.661 | 4.661 | 0 | — | — | — | — |
| Detail RPC | 36 | 1.679 | 4.351 | 5.790 | 5.790 | 0 | — | — | — | — |
| Unchanged marker | 4 | 9.759 | 14.527 | 14.527 | 14.527 | 0 | — | — | — | — |
| Scheduled equal | 4 | 9.759 | 14.527 | 14.527 | 14.527 | 0 | — | — | — | — |
| Scheduled sparse | 8 | 8.681 | 13.249 | 13.249 | 13.249 | 0 | — | — | — | — |
| Catch-up | 4 | 8.217 | 13.412 | 13.412 | 13.412 | 0 | — | — | — | — |
| Expected denial | 1 | 2.251 | 2.251 | 2.251 | 2.251 | 0 | — | — | — | — |
| Child CLI | 3 | 131.741 | 165.058 | 165.058 | 165.058 | 0 | — | — | — | — |
| Before first RPC | 3 | 103.710 | 126.085 | 126.085 | 126.085 | 0 | — | — | — | — |
| Child RPC | 3 | 6.378 | 8.501 | 8.501 | 8.501 | 0 | — | — | — | — |
| After last RPC | 3 | 19.529 | 32.989 | 32.989 | 32.989 | 0 | — | — | — | — |

| Load | Samples | RSS MiB | Artifact MiB | Processes | FDs | Threads | Free RAM GiB | Free disk GiB | Swap rise MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Small | 20 | 364.35 | 0.01 | 10 | 106 | 92 | 29.90 | 795.54 | 0.00 |

| Load | Samples | Seen | Old roots | Snapshots | Captures | Query leases | Full leases | Active or waiting | Reserved |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Small | 22 | 10 | 0 / 0 | 17 / 17 | 0 / 0 | 8 / 8 | 0 / 0 | 0 / 0 | 0 / 0 |

The first physical Textual paint took 500.681 ms. The three child
commands are too few for a stable tail estimate. The last sample
still had 17 summaries and eight query leases. This short workload
does not exercise their expiry. The suite verified one completion,
meter 100 and the suspended marker in a 28,304-byte checkpoint.
This small case records its digest without a retained recovery copy.

## CAP-004 ten cycles with 100,000 tasks

All 65 window operations ran with four independent windows and four
jobs. Four disconnects and one expected denial occurred. There were
no retries, resets or unexpected failures. Each of the 52 CLI calls
made exactly one successful RPC. Of 23 publications, 21 counted
toward the periodic check. No CLI or window operation overlapped a
write. Use the [live controls](#three-live-equal-revision-runs)
for measured overlap. All 12 available checks passed.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 70776 | 1.400 | 2.392 | 5.900 | 150.320 | 22781 | 1.322 | 2.267 | 5.364 | 88.551 |
| Loop in windows | 60560 | 1.375 | 2.288 | 2.490 | 8.286 | 20013 | 1.304 | 2.196 | 2.348 | 3.196 |
| Scheduled first summary | 4 | 1619.833 | 1650.104 | 1650.104 | 1650.104 | 0 | — | — | — | — |
| Textual first paint | 1 | 1344.582 | 1344.582 | 1344.582 | 1344.582 | 0 | — | — | — | — |
| Marker detail bound | 45 | 2.316 | 5.930 | 15.300 | 15.300 | 0 | — | — | — | — |
| Detail RPC | 108 | 2.148 | 12.163 | 17.150 | 23.739 | 0 | — | — | — | — |
| Unchanged marker | 4 | 8.502 | 11.576 | 11.576 | 11.576 | 0 | — | — | — | — |
| Scheduled equal | 4 | 8.502 | 11.576 | 11.576 | 11.576 | 0 | — | — | — | — |
| Scheduled sparse | 48 | 9.716 | 15.184 | 18.167 | 18.167 | 0 | — | — | — | — |
| Steady from start | 40 | 7.526 | 11.921 | 17.484 | 17.484 | 0 | — | — | — | — |
| Catch-up | 4 | 8.712 | 12.188 | 12.188 | 12.188 | 0 | — | — | — | — |
| Expected denial | 1 | 6.264 | 6.264 | 6.264 | 6.264 | 0 | — | — | — | — |
| Child CLI | 52 | 109.558 | 194.841 | 209.724 | 209.724 | 0 | — | — | — | — |
| Before first RPC | 52 | 86.803 | 136.544 | 142.706 | 142.706 | 0 | — | — | — | — |
| Child RPC | 52 | 5.314 | 9.217 | 19.119 | 19.119 | 0 | — | — | — | — |
| After last RPC | 52 | 16.686 | 44.403 | 56.115 | 56.115 | 0 | — | — | — | — |

Compared with the [original monitor](joint.md#cap-004-100k-with-ten-steady-cycles),
loop maximum went from 31,580.700 to 150.320 ms overall and from
3,153.250 to 8.286 ms during window activity. Loop p99 rose from
2.326 to 5.900 ms. Child p95 went from 478.823 to 194.841 ms
and p99 from 616.146 to 209.724 ms. The p95 margin is 5.159 ms.
Of four concurrent Init calls, three took 188.957 through 198.105 ms.
The fourth took 209.724 ms with 142.706 ms before its RPC, 10.903 ms
inside it and 56.115 ms after it. All 44 Meter calls finished within
129.225 ms and all four Complete calls within 110.918 ms.

The following control times include client startup.

| Command | Runs old / new | Total old | Total new | Median old | Median new | p95 old | p95 new |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| load | 11 / 11 | 192511.079 | 17256.327 | 19287.954 | 1591.934 | 21189.646 | 1916.073 |
| begin | 1 / 1 | 38164.807 | 7953.173 | 38164.807 | 7953.173 | 38164.807 | 7953.173 |
| suspend | 7 / 7 | 23372.351 | 1320.442 | 3232.856 | 184.923 | 3530.395 | 201.990 |
| resume | 6 / 6 | 19849.779 | 1124.692 | 3275.043 | 187.195 | 3576.916 | 191.725 |

| Load | Samples | RSS MiB | Artifact MiB | Processes | FDs | Threads | Free RAM GiB | Free disk GiB | Swap rise MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Large | 695 | 3539.73 | 185.81 | 22 | 140 | 105 | 26.76 | 795.28 | 0.00 |

| Load | Samples | Seen | Old roots | Snapshots | Captures | Query leases | Full leases | Active or waiting | Reserved |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Large | 705 | 121 | 1 / 0 | 5 / 0 | 3 / 0 | 5 / 4 | 0 / 0 | 0 / 0 | 3 / 0 |

The 81,460,023-byte checkpoint matched its recorded digest and
permissions. Recovery confirmed 11 Flows, 4,716 containers, 100,000
tasks, the suspended marker, meter 10 and all four completed attempts.
The server and four windows shut down cleanly.

### Two further ten-cycle runs

Given the 5.159 ms margin in run 1, repeat twice without changing
the inputs, timing or installation. Each fresh service completed
the 65 window operations, four disconnects, one expected denial and
52 successful commands without retry, reset or unexpected failure.
Both passed all 12 measured comparisons. Only the loop has a save
population. Report all attempts separately.

| Run | Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | Loop | 70670 | 1.409 | 2.384 | 5.902 | 125.784 | 22722 | 1.335 | 2.267 | 5.325 | 99.039 |
| 2 | Loop in windows | 60573 | 1.389 | 2.288 | 2.478 | 13.857 | 19843 | 1.313 | 2.195 | 2.340 | 6.812 |
| 2 | Scheduled first summary | 4 | 1631.919 | 1673.347 | 1673.347 | 1673.347 | 0 | — | — | — | — |
| 2 | Textual first paint | 1 | 1266.301 | 1266.301 | 1266.301 | 1266.301 | 0 | — | — | — | — |
| 2 | Marker detail bound | 45 | 2.406 | 3.791 | 9.731 | 9.731 | 0 | — | — | — | — |
| 2 | Detail RPC | 110 | 2.124 | 11.528 | 16.214 | 19.302 | 0 | — | — | — | — |
| 2 | Unchanged marker | 4 | 6.906 | 11.826 | 11.826 | 11.826 | 0 | — | — | — | — |
| 2 | Scheduled equal | 4 | 6.906 | 11.826 | 11.826 | 11.826 | 0 | — | — | — | — |
| 2 | Scheduled sparse | 48 | 8.847 | 13.298 | 26.570 | 26.570 | 0 | — | — | — | — |
| 2 | Steady from start | 40 | 7.163 | 10.895 | 24.634 | 24.634 | 0 | — | — | — | — |
| 2 | Catch-up | 4 | 9.396 | 12.132 | 12.132 | 12.132 | 0 | — | — | — | — |
| 2 | Expected denial | 1 | 5.076 | 5.076 | 5.076 | 5.076 | 0 | — | — | — | — |
| 2 | Child CLI | 52 | 107.975 | 149.468 | 162.559 | 162.559 | 0 | — | — | — | — |
| 2 | Before first RPC | 52 | 86.040 | 114.910 | 118.749 | 118.749 | 0 | — | — | — | — |
| 2 | Child RPC | 52 | 5.225 | 10.721 | 18.302 | 18.302 | 0 | — | — | — | — |
| 2 | After last RPC | 52 | 16.570 | 25.509 | 27.627 | 27.627 | 0 | — | — | — | — |
| 3 | Loop | 70765 | 1.421 | 2.373 | 5.870 | 144.761 | 22858 | 1.334 | 2.281 | 5.380 | 85.720 |
| 3 | Loop in windows | 60559 | 1.397 | 2.283 | 2.455 | 11.151 | 20028 | 1.304 | 2.208 | 2.349 | 4.049 |
| 3 | Scheduled first summary | 4 | 1603.812 | 1639.081 | 1639.081 | 1639.081 | 0 | — | — | — | — |
| 3 | Textual first paint | 1 | 1315.560 | 1315.560 | 1315.560 | 1315.560 | 0 | — | — | — | — |
| 3 | Marker detail bound | 45 | 2.292 | 3.976 | 5.778 | 5.778 | 0 | — | — | — | — |
| 3 | Detail RPC | 107 | 2.120 | 8.803 | 15.258 | 25.682 | 0 | — | — | — | — |
| 3 | Unchanged marker | 4 | 9.045 | 11.197 | 11.197 | 11.197 | 0 | — | — | — | — |
| 3 | Scheduled equal | 4 | 9.045 | 11.197 | 11.197 | 11.197 | 0 | — | — | — | — |
| 3 | Scheduled sparse | 48 | 9.865 | 13.579 | 14.920 | 14.920 | 0 | — | — | — | — |
| 3 | Steady from start | 40 | 8.336 | 11.193 | 11.436 | 11.436 | 0 | — | — | — | — |
| 3 | Catch-up | 4 | 8.673 | 14.055 | 14.055 | 14.055 | 0 | — | — | — | — |
| 3 | Expected denial | 1 | 4.894 | 4.894 | 4.894 | 4.894 | 0 | — | — | — | — |
| 3 | Child CLI | 52 | 108.973 | 136.670 | 148.002 | 148.002 | 0 | — | — | — | — |
| 3 | Before first RPC | 52 | 87.237 | 105.896 | 112.885 | 112.885 | 0 | — | — | — | — |
| 3 | Child RPC | 52 | 5.034 | 8.411 | 11.537 | 11.537 | 0 | — | — | — | — |
| 3 | After last RPC | 52 | 16.286 | 24.339 | 26.640 | 26.640 | 0 | — | — | — | — |

CLI p95 was 194.841, 149.468 and 136.670 ms. Each estimate depends
on the third slowest of just 52 calls. The four slowest processes
in every run were the concurrent Init calls. The 209.724 ms call
in run 1 was the only one above 200 ms in these 156 invocations.
The single worst observation and variability still matter for
deployments with synchronized job starts.

| Run | Command | Before RPC | RPC | After RPC | Total |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | init | 142.706 | 10.903 | 56.115 | 209.724 |
| 1 | init | 140.367 | 9.217 | 48.521 | 198.105 |
| 1 | init | 135.018 | 19.119 | 40.703 | 194.841 |
| 1 | init | 136.544 | 8.010 | 44.403 | 188.957 |
| 2 | init | 118.749 | 18.302 | 25.509 | 162.559 |
| 2 | init | 114.910 | 10.685 | 27.627 | 153.221 |
| 2 | init | 118.060 | 5.236 | 26.171 | 149.468 |
| 2 | init | 109.641 | 10.721 | 24.805 | 145.167 |
| 3 | init | 109.885 | 11.537 | 26.580 | 148.002 |
| 3 | init | 112.885 | 11.246 | 23.811 | 147.942 |
| 3 | init | 105.360 | 4.670 | 26.640 | 136.670 |
| 3 | init | 105.896 | 5.498 | 24.339 | 135.733 |

Each run used 11 Load calls, one Begin, seven Suspend and six
Resume commands. The last two maxima include client startup and
are distinct from the event loop and refresh checks.

| Run | Observed / periodic saves | Recovery bytes | Load total | Begin | Suspend max | Resume max | Checks |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 23 / 21 | 81460023 | 17256.327 | 7953.173 | 201.990 | 191.725 | 12 |
| 2 | 23 / 21 | 81460023 | 17130.953 | 8050.766 | 196.238 | 213.673 | 12 |
| 3 | 23 / 21 | 81460034 | 16574.254 | 7932.817 | 195.672 | 196.393 | 12 |

| Load | Samples | RSS MiB | Artifact MiB | Processes | FDs | Threads | Free RAM GiB | Free disk GiB | Swap rise MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 695 | 3539.73 | 185.81 | 22 | 140 | 105 | 26.76 | 795.28 | 0.00 |
| 2 | 694 | 3536.48 | 185.81 | 22 | 140 | 105 | 26.77 | 795.02 | 0.00 |
| 3 | 696 | 3550.10 | 185.81 | 22 | 140 | 105 | 26.75 | 794.77 | 0.00 |

| Load | Samples | Seen | Old roots | Snapshots | Captures | Query leases | Full leases | Active or waiting | Reserved |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 705 | 121 | 1 / 0 | 5 / 0 | 3 / 0 | 5 / 4 | 0 / 0 | 0 / 0 | 3 / 0 |
| 2 | 704 | 115 | 1 / 0 | 5 / 0 | 4 / 0 | 5 / 4 | 0 / 0 | 0 / 0 | 4 / 0 |
| 3 | 705 | 127 | 1 / 0 | 5 / 0 | 3 / 0 | 5 / 4 | 0 / 0 | 0 / 0 | 3 / 0 |

Every service stopped without intervention. All three files passed
the digest and mode checks. Each restored the expected 104,728
nodes, meter 10, the suspended marker and four completed attempts.
No old root or active full lease remained at the last sample.
