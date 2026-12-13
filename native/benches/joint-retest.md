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
