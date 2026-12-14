# M12-P09 performance evidence by build

**2026-12-14 · Local Linux x86-64 WSL2, CPython 3.14.3, loopback gRPC.**
The [CLI repair](../tests/performance-revalidation.md#cli-startup-repair)
at `568599757215` is the candidate. Python started each service with
Rust service API 3 as the sole scheduler. Fourteen completed runs met
the limits for the populations they measured. One additional traced
run crashed in the suite process. Empty windows, diagnostic failures
and earlier builds are identified below. This review uses existing
records only.

## Provenance and method

- Rechecked all 14 [wheel digests](dispatch-repair.sha256), the 130 tracked
  application modules and 135 installed files in each of the application
  and scenario environments. All 15 service logs identified
  `0.1.1.dev364+g568599757`, both native modules, API 3 and
  `owner rust takler_core_native.LiveCore`.
- Checked suite `077e571c8e44` against the [three workload hashes](acceptance.md#configuration-fingerprints),
  the [checkpoint probe](candidate.md#workloads-and-decision) and
  [child tracer](mixed_receipts.py). The observer experiment in the
  separate suite checkout contributed no evidence.
- For each completed private CAP directory, replayed
  `python3 -B native/benches/review.py --latency-checks PRIVATE_RUN`
  through the [offline reader](review.py). All 13 previously saved
  aggregates matched. The [complete traced repeat](child-retest.md#complete-long-repeat-with-the-cli-repair)
  supplies the fourteenth. Also checked the suite result, exit status,
  service cleanup, resources and CLI receipts. Both traced completions
  passed [worker, attempt and command order checks](mixed_receipts.py).
- Apply the [frozen rules](acceptance.md#measurement-and-decision-rules)
  to unrounded measurements in each run. Times below are milliseconds.
  Save means possible overlap with the observed file write, including
  uncertainty at either boundary. It is a subset of the whole run.
  Containment requires additional evidence. A dash means unmeasured.
  No samples are pooled between runs.

## Loop and child latency

All populated cells below met the applicable limits. Loop columns show
**p99 / maximum** (limits 50 / 250). CLI columns show **n / p95 / p99 /
maximum** (limits 200 / 500 / 1,000). RPC columns show **n / p95** for
the transport call alone. The child limit applies to the entire CLI.

| Run | Loop | Loop save | CLI | CLI save | RPC | RPC save |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| CAP-001 | 7.843 / 166.103 | 2.411 / 2.527 | — | — | — | — |
| CAP-002 | 2.562 / 29.771 | 2.630 / 2.630 | — | — | — | — |
| CAP-003 | 2.487 / 34.910 | 2.438 / 18.757 | — | — | — | — |
| CAP-004 small | 3.202 / 65.954 | 2.367 / 2.367 | 3 / 165.058 / 165.058 / 165.058 | — | 3 / 8.501 | — |
| 100k ten cycles 1 | 5.900 / 150.320 | 5.364 / 88.551 | 52 / 194.841 / 209.724 / 209.724 | — | 52 / 9.217 | — |
| 100k ten cycles 2 | 5.902 / 125.784 | 5.325 / 99.039 | 52 / 149.468 / 162.559 / 162.559 | — | 52 / 10.721 | — |
| 100k ten cycles 3 | 5.870 / 144.761 | 5.380 / 85.720 | 52 / 136.670 / 148.002 / 148.002 | — | 52 / 8.411 | — |
| 100k checkpoint probe | 6.381 / 121.252 | 6.086 / 94.620 | 24 / 147.399 / 158.335 / 158.335 | — | 24 / 8.816 | — |
| 100k equal 1 | 6.251 / 121.269 | 6.009 / 114.922 | 36 / 155.327 / 156.252 / 156.252 | 12 / 127.635 / 127.635 / 127.635 | 36 / 11.173 | 12 / 7.561 |
| 100k equal 2 | 6.286 / 124.979 | 5.924 / 103.342 | 36 / 164.783 / 167.636 / 167.636 | 12 / 127.612 / 127.612 / 127.612 | 36 / 17.895 | 12 / 8.068 |
| 100k equal 3 | 6.264 / 144.250 | 5.990 / 90.179 | 36 / 144.655 / 147.711 / 147.711 | 12 / 131.247 / 131.247 / 131.247 | 36 / 17.029 | 12 / 8.142 |
| 100k with full streams | 6.303 / 138.407 | 6.218 / 82.841 | 36 / 147.807 / 153.314 / 153.314 | 12 / 138.021 / 138.021 / 138.021 | 36 / 15.681 | 12 / 11.656 |
| Traced CAP-002 | 2.581 / 26.180 | 2.401 / 2.401 | 64 / 154.876 / 171.614 / 171.614 | — | 64 / 20.408 | — |
| Traced CAP-003 repeat | 2.540 / 33.767 | 2.502 / 22.677 | 3840 / 157.999 / 178.616 / 278.912 | 41 / 157.355 / 163.595 / 163.595 | 3840 / 18.688 | 17 / 15.203 |

[CAP-001](dispatch-retest.md#cap-001-halted-trees) starts no jobs.
[CAP-002](dispatch-retest.md#cap-002-mixed-load) and
[CAP-003](dispatch-retest.md#cap-003-endurance) verified 64 and 3,840
successful commands respectively through job outputs. The
[traced runs](child-retest.md#repeats-with-the-cli-repair) add per-command
timing. The [small monitor](dispatch-retest.md#cap-004-small-monitor)
and [three ten-cycle monitors](dispatch-retest.md#two-further-ten-cycle-runs)
had no child or window operations during writes. The narrowest ten-cycle
CLI p95 margin was 5.159 ms.

Each [equal-revision control](dispatch-retest.md#three-live-equal-revision-runs)
and the [full-stream control](dispatch-retest.md#full-streams-during-saves-and-job-updates)
placed 12 Meter calls fully inside saves. These 100k runs have no
concurrent Init sample during a save. The nine Init overlaps in the
traced long repeat belong to a 1,000-task background load.

## Queries at 100k tasks

Cells give **whole / save**. The first summary includes dispatch delay
and has a 5,000 ms p95 limit. Other columns show maxima. The limits are
200 ms for ordinary detail, 100 ms for equal-revision sync and 200 ms
for sparse sync. The separate detail RPC check uses 200 ms. A marker
that looks unchanged counts as equal only with a verified stable revision.

| Run | First p95 | Detail bound | Detail RPC | Equal | Sparse |
| --- | ---: | ---: | ---: | ---: | ---: |
| 100k ten cycles 1 | 1650.104 / — | 15.300 / — | 23.739 / — | 11.576 / — | 18.167 / — |
| 100k ten cycles 2 | 1673.347 / — | 9.731 / — | 19.302 / — | 11.826 / — | 26.570 / — |
| 100k ten cycles 3 | 1639.081 / — | 5.778 / — | 25.682 / — | 11.197 / — | 14.920 / — |
| 100k checkpoint probe | 1063.761 / 1063.761 | 3.806 / 3.230 | 13.969 / 7.167 | — / — | 14.838 / 14.838 |
| 100k equal 1 | 1064.698 / 1064.698 | 4.784 / 3.667 | 14.173 / 12.540 | 12.238 / 11.111 | 13.493 / 13.493 |
| 100k equal 2 | 1027.362 / 1027.362 | 3.296 / 3.296 | 11.476 / 11.476 | 11.808 / 10.825 | 16.156 / 13.422 |
| 100k equal 3 | 1048.665 / 1048.665 | 4.106 / 3.376 | 13.675 / 13.675 | 14.167 / 14.167 | 15.090 / 14.955 |
| 100k with full streams | 1027.059 / 1027.059 | 8.137 / 8.137 | 14.389 / 12.734 | 27.354 / 27.354 | 101.159 / 101.159 |

The [checkpoint probe](dispatch-retest.md#checkpoint-probe) put all
244 initial summary pages and 12 sparse refreshes inside writes.
All four nominally unchanged markers advanced revision. Each equal
control and the full-stream control independently verified 48 equal
and 12 sparse refreshes inside writes. In CAP-001 the three halted
100k summaries gave a p95 of 934.006 ms with no save overlap.

## Full reads by shape and API

| Build and shape | Streaming | Assembly |
| --- | --- | --- |
| [dev364 halted](dispatch-retest.md#cap-001-halted-trees), 101,051 nodes with a 90,000-byte field | Passed three 100k reads, one overlapping a save. Total 1,488 RPCs and 231,184,089 reply bytes | Unmeasured for this load |
| [dev364 live](dispatch-retest.md#full-streams-during-saves-and-job-updates), 104,728 nodes with four jobs | Passed three complete reads wholly inside writes, 387 pages and 389 RPCs each, 60,627,695 to 60,627,705 reply bytes per read. All 12 Meter calls and 60 refreshes occurred between the first and last page replies | Unmeasured for this load |
| dev364 fixed 100,101-node standard and wide fixtures | Both unmeasured | Both unmeasured |
| [dev342 fixed standard](reader-retest.md#fixed-reads-with-the-checkpoint-repair), historical | Six complete, 309 RPCs and 47,866,139 reply bytes each | Six complete with the same counts |
| [dev342 fixed wide](reader-retest.md#fixed-reads-with-the-checkpoint-repair), historical, 2,048 extra characters per task | Six complete, 1,136 RPCs and 255,223,113 reply bytes each | Six refusals at the 640 MiB budget, 715 RPCs and 160,570,463 reply bytes each. No complete tree |
| [dev342 concurrent](reader-retest.md#concurrent-reads-with-the-checkpoint-repair), historical | Four standard and three wide streams completed | Four standard completed and three wide requests were refused |

Each fixed dev342 cell includes three idle and three overlapping reads.
The latter started within a save and finished after it. The fixed
matrix and two-reader pressure test remain historical even though
13 of 14 wheels match. A single large field and a wide value on
every task exercise different memory requirements.

## Endurance and exceptions

Both complete dev364 endurance runs verified 240 rounds, 960 distinct
jobs, 48 expected cancellations, at least 7,200 s including warmup
and another 135 s of settling. All seven tracked counts were zero at
the last quiet sample before the final validation read. The suite
sums its owned processes. Rechecked the server separately by PID
and start time in the same first and last 600 s of steady traffic.

| Run and scope | RSS first / last MiB | MiB/h | FD change | Thread change |
| --- | ---: | ---: | ---: | ---: |
| [Original](dispatch-retest.md#growth-and-expiry), owned | 260.95 / 296.46 | 21.301 | 0 | +1 |
| Original, server | 100.88 / 106.93 | 3.632 | 0 | +1 |
| [Traced repeat](child-retest.md#complete-long-repeat-with-the-cli-repair), owned | 261.56 / 295.30 | 20.245 | 0 | 0 |
| Traced repeat, server | 100.51 / 105.22 | 2.829 | 0 | +1 |

The limits are 64 MiB/h, 32 additional FDs and 32 additional threads.
Each completed service exited normally and released its listener.
The following observations remain separate from these completions.

| Build | Failure or missing evidence | Disposition |
| --- | --- | --- |
| [dev364 traced CAP-003, first attempt](child-retest.md#interrupted-long-run-with-the-cli-repair) | Suite exit 139 after 221 rounds, 884 complete attempts plus four Init calls. Observer stack in PID filename parsing, cause unknown | Interrupted. Manual cleanup, no settling or suite cleanup verdict. Exclude all partial observations from acceptance |
| [dev364 four-way CLI diagnostic](cli-contention.md#frozen-cli-installation) | Empty-cache p95 of 294.127, 284.357 and 279.147 ms. One cached batch reached 457.004 ms | Exceeded 200 ms. Ten further cached batches met it. No cold-start guarantee or explanation for the outlier |
| [dev342 checkpoint repair](checkpoint-repair.sha256) | [First trace](child-retest.md#interrupted-traced-cap-003) interrupted after 192 rounds. [Third joint control](checkpoint-retest.md#repeatability-of-the-live-equal-revision-control) exceeded CLI p95 by 0.661458 ms | Historical. Preserve the [independent trace](child-retest.md#uninterrupted-traced-cap-003) separately |
| [dev339 scan repair](scan-repair.sha256) | [Checkpoint helpers survived a crash](repairs.md#checkpoint-worker-after-a-service-crash) | Historical. Worker lifetime fixed and tested on later builds |
| [dev319 query repair](query-repair.sha256) | [Five loads passed](capacity-retest.md#repeat-on-the-query-repair), [single-Flow Begin](cost-retest.md#single-flow-service-loop) stalled for 3,755.080 ms | Historical. [Later probes](scan-retest.md#repeat-on-the-checkpoint-repair) used a different build. No dev364 result for that exact diagnostic |
| [dev313 performance build](repaired.sha256) | [CAP-003 warmup](capacity-retest.md#cap-003-initial-warmup-failure) failed a full page during Replace | Historical failure. No steady or settling interval |
| [dev291 first review](../tests/rollout-review.md#what-still-blocks-a-switch) | Loop maximum and CLI p95 exceeded both limits, CLI p99 exceeded the whole-run limit. [First CAP-003](service-capacity.md#cap-003-two-hours-plus-settling) stopped after 224 rounds | Historical. The [fresh endurance run](service-capacity.md#uninterrupted-repeat) left the joint latency failures in place |
