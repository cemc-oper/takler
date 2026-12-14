# M12 mixed-service child receipts

The [original CAP-002 and CAP-003 repeats](capacity-retest.md#repeat-on-the-query-repair)
verified real command successes through the jobs' outputs. Those workloads
do not time each child CLI. Keep them as the primary comparison. These
separate runs add the suite's CAP-004 receipt tracer and preserve all
other workload settings and the original latency and resource criteria.

## Method

Use the [same service and suite environments](../tests/performance-revalidation.md#query-publication-repair)
with the [14 verified wheels](query-repair.sha256), the original sampling
launcher, CPython 3.14.3 on Linux x86-64 WSL2 and loopback gRPC. Use the
[original setup](candidate.md#scenario-environment) in the suite checkout.
Set `S` to this scheduler checkout and `PY` to the isolated suite Python.
Use a fresh private directory outside the checkouts for each run. Run
sequentially with no competing workload.

```bash
umask 077
unset SCENARIO_MONITOR_CONFIG
"$PY" -B "$S/native/benches/mixed_receipts.py" --runs-dir "$PRIVATE/receipts-short" CAP-002
"$PY" -B "$S/native/benches/mixed_receipts.py" --runs-dir "$PRIVATE/receipts-long" CAP-003
```

The [supplementary runner](mixed_receipts.py) checks the hashes of the
suite configuration and the tracer. It changes only `SCENARIO_CHILD` on
the detached job Flow in that suite process. The wrapper adds process
and tracing overhead and its path changes the serialized definition.
The measured interval runs from launching the real traced CLI through
its exit, as in the [CAP-004 monitor](joint.md#how-to-read-the-monitor).
The supervisor process itself is outside that interval. Check the worker
path, attempt, successful output and four ordered calls per job. Require
a single successful RPC inside each CLI with the expected method, both
meter values and no overlap between commands for the same attempt.
[Fourteen tests](../tests/python/test_mixed_receipts.py) include missing,
duplicate, interleaved, misattributed and unsuccessful receipts.

Run [review.py](review.py) on each private run directory. Retain all
observations. Check unrounded times and the suite verdict separately.
Times are in milliseconds. Report midpoint medians, nearest upper ranks
and possible checkpoint overlap as in the [five service loads](capacity-retest.md#method).
The save population is a subset. A dash denotes an unobserved value.
Apply the 200, 500 and 1,000 ms child p95, p99 and maximum limits to
each whole run and its save population wherever measured. Command
types are a diagnostic breakdown. The 50 and 250 ms loop p99 and
maximum limits cover the whole interval, including startup.

## CAP-002 with child timings

Four rounds in 120 s produced 16 real Shell jobs, 32 meter updates
and 64 successful traced calls. All attempts, outputs and limit holders
matched. No retry, failed command, callback error or missed deadline
was observed. The five periodic writes overlapped two summaries and
two full streams. The 60 summary reads used 60 RPCs and 6,743,329
reply bytes. The 60 full streams used 420 RPCs and 46,357,614 bytes.
All reads completed.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 12045 | 1.273 | 2.230 | 2.467 | 26.125 | 49 | 1.161 | 3.443 | 26.125 | 26.125 |
| Summary | 60 | 12.604 | 24.263 | 32.636 | 32.636 | 2 | 21.602 | 30.386 | 30.386 | 30.386 |
| Full stream | 60 | 76.334 | 94.278 | 132.532 | 132.532 | 2 | 67.892 | 74.239 | 74.239 | 74.239 |
| Child CLI | 64 | 134.370 | 179.878 | 191.401 | 191.401 | 1 | 140.393 | 140.393 | 140.393 | 140.393 |
| Before RPC | 64 | 106.918 | 128.119 | 139.156 | 139.156 | 0 | — | — | — | — |
| Child RPC | 64 | 5.154 | 18.601 | 28.904 | 28.904 | 0 | — | — | — | — |
| After RPC | 64 | 22.210 | 40.270 | 42.427 | 42.427 | 1 | 23.330 | 23.330 | 23.330 | 23.330 |
| Init | 16 | 172.114 | 191.401 | 191.401 | 191.401 | 0 | — | — | — | — |
| Meter 50 | 16 | 131.612 | 147.317 | 147.317 | 147.317 | 1 | 140.393 | 140.393 | 140.393 | 140.393 |
| Meter 100 | 16 | 131.856 | 150.050 | 150.050 | 150.050 | 0 | — | — | — | — |
| Complete | 16 | 130.905 | 140.119 | 140.119 | 140.119 | 0 | — | — | — | — |

The whole-run loop and CLI tails met the original cutoffs. Only the
exit phase of one Meter 50 command overlapped the save envelope.
Its end-to-end 140.393 ms observation contains no RPC during the
write. This single observation cannot characterize a tail.
The [larger control](joint-retest.md#live-equal-revision-control)
records 12 Meter commands entirely inside saves.

The 117 resource samples peaked at 354.30 MiB RSS, 3.47 MiB of artifacts
and 25 processes. Free RAM stayed above 29 GiB. Among 120 version
samples the last still had 24 summary snapshots and one query lease.
It had no predecessor, full lease, in-flight capture or reserved work.
The server exited normally and released its listener.

## Repeats with the checkpoint repair

Use the [installed checkpoint repair](../tests/performance-revalidation.md#checkpoint-process-lifetime-repair)
and [verified digests](checkpoint-repair.sha256) with the [same tracer](#method).
The [unmodified mixed workloads](checkpoint-retest.md#cap-002-mixed-load)
remain separate. Apply the [unrounded timing checks](repairs.md#unrounded-latency-checks)
to the whole CLI population and the possible save subset. Each command
type is also shown for diagnosis.

### Traced CAP-002

In 120.0009 s the four rounds ran 16 Shell jobs. Each attempt made
one Init, Meter 50, Meter 100 and Complete call in order. All 64
commands completed with one successful RPC each. Two concurrent
readers completed 120 reads in total with no errors or retries.
Five saves overlapped two summaries, three full streams and one
Meter 100 process. The one overlapping command met the latency
limit. That single sample cannot characterize tail behavior.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 12059 | 1.257 | 2.235 | 2.423 | 28.420 | 54 | 0.928 | 2.235 | 28.420 | 28.420 |
| Summary | 60 | 11.434 | 27.250 | 34.588 | 34.588 | 2 | 21.707 | 34.588 | 34.588 | 34.588 |
| Full stream | 60 | 69.264 | 96.888 | 106.040 | 106.040 | 3 | 61.706 | 84.500 | 84.500 | 84.500 |
| Child CLI | 64 | 136.054 | 184.716 | 192.144 | 192.144 | 1 | 130.434 | 130.434 | 130.434 | 130.434 |
| Before first RPC | 64 | 108.247 | 130.682 | 144.607 | 144.607 | 1 | 105.530 | 105.530 | 105.530 | 105.530 |
| Child RPC | 64 | 5.036 | 16.366 | 30.285 | 30.285 | 1 | 4.369 | 4.369 | 4.369 | 4.369 |
| After last RPC | 64 | 23.120 | 40.516 | 46.438 | 46.438 | 1 | 20.535 | 20.535 | 20.535 | 20.535 |
| Init | 16 | 165.321 | 192.144 | 192.144 | 192.144 | 0 | — | — | — | — |
| Meter 50 | 16 | 132.466 | 141.223 | 141.223 | 141.223 | 0 | — | — | — | — |
| Meter 100 | 16 | 132.651 | 142.152 | 142.152 | 142.152 | 1 | 130.434 | 130.434 | 130.434 | 130.434 |
| Complete | 16 | 142.951 | 185.541 | 185.541 | 185.541 | 0 | — | — | — | — |

| Read | RPCs | Reply bytes |
| --- | ---: | ---: |
| Summary | 60 | 6743111 |
| Full stream | 420 | 46369632 |

| Load | Samples | RSS MiB | Artifact MiB | Processes | FDs | Threads | Free RAM GiB | Free disk GiB | Swap rise MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Traced CAP-002 | 118 | 354.98 | 3.47 | 25 | 141 | 75 | 29.96 | — | — |

| Load | Samples | Seen | Old roots | Snapshots | Captures | Query leases | Full leases | Active or waiting | Reserved |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Traced CAP-002 | 120 | 33 | 1 / 0 | 23 / 23 | 1 / 0 | 1 / 1 | 1 / 0 | 1 / 0 | 1 / 0 |

Loop and CLI limits held in both populations. RSS and artifact
peaks, process counts and available memory passed their limits.
The server stopped and released the listener. This short run has
no 135-second settling interval.

### Interrupted traced CAP-003

The first supplementary attempt ended with SIGSEGV in the suite
process (exit 139). Its report still said `running`. The kernel
identified an observer thread and an instruction in libc. There
is no stack trace establishing the cause. The separate service
kept running. After confirming ownership, the operator sent it
SIGTERM and verified that the service, its two helpers and the
listener were gone. Keep this attempt separate from the [completed
primary run](checkpoint-retest.md#cap-003-endurance).

The last completed round was the 192nd at 5,743.871 s. The available
records match 768 distinct attempts to 3,072 successful CLI calls,
each with one successful RPC and the four expected calls in order.
The files contain 2,872 successful summaries, 2,872 successful full
streams, 38 cancelled slow reads and 284 matched publications.
Only records written before the interruption can be checked.

| Partial sample | n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: |
| Child CLI | 3072 | 134.300 | 182.207 | 197.190 | 246.085 |
| Child CLI during possible save | 45 | 135.929 | 194.405 | 200.849 | 200.849 |

These times are descriptive only. The job observer did not finish
its checks, the two-hour interval was incomplete and there was no
settling measurement. Preserve the private directory and require a
fresh uninterrupted run for the supplementary result.

### Uninterrupted traced CAP-003

Repeat the [command above](#method) with `-X faulthandler` before `-B`
on the suite interpreter, a fresh private directory and the same wheel
digests, tracer, service launcher, workload and cutoffs. The observer
failure did not recur. Its cause remains open.

All 240 rounds completed in 7200.0004 s including the 600 s warmup.
The 960 real Shell jobs made 1,920 meter updates and 3,840 ordered
calls. Each command matched the job attempt, worker and one successful
RPC. The job observer measured four concurrent processes. No retry,
duplicate attempt, unexpected failure or callback error was recorded.
Both readers completed their regular queries. All 48 deliberate slow
reads were cancelled and none reported completion. Summary counts
include the final probe after settling. Times are milliseconds.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 733239 | 1.231 | 2.209 | 2.383 | 32.910 | 4068 | 1.158 | 2.159 | 2.341 | 28.702 |
| Summary | 3600 | 8.652 | 16.770 | 21.740 | 36.047 | 24 | 10.333 | 16.170 | 16.522 | 16.522 |
| Full stream | 3598 | 76.442 | 100.241 | 113.611 | 190.100 | 37 | 73.729 | 99.520 | 111.296 | 111.296 |
| Slow reader | 48 | 2016.857 | 2023.049 | 2025.391 | 2025.391 | 5 | 2015.632 | 2020.325 | 2020.325 | 2020.325 |
| Child CLI | 3840 | 134.099 | 180.014 | 199.317 | 248.239 | 50 | 136.174 | 194.826 | 205.849 | 205.849 |
| Before first RPC | 3840 | 106.685 | 130.601 | 144.567 | 199.108 | 40 | 109.030 | 140.328 | 144.933 | 144.933 |
| Child RPC | 3840 | 5.297 | 18.619 | 26.526 | 38.468 | 24 | 5.137 | 20.799 | 21.732 | 21.732 |
| After last RPC | 3840 | 21.933 | 38.263 | 47.758 | 65.777 | 31 | 22.223 | 36.822 | 38.675 | 38.675 |
| Init | 960 | 167.938 | 196.122 | 221.031 | 248.239 | 13 | 174.709 | 205.849 | 205.849 | 205.849 |
| Meter 50 | 960 | 132.486 | 144.229 | 159.696 | 184.093 | 18 | 133.880 | 148.727 | 148.727 | 148.727 |
| Meter 100 | 960 | 132.539 | 142.965 | 160.079 | 180.859 | 10 | 134.235 | 156.225 | 156.225 | 156.225 |
| Complete | 960 | 132.348 | 142.991 | 157.115 | 172.559 | 9 | 133.383 | 147.558 | 147.558 | 147.558 |

| Read | RPCs | Reply bytes |
| --- | ---: | ---: |
| Summary | 3600 | 404599935 |
| Full stream | 25186 | 2781305229 |
| Slow reader | 144 | 7506328 |

Both the whole CLI population and its 50 save overlaps met the
[frozen limits](acceptance.md#measurement-and-decision-rules).
The first seven rounds alone had a CLI p95 of 203.680 ms. They
remain in the full result. The save subset had 5.174 ms of p95
headroom. Its 13 Init calls alone had a p95 of 205.849 ms. All
38 commands taking longer than 200 ms were Init calls, one of
them during a possible save. The slowest took 191.840 ms before
the RPC, 18.080 ms in it and 38.319 ms after it. A command and its
phases can have different overlap counts. These measurements
give no guarantee for heavier concurrent starts.

| Load | Samples | RSS MiB | Artifact MiB | Processes | FDs | Threads | Free RAM GiB | Free disk GiB | Swap rise MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Traced CAP-003 | 7104 | 604.82 | 64.25 | 25 | 169 | 129 | 29.81 | — | — |

| Load | Samples | Seen | Old roots | Snapshots | Captures | Query leases | Full leases | Active or waiting | Reserved |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Traced CAP-003 | 7297 | 1926 | 1 / 0 | 28 / 1 | 1 / 0 | 1 / 1 | 2 / 0 | 1 / 0 | 1 / 0 |

The observer recorded 365 periodic publications. The first and
last steady ten-minute windows contained 581 and 588 samples.
Their median timestamps were 1.666635 hours apart. The suite sums
the owned processes at each sample. The table gives those totals.
Filtering the same samples by the server PID and start time alone
gave 100.65 to 102.41 MiB (1.057 MiB/h), 26 FDs and 24 threads
in both windows.

| Measure | First | Last | Change | Limit |
| --- | ---: | ---: | ---: | ---: |
| RSS MiB | 262.81 | 293.81 | 18.600 MiB/h | 64 MiB/h |
| FDs | 62 | 62 | 0 | 32 |
| Threads | 50 | 50 | 0 | 32 |

After 135 s of settling the last of 133 quiet samples was
992.747 ms before the final probe. All tracked version, lease,
capture and work counts were then zero. The probe accounts for
the final snapshot and query lease. The service stopped normally
and released the listener. Keep the [interrupted attempt](#interrupted-traced-cap-003)
and the [unmodified endurance result](checkpoint-retest.md#cap-003-endurance)
separate from this repeat.

## Repeats with the CLI repair

Use the [frozen CLI installation](../tests/performance-revalidation.md#cli-startup-repair),
[unchanged scenario settings](dispatch-retest.md#method) and the
[receipt procedure](#method). Add `-X faulthandler` to the suite
interpreter only, as in the [uninterrupted retry](#uninterrupted-traced-cap-003).
Keep the unmodified [short](dispatch-retest.md#cap-002-mixed-load)
and [long](dispatch-retest.md#cap-003-endurance) runs separate.

### Short mixed run

In 120.0008 s four rounds completed 16 distinct Shell attempts.
Each emitted Init, Meter 50, Meter 100 and Complete in order.
Every process made a single successful RPC. Both readers completed
59 queries without retry or failure. Neither reader nor any CLI
call overlapped the five observed publications. This leaves command
overlap unmeasured in the short run.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 12060 | 1.410 | 2.386 | 2.581 | 26.180 | 60 | 1.166 | 2.188 | 2.401 | 2.401 |
| Summary | 59 | 10.027 | 23.743 | 26.330 | 26.330 | 0 | — | — | — | — |
| Full stream | 59 | 70.271 | 107.609 | 115.878 | 115.878 | 0 | — | — | — | — |
| Child CLI | 64 | 112.084 | 154.876 | 171.614 | 171.614 | 0 | — | — | — | — |
| Before first RPC | 64 | 88.738 | 110.737 | 118.207 | 118.207 | 0 | — | — | — | — |
| Child RPC | 64 | 5.496 | 20.408 | 27.478 | 27.478 | 0 | — | — | — | — |
| After last RPC | 64 | 18.284 | 32.500 | 37.443 | 37.443 | 0 | — | — | — | — |
| Init | 16 | 147.465 | 171.614 | 171.614 | 171.614 | 0 | — | — | — | — |
| Meter 50 | 16 | 111.747 | 119.174 | 119.174 | 119.174 | 0 | — | — | — | — |
| Meter 100 | 16 | 111.305 | 113.849 | 113.849 | 113.849 | 0 | — | — | — | — |
| Complete | 16 | 111.047 | 118.861 | 118.861 | 118.861 | 0 | — | — | — | — |

| Read | RPCs | Reply bytes |
| --- | ---: | ---: |
| Summary | 59 | 6630476 |
| Full stream | 413 | 45596392 |

| Load | Samples | RSS MiB | Artifact MiB | Processes | FDs | Threads | Free RAM GiB | Free disk GiB | Swap rise MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Traced CAP-002 | 117 | 356.15 | 3.48 | 25 | 144 | 93 | 29.91 | — | — |

| Load | Samples | Seen | Old roots | Snapshots | Captures | Query leases | Full leases | Active or waiting | Reserved |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Traced CAP-002 | 120 | 34 | 1 / 0 | 19 / 19 | 0 / 0 | 1 / 1 | 0 / 0 | 0 / 0 | 0 / 0 |

All seven available threshold checks passed. CLI p95 went from
184.716 ms on the [checkpoint repair](#traced-cap-002) to 154.876 ms.
The slowest call was an Init taking 113.543 ms before the RPC,
25.572 ms for the RPC and 32.500 ms afterwards. The last sample
still had 19 summaries and one query lease. This workload has no
expiry phase. The service stopped and released the port.

### Interrupted long run with the CLI repair

The first traced attempt on the CLI repair ended with exit 139 after
221 complete rounds. Its report stayed at `running`. Keep this failure
separate from the [unmodified run](dispatch-retest.md#cap-003-endurance).
The suite interpreter's fault dump showed the observer thread in
`harness/jobs.py` evaluating `path.stem` on a PID file. The Python
stack continued through `pathlib._parse_path` and `str.split`.
Local symbols mapped the native stack to CPython's Unicode split
and a libc copy routine. This narrows the location of the fault.
The underlying cause of the signal is unknown. The separate server
was still running and accepting calls.

The last completed round ended at 6,614.157 seconds. The available
records verified 884 distinct attempts with four ordered commands
each. A further four Init calls reached the live service for the next
round. Count all 3,540 calls for the partial timings and exclude the
last four attempts from the completion count. Each process had one
successful RPC. The observer had recorded 330 publications, 3,249
summaries, 3,251 full streams and 44 cancelled slow reads.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Partial CLI | 3540 | 113.917 | 152.223 | 172.847 | 214.043 | 38 | 115.733 | 149.565 | 154.871 | 154.871 |
| Summary | 3249 | 9.335 | 17.917 | 22.560 | 45.164 | 20 | 10.818 | 14.442 | 16.138 | 16.138 |
| Full stream | 3251 | 76.265 | 98.336 | 108.404 | 160.061 | 39 | 75.329 | 96.930 | 115.242 | 115.242 |
| Slow reader | 44 | 2018.092 | 2027.241 | 2039.625 | 2039.625 | 5 | 2015.238 | 2019.897 | 2019.897 | 2019.897 |

After verifying ownership, released the four remaining jobs through
the run's stop file. Confirmed their exit before sending SIGTERM
to the server. The final checkpoint completed, the two helper
processes exited and the listener closed. This was manual cleanup.
The suite could not complete its process audit or the settling and
growth checks. None of these partial timings qualify the long run.

### Complete long repeat with the CLI repair

The independent repeat started again at round zero with the
[same CLI build](../tests/performance-revalidation.md#cli-startup-repair),
suite `077e571c8e44` and [traced protocol](#method). It used the
original job observer. The experimental observer changes were absent.
The suite exited 0, recorded a pass and verified normal service exit
and listener release. This leaves the [earlier crash](#interrupted-long-run-with-the-cli-repair)
unexplained. The [untraced run](dispatch-retest.md#cap-003-endurance)
has a separate result.

Rechecked the archived report, rounds and receipts using
[`mixed_receipts.verify`](mixed_receipts.py). In 7,200.0007 s including
600 s of warmup, 240 rounds completed with four concurrent Shell jobs.
All 960 distinct attempts matched the worker and the ordered Init,
Meter 50, Meter 100 and Complete calls. Every CLI exited successfully
with one successful RPC. Both readers completed their normal reads
without retry. All 48 slow reads were cancelled as planned and none
claimed completion. Summary counts include the final validation read.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 733215 | 1.360 | 2.356 | 2.540 | 33.767 | 4206 | 1.299 | 2.315 | 2.502 | 22.677 |
| Summary | 3527 | 8.867 | 16.662 | 21.557 | 40.967 | 22 | 7.942 | 14.404 | 15.394 | 15.394 |
| Full stream | 3526 | 76.543 | 99.194 | 110.049 | 145.035 | 32 | 71.565 | 90.127 | 104.241 | 104.241 |
| Slow reader | 48 | 2017.699 | 2028.823 | 2034.431 | 2034.431 | 5 | 2015.744 | 2016.281 | 2016.281 | 2016.281 |
| Child CLI | 3840 | 114.835 | 157.999 | 178.616 | 278.912 | 41 | 115.565 | 157.355 | 163.595 | 163.595 |
| Before first RPC | 3840 | 90.756 | 115.624 | 131.282 | 191.413 | 33 | 91.294 | 112.799 | 117.998 | 117.998 |
| Child RPC | 3840 | 5.349 | 18.688 | 26.219 | 34.224 | 17 | 4.946 | 15.203 | 15.203 | 15.203 |
| After last RPC | 3840 | 18.613 | 30.478 | 40.425 | 68.915 | 24 | 19.999 | 34.405 | 35.494 | 35.494 |
| Init | 960 | 143.622 | 176.397 | 204.527 | 278.912 | 9 | 145.101 | 163.595 | 163.595 | 163.595 |
| Meter 50 | 960 | 113.294 | 123.944 | 151.019 | 215.091 | 10 | 114.046 | 139.626 | 139.626 | 139.626 |
| Meter 100 | 960 | 112.942 | 124.510 | 149.263 | 176.601 | 12 | 116.128 | 128.128 | 128.128 | 128.128 |
| Complete | 960 | 113.030 | 124.264 | 138.181 | 185.142 | 10 | 113.721 | 124.661 | 124.661 | 124.661 |

All ten measured loop and CLI comparisons passed the
[original limits](acceptance.md#measurement-and-decision-rules).
Fourteen Init calls and one Meter 50 took longer than 200 ms.
The slowest Init spent 189.021 ms before its RPC, 20.976 ms
in it and 68.915 ms afterwards. Test each phase for possible
overlap separately. Only 17 RPCs intersected the write windows
of the 363 publications, compared with 41 whole commands.

| Read | RPCs | Reply bytes |
| --- | ---: | ---: |
| Summary | 3527 | 396374710 |
| Full stream | 24682 | 2725921853 |
| Slow reader | 144 | 7506328 |

The 7,083 resource samples showed peaks of 591.40 MiB RSS, 65.60 MiB
of artifacts, 25 processes, 164 FDs and 129 threads, with at least
29.74 GiB of available memory. The first and last steady ten-minute
windows held 581 and 577 samples. Their median timestamps were
1.666684 hours apart. Recomputed both the suite totals and the
server alone using its recorded PID and process start time.

| Scope | RSS first / last MiB | MiB/h | FDs first / last | Threads first / last |
| --- | ---: | ---: | ---: | ---: |
| Owned processes | 261.56 / 295.30 | 20.245 | 62 / 62 | 51 / 51 |
| Server alone | 100.51 / 105.22 | 2.829 | 26 / 26 | 24 / 25 |

The observer recorded 7,295 samples of live state. Over 135 s of
settling there were 133 quiet samples. The last, 540.403 ms before
the validation read, had zero predecessors, snapshots, captures,
query leases, full leases, waiting or active work and reservations.
The validation read created a new snapshot and query lease. These
measurements bound only the observed workload and duration.
