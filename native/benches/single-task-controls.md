# Single-task controls on a resident 106,300-task tree

On 2026-12-16, the Python service at `47fd26a7811c` completed all 48 measured CAP-005 windows within the existing response budgets. All 16 warmups also passed. The service used a single in-process Rust core. The public Python types, wire messages and checkpoint format were unchanged.

## What ran

The matching scenario suite was `df4ca002fe14`. The v1 input used seed `20261216`, 106,300 leaves and 6,342 ancestors. The manifest SHA-256 was `ee8823be28082f71e3ae85b63828d2a2acd74aa01d57d95cc887b12695ca0cd9`. The public view included one additional virtual root. The Python client, server and independent Ping observer used separate processes and loopback gRPC. Each fresh service ran one 60-second schedule with same-second arrivals, the original deadlines and no retries. Elapsed times use `CLOCK_MONOTONIC_RAW`.

The shared WSL 2 host exposed 16 logical CPUs and about 31 GiB of RAM. The two isolated environments used Python 3.14.3, grpcio 1.83.0 and `takler-core-native` 0.1.2 with Service API 4. The native module SHA-256 was `de9cca485b5d6eeaa0a6b0343eeaf57658ba73160f2125c69d82f27096897449`. The only extra package in the second environment was Loguru 0.7.3.

| Serial batch | Warmups | Measured windows | First attempts | Independent Pings | Saved windows with overlapping requests |
| --- | ---: | ---: | ---: | ---: | ---: |
| Standard library INFO | 7 | 21 | 33,741 | 3,600 | 3 |
| Standard library WARNING | 7 | 21 | 33,741 | 3,600 | 3 |
| Loguru INFO, events only | 1 | 3 | 1,884 | 0 | 0 |
| Loguru WARNING, events only | 1 | 3 | 1,884 | 0 | 0 |

Each standard library round ran sustained traffic with and without a save, burst traffic with and without a leaf reset, then events, progress updates and reads. Each batch ran one warmup round followed by three measured rounds. All four batches exited successfully. Each trial matched its frozen environment and input, finished with a complete observation, and released its owned processes and listening ports. An earlier build completed one warmup before a serializer correction invalidated the candidate. The table includes only the fresh run on the corrected build.

## Measured results

All 71,250 first attempts and 7,200 independent Pings succeeded. For each channel the table shows the largest individual window percentile in milliseconds, measured from scheduled arrival to reply. Warmups, peak subsets and save overlap subsets are excluded from the totals. The independent Ping schedule ran every 100 ms during the twelve burst windows.

| Channel | Samples | Worst p95 | Worst p99 | Required maximum |
| --- | ---: | ---: | ---: | --- |
| Child reports | 25,518 | 249.953 | 371.564 | p95 500 ms and p99 1,000 ms |
| Existing parameter writes inside the service | 12,048 | 272.378 | 306.127 | p95 500 ms and p99 1,000 ms |
| Independent Ping | 7,200 | 17.172 | 23.941 | p99 1,000 ms |
| Progress point reads | 15,054 | 85.587 | 140.166 | p99 1,000 ms |

The six idle leaf Requeue requests were scheduled 50 ms before a burst. Dispatch to reply took 5.769–13.871 ms. Each receipt named the expected leaf and returned `none`. In all six pairs, both windows sent and finished all 201 peak reports within the target second. The reference build `79b615828976` took 2,938.524–3,016.606 ms per idle reset.

Each of the twelve event windows issued 620 distinct named Force requests and eight writes. All 7,440 Force receipts matched the requested event, reported `applied` and had a corresponding set event in the public view. The reference had 5,526 timeouts, with 193 of those events already set at observation. The following latencies are descriptive. The response budgets apply to the channels in the preceding table.

| Backend and level | Force p95 by round, ms | Maximum, ms | Timeouts |
| --- | --- | ---: | ---: |
| Standard library INFO | 64.660, 71.514, 74.059 | 104.166 | 0 |
| Standard library WARNING | 80.079, 68.669, 74.384 | 117.442 | 0 |
| Loguru INFO | 94.017, 72.910, 70.770 | 113.859 | 0 |
| Loguru WARNING | 72.740, 72.241, 71.051 | 94.154 | 0 |

All six measured saves overlapped 254 or 279 other requests. Saving took 4.473–5.676 s. Each restored checkpoint matched 915 tasks, 1,041 in-scope receipts and 25 event values. The pin selected revision 2,024 in these runs. Recovery checks use the observed boundary, including the exclusion of later attempts and writes. Process RSS summed over sampled processes peaked at 2.227 GiB in measured windows. Shared pages can be counted more than once. The largest sample gap was 1.095 s.

## Reproduction and scope

In the matching scenario suite, use the CAP-005 reference schedule with a fresh private directory for each batch. Run `python -B -m takler_test_suite.replay.baseline --level INFO` to inspect it. Select INFO followed by WARNING for each backend, adding `--window eps-force` in the Loguru environment. Inspect each environment before adding `--execute --runs-dir PATH`. Keep server logs, raw receipts and checkpoints private. Check the performance status of every trial even when its batch exits successfully.

To isolate the handler, run [control_scope.py](../../scripts/control_scope.py) in a fresh scheduler environment. The probe records calls separately from warmup and timing. A large compatibility probe takes substantially longer because it retains both snapshots.

```bash
python -B scripts/control_scope.py --leaves 1000 --layout fixed --level INFO
python -B scripts/control_scope.py --leaves 1000 --layout fixed --level INFO --fallback
```

Repeat the fixed layout with 10,000 and 100,000 leaves, then compare `first` and `last` at each width. On the 100,000-leaf fixed layout, a changed event and a changed leaf reset took median handler times of 1.997 and 1.977 ms. They used 7 and 38 native calls respectively, with zero whole-tree snapshots. An existing parameter write took 0.269 ms and 3 calls. Each change captured one row and reused the index. A callback changing another branch kept the two snapshots and took about 2.5 s per reset. See the [effect contract](../../tests/unit/server/test_control_effect_contract.py), [logging checks](../../tests/unit/server/test_control_logging.py) and [version checks](../../tests/unit/server/test_control_versions.py).

These measurements cover ordinary registered leaves and named events under controlled logging. Custom serializers, unverified log sinks and extension callbacks can require full snapshots. The synthetic service replay excludes job execution, dependency release, full-day capacity and remote-cluster latency.
