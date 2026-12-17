# Service replay with event-driven scheduling installed

The run spanning 2026-12-17 and 2026-12-18 on `cdcfd8800db5` passed all 48 measured CAP-005 windows and all 16 warmups. It used the same service and native library as the [scheduler qualification](scheduling-qualification.md). The matching suite was `20d647dae173`. Its only change after the scheduling trials was documentation. The [earlier service replay](single-task-controls.md) provides the paired reference on `47fd26a7811c`.

## Configuration and reconciliation

The scenario runner submitted prepared attempts directly to isolate command, read and save costs. CAP-006 exercises the real scheduling loop. Both workloads use 106,300 leaves, 6,342 ancestors and a virtual root. The CAP-005 sample manifest SHA-256 was `ee8823be28082f71e3ae85b63828d2a2acd74aa01d57d95cc887b12695ca0cd9`. The seed was `20261216`. All four plans used identical inputs, window order, arrival times and logging choices to the earlier campaign.

The runs were serial on shared WSL 2 with 16 logical CPUs and 31 GiB memory. Each 60-second window used a fresh service, loopback gRPC and `CLOCK_MONOTONIC_RAW`. The Python 3.14.3 environments shared grpcio 1.83.0 and takler-core-native 0.1.3 with Service API 8. Loguru 0.7.3 was the sole extra dependency in the second environment.

| Batch | Warmups | Measured | First attempts | Independent Pings | Force requests | Saves with overlap |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard library INFO | 7 | 21 | 33,741 | 3,600 | 1,860 | 3 |
| Standard library WARNING | 7 | 21 | 33,741 | 3,600 | 1,860 | 3 |
| Loguru INFO | 1 | 3 | 1,884 | 0 | 1,860 | 0 |
| Loguru WARNING | 1 | 3 | 1,884 | 0 | 1,860 | 0 |

All 71,250 first attempts and 7,200 Pings succeeded. The 7,440 distinct per-window Force requests are included in the first attempts. All had an applied receipt and a matching public event. The offline check rebuilt the ledgers from the plans, compared every original response with its target and checked the public projection. No operations were retried, missing, duplicated or unresolved. Every service and observer exited cleanly and released its port. Label operations omitted by the original replay remain outside this measurement.

## Per-window response budgets

Each number is the largest measured window percentile for the channel, in milliseconds from scheduled arrival to reply. The two columns can select different windows. All 96 applicable channel checks passed individually.

| Channel | Samples | p95 | p99 | Maximum | Budget |
| --- | ---: | ---: | ---: | ---: | --- |
| Child reports | 25,518 | 191.143 | 260.436 | 282.098 | p95 ≤ 500 and p99 ≤ 1,000 |
| Existing variable writes | 12,048 | 73.001 | 90.127 | 98.772 | p95 ≤ 500 and p99 ≤ 1,000 |
| Independent Ping | 7,200 | 15.401 | 23.647 | 102.660 | p99 ≤ 1,000 |
| Meter point reads | 15,054 | 86.453 | 164.623 | 213.271 | p99 ≤ 1,000 |

Point-read p99 increased in three of the six pairs and decreased in the other three. The median of the six p99 values moved from 127.632 to 127.137 ms. The worst window rose from 140.166 to 164.623 ms. The slowest sample in each window was scheduled at second four with 65 point reads and one full read. The 213.271 ms sample spent 210.009 ms before dispatch and 3.262 ms after dispatch. The largest per-window p99 after dispatch was 24.529 ms. The measurements do not establish the cause of the dispatch delay.

All six idle leaf Requeue receipts reported `none`. Dispatch to reply took 6.497–14.759 ms. All twelve burst windows sent and completed 201 peak reports in the scheduled second. Force p95 was at most 76.228 ms. These two controls are checked for their exact effects and outcomes. The response budgets in the table apply separately to the four listed channels.

All six measured saves had real overlap. Five overlapped 254 requests and one overlapped 279. Each saved revision was 2,024 in this run. The check used the actual pin for each file and excluded newer attempts and parameter updates. Saving took 4.848–5.095 seconds. Each restored file matched 915 tasks, 1,041 receipts and 25 events. All eight files including warmups passed a second disk read and restore from a separate process, with permissions, byte lengths and digests checked.

The six read windows issued 15,336 logical reads, including 12 full rebuilds. Across all workloads, 36 full reads were spread over 15,972 RPCs. The slowest full read took 10.708 seconds. Peak summed RSS in measured windows was 2.224 GiB. Summed RSS can count shared pages more than once.

## Repeat the checks

Use the [reference procedure](single-task-controls.md#reproduction-and-scope) in the matching suite. Run standard library INFO and WARNING in separate batches, then Loguru INFO and WARNING for `eps-force` only. Use a new private directory for each batch. Inspect each actual environment, its inputs, all per-trial performance decisions, the six matched pairs per standard library batch and the three measured saves per logging level. Keep all raw requests, job identities, checkpoint files and logs private.

For offline comparisons, export `trials` and `latency` with `python -B -m takler_test_suite.replay.export --table TABLE` and the four private batch directories. Match the export directories with `python -B -m takler_test_suite.replay.compare --table TABLE BEFORE AFTER`. Use `--table pairs AFTER` to compare the burst and save controls within the new campaign. The figures describe this local replay and exclude external queues, dependency admission, remote network delay and production throughput.
