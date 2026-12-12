# M5 capacity protocol

Frozen before timing the migration candidate. This is an engineering comparison on one Linux x86-64 WSL host. Keep the Python default in place regardless of these results. Scope is the opt-in service with its Python state owner and the new Summary wheel. Record build revisions, hardware, effective configuration hashes, actual selection and all attempts. Use private, separate run directories. Run the following five local gRPC loads sequentially without competing test runs. Use the existing suite at `077e571c8e44`.

| Run | Workload | Observation |
| --- | --- | --- |
| CAP-001 | 1k, 10k and 100k halted leaves, 2,000 per flow and 100 per group, 256-byte parameters and a 90,000-byte wide value | Three samples per configured size. Consume summary, all five full groups and wide chunks. No job latency claims. |
| CAP-002 | 1,000 background tasks, four Shell jobs per round, two readers, two meter reports per job | 120 s, 30 s round interval, 2 s query interval |
| CAP-003 | Same mixed load, cancel a slow reader every fifth round after 2 s | At least 7,200 s including 600 s warmup, then 135 s settling. Retain raw 1 s samples. |
| CAP-004 | 34 nodes, one real Shell job, four independent windows including Textual | Observe first paint separately from summary, detail, deltas, denial, reconnect and recovery. At least one publication at 10 s cadence. |
| CAP-004 large | `SCENARIO_MONITOR_CONFIG=$PWD/assets/monitoring-100k.toml`, 100,000 leaves, 104,728 nodes, four windows, four live jobs | Ten polling cycles, 60 s refresh configuration and at least two periodic publications at 20 s cadence. Report separately even on failure. |

Use `assets/capacity.toml` for the first three and `assets/monitoring.toml` for the small monitor. Sample resources each second. For CAP-001 through 003 use a 20 s checkpoint period, 180 s load/stop deadlines and 60 s RPC limit. Allow 60 s for a whole summary in CAP-001 and 300 s for a full read. The monitor RPC timeout is 15 s and stop timeout is 30 s or 180 s on the large tree. A timeout or an incomplete read fails that operation. Do not treat a timeout limit as a latency target.

## Measurement and decision rules

- Report attempts, failures, median, p95, p99 and maximum where raw observations permit it. Use sorted rank `ceil(p*n)` and the midpoint for an even median in the review. Keep original harness statistics intact, including its zero-based `int(0.95*n)` p95. At small n the tails can equal the maximum. Mark missing metrics and empty windows unmeasured. Include retries, backoff, cancellations and rebuilds in the attempt ledger. Separate expected cancellations and access denials from product errors.
- In the isolated service launcher, record loop wakeups every 10 ms against an absolute monotonic grid and skip missed targets without a burst of zero samples. Observe published version roots at 1 s intervals through weak references only. Report sampled live predecessors, summary snapshots and in-flight captures separately. Include observer cost. Use actual child CLI wall time and distinguish individual transport attempts where available.
- Compare the full interval and possible checkpoint overlap separately. Intersect closed monotonic request intervals with each observed temporary-file creation lower bound through primary rename upper bound. Count a request once per population. This envelope includes watcher uncertainty and excludes pre-write capture. Report actual save and pin costs separately when instrumented.
- Keep the R3-14 joint targets in both populations. At 100k, complete first summary p95 ≤ 5 s, ordinary detail ≤ 200 ms, unchanged sync ≤ 100 ms and sparse sync ≤ 200 ms. Loop lag p99 ≤ 50 ms and max ≤ 250 ms. Child end-to-end p95 ≤ 200 ms, p99 ≤ 500 ms and max ≤ 1 s. Full details require separate results by field size, streaming and assembly, including bytes and RPC counts.
- Fail a run on integrity loss, duplicate execution, incorrect identity/limit ownership, broken recovery or a resource gate violation. Per run, allow 8 GiB each for owned RSS and artifacts and 128 owned processes. Keep at least 2 GiB available for CAP-001 through 003. For monitors require 4 GiB available and 20 GiB disk free and limit swap growth to 1 GiB.
- CAP-003 compares the first and last ten minutes of steady server samples by median. Divide RSS change by elapsed hours between median timestamps. Allow at most 64 MiB/h, 32 additional FDs and 32 additional threads. Check stopped jobs, released readers, old-version expiry and resource samples through settling. Resource trends alone cannot demonstrate reclamation of individual versions.
- Pin the workloads for the paired diagnostic separately. Use 100,000 waiters with a shared 1,000-token limit and an active meter producer. Compare no change, 10 and 1,000 eligible tasks from fresh fixtures, including actual ordered submissions, unique attempts and held tokens. Time cold setup separately. Compare Python and native admission through the live Python host and a standalone release core. Record hooks, FFI calls and object construction separately when possible. Timings without equivalent effects are diagnostic only. Do not impose a speedup goal.
- These bounded scenario checks differ from R3-14. The large monitor uses a specific four-job traffic pattern. The other mixed runs use a much smaller tree. External file events cannot resolve all internal queues, snapshot age or event-loop stalls. No joint pass if a required population, fault case or metric is missing, even if every scenario exits successfully. A breach or an evidence gap stops rollout. Do not adjust limits after observing results.

## Configuration fingerprints

Use `sha256sum` in the suite checkout before starting.

| File | SHA-256 |
| --- | --- |
| `assets/capacity.toml` | `91ae40d94d5c0d061d8edc51795184915135fba145cf1ea001a43833d5957344` |
| `assets/monitoring.toml` | `67bff6ba0d2a70e60c842f3a258934165027f5893547a8aa7195a32bf9c1b5b5` |
| `assets/monitoring-100k.toml` | `21b12503e91f48890e8a6eb986965ea20165ade1611ece68e9217928504ab5bc` |
