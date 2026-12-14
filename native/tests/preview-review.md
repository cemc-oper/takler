# M12-P10 local developer preview decision

**2026-12-14 · Limited preview. Keep Python as the default.** The
frozen Rust scheduler is suitable for isolated development on the
tested host with the Python entry points below. The wider R3-14 and
R3-16 acceptance criteria remain unmet. No production instance, default change,
release or removal of the Python scheduler is approved. This closes
the M12 assessment. M13 has not started.

## What the evidence supports

Use the [verified wheels](../benches/dispatch-repair.sha256) for
`takler 0.1.1.dev364+g568599757` at `568599757215` with Core service
API 3. The [reference](performance-revalidation.md#frozen-pair) is
`0.1.1.dev196+g16e11efc9`. Capacity data covers Linux x86-64 WSL2,
CPython 3.14.3, local storage, loopback gRPC, local Shell jobs and
installed bytecode caches. The [installation matrix](performance-revalidation.md#installation-and-recovery-with-the-cli-repair)
spans CPython 3.11 through 3.14. Performance on other interpreters,
networks and executors is unmeasured.

- **Same Python API.** Select `TAKLER_CORE_BACKEND=rust` before creating
  `TaklerServer`. [Define a Flow in the same script](service.md#original-python-example)
  and add it to `server.bunch`. Call `flow.begin()` to start scheduling
  or wait for Begin. Alternatively [start with an empty Bunch](service.md#initially-empty-service)
  and accept a later Load and explicit Begin from a client. Both
  use the same Python process and server lifecycle. Existing checkpoints
  take precedence and valid recovery starts halted.
- **Isolated work.** Use independent addresses, job directories and
  checkpoints with disposable inputs. One Rust owner controls the
  entire Bunch, including cross-Flow limits. Python hosts the objects,
  synchronous hooks and external execution. The optional Summary
  receiver can use the Python read path independently of that owner.
- **Bounded observations.** Exercise local controls, queries and
  checkpoint recovery. Stream large full reads with
  [`iter_full_snapshot()`](../../src/takler/client/full_snapshot.py)
  through the completion proof. A cancelled,
  refused or incomplete read cannot supply a complete view.

## Evidence for the decision

| Area | Result on the frozen build |
| --- | --- |
| [Entry points and behavior](performance-revalidation.md#functional-checks-with-the-cli-repair) | Seven same-process checks per selection, 275 native host tests, 88 workspace tests and 80 shadow steps passed. Both strict unit runs passed 3,574 tests with one skip and met all nine coverage floors |
| [Installed application](performance-revalidation.md#full-application-repeats-with-the-cli-repair) | Rust and default Python each passed 4,408 tests with 14 skips, including 12 requiring G0. The earlier Rust run failed on the test helper's file handoff. The helper fix changed no wheel. Its crash subprocess uses the default backend |
| [Scenarios](performance-revalidation.md#installed-scenarios-with-the-cli-repair) and [clients](performance-revalidation.md#functional-checks-with-the-cli-repair) | 37 non-capacity scenarios and eight Go/HTTP runs passed. All 47 service starts verified the installed Rust owner. The 18 receiver and transport combinations covered native and Python reads. HTTP functional results carry no gRPC latency guarantee |
| [Installation and recovery](performance-revalidation.md#installation-and-recovery-with-the-cli-repair) | All 64 installation checks and 104 process handoffs matched expectations. Incompatible or absent bindings failed before writes. Both damaged copies prevented recovery. Unsaved receipts after crashes or failed saves still require reconciliation |
| [Capacity and retention](../benches/performance-evidence.md#endurance-and-exceptions) | The five original loads passed. Original and separately traced 7,200 s completions each verified 960 jobs, 48 deliberate cancellations and 135 s of settling. Owned RSS grew by 21.301 and 20.245 MiB/h against 64. FD and thread growth stayed within 32 each. The first traced attempt was interrupted and excluded |

### Did the repaired service meet the original latency limits?

**Yes for the three local equal-revision controls.** All 20 comparisons
in each control passed. Each value below is the largest corresponding
per-run statistic in milliseconds across the [three 100k runs](../benches/dispatch-retest.md#three-live-equal-revision-runs).
[Original limits](../benches/acceptance.md#measurement-and-decision-rules)
apply to each whole run and its possible save subset independently.

| Metric | Limit | Whole | Save |
| --- | ---: | ---: | ---: |
| Scheduled first summary p95 | 5,000 | 1064.698 | 1064.698 |
| Ordinary detail bound, max | 200 | 4.784 | 3.667 |
| Detail RPC, max | 200 | 14.173 | 13.675 |
| Equal-revision sync, max | 100 | 14.167 | 14.167 |
| Sparse sync, max | 200 | 16.156 | 14.955 |
| Loop lag p99 | 50 | 6.286 | 6.009 |
| Loop lag max | 250 | 144.250 | 114.922 |
| Child CLI p95 | 200 | 164.783 | 131.247 |
| Child CLI p99 | 500 | 167.636 | 131.247 |
| Child CLI max | 1,000 | 167.636 | 131.247 |

The [first decision](rollout-review.md#what-still-blocks-a-switch)
recorded 33,357.499 ms maximum loop lag and 596.838 ms CLI p95
overall on the earlier build. Those breaches did not recur in these
controls. Each of the three runs included 36 commands with 12 Meter
calls fully inside writes. End-to-end latency includes interpreter startup and exit.
The [ten-cycle monitors](../benches/performance-evidence.md#loop-and-child-latency)
had only 5.159 ms of CLI p95 margin in the tightest run. None had
child overlap. The largest simultaneous full-stream sparse refresh
was [101.159 ms](../benches/performance-evidence.md#queries-at-100k-tasks)
against 200 ms.

## Restrictions and conditions for a new decision

| Boundary | Evidence and condition to expand scope |
| --- | --- |
| CLI startup | [Four-way diagnostics](../benches/cli-contention.md#frozen-cli-installation) exceeded 200 ms p95 in all three empty-cache batches and once at 457.004 ms with caches. Ten subsequent cached batches passed. Before relying on a latency bound, check the actual cache policy and concurrency, including concurrent Init during a 100k save. Only Meter commands covered that window here |
| Wide fields and assembly | The [current live streams](../benches/performance-evidence.md#full-reads-by-shape-and-api) completed. The fixed standard/wide and concurrent assembly matrix belongs to dev342. Its wide assemblies hit the 640 MiB budget. Require current-build evidence for the intended shape, API, memory limits and cancellation before supporting that use |
| Observer reliability | The [first traced run](../benches/child-retest.md#interrupted-long-run-with-the-cli-repair) exited 139 in the suite process after 221 rounds. Its cause remains open under OBS-01. The [repeat](../benches/child-retest.md#complete-long-repeat-with-the-cli-repair) used the original observer. Confirm observer correctness and overhead before depending on a modified observer or claiming the failure is resolved |
| Deployment | Real cluster submission, target plugins, multi-host faults, storage, sustained business traffic and platform-specific installation remain unverified. Qualify one complete Bunch with the intended candidate and rollback artifacts before any switch. An outstanding required metric, fault case or unresolved effect blocks that instance |

**Stop and recovery.** Reject an incompatible explicit Rust selection
before accepting writes. A running service never changes scheduler
on an error. Stop on an identity mismatch, duplicate submission,
incorrect limit ownership, state loss, privacy failure or unsafe
recovery. Protect the last successful checkpoint and its backup.
After writes, stop the old owner, verify the recovery point and
[reconcile attempts and late reports](rollback-revalidation.md#recovery-choices)
while halted. Do not resume unresolved submissions or replay an
uncertain external effect.

**Why stop here.** The [P09 evidence](../benches/performance-evidence.md)
already answers the local question. Repeating the same endurance
workload cannot establish cold-cache behavior, fixed wide assembly
or real deployment compatibility. Keep those measurements tied to
the relevant CLI or reader investigation (M17) and target-instance
validation (M14). Changing the release default requires a separate
decision (M15). Keep the Python scheduler and rollback artifacts.
