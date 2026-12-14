# M12 rollout decision

This is the original dev291 assessment. See the [M12-P10 local preview
decision](preview-review.md) for the later CLI repair and the
[evidence by build](../benches/performance-evidence.md) for retest results.

**2026-12-13 · Keep Python as the default.** The Rust service is available
for explicit evaluation. No production instance qualifies for a default
switch. Large-tree event-loop delays and end-to-end child command
latency exceed the [frozen thresholds](../benches/acceptance.md).
Keep the Python implementation, old wheels and recovery path.
M13 has not started.

## Scope and user contract

Use the original [Python entry point](service.md#original-python-example)
for both ways of working. A script can construct `TaklerServer` and add
its Flow to `server.bunch` in the same interpreter. It can call
`flow.begin()` locally or wait for a client command. Leaving the Bunch
empty at startup uses the same service and accepts a later Load.
When a checkpoint exists, restore and halt rules apply to either initial
tree. A separate Rust server is unnecessary.

For evaluation, install the matching service API 3 wheel and set
`TAKLER_CORE_BACKEND=rust` **before** creating the server. Rust owns
the live scheduling state of an entire Bunch. Python hosts the user
objects, synchronous hooks, authorization, network services and external
execution. The optional Summary receiver is independent. A running
instance cannot change owners on a failed request.

| Input | Reviewed scope |
| --- | --- |
| Reference | `16e11efc9b09`, installed `0.1.1.dev196+g16e11efc9` |
| Candidate | Product change in `315b18457eb9`, installed `0.1.1.dev291+rf870fcc11724`, [14 verified wheels](../benches/revised.sha256) |
| Platform | Local Linux x86-64 WSL2. CPython 3.14.3 for application and performance tests, 3.11.15 through 3.14.3 for the release matrix |
| Boundaries | [Host and workload freeze](../benches/candidate.md), [patch digest and first failures](revalidation.md#revised-pair). Earlier hybrid and M11 reports describe different implementations or artifacts |

## Evidence by decision

| Decision | Result | Evidence |
| --- | --- | --- |
| Can the same Python program define and run a Flow, or start an empty server? | Passed locally | [Seven entry point tests per selection](revalidation.md#behavioral-evidence), [original object and hook compatibility](compatibility.md#live-migration-contract), [empty service and later Load](service.md#initially-empty-service) |
| Does the scheduler agree on tested state transitions? | Passed for the recorded cases | [Tree](../benches/tree.md), [trigger](../benches/triggers.md), [command](commands.md), [shadow and differential checks](revalidation.md#behavioral-evidence). Includes 250 interleavings with 582 submissions. Eighty replay steps matched across six cases |
| Do the application and integrations still work? | Passed on repeat | [Application and coverage](revalidation.md), [final installed checks](#final-checks), 37 non-capacity cases, eight Go/HTTP pairings and 199 harness tests. [Downstream](downstream.md) verified 18 export tests and 132 local integrations per selection |
| Can Summary be used independently? | Passed | [18 live combinations](downstream.md#live-receiver-matrix) covering both transports and three receivers, 48 native pages, zero fallback pages and 24 Python-only pages. [Versions](versions.md) bind fixed reads and private recovery data to a commit |
| Do the installed releases interoperate? | Passed locally | [64 installation checks](installations.md). 48 successful boots and 16 expected refusals before accepting writes. [104 recovery checks](rollback-revalidation.md) including failed final saves, crashes and damage. One local Shell attempt per fixture |
| Does the service release resources? | Within the measured limits | [Five completed loads](../benches/service-capacity.md) including a fresh 7,200.001 s run plus 135 s settling. RSS grew 22.68 MiB/h against 64. Median FD and thread counts were unchanged. Old roots and readers reached zero before the final probe |
| Are joint latency limits met? | **Failed** | [Joint review](../benches/joint.md). All three large monitors exceeded the loop maximum and CLI p95 and p99. Holding the default is required even where integrity and resource checks passed |

The [endurance log](../benches/service-capacity.md#cap-003-two-hours-plus-settling)
retains a separate interrupted 224-round attempt without a cleanup
verdict. Only the uninterrupted 240-round run qualifies. The [M5 Go/HTTP expiry failure](revalidation.md#scenario-attempts)
and a [concurrent Rust test timeout](revalidation.md#behavioral-evidence)
are recorded with their repetitions.
The original causes remain uncertain. No timeout or cutoff was loosened.

## Final checks

The CPython 3.14.3 installed host passed all 177 native integration and
diagnostic tests with Rust selected. The locked workspace passed 84 tests,
`cargo fmt` and `cargo clippy --all-targets` with warnings denied. Ruff
checks and formatting passed across the checkout. The [earlier native
test count](revalidation.md#behavioral-evidence) predates the new
measurement tests. Counts overlap across campaigns.

Rechecked all 14 SHA-256 digests. All 126 scheduler modules excluding
the generated version file match the candidate wheel byte for byte.
Both installed environments matched all 131 Python and extension files
in the three 3.14 wheels. The development checkout's editable distribution
metadata still showed the original version, so the comparison used
import paths and file contents. Its two shared objects matched the
candidate wheels. No runtime, lockfile or application suite change
followed the revised build.

The final [application runs](revalidation.md#behavioral-evidence)
used the installed host Python and a sibling Go checkout for integration
fixtures. Run `python -B -m pytest -q --tb=short -rfEs --disable-warnings tests`
with `TAKLER_CORE_BACKEND=rust` and repeat with the variable unset.
Record the interpreter exit status separately from shell cleanup.

| Installed selection | Passed | Skipped | Warnings | Duration | pytest exit | Shell exit |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Rust | 4,314 | 14 | 45 | 694.25 s | 0 | 0 |
| Default Python | 4,314 | 14 | 45 | 623.37 s | 0 | 0 |

The skip lists were identical. Twelve require the separate G0 runner,
one has an empty parameter set and one only applies to HTTP. No G0
result is claimed. The Rust run above repeats an earlier installed
run that reported 4,314 passed and 14 skipped with shell status 1.
An empty successful command reproduced that exit failure in the login
shell's console cleanup hook. A smaller pytest invocation returned 0
before the shell exited with 1. The repeat kept the same tests and
thresholds and checked both exit codes.

## What still blocks a switch

The following figures come from the [additional live check](../benches/joint.md#live-equal-revision-results)
with 100,000 tasks, four active jobs and four independent windows. The
overlap column is a subset of the same run. All values are milliseconds.
The scheduled refresh times include dispatch delays.

| Metric | Required | Whole | Overlap | Result |
| --- | ---: | ---: | ---: | --- |
| Complete scheduled first summary p95 | ≤ 5,000 | 1,054.335 | 1,054.335 | Passed |
| Ordinary marker detail upper bound, max | ≤ 200 | 3.592 | 3.592 | Passed |
| Equal revision sync, max | ≤ 100 | 13.174 | 12.128 | Passed |
| Sparse sync, max | ≤ 200 | 14.344 | 13.617 | Passed |
| Loop p99 | ≤ 50 | 2.287 | 2.208 | Passed |
| Loop max | ≤ 250 | 33,357.499 | 21,285.192 | **Failed both** |
| Child CLI p95 | ≤ 200 | 596.838 | 479.265 | **Failed both** |
| Child CLI p99 | ≤ 500 | 707.400 | 479.265 | **Failed whole** |
| Child CLI max | ≤ 1,000 | 707.400 | 479.265 | Passed |

There were 85 equal-revision refreshes, including 48 confirmed inside
writes. All 12 additional meter commands ran inside writes. The other
[ten-cycle monitor](../benches/joint.md#cap-004-100k-with-ten-steady-cycles)
had CLI p95 of 478.823 ms overall and during possible writes. It also
stalled for 3,153.250 ms between the first and last window operations.
These delays can affect one-file Python programs and initially empty
servers alike.

The [paired scans](../benches/service-costs.md#scheduling) verified the
work done in 72 trials. For a directly built tree of 100,000 waiters,
the Rust scan medians were 6.29, 9.63 and 172.37 ms for 0, 10 and
1,000 admissions. The same-branch Python medians were 1,046.93,
1,044.49 and 1,140.99 ms. Publishing a version for 1,000 admissions
cost another 187.19 ms in Rust. These scan measurements exclude the
loading, polling and command delays in the table.

The [full-detail controls](../benches/joint.md#full-detail-control)
completed 12 standard reads and six wide streams. Six wide assembly
requests reached the existing client budget. Stream this shape and
require the completion proof. Streaming costs and the summary target
are separate. A workflow requiring wide in-memory assembly remains
unqualified.

## Repairs and required retests

1. **Bound work on the writer.** Profile Load additions, Begin and
   marker Suspend and Resume on the same tree. Separate binding, whole
   tree registration, validation, publication and execution. In the two
   original large monitors, 43 of 44 delays above 250 ms intersected
   these commands. Their overlap identifies profiling targets. Preserve
   ordering, attempt checks, shared limits and atomic visibility when
   moving work off the loop or splitting it into bounded steps.
2. **Reduce child startup latency.** Time interpreter startup, imports,
   command setup, RPC and exit independently. In the live control the
   pre-RPC p95 alone reached 393.887 ms. Retain the actual CLI, gRPC
   identity checks and end-to-end timing. Recheck late, rejected and
   uncertain submissions with real local jobs.
3. **Repeat the joint evaluation on a frozen build.** Recheck both
   Python entry points, full application suites, receiver combinations,
   all five loads, the checkpoint probe and live equal-revision test.
   Include the loading interval, every attempt and separate save
   populations. Repeat full streaming and assembly with real target
   shapes, active mutations and concurrent readers. Verify bounded
   queues, retained versions, cancellation and recovery under load.
4. **Qualify a specific deployment.** Confirm its extensions, job
   backend, storage, network and sustained workload. These local tests
   leave multi-host failures, actual Slurm and Donau submission, longer
   soaks and other platforms unverified. Assign distinct package
   versions before publishing and repeat installation and rollback
   checks on the selected artifacts. Keep unresolved effects halted.

Only reconsider a whole-instance switch after the failed limits and
target-specific gaps are resolved. An explicit rollout decision and a
verified recovery point are still needed before changing a live owner.
