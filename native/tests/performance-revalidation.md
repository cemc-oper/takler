# M12 performance build verification

## Frozen pair

The [performance repairs](../benches/repairs.md) through
`4228144252b9520861ee71dcacc51835a548b6d2` produced
`takler 0.1.1.dev313+g422814425`, Core service API 3 and Summary API 1.
The reference remains `0.1.1.dev196+g16e11efc9` from
`16e11efc9b09c70f59d56f4f0bb162095216852f`. Python remains the default.

Use the [new manifest](../benches/repaired.sha256) for this campaign.
The [build script](../tools/release/build.sh) rebuilt all 14 wheels from
the clean revisions. Even rebuilt Summary libraries with unchanged
sources have different hashes from the [previous set](../benches/revised.sha256).
Verify the exact files used in a run. Both extension distributions still
use version `0.1.0`. Installation by explicit wheel path does not exercise
package index upgrades or signing.

The [host, dependencies, paired projects and workload hashes](../benches/candidate.md)
apply here. Linux x86-64 WSL2 reported 16 logical CPUs, 32,727,212 KiB
RAM and 8 GiB swap. The release runtime export matched the earlier file
byte for byte. CPython 3.14.3 used separate, freshly locked application
and scenario environments. Their 102 and 40 other distributions matched
the corresponding previous installations. Both passed `uv pip check`.
All 129 tracked scheduler Python files matched the new wheel, excluding
the generated version. The 134 Python and extension files from the
three wheels matched both installed environments, including that version.

## Installation and recovery

Use a new private directory outside the checkouts and the
[legacy service API 1 wheels](installations.md#reproduction) for
the stale installation tests. Verify both manifests first. From the
scheduler root, with `PRIVATE` and `LEGACY` set to absolute paths, run

```bash
umask 077
manifest="$PWD/native/benches/repaired.sha256"
(cd "$PRIVATE" && sha256sum --check "$manifest")
sha256sum --check "$LEGACY/SHA256SUMS"
for minor in 3.11 3.12 3.13 3.14; do
    bash native/tools/release/matrix.sh "$PRIVATE" "$minor" "$LEGACY"
    python3 -IB native/tools/release/rehearse.py "$PRIVATE/$minor"
    python3 -IB native/tools/release/rehearse.py "$PRIVATE/$minor" --bidirectional
done
```

The [installation matrix](installations.md#evidence-per-interpreter)
and [recovery scenarios](rollback-revalidation.md#recovery-choices)
use the existing drivers and assertions. Counts in the three middle
columns are isolated process checks. The last two columns show the time
from the latest durable snapshot to the unsaved completion receipt.
Those fixture timings give no bound on the loss window of a live service.

| CPython | Install | Recovery | Round trip | Crash gap ms | Failed save gap ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 3.11.15 | 16 | 20 | 6 | 807.394 | 813.697 |
| 3.12.3 | 16 | 20 | 6 | 918.304 | 934.905 |
| 3.13.12 | 16 | 20 | 6 | 860.623 | 835.654 |
| 3.14.3 | 16 | 20 | 6 | 898.619 | 920.221 |

All 64 installation probes passed. Each minor had eight boots with native
Summary, four with a Python reader and four expected construction failures
with unchanged checkpoint hashes. The failures covered missing Core before
and after installation, actual API 1 and an injected API mismatch.
The final primary and backup had mode 0600 on all four interpreters.

The 104 recovery checks comprised 64 original Python and 40 Rust service
processes. Each handoff waited for the prior listener to close. Both
directions recovered v3 state, including held slots and in-flight jobs.
The failed final save preserved the newer pair written by Rust. The old
service reconciled the later completion against the matching attempt.
A damaged primary recovered from backup. Two damaged copies prevented
startup. The 28 independent fixtures produced 28 unique Shell launches,
24 completed final checks and four intentional refusals. All 168 retained
checkpoint files and copies had mode 0600. Raw receipts, credentials and
job directories stay private.

## Behavioral checks

Use the [installed host workflow](revalidation.md#behavioral-evidence)
and [paired job and receiver commands](downstream.md). Counts overlap.
The same-process tests use the original Python API with a preloaded Flow
and an initially empty service. Both run in one interpreter with the
selected scheduler. Native-specific tests may pin their own selection.

| Selection | Outcome |
| --- | --- |
| Locked workspace, fmt and Clippy with warnings denied | 88 tests including 81 scheduler tests. Both replay tests also passed without libpython in an otherwise empty environment with `PATH=/nonexistent` |
| Fixed Python compatibility | 159 signatures and the example matched on the original and new packages |
| Recorded scheduling traces | Six cases and 80 steps matched with no incomplete cases, including a separate capture and replay |
| Generated comparisons against the pinned reference | 150 scheduling cases and 752 steps, 150 tree cases and 1,188 steps, 250 interleavings and 3,530 steps including 582 submissions |
| Trigger comparisons on each package | 85 fixed examples, 256 guard combinations and 1,000 generated expressions. The latter produced 459 syntax, 123 binding and 304 evaluation errors and 114 values as expected |
| Installed entry points and native diagnostics | Seven entry checks with each selection, 226 native tests with Rust selected |
| Direct takflow and local integration | 18 export and build cases and 132 job, Shell and callback cases with each selection. Four real local evidence records per selection |
| Live Summary including Python, old and new receivers | All 18 combinations over HTTP and gRPC. 48 native pages, zero fallback pages, 24 Python pages |
| Old and new Summary wheel comparison | Unicode probe matched with each, 378 client and transport tests passed and one HTTP-only case skipped per wheel |
| Paired Go | `make check` and `go test -count=1 ./...` passed including protocol and wire fixtures. Common 77.5%, cmd 85.0% |
| Scenario harness | 41 catalog entries validated, 199 tests passed |

The initial reference command used an installed module for
[chain.py](../tools/reference/chain.py). The script requires a clean Git
checkout for its provenance check. Repeated with the original checkout's
`src` on the import path for that command. The candidate's traces and
rejected reference were also compared directly to the stored fixture.
All other comparisons used installed packages.

Both source unit runs with strict markers passed 3,516 tests with
one skip. The first coverage report tried to open an XML output as a
data file. A separate output name eliminated the warning. All nine CI
checks passed on the original measurements.

| Backend | Client and protocol | Serialization | Schema | Replace | Auth | Zombie | Audit | TLS | TUI |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Rust | 88% | 89% | 99% | 93% | 91% | 97% | 95% | 100% | 62% |
| Default Python | 88% | 87% | 99% | 92% | 91% | 97% | 95% | 100% | 62% |

## Installed application

Repeat the [full application command](rollout-review.md#final-checks)
in separate runs using the installed 3.14 host Python, the direct
takflow source on `PYTHONPATH`, the pinned Go checkout adjacent and the
paired Go and Orvix binaries. Keep a distinct `R3_13_EVIDENCE_DIR` per run.
Each produced all four real local job records. No other test suite ran
during either measurement.

| Selection | Passed | Skipped | Warnings | Elapsed s | Longest fault s | Missing final s | Exit |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Rust | 4,349 | 14 | 45 | 641.20 | 18.537 | 18.341 | 0 |
| Default Python | 4,349 | 14 | 45 | 574.36 | 15.730 | 15.730 | 0 |

Both runs passed all 16 memory-only fault injections, including the
[previous timeout](revalidation.md#behavioral-evidence). The parent
records confirm successful exits within the unchanged 27 s timeout.
An injected fault succeeds here when the diagnostic detects the problem
and declines qualification. The skip lists were identical. Twelve
entries require the separate G0 runner, one parameter set was empty and
one check is HTTP-only. This campaign makes no G0 validation claim.

## Installed scenarios

Follow the [private scenario launcher](../benches/candidate.md#scenario-environment)
without sampling. Run all non-capacity IDs from the suite catalog with
the local profile when available and offline otherwise. In separate new
directories repeat EXE-001, DPL-003, DEP-001, QRY-001, QRY-002, QRY-003,
SEC-003 and RCV-001 with `--client go --transport http`.
No case required a retry.

| Run | Successful reports | Service boots verified | QRY-002 s |
| --- | ---: | ---: | ---: |
| Offline and local Python/gRPC | 5 + 32 | 38 | 125.27 |
| Local Go/HTTP | 8 | 9 | 124.60 |

All 45 terminal reports and runner exit codes indicated success.
Every service log, including the isolated peer and restarted processes,
confirmed the installed 3.14 application and extensions, service API 3
and Rust ownership. Both QRY-002 runs checked long-session expiry and
reconnect. The four recovery cases covered normal shutdown, damage,
a killed service with external work and periodic save failure. The
takflow and Orvix case used local execution. No cluster deployment,
multi-host failure or disk power loss was simulated.

Before capacity measurement, the 14 wheel digests, both installations
and all 13 pinned inputs were checked again. Inputs included the four
workload files, suite catalog, three locks, release dependencies,
100,000-waiter definition, two Go binaries and Orvix. No service source,
toolchain lockfile, timeout or acceptance threshold changed.

## Query publication repair

[CAP-003 exposed a failed full read](../benches/capacity-retest.md#cap-003-initial-warmup-failure)
on the first performance build. Keep that result and the preliminary
checks above tied to the earlier pair. The new scheduler comes from
`fb6b59234e7375dbd9484a2999422c3e1a4545ed` and reports
`0.1.1.dev319+gfb6b59234`. The [new manifest](../benches/query-repair.sha256)
differs only in the application wheel. All 13 other files, including the
Core and Summary binaries for every interpreter, were copied from the
first performance build and checked against its hashes. All locks and
the runtime export were unchanged.

To reproduce, copy the verified old wheel and the four pairs of minor
version subdirectories (`old` and `candidate`) into a new private tree.
Create a fresh baseline environment per interpreter as in the
[build script](../tools/release/build.sh). At the clean repair revision
build the new application with
`uv build --offline --wheel --out-dir "$PRIVATE/candidate"`.
A local rebuild needs its own manifest. To verify the actual pair tested
here, use `query-repair.sha256` in the [installation commands](#installation-and-recovery).
Fresh locked host and scenario environments matched both dependency
lists. All 129 source modules, 134 installed files per environment and
14 wheel digests were verified again.

| CPython | Install | Recovery | Round trip | Crash gap ms | Failed save gap ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 3.11.15 | 16 | 20 | 6 | 923.855 | 867.138 |
| 3.12.3 | 16 | 20 | 6 | 893.085 | 858.942 |
| 3.13.12 | 16 | 20 | 6 | 811.712 | 882.875 |
| 3.14.3 | 16 | 20 | 6 | 898.808 | 943.739 |

All 64 installation and 104 handoff checks passed again, including
16 expected construction failures, four unsaved crash receipts, four
failed final saves and four refusals to recover doubly damaged state.
The 28 fixtures each had one unique Shell attempt and the same 168-file
permission check passed. No service listener was shared.

The [direct and socket regressions](../benches/repairs.md#verification-across-the-service-boundary)
are included in the 232 installed native tests. Repeated both seven-case
entry selections, workspace tests and standalone replay, both reference
comparisons, the 159 signatures and all generated traces. Repeated the
two strict unit runs with the same counts and nine per-backend
coverage results shown above. The paired uncached Go tests, both sets
of 18 takflow and 132 direct checks, all 18 live receiver combinations,
both 378-test extension runs and 199 harness checks passed with the same
skips and page counts.

### Full repeats on the query repair

The same isolated commands completed on both installed application
selections. The 16 injected faults passed, including the missing final
record with the original deadline. The same 14 individual skips and
four direct job outputs appeared on each backend.

| Selection | Passed | Skipped | Warnings | Elapsed s | Longest fault s | Missing final s | Exit |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Rust | 4,349 | 14 | 45 | 650.73 | 18.692 | 18.592 | 0 |
| Default Python | 4,349 | 14 | 45 | 576.84 | 15.578 | 15.578 | 0 |

The 37 non-capacity and eight Go/HTTP scenario executions all passed
on the first attempt with the repaired wheel. Long-session expiry and
reconnection took 125.29 s and 124.71 s respectively. Verified every
report and all 38 and nine service boots, including the separate
configuration peer. Each confirmed the candidate application, installed
extensions, API 3 and Rust owner. The 13 workload and dependency inputs
and installed file checks matched the freeze before repeating capacity.

## Scheduling observer repair

The [single-Flow retest](../benches/cost-retest.md#single-flow-service-loop)
found a separate class and instance observer issue. The
[fix](../benches/repairs.md#scanning-observer-and-single-flow-begin)
changes only `src/takler/server/run_effect.py` in the installed
scheduler. Freeze the clean revision
`4d1a78b176d443e712d91db3281c2c05f3644104` as
`takler 0.1.1.dev339+g4d1a78b17`. The two scheduler selections still
share one Python entry point. Python remains the default.

Rebuild only the application as in the [query repair](#query-publication-repair).
The [new manifest](../benches/scan-repair.sha256) matches the prior
one on the other 13 artifacts, including both native extensions for
every interpreter. Recheck all 14 hashes, all 129 application modules
apart from the generated version, and all 134 installed Python and
extension files on both 3.14.3 hosts. Other package versions matched
the original application and suite environments. The release runtime
export and all 13 workload and dependency inputs matched.

Repeat the [installed and recovery matrix](#installation-and-recovery)
in fresh private directories with the original reference. The final
columns are the observed times from the latest durable snapshot to
receipt of the unsaved completion in milliseconds. They provide no
upper bound on the loss window of a live service.

| Python | Installation | Rollback | Bidirectional | Crash | Failed save |
| --- | ---: | ---: | ---: | ---: | ---: |
| 3.11.15 | 16 | 20 | 6 | 801.135 | 904.360 |
| 3.12.3 | 16 | 20 | 6 | 942.857 | 909.972 |
| 3.13.12 | 16 | 20 | 6 | 832.553 | 828.809 |
| 3.14.3 | 16 | 20 | 6 | 901.498 | 912.680 |

All 64 installation and 104 handoff checks passed. The expected
refusals, damaged-file recovery behavior, 28 distinct attempts across
28 real Shell launches and 168 restricted checkpoint files matched
the previous matrix. Both installations and rollback paths use the
exact files above. New native packages with the same distribution
version still require separate identification before publication.

### Functional checks with the observer repair

Reused the [behavioral commands](#behavioral-checks). All checks below
ran with the final application or against the unchanged workspace.

- The locked workspace passed formatting, Clippy with warnings denied,
  88 tests and a separate replay of two tests without libpython or
  a system PATH. The installed Rust selection passed 261 native tests,
  including the [class and instance observer guards](python/test_background_load.py).
- Both startup selections passed the four shared service cases and
  three original same-process examples. Repeated the 159 API signatures,
  original chain, 80 shadow steps, all generated schedules, trees,
  guards, triggers and 250 interleavings including 582 submissions.
- Each source unit run passed 3,516 tests with one skip. All nine
  coverage results per selection matched the earlier table. The paired
  Go `make check` and uncached tests passed at 77.5% in common and 85.0%
  in cmd. The scenario catalog validated 41 cases and 199 harness tests
  passed.
- Each backend passed 18 downstream and 132 local checks. The installed
  receiver runs each passed 378 tests with one skip. All 18 transport
  and receiver combinations passed, with 48 native pages, no fallback
  and 24 pure Python pages. After the stop log, the original reference
  emitted a Uvicorn lifespan cancellation in all six processes. The
  previous matrix logged this in five of six reference processes.
  Neither selection of the repaired scheduler emitted that traceback.

### Application runs with the scheduling observer repair

Each invocation reported 4,349 passes, 14 skips and 45 warnings. Verified
the same skip list as before, the four direct job records and all 16
fault results per run. The fault cases kept the 27 second deadline.

| Selection | Elapsed s | Longest fault s | Missing final s | Exit |
| --- | ---: | ---: | ---: | ---: |
| Rust | 645.62 | 18.991 | 18.893 | 0 |
| Default Python | 579.26 | 15.775 | 15.775 | Unrecorded |
| Default Python repeat | 575.93 | 15.477 | 15.376 | 0 |

The terminal was interrupted after the first default summary. The
individual test results survived but the shell receipt did not. The
repeat ran to completion. In both default invocations the deliberate
server kill in the [concurrent checkpoint case](../../tests/integration/test_crash_windows.py)
left an idle pool worker and its resource tracker behind. The repeat
showed both processes blocked for over three minutes even after pytest
printed its summary. The abrupt kill path is independent of the
backend preference because this fixture clears the backend variable.
The missing exit receipt has no established cause.

The [unmodified single-Flow probe](../benches/scan-retest.md#single-flow-service-loop)
passed three times. Repeat subsequent scenarios and capacity checks
on the [checkpoint worker repair](../benches/repairs.md#checkpoint-worker-after-a-service-crash).

## Checkpoint process lifetime repair

The [owner lifetime change](../benches/repairs.md#checkpoint-worker-after-a-service-crash)
affects the spawned, built-in checkpoint encoder. The only new module
content in the installed application is in `src/takler/server/checkpoint.py`
and the generated version. Freeze
`fe51e02a52fc0e0b68746f0dbc2a0dbb154f9f3f` as
`takler 0.1.1.dev342+gfe51e02a5`. The [new manifest](../benches/checkpoint-repair.sha256)
retains all 13 other verified files from the [previous build](#scheduling-observer-repair).
Build and install as in the [query repair](#query-publication-repair)
using the new manifest and fresh environments with the same third-party
packages. Verify all 14 wheels, 129 tracked application modules, 134
installed files on each 3.14 host and the 13 frozen input hashes.

Repeat [installation and recovery](#installation-and-recovery) against
the same reference and legacy wheels. The last two columns give the
time in milliseconds between the durable capture and the unsaved
receipt. Each describes one local fixture.

| CPython | Installation | Rollback | Bidirectional | Crash gap | Failed save gap |
| --- | ---: | ---: | ---: | ---: | ---: |
| 3.11.15 | 16 | 20 | 6 | 908.289 | 812.079 |
| 3.12.3 | 16 | 20 | 6 | 1029.292 | 998.430 |
| 3.13.12 | 16 | 20 | 6 | 814.180 | 814.104 |
| 3.14.3 | 16 | 20 | 6 | 866.464 | 910.983 |

All 64 installation checks, including 16 planned refusals, and all
104 handoff checks succeeded. Each of the 28 real Shell jobs made
exactly one attempt, with 28 unique identities, 24 completed checks
and four refusals to restore two damaged copies. Verified mode 0600
on all 168 saved files and copies.

### Functional checks with the checkpoint repair

- In separate installations of the new wheel on every minor version,
  run [the process regression](python/test_checkpoint_lifetime.py) and
  [backup rotation](python/test_backup_rotation.py) with both selections.
  All 56 checks passed. The abrupt exit leaves a restorable checkpoint
  and both the encoder and its resource tracker close their inherited
  output pipe.
- Repeated the seven entry checks per selection and all 262 installed
  native tests. The locked Rust workspace passed formatting, Clippy,
  88 tests and the two separate replay checks without libpython.
- Matched the [previous comparison counts](#behavioral-checks) for
  API signatures, the original chain and rejection, 80 shadow steps,
  trees, schedules, interleaving and triggers. Invoking
  `trigger_diff.py` as a module failed on its sibling import.
  Running `python -B native/tools/reference/trigger_diff.py` matched
  all 1,000 generated cases for the reference and the new application.
- Each backend passed 3,516 strict unit tests with one skip and the
  same nine coverage numbers as above. Paired Go checks including
  uncached tests passed with 77.5% and 85.0% coverage for common and
  cmd. All 41 scenarios validated and all 199 harness tests passed.
- Both selections passed 18 takflow and 132 local checks with four
  job records each. Each receiver package passed 378 checks with one
  HTTP-only skip. The 18 live combinations recorded 48 native pages,
  no fallback and 24 Python pages. Only the original reference had
  lifespan cancellations after the stop log, in five runs out of six.

### Full application repeats with the checkpoint repair

Repeat the [isolated installed command](#installed-application). Both
runs completed successfully, with the same 14 individual skips as
the previous builds. Each produced the four direct job records and
16 expected fault outcomes within the original timeout.

| Selection | Passed | Skipped | Warnings | Elapsed s | Longest fault s | Missing final s | Exit |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Rust | 4,349 | 14 | 45 | 645.76 | 18.846 | 18.590 | 0 |
| Default Python | 4,349 | 14 | 45 | 575.66 | 15.377 | 15.377 | 0 |

In each run the original crash test restarted the killed server. No
process held the test's output log open after recovery. After each
complete pytest exit a second check of process output descriptors
found no writers to that invocation's temporary directory.

Between the runs, the [offline latency reader](../benches/repairs.md#unrounded-latency-checks)
gained twelve checks. The full installed native suite passed 274 tests
including those checks. No runtime code changed.

### Installed scenarios with the checkpoint repair

Follow the [same scenario commands](#installed-scenarios) in fresh
private directories. All 45 reports passed without a retry. Every
service log, including restarted listeners and the isolated peer,
confirmed `0.1.1.dev342+gfe51e02a5`, both installed extensions,
service API 3 and the Rust LiveCore owner.

| Profile | Reports | Verified boots | QRY-002 s |
| --- | ---: | ---: | ---: |
| Offline | 5 | 0 | — |
| Local Python/gRPC | 32 | 38 | 125.29 |
| Local Go/HTTP | 8 | 9 | 124.60 |

Both long sessions expired and reconnected. The four recovery
scenarios included damage, killed service recovery and periodic
save failure. External execution used local jobs. Before starting
capacity, verified the two installations, 14 wheel digests and 13
input digests again, then enabled the original `--sample` launcher.

## CLI startup repair

The [repeated control](../benches/checkpoint-retest.md#repeatability-of-the-live-equal-revision-control)
found a p95 breach on the third run. Freeze
`5685997572150a5db50d55b17e038af50aed614e` as
`takler 0.1.1.dev364+g568599757` with the [new manifest](../benches/dispatch-repair.sha256).
The [two CLI changes](../benches/cli-contention.md#generated-connection-settings)
affect the console entry, argument handling and loading connection
settings. The application wheel differs from the checkpoint repair in
four Python client files, the generated version and package metadata.
All 13 other artifacts, including the Core and Summary extensions,
are byte-identical. The Python default and both server entry paths
are unchanged.

Use the [same build and installation procedure](#query-publication-repair)
in fresh environments with identical dependency versions. Checked the
14 digests, all 130 source modules and 135 installed Python and native
files per environment on 3.14. The generated console scripts resolve
`takler.client._console:main`. All 13 workload and tool fingerprints
matched the earlier freeze.

### Functional checks with the CLI repair

The [client checks](../../tests/unit/client/test_cli_dispatch.py),
[settings checks](../../tests/unit/client/test_cli_startup.py),
[process lifetime tests](python/test_checkpoint_lifetime.py) and
[backup tests](python/test_backup_rotation.py) passed in all eight
combinations of CPython 3.11 through 3.14 and both backend selections.
Each passed 85 tests. Verified the installed console target and help
through both the script and `python -m takler.client` on every minor.

On CPython 3.14.3 both selections passed seven same-process entry
checks. The installed Rust selection passed all 275 tests under
`native/tests/python`. The locked workspace passed formatting,
Clippy with warnings denied and 88 tests. The two replay tests also
passed in an empty environment without libpython.

The [reference checks](#behavioral-checks) again matched all 159
signatures, the original chain and its rejection, 80 shadow steps,
150 schedule and 150 tree cases, 250 interleavings with 582
submissions, 256 guard combinations, 85 trigger cases and 1,000
generated expressions. Go passed protocol checks and uncached tests.
Coverage was 77.5% for common and 85.0% for cmd. The pinned suite
validated 41 scenarios and passed all 199 harness tests.

Both strict unit runs passed 3,574 tests with one HTTP-specific
skip each. All nine coverage floors held.

| Selection | Client and protocol | Serialization | Schema | Flow replacement | Auth | Zombie | Audit | TLS | TUI |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Rust | 88% | 89% | 99% | 93% | 91% | 97% | 95% | 100% | 62% |
| Default Python | 88% | 87% | 99% | 92% | 91% | 97% | 95% | 100% | 62% |

The [installed CLI comparison](../benches/cli-contention.md#dispatch-of-job-receipts)
matched the checkpoint wheel on all four interpreters. Each pair agreed
on all 280 cases, including the 170 that sent an RPC. The 1,120 total
comparisons covered successful and failed replies, explicit and inherited
paths, bad and overridden attempts, disabled calls, help, duplicate
values and unknown flags.

Both selections passed 18 takflow checks and 132 local integration
checks, including four verified direct job records per selection.
The two native receiver packages each passed 378 checks with one
HTTP-only skip. Across 18 live combinations the receivers decoded
48 native pages and 24 Python pages with zero fallback. Three lifespan
cancellations occurred after the reference server's stop message.
Neither current selection produced a traceback.

### Installation and recovery with the CLI repair

Repeat [installation and recovery](#installation-and-recovery).
The last two columns give gaps in milliseconds between the durable
capture and the unsaved receipt on separate local failure fixtures.

| CPython | Installation | Rollback | Bidirectional | Crash gap | Failed save gap |
| --- | ---: | ---: | ---: | ---: | ---: |
| 3.11.15 | 16 | 20 | 6 | 2531.129 | 873.969 |
| 3.12.3 | 16 | 20 | 6 | 922.353 | 970.562 |
| 3.13.12 | 16 | 20 | 6 | 817.069 | 899.431 |
| 3.14.3 | 16 | 20 | 6 | 1063.266 | 1048.293 |

All 64 installation checks and 104 handoffs had the expected outcomes.
The 16 missing or incompatible Core selections were rejected before
accepting writes. Each of the 28 real Shell jobs used one unique
attempt. Twenty-four completed and four fixtures refused recovery
with both files damaged. All 168 saved files and copies retained
mode 0600. These times describe the potential loss of recent
updates on the injected failure paths.
Functional checks ran concurrently with part of the matrix.
The 3.11 crash gap of 2,531.129 ms was larger than the earlier
908.289 ms. The fixture is a recovery check. It establishes no
recovery time or loss bound for a deployment.

### Full application repeats with the CLI repair

Use the [same installed command](#installed-application). The first
Rust-selected run had one failure, 4,406 passes, 14 skips and
45 warnings in 644.61 s. The crash helper failed to decode the
checkpoint command **before** the test damaged its primary file.
The reader used the existence of the file as a barrier. A deterministic
[regression test](../../tests/integration/test_crash_windows.py)
made the empty file visible before writing its content and reproduced
the race.

The [helper](../../tests/integration/helpers/crash_server.py) now
closes a temporary file before replacing the command or reply in
the same directory. The reader checks the operation on the reply.
Both targeted runs passed nine tests each, including the new regression.
The helper still clears the parent's Takler settings, so that specific
subprocess uses the default owner in both runs. The damaged snapshot
and recovery checks, deadlines and installed wheels are unchanged.

| Selection | Failed | Passed | Skipped | Warnings | Elapsed s | Longest fault s | Missing final s | Exit |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Rust first | 1 | 4,406 | 14 | 45 | 644.61 | 19.178 | 18.733 | 1 |
| Rust repeat | 0 | 4,408 | 14 | 45 | 643.91 | 18.715 | 18.600 | 0 |
| Default Python | 0 | 4,408 | 14 | 45 | 575.49 | 15.871 | 15.432 | 0 |

All three runs produced the four direct job records and the expected
16 fault outcomes within 27 seconds. The skips match the previous
campaign, including the twelve that need G0. After each successful
exit no process retained the test directory as its output destination.

### Installed scenarios with the CLI repair

The [unchanged cases](#installed-scenarios) produced 45 successful
reports without a second attempt. Checked every service log for
`0.1.1.dev364+g568599757`, both installed extensions, API 3 and
`owner rust takler_core_native.LiveCore`. All 47 starts matched.

| Profile | Reports | Verified boots | QRY-002 s |
| --- | ---: | ---: | ---: |
| Offline | 5 | 0 | — |
| Local Python/gRPC | 32 | 38 | 125.85 |
| Local Go/HTTP | 8 | 9 | 125.94 |

Both long sessions expired and reconnected. Before starting the
capacity workloads, rechecked all 14 artifacts, 130 application
source files, 135 installed files in each environment and 13 frozen
inputs. Switched the private launcher to the same `--sample` mode
used for the earlier capacity runs.
