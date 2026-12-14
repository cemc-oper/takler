# Default Rust scheduler verification

## Candidate

The application commit is `b56fef51be1fa7a7387e224a723d07b2e4cbb696` on
`rust-core`. On Linux x86-64 with CPython 3.14.3 the [wheel
set](../benches/default-core.sha256) contains Takler
`0.1.1.dev390+gb56fef51b`, Core 0.1.1 with service API 3 and optional
Summary 0.1.0 with API 1. Both environments matched the wheel bytes for
all 138 package files. All 130 source modules apart from the generated
version file matched the checkout. The test and scenario environments
passed dependency checks with 105 and 43 installed distributions.

Build from a clean checkout with `python scripts/build_wheels.py ../wheels`.
Keep the generated manifest and verify the files in that directory with
`sha256sum -c SHA256SUMS`. Each rebuild has its own checksums.
Use a separate environment for tests. From the checkout root run

```bash
export UV_PROJECT_ENVIRONMENT="$(realpath ../host)"
uv sync --locked --all-groups --no-install-project --no-install-package takler-core-native
uv pip install --python ../host/bin/python --no-deps ../wheels/*.whl
uv pip check --python ../host/bin/python
../host/bin/python -IB scripts/build_wheels.py --inspect takler takler_core_native takler_summary_kernel
```

Leave `TAKLER_CORE_BACKEND` unset. The default service attached one
`takler_core_native.LiveCore` to the Bunch. The normal [entry
points](service.md) both passed, including shutdown and a new server
reading the saved state. The explicit Python scheduler remains a separate
temporary reference. Each selection used its own work directories.

An initial attempt to resolve an exported all-groups requirements file
offline stopped at a missing registry cache entry for cffi. The locked
sync above installed the test dependencies without another resolution.
The same three verified wheels were then installed and rechecked.

## Installation and recovery

The [isolated installation check](../../scripts/check_install_matrix.sh)
passed for a client, server, HTTP, TUI and optional receiver on CPython
3.11.15, 3.12.3 and 3.14.3. Set `TAKLER_INSTALL_PYTHON` to the target
minor version when running the script. The server
verified actual ownership, a root query and the final checkpoint. A pure
client could read a Summary with neither extension installed. A missing
or incompatible binding prevented default service construction.

In a separate clone, `uv sync --locked --no-default-groups --extra server`
installed 22 packages. A second sync had no work. Updating the modification
time of `native/crates/takler-core/src/lib.rs` invalidated only the
`takler-core-native` build. After rebuilding, the next sync was a no-op
and the server again selected LiveCore.

On 3.14 use [the release layout](../tools/release/build.sh) with the
verified reference wheel and Summary from `16e11efc9b09`. Keep the
previously built reference artifact, use the current wheel set as
`candidate` and compare the locked runtime requirements. Run

```bash
bash native/tools/release/matrix.sh "$release" 3.14
python native/tools/release/rehearse.py "$release/3.14"
python native/tools/release/rehearse.py "$release/3.14" --bidirectional
```

All 15 installation probes and 26 recovery worker stages passed. The
current service ran without a backend override, including handoff before
a write, after publication, after a crash and after a failed save.
Verified backup recovery and refusal of two damaged files. Both transfer
directions preserved the active attempts, reservations and repeat value.
A checkpoint covers the saved state only. Unsaved acknowledgements still
require reconciliation with external work.

## Independent checks

The locked workspace passed formatting, Clippy with warnings denied
and 88 tests. Two standalone replay tests also passed with an empty
environment and `PATH=/nonexistent`. The public API fixture matched
159 signatures on the original Python reference and installed candidate.
The original traces replayed all 80 steps without incomplete cases.
The generated comparisons covered 150 schedules with 752 steps,
150 trees with 1,188 steps, 250 interleavings with 3,530 steps and
582 submissions, 256 guard combinations, 85 fixed triggers and 1,000
generated expressions. See [the reference methods](../README.md#offline-reference).

Paired Go `c8e2a25bfc8c` passed both protocol checks, wire comparisons,
`make check` and `go test -count=1 ./...`. Coverage reached 77.5% for
`common` and 85.0% for `cmd`. The suite at `077e571c8e44` validated
41 catalog entries and passed 199 harness checks. The direct takflow
contract at `16a5acdddcb3` passed 18 checks.

The scenario package uses a local editable path to its sibling Takler
checkout. Its existing lock was built against the earlier Python project.
Putting that unchanged suite beside this candidate made `uv lock --check`
fail. In a disposable pair of clones, including the `server` extra alongside
`http` and `tui` and regenerating the suite lock resolved the binding from
the sibling workspace. `uv sync --locked --group workflow --group test`
and dependency checks passed with 42 packages, including the actual Rust
owner. EXE-001 with Python/gRPC and QRY-001 with Go/HTTP passed on that
editable pair. Coordinate the suite change with the main checkout merge.
The wheel-based scenario runs use a separate, non-editable installation.

The optional CLI environment variables pointed to a Go 1.27.2 binary
from `5a3ce5f4bd42`. The adjacent Go checkout and test builds used
`c8e2a25bfc8c`. The intervening revision changed automation, tests and
documentation only. The direct workflow used Orvix `59855f64e3c2`.

| Local executable | SHA-256 |
| --- | --- |
| Go CLI supplied by environment | `995b61aa0c3061c97620162f22837a9cd076f5e1a25fef04029963aec8311262` |
| Go query probe | `513feb480a79c09a7e14e427681bb09d573cb2883aeae94c7ef95e8dbad84634` |
| Orvix | `aad25df56504d6788b2788fa5bbe24832855ce7e2b076c328fe82d8199f0d7e0` |

Use these controls only for functional comparisons. The
[M12 performance controls](../benches/candidate.md) have separate
artifact hashes. No capacity, release or cluster qualification follows
from the developer checks.

## Summary and live transports

The [receiver comparison](../tools/reference/compare_receivers.py) passed
378 checks per receiver with one HTTP-only skip each. The [live
matrix](downstream.md#live-receiver-matrix) ran both transports for the
original Python server, the explicit development Python server and the
default Rust service. Each used a pure client, the original receiver and
the current receiver. All 18 rows completed, with 48 native pages,
24 pure pages and no fallback. All 18 processes recorded server shutdown
and exited successfully. The six reference processes also logged an HTTP
lifespan cancellation after the stop message. Neither candidate selection
logged one. Both listeners were enabled per process.

## Application regression

Run the installed host Python from the clean checkout with the
[paired CLI variables](application-regression.md#host-regression),
the direct takflow source on `PYTHONPATH`, a new private
`R3_13_EVIDENCE_DIR` and the paired Go checkout as a sibling. Use
the normal short pytest temporary path for Unix sockets. Run each
campaign separately. The test counts overlap.

```bash
python -B -m pytest -q --tb=short -rfEs --durations=12 tests
python -B -m pytest -q --tb=short -rfEs --durations=12 native/tests/python
python -B -m pytest -q --tb=short -rfEs --durations=12 tests/unit --strict-markers --cov=takler --cov-report=term
```

The application passed 4,413 tests with 14 skips, 45 warnings and exit
code 0 in 708.70 s. Twelve skips need the separate G0 runner, one is an
empty parameter set and one is HTTP-only. The injected missing final
record took 19.88 s inside its unchanged 27 s deadline. Four direct
job records were produced. The 10,000-task batch set and clear tests
took 33.89 s and 34.76 s including fixture construction. These end-to-end
test times flag a profiling opportunity. They do not isolate RPC latency.

The separate native suite passed 283 checks in 49.29 s. Strict installed
unit tests passed 3,579 with the HTTP-only skip in 39.02 s. For a source
checkout with `uv sync --locked` and no Summary wheel, the CI unit command
passed 3,229 tests in 36.21 s. The native Summary module and HTTP-only
assertion were skipped. Both runs met all coverage floors. Apply the
[CI include lists](../../.github/workflows/ci.yml) with the installed
package prefix for wheel coverage. Generated bindings stay excluded.

| Environment | Client and protocol | Serialization | Schema | Flow replacement | Auth | Zombie | Audit | TLS | TUI |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Installed with Summary | 88% | 89% | 99% | 93% | 91% | 97% | 95% | 100% | 62% |
| Source without Summary | 87% | 89% | 99% | 93% | 91% | 97% | 95% | 100% | 62% |

## Scenarios

Use the [separate scenario environment](../benches/candidate.md#scenario-environment)
and this revision's [launcher](../benches/candidate.py). It rejects an
inherited backend override. Check the installed version, API and owner in
each server log. Every invocation gets a fresh directory outside both
checkouts. Compare the process exit status, terminal report and cleanup
records. The job ledger and private checkpoints stay outside Git.

Use the catalog profile for every non-capacity case. Repeat EXE-001,
DPL-003, DEP-001, QRY-001, QRY-002, QRY-003, SEC-003 and RCV-001 with
`--client go --transport http`. QRY-002 waits for actual lease expiry.
RCV-002 includes deliberate startup rejection, and RCV-003 kills a test
server after a durable capture. Verify those expected exits before
distinguishing a successful rehearsal from an unexpected shutdown.

All five offline and 32 local Python/gRPC cases passed. The 38 service
starts included the isolated peer and recovery restarts. All recorded
cleanup outcomes closed their listeners and matched the expected exit.
The first QRY-002 run took 125.12 s. The recovery cases verified that
the external process was reconciled after a crash, a failed save blocked
resume, a later save cleared the checkpoint error and a manual halt
survived recovery. The takflow–Orvix case ran seven local jobs with
two concurrent workers. Its injected exit code 7 kept the merge queued.

All eight Go/HTTP runs passed. The nine service starts used the same
installed owner and released their ports. QRY-002 took 123.95 s.
The final audit matched all 45 process exit codes to their terminal reports,
verified the owner and API on 47 starts and repeated both installation
hash checks. No capacity runs were repeated.
