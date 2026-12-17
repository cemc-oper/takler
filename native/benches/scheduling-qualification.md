# Scheduler qualification before the large-tree trials

The candidate uses the event-driven scheduler by default. Its Rust core and Python bindings are built from the same checkout. This check covers the release prerequisites on a local WSL 2 host. The [paired service replay](scheduler-service-replay.md) checks the large-tree service response budgets.

## Build under test

Use the revision that introduced this report. The implementation starts at `3100c6ad4fe6` with two Python changes in the same commit as the report. The [host adapter](../../src/takler/_native/tree.py) resolves the shared Shell budget and checks candidates before retrying. The [wait queue](../../src/takler/server/shell_queue.py) stays independent of the task implementation. The original direct import failed the existing architecture test. The test and layer rules are unchanged.

| Component | Tested value |
| --- | --- |
| Scheduler and scenario suite Python | CPython 3.14.3, grpcio 1.83.0, Pydantic 2.13.4 |
| Native core | takler-core-native 0.1.3, Service API 8, Rust 1.99.1 |
| Loaded native library SHA-256 in both test environments | `1e9e5d9c62d48d32151c2b909f3ea441765fb05faccce7e705139d412759d5f3` |
| Scenario suite and paired Go client | `30213671a973` and `c8e2a25bfc8c`, Go 1.27.4 |
| Test runner | pytest 9.0.3, Hypothesis 6.155.7 |
| Machine | Linux 6.6.87.2 under WSL 2, x86-64, 16 logical CPUs and 31 GiB shared host memory |
| Reproducibility | Seed `20261216` for the small regression run and the scenario inputs. The differential test also specifies its own deterministic settings. |

## Checks

The focused run includes 196 passing tests. It covers wakeups at slice boundaries, calendar and pause behavior, reentrant callbacks, query publication, lost notifications, stale attempts, submission budgets and five real-size bursts through a controlled process boundary. The [differential test](../../tests/unit/server/test_schedule_differential.py) ran 100 valid generated examples. It detected the deliberately missing cross-Flow edge and the independent deadline check detected a discarded signal.

| Check | Result |
| --- | --- |
| Ruff lint and format | Passed, 621 files formatted consistently |
| Rust formatting and Clippy with warnings as errors | Passed |
| Rust workspace tests | 93 passed, including 86 core tests and 10 focused calendar, dispatch and launch tests |
| Service unit coverage run | 3,860 passed, one HTTP-specific parameter skipped |
| Default Python test collection with paired binaries | 4,706 passed, 17 skipped, no unexpected failures |
| Native Python tests with Go and the optional Summary receiver | 320 passed, no skips |
| Go checks and installed protocol fixtures | Passed, 77.5% common and 85.0% cmd |
| Scenario tooling | 43 catalog entries valid, 353 tests passed, 73 documentation pages checked |
| Wheel matrix | All 24 variants passed on CPython 3.11.15, 3.12.3, 3.13.12 and 3.14.3 |

The 17 skips included 13 historical G0 runner or parameter cases, one HTTP-only assertion, one module requiring takflow and two tests requiring the Show client. The Go Show, Load and Replace modules passed all 16 checks when explicitly paired. The takflow module was exercised separately below. Deprecated Pydantic configuration and code-object monkeypatches still produce warnings.

Each row is a separate invocation with overlapping coverage. No pass total is derived by adding rows. The original binding-only invocation reported 314 passes and six optional skips. The paired run supplies the Go binary for both client probes and uses the Summary receiver for the same interpreter. An early manual Summary build used CPython 3.12 with a 3.14 process and crashed. The correctly targeted build passed all 14 focused tests. Use the [wheel builder](../../scripts/build_wheels.py) to select the interpreter and verify the manifest, including its ABI, before installing. In fresh processes, both matching pairs of Python services and native libraries (API 4 and API 8) loaded. Both mixed pairs raised `CoreBindingError`. The 3.14 wheel's shared library matched the loaded digest above. The tested wheels were built before committing the adapter correction, so their distribution labels include a dirty-tree suffix.

| Unit coverage gate | Measured | Minimum |
| --- | ---: | ---: |
| Client and protocol | 88.38% | 85% |
| Serialization | 89.37% | 85% |
| Schema | 99.43% | 85% |
| Flow replacement | 94.03% | 85% |
| Authentication | 91.24% | 85% |
| Zombie handling | 96.84% | 85% |
| Audit | 94.57% | 85% |
| TLS | 100.00% | 85% |
| TUI | 61.95% | 60% |

## Local process boundary

The [paired workflow tests](../../tests/integration/test_r3_13_real_local.py) passed all four cases with takflow `86f2e0f45fbb`, Orvix `c984e2fc72e0` in local mode and the Go client. These cover a live child across a restart, requeue before launch, a missing script and acceptance with a lost response. The scenario suite pins an older takflow import layout which cannot collect this particular module. Both EXE-002 and EXE-003 used the suite's locked takflow environment (`1e108ecdfa9e`) for separate Python/gRPC and Go/HTTP checks. EXE-002 held the Limit until a child confirmed an uncertain submission. EXE-003 verified the fan-out, join, result bytes and a controlled failure with exit code 7 that kept the join queued.

| Scenario | Python/gRPC | Go/HTTP |
| --- | --- | --- |
| EXE-002 | `exe-002-d_c02uag` passed | `exe-002-b208x8mn` passed |
| EXE-003 | `exe-003-leic0z0n` passed | `exe-003-z7i4szo2` passed |

The earlier Python run `exe-003-z0z9pe0b` failed its concurrency assertion. The observer measured two concurrent jobs but the conservative upper bound was three. The previous exit upper bound and the next start tick overlapped by 0.93 ms. This leaves the exact peak unresolved for that run. The unchanged repeat and Go run both bounded the peak at exactly two, with at least 250 ms of observed branch overlap in both workflows. All five runs released their ports and owned processes without forced shutdown. The CAP-006 small-tree check `cap-006-3prozmao` also passed with four independent receipts.

## Final paired run

After the measurements, the service checkout gained documentation, the
[two-job example](../../doc/examples/getting_started/event_wakeup.py) and
its [integration test](../../tests/integration/doc/test_first_workflow.py).
The runtime remained at `cdcfd8800db5`. The final Python run included
the paired Go tools, takflow, Orvix local and the CPython 3.14 Summary
receiver. It passed 4,719 tests with 14 skips and nine deprecation warnings.
Thirteen skips belonged to the dedicated G0 runner or its parameter set.
The other skip was the HTTP content-type assertion on the gRPC parameter.

The [upgrade drill](../../doc/source/operation/support-boundaries.rst)
covered primary and backup restoration in both directions between Service
API 8 and API 4. Each run used separate service processes and the same
callback address. A real local job retained its attempt and Limit after
the service lost the submit response. Its peer started once after resume.
Follow the [operator procedure](../../doc/source/operation/scheduling.rst)
to reconcile jobs and keep a recovered instance halted until it is safe to run.

## Reproduction

Build the [matching packages](../README.md#install-the-scheduler-or-just-the-client) first. Use a fresh private output directory and the exact same interpreter for the optional Summary package. Set `TAKLER_CLIENT_BIN`, `TAKLER_QUERY_GO_CLIENT`, `TAKLER_LOAD_GO_CLIENT`, `TAKLER_REPLACE_GO_CLIENT` and `TAKLER_SHOW_GO_CLIENT` to the paired Go executable for the additional checks.

```bash
uv sync --locked --all-groups
uv run --locked --all-groups ruff check .
uv run --locked --all-groups ruff format --check .
cargo fmt --manifest-path native/Cargo.toml --all -- --check
cargo clippy --manifest-path native/Cargo.toml --workspace --all-targets --locked -- -D warnings
cargo test --manifest-path native/Cargo.toml --workspace --locked
uv run --locked --all-groups python -B -m pytest -q tests/unit --strict-markers --cov=takler
uv run --locked --all-groups python -B -m pytest -q -rs
uv run --locked --all-groups python -B -m pytest -q -rs native/tests/python
```

Run [the installation matrix](../../scripts/check_install_matrix.sh) once per target interpreter with `TAKLER_INSTALL_PYTHON` pointing at that interpreter. Each build verifies client, server, HTTP, TUI, server with Summary, and client with Summary in six isolated environments. Keep runtime logs, execution credentials, job scripts and checkpoints private.
