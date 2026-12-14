# Application and scenario regression

Tested the `rust-core` branch on Linux x86-64. See the [live matrix](transport-matrix.md) for receiver selection and [service boundary](compatibility.md) for the single state owner. These are separate campaigns with overlapping cases. Do not sum their test counts.

## Host regression

Use the locked project environment with all groups. Install the two optional wheels after synchronization. Run `TAKLER_CORE_BACKEND=rust uv run --no-sync --all-groups python -B -m pytest -q --tb=short -rfEs`, then explicitly select `native/tests/python`. The main pytest configuration only discovers `tests/`. Set `TAKLER_LOAD_GO_CLIENT`, `TAKLER_QUERY_GO_CLIENT`, `TAKLER_REPLACE_GO_CLIENT` and `TAKLER_SHOW_GO_CLIENT` to the paired binary. Some tests use their own process environment or mock adapters.

| Configuration | Outcome |
| --- | --- |
| CPython 3.14.3, Rust requested, new Summary | 4,301 passed, 24 skipped on the final short-path run. The temporary Go peer was available for a subset of the tests. See the separate paired run below. |
| Separate native binding, callbacks, service, shell, query, recovery and shadow tests | 28 passed |
| CPython 3.12, default Python, no extensions | 3,938 passed, 30 skipped and five Unix socket errors with the long evidence path as pytest's base directory. All five passed under the normal path in two reruns covering 25 tests. |
| Adjacent Go peer available | 22 passed including skipped Go pairings in packaging, child identity, crash windows, examples and server control |
| Local takflow, Orvix and Go child | 4 passed with takflow `16a5acdddcb3` and real binaries via `ORVIX_BIN` and `TAKLER_CLIENT_BIN`. The scenario suite's older takflow pin lacks the imports of this integration module. |
| Unit coverage on 3.14.3 with Rust requested | 3,482 passed, one skipped. Client and protocol 88%, serialization 93%, schema 99%, replacement 93%, auth 91%, zombie 97%, audit 95%, TLS 100%, TUI 62%. All configured floors passed. |

A first run exposed a custom flow whose dependency callback was rejected. The opt-in scheduler now treats an overridden resolver as a synchronous host effect that owns its subtree. The regression test detects a second traversal. The long pytest base path also caused a logging-length assertion and Unix socket bind failures on 3.14. A concurrent run hit a crash-test process barrier timeout. Short-path focused tests passed. Unavailable G0 fixtures, optional dependencies, paired repositories and transport-specific cases account for skips. Ruff check and format check passed.

## Other repositories

- Go client `c8e2a25bfc8c`, `make check` with `TAKLER_REPO` pointed at this checkout. Protocol and wire fixtures matched, common coverage 77.5%, cmd 85.0%.
- Scenario suite `077e571c8e44`, `python3 -B run.py validate` found 41 cases. All 199 harness tests passed in its isolated environment. Use `run.py --runs-dir PRIVATE run ID --profile PROFILE` for each catalog row. Supply the paired CLI, query probe and real Orvix binary. Capacity uses separate workloads.
- The isolated suite environment used the project wheel built from `f17205e0854b`, service API 1, new Summary, and the suite's pinned takflow `1e108ecdf`. The local service sanitizes inherited variables. Its private console entry selected Rust before importing the service CLI and logged the version, selection and module path. An inherited variable on the runner alone would not prove selection. These scenarios predate the custom-resolver fix, which is covered by the host runs above.

All 37 non-capacity rows passed, five offline and 32 local Python/gRPC. This covers DEF, PAR, BAS, DPL, DEP, RES, EXE, CTL, TIM, QRY, SEC and RCV including the CLI, Textual, real local jobs, restart and checkpoint failure during manual halt.

Go/HTTP passed EXE-001, DPL-003, DEP-001, QRY-001, QRY-003, SEC-003 and RCV-001 on the first run. QRY-002 first failed its 120 s old-page expiry check. A diagnostic rerun observed 122.45 s by wall clock but 120.42 s monotonic before receiving `snapshot_expired`. The difference exceeds the wall-clock margin in the probe. The first run lacked this timing pair, so its cause remains unproven. The unmodified case passed on a further retry. Neither timeout nor assertion was changed. Retain the initial failure with both reruns.

Private runs contain credentials and job artifacts. Keep them outside version control.
