# Takler native components

**A single Rust scheduler runs in the Python process.**
Install the [server extra](#install-the-scheduler-or-just-the-client) before
creating a server. [Preloaded Flows](tests/service.md#original-python-example)
and an [initially empty service](tests/service.md#initially-empty-service)
share one `TaklerServer` API. Install the native extra for accelerated initial summaries.
A pure client can read the same summaries without Rust.

The [migration archive](tests/migration-archive.md) records the merge,
the removal of the Python scheduler and the verified builds. Develop from
the main repository. Use `16e11efc9b09c70f59d56f4f0bb162095216852f` for
the original Python behavior in an isolated checkout. Record the imported
package path and revision when comparing builds.

The [Cargo workspace](Cargo.toml) contains `takler-core`, `takler-protocol`,
`takler-query`, `takler-runtime` and `takler-py`. The last crate binds the service and
[summary receiver](tests/receiver-contract.md) to Python.
Keep scheduling state transitions free of I/O.

The experimental [runtime](crates/takler-runtime/src/rotation.rs) drives
one bounded slice at a time. Each flow keeps one cursor and one follow-up
bit. Workers can receive staged attempts after the writer commits the
slice. Run `cargo test --manifest-path native/Cargo.toml --locked -p takler-runtime`
to check rotation, capacity and replacement in isolation.

Run repository commands from the root of the Takler checkout. Build artifacts, virtual environments, credentials and private scenario evidence stay out of version control.

## Build a local wheel set

Run `python scripts/build_wheels.py ../wheels` in a clean Git checkout
with uv, a Rust 2024 toolchain and the target Python interpreter available.
Use a fresh destination for each interpreter. The default builds the
main wheel and one Core wheel. Pass `--client-only` to build just the
Python wheel without compiling Rust. Use `--verify --legacy` when
checking archived S4 or S5 sets. Keep those sets in separate directories.
The command checks `uv.lock`, builds the wheels and installs them with locked
runtime constraints in a temporary environment. It checks imports in isolated
Python and records the installed versions, paths relative to that environment,
API versions, build target and lock digests in `manifest.json`. Run
`python scripts/build_wheels.py ../wheels --verify` with the same package
selection to recheck hashes and the local target before installation.
See the [installation matrix](tests/installation-matrix.md) for tested platforms,
upgrade checks and missing wheels.
Discard an incomplete directory if any step fails.

## Install the scheduler or just the client

Use `uv sync --locked --all-groups` for development. The server extra pins
the binding version, and uv builds it from `native/crates/takler-py`. Run
`uv sync --locked --all-groups --reinstall-package takler-core-native`
to force a rebuild after a toolchain change. A smaller service environment
can use `uv sync --locked --no-default-groups --extra server`.

For a wheel installation select the Python wheel from the same build and
provide the directory containing its matching binding, for example

```bash
wheel=$(find ../wheels -name 'takler-*.whl' -print -quit)
python -m pip install --find-links ../wheels "${wheel}[server]"
```

Use `python -m pip install "$wheel"` for a pure Python client. Install `"${wheel}[native]"`
with the matching wheel directory to enable the receiver. Both native
and server extras select `takler-core-native==0.1.6`. Its service API 10
and summary API 1 are checked independently. Use a fresh environment
for the base client if you need to exclude the scheduling binding.
Keep the live service environment and the old installation intact.

For the pinned Linux release, use the
[offline installation example](../doc/examples/installation/install_offline.sh)
from a trusted checkout. The [operations guide](../doc/source/operation/packages.rst)
covers the matching installation profiles and independent read checks.
When switching between two service API 10 releases, verify both manifests
with the S6 [handoff checker](../doc/source/operation/reconciliation.rst).

## Scheduler compatibility

Leave `TAKLER_CORE_BACKEND` unset. The old value `rust` is accepted
for existing commands. The value `python` and unrecognized values fail
before service construction. For a historical comparison, rebuild the
[archived merge](tests/dual-core.md) or check out the original Python
revision in a separate directory. Set `REFERENCE_SRC` to the absolute
path of the original checkout's `src/` directory in the commands below.
Give each run a private job directory and its own checkpoint pair.
See [the migration inventory](tests/single-core.md).

## Offline reference

Run `PYTHONPATH="$REFERENCE_SRC" .venv/bin/python -B native/tools/reference/chain.py` from the current checkout to compare against the pinned checkout. Use `--write` only when deliberately regenerating [the fixture](tests/fixtures/chain.json). Each case contains the exported definition and ordered inputs with their expected results. The runner records identities by order of first observation. Attempt zero denotes a syntactically valid stale identifier. Timestamp flags mean submitted, started and ended, respectively. No credential, job body or private snapshot is exported.

Run `cargo test --locked --manifest-path native/Cargo.toml -p takler-core` for offline tests. The replay binary embeds the fixture at build time. It matched all 80 steps across six traces and the rejected reference with no Python executable on PATH or Python runtime linked. The negative control changes the expected state of `/chain/left` at step 5. Its assertion checks the case, step, path, field and both values.

The first milestone covers built-in tasks and immediate in-memory submission only. Attempt numbers in this fixture are labels within one trace. They cannot be used to authenticate service commands.

## Generated differential checks

Build the trace driver with `cargo build --locked --manifest-path native/Cargo.toml -p takler-core --example trace`. Run `PYTHONPATH="$REFERENCE_SRC" .venv/bin/python -B native/tools/reference/differential.py` in the current checkout. Pass `--failure` with a private file outside the checkout to keep the last shrinking example.

The default deterministic Hypothesis run compares 150 small flat or nested flows. Inputs vary the task count, dependency edges, slot capacity and command interleavings. The first run matched 752 steps, including node and parent states, suspension, retry counts, identity presence and holder sets. No counterexample was found. Generated traces use local single-token limits and built-in tasks. Cross-flow resources, dates, late reports, replacement and execution hooks have separate hand-written tests. These samples do not exercise real processes or persistence.

## Service binding

Build with `uv build --offline --wheel native/crates/takler-py`, install the matching wheel and run `python -m pytest -qs native/tests/python`. The private `takler_core_native` module uses typed commands and byte strings. Keep external execution and authentication in the Python host. Its summary attribute is used only for compatible client reads.

The M1 Python replay with a two-node slice budget matched 80 steps. Across six engines, `Core.counts()` recorded 379 calls, 18,906 request bytes and 86,349 reply bytes. This includes six initial definitions, rejected commands, individual ticket exchanges and two diagnostic reads per step. Counters exclude their own reads, Python exception objects and allocator overhead. A step's tick label records order in these untimed workflows. Use explicit clock commands for calendar input.

## Live scheduler

Install the matching service wheel alongside the Python package.
[Define the Flow in the same Python program](tests/service.md#original-python-example)
with `server.bunch.add_flow(flow)`, or start the same server empty and
load a Flow through a client. Both paths use the existing Python API.

An unknown selection, missing module or incompatible service
API fails before attaching the change tracker. A running instance never
switches engines on failure.

Run `bash scripts/check_install_matrix.sh` to check a pure client, a
server, HTTP dependencies, the TUI and native client in separate
environments. Each server checks the LiveCore owner, reads a real
snapshot and saves a checkpoint. Client-only environments must reject
server construction. The binding tests also reject an incompatible API.

Service API 10 binds one `LiveCore` to the server's Bunch. Starting empty and starting with a Python Flow use the same registration path. The Python objects retain their identities, while runtime fields, resource holders, calendar, service gates and task identities live in Rust. The host retains the extension objects, transports, permissions and job launchers. An explicit Python dependency override can control its own subtree. No synchronized mirror is replayed.

A malformed local builder is rejected on registration. If a previous checkpoint validation failure has *already* halted the service, duplicate or unresolved active definitions can be inspected in quarantine. The engine remains halted with no scheduled flows until a full registration succeeds. This diagnostic path does not accept a corrupted recovery file.

[Scheduling qualification](benches/scheduling-qualification.md) covers the
version checks, isolated comparisons and submission limits. The
[upgrade guide](../doc/source/operation/scheduling.rst) describes the matching
0.1.6 wheel, event-driven scheduling and paused recovery.

The [binding measurements](benches/binding.md) cover batched registration and native traversal. Reports from M1 through M5 describe the earlier implementation.

## Offline shadow

Run `PYTHONPATH="$REFERENCE_SRC" python -m native.tools.reference.shadow --capture PRIVATE.json` with a new path outside the checkout, then `python -m native.tools.reference.shadow --replay PRIVATE.json` in another process. Capture uses the actual Python command handlers and a one-leaf slice per yield. It records the flow clock, observed submissions, normalized identities and per-step expectations for six built-in workflows. The replayer only imports the binding and pure comparison code. The first recording matched all 80 steps with no incomplete cases. A negative control changed step 5 and was detected. Missing clock, slice and execution data are reported separately. This check does not qualify unrecorded live workloads or custom task effects.

## Verification

Start with the [installed single-core checks](tests/single-core.md#installed-single-core-regression)
and [local workflows](tests/workflows.md). The [current performance decisions](benches/product.md)
include bytecode preparation for concurrent Python clients.
For historical comparison see the [default switch](tests/default-core.md),
[preview decision and restrictions](tests/preview-review.md),
[verified CLI repair](tests/performance-revalidation.md#cli-startup-repair)
and [performance evidence by build](benches/performance-evidence.md).
These results cover the specified wheels on the local Linux x86-64 host.

The [first rollout review](tests/rollout-review.md) and the following
reports document earlier builds and the comparison methods.

- [Regression and coverage](tests/revalidation.md) include both Python entry
  points, both backend selections, the offline checks and first failures.
- [Downstream and transport](tests/downstream.md) covers local jobs,
  HTTP and gRPC with three client configurations. [Fixed reads and recovery](tests/versions.md)
  explains version lifetimes and checkpoint v3.
- [Scheduling and service costs](benches/service-costs.md) separate tree
  construction, binding, scans, publication, queries and job startup.
- [Capacity and retention](benches/service-capacity.md) and the
  [joint latency review](benches/joint.md) compare all observations and
  checkpoint overlap against the [frozen criteria](benches/acceptance.md).
- [Installation](tests/installations.md) and [rollback](tests/rollback-revalidation.md)
  cover both extensions, restarts, acknowledged work, failed saves, crashes
  and damage on CPython 3.11 through 3.14.
