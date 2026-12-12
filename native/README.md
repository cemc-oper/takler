# Takler native components

The scheduler migration starts from Takler `16e11efc9b09c70f59d56f4f0bb162095216852f`. This revision is the Python behavior reference, including the optional [summary receiver](summary/README.md). Keep the reference checkout separate from development builds. When comparing implementations, record the imported package path and revision rather than assuming that a sibling checkout points at the expected version.

The development branch is `rust-core`. Keep scheduling state transitions free of I/O. The Python service remains the default while the new backend is verified. The optional summary receiver must still work in a client-only installation.

Run repository commands from the root of the Takler checkout. Build artifacts, virtual environments, credentials and private scenario evidence stay out of version control.

## Offline reference

Run `PYTHONPATH=../../repo/takler/src .venv/bin/python -B native/tools/reference/chain.py` from the development clone to compare against the pinned checkout. Use `--write` only when deliberately regenerating [the fixture](tests/fixtures/chain.json). Each case contains the exported definition and ordered inputs with their expected results. The runner records identities by order of first observation. Attempt zero denotes a syntactically valid stale identifier. Timestamp flags mean submitted, started and ended, respectively. No credential, job body or private snapshot is exported.

Run `cargo test --locked --manifest-path native/Cargo.toml -p takler-core` for offline tests. The replay binary embeds the fixture at build time. It matched all 80 steps across six traces and the rejected reference with no Python executable on PATH or Python runtime linked. The negative control changes the expected state of `/chain/left` at step 5. Its assertion checks the case, step, path, field and both values.

The first milestone covers built-in tasks and immediate in-memory submission only. Attempt numbers in this fixture are labels within one trace. They cannot be used to authenticate service commands.

## Generated differential checks

Build the trace driver with `cargo build --locked --manifest-path native/Cargo.toml -p takler-core --example trace`. Run `PYTHONPATH=../../repo/takler/src .venv/bin/python -B native/tools/reference/differential.py` in the development clone. Pass `--failure` with a private file outside the checkout to keep the last shrinking example.

The default deterministic Hypothesis run compares 150 small flat or nested flows. Inputs vary the task count, dependency edges, slot capacity and command interleavings. The first run matched 752 steps, including node and parent states, suspension, retry counts, identity presence and holder sets. No counterexample was found. Generated traces use local single-token limits and built-in tasks. Cross-flow resources, dates, late reports, replacement and execution hooks have separate hand-written tests. These samples do not exercise real processes or persistence.
## Service binding

Build with `uv build --offline --wheel native/crates/takler-py`, install the matching wheel and run `python -m pytest -qs native/tests/python`. The private `takler_core_native` module uses typed commands and byte strings. Keep external execution and authentication in the Python host. The optional client receiver has no dependency on this module.

The M1 Python replay with a two-node slice budget matched 80 steps. Across six engines, `Core.counts()` recorded 379 calls, 18,906 request bytes and 86,349 reply bytes. This includes six initial definitions, rejected commands, individual ticket exchanges and two diagnostic reads per step. Counters exclude their own reads, Python exception objects and allocator overhead. A step's tick label records order in these untimed workflows. Use explicit clock commands for calendar input.
## Opt-in live scheduler

Install the service wheel and start the existing server with `TAKLER_CORE_BACKEND=rust`. Omitting the variable or setting it to `python` selects the existing scheduler. An unknown selection, missing module or incompatible service API fails before attaching the change tracker. A running instance never switches engines on failure.

This is a staged backend. The live service and the standalone engine use the same Rust admission function. Rust selects ordered actions and asks for time, completion, trigger and capacity observations lazily. The service still uses the Python Bunch as the single mutable store, with Python expression bindings, clock, control methods, hooks and status propagation. It does not keep a second writable engine synchronized by replay. Replacing the host store and migrating the remaining command handlers are outstanding before retiring the Python scheduler. Custom dependency methods are synchronous Python callbacks. A custom resolver controls its own subtree.

On CPython 3.14.3 the default unit suite passed 3482 tests with one skip, including the client extension. The 97 targeted scheduler, fixed version, shell artifact and service gate tests also passed with Rust explicitly selected. The RUN guard now ignores the empty 3.14 lazy annotation cache and null annotator. The nonempty cache test and all 29 targeted RUN tests passed.
## Offline shadow

Run `TAKLER_CORE_BACKEND=python python -m native.tools.reference.shadow --capture PRIVATE.json` with a new path outside the checkout, then `python -m native.tools.reference.shadow --replay PRIVATE.json` in another process. Capture uses the actual Python command handlers and a one-leaf slice per yield. It records the flow clock, observed submissions, normalized identities and per-step expectations for six built-in workflows. The replayer only imports the binding and pure comparison code. The first recording matched all 80 steps with no incomplete cases. A negative control changed step 5 and was detected. Missing clock, slice and execution data are reported separately. This check does not qualify unrecorded live workloads or custom task effects.
## Verification

See the [transport matrix](tests/transport-matrix.md) and [application regression](tests/application-regression.md) for the exercised versions, service selections, test results and reruns.
The [capacity protocol](benches/acceptance.md) freezes the workloads, observation windows, resource limits and rollout criteria before timing the candidate.
The [timing report](benches/timing.md) separates 100k scheduling, loopback reads, fixed saves and actual Shell startup. The opt-in service scan regressed on this load. Keep Python as the default.
The [five capacity runs](benches/capacity.md) passed their scenario checks, including two hours of mixed load. The large-tree stalls and child CLI tails exceed the joint rollout limits.
The [local package matrix](tests/release.md) covers upgrades, default and opt-in restarts, independent extension removal and incompatible service code on CPython 3.11–3.14.
The [rollback rehearsal](tests/rollback.md) uses separate installations and sequential processes. It covers an untouched cutover, acknowledged changes, a crash with an unpersisted report and damage to one or both checkpoint candidates. These local results leave the live state migration and performance gates open.
