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
