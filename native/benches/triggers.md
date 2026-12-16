# Trigger parity and binding costs

The generated corpus ran on CPython 3.14.3 at the frozen reference `16e11efc9b09` and the M7-07 Rust sources with rustc 1.99.1 on WSL Linux x86-64. All 1,000 deterministic Hypothesis examples matched, including AST structure, error stage and available parser locations. The totals were 459 syntax errors, 123 missing references, 304 evaluation errors and 114 booleans. A mismatch causes shrinking and stores the final paired observation in the private output file. There was no residual counterexample. The fixed corpus adds 85 cases and the check-order table exercises 256 flag combinations.

## Cold process measurements

Each trial used the [same 100,102-node M5 tree](tree.md) with 100,000 distinct meter thresholds and no released waiters. Times are milliseconds for all 100,000 predicates. The diagnostic calls the Rust APIs directly. Every pass asserts zero true results. A replacement installs a new flow generation at the same path, then verifies all targets against its new handle.

| Operation | Trial 1 | Trial 2 | Trial 3 |
| --- | ---: | ---: | ---: |
| Parse to owned syntax | 24.803 | 23.621 | 23.079 |
| Bind parsed syntax, verify target handles and drop temporary terms | 20.097 | 15.066 | 15.970 |
| First evaluation including owner path lookup | 15.302 | 11.959 | 13.417 |
| Median of nine further passes | 12.898 | 11.195 | 11.139 |
| Replace entire flow including parse, rebind, validate, Begin and publish | 117.763 | 108.299 | 113.897 |
| First evaluation after replacement | 14.361 | 17.732 | 12.308 |
| Loaded process RSS in KiB | 197,928 | 198,064 | 198,200 |
| RSS with additional parsed trees in KiB | 229,928 | 230,192 | 230,200 |
| Process high water mark in KiB | 356,404 | 356,644 | 356,652 |

Preflight and the production replacement are independent measurements. The initial engine, paths and handles already exist before timing preflight. Each run includes 100,000 timed parses, 100,000 timed binding checks, one whole-flow replacement and 1,100,000 timed predicate evaluations. Replacing also checks the definition and resources. It excludes exporting the input flow. The separate post-run binding audit is untimed. Python callbacks, language crossings, external submissions, RPC and checkpoint writes are zero. These figures cannot establish a live server latency or a release decision.

## Reproduce

Use an existing private evidence directory for `PRIVATE`. Set `REFERENCE_SRC` as described in [scheduler compatibility](../README.md#scheduler-compatibility).

```sh
cargo test --locked --manifest-path native/Cargo.toml -p takler-core
cargo build --locked --manifest-path native/Cargo.toml -p takler-core --example trigger_trace
export PYTHONPATH="$REFERENCE_SRC"
.venv/bin/python -B native/tools/reference/triggers.py
.venv/bin/python -B native/tools/reference/guards.py
.venv/bin/python -B native/tools/reference/trigger_diff.py --mismatch "$PRIVATE/trigger-mismatch.json"
cargo build --locked --manifest-path native/Cargo.toml -p takler-core --release --example trigger_cost
for trial in 1 2 3
do
    native/target/release/examples/trigger_cost "$PRIVATE/waiters100k.json"
done
```
