# M6 tree parity and construction cost

Measured with the M6-08 sources on top of `03b77e155f7c`, rustc 1.99.1 on Linux x86-64 WSL. The [M5 waiter fixture](timing.md#reproduction) has SHA-256 `c52127e30aba06abf8af993c95a3f855d59ba873c4d2f90c020a8be6b340a7d3`. It contains 11,383,773 bytes and 100,102 nodes below the Bunch. The program verifies every path and handle against preorder traversal and checks the exported flow count and frozen node count.

| Phase | Trial 1 ms | Trial 2 ms | Trial 3 ms | Median ms | Median resident KiB after phase |
| --- | ---: | ---: | ---: | ---: | ---: |
| Read input before measurement | — | — | — | — | 13,184 |
| Decode v1 | 50.205 | 53.431 | 49.397 | 50.205 | 86,272 |
| Build layout, validate fields and initialize runtime | 39.886 | 35.863 | 32.759 | 35.863 | 140,940 |
| Index paths and stable handles | 10.017 | 10.995 | 10.624 | 10.624 | 150,412 |
| Parse and bind expressions | 17.922 | 17.582 | 17.531 | 17.582 | 159,756 |
| Resolve and inherit resources | 22.479 | 17.494 | 17.556 | 17.556 | 180,108 |
| Recreate owned flow definitions | 30.952 | 20.616 | 20.259 | 20.616 | — |
| First private runtime pin | 19.006 | 21.781 | 17.530 | 19.006 | 228,868 |

These are cold single-process diagnostics. The timer excludes RSS probes, file reads and the index audit. The final RSS includes allocator retention after dropping the exported tree. No JSON re-encoding, Python callbacks, network, persistent save or actual launch is included. Three observations do not establish a latency percentile.

The reference is Python `16e11efc9b09` on CPython 3.14.3. The structural driver matched 150 generated cases and 1,188 steps including local additions, updates, deletions, suspension, empty roots and Begin. The scheduling driver matched another 150 cases and 752 steps. The workspace passed 44 tests, including the original 80-step fixed replay and its negative control. Python field and error semantics outside the generated set still need the binding and live tests.

## Reproduce from the development checkout

Use the same private input as the paired M5 run. Both Python drivers use the [pinned Python reference](../README.md#scheduler-compatibility) selected by `REFERENCE_SRC`.

```sh
cargo build --manifest-path native/Cargo.toml --locked -p takler-core --example trace --example tree_trace
PYTHONPATH="$REFERENCE_SRC" .venv/bin/python -B native/tools/reference/tree.py
PYTHONPATH="$REFERENCE_SRC" .venv/bin/python -B native/tools/reference/differential.py
cargo build --manifest-path native/Cargo.toml --locked -p takler-core --release --example tree_cost
for trial in 1 2 3
do
    native/target/release/examples/tree_cost "$PRIVATE/waiters100k.json"
done
```
