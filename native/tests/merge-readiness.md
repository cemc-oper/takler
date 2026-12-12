# First integration checkpoint

The tested tip was `73b697fc43c19d094ea5ab342a732d117c981f32` on `rust-core`. The development clone and the original checkout share `16e11efc9b09c70f59d56f4f0bb162095216852f` as their main tip at this checkpoint. The M2-10 commit adds this report only.

`git merge-base --is-ancestor main HEAD` and `git diff --check main` passed. The 31 changed paths at the tested tip were confined to `native/`. They cover the Cargo workspace, Summary build settings, two Rust libraries, reference tools, fixtures, tests and notes. There was no modification to the installed Python package, default backend, wire protocol or checkpoint format.

| Check from the repository root | Observed |
| --- | --- |
| Cargo fmt, locked workspace tests, Clippy on all targets with warnings denied | 17 tests passed |
| Offline reference and generated traces | 80 and 752 matching steps |
| Locked all-groups pytest on `tests/unit` with strict markers | CPython 3.11 passed 3126, skipped 7. CPython 3.12 passed 3131, skipped 2 |
| Ruff check and format check | Passed for 498 files |
| `uv build --offline --wheel` | Installed in a clean 3.12 environment and imported scheduler and client in isolated mode |
| Optional receiver built before and after the workspace move | [Native and Python results](summary-baseline.md) matched |

The CI interpreter checks passed. Keep the wider interpreter qualification open. On CPython 3.14.3 the additional regression run exposed RUN fast-path failures. In isolation, `tests/unit/server/test_run_effect_fast_path.py` had the same five failures and twenty passes against both the pinned checkout and the branch. Reading `Node.__annotations__` on that interpreter materializes two class cache entries and invalidates the identity comparison. Recheck when integrating the scheduler boundary.

## Commits proposed for review

```text
9ad64fd :memo: Record the Rust migration baseline (M1-01)
0db8f50 :white_check_mark: Capture reproducible Python scheduling traces (M1-02)
5c1ad5c :memo: Record the original Summary wheel and receiver results (M1-03)
66ba415 :building_construction: Share the Cargo workspace and preserve Summary release settings (M1-04)
55aacad :white_check_mark: Verify optional Summary installation and removal (M1-05)
db5f06a :sparkles: Build ordered scheduler trees from validated definitions (M1-06)
6777e15 :sparkles: Admit ready tasks in order and account for shared limits (M1-07)
f52e567 :sparkles: Track execution attempts and child lifecycle transitions (M1-08)
8e0d0b2 :white_check_mark: Guard branch ordering and reject stale execution reports (M1-09)
8b16cd8 :white_check_mark: Replay every reference step and identify the first divergence (M1-10)
fe18eab :sparkles: Validate public summary nodes and flow generations in Rust (M2-01)
b1f33a5 :sparkles: Bind nested flows and inherit typed parameters (M2-02)
33ff9d9 :sparkles: Evaluate bound status and variable triggers in declaration order (M2-03)
c033124 :sparkles: Resolve shared resources across flows and reconcile requeues (M2-04)
9beef59 :sparkles: Apply ordered control commands with atomic force checks (M2-05)
1a82113 :sparkles: Latch calendar minutes and advance repeat dates across task rounds (M2-06)
8e9fb3d :sparkles: Load and atomically replace flows with external references (M2-07)
fde5ac3 :sparkles: Slice scheduling rounds and recheck launch tickets across hooks (M2-08)
73b697f :white_check_mark: Compare generated command traces with the Python scheduler (M2-09)
```

No merge was performed. Before integrating this range, verify the target branch has not moved, inspect the diff again, and retain the commits in the merge. Check ancestry on the resulting main tip. Later service changes require a separate review.
