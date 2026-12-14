# M12 candidate and acceptance protocol

Frozen on 2026-12-12 before running M12 workloads. This review covers a single
Python host with one Rust state owner per Bunch. Both initial trees use the
same Python server. Keep Python as the default throughout the review.

The first application run exposed compatibility issues. Use the
[revised release pair](../tests/revalidation.md#revised-pair) for the repeated
application, transport, performance, installation and rollback checks.
The workload definitions and decision limits below still apply.

## Release pair

| Input | Revision or digest |
| --- | --- |
| Old scheduler and old Summary | `16e11efc9b09c70f59d56f4f0bb162095216852f` |
| Candidate scheduler, Core and Summary | `46eb4f90c89fed9ff0d7094373fd6feb28408b60` |
| Bidirectional rehearsal driver | `f6d15698e75da70e49384b2578f757105d5541f1` |
| Go client | `c8e2a25bfc8c2f21c4315092273328ef51bb242e` |
| Scenario suite | `077e571c8e44d9d2dff8b3af0e7cf9005c7c87f5` |
| Suite takflow / direct integration takflow | `1e108ecdfa9e7d2627a43f574585318b8f71cf46` / `16a5acdddcb304edfa5404c6ca948c90931703ec` |
| Local Orvix binary, embedded revision `59855f64e3c2` | `6ef317e5d704de9f6f5ceb30cc1595da2f764ccf3b670a09918668ba9a765028` |
| Go CLI / query probe | `d142b59b1b999eea34c35171c706047466823cf7a7c97454bb43fe0aac970ed1` / `513feb480a79c09a7e14e427681bb09d573cb2883aeae94c7ef95e8dbad84634` |
| Scheduler `uv.lock` / `native/Cargo.lock` | `c498fb3b397120cd48354da8d03db3b143abcff97f2726ca38c57fde2f92477c` / `8e0cfe1d27952f06a3aaac63ef5c442abad4545cde6f3de8064a601e48fb5526` |
| Suite `uv.lock` / `catalog.toml` | `3ff5dc3f1ffbc6f8864fb7602896df42555cba9beed1d692bc9539542373f67d` / `1151b3e6ac4031f5c5188c5fb4474ff792e29601acd091bf9dca4d3b7074902d` |
| Release runtime export | `eac7ef334366cb733fe7d3e972e17260030dc97a7e9ef6c2ef864fb54accef5e` |
| 100,000 waiting tasks, compact definition JSON | `c52127e30aba06abf8af993c95a3f855d59ba873c4d2f90c020a8be6b340a7d3` |

[Build](../tools/release/build.sh) from the clean candidate revision.
[All 14 SHA-256 values](candidate.sha256) are relative to the private build
directory. Check these artifacts before use. A rebuild requires its own
manifest. The driver commit only changed tools and a report. Any scheduler
or wheel change invalidates affected evidence.

The old and new installations imported `lib/pythonX.Y/site-packages/takler/__init__.py`
under `X.Y/env` and `X.Y/rehearsal.*/candidate` respectively. Verified with
`python -IB` on CPython 3.11.15, 3.12.3, 3.13.12 and 3.14.3. The old package is
`0.1.1.dev196+g16e11efc9`, the new one `0.1.1.dev288+g46eb4f90c`.
Development tests use `src/takler/__init__.py` and the two candidate wheels
in `.venv/lib/python3.14/site-packages`. Run without resyncing this environment.

## Scenario environment

Use a fresh private CPython 3.14.3 environment outside both checkouts with
`umask 077`. From the suite root, set `UV_PROJECT_ENVIRONMENT` to its absolute
path, run `uv sync --locked --python 3.14 --group workflow --group test --no-install-package takler`
and install the candidate application and both 3.14 wheels with
`uv pip install --python "$UV_PROJECT_ENVIRONMENT/bin/python" --no-deps`.
Run that Python directly with `-B run.py --runs-dir PRIVATE run ID --profile PROFILE`.
Use separate directories for every attempt. Supply absolute paths through
`SCENARIO_ORVIX_BIN`, `SCENARIO_GO_CLIENT` and `SCENARIO_GO_PROBE`.

The harness scrubs inherited service variables. Only in this disposable
environment replace the `bin/takler-server` entry with a shell wrapper that
executes the absolute environment Python with `-IB`, the absolute path to
[candidate.py](candidate.py), optional `--sample` for capacity and `"$@"`.
The M13 launcher requires an unset backend and checks the service's actual
selection at construction. Use the launcher from the corresponding revision
to reproduce older opt-in runs. The M12 preflight found the installed application and the
`takler_core_native/takler_core_native.cpython-314-x86_64-linux-gnu.so` and
`takler_summary_kernel/takler_summary_kernel.cpython-314-x86_64-linux-gnu.so`
libraries under `m12-suite/lib/python3.14/site-packages`. Require service
API 3 and `owner rust takler_core_native.LiveCore` for accepted starts.
Keep private paths, credentials, logs, checkpoints and job output out of Git.

## Workloads and decision

Linux x86-64 WSL2 `6.6.87.2-microsoft-standard-WSL2`, i9-11900K, 16 logical
CPUs, 32,727,216 KiB RAM, 8 GiB swap. Rust and Cargo 1.99.1, uv 0.11.2,
Go 1.27.4. This local review does not qualify other platforms, distributed
submitters, multi-host networking, longer soaks or a particular production
installation.

Use the unchanged [five loads, hashes, sampling and limits](acceptance.md)
with the new owner. Run sequentially without competing tests. Include all
attempts. Record absolute monotonic 10 ms wakeup targets and 1 s root and
resource samples. CAP-003 includes 600 s warmup within at least 7,200 s and
a further 135 s of settling. Verify the first and last steady 600 s, released
readers, old versions and final ownership. Include full-run loading peaks.

For an additional checkpoint overlap probe, replace `poll_cycles = 10` in
`assets/monitoring-100k.toml` with four lines in this order. Its SHA-256 is
`bd42d4c687b0b53f01d1e27815070cd3e729ebaf07eddf80ec271496d32ae262`.

```toml
poll_cycles = 0
checkpoint_cold_open = true
headless_mode = "process"
checkpoint_sync_waves = 3
```

Report the harness's stricter containment checks separately from possible
overlap in the [review](review.py). Apply the same R3-14 cutoffs to both
the whole run and the overlap population. Use complete attempts including
retries, failures and backoff. Keep the 100k summary p95 at most 5 s,
ordinary detail, unchanged and sparse sync within 200, 100 and 200 ms
respectively. Loop lag p99 must stay within 50 ms and max within 250 ms.
Child CLI p95, p99 and max must stay within 200, 500 and 1,000 ms. RPCs
alone cannot qualify the CLI. Report full streaming and assembly separately.
A missing population, integrity failure, unresolved rollback hazard or
breach blocks rollout even when the scenario runner exits successfully.
