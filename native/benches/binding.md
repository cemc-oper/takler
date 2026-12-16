# Python object binding and scheduling boundary

These measurements and the commands below refer to the historical
dual-core [checkout](../tests/dual-core.md). For a current single-core
run, omit the backend argument and use the installed server package.

The [driver](binding.py) uses the same waiters as the [M5 comparison](timing.md). The first waiter is released by one meter change after the producer starts. The Python reference uses its ordinary synchronous resolver and CPython 3.14.3 from the development environment. The candidate uses the M9-07 service wheel and a budget of 256 children per visit. Both paths must invoke exactly the expected callbacks in order, keep resource counts consistent and leave no pending action.

## One-process local construction

With 100,000 waiters the local Python example created a Flow with an active source and 100 groups. It called `add_trigger` with the usual lazy default. Its 100,102 original nodes remained accessible. Construction took 5.729 s and one native registration took 3.128 s. Begin took 5.62 ms. The first scan, including deferred expression parsing and the producer submission, took 31.27 ms. Peak process RSS was 861,824 KiB. The next two scans took 6.26 and 6.29 ms. These are individual development observations with other work running on the host. No real jobs were launched.

| Work | Native calls | Input bytes | Output bytes | Python objects and actions |
| --- | ---: | ---: | ---: | --- |
| Local registration | 1 | 21,862,030 | 0 | 1 core and 300,207 registration entries for original objects |
| No releases | 785 | 0 | 5,095 | 1 cursor, 392 visit results, 392 empty change lists and zero callbacks |
| One release | 818 | 252 | 5,279 | 1 cursor, 393 visits, 403 change lists, 7 reads, 7 writes, 2 availability checks, preparation, authorization, settlement, 2 cleanup checks and 1 callback |

The probe wraps every host call during the measured scans. Each visit returns the consumed count, action and optional path. The producer and tasks that remain blocked are never read individually through the binding in the idle scan. Registration bytes are the exact private buffer size. The scalar counters count UTF-8 payloads, eight bytes for each fixed-size result and changed paths. They exclude method names, indices, flags, tuple headers, counters, allocator costs and exceptions. Object counts describe protocol results and registry entries, not allocator events. The registry excludes generated parameters sharing their owner's reference. No private buffer, actual credential or execution path is written by the driver.

## Child budget sensitivity

Four additional fresh processes built the local 100,102-node example. Raising the child budget reduces boundary calls. These serial timings do not measure event-loop lag. The service must also yield on elapsed time and at external effects.

| Child slots | Visits per idle scan | Calls | First scan ms | Idle ms | Single release ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 16 | 6,257 | 12,515 | 47.09 | 19.95 | 14.83 |
| 64 | 1,565 | 3,131 | 38.64 | 10.96 | 8.43 |
| 256 | 392 | 785 | 35.47 | 7.37 | 7.78 |
| 1,024 | 98 | 197 | 32.58 | 6.31 | 6.94 |

## Public definition import

Both installations also decoded the same strict DefinitionDocument through `build_definition` before timing registration. Public import still eagerly constructs the Python AST at this point in the migration. The local construction above exercises a different binding path. Times are milliseconds from one fresh process per row. This microbenchmark excludes scheduled event-loop yields, service version publication, clients and persistence.

| Nodes | Path | Build and validate | Registration | Begin | Idle | One release | Peak KiB |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,003 | Python | 1,766.9 | — | 8.91 | 7.14 | 8.12 | 71,036 |
| 1,003 | Rust | 1,710.1 | 22.42 | 0.48 | 0.045 | 0.219 | 74,800 |
| 100,102 | Python | 224,076.0 | — | 1,047.76 | 879.40 | 966.79 | 1,180,664 |
| 100,102 | Rust | 233,912.2 | 2,415.14 | 6.41 | 6.75 | 6.72 | 1,279,388 |

The strict candidate imported 21,473,018 private bytes in one call and retained 300,207 registration entries. Its two measured scans had the same boundary counts as the local case. Warm scans are substantially shorter in this sample. The import path still spends over three minutes in the Python builder and uses more peak memory. A fast scan alone does not establish readiness to switch.

## Failure checks

The [boundary tests](../tests/python/test_binding_cost.py) reject a foreign cursor and a zero budget. A throwing run override is followed by a successful clean retry. The [hook tests](../tests/python/test_live_hooks.py) also cover rollback after an unexpected coroutine, nested contention, exceptions before settlement and resumption. A [paired driver](../tests/python/test_bound_traces.py) checks return values, status, attempts, events, meters and holders at every step of 120 deterministic generated sequences. See [Python compatibility](../tests/compatibility.md#m9-registered-objects) for structural edits and reference lifetime.

## Reproduction

Use a private directory and install the matching wheel first. Set `REFERENCE_SRC` as described in [scheduler compatibility](../README.md#scheduler-compatibility). The 100,000-waiter input has SHA-256 `c52127e30aba06abf8af993c95a3f855d59ba873c4d2f90c020a8be6b340a7d3`.

```sh
umask 077
for n in 1 100
do
    .venv/bin/python -B -c 'from native.benches.schedule import fixture; import sys; sys.stdout.write(fixture(int(sys.argv[1])*1000))' "$n" > "$PRIVATE/waiters${n}k.json"
    PYTHONPATH="$REFERENCE_SRC" .venv/bin/python -B native/benches/binding.py "$PRIVATE/waiters${n}k.json" python
    PYTHONPATH=src .venv/bin/python -B native/benches/binding.py "$PRIVATE/waiters${n}k.json" rust
done
for budget in 16 64 256 1024
do
    .venv/bin/python -B native/benches/binding.py "$PRIVATE/waiters100k.json" rust --local --budget "$budget"
done
.venv/bin/python -B -m pytest -q native/tests/python/test_binding_cost.py native/tests/python/test_bound_traces.py
```
