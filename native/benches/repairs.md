# M12 performance follow-up

Keep Python as default. Apply the original [workloads and latency limits](candidate.md)
and [resource gates](acceptance.md). The [original decision](../tests/rollout-review.md)
and the [first joint results](joint.md) remain the historical baseline.
A fast diagnostic cannot replace a successful whole-service run.
Use fresh private directories outside the repository. Keep raw data,
user definitions, credentials, scripts and traces there.

## Isolation of costs

Replayed the first two original CAP-004 100k definitions (19,912 nodes
including the Bunch) using the [revised installed wheels](revised.sha256)
on the same CPython 3.14.3 host. Run [writer.py](writer.py) in a fresh
process per configuration. It calls the real command handlers and uses
local CPython monitoring events on selected functions. The scheduler
does not start jobs. Wakeups are on the absolute 10 ms grid. The
observed variant installs the original [capacity wrapper](observe.py)
on the scheduler class. Each row describes one diagnostic operation in
milliseconds. Nested times overlap.

| Operation | Wall with wrapper | Max lag | Snapshot calls | Snapshot total | Wall without wrapper |
| --- | ---: | ---: | ---: | ---: | ---: |
| Initial Load | 1,566.129 | 19.684 | 0 | 0 | 1,567.641 |
| Second Load | 17,617.642 | 17,607.716 | 0 | 0 | 17,533.461 |
| Begin all | 2,362.230 | 1,045.570 | 4 | 1,025.033 | 1,306.462 |
| Suspend marker | 487.770 | 477.849 | 2 | 478.362 | 5.485 |
| Resume marker | 509.045 | 499.108 | 2 | 501.150 | 3.709 |

The second Load spent 646.078 ms constructing the definition, 16,158.173 ms
binding Python expressions and 42.008 ms checking limit references.
Registry preparation took 218.293 ms including 14.375 ms of layout
encoding, activation 69.816 ms and version flush 460.780 ms. Begin
spent 7.299 ms in the two native commands including journal publication,
then 1,317.383 ms projecting rows in slices. Wrapping the scheduler's
unrelated lifecycle method invalidated the native effect check for all
three controls, causing before and after copies of the entire Bunch.
The two-flow plain run took no such copies.

The [CLI diagnostic](child_startup.py) starts a local service with five
submitted in-memory tasks. Each receives Init, Meter and Complete from
three fresh interpreters. It measures the same Typer entry point and
the first and only RPC using gRPC interception. All 15 commands and
the final save succeeded. Baseline times in milliseconds follow.

| Stage | Median | p95 and max |
| --- | ---: | ---: |
| Interpreter through script entry | 11.960 | 17.330 |
| Import gRPC | 43.547 | 50.073 |
| Interceptor and application imports | 256.721 | 269.026 |
| Command setup through first send | 10.641 | 16.003 |
| RPC | 6.397 | 9.034 |
| Response through CLI return | 0.193 | 0.484 |
| Process exit and wait | 59.704 | 70.614 |
| End to end | 388.954 | 406.075 |

Use the real traced console script and Shell jobs for acceptance. A
separate import trace identified an eager import of the whole server
while loading the client, including the scheduler, expression parser,
query schemas and checkpoint code.

```bash
export TAKLER_CORE_BACKEND=rust NO_PROXY=localhost,127.0.0.1
"$PY" -B native/benches/writer.py "$CAP_004_DIR" --flows 2 --observed
"$PY" -B native/benches/writer.py "$CAP_004_DIR" --flows 2
"$PY" -B native/benches/child_startup.py
```

## Control effects

Repeated the observed two-flow diagnostic after narrowing the native
effect check to exclude only the asynchronous scheduler entry point.
The full RUN proof remains unchanged. Overrides of scheduler target
lookup and per-task methods still cause the snapshot fallback.

| Command | Wall ms | Max lag ms | Whole-tree effect copies |
| --- | ---: | ---: | ---: |
| Begin all | 1,288.711 | 13.710 | 0 |
| Suspend marker | 5.599 | 1.975 | 0 |
| Resume marker | 4.243 | 1.468 | 0 |

The second Load still blocked for 17,496.409 ms. The control change
does not address expression import or version assembly. The [native
regressions](../tests/python/test_background_load.py) and scheduler
batch, RUN effect and Begin tests passed 108 cases.
