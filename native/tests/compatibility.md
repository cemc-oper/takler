# Python compatibility checks

## Live migration contract

[The pinned public fixture](fixtures/python-api.json) records the exports of `takler.core` and 159 callable signatures on Python `16e11efc9b09`. Each entry stores coroutine status and ordered parameters with their kind and default when present. Annotations are omitted to avoid interpreter-specific formatting. [The executable example](../tools/reference/public_api.py) exercises both ways to construct a Flow, a custom Task, ShellScriptTask with a Path parameter, stored references to state and attributes, direct writes, return values, exact exception classes and visitor order. The [registered codec fixture](python/test_node_api.py) additionally checks a typed extension. Run `PYTHONPATH="$REFERENCE_SRC" .venv/bin/python -B native/tools/reference/public_api.py --original` to verify the reference. Only regenerate with `--original --write` on the pinned Python checkout. Omit `--original` on the current build to include the [Python service methods](fixtures/python-service-api.json).

## M9 registered objects

The [public contract](python/test_public_api.py) and [same example on the live registry](python/test_writes.py) use the same Python calls and fixture. The registry retains the original objects in definition order, including typed extensions. Their attached scalar slots delegate reads and writes to one engine. A first registration imports existing runtime data. A staged structural edit retains execution records by object identity, resolves dependencies again and recomputes immutable holder identities. Consecutive local appends are collected until the next operation that needs a complete layout.

| Surface | Evidence |
| --- | --- |
| Builder and strict input | [Order, import, export and deferred local expressions](python/test_builder.py), [publication and rejection](python/test_registry.py) |
| Identity and scalar access | [State, owner, traversal, attributes and occupancy](python/test_references.py), [120 paired command sequences](python/test_bound_traces.py) |
| Invalidation | [Replace, restore, close, reparenting and garbage collection](python/test_lifetime.py) |
| Execution | [Registered class, custom subtree, decorator, nested capacity race, rejection and hook failure](python/test_live_hooks.py) |
| Boundary | [Counts, malformed private input, stale cursor and failed override](python/test_binding_cost.py), [measurement protocol and results](../benches/binding.md) |

Hooks execute synchronously, outside native borrows. Before a hook the service allocates a provisional attempt. On return it must pass authorization again. A nested run has a distinct ticket and uses the same capacity accounting. A rejected unused attempt restores the prior metadata and generated parameters. Inline jobs settle before reporting Init and Complete. Detached objects hold their own final values, and any old registration token fails resolution.

Supported writes include normal builder methods and the scalar fields exercised above. Editing `__dict__` or mutating backing lists without notifying the builder bypasses the public contract. In particular, the set returned by `Limit.node_paths` is a snapshot of the reservations. Change occupancy through task transitions. Python continues to own the deployment config, user extension payloads and external effects. The M9 tests instantiate the private registry directly. Service selection and versioned query integration are verified separately.

## Historical M3 binding checks

Run `python -m pytest -q native/tests/python` in an environment containing the service wheel and Python package. These are host-interface tests. They do not select a service backend.

| Surface | Contract and evidence |
| --- | --- |
| Construction and inspection | `test_node_api.py` uses the public imports, checks parameter names and the init default, identity, parent, missing path, exception and traversal order. The static Rust tree starts at each flow. The Python root still represents the bunch. |
| Mutable references | A direct write to `child.state.suspended` is visible immediately on the Python object. An already exported engine requires an explicit suspend command. Its prior read remains detached. Replacing a node detaches the old Python reference and replacing the flow changes the Rust generation. |
| Definition codecs | A registered marker round-trips through the Python registry. A raw extension document is rejected by the built-in Rust parser. Only the trusted Python host can map the scheduling fields and retain the extension payload and hooks. |
| Errors | Unknown public lookups can return `None`. Deleting a missing child raises `NodeNotFoundError`. Private binding lookup failures raise `LookupError`. Stale attempts and conflicting job IDs have distinct exceptions. |
| Unsupported cases | Arbitrary structural edits to a live exported tree and direct writes without host mediation cannot be synchronized by the private binding. Keep these instances on the Python service. Do not deserialize arbitrary task classes in Rust. The existing `async_task` decorator still rejects registration. |
## Synchronous and delayed execution

The M3 simulated executor uses a registered Python class and its codec. Only a known registered task is projected as a scheduling leaf in the fixture. Its Python object owns the hook methods and the external identity. Rust tickets are local to one engine. They carry path, generation, attempt and try number.

- The before hook observes an allocated Python identity. A halt or loss of capacity prevents the body, restores that identity and releases the pending ticket. A rejected body aborts and skips the after hook.
- Inline init and completion can call back into the engine and release a dependent in the same round. No Rust borrow spans the hook.
- Requeueing a task invalidates its ticket. Requeue the whole flow before replacing it, since an ancestor can still be submitted after a leaf-only requeue. Both paths reject old start and failure callbacks.
- A definite skip aborts even during a halt. An external timeout keeps the submitted identity and limit, blocks another launch and accepts subsequent child proof. A late external failure after init or completion is ignored.

The twelve binding checks passed on CPython 3.14.3. They use no real shell processes. Local job exits and authentication remain responsibilities of the service executor.
## Historical M4 service integration

`TAKLER_CORE_BACKEND=rust` selects native live admission, child and deferred-launch guards, versioned public projections, page assembly, change selection and v3 execution identity and reservation checks. Host adapters still evaluate Python predicates and apply the selected effects to the single live Bunch. Detail sessions and checkpoint files use the existing codecs. A custom resolver runs synchronously in Python and controls its own subtree. The selected service never replays a failed write on the other backend.

The isolated service ran the successful shell job once before and once after requeue and a separate failing job once. A gRPC completion with the prior identity was rejected. Both HTTP and gRPC delivered four one-row native pages when the test reduced the target page size. Full and live details, cancellation, expiry and pinned reads passed.

The linked v3 tests covered failed publication and halt, a mismatched credential with backup recovery, and refusal after damaging both candidates. A failed publish can leave the former primary and backup hard-linked. To inject damage to just one candidate, replace its directory entry atomically.

The Python-to-Rust and Rust-to-Python tests each restored a queued task, a repeat on its second date, submitted, active and uncertain work, a shared limit in another flow, manual and recovery halt causes, and credentials. The first resumed scan neither changed the three attempts nor started the blocked tasks. Reports released all holders, the queued work completed, and a subsequent checkpoint succeeded. These tests exercised both selections within one build. Package-level rollback is a separate release check.
