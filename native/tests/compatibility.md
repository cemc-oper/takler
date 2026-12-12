# Python compatibility checks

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
