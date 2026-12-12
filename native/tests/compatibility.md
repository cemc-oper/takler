# Python compatibility checks

Run `python -m pytest -q native/tests/python` in an environment containing the service wheel and Python package. These are host-interface tests. They do not select a service backend.

| Surface | Contract and evidence |
| --- | --- |
| Construction and inspection | `test_node_api.py` uses the public imports, checks parameter names and the init default, identity, parent, missing path, exception and traversal order. The static Rust tree starts at each flow. The Python root still represents the bunch. |
| Mutable references | A direct write to `child.state.suspended` is visible immediately on the Python object. An already exported engine requires an explicit suspend command. Its prior read remains detached. Replacing a node detaches the old Python reference and replacing the flow changes the Rust generation. |
| Definition codecs | A registered marker round-trips through the Python registry. A raw extension document is rejected by the built-in Rust parser. Only the trusted Python host can map the scheduling fields and retain the extension payload and hooks. |
| Errors | Unknown public lookups can return `None`. Deleting a missing child raises `NodeNotFoundError`. Private binding lookup failures raise `LookupError`. Stale attempts and conflicting job IDs have distinct exceptions. |
| Unsupported cases | Arbitrary structural edits to a live exported tree and direct writes without host mediation cannot be synchronized by the private binding. Keep these instances on the Python service. Do not deserialize arbitrary task classes in Rust. The existing `async_task` decorator still rejects registration. |
