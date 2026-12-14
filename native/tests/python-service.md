# Python service development

## API review

Both entry paths create one `TaklerServer` with the same in-process Rust
scheduler. The application chooses when to attach a definition, issue
Begin and stop. These choices are independent.

| Operation | Finding | Current API |
| --- | --- | --- |
| Define | Local examples reached through the server to its Bunch. | `server.add_flow(flow)` preserves object identity. `server.add_flow("name")` returns a new Flow. A duplicate name reports a conflict and preserves the existing definition. |
| Start | Every script repeated the same two awaits. | Use `await server.serve()` in an event loop or `asyncio.run(server.serve())` from a script. A server without preloaded flows stays available for Load. |
| Control | Attaching alone should allow inspection before work starts. | Call `flow.begin()` locally or use client Begin after Load. Both paths accept further client operations. Restored state takes precedence at startup and retains the halt. |
| Finish | The existing completion helper has a ten-second post-completion delay. | `serve(until_complete=True)` polls every 250 ms and closes immediately upon observing completion. An empty service waits. Aborted or unbegun work is incomplete. Use a caller timeout or stop explicitly when needed. |
| Query | The Python client blocks the thread serving its own request. | Use `await asyncio.to_thread(client.query_client.read_snapshot)` in the serving loop. Read the original objects directly for local inspection. |
| Extend | Scheduling hooks run on the host thread. Saving an arbitrary Python callable is unsupported. | Keep synchronous hooks short. Use a registered node type for persistence. Check child command identity and slot release for external jobs. |

Existing `server.bunch.add_flow`, `start`, `run` and module-level helpers
remain available. The completion helper retains its original grace
period. The [pre-migration signature fixture](fixtures/python-api.json)
remains unchanged. The [product changes](fixtures/python-service-api.json)
are applied only for the current build.

[The entry tests](python/test_service_api.py) cross both service lifetimes
with preloaded and client-loaded definitions. Each run checks the host
PID, Python task identity, live query attempt, Init, Complete, final
checkpoint and shutdown. A failed completion read previously propagated
from the cleanup block with pending network tasks. Both entry points now
finish shutdown before returning that error.

The focused integration run passed 79 checks, including the failure
reproduction, the original example, restart and CLI option handling.
The API probe matched all 159 pinned signatures and 161 current ones.
