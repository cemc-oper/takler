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

## Startup and shutdown

Use `async with server as live` to run on an existing event loop and
wait for final shutdown on exit. The server is single-use. A second
start fails without disturbing the first listener. Use a new instance
to recover a checkpoint. Concurrent stops join one shutdown task.

| Setting | Resolution |
| --- | --- |
| Advertised host and gRPC port | Explicit argument, then the corresponding loaded address field, then localhost and 33083. Both Python and CLI apply this rule independently per field. Previously the constructor ignored the loaded address. |
| Configuration file | The CLI looks for `--config`, then `TAKLER_CONNECT_FILE`. Python accepts a loaded `connect_config`. Client address variables do not select the service address. |
| Listen interface | `bind_host` or `--bind-host` selects the gRPC interface, default `[::]`. For local service set both host and bind_host to `127.0.0.1`. HTTP has separate settings. |
| Scheduling and saving | `scheduler_interval` is positive and finite, default 10 seconds. Explicit checkpoint settings override the file. Defaults are `takler.check` and 120 seconds. The minimum save period is 10 seconds. |
| Exceptions and security | Explicit exception policy precedes its environment variable. Auth, zombie and audit settings take the environment before the file. Explicit server TLS paths take precedence over the file. |

For local clients use `port=0` and read `live.port` after startup. gRPC
reserves the socket and publishes the assigned port before accepting
requests. The [loopback tests](../../tests/integration/server/test_managed_server.py)
check the client connection, inherited job parameter, checkpoint and a
second service instance. For surviving jobs reuse the address recorded
at submission. Changing the advertised port cannot redirect those jobs.

The 1,228-test service selection passed. The expanded run after switching
the TLS fixture to port zero passed 1,382 checks and caught an omitted
CLI option in the deployment guide. After adding it, all 152 documentation
checks including the strict Sphinx build passed. A separate minimal
script observed one initial version rebuild, one submission, successful
Init and Complete and the same port in the durable image.

## Failure diagnostics

[Regression selection](../../tests/unit/server/test_failure_diagnostics.py)
uses synthetic credentials. The original wire classification and client
exit codes are unchanged.

| Operation | What to check |
| --- | --- |
| Load or Replace | Read the rule and document path. Remove reserved fields, correct trigger syntax or register the node codec before retrying. |
| Construct a server | `CoreBindingError` supports both `TaklerError` and the original `RuntimeError` catch. Install `takler[server]` for this interpreter and verify service API 10. |
| Run a hook | The log identifies the flow, exception type and code locations. Inspect the hook at that location. Arbitrary exception text and traceback source are omitted from server diagnostics. |
| Send a command | Check the response flag and current attempt, permission or halt cause. The CLI keeps a single error line. Unknown server exceptions return a general explanation. |
| Restore | Preserve both files. Check parse errors and safe schema rule codes, then use a verified format 3 copy. No partial tree may be served. |

The console filters known credential values and labelled fields.
Server failures filter call credentials before logging or returning
diagnostics. Opaque user output, arbitrary unlabelled text and logs
written directly by plugins or external jobs remain outside that
guarantee. Never include credentials in node names or exception strings.

Source unit tests passed 3,258 checks with two skips. All nine coverage
floors passed. The integration selection passed 241 checks. The first
run found a missing Sphinx exception target and lacked the optional
takflow source path. After indexing the new exception and supplying the
isolated path, all six follow-up checks passed including the strict
build and four real Orvix cases. All five job processes exited.

## First workflow

The [standalone example](../../doc/examples/getting_started/first_workflow.py)
runs a local ShellScriptTask. With no options it attaches the Flow and
calls Begin in the Python process. With `--empty` it starts the same
service first, then loads and begins the exported definition over gRPC.
The example queries completion and checks the attempt after a normal
checkpoint restart. Both paths use the installed Python CLI in the
job and remove the temporary directory at the end.

On Linux x86-64 and CPython 3.14.3 the two commands in the
[getting-started page](../../doc/source/tutorial/getting-started/first-workflow.rst)
ran in each of two fresh environments. One used
`uv sync --locked --no-default-groups --extra server` and one used the
[local wheels](installation-matrix.md#results). Each of the four runs
returned one greeting, a complete task before and after restart and
the same attempt ID. Neither environment had a Go client on PATH.

The [two integration cases](../../tests/integration/doc/test_first_workflow.py)
and [three existing service cases](python/test_same_process.py) passed.
The strict HTML build, example and contract checks passed together
(154 tests). A separate CLI service on a temporary loopback port replied
to Ping after a startup retry, handled SIGINT, saved a final checkpoint
and exited with status zero.
