# Client and service compatibility contract

A pure installation supports the existing Flow API and
`takler.client.TaklerServiceClient`. Its query client returns the same
`QuerySnapshot` and `QueryNode` objects with or without the native receiver.
Preserve `read_snapshot`, `read_since`, detail and full snapshot calls,
the three console entry points and the existing gRPC and HTTP messages.
Only an initial summary read may use the receiver.

Run `python -IB native/tools/reference/summary.py python` in a client
installation without either extension. Select `combined` in a second
installation with Core 0.1.6. For the compatibility check, select
`standalone` with the S6 main wheel, no Core and the S5 receiver.
These explicit modes check which receiver actually processed the page.
Each must publish the ordered Unicode paths, reject the wrong total
without retrying the request and retain the original view after late
cancellation. A native success must count one decoded page and zero
fallbacks. The [transport tests](../../tests/unit/client/test_summary_transport.py)
exercise strict JSON, retries, permission errors and custom transports.

Core exposes `SUMMARY_API=1` and `summary.Kernel`. The receiver is
selected independently of the service API. A discoverable Core takes
precedence over any standalone receiver. If the Core fails to import or
lacks the receiver contract, use the strict Python reader. The complete
S6 installation must pass both native capability checks.

The standalone receiver exposes API_VERSION 1 and Kernel methods
prepare, stage_validated, append, finish and counts. Fallback is a
ValueError during decoding. Only the original strict decoder may
accept that same byte sequence. Validate page headers in Python,
assemble privately and publish once after checking order, identity,
generation, total, cancellation and the combined old/new memory budget.
AssemblyError maps to ServerResponseError. BudgetError maps to
QueryResponseError with code resource_exhausted. Keep custom models,
validators and replaced transport queries on their supported paths.

A server requires the exact
[service interface](../../src/takler/_native/service.py), including
LiveCore, PublicVersion.monitor_rows, accepts_report, delta_paths and
validate_recovery. Check the full callable surface before creating
the live writer. The [owner tests](python/test_owner.py) exercise
incomplete interfaces. SERVICE_API 10 and the top-level API_VERSION 1
prove nothing about the receiver. Preserve the single writer, original
attempt identities, v3 validation and recovery hold. Cancellation
acceptance alone cannot release a slot or authorize a retry.

## Connection and protocol imports

| Consumer | Imported at runtime | Type-only or deferred work |
| --- | --- | --- |
| client._console, service_client, transport, credentials | Connection fields, transport choice and credential builders | ConnectConfig is a typing import. client._config loads the model only for settings outside its strict subset, including nested HTTP settings |
| client.grpc_transport | server.protocol.request and generated service and query stubs | Load query_adapter for query documents and adapter for command results. ProtocolModel and QueryModel are typing imports |
| client._monitor_transport, client.recovery | Generated query and recovery payloads and stubs | The monitor and recovery wire contracts stay separate from initial summary decoding |
| tui.__main__, tui.service | ConnectConfig and client calls. The entry point also loads the connection file | TUI delegates its wire traffic to the client |
| server.cli, server.grpc_transport | Connection model, exception policy, generated bindings, adapter and query_adapter | server.__init__ retains deferred named exports for Scheduler and ConnectConfig |

Address, transport selection, peer trust and operator credential locations
are shared inputs. Server listener credentials, authentication, audit,
recovery and job execution policy stay under server control. Keep the
configuration precedence, public aliases, protocol file location and Go
copy unchanged. If shared models or generated stubs are moved later,
provide import compatibility and rerun the [startup checks](../../tests/unit/client/test_cli_startup.py)
with the client extras and no Takler native libraries.
