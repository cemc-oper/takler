# Client and service compatibility contract

A pure installation supports the existing Flow API and
`takler.client.TaklerServiceClient`. Its query client returns the same
`QuerySnapshot` and `QueryNode` objects with or without the native receiver.
Preserve `read_snapshot`, `read_since`, detail and full snapshot calls,
the three console entry points and the existing gRPC and HTTP messages.
Only an initial summary read may use the receiver.

Run `python -IB native/tools/reference/summary.py python` in a client
installation without either extension. Run the same command with
`native` in a second installation with the S5 standalone receiver.
Both must publish the ordered Unicode paths, reject the wrong total
without retrying the request and retain the original view after late
cancellation. A native success must count one decoded page and zero
fallbacks. The [transport tests](../../tests/unit/client/test_summary_transport.py)
exercise strict JSON, retries, permission errors and custom transports.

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
