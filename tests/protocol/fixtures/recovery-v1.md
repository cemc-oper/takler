# Recovery v1

Both transports carry one strict UTF-8 JSON document. The [schema](../../../src/takler/protocol/recovery_v1_schema.json) fixes the structural contract. The [shared vectors](recovery_v1_vectors.json) cover method names, HTTP paths, valid and invalid JSON, reply identities and exit codes. `pad` extends the UTF-8 bytes with spaces up to the given test length. Reject duplicate keys, unknown members, invalid Unicode, trailing data and coerced numbers before dispatch.

| POST under `/v1/recovery/` | `TaklerRecovery` method | Success reply |
| --- | --- | --- |
| `capabilities` | `GetCapabilities` | `supported` with supported operations, service instance, access, backend and budgets |
| `inspect` | `Inspect` | One `inventory` page in a single comparison |
| `resolve` | `Resolve` | `result` for one item, proof and action |
| `confirm` | `Confirm` | `result` for a complete inventory, still held |
| `cancel` | `Cancel` | `result` for one instance, definition generation, leaf and attempt |
| `operation` | `GetOperation` | Known `result` for a single authorized operation identifier |

Every method requires operator privilege. Only an authenticated operator may perform remote writes. The owner-only local entry has a distinct identity. Job passwords grant no management rights. Use `application/json` for HTTP and `RecoveryDocumentPayload.json` for gRPC. Requests are limited to 16 KiB. Replies are limited to 256 KiB and 256 inventory items. Every document carries integer `version` 1 and the exact `op`. Clients must negotiate before sending a mutation. A missing method, an unsupported version or an absent capability stops the operation. The default service advertises no cancellation backend.

Start inspection without a cursor. Follow `next_cursor` until empty. The session, revision, manifest, source version and total must remain constant. Require consecutive offsets and a complete, distinct set of item identifiers. A new revision invalidates prior cursors and any unconsumed approval. Declaring an action does not bypass verification of the evidence by the service. `confirm` leaves the service paused. Only the existing explicit `server-resume` can release it.

Generate and retain a canonical UUID before each write. Bind it to the exact input and principal. Keep it on timeout and query `operation`. Never issue a replacement write to discover whether the first one succeeded. A historic `approved` result provides no current authority. A cancellation that is `accepted` and unverified leaves the attempt in its actual state and retains its quota. A verified terminal `result` requires a publication digest.

A valid business response uses HTTP 200 or a successful unary RPC. `error` documents use stable category codes without quoting the request. Malformed or oversized input uses HTTP 400 or 413, authentication failures use 401 or 403. Unsupported operations use flag 13, conflicting decisions 14, malformed inputs 15, mismatched attempts 32, blocked reconciliation 33, permission denials 43 and internal failures 99. Ordinary refusals exit 1, unusable responses and internal failures exit 3, unreachable transports exit 4. A successful cancellation request reports its phase separately from its command exit code.
