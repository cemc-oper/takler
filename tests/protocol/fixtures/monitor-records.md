# Monitor v1 transfer records

The ordered byte stream is compact UTF-8 JSON, one array per LF-terminated record. Each page holds whole records. An oversized record occupies its own page with a blob descriptor. Concatenate the decoded chunks from offset zero in order, check byte length and SHA-256, then consume the reconstructed record including its final LF. Page and batch counts include the context. The batch proof covers the original bytes, including all LF bytes and reassembled blobs, with no normalization or re-encoding.

| Record | Elements in order |
| --- | --- |
| Context | `"context"`, nearest-first ancestor parameter sources or an empty list, service record or null, gate outside the view or null |
| Remove | `"remove"`, absolute path, prior public generation or null, prior attempt or null |
| Put | `"put"`, compact public row, last check or null, public extension object or null |

Exactly one context opens each batch. Omit ancestor data unless parameters were selected and set service to null unless service was selected. External gates use `not_begun`, `ancestor_suspended`, `service_halt` or `recovery_halt`. Resolve other gates from the view's own ancestor rows and service record.

A baseline contains no removes. An incremental remove retires the old subtree with its entire identity. Process removes before puts. Each put replaces every selected group for its path. Use [the compact snapshot key order](../../../src/takler/protocol/full_snapshot_codec.py) with five row elements and no snapshot blob references. Child links stop at the depth boundary. The selected root retains its physical parent path. Puts follow target preorder with no duplicate paths. A change to an inherited source may replace the whole affected subtree. An empty incremental change still transfers a context and proof.

A last check has four elements in order. They are the category from [the service list](../../../src/takler/server/monitor_facts.py), positive tree version, UTC check time ending in Z, and the observed completion predicate result or null when unavailable. The enclosing row supplies its identity. A false completion predicate alone does not block a run. A missing check gives no evidence of successful admission. A command exit does not prove external acceptance.

Only an explicit registration with `query` and `monitor_fields` can supply an extension. The runtime group may contain its selected public scalar values in the fourth put element. The writer freezes them during capture. Readers never call plugins. A missing or unsafe projection fails the transfer. See the [public field oracle](monitor-public.md).

## Client conformance

[Shared view cases](monitor_view_vectors.json) use the indicated selection at tree 7 and observation 0. Append one LF to each named line in order. Install the baseline once and try each batch independently from that baseline at tree 8 and observation 0. Recompute each batch proof over the supplied bytes, including invalid records. This separates semantic checks from digest corruption. A rejected batch leaves the original version and identities untouched.

Run `uv run --all-groups python -B -m tests.unit.client.test_monitor_view "$private/sequences.jsonl"` with a new file in a private directory to generate 100 seeded transaction sequences for the paired client. Each line contains the operations and an ordered trace of exact batch headers, response pages and expected installed SHA-256 digests. The producer compares native and Python encoding and checks every installed node against the same-version full projection. The synthetic per-run identifiers are ephemeral. Do not commit the trace.
