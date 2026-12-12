# Fixed reads and recovery

## One source per commit

`LiveCore.pin()` requires a committed engine with no preparation in flight.
The immutable handle owns runtime values, definitions, service state, capacities
and the identity-to-path index for holders. Changed nodes replace records in
256-node shards. A structural edit invalidates the cached handle.

The writer pins once while producing both projections. Registered Python
codecs and builtin fields read that same handle. This scope is local to its
Bunch and is cleared even from copies of the context. Reentrant edits invalidate
an unfinished projection. The scheduler revision identifies the published
transaction, which can cover several internal engine commits. The read service
receives only public records. Private checkpoint data and the pinned handle
never enter Summary or page caches. Details keep the existing redaction policy.
The checkpoint writer needs no live Python node after projection.

Tests in `test_fixed_source.py` interleave a background save with task completion,
verify the old and new holder counts, credentials and redaction, isolate other
instances and reject a reentrant write. Rust `tests/versions.rs` checks root and
flow holders, historical capacities and structural changes. The Rust-backed
unit and binding run passed 3,583 checks with four skips before the three new
cases passed separately. The workspace tests and Clippy also passed.

## Summary pages

Python supplies the root and the public registry labels. For every arena slot
the private pin builds a validated `SummaryNode` directly from Rust fields.
Only the presence of an unresolved submission is public. The resulting
`ReadVersion` feeds `takler-query`'s page builder and delta encoder. Session
identity, final wire validation and byte reservations remain in Python.

The 86 focused checks passed, including 20 scope/depth combinations with
near-prefix and Unicode names, tiny pages, a write during pagination, exact
byte budgets and a Meter-only edit sharing the original encoding. Each
decoded page matched the host reader. A larger run also exposed four failures
outside page construction in incremental and full-detail reads. See the next
section for their disposition.
