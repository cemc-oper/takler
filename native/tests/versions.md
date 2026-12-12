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

## Deltas and fixed details

Task-generated values are runtime changes. A change to a leaf's attempt
therefore emits an upsert, including the removal of its previous attempt
identity on requeue. Inherited parameters and definition changes still
invalidate descendants. Local builders may contain reserved parameters.
Detail projections redact sensitive values and the external definition and
checkpoint schemas continue to reject them. Rust tests also reject reserved
names on an untrusted load.

All four initial failures passed in a 298-check run spanning query since,
Summary, full snapshots, clients and serialization. Four transport checks
and four private-source checks passed in separate runs, including the new
ones. In both gRPC and HTTP a test drops the second delta response and closes
the channel. Reopening retries from the prior revision, matches full detail,
then forces history expiry and a clean baseline. The test lowers the byte
target while retaining the 2,048-node protocol capability. Lowering that
advertised literal in an initial test setup correctly failed validation.

## Reader lifetime

Run `TAKLER_CORE_BACKEND=rust .venv/bin/python -B native/benches/retention.py`
in a fresh Linux process. With 3,000 tasks and four cycles, a slow reader,
a second abandoned reader and a later writer held two distinct old roots.
The third lease was refused. The oldest reader's next page kept its original
revision. An explicit cancellation left one old root, then the actual service
timer released the other. Weak references and garbage collection measured
reachability. The process sampled RSS from procfs.

| Phase | Old roots | Full leases | Summary pagesets / query leases | Lease bytes | Cache bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Two readers | 2 | 2 | 1 / 1 | 21,678,808 | 228,547 to 516,130 |
| After cancellation | 1 | 1 | 1 / 1 | 10,839,402 | 516,130 |
| Idle expiry | 0 | 0 | 0 / 0 | 0 | 516,130 |
| Close | 0 | 0 | 0 / 0 | 0 | 0 |

Idle expiry was observed about 1.01 seconds after the two-reader sample with
one-second test timers. The cache stopped growing at 670 entries. RSS rose
from 96,564 KiB to 102,780 KiB at close. Releasing references does not promise
an immediate return of allocator pages to the OS. This short test cannot
establish steady-state memory behavior.

60 transport, lease, reuse and delta checks plus 23 pinned-page checks passed.
Both socket transports abandoned a stream with a 600 ms test timeout, then
verified a late cursor failed and the old version was gone. Cancelling a live
worker kept its slot and version until it finished. No production TTL changed.
