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

## Private v3 writer

Service API 3 adds `LiveCore.pin` and the native fragment codec. Each built-in
Flow, container, Task and Shell row exports its definition and runtime by path
from the pin. A separate credential record binds a nonempty password to an
in-flight attempt. The Bunch, local-time conversion and trusted extension
codecs stay with Python. The existing v3 validators check fields, links and
occupancy before the worker streams a document. The process transfer strips
public content. No wire schema or storage format changed.

Simple waiting rows also produce the allowlisted public fields in this call.
Custom redaction, runtime paths, credentials and complex detail cases retain
the host detail codec. A snapshot can reuse synchronous Task hook checks only
while the class, function identities, code objects and attributes still match.

`test_checkpoint_fragments.py` compares definitions, runtime, source address,
in-flight credentials and a frozen extension with the existing codec. It also
exercises the compressed worker transfer and streaming restore. A separate
pipe delivered the candidate stream to the Python checkout at `16e11efc9b09`,
which restored the active reservation, unknown submission, Repeat and Shell.
No file or test log contains the pipe payload.

A diagnostic repeat of `native/benches/service_loop.py --size 100000` with the
Rust backend (100,102 nodes, 11,383,726 input bytes) measured Load at
17,964.59 ms and Begin at 7,539.78 ms. Earlier runs in this change measured
19,907.30 and 9,858.79 ms before reusing hook checks. The final 5 ms sampler
saw worst lag of 125.592 and 105.780 ms respectively. Four scans used
392–393 visits each in 8.98–13.26 ms. Peak RSS reached 1,557,304 KiB.
Begin still holds the writer for seconds. These single diagnostic samples
do not establish end-to-end capacity.

The first broader run found one byte-order mismatch after a round trip.
The final codec follows the v3 field order. The original comparison and the
new per-node runtime and definition byte comparisons pass. The final run of
all unit and binding tests plus checkpoint, startup recovery and full snapshot
integration checks passed 3,663 with four skips.

## Candidate audit

The file-level v3 checks still run first. Before publishing, the host builds
the artifact index and halts the detached candidate for recovery. The engine
checks its path and handle indexes, both trigger caches, resolved limits and
flow generations against the supplied file. An in-flight task must match the
saved path, generation, attempt and credential. The final resource audit runs
after importing all holder paths and verifies each actual reservation and its
total in both directions. A matching file alone cannot establish an external
job's current state.

The 183-check Rust-backed run includes nine post-parse faults in
`test_candidate_audit.py`. Swapping holders, changing a count or identity,
removing or substituting credentials, changing generation, dropping a
dependency, omitting the recovery hold and renaming a path all left the old
registry usable. A valid retry revoked the old handle and correctly released
capacity after completion. The independent Python restore subset passed
38 checks. The workspace tests and Clippy passed.

## Atomic publication after fallback

Four initial cases reproduced a failure window in both the standalone and
fixed writer. After a backup restore the next save copied the corrupt primary
over the only valid backup before replacing the primary. A disk-full error
at that point left neither file recoverable.

The publisher now preserves the recovered backup through failures and the
first successful primary publication. A later save rotates that valid primary
as usual. The same rule applies to foreground, background and shutdown writes.
`test_backup_rotation.py` verifies file hashes, owner-only permissions, cleanup,
attempt identity and preservation of unrelated halt causes.

Both the Python and Rust selections passed 240 checks each. These include
periodic saves, background process errors, cancellation and draining, final
saves, fallback, fatal refusal of two invalid files, all six rotation cases
and restored credential checks. Tests explicitly requesting Rust still run
with that backend in the Python selection.

## Installed releases in both directions

These M11 measurements predate the application fixes. The
[M12 rollback review](rollback-revalidation.md) covers the revised wheels.

The baseline wheel came from `16e11efc9b09` (SHA-256 prefix `9ccae8f36ce1`),
the candidate application and native service API 3 from `46eb4f90c89f`
(application `c667a9bea4d6`). Build once using
`bash native/tools/release/build.sh PRIVATE`. Use a new private path. Run
`python3 -B native/tools/release/rehearse.py PRIVATE/3.14 --bidirectional`
and repeat with the other built minors. The driver launches isolated
interpreters against installed wheels on loopback and waits for each to exit.
Only one process owns the checkpoint and listener at a time.

| CPython | Core SHA-256 prefix | Python → Rust → Python | Rust → Python → Rust |
| --- | --- | --- | --- |
| 3.11.15 | `755d9fa6de8c` | Passed | Passed |
| 3.12.3 | `6bbe4e660b72` | Passed | Passed |
| 3.13.12 | `5e0e4bbd2b45` | Passed | Passed |
| 3.14.3 | `9049e3023021` | Passed | Passed |

All 24 worker exits passed. Each independent seed executed one real local
Shell script. Other tasks modeled a submitted job, an unresolved submission,
a waiting task and a date Repeat advanced once. The receiving process verified
the primary file, saved time, two flows, manual and recovery holds, all three
occupied slots in the other flow, exact in-flight credentials and attempts,
and eight public paths. A stale completion was rejected. The valid late
reports were applied while halted, followed by resume and completion of
the remaining work. A final restart found every task complete, zero holders
and one Shell marker line. This covers controlled late reports and a local
process, with no live external cluster.
