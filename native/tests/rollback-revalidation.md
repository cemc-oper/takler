# Installed rollback and recovery review

Use the same [revised scheduler, Core and Summary](revalidation.md#revised-pair)
as the [installation checks](installations.md). This campaign replaces
the earlier [M5 rehearsal](rollback.md) and [M11 bidirectional trials](versions.md#installed-releases-in-both-directions)
for this candidate. All checks run locally in disposable directories.
No live instance changes owner.

## What a process handoff must preserve

The [driver](../tools/release/rehearse.py) installs the candidate in a
new environment and uses a separate installation of the reference
release. Only one [worker](../tools/release/worker.py) may own a
particular checkpoint and loopback address. The driver waits for
process exit and checks the socket before the next start. Each
worker runs with isolated imports. The candidate explicitly selects
Rust and checks API 3, `LiveCore` and Bunch identity. The original
Python release has no backend selector.

Every independent fixture starts a real local Shell command. The
script records its attempt and PID. A gRPC client reports that start.
The script exits quickly and completion reporting is delayed. Four
other tasks model a submitted job, an uncertain submission, a queued
task and a Repeat already advanced to day two. Three in-flight tasks
hold all three slots in a different Flow. The first writer halts
manually and saves twice. Protected copies retain both v3 files.

Every successful restore checks the source, timestamp, manual and
recovery halt causes, in-flight count and eight public paths. The
worker compares task states, attempts, task IDs, definition generations,
tries, unknown submission reason, Repeat position and exact holder
paths. It also verifies the complete set of in-flight credential
records and compares passwords in memory. Reports contain no secrets.

Before accepting late reports the receiving worker tries a stale
completion. The attempt must be rejected with unchanged state. The
unknown submission stays at one try until an explicit matching
report resolves it. After reconciliation the service resumes,
finishes the waiting task and the second date, then halts again.
A fresh process verifies all five tasks complete, zero holders,
no live job credentials and a single Shell marker.

## Recovery choices

| Situation | Durable evidence and action |
| --- | --- |
| Before an accepted write | Run the Rust reader on a separate copy. The shutdown save stays there. Verify both original hashes before restoring the old wheel. |
| Acknowledged and saved work | Rust accepts completion, resumes, submits the waiting task once and writes a periodic checkpoint. Independently read back that state. Halt, save on exit and restore its latest primary with the old wheel. The waiting attempt must match. |
| Crash after acknowledgement | Kill only the isolated worker after its completion receipt is visible, ahead of the next save. The original primary and backup must still match. The restored attempt is active. Reconcile the later receipt against that attempt before completing it. |
| Final save fails | First persist a second active task using Rust. Verify the previous primary became the backup. A new Rust process recovers this newer primary, acknowledges the Shell completion and fails its final save. Protect and recover this newer pair. The prior transition must survive and the later completion must be reconciled. |
| Primary damaged | Damage a staged primary only. Require reported backup recovery with correct state. The first successful save after fallback must leave the good backup intact. |
| Both files damaged | Refuse startup without publishing a tree or opening gRPC. Preserve the damaged files and both original hashes. |

For the failed final save the test directs only the temporary destination
under a regular file. The real writer encounters a filesystem error before
publication. `shutdown_checkpoint_ok` must be false and the reported
failure must be `storage I/O error`. Both hashes must match the last
successful Rust save. The older pre-cutover primary lacks the second
active identity. Restoring it would lose valid progress. The old service
recognizes the persisted child and accepts its completion without another
Init. This test exercises a failure before rename. It cannot establish
which directory entries survive an actual power loss.

In the two unsaved cases the receipt and independent Shell marker agree
with the active attempt in the last successful snapshot. Only then does
the halted service accept the matching completion. This is controlled
reconciliation. A missing receipt, an unresolved submission or an
unmatched external identity must stay under review. Never restart the
external command solely because a newer completion is absent on disk.

## Results

Each interpreter passed 20 process checks in the five recovery
fixtures, plus two independent three-process round trips. The latter
wrote and consumed v3 files in both directions, Python → Rust → Python
and Rust → Python → Rust. Each writer read the final state back.
We verified interpreter versions, installed release identities, final
files, receipts and marker counts. No second worker shared a listener
or an active checkpoint pair.

| CPython | Recovery checks | Round-trip checks | Crash gap ms | Failed-save gap ms | Shell launches |
| --- | ---: | ---: | ---: | ---: | ---: |
| 3.11.15 | 20 | 6 | 773.546 | 828.269 | 7 |
| 3.12.3 | 20 | 6 | 845.297 | 861.325 | 7 |
| 3.13.12 | 20 | 6 | 824.650 | 824.479 | 7 |
| 3.14.3 | 20 | 6 | 922.905 | 927.305 | 7 |

The 104 checks comprise 64 original Python and 40 revised Rust service
processes. They include four intentionally killed workers, four
signaled final-save failures and four startup refusals. The 28 independent
fixtures produced 28 unique Shell attempts. All 168 retained checkpoint
files and copies had mode 0600. All 24 final verification
processes saw a completed workflow, released limits and no current
job passwords. The damaged-copy fixtures end at the startup refusal.

Each gap measures the observed completion receipt time minus the last
recoverable saved timestamp on the same host. The values depend on
the deliberate timing of this fixture. They provide no guarantee of a
maximum loss window, restart time or exactly-once external effects.
The tests use real loopback gRPC and local Shell execution with
controlled late reports. External schedulers, cross-host partitions,
persistent disks under power loss and arbitrary plugins are unmeasured.

## Reproduction

From the scheduler checkout verify the private manifest for the
[revised pair](../benches/revised.sha256). Preserve the baseline
`env` directories built for each minor by the [build script](../tools/release/build.sh).
Run both modes of the driver. The ordinary command includes the four
handoffs and two damage checks. The second command runs the two
bidirectional fixtures.

```bash
umask 077
sha256sum --check "$PRIVATE/SHA256SUMS"
for minor in 3.11 3.12 3.13 3.14; do
    python3 -IB native/tools/release/rehearse.py "$PRIVATE/$minor"
    python3 -IB native/tools/release/rehearse.py "$PRIVATE/$minor" --bidirectional
done
```

Keep the new mode-0700 directories, installed environments, worker
logs, identities, credentials, scripts, receipts and checkpoint copies
private. Only aggregate outcomes belong in this report.
