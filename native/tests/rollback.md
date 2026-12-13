# Rehearsal with the installed release pair

For the revised service API 3 candidate, see the [M12 recovery results](rollback-revalidation.md).
This page records the M5 trials.

Use the [exact local package set](release.md). The original scheduler ran from the frozen `16e11efc9b09` wheel without extensions. The candidate came from `ad85bdbc0453` with the new Summary and native service wheels and `TAKLER_CORE_BACKEND=rust`. No production traffic or live cluster was involved.

The [driver](../tools/release/rehearse.py) uses one fixed loopback address per interpreter and waits for each [worker](../tools/release/worker.py) to exit before starting another. Each case starts from an independent old service, one real Shell invocation and a unique private primary/backup pair. All checks use installed code in isolated interpreters. Authoritative files and disposable copies have separate directory entries. SHA-256 checks protect the frozen pair from unintended changes.

## What the old service leaves behind

- The trusted fixture creates two flows with five tasks. A shared limit in the other flow has three slots. A Shell script records its attempt and PID. The client initializes that task over gRPC and delays its completion. The remaining tasks model a submitted attempt, an uncertain submission, a waiting task and a date repeat already advanced to day two.
- The external command is a short real process. The other tasks, submission timeout and late-child proofs are controlled fixtures. The script's durable marker is independent of the checkpoint. No real batch-system job is held across a process restart.
- The old service halts, takes a snapshot and verifies its final save. Restores must expose the expected file and saved time, two flows, seven nodes plus the root, matching in-flight count and both manual and recovery halt causes. Each receiver checks statuses, generations, attempt and task identities, try numbers, unknown state, repeat position and exact holder paths. An ordinary query must show all eight paths.

## Decision for each case

| State at cutover | Evidence and response |
| --- | --- |
| Before any accepted business change | Start the candidate on a copy. Inspect it while halted. Its shutdown save stays on that copy. Verify both original hashes before resuming the original wheel from the frozen state. |
| New progress has been committed | The candidate accepts completion, resumes and submits the waiting task once. Restore the next periodic file independently and compare the new attempt. Halt, verify the final save and use the latest primary to restart the old release. Require the new attempt to survive. |
| Acknowledgement followed by sudden exit | While still halted, accept a completion and write the acknowledgement to a separate receipt. The parent kills just this worker with SIGKILL before the next save. Both frozen hashes must still match. The old wheel sees the task active. Verify the marker and receipt against the attempt before reporting completion again. |
| Corrupt primary or corrupt pair | Damage staged copies only. The candidate must disclose backup recovery with the correct identities. With both copies invalid it must reject startup before binding the gRPC port. |

In the three rollback cases the old release refuses an incorrect identity before accepting any late reports. It resolves the uncertain submission only with matching proof. It then resumes, finishes the waiting task and the second repeat date, and releases every slot. One more old process verifies the finished snapshot. Exactly one Shell marker survives every case. A fresh unknown external result without corresponding proof must remain halted for operator reconciliation. The periodic snapshot cannot recover an unrecorded event on its own.

The first trial mistakenly requested a 2 s checkpoint period. The service requires at least 10 s and selected its 120 s default, causing the test timeout. The final runs assert an effective 15 s period for the periodic-save case and 600 s for the other isolated cases. This change affects only the rehearsal.

## Results

Fifteen process checks per interpreter include one expected forced exit and one expected startup refusal. The gap below is the difference between the last saved wall time and the observed acknowledgement in the staged crash, rounded to milliseconds. It is neither a guaranteed loss bound nor the restart duration.

| CPython | Checks passed | Crash receipt gap | Independent Shell markers |
| --- | ---: | ---: | ---: |
| 3.11.15 | 15 | 859 ms | 4 |
| 3.12.3 | 15 | 856 ms | 4 |
| 3.13.12 | 15 | 789 ms | 4 |
| 3.14.3 | 15 | 888 ms | 4 |

## Reproduce

Use the original scripts at `539e0e99b1bb` for the M5 trial.
Build the package set first using the release instructions. Keep the old environment in each version directory unchanged. From the repository root run the following with an absolute private path.

```bash
sha256sum --check "$PRIVATE/SHA256SUMS"
for minor in 3.11 3.12 3.13 3.14; do
    python -I -B native/tools/release/rehearse.py "$PRIVATE/$minor"
done
```

The driver creates a new mode-0700 directory and its own candidate installation per invocation. Keep all state files, logs, launch records and receipts private. Do not point a live service at these fixtures.
