# M12 performance build verification

## Frozen pair

The [performance repairs](../benches/repairs.md) through
`4228144252b9520861ee71dcacc51835a548b6d2` produced
`takler 0.1.1.dev313+g422814425`, Core service API 3 and Summary API 1.
The reference remains `0.1.1.dev196+g16e11efc9` from
`16e11efc9b09c70f59d56f4f0bb162095216852f`. Python remains the default.

Use the [new manifest](../benches/repaired.sha256) for this campaign.
The [build script](../tools/release/build.sh) rebuilt all 14 wheels from
the clean revisions. Even rebuilt Summary libraries with unchanged
sources have different hashes from the [previous set](../benches/revised.sha256).
Verify the exact files used in a run. Both extension distributions still
use version `0.1.0`. Installation by explicit wheel path does not exercise
package index upgrades or signing.

The [host, dependencies, paired projects and workload hashes](../benches/candidate.md)
apply here. Linux x86-64 WSL2 reported 16 logical CPUs, 32,727,212 KiB
RAM and 8 GiB swap. The release runtime export matched the earlier file
byte for byte. CPython 3.14.3 used separate, freshly locked application
and scenario environments. Their 102 and 40 other distributions matched
the corresponding previous installations. Both passed `uv pip check`.
All 129 tracked scheduler Python files matched the new wheel, excluding
the generated version. The 134 Python and extension files from the
three wheels matched both installed environments, including that version.

## Installation and recovery

Use a new private directory outside the checkouts and the
[legacy service API 1 wheels](installations.md#reproduction) for
the stale installation tests. Verify both manifests first. From the
scheduler root, with `PRIVATE` and `LEGACY` set to absolute paths, run

```bash
umask 077
manifest="$PWD/native/benches/repaired.sha256"
(cd "$PRIVATE" && sha256sum --check "$manifest")
sha256sum --check "$LEGACY/SHA256SUMS"
for minor in 3.11 3.12 3.13 3.14; do
    bash native/tools/release/matrix.sh "$PRIVATE" "$minor" "$LEGACY"
    python3 -IB native/tools/release/rehearse.py "$PRIVATE/$minor"
    python3 -IB native/tools/release/rehearse.py "$PRIVATE/$minor" --bidirectional
done
```

The [installation matrix](installations.md#evidence-per-interpreter)
and [recovery scenarios](rollback-revalidation.md#recovery-choices)
use the existing drivers and assertions. Counts in the three middle
columns are isolated process checks. The last two columns show the time
from the latest durable snapshot to the unsaved completion receipt.
Those fixture timings give no bound on the loss window of a live service.

| CPython | Install | Recovery | Round trip | Crash gap ms | Failed save gap ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 3.11.15 | 16 | 20 | 6 | 807.394 | 813.697 |
| 3.12.3 | 16 | 20 | 6 | 918.304 | 934.905 |
| 3.13.12 | 16 | 20 | 6 | 860.623 | 835.654 |
| 3.14.3 | 16 | 20 | 6 | 898.619 | 920.221 |

All 64 installation probes passed. Each minor had eight boots with native
Summary, four with a Python reader and four expected construction failures
with unchanged checkpoint hashes. The failures covered missing Core before
and after installation, actual API 1 and an injected API mismatch.
The final primary and backup had mode 0600 on all four interpreters.

The 104 recovery checks comprised 64 original Python and 40 Rust service
processes. Each handoff waited for the prior listener to close. Both
directions recovered v3 state, including held slots and in-flight jobs.
The failed final save preserved the newer pair written by Rust. The old
service reconciled the later completion against the matching attempt.
A damaged primary recovered from backup. Two damaged copies prevented
startup. The 28 independent fixtures produced 28 unique Shell launches,
24 completed final checks and four intentional refusals. All 168 retained
checkpoint files and copies had mode 0600. Raw receipts, credentials and
job directories stay private.
