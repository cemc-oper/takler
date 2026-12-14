# M12 downstream and transport checks

The [revised application](revalidation.md#revised-pair) and both 3.14
extensions came from [the verified wheel set](../benches/revised.sha256).
These local checks used an installed CPython 3.14.3 host with test
dependencies and a clean working directory for every job. See the
[platform, binary hashes and revisions](../benches/candidate.md).

## Export and execution

| Coverage | Python selection | Rust selection |
| --- | ---: | ---: |
| takflow export and build contract | 18 passed | 18 passed |
| Local job, shell and callback selection | 132 passed | 132 passed |

Run takflow at `16a5acdddcb3` from its root with
`python -B -m pytest -p no:cacheprovider tests/test_{takler_current_contract,build_takler_contract}.py`.
Run the second selection from the scheduler root with the same installed
Python and takflow on the import path.

```sh
python -B -m pytest tests/integration/test_r3_13_real_local.py \
  tests/integration/server/test_{restart_inflight_job,zombie_after_requeue}.py \
  tests/unit/tasks/shell native/tests/python/test_{callbacks,hooks,lifetime,live_hooks,same_process}.py
```

Set `TAKLER_CORE_BACKEND` to `python` and `rust` in separate runs.
Provide `ORVIX_BIN`, `TAKLER_CLIENT_BIN` and distinct private
`R3_13_EVIDENCE_DIR` directories. Some native-specific unit tests pin
their own backend. The [four paired tests](../../tests/integration/test_r3_13_real_local.py)
use the selected server and real exported JSON. Both runs produced all
four evidence records with no skipped cases.

* A real local job reported its identity, event, meter and completion
  through Go. A one-slot limit serialized jobs across restart. The
  script path and output checks include spaces.
* Requeue invalidated a pending launch before Orvix started. Missing
  input failed before submission and released the slot.
* A lost acknowledgement retained the holder and stopped a second submit
  until the original job reported. The ledger checked the actual processes.

Orvix generated and executed local scripts. Slurm and Donau tests checked
rendering only. External cluster submission, remote storage and cross-host
failures remain outside this result. The scenario runner uses a separately
pinned takflow revision.

## Live receiver matrix

Run `python -B -m native.tools.reference.matrix OLD_SUMMARY.whl NEW_SUMMARY.whl --reference OLD_APP.whl`
on the same candidate host. Use only the trusted local wheel set. Each
process checked package origin, host selection and page counters. The
reference uses the original Python package for both client and server.
The other rows use the revised package for both. Each row loaded four
nodes on loopback, read four one-node pages, suspended one task, applied
the change and checked versioned detail. The old snapshot stayed intact
and the Flow generation stayed constant.

All 18 combinations passed. The 12 extension cases decoded 48 native pages
with zero fallbacks. The six pure cases decoded 24 pages with the optional
extension unavailable. The page column gives native / fallback / pure counts.
Snapshot, delta and detail are wall times in µs. Process CPU in µs includes
the update and assertions between the first and last reads. Peak RSS in KiB
covers the whole host through the last read, including imports, the server
and the client. One cold observation per row cannot establish throughput
or tail latency.

| Server | Receiver | Wire | Pages | Snapshot | Delta | Detail | CPU | RSS |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| reference | python | http | 0/0/4 | 12723 | 6676 | 2258 | 19975 | 105564 |
| reference | python | grpc | 0/0/4 | 12539 | 5499 | 3097 | 20337 | 99744 |
| reference | old | http | 4/0/0 | 10599 | 5008 | 2226 | 15841 | 105708 |
| reference | old | grpc | 4/0/0 | 14374 | 6261 | 3006 | 23395 | 100696 |
| reference | new | http | 4/0/0 | 14712 | 5727 | 3375 | 23628 | 106072 |
| reference | new | grpc | 4/0/0 | 14350 | 7256 | 3787 | 26850 | 100428 |
| python | python | http | 0/0/4 | 13834 | 4774 | 1525 | 19562 | 105628 |
| python | python | grpc | 0/0/4 | 12556 | 3292 | 2422 | 18412 | 100184 |
| python | old | http | 4/0/0 | 11015 | 5756 | 2445 | 17861 | 106192 |
| python | old | grpc | 4/0/0 | 7076 | 3069 | 1402 | 11566 | 100616 |
| python | new | http | 4/0/0 | 11131 | 6280 | 1919 | 16734 | 106248 |
| python | new | grpc | 4/0/0 | 12414 | 4060 | 2274 | 17768 | 100636 |
| rust | python | http | 0/0/4 | 10328 | 3075 | 2651 | 19060 | 107148 |
| rust | python | grpc | 0/0/4 | 9917 | 4582 | 1868 | 16229 | 101288 |
| rust | old | http | 4/0/0 | 14575 | 7337 | 3094 | 23980 | 107692 |
| rust | old | grpc | 4/0/0 | 13377 | 7431 | 3582 | 25059 | 102284 |
| rust | new | http | 4/0/0 | 14998 | 3440 | 2305 | 21101 | 107708 |
| rust | new | grpc | 4/0/0 | 9940 | 3167 | 1426 | 15790 | 101992 |

Also run `python -B -m native.tools.reference.compare_receivers OLD_SUMMARY.whl NEW_SUMMARY.whl`.
Each wheel decoded the Unicode probe with one native page and zero
fallbacks. Each passed 378 client and transport tests with one HTTP-only
content-type case skipped for gRPC. The zeros in the live table apply to
canonical traffic. The differential tests exercise malformed data,
cancellation and recovery of the previous view.
