# Rust scheduler migration archive

**Closed on 2026-12-15.** A single Rust `LiveCore` owns the scheduling
state for the entire Bunch. Python starts the service, runs task hooks and
handles transport and file I/O. A script can attach a Flow before startup
or start the same server empty and load a definition later. Both paths
use the [Python service API](python-service.md) and require explicit Begin.

## History in the main repository

| Revision | What to use it for |
| --- | --- |
| `16e11efc9b09` | Original Python behavior and [reference fixtures](fixtures/chain.json) |
| `ff4c9053d8e7` | Last development commit after the [default switch](default-core.md) and [workflow checks](workflows.md) |
| `2466d28a50b0` | [Dual scheduler reference](dual-core.md). The merge retained all 201 development commits and the tree of its second parent |
| `013fc6c10616` | [Single scheduler acceptance](single-core.md#installed-single-core-regression) after removal of the Python scheduler |
| `d39c33b54d8c` | Service code after the first five [performance studies](../benches/product.md) |
| `8c6b7ab0fe90` | CI and workflow test update used for the clean rebuild below |

A full checkout contains the complete migration history. Inspect a former
implementation from the repository root without changing the working tree.

```sh
git show --no-patch --format='%H %P' 2466d28a50b0
git diff --exit-code ff4c9053d8e7 2466d28a50b0
git show 996648b:src/takler/server/core_backend.py
```

Keep any old installation used for comparison isolated. Historical reports
describe the backend selection at the time. Current servers reject
`TAKLER_CORE_BACKEND=python`. The optional Summary receiver remains
independent of the required server binding.

## Local verification

The [final regression wheels](../benches/main-service.sha256) were built
from `d39c33b54d8c` for CPython 3.14.3 on Linux x86-64 under WSL 2.
The installed application passed 4,463 tests with 14 skips. Twelve skips
needed the separate G0 validation runner, one had an empty parameter set
and one was HTTP-specific. The binding suite passed 311 tests. All nine
coverage checks passed for the source and installed packages.

After removing the migration checkouts and build caches, we built Takler,
Core 0.1.2 (service API 4) and Summary 0.1.0 (API 1) offline from
`8c6b7ab0fe90` in fresh build directories. The [first workflow](../../doc/examples/getting_started/first_workflow.py)
ran from these wheels in both modes. Each run produced one greeting and
restored the same attempt after restart. The focused verification covered
89 Rust tests, 162 Python signatures, 55 Python service and CI tests,
199 scenario harness tests, and the DEF-001 and EXE-001 scenarios.
The paired Go client passed its checks, including protocol freshness.

The [platform matrix](installation-matrix.md#results) and
[support boundaries](../../doc/source/operation/support-boundaries.rst)
still apply. The archived [capacity review](../benches/performance-evidence.md)
excludes the interrupted observation run. The observer investigation,
mixed-load acceptance, final release pairing and cluster validation
remain open. See the [product roadmap](../../doc/source/develop/roadmap.rst)
for follow-up work.
