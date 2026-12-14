# Rebuilding the last verified dual scheduler

The local merge `2466d28a50b0b7c091314ff51a6ad466258a33ff` contains
both the Python reference `16e11efc9b09` and all 201 commits through
`ff4c9053d8e7`. The merged tree is identical to that development tip.
The paired scenario checkout `b2495ed5b30f` installs the server extra.
Both Python entry points, extension and recovery checks passed on the
merged checkout (43 tests). The paired checkout passed EXE-001 on
Python/gRPC and QRY-001 on Go/HTTP.

## Independent reconstruction

Keep the reference in a private directory outside the working tree.
The [archived checksums](../benches/dual-core.sha256) are relative to
that directory. The bundle contains the complete merge history and
the version tag `v0.1.0`. Verify trusted bytes before using them.

```sh
git bundle verify /private/archive/dual.bundle
git clone -b main /private/archive/dual.bundle /private/replay/takler
cd /private/replay/takler
git rev-parse HEAD
uv lock --check
python scripts/build_wheels.py ../wheels
(cd ../wheels && sha256sum -c SHA256SUMS)
```

The same sources are available by checking out the full merge hash in
a fresh local clone with tags. Use the archived revision's
[isolated install steps](default-core.md#candidate). The original Linux
x86-64 CPython 3.14.3 build yielded Takler `0.1.1.dev398+g2466d28a5`,
Core `0.1.1` service API 3 and optional Summary `0.1.0` API 1. A rebuild
gets its own manifest. All 138 installed package files matched the
archived wheels and all 130 application Python sources matched the clone.

## Replay and recovery

In that clone, run the installed host against
`native/tests/python/test_{forecast_workflow,extension_workflow,selection,recovery,backup_rotation,shadow}.py`.
All 19 checks passed, including an explicit Python scheduler and the
default Rust service. The [chain](fixtures/chain.json) records the
pre-migration Python revision. The [27 scans](fixtures/shadow-scans.json)
supply clocks and outcomes for six cases. Together they reproduce the
original recorded 80 steps exactly, with ordinal identities. Run
`python -m pytest native/tests/python/test_shadow.py` in the current
tree to replay them without invoking a job.

Use the archived [release rehearsal](../tools/release/rehearse.py) and
[installation matrix](../tools/release/matrix.sh) from the merge, with
the two original Python wheels and the three rebuilt wheels arranged as
in [the installation checks](default-core.md#installation-and-recovery).
Only checkpoint format **3** is read and written. Keep each primary and
backup together. Use copies and isolated output roots for every replay.
A corrupt primary can select the backup. Two corrupt copies must leave
the originals intact and prevent startup. Restore starts halted. Check
any unrecorded effects externally before resume. Never commit secrets,
raw checkpoints or job logs.

All 15 installation probes and 26 worker handoffs passed. They covered
rollback before and after a write, crash, save failure after a newer
durable change, backup selection, refusal of two damaged copies and
both directions of the v3 exchange with the original Python build.
