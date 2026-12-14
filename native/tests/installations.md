# Installed upgrades and restarts

The [M12 release pair](revalidation.md#revised-pair) passed 64 isolated
process checks on Linux x86-64 WSL2. The default remained Python.
We verified the [14 wheel hashes](../benches/revised.sha256) before
starting. The scheduler upgraded from `0.1.1.dev196+g16e11efc9` to
`0.1.1.dev291+rf870fcc11724`. The revised Core provides service API 3.
The older [M5 Core](release.md) appears only in a negative check.

| Interpreter | Service boots | Native Summary | Python Summary | Rejected before start |
| --- | ---: | ---: | ---: | ---: |
| 3.11.15 | 12 | 8 | 4 | 4 |
| 3.12.3 | 12 | 8 | 4 | 4 |
| 3.13.12 | 12 | 8 | 4 | 4 |
| 3.14.3 | 12 | 8 | 4 | 4 |

## Evidence per interpreter

The [installation driver](../tools/release/matrix.sh) created a fresh
environment for each interpreter. Every [probe](../tools/release/installed.py)
ran with `-IB`, assertions enabled and imports from the installed prefix.
Both dependency checks passed. Each boot ran the Python server on loopback.
Its predecessor had already shut down. Probe counts below sum to 16.

| Application and selection | Count | Expected and observed |
| --- | ---: | --- |
| Original Python with original Summary | 1 | Load a Flow and task via gRPC, request a manual halt and write v3 on shutdown |
| Upgraded, default Python | 6 | Read with the old and new receivers, after Summary removal, with stale Core, with both current extensions, and after Core removal |
| Upgraded, explicit Rust | 5 | Read without Summary, twice with both extensions, once with a mismatched Summary and once after reinstalling Core |
| Explicit Rust without Core | 2 | Reject before installation and after uninstallation |
| Explicit Rust with stale Core | 1 | Reject the installed service API 1 wheel |
| Explicit Rust with wrong API constant | 1 | Reject an injected API mismatch on the actual API 3 wheel |

All eleven successful restarts recovered the primary and preserved
the manual halt and ordered three-node view. Each selected Rust
service verified `takler_core_native.LiveCore`. Every successful boot
wrote a v3 checkpoint. Each native receiver returned one native page
and zero fallback pages. The four Python reads included three with
Summary absent and one with an injected `API_VERSION=-1` in the
installed Summary package. No native receiver was created in these
four reads. Rust remained selected in both of its Python-reader cases.

All four negative checks required the expected Core error during
server construction, a closed listener and identical SHA-256 values
for both existing checkpoint files. No command could be accepted in
these processes. After reinstallation, the final processes verified
service API 3 and receiver API 1. Evidence directories had mode 0700.
Both final v3 files had mode 0600.

## Reproduction

Use the trusted local release directories on the [frozen host](../benches/candidate.md).
From the scheduler checkout, verify both private manifests and run
the matrix for each minor version.

```bash
sha256sum --check "$PRIVATE/SHA256SUMS"
sha256sum --check "$LEGACY/SHA256SUMS"
for minor in 3.11 3.12 3.13 3.14; do
    bash native/tools/release/matrix.sh "$PRIVATE" "$minor" "$LEGACY"
done
```

The third argument supplies the previous Core wheels under
`MINOR/candidate/`. Omitting it skips the actual stale Core rejection
and the default boot with that wheel. Their hashes are listed below.

| CPython | API 1 Core wheel SHA-256 |
| --- | --- |
| 3.11 | `149684899a89bd90221a890a6305b85f0cb844e9b1a542fbf95cda7954b19bcc` |
| 3.12 | `8a9e4fa0a961aa9be724deff1b5341e531d7fe2feb0e05a80b418cdfb59b06d9` |
| 3.13 | `396d6b0e1d14305f605f84433d4450dba574504d6cbebc0bb14e4acd908b9b45` |
| 3.14 | `2b2660e342f7dcc7b633c6d7c179b99e391b121b98ce94a1aa6ec3678be57606` |

These are local installations. Core and Summary each retained
distribution version `0.1.0` across the tested builds. The driver
uses explicit wheel paths and reinstalls the extensions. Assign distinct
release versions and test normal resolver upgrades before publishing.
Other architectures, platforms, package indexes and signing remain
unverified.
