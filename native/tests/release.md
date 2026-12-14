# Local package and restart matrix

This report covers the historical M5 pair. For service API 3 use the
[M12 upgrade and removal results](installations.md).

Linux x86-64 WSL, original Python scheduler `16e11efc9b09` and candidate `ad85bdbc0453`. The same pair is retained for rollback exercises. No upload, signing, index resolution test or remote deployment took place. Native wheels have interpreter-specific Linux tags. Windows, macOS, other architectures and other Python builds remain unverified.

The pure Python artifacts were `0.1.1.dev196+g16e11efc9` and `0.1.1.dev238+gad85bdbc0`. Their SHA-256 prefixes were `d8df79c9e392` and `08ec17a67d6d`. The pinned source archive used its explicit SCM version because it contains no Git metadata. All 14 complete wheel hashes are retained privately. These prefixes identify the local run and are unsuitable for integrity checks on their own.

| CPython | Old Summary | Candidate Summary | Candidate service | Successful service boots | Rejected before start |
| --- | --- | --- | --- | ---: | ---: |
| 3.11.15 | `3ebdbafbdd1b` | `b1382473b1f0` | `149684899a89` | 8 | 2 |
| 3.12.3 | `c9542f177dff` | `33784a1e2cd5` | `8a9e4fa0a961` | 8 | 2 |
| 3.13.12 | `09b2a9bc0fc3` | `d1102d7f89ba` | `396d6b0e1d14` | 8 | 2 |
| 3.14.3 | `e3e5f147bee3` | `fb36e81e68b1` | `2b2660e342f7` | 8 | 2 |

Each row used a clean environment and ten fresh, isolated Python processes. The original server loaded a three-node tree over loopback gRPC and halted manually. The next processes upgraded the application, restored the primary v3 checkpoint, verified the halt, queried the same ordered tree and checked the final save. The default service ran with old, new and absent Summary wheels. The opt-in service ran without Summary and twice with the new receiver. Returning to the default with both extensions installed selected Python. Each native read recorded one native page and zero fallbacks. Without Summary the Python client returned the complete tree.

With Rust requested, missing service code and an injected incompatible `SERVICE_API` each failed during server construction. The primary and backup hashes remained unchanged. The old and new Summary distributions both advertise `0.1.0`. We explicitly reinstalled the candidate wheel. Assign a new distribution version before publishing so a normal upgrade can distinguish the builds.

## Reproduce

For the original ten probes use the scripts at `539e0e99b1bb`.
Use a clean checkout, four installed interpreters, uv, a Rust toolchain, cached Python build tools and Cargo dependencies for both revisions. The first uncached runtime dependency install may access the configured registry. Choose a previously unused private path outside the checkout. Run the scripts from its repository root.

```bash
bash native/tools/release/build.sh "$PRIVATE"
sha256sum --check "$PRIVATE/SHA256SUMS"
for minor in 3.11 3.12 3.13 3.14; do
    bash native/tools/release/matrix.sh "$PRIVATE" "$minor"
done
```

The [build script](../tools/release/build.sh) collects the commands used for the artifacts. Building a later checkout produces a different candidate. [The matrix](../tools/release/matrix.sh) uses only local artifacts and cached runtime dependencies. [The probe](../tools/release/installed.py) imports the package from the installed prefix and runs with isolated import paths. Keep the resulting environments, console output and checkpoint directories private.
