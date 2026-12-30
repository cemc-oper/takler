# Local installation matrix

The Python wheel supplies Flow definitions and the Python client. The
current full installation pairs it with one `takler-core-native==0.1.8`
wheel for the target ABI. Core exposes service API 10, summary API 1
and experimental embedded API 2.
Both extras use this same library. Explicit service construction is
required to start scheduling.

| Installation | Requirement | Initial summary | Local service |
| --- | --- | --- | --- |
| Base | `takler` | Python | Refused |
| Terminal | `takler[tui]` | Python | Refused |
| HTTP client | `takler[http]` | Python | Refused |
| Accelerated client | `takler[native]` | Combined | Available |
| Accelerated terminal | `takler[tui,native]` | Combined | Available |
| Server | `takler[server]` | Combined | Available |
| HTTP server | `takler[server,http]` | Combined | Available |
| All options | `takler[server,native,tui,http,log]` | Combined | Available |

The receiver column applies to the built-in initial query in a clean
environment. A customized model or transport may require Python. See
the [receiver contract](receiver-contract.md) and the
[offline installation guide](../../doc/source/operation/packages.rst).

## Build and verify

Use the [source checkout](../README.md#build-a-local-wheel-set) with
Git history, uv, Rust and the target interpreter. From the repository
root, select a new output directory for each interpreter.

```bash
py=$(uv python find --system 3.12)
dir=../wheels-312
"$py" scripts/build_wheels.py "$dir"
"$py" scripts/build_wheels.py "$dir" --verify
TAKLER_WHEEL_DIR="$dir" TAKLER_INSTALL_PYTHON="$py" bash scripts/check_install_matrix.sh
```

The matrix needs the two matching wheels. It checks entry points and
uninstall behavior, reads from a separate loopback service and tests
local startup or refusal. Set `TAKLER_DEPENDENCY_DIR` to the matching
trusted directory of third-party wheels for an offline run. Use
`--client-only` for both build and verification to produce just the
main wheel without Rust. Skip the full matrix for that build.

Verification compares wheel names, file digests and the local ABI and
platform to the selected manifest. Obtain trusted digests independently.
Use `--verify --legacy` for separate S4 and S5 three-package directories.
Keep each old service paired with its own binding, plugins and executor.

## S6 offline verification

Service commit `3533aa881dc8` provides the S6 wheels. Use a trusted
checkout with the [release verifier](../../scripts/check_offline_release.py)
and its [pins](s6-release.json). The verifier and documentation were
added after the release build. From the repository root set `MEDIA` to
the absolute release directory. Use a fresh private directory for each
run. The two commands below exercise an accelerated client installation.

```bash
py=$(uv python find --offline --system 3.14)
work=$(mktemp -d)
bash doc/examples/installation/install_offline.sh "$MEDIA" "$py" "$work/native" native
"$work/native/bin/python" -IB native/tools/reference/summary.py combined
```

The summary check requires one native page and zero fallbacks. Use
`client` and `python` respectively for the pure installation and read.
The operational guide also tests service refusal and a real remote read.
`--installed client` checks a base installation without Takler native
packages. `--installed native` checks the S6 client or service pair.
`--installed s5-service` checks the S5 pair and `--installed s5` checks
all three [S5 distributions](s5-release.md).

On WSL 2 with Linux x86-64 glibc, all eight clean combinations were
verified on CPython 3.11.15, 3.12.3, 3.13.12 and 3.14.3. Per interpreter
there were eleven independent transport reads, three expected local
service refusals and five protected restarts. The same four interpreters
also exercised upgrades, removal, rollback and broken installations.
A separate 3.14 build checked receiver cache invalidation.

A missing Core allows an older standalone receiver during migration.
With a discoverable Core the client uses its receiver or the strict
Python path. A service API failure prevents service creation even if
the receiver works. Missing receiver symbols can leave service startup
working while the installation fails the release check. Switch to a
fresh environment to correct either problem. Never uninstall the Core
from a live service to disable acceleration.

## Historical installation results

Local development build `0.1.1.dev408+gebac9474c.d20261214` included the
M16 packaging edits on top of `ebac9474c991`. Each row used the locked
runtime dependencies in fresh virtual environments. The historical
Python wheel was `0.1.1.dev196+g16e11efc9`. The
[upgrade script](../tools/release/matrix.sh) also used the earlier Core
wheel as a negative control.

| Linux x86-64 glibc, WSL 2 | Native tag | Install and remove | Upgrade probes |
| --- | --- | ---: | ---: |
| CPython 3.11.15 | cp311 | 6/6 | 14/14 |
| CPython 3.12.3 | cp312 | 6/6 | 14/14 |
| CPython 3.13.12 | cp313 | 6/6 | 14/14 |
| CPython 3.14.3 | cp314 | 6/6 | 14/14 |

The upgrade probes preserved the loaded Flow and manual halt across
restarts. They exercised the stale and missing binding, explicit backend
settings, Summary removal and reinstall, a mismatched receiver and Core
reinstall. A separate Python-only build on 3.11 omitted both extensions.
The same interpreter rejected a 3.14 native bundle and verified its
Python wheel with `--client-only`.

Linux ARM64, musl, macOS, native Windows, other Python implementations
and free-threaded builds remain untested. The Bash matrix assumes a
POSIX environment. This check covers local wheels and leaves portable
wheel distribution, hosted CI results and cluster integration open.

## Recovery checks with service API 10

The install probes decode a recovery request without loading the server
binding, check both recovery and cancellation CLI entry points and reject
a missing or mismatched binding. Each server variant restarts from its
own real final checkpoint. With authentication disabled a remote resume
must return flag 33. The local host sees a missing receipt source as an
unresolved problem. In the Linux smoke fixture the only task completed
in process, with no external executor. A complete, fenced empty journal
therefore permits a local confirmation followed by a separate resume.
Never substitute an empty journal for unavailable production records.

The historical v3 [process rehearsal](../tools/release/rehearse.py)
uses an isolated pre-native release and simulated child reports. The
new reader keeps the recovery hold even after a late completion. Its
periodic save keeps the waiting task queued. The legacy reader tests
file compatibility only. This fixture has no trusted executor inventory
and provides no authorization to transfer a live submission queue.
