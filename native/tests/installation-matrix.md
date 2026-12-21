# Local installation matrix

The Python wheel provides the client and Flow definitions. The server
requires the Core binding in the Python process. The optional Summary
receiver belongs to the client and has its own interface.

| Requested environment | Local packages | Additional dependencies |
| --- | --- | --- |
| Python client | `takler` | Base |
| Client with Summary | `takler`, `takler-summary-kernel` | Base |
| Terminal client | `takler[tui]` | Textual |
| Python server | `takler[server]` | `takler-core-native==0.1.5`, service API 10 |
| HTTP server and client | `takler[server,http]` | Core and HTTP extras |
| Python server and Summary client | `takler[server]`, `takler-summary-kernel` | Core and Summary API 1 |

## Build and verify

Use the [source checkout](../README.md#build-a-local-wheel-set) with
Git history, uv and a Python interpreter for the target machine. Run
from the repository root. Point `dir` at a new directory for each build.

```bash
py=$(uv python find --system 3.12)
dir=../wheels-312
"$py" scripts/build_wheels.py "$dir"
"$py" scripts/build_wheels.py "$dir" --verify
TAKLER_WHEEL_DIR="$dir" TAKLER_INSTALL_PYTHON="$py" bash scripts/check_install_matrix.sh
```

The last command needs all three packages. It creates temporary
environments for each combination, exercises the entry points, starts
loopback services for server installs, then removes the packages and checks
the imports and entry points again. To build just the Python wheel, pass
`--client-only` to both Python commands and skip the matrix. For Core
without Summary, pass `--without-summary` to both commands.

Use a trusted build directory. Verification checks the selected wheel
names, SHA-256 digests and the local interpreter, ABI and platform for
native builds. It does not authenticate a manifest or test compatibility
across different Linux distributions. The installer still checks its
own platform tags and Python version requirements. For a different
target, build a fresh set on that target. A Python-only client may reuse
the main wheel. If server creation reports a missing Core, check the
interpreter and platform in the error, then install the matching server
extra into that interpreter's environment.

## Results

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
