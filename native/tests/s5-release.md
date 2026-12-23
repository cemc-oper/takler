# S5 installation and rollback reference

[The frozen index](s5-release.json) identifies the Linux x86-64 glibc
distribution set. It records the SHA-256 of the complete private bundle
index, source archive identities, binaries, locks, wheels and their
uncompressed shared objects. Keep those trusted originals read-only.
Check the index before verifying the files it lists. A checksum alone
does not establish the publisher's identity.

For each CPython 3.11–3.14 target, use the matching directory. The
`pure` entry is a separate main-wheel build. Check the interpreter ABI,
wheel bytes, installation prefix, package version and loaded extension
file against the same row. S5 pairs Core 0.1.5 (service API 10) with
the main wheel. The optional client receiver is a separate distribution
at 0.1.0 (receiver API 1). Core also exports API_VERSION 1, with no
receiver. The [S6 installation](installation-matrix.md) uses 0.1.6
for the combined binding.

On the reference host, all 43 archived files, 13 wheels and eight
extension payloads matched. A clean CPython 3.14 installation loaded
both libraries with the recorded digests. The rollback installation
also passed a protected restart and explicit recovery drill without
the optional receiver. Retain that environment separately. Before
transferring ownership, follow the [handoff procedure](../../doc/source/operation/handoff.rst).

The capacity sample used service 6ebc2581f5c3 from an editable tree.
Delivery 8fe4afcb84a7 forwards pending-start cancellation through the
owning LiveTree. The CPython 3.14 Core payload is unchanged. Recheck
those paths when replacing the binding. Keep the interrupted runs,
pre-readiness CAP-005 crash and WSL polling failures distinct from
the successful windows. The cause of the crash remains open.
