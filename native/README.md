# Takler native components

The scheduler migration starts from Takler `16e11efc9b09c70f59d56f4f0bb162095216852f`. This revision is the Python behavior reference, including the optional [summary receiver](summary/README.md). Keep the reference checkout separate from development builds. When comparing implementations, record the imported package path and revision rather than assuming that a sibling checkout points at the expected version.

The development branch is `rust-core`. Keep scheduling state transitions free of I/O. The Python service remains the default while the new backend is verified. The optional summary receiver must still work in a client-only installation.

Run repository commands from the root of the Takler checkout. Build artifacts, virtual environments, credentials and private scenario evidence stay out of version control.
