# Changelog

Every release has an entry here. An entry always names: a change of the minimum supported
Rust version, a change of the protocol (its minor version), a migration of the
`SqliteStore` schema, and any breaking change.

## Unreleased

- The workspace: nine published crates and the unpublished `taskfab-tests`, one version for
  all, minimum supported Rust version 1.89 (rusqlite 0.41, which bundles a SQLite free of RUSTSEC-2026-0459, requires it).
- CI on Linux, macOS and Windows: tests, clippy, the MSRV build, rustfmt, `cargo deny`, and a
  check of the dependency tree (network-free crates, a single crypto provider).
- `taskfab-core`: the exclusive lock file of a persistent store (`flock` on Unix,
  `LockFileEx` on a byte range on Windows), internal for now.
