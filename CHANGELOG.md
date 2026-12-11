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
- `taskfab-core` (feature `sqlite`, on by default in `taskfab`): `SqliteStore`, a persistent
  store in one SQLite file in WAL mode, with `SqliteOptions` (durability, read connections).
  Its schema is at version 1; later versions migrate it forward at open, and a database
  written by a newer version is refused (`OpenError::SchemaTooNew`). One engine per database:
  a second one gets `OpenError::StoreLocked`, and the lock is released when its holder dies.
  The lock file now reports its holder's process id when it can read it.
- The engine with `SqliteStore`: recovery after a crash, the queue order and queue timeouts
  across a restart, and retention (runs with their idempotency keys, logs by their own age)
  are tested on SQLite, and both stores pass the same store contract.
- `taskfab-protocol`: protocol version **1.0**, package `taskfab.v1`, in
  `proto/taskfab/v1/engine.proto`, with the Rust code generated from it (checked in, and
  checked against the `.proto` file by a test), the conversions to and from the
  `taskfab-api` types, the engine errors as gRPC statuses (`google.rpc.ErrorInfo` with the
  stable code, `google.rpc.BadRequest` for the violations), and the cutting of a snapshot
  into chunks. Round-trip property tests, fuzz targets (`fuzz/`, nightly) and `buf lint` and
  `buf breaking` in CI.
- `taskfab-api`: `limits::EARLIEST_TIME` (year 1) and `limits::LONGEST_DURATION` (the
  maximum of a protobuf duration). The engine refuses an instant before year 1 or a longer
  duration where it enters: `not_before` and the time range of a run filter
  (`InvalidParams`), the period, start and jitter of a schedule (`InvalidSchedule`), the
  durations of an execution policy (`InvalidSetting` at `build()`). `RunSummary::new`.
