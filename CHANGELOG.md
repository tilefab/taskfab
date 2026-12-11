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
- `taskfab-server`: a gRPC server for any `EngineApi`, on TCP with TLS 1.3 only (the hybrid
  post-quantum group X25519MLKEM768 first; `PqPolicy::Require` refuses a classical key
  exchange), plaintext loopback for tests, a Unix socket (mode `0600`, peer identified by
  uid) and in-process connections. Identities from a client certificate (common name, DNS or
  URI name), a bearer token (`tokens.toml`, hashed, with expiry; `generate_token`) or a uid;
  roles observer, operator and admin from `roles.toml`, optionally restricted to tasks by name
  or tag; `reload_auth` swaps both files atomically and ends the streams of a revoked or
  expired token. Each listener is checked at `build()` for the authentication it needs.
  Limits per identity (connections, concurrent calls, subscriptions, submission rate) and per
  page (runs, log lines, 1 MiB of log text), secrets masked in every answer and redacted from
  errors, and an audit of mutating calls and refusals (aggregated per minute) to an
  `AuditSink`, such as `FileAuditSink`. gRPC-Web and CORS on the same endpoint (feature
  `web`, on by default).
- `taskfab-server`: a connection idle for `ServerLimits::idle_timeout` (10 minutes by default)
  is closed; a connection with a call or a stream open is never idle. The server certificate
  comes from a `CertificateSource`, read at each handshake, so that a renewed certificate is
  served without a restart; `ServerCertificate::from_pem` and `from_pem_files` refuse a key
  that does not match its certificate, and `TlsConfig::from_source` takes the source. The
  calls still running when the grace of a shutdown ends are cut.
- `taskfab-server`: the errors in the trigger of `CreateSchedule` and `UpdateSchedule` are
  answered `InvalidSchedule`, as the engine answers them (`InvalidParams` for the
  parameters).
- `taskfab-protocol`: `request::build`, the request message of each call from the
  `taskfab-api` values.
- `taskfab-client`: `Client`, an `EngineApi` over gRPC, so that a remote engine is used as a
  local one. Endpoints `https://`, `http://` (loopback only), `unix:` and in-process; TLS 1.3
  with the same post-quantum policy as the server, the system roots or a given CA, an
  optional client certificate, and a bearer token from a private file (read again once when
  the server refuses it, for a rotation) or from an environment variable
  (`ClientError::TokenEnv` when it is unset). The client connects lazily, checks the
  server's major protocol version (`ConnectionErrorKind::Incompatible`), reports its
  `ConnectionState`, and reconnects in the background with a backoff from 0.5 to 30
  seconds; an untrusted server certificate or a refused identity fails it until
  `reconnect`. Reads are retried at most 5 times on `Unavailable`, never on
  `ShuttingDown`; a submission without an idempotency key gets one from the client, so that
  it is retried without running twice; a wait is resumed with its remaining time across a
  reconnection. A snapshot is read again whole if its stream is cut, and a subscription ends
  with its connection.
- `taskfab`: the `server` and `client` features re-export `taskfab-server` and
  `taskfab-client`.
- The engine conformance suite (`taskfab_core::testing::conformance`) passes through the
  network, with a client and a server over a real connection; its cases may each set their
  own time limit.
- `taskfab-console`: plain mode, `Console::plain(api, writer, PlainOptions)`, the journal
  of an engine into any writer (a file, a pipe), from a dedicated subscription: in text (the
  console's lines, with the time in RFC 3339) or in JSON Lines (`PlainFormat::Jsonl`), with
  the runs' logs at a chosen level. It starts with a `start` record (the engine's info and
  the snapshot's cursor), writes every gap with its cursors (`lagged`, `resync`), never a
  heartbeat, and ends when the engine stops, with the first write error, or after an
  `error` record (`PlainError`; a failed connection writes `code: "connection"` and its
  kind). JSON Lines write the characters a terminal could act on (C1 controls, DEL,
  bidirectional formatting) as `\uXXXX` escapes. The JSON Schema of version 1 is
  `crates/taskfab-console/schema/jsonl-v1.schema.json`, checked by tests with golden files.
- `taskfab-api`: in the JSON Lines, the field `skipped_reason` of `schedule_fired` is named
  `skipped`, as in the protocol; a `taskfab-protocol` test checks that every event kind and
  payload field has the same name in both.
- `taskfab-console`: one-shot mode, `Console::command(api, words, CommandOptions)`, runs one
  command given as words and returns its exit code: 0 success, 1 the run failed, timed out or
  was cancelled, 2 a usage error (including a confirmation needed without `--yes`), 3 not
  allowed (refused by the engine, or locally by the caller's roles, without a call), 4
  unavailable, 5 the run was interrupted or lost by an engine restarted without a persistent
  store, 6 `--timeout` reached, 130 Ctrl+C (the followed run goes on). With
  `CommandOutput::Json`, results and errors are JSON objects on stdout; in text, errors go to
  stderr. A secret parameter is given as `key=env:VARIABLE`.
- `taskfab-console`: following a run's logs (`run --follow`, `logs -f`) no longer sends a
  line number as a page token, which the engine refused when the stream had to be read
  again.
- `taskfab-console-bin`: the `taskfab-console` binary. With a command after the options it
  runs it once and exits with its code; without one it opens the interactive console on a
  terminal, or writes the engine's journal to stdout without a terminal or with `--plain`
  (`--format text|jsonl`, `--logs <level>`). The engine is reached through
  `taskfab-client` (feature `remote`, on by default): `--endpoint`, `--ca`, `--cert` and
  `--key`, `--token-file` or `--token-env`, `--pq-key-exchange`, or a profile of
  `config.toml` in the console's configuration directory (`--profile`, `--config`), whose
  values the command line overrides. A path starting with `~/` is the home directory, and
  nothing else is expanded. The history is kept per profile. A wrong command line or
  configuration exits with code 2; `PlainError::exit_code` gives the code of a journal that
  stopped on an error.
