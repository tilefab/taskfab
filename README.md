# taskfab

taskfab is a Rust task engine meant to be the entry point of a backend application. It runs
tasks started by a scheduler (cron expressions, intervals, one-shot dates) or by a request,
keeps their history and logs, and lets any number of clients (a journal file, a terminal
console, a graphical application) watch it and act on it, in process or over gRPC.

**Status:** under construction. Nothing is published yet.

## Crates

| Crate | Role |
|---|---|
| `taskfab` | The facade: re-exports the API and the engine, the other crates behind features |
| `taskfab-api` | Shared types, errors and the `EngineApi` trait |
| `taskfab-core` | The engine: scheduler, executor, store, event bus |
| `taskfab-protocol` | The gRPC protocol: `.proto` files, generated code, conversions |
| `taskfab-server` | A gRPC server (TLS 1.3, authentication, roles, gRPC-Web) for any `EngineApi` |
| `taskfab-mirror` | A local mirror of an engine's state over any `EngineApi` |
| `taskfab-client` | A gRPC client implementing `EngineApi`, with reconnection |
| `taskfab-console` | A terminal console library over any `EngineApi` |
| `taskfab-console-bin` | The `taskfab-console` binary |
| `taskfab-tests` | End-to-end tests (not published) |

Dependencies only go downward. `taskfab-api`, `taskfab-core`, `taskfab-mirror` and
`taskfab-console` have no network dependency, and `taskfab-server` serves any `EngineApi`
without depending on the engine.

## Building

Rust 1.89 or later. The TLS stack (`rustls` with `aws-lc-rs`) needs a C compiler, and NASM
on Windows x86 and x86-64.

```sh
cargo check --workspace --all-targets
cargo test --workspace
cargo clippy --workspace --all-targets --all-features
cargo fmt --all --check
cargo deny check
scripts/check-dependency-tree.sh
```

## Licence

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT), at your option.
