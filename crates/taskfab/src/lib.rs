//! taskfab: a task engine for backend applications. It runs tasks started by a scheduler
//! or by a request, keeps their history and logs, and lets any number of clients watch it
//! and act on it, in process or over gRPC.
//!
//! This facade re-exports `taskfab-api` and `taskfab-core`, and the other crates behind
//! the features `server`, `client`, `mirror` and `console`.

#![forbid(unsafe_code)]
