//! Shared types, errors and the `EngineApi` trait of taskfab.
//!
//! Both implementations of `EngineApi`, the engine in process and the network client,
//! are written against this crate, so that a view works the same over either.

#![forbid(unsafe_code)]
