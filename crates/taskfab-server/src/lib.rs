//! A gRPC server for any `EngineApi`: TLS 1.3, authentication, roles, limits, and gRPC-Web
//! for browsers. It serves an `Arc<dyn EngineApi>` and never depends on the engine itself.

#![forbid(unsafe_code)]
