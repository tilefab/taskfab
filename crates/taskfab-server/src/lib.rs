//! A gRPC server for any `EngineApi`: TLS 1.3, authentication, roles, limits, and gRPC-Web
//! for browsers. It serves an `Arc<dyn EngineApi>` and never depends on the engine itself.

#![forbid(unsafe_code)]

pub mod audit;
pub mod auth;
mod conn;
mod error;
mod files;
mod limits;
mod server;
mod service;
mod tls;
#[cfg(feature = "web")]
mod web;

pub use audit::{AuditRecord, AuditSink, FileAuditSink};
pub use auth::roles::{Role, RoleMap};
pub use auth::tokens::{GeneratedToken, TokenStore, generate_token};
pub use auth::{CertField, Identity, Rpc};
pub use error::ServerError;
pub use limits::ServerLimits;
pub use server::{Server, ServerBuilder, ServerHandle};
pub use tls::{CertificateSource, PqPolicy, ServerCertificate, TlsConfig};
