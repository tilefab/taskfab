//! taskfab: a task engine for backend applications. It runs tasks started by a scheduler
//! or by a request, keeps their history and logs, and lets any number of clients watch it
//! and act on it, in process or over gRPC.
//!
//! This facade re-exports `taskfab-api` (the types, errors and the `EngineApi` trait) and
//! `taskfab-core` (the engine), and the other crates behind the features `server`,
//! `client`, `mirror` and `console`. The default store is the in-memory one.
//!
//! ```
//! use std::time::Duration;
//!
//! use taskfab::{
//!     Engine, Output, RunContext, ScheduleSpec, TaskError, TaskHandler, TaskSpec, Trigger,
//! };
//!
//! struct Report;
//!
//! #[taskfab::async_trait]
//! impl TaskHandler for Report {
//!     async fn run(&self, _ctx: RunContext, _params: serde_json::Value) -> Result<Output, TaskError> {
//!         Ok(Output::summary("report sent"))
//!     }
//! }
//!
//! let engine = Engine::builder()
//!     .name("example")
//!     .task(TaskSpec::new("report", Report))
//!     .schedule(
//!         ScheduleSpec::new("report".try_into()?, Trigger::every(Duration::from_secs(3600)))
//!             .name("hourly-report".try_into()?),
//!     )
//!     .build()?;
//! // `engine.start().await` then runs it; `engine.api()` is the in-process `EngineApi`.
//! # let _ = engine;
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

#![forbid(unsafe_code)]

pub use taskfab_api::*;
pub use taskfab_core::*;

/// The state mirror (feature `mirror`).
#[cfg(feature = "mirror")]
pub use taskfab_mirror as mirror;

/// The gRPC server (feature `server`).
#[cfg(feature = "server")]
pub use taskfab_server as server;

/// The gRPC client (feature `client`).
#[cfg(feature = "client")]
pub use taskfab_client as client;

/// The terminal console (feature `console`).
#[cfg(feature = "console")]
pub use taskfab_console as console;
