//! The taskfab engine: scheduler, executor, store and event bus.
//!
//! ```no_run
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! use taskfab_core::{Engine, TaskSpec, TaskError, RunContext};
//!
//! async fn hello(_ctx: RunContext, name: String) -> Result<String, TaskError> {
//!     Ok(format!("hello {name}"))
//! }
//!
//! let engine = Engine::builder()
//!     .name("demo")
//!     .task(TaskSpec::typed("hello", |ctx, p: HelloParams| hello(ctx, p.name)))
//!     .build()?;
//! engine.start().await?;
//! # #[derive(serde::Deserialize, schemars::JsonSchema)] struct HelloParams { name: String }
//! # Ok(()) }
//! ```

#![deny(unsafe_code)]

// Unsafe code is allowed only in the Windows modules that call `windows-sys`.

mod bus;
mod catalogue;
mod clock;
mod engine;
mod executor;
// The lock of a persistent store; `SqliteStore` will use it, and it is tested now on every
// platform.
#[cfg_attr(not(test), allow(dead_code))]
mod lock_file;
mod logs;
mod process;
mod store;
mod task;
mod triggers;

#[cfg(any(test, feature = "testing"))]
pub mod testing;

/// The attribute that implements [`TaskHandler`] (`async_trait`).
pub use async_trait::async_trait;
pub use clock::{Clock, SystemClock};
pub use engine::{BuildError, Engine, EngineBuilder, StartError};
pub use logs::EngineLayer;
pub use process::{ExitOutcome, InheritEnv, ProcessSpec};
pub use store::{
    Fire, Inserted, Loaded, LogLine, MemoryStore, Purged, Retention, Store, StoreError,
    StoreErrorKind, StoredRun, StoredSchedule,
};
pub use task::{RunContext, TaskError, TaskHandler, TaskSpec};
pub use taskfab_api::Output;

/// `schemars`, for the bounds of `TaskSpec::typed` and `params_schema`.
pub use schemars;
