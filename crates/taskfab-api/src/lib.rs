//! Shared types, errors and the `EngineApi` trait of taskfab.
//!
//! Both implementations of `EngineApi`, the engine in process and the network client,
//! are written against this crate, so that a view works the same over either.
//!
//! Every record implements `Clone`, `Debug`, `serde::Serialize` and `serde::Deserialize`;
//! its `serde` form is the versioned JSONL format of the console's journal: instants are
//! RFC 3339 strings, durations are strings in seconds (`"1.5s"`), 64-bit integers are
//! decimal strings and enums are written by name in `snake_case`.

#![forbid(unsafe_code)]

mod call;
mod cron;
mod engine_api;
mod error;
mod event;
mod ids;
mod info;
pub mod limits;
mod policy;
mod run;
mod schedule;
pub mod secrets;
mod serde_util;
pub mod text;

pub use async_trait;
pub use futures_core;
pub use jiff;
pub use serde_json;

pub use call::{
    ActorError, CallContext, Catalogue, Page, PageRequest, RunFilter, ShutdownMode, SubmitOptions,
    TaskEntry, TimeRange, check_actor, reserved_actors,
};
pub use cron::{CronError, validate_cron};
pub use engine_api::EngineApi;
pub use error::{ApiError, ApiResult, Violation};
pub use event::{
    Event, EventFilter, EventKind, EventPayload, EventStream, JSONL_VERSION, LogField, LogLevel,
    LogRecord, Snapshot, StreamItem,
};
pub use ids::{
    Cursor, EngineInstance, IdError, IdSuffix, RunId, ScheduleId, ScheduleName, ScheduleRef,
    TaskName,
};
pub use info::{Caller, EngineState, Info, Limits, capabilities};
pub use policy::{Backoff, ExecutionPolicy, OnInterrupted, RetryPolicy, bounds};
pub use run::{
    AttemptOutcome, AttemptRecord, Cancellation, Origin, Output, Priority, Progress, Run, RunState,
    RunSummary,
};
pub use schedule::{
    MisfirePolicy, OverlapPolicy, Schedule, ScheduleKind, ScheduleSpec, ScheduleState,
    ScheduleSummary, ScheduleUpdate, SkipReason, Trigger, TriggerOutcome, UTC,
};

/// The version of this crate, reported by engines in `Info::api_version`.
pub const API_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Reserved to `taskfab-core`: not part of the public API, and may change in any release.
#[doc(hidden)]
pub mod __unstable {
    pub use crate::cron::{CronExpr, ValueSet};
}
