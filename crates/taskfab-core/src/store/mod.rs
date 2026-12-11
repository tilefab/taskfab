//! The store: where runs, schedules, logs and idempotency keys are kept.
//!
//! The trait is public, so that the builder takes either store, and sealed: the engine is
//! its only caller, and it may change in a minor version.

use std::time::Duration;

use async_trait::async_trait;
use jiff::Timestamp;
use taskfab_api::{
    IdSuffix, LogRecord, Run, RunFilter, RunId, RunSummary, ScheduleId, ScheduleSummary,
};

#[cfg(all(test, feature = "sqlite"))]
pub(crate) mod contract;
mod memory;
#[cfg(feature = "sqlite")]
mod sqlite;

pub use memory::MemoryStore;
#[cfg(feature = "sqlite")]
pub use sqlite::{
    DEFAULT_READ_CONNECTIONS, Durability, MAX_READ_CONNECTIONS, OpenError, SqliteOptions,
    SqliteStore,
};

pub(crate) mod sealed {
    pub trait Sealed {}
}

/// The kind of a store error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum StoreErrorKind {
    /// The store is busy, an I/O failed, the disk is full: retried.
    Transient,
    /// A row cannot be read: reported and skipped.
    Corrupt,
}

/// An error of the store.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("store error ({kind:?}): {message}")]
pub struct StoreError {
    /// Its kind.
    pub kind: StoreErrorKind,
    /// What failed.
    pub message: String,
}

impl StoreError {
    /// A transient error.
    pub fn transient(message: impl Into<String>) -> Self {
        Self {
            kind: StoreErrorKind::Transient,
            message: message.into(),
        }
    }

    /// A corrupt row.
    pub fn corrupt(message: impl Into<String>) -> Self {
        Self {
            kind: StoreErrorKind::Corrupt,
            message: message.into(),
        }
    }
}

/// An idempotency key kept with its run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct IdempotencyKey {
    pub(crate) actor: String,
    pub(crate) key: String,
    pub(crate) hash: u64,
    pub(crate) run: RunId,
    pub(crate) time: Timestamp,
}

/// A run as the store keeps it: its record with clear parameters, and its key.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredRun {
    pub(crate) run: Run,
    pub(crate) key: Option<IdempotencyKey>,
}

impl StoredRun {
    /// An estimate of the bytes the record takes.
    pub(crate) fn size(&self) -> usize {
        let run = &self.run;
        let text = |v: &serde_json::Value| v.to_string().len();
        512 + text(&run.params)
            + run.output.as_ref().map_or(0, |o| {
                o.summary.as_ref().map_or(0, String::len) + o.data.as_ref().map_or(0, text)
            })
            + run
                .attempts
                .iter()
                .map(|a| 64 + a.error.as_ref().map_or(0, String::len))
                .sum::<usize>()
    }
}

/// What `insert_run` did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Inserted {
    /// The run was stored.
    New,
    /// The actor already holds this key: nothing was stored.
    Existing {
        /// The run that holds the key.
        run: RunId,
        /// The hash of its parameters.
        hash: u64,
    },
}

/// A schedule as the store keeps it.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredSchedule {
    pub(crate) summary: ScheduleSummary,
    pub(crate) params: serde_json::Value,
}

/// A fire: the schedule's new state, and the runs it created.
#[derive(Debug, Clone)]
pub struct Fire {
    pub(crate) schedule: StoredSchedule,
    pub(crate) runs: Vec<StoredRun>,
}

/// A log line of one attempt.
#[derive(Debug, Clone)]
pub struct LogLine {
    pub(crate) run: RunId,
    pub(crate) record: LogRecord,
}

/// The retention limits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Retention {
    pub(crate) age: Duration,
    pub(crate) per_task: usize,
    pub(crate) log_age: Duration,
    pub(crate) key_window: Duration,
    pub(crate) max_keys: usize,
}

/// What `purge` removed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Purged {
    pub(crate) runs: usize,
    pub(crate) log_lines: usize,
    pub(crate) keys: usize,
}

/// What `load` reads at start.
#[derive(Debug, Clone, Default)]
pub struct Loaded {
    pub(crate) active: Vec<StoredRun>,
    pub(crate) finished: Vec<RunSummary>,
    pub(crate) schedules: Vec<StoredSchedule>,
}

/// A store of runs, schedules and logs. Sealed: `MemoryStore` and, with the feature
/// `sqlite`, `SqliteStore`.
#[async_trait]
pub trait Store: Send + Sync + std::fmt::Debug + 'static + sealed::Sealed {
    /// One consistent read of what recovery needs.
    async fn load(&self) -> Result<Loaded, StoreError>;
    /// Stores a new run and its key, all or nothing.
    async fn insert_run(&self, run: StoredRun) -> Result<Inserted, StoreError>;
    /// Stores one transition of a run.
    async fn record(&self, run: Run) -> Result<(), StoreError>;
    /// A run's full record.
    async fn get_run(&self, run: RunId) -> Result<Option<Run>, StoreError>;
    /// A page of summaries, newest first, after `after`.
    async fn list_runs(
        &self,
        filter: &RunFilter,
        suffix: Option<&IdSuffix>,
        after: Option<RunId>,
        limit: u32,
    ) -> Result<Vec<RunSummary>, StoreError>;
    /// Inserts or replaces a schedule.
    async fn save_schedule(&self, schedule: StoredSchedule) -> Result<(), StoreError>;
    /// Removes a schedule.
    async fn delete_schedule(&self, schedule: ScheduleId) -> Result<(), StoreError>;
    /// Stores a fire and the runs it created, all or nothing.
    async fn record_fire(&self, fire: Fire) -> Result<(), StoreError>;
    /// Appends log lines; returns once `read_logs` returns them.
    async fn append_logs(&self, lines: Vec<LogLine>) -> Result<(), StoreError>;
    /// The lines of one attempt after `after_line`.
    async fn read_logs(
        &self,
        run: RunId,
        attempt: u32,
        after_line: u64,
        max_lines: u32,
        max_bytes: usize,
    ) -> Result<Vec<LogRecord>, StoreError>;
    /// Removes what retention no longer keeps.
    async fn purge(&self, now: Timestamp, retention: &Retention) -> Result<Purged, StoreError>;
    /// Returns once every write before it is durable.
    async fn flush(&self) -> Result<(), StoreError>;
    /// Whether the store accepts writes again, during an outage.
    async fn probe(&self) -> Result<(), StoreError>;
    /// Whether what it holds survives a restart.
    fn is_persistent(&self) -> bool {
        false
    }
}
