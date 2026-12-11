//! The fixed bounds of the API types, and the defaults of the engine's limits.
//!
//! The engine's configurable limits are set on its builder; these constants are their
//! defaults and maximums, and the bounds that are part of the types themselves.

use std::time::Duration;

use jiff::Timestamp;

/// The earliest instant the API exchanges: 0001-01-01T00:00:00Z, the earliest a
/// `google.protobuf.Timestamp` holds (TRANSPORT §3.2). The latest is `Timestamp::MAX`.
pub const EARLIEST_TIME: Timestamp = Timestamp::constant(-62_135_596_800, 0);
/// The longest duration the API exchanges: the maximum of a `google.protobuf.Duration`.
pub const LONGEST_DURATION: Duration = Duration::new(315_576_000_000, 999_999_999);

/// Whether `t` is within the range of instants the API exchanges.
pub fn time_in_range(t: Timestamp) -> bool {
    t >= EARLIEST_TIME
}

/// Whether `d` is within the range of durations the API exchanges.
pub fn duration_in_range(d: Duration) -> bool {
    d <= LONGEST_DURATION
}

/// Output summary, progress message, `RunRetrying` and `RunSummary` errors, cancellation
/// reason: 256 bytes of UTF-8.
pub const SHORT_TEXT_BYTES: usize = 256;
/// An actor: 256 bytes.
pub const ACTOR_BYTES: usize = 256;
/// The error message of an attempt: 4 KiB.
pub const ATTEMPT_ERROR_BYTES: usize = 4 * 1024;
/// A cron expression: 256 bytes.
pub const CRON_EXPRESSION_BYTES: usize = 256;
/// A time zone name: 64 bytes.
pub const TIME_ZONE_BYTES: usize = 64;
/// An idempotency key: 128 bytes.
pub const IDEMPOTENCY_KEY_BYTES: usize = 128;
/// A log line: 16 KiB.
pub const LOG_LINE_BYTES: usize = 16 * 1024;
/// The target of a log record: 128 bytes.
pub const LOG_TARGET_BYTES: usize = 128;
/// The fields of a log record: 32.
pub const LOG_FIELDS: usize = 32;
/// The name of a log field: 64 bytes.
pub const LOG_FIELD_NAME_BYTES: usize = 64;
/// All the values of the fields of a log record together: 4 KiB.
pub const LOG_FIELD_VALUES_BYTES: usize = 4 * 1024;
/// The shortest `Interval` period: 1 s.
pub const MIN_INTERVAL: Duration = Duration::from_secs(1);
/// The largest `FireAll { max }`: 100.
pub const MAX_FIRE_ALL: u32 = 100;
/// The next fire times a schedule exposes: 5.
pub const NEXT_FIRES: usize = 5;
/// How far ahead a `not_before` may be: 366 days.
pub const MAX_NOT_BEFORE: Duration = Duration::from_secs(366 * 24 * 3600);
/// The description of a task: 4 KiB.
pub const TASK_DESCRIPTION_BYTES: usize = 4 * 1024;
/// The parameter schema of a task: 64 KiB.
pub const TASK_SCHEMA_BYTES: usize = 64 * 1024;
/// The tags of a task: 16.
pub const TASK_TAGS: usize = 16;
/// A tag: 64 bytes.
pub const TASK_TAG_BYTES: usize = 64;
/// The whole catalogue: 2 MiB.
pub const CATALOGUE_BYTES: usize = 2 * 1024 * 1024;

/// Defaults of the engine's configurable limits.
pub mod defaults {
    use std::time::Duration;

    /// Waiting runs (`Queued` and `Retrying`).
    pub const WAITING_RUNS: u32 = 10_000;
    /// The size of the parameters, in bytes.
    pub const PARAMS_BYTES: usize = 64 * 1024;
    /// The size of the output data, in bytes.
    pub const OUTPUT_DATA_BYTES: usize = 256 * 1024;
    /// Progress events per run: at most one per this period.
    pub const PROGRESS_PERIOD: Duration = Duration::from_millis(250);
    /// The ring buffer of state events.
    pub const RING_BUFFER_EVENTS: usize = 10_000;
    /// The events of one subscriber queue.
    pub const SUBSCRIBER_QUEUE_EVENTS: usize = 1_024;
    /// The bytes of one subscriber queue.
    pub const SUBSCRIBER_QUEUE_BYTES: usize = 4 * 1024 * 1024;
    /// The bytes of all subscriber queues together.
    pub const SUBSCRIBER_QUEUES_TOTAL_BYTES: usize = 128 * 1024 * 1024;
    /// Subscribers.
    pub const SUBSCRIBERS: usize = 256;
    /// Subscribers reserved for in-process callers.
    pub const RESERVED_LOCAL_SUBSCRIBERS: usize = 16;
    /// A heartbeat is sent after this long without a delivered event.
    pub const HEARTBEAT: Duration = Duration::from_secs(15);
    /// The finished runs of a snapshot.
    pub const SNAPSHOT_FINISHED_RUNS: u32 = 50;
    /// The most finished runs of a snapshot.
    pub const SNAPSHOT_FINISHED_RUNS_MAX: u32 = 1_000;
    /// Log lines per attempt.
    pub const LOG_LINES_PER_ATTEMPT: u64 = 10_000;
    /// Log bytes per attempt.
    pub const LOG_BYTES_PER_ATTEMPT: usize = 10 * 1024 * 1024;
    /// The log memory of a `MemoryStore`.
    pub const MEMORY_STORE_LOG_BYTES: usize = 64 * 1024 * 1024;
    /// The finished runs of a `MemoryStore`, counted on their records.
    pub const MEMORY_STORE_FINISHED_BYTES: usize = 128 * 1024 * 1024;
    /// Schedules, runtime and code.
    pub const SCHEDULES: usize = 1_000;
    /// The clock tolerance.
    pub const CLOCK_TOLERANCE: Duration = Duration::from_secs(2);
    /// The misfire grace.
    pub const MISFIRE_GRACE: Duration = Duration::from_secs(60);
    /// The longest sleep of the scheduler.
    pub const SCHEDULER_SLEEP_STEP: Duration = Duration::from_secs(60);
    /// How long an idempotency key is kept.
    pub const IDEMPOTENCY_WINDOW: Duration = Duration::from_secs(24 * 3600);
    /// How many idempotency keys are kept.
    pub const IDEMPOTENCY_KEYS: usize = 100_000;
    /// The retention of finished runs, by age.
    pub const RETENTION_AGE: Duration = Duration::from_secs(30 * 24 * 3600);
    /// The retention of finished runs, per task.
    pub const RETENTION_PER_TASK: usize = 1_000;
    /// The retention of logs.
    pub const LOG_RETENTION: Duration = Duration::from_secs(7 * 24 * 3600);
    /// The items of a `list_runs` page.
    pub const RUN_PAGE_SIZE: u32 = 500;
    /// The lines of a `run_logs` page.
    pub const LOG_PAGE_LINES: u32 = 1_000;
    /// The text of a `run_logs` page.
    pub const LOG_PAGE_BYTES: usize = 1024 * 1024;
    /// Transitions held in the journal during a store outage.
    pub const OUTAGE_JOURNAL_TRANSITIONS: usize = 10_000;
    /// Bytes held in the journal during a store outage.
    pub const OUTAGE_JOURNAL_BYTES: usize = 64 * 1024 * 1024;
    /// Log lines held during a store outage.
    pub const OUTAGE_LOG_LINES: usize = 100_000;
    /// Bytes of log lines held during a store outage.
    pub const OUTAGE_LOG_BYTES: usize = 64 * 1024 * 1024;
    /// The maximum of either byte limit of a store outage.
    pub const OUTAGE_BYTES_MAX: usize = 1024 * 1024 * 1024;
}
