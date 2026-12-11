//! Events, the subscription stream and snapshots.

use std::fmt;
use std::pin::Pin;

use futures_core::Stream;
use jiff::Timestamp;
use serde::{Deserialize, Serialize};

use crate::error::ApiError;
use crate::ids::{Cursor, EngineInstance, RunId, ScheduleId, TaskName};
use crate::info::{EngineState, Info};
use crate::run::{Progress, RunState, RunSummary};
use crate::schedule::{ScheduleSummary, SkipReason};

/// The version of the JSONL schema the `serde` form of [`Event`] follows.
pub const JSONL_VERSION: u32 = 1;

/// The level of a log record.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum LogLevel {
    /// Trace.
    Trace,
    /// Debug.
    Debug,
    /// Info, the default minimum.
    #[default]
    Info,
    /// Warn.
    Warn,
    /// Error.
    Error,
}

impl fmt::Display for LogLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Trace => "TRACE",
            Self::Debug => "DEBUG",
            Self::Info => "INFO",
            Self::Warn => "WARN",
            Self::Error => "ERROR",
        })
    }
}

/// A structured field of a log record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogField {
    /// Its name, at most 64 bytes.
    pub name: String,
    /// Its value as text.
    pub value: String,
}

/// One line of a run's logs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct LogRecord {
    /// The attempt that wrote it.
    pub attempt: u32,
    /// Its line number within the attempt, from 1.
    #[serde(with = "crate::serde_util::u64_string")]
    pub line: u64,
    /// Its level.
    pub level: LogLevel,
    /// Its target, at most 128 bytes.
    pub target: String,
    /// Its message, one line of at most 16 KiB.
    pub message: String,
    /// Its fields, at most 32.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fields: Vec<LogField>,
    /// When it was written.
    pub time: Timestamp,
}

impl LogRecord {
    /// A log record.
    pub fn new(
        attempt: u32,
        line: u64,
        level: LogLevel,
        target: impl Into<String>,
        message: impl Into<String>,
        fields: Vec<LogField>,
        time: Timestamp,
    ) -> Self {
        Self {
            attempt,
            line,
            level,
            target: target.into(),
            message: message.into(),
            fields,
            time,
        }
    }
}

/// The kind of an event's payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum EventKind {
    /// [`EventPayload::RunQueued`].
    RunQueued,
    /// [`EventPayload::RunStarted`].
    RunStarted,
    /// [`EventPayload::RunRetrying`].
    RunRetrying,
    /// [`EventPayload::RunFinished`].
    RunFinished,
    /// [`EventPayload::RunProgress`].
    RunProgress,
    /// [`EventPayload::RunLog`].
    RunLog,
    /// [`EventPayload::ScheduleChanged`].
    ScheduleChanged,
    /// [`EventPayload::ScheduleRemoved`].
    ScheduleRemoved,
    /// [`EventPayload::ScheduleFired`].
    ScheduleFired,
    /// [`EventPayload::EngineState`].
    EngineState,
}

impl EventKind {
    /// Every kind.
    pub const ALL: [Self; 10] = [
        Self::RunQueued,
        Self::RunStarted,
        Self::RunRetrying,
        Self::RunFinished,
        Self::RunProgress,
        Self::RunLog,
        Self::ScheduleChanged,
        Self::ScheduleRemoved,
        Self::ScheduleFired,
        Self::EngineState,
    ];

    /// Whether events of this kind are kept in the ring buffer and replayed.
    pub const fn is_state(self) -> bool {
        !matches!(self, Self::RunProgress | Self::RunLog)
    }
}

/// What an event says.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "payload", rename_all = "snake_case")]
#[non_exhaustive]
pub enum EventPayload {
    /// The run entered `Queued`.
    RunQueued {
        /// The run after the transition.
        run: RunSummary,
    },
    /// An attempt started.
    RunStarted {
        /// Its number.
        attempt: u32,
        /// The run after the transition.
        run: RunSummary,
    },
    /// The run waits before another attempt.
    RunRetrying {
        /// The attempt that failed.
        attempt: u32,
        /// When the run will be queued again.
        at: Timestamp,
        /// The error, cut to 256 bytes.
        error: String,
        /// The run after the transition.
        run: RunSummary,
    },
    /// The run reached a terminal state.
    RunFinished {
        /// Its final state.
        state: RunState,
        /// The summary of its output.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        output_summary: Option<String>,
        /// Its error, cut to 256 bytes.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
        /// The run after the transition.
        run: RunSummary,
    },
    /// Coalesced progress of a running run.
    RunProgress {
        /// The run.
        run_id: RunId,
        /// The progress.
        progress: Progress,
    },
    /// A log line of a run.
    RunLog {
        /// The run.
        run_id: RunId,
        /// The line.
        record: LogRecord,
    },
    /// A schedule was created or changed.
    ScheduleChanged {
        /// The schedule after the change.
        schedule: ScheduleSummary,
    },
    /// A schedule was removed.
    ScheduleRemoved {
        /// The removed schedule.
        schedule_id: ScheduleId,
    },
    /// A schedule fired, or a fire was skipped.
    ScheduleFired {
        /// The schedule.
        schedule_id: ScheduleId,
        /// The run it created; absent when skipped.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        run_id: Option<RunId>,
        /// Why it was skipped; absent when it created a run. Named `skipped` in the JSON
        /// Lines, as in the protocol.
        #[serde(rename = "skipped", default, skip_serializing_if = "Option::is_none")]
        skipped_reason: Option<SkipReason>,
        /// The schedule after the fire.
        summary: ScheduleSummary,
    },
    /// The engine changed state.
    EngineState {
        /// The new state.
        state: EngineState,
    },
}

impl EventPayload {
    /// The kind of this payload.
    pub const fn kind(&self) -> EventKind {
        match self {
            Self::RunQueued { .. } => EventKind::RunQueued,
            Self::RunStarted { .. } => EventKind::RunStarted,
            Self::RunRetrying { .. } => EventKind::RunRetrying,
            Self::RunFinished { .. } => EventKind::RunFinished,
            Self::RunProgress { .. } => EventKind::RunProgress,
            Self::RunLog { .. } => EventKind::RunLog,
            Self::ScheduleChanged { .. } => EventKind::ScheduleChanged,
            Self::ScheduleRemoved { .. } => EventKind::ScheduleRemoved,
            Self::ScheduleFired { .. } => EventKind::ScheduleFired,
            Self::EngineState { .. } => EventKind::EngineState,
        }
    }

    /// The run the payload concerns, if any.
    pub fn run_id(&self) -> Option<RunId> {
        match self {
            Self::RunQueued { run }
            | Self::RunStarted { run, .. }
            | Self::RunRetrying { run, .. }
            | Self::RunFinished { run, .. } => Some(run.id),
            Self::RunProgress { run_id, .. } | Self::RunLog { run_id, .. } => Some(*run_id),
            Self::ScheduleFired { run_id, .. } => *run_id,
            _ => None,
        }
    }

    /// The task the payload concerns, when the payload names it.
    pub fn task(&self) -> Option<&TaskName> {
        match self {
            Self::RunQueued { run }
            | Self::RunStarted { run, .. }
            | Self::RunRetrying { run, .. }
            | Self::RunFinished { run, .. } => Some(&run.task),
            Self::ScheduleChanged { schedule } => Some(&schedule.task),
            Self::ScheduleFired { summary, .. } => Some(&summary.task),
            _ => None,
        }
    }
}

/// A numbered change of the engine's state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Event {
    /// The version of the JSONL schema: always [`JSONL_VERSION`].
    #[serde(default = "jsonl_version")]
    pub v: u32,
    /// Its sequence number.
    #[serde(with = "crate::serde_util::u64_string")]
    pub seq: u64,
    /// The sequence number of the previous event of the same instance.
    #[serde(with = "crate::serde_util::u64_string")]
    pub prev_seq: u64,
    /// The engine instance.
    pub instance: EngineInstance,
    /// When it happened.
    pub time: Timestamp,
    /// What it says.
    #[serde(flatten)]
    pub payload: EventPayload,
}

fn jsonl_version() -> u32 {
    JSONL_VERSION
}

impl Event {
    /// An event.
    pub fn new(
        instance: EngineInstance,
        seq: u64,
        prev_seq: u64,
        time: Timestamp,
        payload: EventPayload,
    ) -> Self {
        Self {
            v: JSONL_VERSION,
            seq,
            prev_seq,
            instance,
            time,
            payload,
        }
    }

    /// The kind of its payload.
    pub const fn kind(&self) -> EventKind {
        self.payload.kind()
    }

    /// The cursor just after this event.
    pub const fn cursor(&self) -> Cursor {
        Cursor::new(self.instance, self.seq)
    }
}

/// What a subscription delivers.
#[derive(Debug, Clone, PartialEq)]
#[allow(
    clippy::large_enum_variant,
    reason = "events are nearly every item: boxing them would add an allocation to each"
)]
#[non_exhaustive]
pub enum StreamItem {
    /// An event.
    Event(Event),
    /// Sent after 15 s without a delivered event.
    Heartbeat {
        /// The last `seq` this subscription has examined.
        seq: u64,
        /// The `prev_seq` of that event.
        prev_seq: u64,
    },
    /// The subscriber fell behind: the last item of its stream.
    Lagged {
        /// The first `seq` it lost.
        missed_from_seq: u64,
    },
}

/// The stream `subscribe` returns.
pub type EventStream = Pin<Box<dyn Stream<Item = Result<StreamItem, ApiError>> + Send>>;

/// A subscription filter. Empty fields select everything; logs are excluded unless
/// `kinds` names [`EventKind::RunLog`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct EventFilter {
    /// The payload kinds; empty: every kind but logs.
    #[serde(default)]
    pub kinds: Vec<EventKind>,
    /// The tasks; empty: all.
    #[serde(default)]
    pub tasks: Vec<TaskName>,
    /// The runs; empty: all.
    #[serde(default)]
    pub runs: Vec<RunId>,
    /// The lowest log level delivered; absent: `Info`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_log_level: Option<LogLevel>,
}

impl EventFilter {
    /// Every event but logs.
    pub fn new() -> Self {
        Self::default()
    }

    /// Selects these kinds.
    pub fn kinds(mut self, kinds: impl IntoIterator<Item = EventKind>) -> Self {
        self.kinds = kinds.into_iter().collect();
        self
    }

    /// Selects these tasks.
    pub fn tasks(mut self, tasks: impl IntoIterator<Item = TaskName>) -> Self {
        self.tasks = tasks.into_iter().collect();
        self
    }

    /// Selects these runs.
    pub fn runs(mut self, runs: impl IntoIterator<Item = RunId>) -> Self {
        self.runs = runs.into_iter().collect();
        self
    }

    /// Sets the lowest log level delivered.
    pub fn min_log_level(mut self, level: LogLevel) -> Self {
        self.min_log_level = Some(level);
        self
    }

    /// Whether events of `kind` pass the filter.
    pub fn accepts_kind(&self, kind: EventKind) -> bool {
        if self.kinds.is_empty() {
            kind != EventKind::RunLog
        } else {
            self.kinds.contains(&kind)
        }
    }

    /// Whether `payload` passes the filter. `task` is the task of the run the payload
    /// concerns when the payload does not name it (progress and logs).
    pub fn accepts(&self, payload: &EventPayload, task: Option<&TaskName>) -> bool {
        if !self.accepts_kind(payload.kind()) {
            return false;
        }
        if !self.runs.is_empty() {
            match payload.run_id() {
                Some(run) if self.runs.contains(&run) => {}
                Some(_) => return false,
                // Schedule and engine events concern no run: a run filter keeps them only
                // when its kinds ask for them.
                None => {
                    if self.kinds.is_empty() {
                        return false;
                    }
                }
            }
        }
        if !self.tasks.is_empty() {
            match payload.task().or(task) {
                Some(t) if self.tasks.contains(t) => {}
                Some(_) => return false,
                None => {
                    if self.kinds.is_empty() {
                        return false;
                    }
                }
            }
        }
        if let EventPayload::RunLog { record, .. } = payload {
            return record.level >= self.min_log_level.unwrap_or_default();
        }
        true
    }
}

/// The state of an engine at one position of its event stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Snapshot {
    /// The engine's info.
    pub info: Info,
    /// The `Queued`, `Running` and `Retrying` runs.
    pub active_runs: Vec<RunSummary>,
    /// Every schedule.
    pub schedules: Vec<ScheduleSummary>,
    /// The last finished runs, newest first.
    pub finished_runs: Vec<RunSummary>,
    /// The position the snapshot is consistent with.
    pub cursor: Cursor,
}

impl Snapshot {
    /// A snapshot.
    pub fn new(
        info: Info,
        active_runs: Vec<RunSummary>,
        schedules: Vec<ScheduleSummary>,
        finished_runs: Vec<RunSummary>,
        cursor: Cursor,
    ) -> Self {
        Self {
            info,
            active_runs,
            schedules,
            finished_runs,
            cursor,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn engine_event() -> Event {
        Event::new(
            EngineInstance::from_bytes([7; 16]),
            12,
            11,
            Timestamp::UNIX_EPOCH,
            EventPayload::EngineState {
                state: EngineState::Degraded {
                    reason: "store".into(),
                },
            },
        )
    }

    #[test]
    fn events_use_the_jsonl_form() {
        let event = engine_event();
        let json = serde_json::to_value(&event).unwrap();
        assert_eq!(json["v"], 1);
        assert_eq!(json["kind"], "engine_state");
        assert_eq!(json["seq"], "12");
        assert_eq!(json["prev_seq"], "11");
        assert_eq!(json["time"], "1970-01-01T00:00:00Z");
        assert_eq!(json["payload"]["state"]["degraded"]["reason"], "store");
        let back: Event = serde_json::from_value(json).unwrap();
        assert_eq!(back, event);
    }

    #[test]
    fn logs_are_excluded_unless_asked_for() {
        let log = EventPayload::RunLog {
            run_id: RunId::from_bytes([1; 16]),
            record: LogRecord::new(
                1,
                1,
                LogLevel::Debug,
                "t",
                "m",
                Vec::new(),
                Timestamp::UNIX_EPOCH,
            ),
        };
        assert!(!EventFilter::new().accepts(&log, None));
        let logs = EventFilter::new().kinds([EventKind::RunLog]);
        assert!(
            !logs.accepts(&log, None),
            "debug is under the default level"
        );
        assert!(logs.min_log_level(LogLevel::Trace).accepts(&log, None));
    }

    #[test]
    fn a_run_filter_drops_other_runs_and_engine_events() {
        let filter = EventFilter::new().runs([RunId::from_bytes([1; 16])]);
        let progress = |id| EventPayload::RunProgress {
            run_id: RunId::from_bytes(id),
            progress: Progress::new(None, None, Timestamp::UNIX_EPOCH),
        };
        assert!(filter.accepts(&progress([1; 16]), None));
        assert!(!filter.accepts(&progress([2; 16]), None));
        assert!(!filter.accepts(&engine_event().payload, None));
    }

    #[test]
    fn only_progress_and_logs_are_live_only() {
        let live: Vec<_> = EventKind::ALL.iter().filter(|k| !k.is_state()).collect();
        assert_eq!(live, [&EventKind::RunProgress, &EventKind::RunLog]);
    }
}
