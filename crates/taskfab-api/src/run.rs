//! Runs: their states, attempts, outputs and the two forms of their record.

use jiff::Timestamp;
use serde::{Deserialize, Serialize};

use crate::ids::{RunId, ScheduleId, TaskName};
use crate::limits;
use crate::text::clean_text;

/// The state of a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RunState {
    /// Waiting for a slot, its `not_before` or the run it follows.
    Queued,
    /// An attempt is in progress.
    Running,
    /// Waiting for the backoff before another attempt.
    Retrying,
    /// The last attempt succeeded.
    Succeeded,
    /// The run failed for good.
    Failed,
    /// The run was cancelled.
    Cancelled,
    /// The last attempt timed out.
    TimedOut,
    /// An attempt was interrupted by a shutdown or a crash, and the run ends there.
    Interrupted,
}

impl RunState {
    /// Whether the run never leaves this state.
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Cancelled | Self::TimedOut | Self::Interrupted
        )
    }

    /// Whether the run is waiting or running (`Queued`, `Running`, `Retrying`).
    pub const fn is_active(self) -> bool {
        !self.is_terminal()
    }
}

/// The outcome of one attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum AttemptOutcome {
    /// The handler returned an output.
    Succeeded,
    /// A retryable error.
    Retryable,
    /// A permanent error.
    Permanent,
    /// The handler panicked: never retried.
    Panicked,
    /// The attempt was cancelled.
    Cancelled,
    /// The attempt timed out.
    TimedOut,
    /// A shutdown or a crash interrupted the attempt.
    Interrupted,
    /// The output data was over its size limit: never retried.
    OutputTooLarge,
    /// The output could not be serialized: never retried.
    InvalidOutput,
}

/// Where a run comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Origin {
    /// A `submit` call (or a task's `ctx.submit`).
    Request,
    /// A fire of a schedule, manual fires included.
    Schedule(ScheduleId),
}

/// The priority of a run: a strict order in the queue.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum Priority {
    /// Starts after every `Normal` and `High` run.
    Low,
    /// The default.
    #[default]
    Normal,
    /// Starts before every `Normal` and `Low` run.
    High,
}

/// What a task returns.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Output {
    /// A short summary shown in lists ("3 files, 12 MB"); at most 256 bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    /// Structured result returned to the requester; bounded in size.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<serde_json::Value>,
}

impl Output {
    /// An empty output.
    pub fn new() -> Self {
        Self::default()
    }

    /// An output with only a summary.
    pub fn summary(summary: impl Into<String>) -> Self {
        Self {
            summary: Some(summary.into()),
            data: None,
        }
    }

    /// An output with only data.
    pub fn data(data: serde_json::Value) -> Self {
        Self {
            summary: None,
            data: Some(data),
        }
    }

    /// Sets the summary.
    pub fn with_summary(mut self, summary: impl Into<String>) -> Self {
        self.summary = Some(summary.into());
        self
    }

    /// Sets the data.
    pub fn with_data(mut self, data: serde_json::Value) -> Self {
        self.data = Some(data);
        self
    }
}

/// A progress report of a running run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Progress {
    /// Within `[0, 1]`; absent: no fraction (a spinner).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fraction: Option<f32>,
    /// At most 256 bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// When it was reported.
    pub time: Timestamp,
}

impl Progress {
    /// A progress report, made valid: a fraction outside `[0, 1]` is clamped to it, NaN is
    /// taken as no fraction, and the message is cleaned and cut to 256 bytes.
    pub fn new(fraction: Option<f32>, message: Option<String>, time: Timestamp) -> Self {
        Self {
            fraction: fraction.filter(|f| !f.is_nan()).map(|f| f.clamp(0.0, 1.0)),
            message: message.map(|m| clean_text(&m, limits::SHORT_TEXT_BYTES)),
            time,
        }
    }
}

/// The record of one attempt.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct AttemptRecord {
    /// The attempt number, from 1, never reused.
    pub number: u32,
    /// When it started.
    pub started: Timestamp,
    /// When it ended; absent while it runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended: Option<Timestamp>,
    /// Its outcome; absent while it runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<AttemptOutcome>,
    /// Its error message, at most 4 KiB.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// False for an attempt interrupted by a shutdown that did not count.
    pub consumed: bool,
    /// True when the attempt's task did not end once aborted.
    pub abandoned: bool,
}

impl AttemptRecord {
    /// The record of an attempt that has just started.
    pub fn started(number: u32, started: Timestamp) -> Self {
        Self {
            number,
            started,
            ended: None,
            outcome: None,
            error: None,
            consumed: true,
            abandoned: false,
        }
    }
}

/// Who cancelled a run, why and when.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Cancellation {
    /// The actor that asked for it.
    pub actor: String,
    /// The reason given, at most 256 bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// When it was asked for.
    pub time: Timestamp,
}

impl Cancellation {
    /// A cancellation by `actor`; the reason is cleaned and cut to 256 bytes.
    pub fn new(actor: impl Into<String>, reason: Option<String>, time: Timestamp) -> Self {
        Self {
            actor: actor.into(),
            reason: reason.map(|r| clean_text(&r, limits::SHORT_TEXT_BYTES)),
            time,
        }
    }

    /// The error message of a run that ended with this cancellation.
    pub fn message(&self) -> String {
        match &self.reason {
            Some(reason) => format!("cancelled by {}: {reason}", self.actor),
            None => format!("cancelled by {}", self.actor),
        }
    }
}

/// The full record of a run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Run {
    /// Its id.
    pub id: RunId,
    /// Its task.
    pub task: TaskName,
    /// Its parameters, secrets masked.
    pub params: serde_json::Value,
    /// The actor that created it.
    pub actor: String,
    /// Where it comes from.
    pub origin: Origin,
    /// Its priority.
    pub priority: Priority,
    /// Its state.
    pub state: RunState,
    /// When it was created.
    pub created: Timestamp,
    /// When its first attempt started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started: Option<Timestamp>,
    /// When it reached a terminal state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished: Option<Timestamp>,
    /// When it last entered `Queued`: its place in the queue.
    pub queued_at: Timestamp,
    /// The time before which it is not eligible.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_before: Option<Timestamp>,
    /// The run it waits for under `overlap = Queue`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<RunId>,
    /// The number of its latest attempt; 0 before the first.
    pub attempt: u32,
    /// The attempts the retry policy counts.
    pub consumed_attempts: u32,
    /// Its attempts, oldest first.
    pub attempts: Vec<AttemptRecord>,
    /// Its output, once it succeeded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<Output>,
    /// Its last progress report, while it is active.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress: Option<Progress>,
    /// Its cancellation, once it ended `Cancelled`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancellation: Option<Cancellation>,
    /// Its final error message (for `Failed`, `TimedOut`, `Interrupted`), at most 4 KiB.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl Run {
    /// A new run, `Queued` since `created`, before its first attempt.
    pub fn queued(
        id: RunId,
        task: TaskName,
        params: serde_json::Value,
        actor: impl Into<String>,
        origin: Origin,
        priority: Priority,
        created: Timestamp,
    ) -> Self {
        Self {
            id,
            task,
            params,
            actor: actor.into(),
            origin,
            priority,
            state: RunState::Queued,
            created,
            started: None,
            finished: None,
            queued_at: created,
            not_before: None,
            after: None,
            attempt: 0,
            consumed_attempts: 0,
            attempts: Vec::new(),
            output: None,
            progress: None,
            cancellation: None,
            error: None,
        }
    }

    /// The light form of the run.
    pub fn summary(&self) -> RunSummary {
        let error = match (&self.cancellation, &self.error) {
            (Some(cancellation), _) if self.state == RunState::Cancelled => {
                Some(cancellation.message())
            }
            (_, Some(error)) => Some(error.clone()),
            _ => None,
        }
        .map(|e| crate::text::truncate_utf8(&e, limits::SHORT_TEXT_BYTES).to_owned());
        RunSummary {
            id: self.id,
            task: self.task.clone(),
            actor: self.actor.clone(),
            origin: self.origin,
            priority: self.priority,
            state: self.state,
            attempt: self.attempt,
            consumed_attempts: self.consumed_attempts,
            created: self.created,
            started: self.started,
            finished: self.finished,
            not_before: self.not_before,
            after: self.after,
            output_summary: self.output.as_ref().and_then(|o| o.summary.clone()),
            progress: if self.state.is_active() {
                self.progress.clone()
            } else {
                None
            },
            error,
        }
    }
}

/// The light form of a run, used by lists, snapshots and events: no parameters and no
/// output data.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct RunSummary {
    /// Its id.
    pub id: RunId,
    /// Its task.
    pub task: TaskName,
    /// The actor that created it.
    pub actor: String,
    /// Where it comes from.
    pub origin: Origin,
    /// Its priority.
    pub priority: Priority,
    /// Its state.
    pub state: RunState,
    /// The number of its latest attempt; 0 before the first.
    pub attempt: u32,
    /// The attempts the retry policy counts.
    pub consumed_attempts: u32,
    /// When it was created.
    pub created: Timestamp,
    /// When its first attempt started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started: Option<Timestamp>,
    /// When it reached a terminal state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished: Option<Timestamp>,
    /// The time before which it is not eligible.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_before: Option<Timestamp>,
    /// The run it waits for under `overlap = Queue`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<RunId>,
    /// The summary of its output, at most 256 bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_summary: Option<String>,
    /// Its last progress report, while it is active.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress: Option<Progress>,
    /// Its final error message, cut to 256 bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl RunSummary {
    /// The summary of a run in `state`, before its first attempt; the other fields are set
    /// afterwards. Used by a transport that rebuilds a summary from its message.
    pub fn new(
        id: RunId,
        task: TaskName,
        actor: impl Into<String>,
        origin: Origin,
        priority: Priority,
        state: RunState,
        created: Timestamp,
    ) -> Self {
        Self {
            id,
            task,
            actor: actor.into(),
            origin,
            priority,
            state,
            attempt: 0,
            consumed_attempts: 0,
            created,
            started: None,
            finished: None,
            not_before: None,
            after: None,
            output_summary: None,
            progress: None,
            error: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn progress_is_made_valid() {
        let time = Timestamp::UNIX_EPOCH;
        assert_eq!(Progress::new(Some(f32::NAN), None, time).fraction, None);
        assert_eq!(Progress::new(Some(2.0), None, time).fraction, Some(1.0));
        assert_eq!(
            Progress::new(Some(f32::NEG_INFINITY), None, time).fraction,
            Some(0.0)
        );
        let long = "é".repeat(200);
        let message = Progress::new(None, Some(long), time).message.unwrap();
        assert_eq!(message.len(), 256);
    }

    #[test]
    fn cancellation_message_names_the_actor() {
        let time = Timestamp::UNIX_EPOCH;
        assert_eq!(
            Cancellation::new("token:alice", None, time).message(),
            "cancelled by token:alice"
        );
        assert_eq!(
            Cancellation::new("engine", Some("queue timeout".into()), time).message(),
            "cancelled by engine: queue timeout"
        );
    }

    #[test]
    fn states_are_written_in_snake_case() {
        assert_eq!(
            serde_json::to_value(RunState::TimedOut).unwrap(),
            "timed_out"
        );
        let origin = Origin::Schedule(crate::ScheduleId::from_bytes([1; 16]));
        let json = serde_json::to_value(origin).unwrap();
        assert!(json.get("schedule").is_some());
    }
}
