//! The errors of `EngineApi` calls.

use serde::{Deserialize, Serialize};

use crate::ids::{RunId, ScheduleId, ScheduleName};
use crate::run::RunState;

/// The result of an `EngineApi` call.
pub type ApiResult<T> = Result<T, ApiError>;

/// A parameter that does not satisfy its schema. Its message never holds a secret value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Violation {
    /// A JSON Pointer into the parameters (empty: the parameters as a whole).
    pub path: String,
    /// What is wrong.
    pub message: String,
}

impl Violation {
    /// A violation at `path`.
    pub fn new(path: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            message: message.into(),
        }
    }
}

impl std::fmt::Display for Violation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.path.is_empty() {
            f.write_str(&self.message)
        } else {
            write!(f, "{}: {}", self.path, self.message)
        }
    }
}

fn violations_text(violations: &[Violation]) -> String {
    violations
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("; ")
}

/// The error of an `EngineApi` call: a stable machine code ([`ApiError::code`]) and a
/// message ([`std::fmt::Display`]).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ApiError {
    /// The task is not in the catalogue.
    #[error("unknown task {task:?}")]
    UnknownTask {
        /// The task named by the call.
        task: String,
    },
    /// The parameters (or another argument) are not valid.
    #[error("invalid parameters: {}", violations_text(.violations))]
    InvalidParams {
        /// Every violation found.
        violations: Vec<Violation>,
    },
    /// The schedule is not valid.
    #[error("invalid schedule: {message}")]
    InvalidSchedule {
        /// What is wrong.
        message: String,
    },
    /// The queue of waiting runs is full.
    #[error("the queue of waiting runs is full")]
    QueueFull,
    /// A capacity limit of the engine was reached.
    #[error("limit reached: {limit}")]
    LimitReached {
        /// The limit and its value, such as `schedules (1000)`.
        limit: String,
    },
    /// The engine is shutting down or stopped.
    #[error("the engine is shutting down")]
    ShuttingDown,
    /// The idempotency key was already used with the same task and parameters.
    #[error("duplicate submission: run {run} has this idempotency key")]
    Duplicate {
        /// The run created with the key.
        run: RunId,
    },
    /// The idempotency key was already used with another task or other parameters.
    #[error("idempotency key conflict: run {run} has this key with another task or parameters")]
    IdempotencyConflict {
        /// The run created with the key.
        run: RunId,
    },
    /// The run or schedule does not exist.
    #[error("{target} not found")]
    NotFound {
        /// What was looked for, such as `run 0190…` or `schedule nightly`.
        target: String,
    },
    /// A schedule already has this name.
    #[error("a schedule named {name} already exists")]
    AlreadyExists {
        /// The name.
        name: ScheduleName,
    },
    /// The run is already finished.
    #[error("run {run} is already finished ({state:?})")]
    AlreadyFinished {
        /// The run.
        run: RunId,
        /// Its final state.
        state: RunState,
    },
    /// A code schedule can only be paused and resumed.
    #[error("schedule {schedule} is defined in code and cannot be changed")]
    ReadOnly {
        /// The schedule.
        schedule: ScheduleId,
    },
    /// `wait` timed out.
    #[error("timed out")]
    Timeout,
    /// The cursor is too old or of another instance: take a new snapshot.
    #[error("resynchronization required: take a new snapshot")]
    ResyncRequired,
    /// The engine cannot answer now; the call may be retried.
    #[error("unavailable: {message}")]
    Unavailable {
        /// Why.
        message: String,
    },
    /// The server refused the caller's identity (raised by a transport only).
    #[error("unauthenticated: {message}")]
    Unauthenticated {
        /// Why.
        message: String,
    },
    /// The caller's role does not allow the call (raised by a transport only).
    #[error("permission denied: {message}")]
    PermissionDenied {
        /// Why.
        message: String,
    },
    /// The server failed (raised by a transport only).
    #[error("internal error: {message}")]
    Internal {
        /// What failed.
        message: String,
    },
}

impl ApiError {
    /// The stable machine code: the variant's name in `snake_case`. A code is never renamed.
    pub const fn code(&self) -> &'static str {
        match self {
            Self::UnknownTask { .. } => "unknown_task",
            Self::InvalidParams { .. } => "invalid_params",
            Self::InvalidSchedule { .. } => "invalid_schedule",
            Self::QueueFull => "queue_full",
            Self::LimitReached { .. } => "limit_reached",
            Self::ShuttingDown => "shutting_down",
            Self::Duplicate { .. } => "duplicate",
            Self::IdempotencyConflict { .. } => "idempotency_conflict",
            Self::NotFound { .. } => "not_found",
            Self::AlreadyExists { .. } => "already_exists",
            Self::AlreadyFinished { .. } => "already_finished",
            Self::ReadOnly { .. } => "read_only",
            Self::Timeout => "timeout",
            Self::ResyncRequired => "resync_required",
            Self::Unavailable { .. } => "unavailable",
            Self::Unauthenticated { .. } => "unauthenticated",
            Self::PermissionDenied { .. } => "permission_denied",
            Self::Internal { .. } => "internal",
        }
    }

    /// Whether the call may succeed if made again: `Unavailable` only.
    pub const fn is_retryable(&self) -> bool {
        matches!(self, Self::Unavailable { .. })
    }

    /// `InvalidParams` with one violation.
    pub fn invalid_params(path: impl Into<String>, message: impl Into<String>) -> Self {
        Self::InvalidParams {
            violations: vec![Violation::new(path, message)],
        }
    }

    /// `NotFound` for a run.
    pub fn run_not_found(run: RunId) -> Self {
        Self::NotFound {
            target: format!("run {run}"),
        }
    }

    /// `NotFound` for a schedule.
    pub fn schedule_not_found(schedule: &crate::ScheduleRef) -> Self {
        Self::NotFound {
            target: format!("schedule {schedule}"),
        }
    }

    /// `Unavailable` with a message.
    pub fn unavailable(message: impl Into<String>) -> Self {
        Self::Unavailable {
            message: message.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_are_snake_case_names() {
        assert_eq!(ApiError::QueueFull.code(), "queue_full");
        assert_eq!(
            ApiError::IdempotencyConflict {
                run: RunId::from_bytes([0; 16])
            }
            .code(),
            "idempotency_conflict"
        );
        assert!(ApiError::unavailable("store").is_retryable());
        assert!(!ApiError::Timeout.is_retryable());
    }

    #[test]
    fn messages_list_the_violations() {
        let error = ApiError::InvalidParams {
            violations: vec![
                Violation::new("/day", "not a date"),
                Violation::new("", "missing property `a`"),
            ],
        };
        assert_eq!(
            error.to_string(),
            "invalid parameters: /day: not a date; missing property `a`"
        );
    }
}
