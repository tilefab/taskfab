//! The errors of the engine API as gRPC statuses, and back (TRANSPORT §4, CLIENT §2.2).
//!
//! A status made from an [`ApiError`] carries a `google.rpc.ErrorInfo` in its details:
//! `domain` is [`DOMAIN`], `reason` the error's stable code ([`ApiError::code`]) and
//! `metadata` the error's fields, so that a client rebuilds the same error. An
//! `InvalidParams` error also carries a `google.rpc.BadRequest`, one field violation per
//! violation. A status without an `ErrorInfo` of this domain comes from the server or the
//! transport, and maps to an error by its code alone.

use std::collections::HashMap;

use taskfab_api::{ApiError, RunState, Violation};
use tonic::{Code, Status};
use tonic_types::{ErrorDetails, StatusExt};

use crate::convert::{FromProto, ToProto};
use crate::pb;

/// The `domain` of the `ErrorInfo` of every engine error.
pub const DOMAIN: &str = "taskfab";

/// The message of an `Internal` error: its details stay in the server's log.
pub const INTERNAL_MESSAGE: &str = "internal error";

/// The gRPC code of an engine error.
pub fn code_of(error: &ApiError) -> Code {
    match error {
        ApiError::UnknownTask { .. } | ApiError::NotFound { .. } => Code::NotFound,
        ApiError::InvalidParams { .. } | ApiError::InvalidSchedule { .. } => Code::InvalidArgument,
        ApiError::Duplicate { .. }
        | ApiError::IdempotencyConflict { .. }
        | ApiError::AlreadyExists { .. } => Code::AlreadyExists,
        ApiError::AlreadyFinished { .. } | ApiError::ReadOnly { .. } => Code::FailedPrecondition,
        ApiError::QueueFull | ApiError::LimitReached { .. } => Code::ResourceExhausted,
        ApiError::ShuttingDown | ApiError::Unavailable { .. } => Code::Unavailable,
        ApiError::ResyncRequired => Code::OutOfRange,
        ApiError::Timeout => Code::DeadlineExceeded,
        ApiError::Unauthenticated { .. } => Code::Unauthenticated,
        ApiError::PermissionDenied { .. } => Code::PermissionDenied,
        _ => Code::Internal,
    }
}

/// The status of an engine error. An `Internal` error carries no detail: the caller logs
/// it before.
pub fn to_status(error: &ApiError) -> Status {
    let mut metadata = HashMap::new();
    let mut put = |key: &str, value: String| {
        metadata.insert(key.to_owned(), value);
    };
    let mut message = error.to_string();
    let mut violations: &[Violation] = &[];
    match error {
        ApiError::UnknownTask { task } => put("task", task.clone()),
        ApiError::InvalidParams { violations: v } => violations = v,
        ApiError::InvalidSchedule { message } => put("message", message.clone()),
        ApiError::LimitReached { limit } => put("limit", limit.clone()),
        ApiError::Duplicate { run } | ApiError::IdempotencyConflict { run } => {
            put("run", run.to_string());
        }
        ApiError::NotFound { target } => put("target", target.clone()),
        ApiError::AlreadyExists { name } => put("name", name.to_string()),
        ApiError::AlreadyFinished { run, state } => {
            put("run", run.to_string());
            put("state", state_name(*state).to_owned());
        }
        ApiError::ReadOnly { schedule } => put("schedule", schedule.to_string()),
        ApiError::Unavailable { message }
        | ApiError::Unauthenticated { message }
        | ApiError::PermissionDenied { message } => put("message", message.clone()),
        ApiError::Internal { .. } => message = INTERNAL_MESSAGE.to_owned(),
        _ => {}
    }
    let mut details = ErrorDetails::with_error_info(error.code(), DOMAIN, metadata);
    for v in violations {
        details.add_bad_request_violation(v.path.clone(), v.message.clone());
    }
    Status::with_error_details(code_of(error), message, details)
}

/// The engine error of a status, by the code of its `ErrorInfo`; a status without one is
/// mapped by its gRPC code (CLIENT §2.2): `UNAUTHENTICATED` to `Unauthenticated`,
/// `PERMISSION_DENIED` to `PermissionDenied`, a server limit (`RESOURCE_EXHAUSTED`) and a
/// transport error (`UNAVAILABLE`, `DEADLINE_EXCEEDED`, `CANCELLED`) to `Unavailable`,
/// anything else to `Internal`.
pub fn from_status(status: &Status) -> ApiError {
    let details = status.get_error_details();
    let info = details.error_info().filter(|info| info.domain == DOMAIN);
    let Some(info) = info else {
        return without_code(status);
    };
    let meta = |key: &str| info.metadata.get(key).cloned().unwrap_or_default();
    let run = || meta("run").parse();
    let message = status.message().to_owned();
    let error = match info.reason.as_str() {
        "unknown_task" => Some(ApiError::UnknownTask { task: meta("task") }),
        "invalid_params" => Some(ApiError::InvalidParams {
            violations: details
                .bad_request()
                .map(|b| {
                    b.field_violations
                        .iter()
                        .map(|v| Violation::new(v.field.clone(), v.description.clone()))
                        .collect()
                })
                .unwrap_or_default(),
        }),
        "invalid_schedule" => Some(ApiError::InvalidSchedule {
            message: meta("message"),
        }),
        "queue_full" => Some(ApiError::QueueFull),
        "limit_reached" => Some(ApiError::LimitReached {
            limit: meta("limit"),
        }),
        "shutting_down" => Some(ApiError::ShuttingDown),
        "duplicate" => run().ok().map(|run| ApiError::Duplicate { run }),
        "idempotency_conflict" => run().ok().map(|run| ApiError::IdempotencyConflict { run }),
        "not_found" => Some(ApiError::NotFound {
            target: meta("target"),
        }),
        "already_exists" => meta("name")
            .parse()
            .ok()
            .map(|name| ApiError::AlreadyExists { name }),
        "already_finished" => match (run(), state_from_name(&meta("state"))) {
            (Ok(run), Some(state)) => Some(ApiError::AlreadyFinished { run, state }),
            _ => None,
        },
        "read_only" => meta("schedule")
            .parse()
            .ok()
            .map(|schedule| ApiError::ReadOnly { schedule }),
        "timeout" => Some(ApiError::Timeout),
        "resync_required" => Some(ApiError::ResyncRequired),
        "unavailable" => Some(ApiError::Unavailable {
            message: meta("message"),
        }),
        "unauthenticated" => Some(ApiError::Unauthenticated {
            message: meta("message"),
        }),
        "permission_denied" => Some(ApiError::PermissionDenied {
            message: meta("message"),
        }),
        "internal" => Some(ApiError::Internal { message }),
        _ => None,
    };
    error.unwrap_or_else(|| ApiError::Internal {
        message: format!(
            "the server sent an error the client does not know: {} ({})",
            info.reason,
            status.message()
        ),
    })
}

/// The error of a status that carries no engine code.
fn without_code(status: &Status) -> ApiError {
    let message = status.message().to_owned();
    match status.code() {
        Code::Unauthenticated => ApiError::Unauthenticated { message },
        Code::PermissionDenied => ApiError::PermissionDenied { message },
        Code::ResourceExhausted | Code::Unavailable | Code::DeadlineExceeded | Code::Cancelled => {
            ApiError::Unavailable { message }
        }
        _ => ApiError::Internal { message },
    }
}

/// The name of a run state in an error's metadata: the protocol enum's name.
fn state_name(state: RunState) -> &'static str {
    state.to_proto().as_str_name()
}

fn state_from_name(name: &str) -> Option<RunState> {
    let value = pb::RunState::from_str_name(name)?;
    RunState::from_proto(value.into()).ok()
}
