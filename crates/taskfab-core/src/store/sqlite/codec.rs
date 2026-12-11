//! The store's own representation of runs, schedules and log records (OVERVIEW D85).
//!
//! The tables never hold the `serde` form of the `taskfab-api` types, which belongs to the
//! JSONL contract: each type has a private form here, with short field names and stable
//! codes for its enums, so that a change of one never breaks the other. A row that cannot
//! be decoded is a corrupt row (§8.1): the caller reports and skips it.

use std::str::FromStr;
use std::time::Duration;

use jiff::Timestamp;
use jiff::civil::DateTime;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use taskfab_api::{
    AttemptOutcome, AttemptRecord, Cancellation, LogField, LogLevel, LogRecord, MisfirePolicy,
    Origin, OverlapPolicy, Priority, Run, RunId, RunState, ScheduleId, ScheduleKind, ScheduleName,
    ScheduleState, ScheduleSummary, TaskName, Trigger,
};

use crate::store::{StoreError, StoredSchedule};

/// An encoding or decoding failure: the row is corrupt, or a value cannot be stored.
pub(super) fn corrupt(what: impl std::fmt::Display) -> StoreError {
    StoreError::corrupt(what.to_string())
}

macro_rules! codes {
    ($name:ident, $from:ident, $ty:ty, { $($variant:path => $code:literal),+ $(,)? }) => {
        pub(super) fn $name(value: $ty) -> Result<&'static str, StoreError> {
            #[allow(unreachable_patterns, reason = "the API enums are non-exhaustive")]
            match value {
                $($variant => Ok($code),)+
                _ => Err(corrupt(format!("{value:?} has no stored code"))),
            }
        }

        pub(super) fn $from(code: &str) -> Result<$ty, StoreError> {
            match code {
                $($code => Ok($variant),)+
                _ => Err(corrupt(format!("unknown code {code:?}"))),
            }
        }
    };
}

codes!(state_code, state_from, RunState, {
    RunState::Queued => "queued",
    RunState::Running => "running",
    RunState::Retrying => "retrying",
    RunState::Succeeded => "succeeded",
    RunState::Failed => "failed",
    RunState::Cancelled => "cancelled",
    RunState::TimedOut => "timed_out",
    RunState::Interrupted => "interrupted",
});

codes!(priority_code, priority_from, Priority, {
    Priority::Low => "low",
    Priority::Normal => "normal",
    Priority::High => "high",
});

codes!(outcome_code, outcome_from, AttemptOutcome, {
    AttemptOutcome::Succeeded => "succeeded",
    AttemptOutcome::Retryable => "retryable",
    AttemptOutcome::Permanent => "permanent",
    AttemptOutcome::Panicked => "panicked",
    AttemptOutcome::Cancelled => "cancelled",
    AttemptOutcome::TimedOut => "timed_out",
    AttemptOutcome::Interrupted => "interrupted",
    AttemptOutcome::OutputTooLarge => "output_too_large",
    AttemptOutcome::InvalidOutput => "invalid_output",
});

codes!(level_code, level_from, LogLevel, {
    LogLevel::Trace => "trace",
    LogLevel::Debug => "debug",
    LogLevel::Info => "info",
    LogLevel::Warn => "warn",
    LogLevel::Error => "error",
});

codes!(kind_code, kind_from, ScheduleKind, {
    ScheduleKind::Code => "code",
    ScheduleKind::Runtime => "runtime",
});

codes!(schedule_state_code, schedule_state_from, ScheduleState, {
    ScheduleState::Active => "active",
    ScheduleState::Paused => "paused",
    ScheduleState::Completed => "completed",
    ScheduleState::Invalid => "invalid",
});

codes!(overlap_code, overlap_from, OverlapPolicy, {
    OverlapPolicy::Skip => "skip",
    OverlapPolicy::Queue => "queue",
    OverlapPolicy::Allow => "allow",
});

/// A duration as whole seconds and nanoseconds.
type Span = (u64, u32);

fn span(d: Duration) -> Span {
    (d.as_secs(), d.subsec_nanos())
}

fn duration((secs, nanos): Span) -> Duration {
    Duration::new(secs, nanos)
}

fn task(name: String) -> Result<TaskName, StoreError> {
    TaskName::try_from(name).map_err(|e| corrupt(format!("task name: {e}")))
}

/// An id as 32 hexadecimal digits.
fn run_id(hex: &str) -> Result<RunId, StoreError> {
    RunId::from_str(hex).map_err(|e| corrupt(format!("run id: {e}")))
}

/// An id read from a 16-byte blob.
pub(super) fn id_bytes(blob: &[u8]) -> Result<[u8; 16], StoreError> {
    <[u8; 16]>::try_from(blob).map_err(|_| corrupt(format!("an id of {} bytes", blob.len())))
}

/// The indexed short form of a run id: its last 4 bytes, the last 8 hexadecimal digits.
pub(super) fn short_form(id: &RunId) -> i64 {
    let b = id.as_bytes();
    i64::from(u32::from_be_bytes([b[12], b[13], b[14], b[15]]))
}

/// A time as the microseconds of an indexed column (the exact time is in the row's body).
pub(super) fn micros(t: Timestamp) -> i64 {
    t.as_microsecond()
}

/// The idempotency hash as the bits of an SQLite integer.
pub(super) fn hash_to_sql(hash: u64) -> i64 {
    i64::from_ne_bytes(hash.to_ne_bytes())
}

pub(super) fn hash_from_sql(value: i64) -> u64 {
    u64::from_ne_bytes(value.to_ne_bytes())
}

// ---------------------------------------------------------------------------------------
// Runs: the head (what a summary needs) and the detail (parameters, attempts, output data).

#[derive(Serialize, Deserialize)]
struct CancellationForm {
    a: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    r: Option<String>,
    t: Timestamp,
}

#[derive(Serialize, Deserialize)]
struct HeadForm {
    /// The actor.
    a: String,
    /// The priority code.
    p: String,
    created: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    started: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    finished: Option<Timestamp>,
    queued: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    not_before: Option<Timestamp>,
    /// The run waited for, as hexadecimal digits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    after: Option<String>,
    attempt: u32,
    consumed: u32,
    /// Whether the run has an output (it may have neither summary nor data).
    #[serde(default)]
    output: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cancel: Option<CancellationForm>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct AttemptForm {
    n: u32,
    s: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    e: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    o: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    err: Option<String>,
    c: bool,
    #[serde(default)]
    ab: bool,
}

#[derive(Serialize, Deserialize)]
struct DetailForm {
    params: Value,
    attempts: Vec<AttemptForm>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    data: Option<Value>,
}

/// The columns of a run's row.
pub(super) struct RunRow {
    pub(super) id: [u8; 16],
    pub(super) short: i64,
    pub(super) task: String,
    pub(super) state: &'static str,
    pub(super) active: bool,
    pub(super) origin: Option<[u8; 16]>,
    pub(super) created: i64,
    /// For a finished run, when it finished (its creation when it has no end time).
    pub(super) finished: Option<i64>,
    pub(super) head: String,
    pub(super) detail: String,
}

fn json<T: Serialize>(value: &T) -> Result<String, StoreError> {
    serde_json::to_string(value).map_err(|e| corrupt(format!("cannot encode: {e}")))
}

fn parse<'a, T: Deserialize<'a>>(text: &'a str, what: &str) -> Result<T, StoreError> {
    serde_json::from_str(text).map_err(|e| corrupt(format!("{what}: {e}")))
}

/// The row of `run`. Its progress is not stored (ENGINE §5).
pub(super) fn encode_run(run: &Run) -> Result<RunRow, StoreError> {
    let head = HeadForm {
        a: run.actor.clone(),
        p: priority_code(run.priority)?.to_owned(),
        created: run.created,
        started: run.started,
        finished: run.finished,
        queued: run.queued_at,
        not_before: run.not_before,
        after: run.after.map(|id| id.hex()),
        attempt: run.attempt,
        consumed: run.consumed_attempts,
        output: run.output.is_some(),
        summary: run.output.as_ref().and_then(|o| o.summary.clone()),
        cancel: run.cancellation.as_ref().map(|c| CancellationForm {
            a: c.actor.clone(),
            r: c.reason.clone(),
            t: c.time,
        }),
        error: run.error.clone(),
    };
    let attempts = run
        .attempts
        .iter()
        .map(|a| {
            Ok(AttemptForm {
                n: a.number,
                s: a.started,
                e: a.ended,
                o: a.outcome.map(outcome_code).transpose()?.map(str::to_owned),
                err: a.error.clone(),
                c: a.consumed,
                ab: a.abandoned,
            })
        })
        .collect::<Result<_, StoreError>>()?;
    let detail = DetailForm {
        params: run.params.clone(),
        attempts,
        data: run.output.as_ref().and_then(|o| o.data.clone()),
    };
    let active = run.state.is_active();
    Ok(RunRow {
        id: *run.id.as_bytes(),
        short: short_form(&run.id),
        task: run.task.as_str().to_owned(),
        state: state_code(run.state)?,
        active,
        origin: match run.origin {
            Origin::Request => None,
            Origin::Schedule(id) => Some(*id.as_bytes()),
        },
        created: micros(run.created),
        finished: (!active).then(|| micros(run.finished.unwrap_or(run.created))),
        head: json(&head)?,
        detail: json(&detail)?,
    })
}

/// A run from the columns of its row; without `detail`, its parameters are `null` and it has
/// no attempt records nor output data (enough for a summary).
pub(super) fn decode_run(
    id: &[u8],
    task_name: String,
    state: &str,
    origin: Option<&[u8]>,
    head: &str,
    detail: Option<&str>,
) -> Result<Run, StoreError> {
    let id = RunId::from_bytes(id_bytes(id)?);
    let head: HeadForm = parse(head, "run head")?;
    let origin = match origin {
        None => Origin::Request,
        Some(blob) => Origin::Schedule(ScheduleId::from_bytes(id_bytes(blob)?)),
    };
    let mut run = Run::queued(
        id,
        task(task_name)?,
        Value::Null,
        head.a,
        origin,
        priority_from(&head.p)?,
        head.created,
    );
    run.state = state_from(state)?;
    run.started = head.started;
    run.finished = head.finished;
    run.queued_at = head.queued;
    run.not_before = head.not_before;
    run.after = head.after.as_deref().map(run_id).transpose()?;
    run.attempt = head.attempt;
    run.consumed_attempts = head.consumed;
    run.cancellation = head.cancel.map(|c| Cancellation::new(c.a, c.r, c.t));
    run.error = head.error;
    let mut data = None;
    if let Some(detail) = detail {
        let detail: DetailForm = parse(detail, "run detail")?;
        run.params = detail.params;
        data = detail.data;
        run.attempts = detail
            .attempts
            .into_iter()
            .map(|a| {
                let mut record = AttemptRecord::started(a.n, a.s);
                record.ended = a.e;
                record.outcome = a.o.as_deref().map(outcome_from).transpose()?;
                record.error = a.err;
                record.consumed = a.c;
                record.abandoned = a.ab;
                Ok(record)
            })
            .collect::<Result<_, StoreError>>()?;
    }
    if head.output {
        let mut output = taskfab_api::Output::new();
        output.summary = head.summary;
        output.data = data;
        run.output = Some(output);
    }
    Ok(run)
}

// ---------------------------------------------------------------------------------------
// Schedules.

#[derive(Serialize, Deserialize)]
#[serde(tag = "k")]
enum TriggerForm {
    #[serde(rename = "cron")]
    Cron { e: String, z: String },
    #[serde(rename = "interval")]
    Interval {
        p: Span,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        s: Option<Timestamp>,
    },
    #[serde(rename = "once")]
    Once { t: DateTime, z: String },
}

#[derive(Serialize, Deserialize)]
struct ScheduleForm {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    kind: String,
    task: String,
    trigger: TriggerForm,
    /// `skip`, `fire_once`, or the maximum of `fire_all`.
    misfire: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    misfire_max: Option<u32>,
    overlap: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    jitter: Option<Span>,
    enabled: bool,
    state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_fire: Option<Timestamp>,
    #[serde(default)]
    next_fires: Vec<Timestamp>,
    created: Timestamp,
    created_by: String,
    updated: Timestamp,
    updated_by: String,
    params: Value,
}

/// The body of a schedule's row.
pub(super) fn encode_schedule(schedule: &StoredSchedule) -> Result<String, StoreError> {
    let s = &schedule.summary;
    let trigger = match &s.trigger {
        Trigger::Cron {
            expression,
            time_zone,
        } => TriggerForm::Cron {
            e: expression.clone(),
            z: time_zone.clone(),
        },
        Trigger::Interval { period, start } => TriggerForm::Interval {
            p: span(*period),
            s: *start,
        },
        Trigger::Once {
            local_time,
            time_zone,
        } => TriggerForm::Once {
            t: *local_time,
            z: time_zone.clone(),
        },
        other => return Err(corrupt(format!("{other:?} has no stored form"))),
    };
    let (misfire, misfire_max) = match s.misfire {
        MisfirePolicy::Skip => ("skip", None),
        MisfirePolicy::FireOnce => ("fire_once", None),
        MisfirePolicy::FireAll { max } => ("fire_all", Some(max)),
        other => return Err(corrupt(format!("{other:?} has no stored code"))),
    };
    json(&ScheduleForm {
        name: s.name.as_ref().map(|n| n.as_str().to_owned()),
        kind: kind_code(s.kind)?.to_owned(),
        task: s.task.as_str().to_owned(),
        trigger,
        misfire: misfire.to_owned(),
        misfire_max,
        overlap: overlap_code(s.overlap)?.to_owned(),
        jitter: s.jitter.map(span),
        enabled: s.enabled,
        state: schedule_state_code(s.state)?.to_owned(),
        last_fire: s.last_fire,
        next_fires: s.next_fires.clone(),
        created: s.created,
        created_by: s.created_by.clone(),
        updated: s.updated,
        updated_by: s.updated_by.clone(),
        params: schedule.params.clone(),
    })
}

/// A schedule from its row.
pub(super) fn decode_schedule(id: &[u8], body: &str) -> Result<StoredSchedule, StoreError> {
    let id = ScheduleId::from_bytes(id_bytes(id)?);
    let form: ScheduleForm = parse(body, "schedule")?;
    let trigger = match form.trigger {
        TriggerForm::Cron { e, z } => Trigger::Cron {
            expression: e,
            time_zone: z,
        },
        TriggerForm::Interval { p, s } => Trigger::Interval {
            period: duration(p),
            start: s,
        },
        TriggerForm::Once { t, z } => Trigger::Once {
            local_time: t,
            time_zone: z,
        },
    };
    let misfire = match (form.misfire.as_str(), form.misfire_max) {
        ("skip", _) => MisfirePolicy::Skip,
        ("fire_once", _) => MisfirePolicy::FireOnce,
        ("fire_all", Some(max)) => MisfirePolicy::FireAll { max },
        (code, _) => return Err(corrupt(format!("unknown misfire code {code:?}"))),
    };
    let name = form
        .name
        .map(ScheduleName::try_from)
        .transpose()
        .map_err(|e| corrupt(format!("schedule name: {e}")))?;
    let mut summary = ScheduleSummary::new(
        id,
        name,
        kind_from(&form.kind)?,
        task(form.task)?,
        trigger,
        misfire,
        overlap_from(&form.overlap)?,
        form.jitter.map(duration),
        form.enabled,
        form.created,
        form.created_by,
    );
    summary.state = schedule_state_from(&form.state)?;
    summary.last_fire = form.last_fire;
    summary.next_fires = form.next_fires;
    summary.updated = form.updated;
    summary.updated_by = form.updated_by;
    Ok(StoredSchedule {
        summary,
        params: form.params,
    })
}

// ---------------------------------------------------------------------------------------
// Log records.

#[derive(Serialize, Deserialize)]
struct LogForm {
    l: String,
    t: String,
    m: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    f: Vec<(String, String)>,
    time: Timestamp,
}

/// The body of a log record's row (its run, attempt and line are columns).
pub(super) fn encode_log(record: &LogRecord) -> Result<String, StoreError> {
    json(&LogForm {
        l: level_code(record.level)?.to_owned(),
        t: record.target.clone(),
        m: record.message.clone(),
        f: record
            .fields
            .iter()
            .map(|f| (f.name.clone(), f.value.clone()))
            .collect(),
        time: record.time,
    })
}

/// A log record from its row.
pub(super) fn decode_log(attempt: u32, line: u64, body: &str) -> Result<LogRecord, StoreError> {
    let form: LogForm = parse(body, "log record")?;
    Ok(LogRecord::new(
        attempt,
        line,
        level_from(&form.l)?,
        form.t,
        form.m,
        form.f
            .into_iter()
            .map(|(name, value)| LogField { name, value })
            .collect(),
        form.time,
    ))
}
