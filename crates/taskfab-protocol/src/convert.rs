//! Conversions between the types of `taskfab-api` and the protocol messages.
//!
//! [`ToProto`] turns an API value into its message, [`FromProto`] a message back into the
//! API value. Every API value converts exactly (TRANSPORT §3.2): `taskfab-api` refuses the
//! instants and durations that a message cannot hold where they enter. A message can hold
//! what the API refuses (a negative duration, an unknown enum value, an id that is not a
//! UUID, text that is not JSON): [`FromProto`] refuses it with a [`ConvertError`], which a
//! server answers with `InvalidParams` and a client with `Internal`
//! ([`ConvertError::into_invalid_params`], [`ConvertError::into_internal`]).

use std::str::FromStr;
use std::time::Duration;

use taskfab_api::jiff::Timestamp;
use taskfab_api::jiff::civil::DateTime;
use taskfab_api::{
    ApiError, AttemptOutcome, AttemptRecord, Backoff, Caller, Cancellation, Catalogue, Cursor,
    EngineInstance, EngineState, Event, EventFilter, EventKind, EventPayload, ExecutionPolicy,
    Info, Limits, LogField, LogLevel, LogRecord, MisfirePolicy, OnInterrupted, Origin, Output,
    OverlapPolicy, Priority, Progress, RetryPolicy, Run, RunFilter, RunId, RunState, RunSummary,
    Schedule, ScheduleId, ScheduleKind, ScheduleName, ScheduleRef, ScheduleSpec, ScheduleState,
    ScheduleSummary, ScheduleUpdate, ShutdownMode, SkipReason, StreamItem, TaskEntry, TaskName,
    TimeRange, Trigger, TriggerOutcome, Violation, limits,
};

use crate::pb;

/// A message that does not convert to its API value.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{field}: {reason}")]
pub struct ConvertError {
    /// The field at fault, as a path of field names (`run.created`).
    pub field: String,
    /// What is wrong with it.
    pub reason: String,
}

impl ConvertError {
    /// An error of `field`.
    pub fn new(field: impl Into<String>, reason: impl Into<String>) -> Self {
        Self {
            field: field.into(),
            reason: reason.into(),
        }
    }

    /// The error inside the message field `parent`.
    #[must_use]
    pub fn within(mut self, parent: &str) -> Self {
        self.field = if self.field.is_empty() {
            parent.to_owned()
        } else {
            format!("{parent}.{}", self.field)
        };
        self
    }

    /// The error of a request a server received: `InvalidParams`, the field as its path.
    pub fn into_invalid_params(self) -> ApiError {
        ApiError::InvalidParams {
            violations: vec![Violation::new(self.field, self.reason)],
        }
    }

    /// The error of a schedule request a server received: `InvalidParams` for its
    /// parameters, `InvalidSchedule` for the rest, as the engine answers in process.
    pub fn into_invalid_schedule(self) -> ApiError {
        if self.field.split('.').any(|f| f == "params_json") {
            return self.into_invalid_params();
        }
        ApiError::InvalidSchedule {
            message: self.to_string(),
        }
    }

    /// The error of a message a client received from a server: `Internal`.
    pub fn into_internal(self) -> ApiError {
        ApiError::Internal {
            message: format!("the server sent an invalid message: {self}"),
        }
    }
}

/// The result of a conversion.
pub type ConvertResult<T> = Result<T, ConvertError>;

/// An API value that converts to a protocol message.
pub trait ToProto {
    /// The message.
    type Message;

    /// The message of this value.
    fn to_proto(&self) -> Self::Message;
}

/// An API value that a protocol message converts back to.
pub trait FromProto: Sized {
    /// The message.
    type Message;

    /// The value of this message, or why it has none.
    fn from_proto(message: Self::Message) -> ConvertResult<Self>;
}

// ---------------------------------------------------------------------------------------
// Scalars

/// The message of an instant. Instants before year 1 are refused where they enter the API,
/// so the conversion is exact.
pub fn timestamp(t: Timestamp) -> prost_types::Timestamp {
    // jiff gives a negative fraction before 1970; protobuf wants it within [0, 1 s).
    let (mut seconds, mut nanos) = (t.as_second(), t.subsec_nanosecond());
    if nanos < 0 {
        seconds -= 1;
        nanos += 1_000_000_000;
    }
    prost_types::Timestamp { seconds, nanos }
}

/// The instant of a message, within the API's range (TRANSPORT §3.2).
pub fn from_timestamp(field: &str, t: prost_types::Timestamp) -> ConvertResult<Timestamp> {
    if !(0..1_000_000_000).contains(&t.nanos) {
        return Err(ConvertError::new(
            field,
            "the instant's nanoseconds are out of range",
        ));
    }
    let value = Timestamp::from_second(t.seconds)
        .and_then(|s| {
            s.checked_add(taskfab_api::jiff::SignedDuration::from_nanos(i64::from(
                t.nanos,
            )))
        })
        .map_err(|_| ConvertError::new(field, "the instant is out of range"))?;
    if !limits::time_in_range(value) {
        return Err(ConvertError::new(field, "the instant is before year 1"));
    }
    Ok(value)
}

/// The instant of a required message field.
fn required_time(field: &str, t: Option<prost_types::Timestamp>) -> ConvertResult<Timestamp> {
    from_timestamp(field, t.ok_or_else(|| missing(field))?)
}

/// The instant of an optional message field.
fn optional_time(
    field: &str,
    t: Option<prost_types::Timestamp>,
) -> ConvertResult<Option<Timestamp>> {
    t.map(|t| from_timestamp(field, t)).transpose()
}

/// The message of a duration. Durations over the longest a message holds are refused
/// where they enter the API; a longer one is cut to that maximum.
pub fn duration(d: Duration) -> prost_types::Duration {
    let d = d.min(limits::LONGEST_DURATION);
    prost_types::Duration {
        seconds: i64::try_from(d.as_secs()).unwrap_or(i64::MAX),
        nanos: i32::try_from(d.subsec_nanos()).unwrap_or(0),
    }
}

/// The duration of a message: never negative, within the API's range.
pub fn from_duration(field: &str, d: prost_types::Duration) -> ConvertResult<Duration> {
    let seconds = u64::try_from(d.seconds)
        .map_err(|_| ConvertError::new(field, "the duration is negative"))?;
    let nanos = u32::try_from(d.nanos)
        .ok()
        .filter(|n| *n < 1_000_000_000)
        .ok_or_else(|| ConvertError::new(field, "the duration's nanoseconds are out of range"))?;
    let value = Duration::new(seconds, nanos);
    if !limits::duration_in_range(value) {
        return Err(ConvertError::new(field, "the duration is too long"));
    }
    Ok(value)
}

fn required_duration(field: &str, d: Option<prost_types::Duration>) -> ConvertResult<Duration> {
    from_duration(field, d.ok_or_else(|| missing(field))?)
}

fn optional_duration(
    field: &str,
    d: Option<prost_types::Duration>,
) -> ConvertResult<Option<Duration>> {
    d.map(|d| from_duration(field, d)).transpose()
}

fn missing(field: &str) -> ConvertError {
    ConvertError::new(field, "is missing")
}

fn parse<T: FromStr>(field: &str, text: &str) -> ConvertResult<T>
where
    T::Err: std::fmt::Display,
{
    text.parse()
        .map_err(|e: T::Err| ConvertError::new(field, e.to_string()))
}

fn parse_all<T: FromStr>(field: &str, items: &[String]) -> ConvertResult<Vec<T>>
where
    T::Err: std::fmt::Display,
{
    items.iter().map(|item| parse(field, item)).collect()
}

/// The JSON text of a value.
pub fn json(value: &serde_json::Value) -> String {
    value.to_string()
}

/// The value of JSON text.
pub fn from_json(field: &str, text: &str) -> ConvertResult<serde_json::Value> {
    serde_json::from_str(text).map_err(|e| ConvertError::new(field, format!("not valid JSON: {e}")))
}

fn optional_json(field: &str, text: Option<String>) -> ConvertResult<Option<serde_json::Value>> {
    text.map(|t| from_json(field, &t)).transpose()
}

fn ids<T: ToString>(items: &[T]) -> Vec<String> {
    items.iter().map(ToString::to_string).collect()
}

// ---------------------------------------------------------------------------------------
// Enums

/// The enums: each API value has one protocol value, `UNSPECIFIED` excepted.
macro_rules! enums {
    ($($api:ident <=> $pb:ident { $($a:ident = $p:ident),+ $(,)? })+) => {$(
        impl ToProto for $api {
            type Message = pb::$pb;

            fn to_proto(&self) -> pb::$pb {
                match self {
                    $($api::$a => pb::$pb::$p,)+
                    // A value added to the API later: unknown to this protocol version.
                    #[allow(unreachable_patterns, reason = "some of these enums are non-exhaustive")]
                    _ => pb::$pb::Unspecified,
                }
            }
        }

        impl FromProto for $api {
            type Message = i32;

            fn from_proto(value: i32) -> ConvertResult<Self> {
                match pb::$pb::try_from(value) {
                    $(Ok(pb::$pb::$p) => Ok($api::$a),)+
                    _ => Err(ConvertError::new(
                        "",
                        format!("{value} is not a known {} value", stringify!($pb)),
                    )),
                }
            }
        }
    )+};
}

enums! {
    RunState <=> RunState {
        Queued = Queued,
        Running = Running,
        Retrying = Retrying,
        Succeeded = Succeeded,
        Failed = Failed,
        Cancelled = Cancelled,
        TimedOut = TimedOut,
        Interrupted = Interrupted,
    }
    AttemptOutcome <=> AttemptOutcome {
        Succeeded = Succeeded,
        Retryable = Retryable,
        Permanent = Permanent,
        Panicked = Panicked,
        Cancelled = Cancelled,
        TimedOut = TimedOut,
        Interrupted = Interrupted,
        OutputTooLarge = OutputTooLarge,
        InvalidOutput = InvalidOutput,
    }
    Priority <=> Priority { Low = Low, Normal = Normal, High = High }
    OnInterrupted <=> OnInterrupted { Requeue = Requeue, Fail = Fail }
    LogLevel <=> LogLevel {
        Trace = Trace,
        Debug = Debug,
        Info = Info,
        Warn = Warn,
        Error = Error,
    }
    ScheduleKind <=> ScheduleKind { Code = Code, Runtime = Runtime }
    ScheduleState <=> ScheduleState {
        Active = Active,
        Paused = Paused,
        Completed = Completed,
        Invalid = Invalid,
    }
    OverlapPolicy <=> OverlapPolicy { Skip = Skip, Queue = Queue, Allow = Allow }
    SkipReason <=> SkipReason { Overlap = Overlap, Misfire = Misfire, QueueFull = QueueFull }
    EventKind <=> EventKind {
        RunQueued = RunQueued,
        RunStarted = RunStarted,
        RunRetrying = RunRetrying,
        RunFinished = RunFinished,
        RunProgress = RunProgress,
        RunLog = RunLog,
        ScheduleChanged = ScheduleChanged,
        ScheduleRemoved = ScheduleRemoved,
        ScheduleFired = ScheduleFired,
        EngineState = EngineState,
    }
}

/// An enum field: `UNSPECIFIED` is refused.
fn required_enum<T: FromProto<Message = i32>>(field: &str, value: i32) -> ConvertResult<T> {
    if value == 0 {
        return Err(missing(field));
    }
    T::from_proto(value).map_err(|e| e.within(field))
}

/// An enum field where `UNSPECIFIED` means absent.
fn optional_enum<T: FromProto<Message = i32>>(field: &str, value: i32) -> ConvertResult<Option<T>> {
    if value == 0 {
        return Ok(None);
    }
    T::from_proto(value).map(Some).map_err(|e| e.within(field))
}

fn enum_list<T: FromProto<Message = i32>>(field: &str, values: &[i32]) -> ConvertResult<Vec<T>> {
    values.iter().map(|v| required_enum(field, *v)).collect()
}

pub(crate) fn code<T: ToProto>(value: &T) -> i32
where
    T::Message: Into<i32>,
{
    value.to_proto().into()
}

// ---------------------------------------------------------------------------------------
// Ids and cursors

impl ToProto for ScheduleRef {
    type Message = pb::ScheduleRef;

    fn to_proto(&self) -> pb::ScheduleRef {
        pb::ScheduleRef {
            schedule: Some(match self {
                Self::Id(id) => pb::schedule_ref::Schedule::Id(id.to_string()),
                Self::Name(name) => pb::schedule_ref::Schedule::Name(name.to_string()),
            }),
        }
    }
}

impl FromProto for ScheduleRef {
    type Message = Option<pb::ScheduleRef>;

    fn from_proto(message: Option<pb::ScheduleRef>) -> ConvertResult<Self> {
        match message.and_then(|m| m.schedule) {
            Some(pb::schedule_ref::Schedule::Id(id)) => Ok(Self::Id(parse("schedule.id", &id)?)),
            Some(pb::schedule_ref::Schedule::Name(name)) => {
                Ok(Self::Name(parse("schedule.name", &name)?))
            }
            None => Err(missing("schedule")),
        }
    }
}

impl ToProto for Cursor {
    type Message = pb::Cursor;

    fn to_proto(&self) -> pb::Cursor {
        pb::Cursor {
            instance: self.instance.to_string(),
            seq: self.seq,
        }
    }
}

impl FromProto for Cursor {
    type Message = pb::Cursor;

    fn from_proto(m: pb::Cursor) -> ConvertResult<Self> {
        Ok(Self::new(parse("instance", &m.instance)?, m.seq))
    }
}

// ---------------------------------------------------------------------------------------
// Engine information

impl ToProto for EngineState {
    type Message = pb::EngineStatus;

    fn to_proto(&self) -> pb::EngineStatus {
        use pb::EngineStateKind as K;
        let (kind, reason) = match self {
            Self::Starting => (K::Starting, String::new()),
            Self::Running => (K::Running, String::new()),
            Self::Degraded { reason } => (K::Degraded, reason.clone()),
            Self::Draining => (K::Draining, String::new()),
            Self::Stopped => (K::Stopped, String::new()),
            // A state added later: the closest a client of this version knows.
            #[allow(unreachable_patterns, reason = "EngineState is non-exhaustive")]
            _ => (K::Unspecified, String::new()),
        };
        pb::EngineStatus {
            kind: kind.into(),
            reason,
        }
    }
}

impl FromProto for EngineState {
    type Message = Option<pb::EngineStatus>;

    fn from_proto(m: Option<pb::EngineStatus>) -> ConvertResult<Self> {
        use pb::EngineStateKind as K;
        let m = m.ok_or_else(|| missing("state"))?;
        match K::try_from(m.kind) {
            Ok(K::Starting) => Ok(Self::Starting),
            Ok(K::Running) => Ok(Self::Running),
            Ok(K::Degraded) => Ok(Self::Degraded { reason: m.reason }),
            Ok(K::Draining) => Ok(Self::Draining),
            Ok(K::Stopped) => Ok(Self::Stopped),
            _ => Err(ConvertError::new(
                "state.kind",
                format!("{} is not a known engine state", m.kind),
            )),
        }
    }
}

impl ToProto for Limits {
    type Message = pb::Limits;

    fn to_proto(&self) -> pb::Limits {
        pb::Limits {
            max_params_bytes: self.max_params_bytes,
            max_waiting_runs: self.max_waiting_runs,
            max_finished_runs_in_snapshot: self.max_finished_runs_in_snapshot,
            max_run_page_size: self.max_run_page_size,
            max_log_page_lines: self.max_log_page_lines,
        }
    }
}

impl FromProto for Limits {
    type Message = pb::Limits;

    fn from_proto(m: pb::Limits) -> ConvertResult<Self> {
        Ok(Self::new(
            m.max_params_bytes,
            m.max_waiting_runs,
            m.max_finished_runs_in_snapshot,
            m.max_run_page_size,
            m.max_log_page_lines,
        ))
    }
}

/// The message of an engine's `Info`, without the protocol fields: the server sets them.
impl ToProto for Info {
    type Message = pb::Info;

    fn to_proto(&self) -> pb::Info {
        pb::Info {
            name: self.name.clone(),
            engine_version: self.engine_version.clone(),
            api_version: self.api_version.clone(),
            instance: self.instance.to_string(),
            state: Some(self.state.to_proto()),
            catalogue_version: self.catalogue_version.clone(),
            limits: Some(self.limits.to_proto()),
            capabilities: self.capabilities.clone(),
            caller: Some(pb::Caller {
                identity: self.caller.identity.clone(),
                roles: self.caller.roles.clone(),
            }),
            protocol_version: String::new(),
            server_version: String::new(),
            server_limits: None,
        }
    }
}

/// The engine's `Info` of a message; the protocol fields are read from the message itself.
impl FromProto for Info {
    type Message = pb::Info;

    fn from_proto(m: pb::Info) -> ConvertResult<Self> {
        let caller = m.caller.unwrap_or_default();
        let mut info = Self::new(
            m.name,
            m.engine_version,
            parse::<EngineInstance>("instance", &m.instance)?,
            EngineState::from_proto(m.state)?,
            m.catalogue_version,
            Limits::from_proto(m.limits.ok_or_else(|| missing("limits"))?)?,
            m.capabilities,
            Caller::new(caller.identity, caller.roles),
        );
        info.api_version = m.api_version;
        Ok(info)
    }
}

// ---------------------------------------------------------------------------------------
// Catalogue and policies

impl ToProto for RetryPolicy {
    type Message = pb::RetryPolicy;

    fn to_proto(&self) -> pb::RetryPolicy {
        use pb::retry_policy::Backoff as B;
        let backoff = match self.backoff {
            Backoff::Fixed { delay } => Some(B::Fixed(pb::FixedBackoff {
                delay: Some(duration(delay)),
            })),
            Backoff::Exponential {
                initial,
                factor,
                max_delay,
            } => Some(B::Exponential(pb::ExponentialBackoff {
                initial: Some(duration(initial)),
                factor,
                max_delay: Some(duration(max_delay)),
            })),
            #[allow(unreachable_patterns, reason = "Backoff is non-exhaustive")]
            _ => None,
        };
        pb::RetryPolicy {
            max_attempts: self.max_attempts,
            backoff,
            jitter: self.jitter,
        }
    }
}

impl FromProto for RetryPolicy {
    type Message = pb::RetryPolicy;

    fn from_proto(m: pb::RetryPolicy) -> ConvertResult<Self> {
        use pb::retry_policy::Backoff as B;
        let mut policy = match m.backoff {
            Some(B::Fixed(f)) => {
                Self::fixed(m.max_attempts, required_duration("fixed.delay", f.delay)?)
            }
            Some(B::Exponential(e)) => {
                if !e.factor.is_finite() {
                    return Err(ConvertError::new(
                        "exponential.factor",
                        "is not a finite number",
                    ));
                }
                Self::exponential(
                    m.max_attempts,
                    required_duration("exponential.initial", e.initial)?,
                )
                .factor(e.factor)
                .max_delay(required_duration("exponential.max_delay", e.max_delay)?)
            }
            None => return Err(missing("backoff")),
        };
        policy.jitter = m.jitter;
        Ok(policy)
    }
}

impl ToProto for ExecutionPolicy {
    type Message = pb::ExecutionPolicy;

    fn to_proto(&self) -> pb::ExecutionPolicy {
        pb::ExecutionPolicy {
            timeout: self.timeout.map(duration),
            retries: Some(self.retries.to_proto()),
            max_concurrent: self.max_concurrent,
            concurrency_key: self.concurrency_key.clone(),
            priority: code(&self.priority),
            cancel_grace: Some(duration(self.cancel_grace)),
            on_interrupted: code(&self.on_interrupted),
            max_shutdown_requeues: self.max_shutdown_requeues,
            queue_timeout: self.queue_timeout.map(duration),
        }
    }
}

impl FromProto for ExecutionPolicy {
    type Message = pb::ExecutionPolicy;

    fn from_proto(m: pb::ExecutionPolicy) -> ConvertResult<Self> {
        let mut policy = Self::default();
        policy.timeout = optional_duration("timeout", m.timeout)?;
        policy.retries = RetryPolicy::from_proto(m.retries.ok_or_else(|| missing("retries"))?)
            .map_err(|e| e.within("retries"))?;
        policy.max_concurrent = m.max_concurrent;
        policy.concurrency_key = m.concurrency_key;
        policy.priority = required_enum("priority", m.priority)?;
        policy.cancel_grace = required_duration("cancel_grace", m.cancel_grace)?;
        policy.on_interrupted = required_enum("on_interrupted", m.on_interrupted)?;
        policy.max_shutdown_requeues = m.max_shutdown_requeues;
        policy.queue_timeout = optional_duration("queue_timeout", m.queue_timeout)?;
        Ok(policy)
    }
}

impl ToProto for TaskEntry {
    type Message = pb::TaskEntry;

    fn to_proto(&self) -> pb::TaskEntry {
        pb::TaskEntry {
            name: self.name.to_string(),
            description: self.description.clone(),
            params_schema_json: self.params_schema.as_ref().map(json),
            policy: Some(self.policy.to_proto()),
            tags: self.tags.clone(),
        }
    }
}

impl FromProto for TaskEntry {
    type Message = pb::TaskEntry;

    fn from_proto(m: pb::TaskEntry) -> ConvertResult<Self> {
        Ok(Self::new(
            parse("name", &m.name)?,
            m.description,
            optional_json("params_schema_json", m.params_schema_json)?,
            ExecutionPolicy::from_proto(m.policy.ok_or_else(|| missing("policy"))?)
                .map_err(|e| e.within("policy"))?,
            m.tags,
        ))
    }
}

impl ToProto for Catalogue {
    type Message = pb::Catalogue;

    fn to_proto(&self) -> pb::Catalogue {
        pb::Catalogue {
            version: self.version.clone(),
            tasks: self.tasks.iter().map(ToProto::to_proto).collect(),
        }
    }
}

impl FromProto for Catalogue {
    type Message = pb::Catalogue;

    fn from_proto(m: pb::Catalogue) -> ConvertResult<Self> {
        let tasks = m
            .tasks
            .into_iter()
            .map(|t| TaskEntry::from_proto(t).map_err(|e| e.within("tasks")))
            .collect::<ConvertResult<_>>()?;
        Ok(Self::new(m.version, tasks))
    }
}

// ---------------------------------------------------------------------------------------
// Runs

impl ToProto for Origin {
    type Message = pb::Origin;

    fn to_proto(&self) -> pb::Origin {
        use pb::origin::Origin as O;
        pb::Origin {
            origin: Some(match self {
                Self::Request => O::Request(pb::RequestOrigin {}),
                Self::Schedule(id) => O::ScheduleId(id.to_string()),
            }),
        }
    }
}

impl FromProto for Origin {
    type Message = Option<pb::Origin>;

    fn from_proto(m: Option<pb::Origin>) -> ConvertResult<Self> {
        use pb::origin::Origin as O;
        match m.and_then(|m| m.origin) {
            Some(O::Request(_)) => Ok(Self::Request),
            Some(O::ScheduleId(id)) => Ok(Self::Schedule(parse("origin.schedule_id", &id)?)),
            None => Err(missing("origin")),
        }
    }
}

impl ToProto for Progress {
    type Message = pb::Progress;

    fn to_proto(&self) -> pb::Progress {
        pb::Progress {
            fraction: self.fraction,
            message: self.message.clone(),
            time: Some(timestamp(self.time)),
        }
    }
}

impl FromProto for Progress {
    type Message = pb::Progress;

    fn from_proto(m: pb::Progress) -> ConvertResult<Self> {
        Ok(Self::new(
            m.fraction,
            m.message,
            required_time("time", m.time)?,
        ))
    }
}

fn progress(field: &str, m: Option<pb::Progress>) -> ConvertResult<Option<Progress>> {
    m.map(|p| Progress::from_proto(p).map_err(|e| e.within(field)))
        .transpose()
}

impl ToProto for AttemptRecord {
    type Message = pb::AttemptRecord;

    fn to_proto(&self) -> pb::AttemptRecord {
        pb::AttemptRecord {
            number: self.number,
            started: Some(timestamp(self.started)),
            ended: self.ended.map(timestamp),
            outcome: self.outcome.as_ref().map_or(0, code),
            error: self.error.clone(),
            consumed: self.consumed,
            abandoned: self.abandoned,
        }
    }
}

impl FromProto for AttemptRecord {
    type Message = pb::AttemptRecord;

    fn from_proto(m: pb::AttemptRecord) -> ConvertResult<Self> {
        let mut record = Self::started(m.number, required_time("started", m.started)?);
        record.ended = optional_time("ended", m.ended)?;
        record.outcome = optional_enum("outcome", m.outcome)?;
        record.error = m.error;
        record.consumed = m.consumed;
        record.abandoned = m.abandoned;
        Ok(record)
    }
}

impl ToProto for RunSummary {
    type Message = pb::RunSummary;

    fn to_proto(&self) -> pb::RunSummary {
        pb::RunSummary {
            id: self.id.to_string(),
            task: self.task.to_string(),
            actor: self.actor.clone(),
            origin: Some(self.origin.to_proto()),
            priority: code(&self.priority),
            state: code(&self.state),
            attempt: self.attempt,
            consumed_attempts: self.consumed_attempts,
            created: Some(timestamp(self.created)),
            started: self.started.map(timestamp),
            finished: self.finished.map(timestamp),
            not_before: self.not_before.map(timestamp),
            after: self.after.map(|a| a.to_string()),
            output_summary: self.output_summary.clone(),
            progress: self.progress.as_ref().map(ToProto::to_proto),
            error: self.error.clone(),
        }
    }
}

impl FromProto for RunSummary {
    type Message = pb::RunSummary;

    fn from_proto(m: pb::RunSummary) -> ConvertResult<Self> {
        let mut run = Self::new(
            parse("id", &m.id)?,
            parse("task", &m.task)?,
            m.actor,
            Origin::from_proto(m.origin)?,
            required_enum("priority", m.priority)?,
            required_enum("state", m.state)?,
            required_time("created", m.created)?,
        );
        run.attempt = m.attempt;
        run.consumed_attempts = m.consumed_attempts;
        run.started = optional_time("started", m.started)?;
        run.finished = optional_time("finished", m.finished)?;
        run.not_before = optional_time("not_before", m.not_before)?;
        run.after = m.after.map(|a| parse("after", &a)).transpose()?;
        run.output_summary = m.output_summary;
        run.progress = progress("progress", m.progress)?;
        run.error = m.error;
        Ok(run)
    }
}

/// A summary inside another message.
fn summary(field: &str, m: Option<pb::RunSummary>) -> ConvertResult<RunSummary> {
    RunSummary::from_proto(m.ok_or_else(|| missing(field))?).map_err(|e| e.within(field))
}

fn summaries(field: &str, m: Vec<pb::RunSummary>) -> ConvertResult<Vec<RunSummary>> {
    m.into_iter()
        .map(|s| RunSummary::from_proto(s).map_err(|e| e.within(field)))
        .collect()
}

impl ToProto for Run {
    type Message = pb::Run;

    fn to_proto(&self) -> pb::Run {
        pb::Run {
            id: self.id.to_string(),
            task: self.task.to_string(),
            params_json: json(&self.params),
            actor: self.actor.clone(),
            origin: Some(self.origin.to_proto()),
            priority: code(&self.priority),
            created: Some(timestamp(self.created)),
            started: self.started.map(timestamp),
            finished: self.finished.map(timestamp),
            not_before: self.not_before.map(timestamp),
            after: self.after.map(|a| a.to_string()),
            attempt: self.attempt,
            consumed_attempts: self.consumed_attempts,
            attempts: self.attempts.iter().map(ToProto::to_proto).collect(),
            state: code(&self.state),
            output: self.output.as_ref().map(|o| pb::Output {
                summary: o.summary.clone(),
                data_json: o.data.as_ref().map(json),
            }),
            progress: self.progress.as_ref().map(ToProto::to_proto),
            cancellation: self.cancellation.as_ref().map(|c| pb::Cancellation {
                actor: c.actor.clone(),
                reason: c.reason.clone(),
                time: Some(timestamp(c.time)),
            }),
            queued_at: Some(timestamp(self.queued_at)),
            error: self.error.clone(),
        }
    }
}

impl FromProto for Run {
    type Message = pb::Run;

    fn from_proto(m: pb::Run) -> ConvertResult<Self> {
        let mut run = Self::queued(
            parse("id", &m.id)?,
            parse("task", &m.task)?,
            from_json("params_json", &m.params_json)?,
            m.actor,
            Origin::from_proto(m.origin)?,
            required_enum("priority", m.priority)?,
            required_time("created", m.created)?,
        );
        run.state = required_enum("state", m.state)?;
        run.started = optional_time("started", m.started)?;
        run.finished = optional_time("finished", m.finished)?;
        run.queued_at = required_time("queued_at", m.queued_at)?;
        run.not_before = optional_time("not_before", m.not_before)?;
        run.after = m.after.map(|a| parse("after", &a)).transpose()?;
        run.attempt = m.attempt;
        run.consumed_attempts = m.consumed_attempts;
        run.attempts = m
            .attempts
            .into_iter()
            .map(|a| AttemptRecord::from_proto(a).map_err(|e| e.within("attempts")))
            .collect::<ConvertResult<_>>()?;
        run.output = m
            .output
            .map(|o| -> ConvertResult<Output> {
                let mut output = Output::new();
                output.summary = o.summary;
                output.data = optional_json("output.data_json", o.data_json)?;
                Ok(output)
            })
            .transpose()?;
        run.progress = progress("progress", m.progress)?;
        run.cancellation = m
            .cancellation
            .map(|c| -> ConvertResult<Cancellation> {
                let mut cancellation =
                    Cancellation::new(c.actor, None, required_time("cancellation.time", c.time)?);
                cancellation.reason = c.reason;
                Ok(cancellation)
            })
            .transpose()?;
        run.error = m.error;
        Ok(run)
    }
}

impl ToProto for TimeRange {
    type Message = pb::TimeRange;

    fn to_proto(&self) -> pb::TimeRange {
        pb::TimeRange {
            from: self.from.map(timestamp),
            to: self.to.map(timestamp),
        }
    }
}

impl ToProto for RunFilter {
    type Message = pb::RunFilter;

    fn to_proto(&self) -> pb::RunFilter {
        pb::RunFilter {
            states: self.states.iter().map(code).collect(),
            tasks: ids(&self.tasks),
            origin: self.origin.as_ref().map(ToProto::to_proto),
            created: self.created.as_ref().map(ToProto::to_proto),
            id_suffix: self.id_suffix.clone(),
        }
    }
}

impl FromProto for RunFilter {
    type Message = Option<pb::RunFilter>;

    fn from_proto(m: Option<pb::RunFilter>) -> ConvertResult<Self> {
        let Some(m) = m else {
            return Ok(Self::new());
        };
        let mut filter = Self::new();
        filter.states = enum_list("filter.states", &m.states)?;
        filter.tasks = parse_all("filter.tasks", &m.tasks)?;
        filter.origin = m
            .origin
            .map(|o| Origin::from_proto(Some(o)).map_err(|e| e.within("filter")))
            .transpose()?;
        filter.created = m
            .created
            .map(|r| -> ConvertResult<TimeRange> {
                Ok(TimeRange::new(
                    optional_time("filter.created.from", r.from)?,
                    optional_time("filter.created.to", r.to)?,
                ))
            })
            .transpose()?;
        filter.id_suffix = m.id_suffix;
        Ok(filter)
    }
}

impl ToProto for LogRecord {
    type Message = pb::LogRecord;

    fn to_proto(&self) -> pb::LogRecord {
        pb::LogRecord {
            attempt: self.attempt,
            line: self.line,
            level: code(&self.level),
            target: self.target.clone(),
            message: self.message.clone(),
            fields: self
                .fields
                .iter()
                .map(|f| pb::LogField {
                    name: f.name.clone(),
                    value: f.value.clone(),
                })
                .collect(),
            time: Some(timestamp(self.time)),
        }
    }
}

impl FromProto for LogRecord {
    type Message = pb::LogRecord;

    fn from_proto(m: pb::LogRecord) -> ConvertResult<Self> {
        Ok(Self::new(
            m.attempt,
            m.line,
            required_enum("level", m.level)?,
            m.target,
            m.message,
            m.fields
                .into_iter()
                .map(|f| LogField {
                    name: f.name,
                    value: f.value,
                })
                .collect(),
            required_time("time", m.time)?,
        ))
    }
}

// ---------------------------------------------------------------------------------------
// Schedules

impl ToProto for Trigger {
    type Message = pb::Trigger;

    fn to_proto(&self) -> pb::Trigger {
        use pb::trigger::Trigger as T;
        let trigger = match self {
            Self::Cron {
                expression,
                time_zone,
            } => Some(T::Cron(pb::CronTrigger {
                expression: expression.clone(),
                time_zone: time_zone.clone(),
            })),
            Self::Interval { period, start } => Some(T::Interval(pb::IntervalTrigger {
                period: Some(duration(*period)),
                start: start.map(timestamp),
            })),
            Self::Once {
                local_time,
                time_zone,
            } => Some(T::Once(pb::OnceTrigger {
                local_time: local_time.to_string(),
                time_zone: time_zone.clone(),
            })),
            #[allow(unreachable_patterns, reason = "Trigger is non-exhaustive")]
            _ => None,
        };
        pb::Trigger { trigger }
    }
}

impl FromProto for Trigger {
    type Message = Option<pb::Trigger>;

    fn from_proto(m: Option<pb::Trigger>) -> ConvertResult<Self> {
        use pb::trigger::Trigger as T;
        match m.and_then(|m| m.trigger) {
            Some(T::Cron(c)) => Ok(Self::cron_in(c.expression, c.time_zone)),
            Some(T::Interval(i)) => {
                let mut trigger =
                    Self::every(required_duration("trigger.interval.period", i.period)?);
                if let Self::Interval { start, .. } = &mut trigger {
                    *start = optional_time("trigger.interval.start", i.start)?;
                }
                Ok(trigger)
            }
            Some(T::Once(o)) => Ok(Self::once_local(
                parse::<DateTime>("trigger.once.local_time", &o.local_time)?,
                o.time_zone,
            )),
            None => Err(missing("trigger")),
        }
    }
}

impl ToProto for MisfirePolicy {
    type Message = pb::MisfirePolicy;

    fn to_proto(&self) -> pb::MisfirePolicy {
        use pb::misfire_policy::Policy as P;
        let policy = match self {
            Self::Skip => Some(P::Skip(pb::SkipMisfire {})),
            Self::FireOnce => Some(P::FireOnce(pb::FireOnceMisfire {})),
            Self::FireAll { max } => Some(P::FireAll(pb::FireAllMisfire { max: *max })),
            #[allow(unreachable_patterns, reason = "MisfirePolicy is non-exhaustive")]
            _ => None,
        };
        pb::MisfirePolicy { policy }
    }
}

impl FromProto for MisfirePolicy {
    type Message = pb::MisfirePolicy;

    fn from_proto(m: pb::MisfirePolicy) -> ConvertResult<Self> {
        use pb::misfire_policy::Policy as P;
        match m.policy {
            Some(P::Skip(_)) => Ok(Self::Skip),
            Some(P::FireOnce(_)) => Ok(Self::FireOnce),
            Some(P::FireAll(f)) => Ok(Self::FireAll { max: f.max }),
            None => Err(missing("misfire")),
        }
    }
}

fn misfire(m: Option<pb::MisfirePolicy>) -> ConvertResult<Option<MisfirePolicy>> {
    m.map(MisfirePolicy::from_proto).transpose()
}

impl ToProto for ScheduleSummary {
    type Message = pb::ScheduleSummary;

    fn to_proto(&self) -> pb::ScheduleSummary {
        pb::ScheduleSummary {
            id: self.id.to_string(),
            name: self.name.as_ref().map(ToString::to_string),
            kind: code(&self.kind),
            task: self.task.to_string(),
            trigger: Some(self.trigger.to_proto()),
            misfire: Some(self.misfire.to_proto()),
            overlap: code(&self.overlap),
            jitter: self.jitter.map(duration),
            enabled: self.enabled,
            state: code(&self.state),
            last_fire: self.last_fire.map(timestamp),
            next_fires: self.next_fires.iter().copied().map(timestamp).collect(),
            created: Some(timestamp(self.created)),
            created_by: self.created_by.clone(),
            updated: Some(timestamp(self.updated)),
            updated_by: self.updated_by.clone(),
        }
    }
}

impl FromProto for ScheduleSummary {
    type Message = pb::ScheduleSummary;

    fn from_proto(m: pb::ScheduleSummary) -> ConvertResult<Self> {
        let mut s = Self::new(
            parse("id", &m.id)?,
            m.name.map(|n| parse("name", &n)).transpose()?,
            required_enum("kind", m.kind)?,
            parse("task", &m.task)?,
            Trigger::from_proto(m.trigger)?,
            misfire(m.misfire)?.ok_or_else(|| missing("misfire"))?,
            required_enum("overlap", m.overlap)?,
            optional_duration("jitter", m.jitter)?,
            m.enabled,
            required_time("created", m.created)?,
            m.created_by,
        );
        s.state = required_enum("state", m.state)?;
        s.last_fire = optional_time("last_fire", m.last_fire)?;
        s.next_fires = m
            .next_fires
            .into_iter()
            .map(|t| from_timestamp("next_fires", t))
            .collect::<ConvertResult<_>>()?;
        s.updated = required_time("updated", m.updated)?;
        s.updated_by = m.updated_by;
        Ok(s)
    }
}

fn schedule_summary(field: &str, m: Option<pb::ScheduleSummary>) -> ConvertResult<ScheduleSummary> {
    ScheduleSummary::from_proto(m.ok_or_else(|| missing(field))?).map_err(|e| e.within(field))
}

fn schedule_summaries(
    field: &str,
    m: Vec<pb::ScheduleSummary>,
) -> ConvertResult<Vec<ScheduleSummary>> {
    m.into_iter()
        .map(|s| ScheduleSummary::from_proto(s).map_err(|e| e.within(field)))
        .collect()
}

impl ToProto for Schedule {
    type Message = pb::Schedule;

    fn to_proto(&self) -> pb::Schedule {
        pb::Schedule {
            summary: Some(self.summary.to_proto()),
            params_json: json(&self.params),
        }
    }
}

impl FromProto for Schedule {
    type Message = pb::Schedule;

    fn from_proto(m: pb::Schedule) -> ConvertResult<Self> {
        Ok(Self::new(
            schedule_summary("summary", m.summary)?,
            from_json("params_json", &m.params_json)?,
        ))
    }
}

impl ToProto for ScheduleSpec {
    type Message = pb::ScheduleSpec;

    fn to_proto(&self) -> pb::ScheduleSpec {
        pb::ScheduleSpec {
            name: self.name.as_ref().map(ToString::to_string),
            task: self.task.to_string(),
            params_json: json(&self.params),
            trigger: Some(self.trigger.to_proto()),
            misfire: self.misfire.as_ref().map(ToProto::to_proto),
            overlap: code(&self.overlap),
            jitter: self.jitter.map(duration),
            enabled: Some(self.enabled),
        }
    }
}

impl FromProto for ScheduleSpec {
    type Message = Option<pb::ScheduleSpec>;

    fn from_proto(m: Option<pb::ScheduleSpec>) -> ConvertResult<Self> {
        let m = m.ok_or_else(|| missing("spec"))?;
        let within = |e: ConvertError| e.within("spec");
        let mut spec = Self::new(
            parse("spec.task", &m.task)?,
            Trigger::from_proto(m.trigger).map_err(within)?,
        );
        spec.name = m.name.map(|n| parse("spec.name", &n)).transpose()?;
        spec.params = from_json("spec.params_json", &m.params_json)?;
        spec.misfire = misfire(m.misfire).map_err(within)?;
        spec.overlap = optional_enum("spec.overlap", m.overlap)?.unwrap_or_default();
        spec.jitter = optional_duration("spec.jitter", m.jitter)?;
        spec.enabled = m.enabled.unwrap_or(true);
        Ok(spec)
    }
}

impl ToProto for ScheduleUpdate {
    type Message = pb::ScheduleUpdate;

    fn to_proto(&self) -> pb::ScheduleUpdate {
        pb::ScheduleUpdate {
            name: self.name.as_ref().map(ToString::to_string),
            task: self.task.as_ref().map(ToString::to_string),
            params_json: self.params.as_ref().map(json),
            trigger: self.trigger.as_ref().map(ToProto::to_proto),
            misfire: self.misfire.as_ref().map(ToProto::to_proto),
            overlap: self.overlap.as_ref().map_or(0, code),
            jitter: self.jitter.map(duration),
            enabled: self.enabled,
        }
    }
}

impl FromProto for ScheduleUpdate {
    type Message = Option<pb::ScheduleUpdate>;

    fn from_proto(m: Option<pb::ScheduleUpdate>) -> ConvertResult<Self> {
        let m = m.ok_or_else(|| missing("update"))?;
        let within = |e: ConvertError| e.within("update");
        let mut update = Self::new();
        update.name = m.name.map(|n| parse("update.name", &n)).transpose()?;
        update.task = m.task.map(|t| parse("update.task", &t)).transpose()?;
        update.params = optional_json("update.params_json", m.params_json)?;
        update.trigger = m
            .trigger
            .map(|t| Trigger::from_proto(Some(t)).map_err(within))
            .transpose()?;
        update.misfire = misfire(m.misfire).map_err(within)?;
        update.overlap = optional_enum("update.overlap", m.overlap)?;
        update.jitter = optional_duration("update.jitter", m.jitter)?;
        update.enabled = m.enabled;
        Ok(update)
    }
}

impl ToProto for TriggerOutcome {
    type Message = pb::TriggerScheduleResponse;

    fn to_proto(&self) -> pb::TriggerScheduleResponse {
        use pb::trigger_schedule_response::Outcome as O;
        let outcome = match self {
            Self::Fired { run } => Some(O::FiredRunId(run.to_string())),
            Self::Skipped { reason } => Some(O::Skipped(code(reason))),
            #[allow(unreachable_patterns, reason = "TriggerOutcome is non-exhaustive")]
            _ => None,
        };
        pb::TriggerScheduleResponse { outcome }
    }
}

impl FromProto for TriggerOutcome {
    type Message = pb::TriggerScheduleResponse;

    fn from_proto(m: pb::TriggerScheduleResponse) -> ConvertResult<Self> {
        use pb::trigger_schedule_response::Outcome as O;
        match m.outcome {
            Some(O::FiredRunId(run)) => Ok(Self::Fired {
                run: parse("fired_run_id", &run)?,
            }),
            Some(O::Skipped(reason)) => Ok(Self::Skipped {
                reason: required_enum("skipped", reason)?,
            }),
            None => Err(missing("outcome")),
        }
    }
}

// ---------------------------------------------------------------------------------------
// Events

impl ToProto for EventFilter {
    type Message = pb::EventFilter;

    fn to_proto(&self) -> pb::EventFilter {
        pb::EventFilter {
            kinds: self.kinds.iter().map(code).collect(),
            tasks: ids(&self.tasks),
            runs: ids(&self.runs),
            min_log_level: self.min_log_level.as_ref().map_or(0, code),
        }
    }
}

impl FromProto for EventFilter {
    type Message = Option<pb::EventFilter>;

    fn from_proto(m: Option<pb::EventFilter>) -> ConvertResult<Self> {
        let Some(m) = m else {
            return Ok(Self::new());
        };
        let mut filter = Self::new();
        filter.kinds = enum_list("filter.kinds", &m.kinds)?;
        filter.tasks = parse_all("filter.tasks", &m.tasks)?;
        filter.runs = parse_all("filter.runs", &m.runs)?;
        filter.min_log_level = optional_enum("filter.min_log_level", m.min_log_level)?;
        Ok(filter)
    }
}

impl ToProto for EventPayload {
    type Message = Option<pb::event::Payload>;

    fn to_proto(&self) -> Option<pb::event::Payload> {
        use pb::event::Payload as P;
        Some(match self {
            Self::RunQueued { run } => P::RunQueued(pb::RunQueued {
                run: Some(run.to_proto()),
            }),
            Self::RunStarted { attempt, run } => P::RunStarted(pb::RunStarted {
                attempt: *attempt,
                run: Some(run.to_proto()),
            }),
            Self::RunRetrying {
                attempt,
                at,
                error,
                run,
            } => P::RunRetrying(pb::RunRetrying {
                attempt: *attempt,
                at: Some(timestamp(*at)),
                error: error.clone(),
                run: Some(run.to_proto()),
            }),
            Self::RunFinished {
                state,
                output_summary,
                error,
                run,
            } => P::RunFinished(pb::RunFinished {
                state: code(state),
                output_summary: output_summary.clone(),
                error: error.clone(),
                run: Some(run.to_proto()),
            }),
            Self::RunProgress { run_id, progress } => P::RunProgress(pb::RunProgress {
                run_id: run_id.to_string(),
                progress: Some(progress.to_proto()),
            }),
            Self::RunLog { run_id, record } => P::RunLog(pb::RunLog {
                run_id: run_id.to_string(),
                record: Some(record.to_proto()),
            }),
            Self::ScheduleChanged { schedule } => P::ScheduleChanged(pb::ScheduleChanged {
                schedule: Some(schedule.to_proto()),
            }),
            Self::ScheduleRemoved { schedule_id } => P::ScheduleRemoved(pb::ScheduleRemoved {
                schedule_id: schedule_id.to_string(),
            }),
            Self::ScheduleFired {
                schedule_id,
                run_id,
                skipped_reason,
                summary,
            } => {
                use pb::schedule_fired::Outcome as O;
                P::ScheduleFired(pb::ScheduleFired {
                    schedule_id: schedule_id.to_string(),
                    outcome: match (run_id, skipped_reason) {
                        (Some(run), _) => Some(O::RunId(run.to_string())),
                        (None, Some(reason)) => Some(O::Skipped(code(reason))),
                        (None, None) => None,
                    },
                    summary: Some(summary.to_proto()),
                })
            }
            Self::EngineState { state } => P::EngineState(pb::EngineStateChanged {
                state: Some(state.to_proto()),
            }),
            #[allow(unreachable_patterns, reason = "EventPayload is non-exhaustive")]
            _ => return None,
        })
    }
}

impl FromProto for EventPayload {
    type Message = Option<pb::event::Payload>;

    fn from_proto(m: Option<pb::event::Payload>) -> ConvertResult<Self> {
        use pb::event::Payload as P;
        Ok(match m.ok_or_else(|| missing("payload"))? {
            P::RunQueued(p) => Self::RunQueued {
                run: summary("run_queued.run", p.run)?,
            },
            P::RunStarted(p) => Self::RunStarted {
                attempt: p.attempt,
                run: summary("run_started.run", p.run)?,
            },
            P::RunRetrying(p) => Self::RunRetrying {
                attempt: p.attempt,
                at: required_time("run_retrying.at", p.at)?,
                error: p.error,
                run: summary("run_retrying.run", p.run)?,
            },
            P::RunFinished(p) => Self::RunFinished {
                state: required_enum("run_finished.state", p.state)?,
                output_summary: p.output_summary,
                error: p.error,
                run: summary("run_finished.run", p.run)?,
            },
            P::RunProgress(p) => Self::RunProgress {
                run_id: parse("run_progress.run_id", &p.run_id)?,
                progress: progress("run_progress.progress", p.progress)?
                    .ok_or_else(|| missing("run_progress.progress"))?,
            },
            P::RunLog(p) => Self::RunLog {
                run_id: parse("run_log.run_id", &p.run_id)?,
                record: LogRecord::from_proto(p.record.ok_or_else(|| missing("run_log.record"))?)
                    .map_err(|e| e.within("run_log.record"))?,
            },
            P::ScheduleChanged(p) => Self::ScheduleChanged {
                schedule: schedule_summary("schedule_changed.schedule", p.schedule)?,
            },
            P::ScheduleRemoved(p) => Self::ScheduleRemoved {
                schedule_id: parse("schedule_removed.schedule_id", &p.schedule_id)?,
            },
            P::ScheduleFired(p) => {
                use pb::schedule_fired::Outcome as O;
                let (run_id, skipped_reason) = match p.outcome {
                    Some(O::RunId(run)) => (Some(parse("schedule_fired.run_id", &run)?), None),
                    Some(O::Skipped(reason)) => {
                        (None, Some(required_enum("schedule_fired.skipped", reason)?))
                    }
                    None => (None, None),
                };
                Self::ScheduleFired {
                    schedule_id: parse("schedule_fired.schedule_id", &p.schedule_id)?,
                    run_id,
                    skipped_reason,
                    summary: schedule_summary("schedule_fired.summary", p.summary)?,
                }
            }
            P::EngineState(p) => Self::EngineState {
                state: EngineState::from_proto(p.state).map_err(|e| e.within("engine_state"))?,
            },
        })
    }
}

impl ToProto for Event {
    type Message = pb::Event;

    fn to_proto(&self) -> pb::Event {
        pb::Event {
            instance: self.instance.to_string(),
            seq: self.seq,
            prev_seq: self.prev_seq,
            time: Some(timestamp(self.time)),
            v: self.v,
            payload: self.payload.to_proto(),
        }
    }
}

impl FromProto for Event {
    type Message = pb::Event;

    fn from_proto(m: pb::Event) -> ConvertResult<Self> {
        let mut event = Self::new(
            parse("instance", &m.instance)?,
            m.seq,
            m.prev_seq,
            required_time("time", m.time)?,
            EventPayload::from_proto(m.payload)?,
        );
        event.v = m.v;
        Ok(event)
    }
}

impl ToProto for StreamItem {
    type Message = pb::EventMessage;

    fn to_proto(&self) -> pb::EventMessage {
        use pb::event_message::Item as I;
        let item = match self {
            Self::Event(event) => Some(I::Event(event.to_proto())),
            Self::Heartbeat { seq, prev_seq } => Some(I::Heartbeat(pb::Heartbeat {
                seq: *seq,
                prev_seq: *prev_seq,
            })),
            Self::Lagged { missed_from_seq } => Some(I::Lagged(pb::Lagged {
                missed_from_seq: *missed_from_seq,
            })),
            #[allow(unreachable_patterns, reason = "StreamItem is non-exhaustive")]
            _ => None,
        };
        pb::EventMessage { item }
    }
}

impl FromProto for StreamItem {
    type Message = pb::EventMessage;

    fn from_proto(m: pb::EventMessage) -> ConvertResult<Self> {
        use pb::event_message::Item as I;
        match m.item {
            Some(I::Event(e)) => Ok(Self::Event(
                Event::from_proto(e).map_err(|e| e.within("event"))?,
            )),
            Some(I::Heartbeat(h)) => Ok(Self::Heartbeat {
                seq: h.seq,
                prev_seq: h.prev_seq,
            }),
            Some(I::Lagged(l)) => Ok(Self::Lagged {
                missed_from_seq: l.missed_from_seq,
            }),
            None => Err(missing("item")),
        }
    }
}

impl ToProto for ShutdownMode {
    type Message = pb::ShutdownRequest;

    fn to_proto(&self) -> pb::ShutdownRequest {
        use pb::shutdown_request::Mode as M;
        let mode = match self {
            Self::Drain { grace } => Some(M::Drain(pb::Drain {
                grace: Some(duration(*grace)),
            })),
            Self::Now => Some(M::Now(pb::Now {})),
            #[allow(unreachable_patterns, reason = "ShutdownMode is non-exhaustive")]
            _ => None,
        };
        pb::ShutdownRequest { mode }
    }
}

impl FromProto for ShutdownMode {
    type Message = pb::ShutdownRequest;

    fn from_proto(m: pb::ShutdownRequest) -> ConvertResult<Self> {
        use pb::shutdown_request::Mode as M;
        match m.mode {
            Some(M::Drain(d)) => Ok(Self::Drain {
                grace: required_duration("drain.grace", d.grace)?,
            }),
            Some(M::Now(_)) => Ok(Self::Now),
            None => Err(missing("mode")),
        }
    }
}

/// The ids of a message, parsed.
pub fn run_id(field: &str, text: &str) -> ConvertResult<RunId> {
    parse(field, text)
}

/// A task name of a message, checked.
pub fn task_name(field: &str, text: &str) -> ConvertResult<TaskName> {
    parse(field, text)
}

/// A schedule id of a message.
pub fn schedule_id(field: &str, text: &str) -> ConvertResult<ScheduleId> {
    parse(field, text)
}

/// A schedule name of a message, checked.
pub fn schedule_name(field: &str, text: &str) -> ConvertResult<ScheduleName> {
    parse(field, text)
}

/// The run summaries of a list message.
pub fn run_summaries(field: &str, m: Vec<pb::RunSummary>) -> ConvertResult<Vec<RunSummary>> {
    summaries(field, m)
}

/// The schedule summaries of a list message.
pub fn schedule_list(
    field: &str,
    m: Vec<pb::ScheduleSummary>,
) -> ConvertResult<Vec<ScheduleSummary>> {
    schedule_summaries(field, m)
}

/// A priority of a request: `UNSPECIFIED` is absent.
pub fn request_priority(field: &str, value: i32) -> ConvertResult<Option<Priority>> {
    optional_enum(field, value)
}

/// An optional instant of a request.
pub fn request_time(
    field: &str,
    t: Option<prost_types::Timestamp>,
) -> ConvertResult<Option<Timestamp>> {
    optional_time(field, t)
}

/// A required duration of a request.
pub fn request_duration(field: &str, d: Option<prost_types::Duration>) -> ConvertResult<Duration> {
    required_duration(field, d)
}
