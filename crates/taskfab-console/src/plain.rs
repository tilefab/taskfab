//! Plain mode (CLIENT §3.9): the engine's events written to any writer, one per line, as
//! text or JSON Lines, from a dedicated subscription. The journal starts with a `start`
//! record, states every gap, and ends when the engine stops, with the first write error,
//! or on an error, after an `error` record.

use std::collections::HashMap;
use std::io::{self, Write};
use std::sync::Arc;
use std::time::Duration;

use jiff::Timestamp;
use jiff::tz::TimeZone;
use serde::Serialize;
use taskfab_api::text::is_unsafe_char;
use taskfab_api::{
    ApiError, CallContext, Cursor, EngineApi, EngineInstance, EngineState, Event, EventFilter,
    EventKind, EventPayload, EventStream, Info, JSONL_VERSION, LogLevel, RunId, ScheduleState,
    StreamItem, TaskName,
};
use taskfab_mirror::{ConnectionError, ConnectionErrorKind, ConnectionState, MirrorState};
use tokio::sync::{mpsc, watch};
use tokio_stream::StreamExt;

use crate::Console;
use crate::display::{self, clean, short};

/// The format of a journal.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum PlainFormat {
    /// One line of text per event, without color.
    #[default]
    Text,
    /// One JSON object per event, in the versioned schema of taskfab (`v` = 1).
    Jsonl,
}

/// How a journal is written.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct PlainOptions {
    format: PlainFormat,
    logs: Option<LogLevel>,
    context: Option<CallContext>,
    connection: Option<watch::Receiver<ConnectionState>>,
}

impl PlainOptions {
    /// The format (default: text).
    pub fn format(mut self, format: PlainFormat) -> Self {
        self.format = format;
        self
    }

    /// Writes the runs' logs at `level` and above (default: no logs).
    pub fn logs(mut self, level: LogLevel) -> Self {
        self.logs = Some(level);
        self
    }

    /// The context of the journal's calls (default: the local actor `console`).
    pub fn context(mut self, context: CallContext) -> Self {
        self.context = Some(context);
        self
    }

    /// The connection state of a remote engine: the journal stops, with an `error` record,
    /// when it reaches `Failed`.
    pub fn connection(mut self, connection: watch::Receiver<ConnectionState>) -> Self {
        self.connection = Some(connection);
        self
    }
}

/// Why a journal stopped before the engine did.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PlainError {
    /// The journal could not be written.
    #[error("the journal cannot be written: {0}")]
    Write(#[source] io::Error),
    /// The engine refused a call of the journal.
    #[error("{0}")]
    Engine(#[source] ApiError),
    /// The connection to a remote engine failed for good.
    #[error("the connection failed: {0}")]
    Connection(ConnectionError),
}

impl PlainError {
    /// The exit code of a journal that stopped on this error (CLIENT §3.7): the engine's
    /// error gives its code; a failed connection 3 for a refused identity and 4 otherwise; a
    /// journal that cannot be written 1.
    pub fn exit_code(&self) -> u8 {
        match self {
            Self::Write(_) => 1,
            Self::Engine(e) => crate::ops::exit_code(e),
            Self::Connection(e) if e.kind == ConnectionErrorKind::Unauthenticated => 3,
            Self::Connection(_) => 4,
        }
    }
}

impl Console {
    /// Writes the events of the engine behind `api` to `writer`, in plain mode, until the
    /// engine stops: `Ok(())` then. A slow writer never slows the engine: the subscription
    /// falls behind, and the journal records the gap. Must be called within a tokio runtime.
    pub async fn plain(
        api: Arc<dyn EngineApi>,
        writer: impl Write + Send + 'static,
        options: PlainOptions,
    ) -> Result<(), PlainError> {
        let (tx, rx) = mpsc::channel(64);
        let written = tokio::task::spawn_blocking(move || write_lines(writer, rx));
        let cx = match options.context.clone() {
            Some(cx) => Some(cx),
            None => CallContext::local("console").ok(),
        };
        let result = match cx {
            Some(cx) => {
                let mut journal = Journal::new(api, cx, &options, tx);
                journal.run().await
            }
            None => Err(PlainError::Engine(ApiError::Internal {
                message: "no valid call context".to_owned(),
            })),
        };
        // The channel is closed once `journal` is dropped: the writer flushes and ends.
        let write = match written.await {
            Ok(result) => result,
            Err(e) => Err(io::Error::other(e)),
        };
        match (result, write) {
            (Err(PlainError::Write(_)) | Ok(()), Err(e)) => Err(PlainError::Write(e)),
            (result, _) => result,
        }
    }
}

/// Writes each line received, flushing whenever no other line waits.
fn write_lines(mut writer: impl Write, mut rx: mpsc::Receiver<String>) -> io::Result<()> {
    while let Some(line) = rx.blocking_recv() {
        writer.write_all(line.as_bytes())?;
        writer.write_all(b"\n")?;
        if rx.is_empty() {
            writer.flush()?;
        }
    }
    writer.flush()
}

// ---------------------------------------------------------------------------------------
// Records

#[derive(Serialize)]
struct StartRecord<'a> {
    v: u32,
    kind: &'static str,
    time: Timestamp,
    info: &'a Info,
    cursor: Cursor,
}

#[derive(Serialize)]
struct GapRecord {
    v: u32,
    kind: &'static str,
    reason: &'static str,
    time: Timestamp,
    instance: EngineInstance,
    #[serde(serialize_with = "u64_string")]
    last_seq: u64,
    #[serde(
        serialize_with = "opt_u64_string",
        skip_serializing_if = "Option::is_none"
    )]
    missed_from_seq: Option<u64>,
    resumed_at: Cursor,
}

/// The `error` record of a journal, and the error object of a one-shot command.
#[derive(Debug, Serialize)]
pub(crate) struct ErrorRecord {
    v: u32,
    kind: &'static str,
    time: Timestamp,
    code: &'static str,
    message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    connection: Option<&'static str>,
}

impl ErrorRecord {
    pub(crate) fn engine(error: &ApiError) -> Self {
        Self {
            v: JSONL_VERSION,
            kind: "error",
            time: Timestamp::now(),
            code: error.code(),
            message: error.to_string(),
            connection: None,
        }
    }

    /// An error that is not the engine's: `usage`, `lost`…
    pub(crate) fn named(code: &'static str, message: String) -> Self {
        Self {
            v: JSONL_VERSION,
            kind: "error",
            time: Timestamp::now(),
            code,
            message,
            connection: None,
        }
    }

    pub(crate) fn connection(error: &ConnectionError) -> Self {
        Self {
            v: JSONL_VERSION,
            kind: "error",
            time: Timestamp::now(),
            code: "connection",
            message: error.to_string(),
            connection: Some(connection_kind(&error.kind)),
        }
    }

    fn text(&self) -> String {
        format!(
            "{}  error  {}: {}",
            stamp(self.time),
            self.code,
            clean(&self.message)
        )
    }
}

/// The name of a connection failure in the JSON Lines.
fn connection_kind(kind: &ConnectionErrorKind) -> &'static str {
    match kind {
        ConnectionErrorKind::Unauthenticated => "unauthenticated",
        ConnectionErrorKind::ServerCertificate => "server_certificate",
        ConnectionErrorKind::Incompatible { .. } => "incompatible",
        ConnectionErrorKind::Configuration => "configuration",
        _ => "other",
    }
}

#[allow(
    clippy::trivially_copy_pass_by_ref,
    reason = "the signature serde requires"
)]
fn u64_string<S: serde::Serializer>(value: &u64, s: S) -> Result<S::Ok, S::Error> {
    s.collect_str(value)
}

#[allow(
    clippy::ref_option,
    clippy::trivially_copy_pass_by_ref,
    reason = "the signature serde requires"
)]
fn opt_u64_string<S: serde::Serializer>(value: &Option<u64>, s: S) -> Result<S::Ok, S::Error> {
    match value {
        Some(v) => s.collect_str(v),
        None => s.serialize_none(),
    }
}

/// The time column of a text line: RFC 3339 in UTC, to the second.
fn stamp(time: Timestamp) -> String {
    time.strftime("%Y-%m-%dT%H:%M:%SZ").to_string()
}

// ---------------------------------------------------------------------------------------
// The journal

/// The first pause after a failed call, doubled up to [`PAUSE_MAX`].
const PAUSE_MIN: Duration = Duration::from_millis(200);
const PAUSE_MAX: Duration = Duration::from_secs(10);

/// What to do after a failed call.
enum Step {
    /// Try again (after a pause).
    Retry,
    /// The engine has stopped: the journal ends normally.
    Stop,
    /// The journal ends on this error (its record is written).
    Fail(PlainError),
}

/// How a subscription ended.
enum Followed {
    /// The engine stopped.
    Stopped,
    /// Events were lost from `missed_from_seq`: resubscribe from the cursor.
    Lagged { missed_from_seq: u64 },
    /// The cursor is no longer valid: take a new snapshot.
    Resync,
    /// The stream ended or broke: resubscribe from the cursor.
    Again(Option<ApiError>),
    /// The journal must stop.
    Fail(PlainError),
}

struct Journal {
    api: Arc<dyn EngineApi>,
    cx: CallContext,
    format: PlainFormat,
    filter: EventFilter,
    connection: Option<watch::Receiver<ConnectionState>>,
    out: mpsc::Sender<String>,
    /// The position of the last event written or heartbeat examined.
    cursor: Option<Cursor>,
    /// What the text lines need: the schedules (for their names).
    state: MirrorState,
    /// The task of each active run (for the text of its log lines).
    tasks: HashMap<RunId, TaskName>,
    pause: Duration,
}

impl Journal {
    fn new(
        api: Arc<dyn EngineApi>,
        cx: CallContext,
        options: &PlainOptions,
        out: mpsc::Sender<String>,
    ) -> Self {
        let mut kinds: Vec<EventKind> = EventKind::ALL
            .iter()
            .copied()
            .filter(|k| k.is_state())
            .collect();
        let mut filter = EventFilter::new();
        if let Some(level) = options.logs {
            kinds.push(EventKind::RunLog);
            filter.min_log_level = Some(level);
        }
        Self {
            api,
            cx,
            format: options.format,
            filter: filter.kinds(kinds),
            connection: options.connection.clone(),
            out,
            cursor: None,
            state: MirrorState::default(),
            tasks: HashMap::new(),
            pause: PAUSE_MIN,
        }
    }

    async fn run(&mut self) -> Result<(), PlainError> {
        let Some(info) = self.snapshot().await? else {
            return Ok(());
        };
        let Some(cursor) = self.cursor else {
            return Ok(());
        };
        let line = match self.format {
            PlainFormat::Jsonl => json(&StartRecord {
                v: JSONL_VERSION,
                kind: "start",
                time: Timestamp::now(),
                info: &info,
                cursor,
            }),
            PlainFormat::Text => format!(
                "{}  start  engine {} instance {} at seq {}",
                stamp(Timestamp::now()),
                clean(&info.name),
                short(cursor.instance),
                cursor.seq
            ),
        };
        self.write(line).await?;
        loop {
            let Some(cursor) = self.cursor else {
                return Ok(());
            };
            let stream = match self
                .api
                .subscribe(&self.cx, cursor, self.filter.clone())
                .await
            {
                Ok(stream) => stream,
                Err(ApiError::ResyncRequired) => {
                    if self.resync().await? {
                        continue;
                    }
                    return Ok(());
                }
                Err(error) => match self.step(error).await {
                    Step::Retry => continue,
                    Step::Stop => return Ok(()),
                    Step::Fail(e) => return Err(e),
                },
            };
            match self.follow(stream).await {
                Followed::Stopped => return Ok(()),
                Followed::Lagged { missed_from_seq } => {
                    // Resubscribed from the last event written or heartbeat examined.
                    let last = self.cursor.unwrap_or(cursor);
                    self.gap("lagged", last, Some(missed_from_seq), Some(last))
                        .await?;
                }
                Followed::Resync => {
                    if !self.resync().await? {
                        return Ok(());
                    }
                }
                Followed::Again(None) => {}
                Followed::Again(Some(error)) => match self.step(error).await {
                    Step::Retry => {}
                    Step::Stop => return Ok(()),
                    Step::Fail(e) => return Err(e),
                },
                Followed::Fail(e) => return Err(e),
            }
        }
    }

    /// Takes a snapshot, retrying while the engine is unavailable: its info, or `None`
    /// when the engine has stopped.
    async fn snapshot(&mut self) -> Result<Option<Info>, PlainError> {
        loop {
            match self.api.snapshot(&self.cx, 0).await {
                Ok(snapshot) => {
                    self.pause = PAUSE_MIN;
                    self.cursor = Some(snapshot.cursor);
                    self.tasks = snapshot
                        .active_runs
                        .iter()
                        .map(|r| (r.id, r.task.clone()))
                        .collect();
                    self.state.schedules =
                        snapshot.schedules.into_iter().map(|s| (s.id, s)).collect();
                    return Ok(Some(snapshot.info));
                }
                Err(error) => match self.step(error).await {
                    Step::Retry => {}
                    Step::Stop => return Ok(None),
                    Step::Fail(e) => return Err(e),
                },
            }
        }
    }

    /// Takes a new snapshot after the cursor became invalid, and records the gap: `false`
    /// when the engine has stopped.
    async fn resync(&mut self) -> Result<bool, PlainError> {
        let Some(last) = self.cursor else {
            return Ok(false);
        };
        if self.snapshot().await?.is_none() {
            return Ok(false);
        }
        self.gap("resync", last, None, self.cursor).await?;
        Ok(true)
    }

    async fn gap(
        &self,
        reason: &'static str,
        last: Cursor,
        missed_from_seq: Option<u64>,
        resumed_at: Option<Cursor>,
    ) -> Result<(), PlainError> {
        let resumed_at = resumed_at.unwrap_or(last);
        let time = Timestamp::now();
        let line = match self.format {
            PlainFormat::Jsonl => json(&GapRecord {
                v: JSONL_VERSION,
                kind: "gap",
                reason,
                time,
                instance: last.instance,
                last_seq: last.seq,
                missed_from_seq,
                resumed_at,
            }),
            PlainFormat::Text => {
                let lost = missed_from_seq
                    .map(|seq| format!(", events lost from seq {seq}"))
                    .unwrap_or_default();
                let instance = if resumed_at.instance == last.instance {
                    String::new()
                } else {
                    format!(" of instance {}", short(resumed_at.instance))
                };
                format!(
                    "{}  gap ({reason})  last seq {}{lost}; resumed at seq {}{instance}",
                    stamp(time),
                    last.seq,
                    resumed_at.seq
                )
            }
        };
        self.write(line).await
    }

    /// The connection error, once the client has failed for good.
    fn failed(&self) -> Option<ConnectionError> {
        match &*self.connection.as_ref()?.borrow() {
            ConnectionState::Failed { error } => Some(error.clone()),
            _ => None,
        }
    }

    /// What follows a failed call.
    async fn step(&mut self, error: ApiError) -> Step {
        if let Some(failure) = self.failed() {
            return Step::Fail(self.fail_connection(failure).await);
        }
        match error {
            // An engine in process that stops refuses every call from then on.
            ApiError::ShuttingDown if self.connection.is_none() => Step::Stop,
            ApiError::Unavailable { .. } | ApiError::ShuttingDown => {
                self.wait().await;
                match self.failed() {
                    Some(failure) => Step::Fail(self.fail_connection(failure).await),
                    None => Step::Retry,
                }
            }
            other => {
                let record = ErrorRecord::engine(&other);
                Step::Fail(match self.write(self.error_line(&record)).await {
                    Ok(()) => PlainError::Engine(other),
                    Err(e) => e,
                })
            }
        }
    }

    async fn fail_connection(&self, failure: ConnectionError) -> PlainError {
        let record = ErrorRecord::connection(&failure);
        match self.write(self.error_line(&record)).await {
            Ok(()) => PlainError::Connection(failure),
            Err(e) => e,
        }
    }

    fn error_line(&self, record: &ErrorRecord) -> String {
        match self.format {
            PlainFormat::Jsonl => json(record),
            PlainFormat::Text => record.text(),
        }
    }

    /// Waits before a retry: until the connection state changes, at most the pause.
    async fn wait(&mut self) {
        let delay = self.pause;
        self.pause = (self.pause * 2).min(PAUSE_MAX);
        match &mut self.connection {
            Some(rx) => {
                tokio::select! {
                    changed = rx.changed() => {
                        if changed.is_err() {
                            tokio::time::sleep(delay).await;
                        }
                    }
                    () = tokio::time::sleep(delay) => {}
                }
            }
            None => tokio::time::sleep(delay).await,
        }
    }

    /// Writes the items of one subscription until it ends.
    async fn follow(&mut self, mut stream: EventStream) -> Followed {
        let mut stopped = false;
        loop {
            let item = match &mut self.connection {
                Some(rx) => tokio::select! {
                    item = stream.next() => item,
                    changed = rx.changed() => {
                        if changed.is_err() {
                            self.connection = None;
                        } else if let Some(failure) = self.failed() {
                            return Followed::Fail(self.fail_connection(failure).await);
                        }
                        continue;
                    }
                },
                None => stream.next().await,
            };
            let item = match item {
                None if stopped => return Followed::Stopped,
                None => return Followed::Again(None),
                Some(Err(ApiError::ResyncRequired)) => return Followed::Resync,
                Some(Err(error)) => return Followed::Again(Some(error)),
                Some(Ok(item)) => item,
            };
            let Some(cursor) = self.cursor else {
                return Followed::Resync;
            };
            match item {
                StreamItem::Event(event) => {
                    if event.instance != cursor.instance {
                        return Followed::Resync;
                    }
                    if event.seq <= cursor.seq {
                        continue;
                    }
                    if event.prev_seq != cursor.seq {
                        return Followed::Lagged {
                            missed_from_seq: cursor.seq + 1,
                        };
                    }
                    if matches!(
                        event.payload,
                        EventPayload::EngineState {
                            state: EngineState::Stopped
                        }
                    ) {
                        stopped = true;
                    }
                    self.pause = PAUSE_MIN;
                    self.cursor = Some(Cursor::new(cursor.instance, event.seq));
                    if let Err(e) = self.event(&event).await {
                        return Followed::Fail(e);
                    }
                }
                StreamItem::Heartbeat { seq, prev_seq } => {
                    if seq <= cursor.seq {
                        continue;
                    }
                    if prev_seq != cursor.seq {
                        return Followed::Lagged {
                            missed_from_seq: cursor.seq + 1,
                        };
                    }
                    self.cursor = Some(Cursor::new(cursor.instance, seq));
                }
                StreamItem::Lagged { missed_from_seq } => {
                    return Followed::Lagged { missed_from_seq };
                }
                _ => {}
            }
        }
    }

    /// Writes an event and keeps what later text lines need.
    async fn event(&mut self, event: &Event) -> Result<(), PlainError> {
        let line = match self.format {
            PlainFormat::Jsonl => Some(json(event)),
            PlainFormat::Text => self.text(event),
        };
        match &event.payload {
            EventPayload::RunQueued { run }
            | EventPayload::RunStarted { run, .. }
            | EventPayload::RunRetrying { run, .. } => {
                self.tasks.insert(run.id, run.task.clone());
            }
            EventPayload::RunFinished { run, .. } => {
                self.tasks.remove(&run.id);
            }
            EventPayload::ScheduleChanged { schedule }
            | EventPayload::ScheduleFired {
                summary: schedule, ..
            } => {
                self.state.schedules.insert(schedule.id, schedule.clone());
            }
            EventPayload::ScheduleRemoved { schedule_id } => {
                self.state.schedules.remove(schedule_id);
            }
            _ => {}
        }
        match line {
            Some(line) => self.write(line).await,
            None => Ok(()),
        }
    }

    /// The text line of an event: the console's line, with the time in RFC 3339.
    fn text(&self, event: &Event) -> Option<String> {
        let (time, line) = match &event.payload {
            EventPayload::RunLog { run_id, record } => {
                let task = self.tasks.get(run_id).map_or("", TaskName::as_str);
                (
                    record.time,
                    display::log_line(*run_id, task, record, &TimeZone::UTC),
                )
            }
            EventPayload::ScheduleChanged { schedule } => {
                let name = schedule
                    .name
                    .as_ref()
                    .map_or_else(|| short(schedule.id), ToString::to_string);
                return Some(format!(
                    "{}  {:<10} {:<8}  schedule {} changed: {}",
                    stamp(event.time),
                    clean(schedule.task.as_str()),
                    "",
                    clean(&name),
                    schedule_state(schedule.state)
                ));
            }
            _ => (
                event.time,
                display::event_line(event, &TimeZone::UTC, &self.state)?,
            ),
        };
        // The first span of every console line is its time.
        let body: String = line
            .spans
            .iter()
            .skip(1)
            .map(|s| s.content.as_ref())
            .collect();
        Some(format!("{}{}", stamp(time), body.trim_end()))
    }

    async fn write(&self, line: String) -> Result<(), PlainError> {
        self.out.send(line).await.map_err(|_| {
            // The writer ended on an error, which `Console::plain` reports.
            PlainError::Write(io::Error::from(io::ErrorKind::BrokenPipe))
        })
    }
}

fn schedule_state(state: ScheduleState) -> &'static str {
    match state {
        ScheduleState::Active => "active",
        ScheduleState::Paused => "paused",
        ScheduleState::Completed => "completed",
        ScheduleState::Invalid => "invalid",
        _ => "changed",
    }
}

/// A JSON line. The characters that a terminal could act on (C1 controls, DEL, the
/// bidirectional formatting characters) are written as `\uXXXX` escapes, as JSON already
/// writes the C0 controls: the value read back is the same, and the file can be shown
/// safely.
pub(crate) fn json(value: &impl Serialize) -> String {
    let text = json_raw(value);
    if !text.chars().any(is_unsafe_char) {
        return text;
    }
    let mut out = String::with_capacity(text.len() + 16);
    for c in text.chars() {
        if is_unsafe_char(c) {
            out.push_str(&format!("\\u{:04x}", u32::from(c)));
        } else {
            out.push(c);
        }
    }
    out
}

fn json_raw(value: &impl Serialize) -> String {
    serde_json::to_string(value).unwrap_or_else(|e| {
        format!(
            "{{\"v\":{JSONL_VERSION},\"kind\":\"error\",\"code\":\"internal\",\"message\":\"{e}\"}}"
        )
    })
}
