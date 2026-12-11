//! The commands that call the engine. Each runs as a future of the console's loop, writes
//! its own output, and may ask the loop for a confirmation.

use std::future::Future;
use std::io::Write;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use jiff::Timestamp;
use jiff::tz::TimeZone;
use serde::Serialize;
use serde_json::{Value, json};
use taskfab_api::{
    ApiError, CallContext, EngineApi, EventFilter, EventKind, EventPayload, IdSuffix, LogLevel,
    LogRecord, PageRequest, Run, RunFilter, RunId, RunState, ScheduleId, ScheduleName, ScheduleRef,
    ScheduleSpec, ScheduleUpdate, ShutdownMode, StreamItem, SubmitOptions, TaskName, TimeRange,
    Trigger, TriggerOutcome,
};
use taskfab_mirror::{ConnectionErrorKind, ConnectionState, Mirror, MirrorState};
use tilefab::{Color, Line, Mask, Modifier, SessionControl, SessionWriter, Span, Style};
use tokio::sync::{oneshot, watch};
use tokio_stream::StreamExt;

use crate::Reconnect;
use crate::args::{When, state_name};
use crate::command::{RunArgs, ScheduleArgs, Since, TriggerArgs};
use crate::display::{
    self, between, clean, date_time, hex, log_line, seconds, short, state_label, state_style, table,
};
use crate::params;

/// A boxed future of the loop.
pub(crate) type Op = Pin<Box<dyn Future<Output = Next> + Send>>;

/// What the loop does once an operation ends.
pub(crate) enum Next {
    Done,
    /// Ask `question` (y/N), then run `then` if confirmed.
    Confirm {
        question: String,
        then: Confirmed,
    },
}

/// An action that waits for a confirmation.
pub(crate) enum Confirmed {
    Cancel {
        run: RunId,
        reason: Option<String>,
    },
    DeleteSchedule {
        schedule: ScheduleRef,
        label: String,
    },
    Shutdown(ShutdownMode),
}

/// Where an operation writes.
#[derive(Clone)]
pub(crate) enum Output {
    /// The interactive session.
    Session(SessionWriter),
    /// Standard output and error, in one-shot mode.
    Stream(Arc<Streams>),
}

/// The writers of one-shot mode: results to `out`, errors to `err` in text, and every
/// result and error to `out` as one JSON object with `--output json`.
pub(crate) struct Streams {
    pub(crate) out: Mutex<Box<dyn Write + Send>>,
    pub(crate) err: Mutex<Box<dyn Write + Send>>,
    pub(crate) json: bool,
    pub(crate) width: usize,
}

impl Streams {
    pub(crate) fn write(&self, to_err: bool, text: &str) {
        let writer = if to_err { &self.err } else { &self.out };
        let mut writer = writer.lock().unwrap_or_else(PoisonError::into_inner);
        // A closed stdout (a pipe read no further) leaves nothing to tell.
        let _ = writeln!(writer, "{text}");
        let _ = writer.flush();
    }
}

/// What the operations read of the engine's state: the console's mirror, or, in one-shot
/// mode, what was read before the command (the info, and the schedules when it needs them).
#[derive(Clone)]
pub(crate) enum Known {
    Mirror(Mirror),
    Fixed(Arc<MirrorState>),
}

/// What every operation needs.
#[derive(Clone)]
pub(crate) struct Ctx {
    pub(crate) api: Arc<dyn EngineApi>,
    pub(crate) cx: CallContext,
    pub(crate) out: Output,
    pub(crate) known: Known,
    pub(crate) zone: TimeZone,
    /// The run a foreground operation follows, for the message of Ctrl+C.
    pub(crate) following: Arc<Mutex<Option<RunId>>>,
    pub(crate) reconnect: Option<Arc<dyn Reconnect>>,
    /// The prompt line, to ask for a secret; none in one-shot mode.
    pub(crate) control: Option<SessionControl>,
    /// Where the console sends the secret asked for, or `None` when it was abandoned.
    pub(crate) secret: SecretSlot,
    /// The exit code of a one-shot command: the first one set wins.
    pub(crate) code: Arc<AtomicU8>,
    /// The connection state of a remote engine: a call refused while `Failed` gives the
    /// code of its kind.
    pub(crate) connection: Option<watch::Receiver<ConnectionState>>,
}

/// The answer awaited for a secret, if one is being asked for.
pub(crate) type SecretSlot = Arc<Mutex<Option<oneshot::Sender<Option<String>>>>>;

/// How long `--wait` waits without `--timeout`.
const FOREVER: Duration = Duration::from_secs(100 * 365 * 24 * 3600);

/// The exit codes of one-shot mode (CLIENT §3.7).
pub(crate) mod code {
    pub(crate) const OK: u8 = 0;
    pub(crate) const RUN_FAILED: u8 = 1;
    pub(crate) const USAGE: u8 = 2;
    pub(crate) const NOT_ALLOWED: u8 = 3;
    pub(crate) const UNAVAILABLE: u8 = 4;
    pub(crate) const INTERRUPTED: u8 = 5;
    pub(crate) const TIMEOUT: u8 = 6;
    pub(crate) const CTRL_C: u8 = 130;
}

/// The exit code of an engine error (CLIENT §3.7).
pub(crate) fn exit_code(error: &ApiError) -> u8 {
    match error {
        ApiError::InvalidParams { .. }
        | ApiError::UnknownTask { .. }
        | ApiError::InvalidSchedule { .. }
        | ApiError::NotFound { .. }
        | ApiError::AlreadyExists { .. }
        | ApiError::ReadOnly { .. }
        | ApiError::IdempotencyConflict { .. } => code::USAGE,
        ApiError::Duplicate { .. } | ApiError::AlreadyFinished { .. } => code::OK,
        ApiError::Unauthenticated { .. } | ApiError::PermissionDenied { .. } => code::NOT_ALLOWED,
        ApiError::Timeout => code::TIMEOUT,
        _ => code::UNAVAILABLE,
    }
}

/// The exit code of an operation that ended with `outcome`, a run's final state.
fn outcome_code(state: RunState) -> u8 {
    match state {
        RunState::Succeeded => code::OK,
        RunState::Interrupted => code::INTERRUPTED,
        _ => code::RUN_FAILED,
    }
}

/// Why an operation could not go on: a usage error (code 2), or an engine error.
pub(crate) enum Refusal {
    Usage(String),
    Engine(ApiError),
}

impl From<String> for Refusal {
    fn from(text: String) -> Self {
        Self::Usage(text)
    }
}

impl From<ApiError> for Refusal {
    fn from(error: ApiError) -> Self {
        Self::Engine(error)
    }
}

impl Ctx {
    pub(crate) fn lines(&self, lines: Vec<Line<'static>>) {
        match &self.out {
            Output::Session(out) => {
                let mut out = out.clone();
                // The session is over when this fails: nothing to show any more.
                let _ = out.write_lines(lines);
            }
            Output::Stream(streams) if !streams.json => {
                for line in &lines {
                    streams.write(false, display::plain_text(line).trim_end());
                }
            }
            Output::Stream(_) => {}
        }
    }

    pub(crate) fn say(&self, text: impl Into<String>) {
        self.lines(vec![Line::raw(text.into())]);
    }

    /// The result of a one-shot command with `--output json`.
    pub(crate) fn result(&self, value: &impl Serialize) {
        if let Output::Stream(streams) = &self.out
            && streams.json
        {
            streams.write(false, &crate::plain::json(value));
        }
    }

    /// Sets the exit code of a one-shot command, unless one is already set.
    fn exit(&self, code: u8) {
        let _ = self
            .code
            .compare_exchange(0, code, Ordering::SeqCst, Ordering::SeqCst);
    }

    /// A usage error: the command, its arguments or its target are wrong (code 2).
    pub(crate) fn error(&self, text: impl Into<String>) {
        self.fail(code::USAGE, "usage", text.into());
    }

    /// An error with its exit code and, for `--output json`, its code name.
    pub(crate) fn fail(&self, exit: u8, name: &'static str, text: String) {
        self.exit(exit);
        match &self.out {
            Output::Session(_) => {
                self.lines(vec![Line::styled(text, Style::new().fg(Color::Red))]);
            }
            Output::Stream(streams) if streams.json => {
                let record = crate::plain::ErrorRecord::named(name, text);
                streams.write(false, &crate::plain::json(&record));
            }
            Output::Stream(streams) => streams.write(true, &format!("error: {}", clean(&text))),
        }
    }

    /// An end that is not an error of the command (a `--timeout` reached, a lost run): a
    /// plain line in the session, stderr in text, an `error` object with `--output json`.
    pub(crate) fn notice(&self, exit: u8, name: &'static str, text: String) {
        self.exit(exit);
        match &self.out {
            Output::Session(_) => self.say(text),
            Output::Stream(streams) if streams.json => {
                let record = crate::plain::ErrorRecord::named(name, text);
                streams.write(false, &crate::plain::json(&record));
            }
            Output::Stream(streams) => streams.write(true, &clean(&text)),
        }
    }

    fn refused(&self, refusal: Refusal) {
        match refusal {
            Refusal::Usage(text) => self.error(text),
            Refusal::Engine(e) => self.api_error(&e),
        }
    }

    /// The connection error, once a remote engine's client has failed for good.
    fn failed(&self) -> Option<taskfab_mirror::ConnectionError> {
        match &*self.connection.as_ref()?.borrow() {
            ConnectionState::Failed { error } => Some(error.clone()),
            _ => None,
        }
    }

    /// Asks for the secret parameter `key` on the prompt line, without echo; `None` when the
    /// user gives up.
    async fn ask_secret(&self, key: &str) -> Option<String> {
        let control = self.control.as_ref()?;
        let (tx, rx) = oneshot::channel();
        *self.secret.lock().unwrap_or_else(PoisonError::into_inner) = Some(tx);
        let prompt = Line::styled(
            format!("{} (secret) › ", clean(key)),
            Style::new().fg(Color::Yellow),
        );
        control.ask_secret(prompt, Mask::Hidden);
        rx.await.ok().flatten()
    }

    /// Asks for each `key=?` of `converted` and adds the answers to its parameters; `None`
    /// (with a message) when one is abandoned or invalid.
    async fn fill_secrets(
        &self,
        schema: Option<&Value>,
        converted: params::Converted,
    ) -> Option<Value> {
        let mut value = converted.value;
        for (key, variable) in &converted.from_env {
            let text = match std::env::var(variable) {
                Ok(text) if !text.is_empty() => text,
                _ => {
                    self.error(format!(
                        "{} is taken from the environment variable {}, which is not set",
                        clean(key),
                        clean(variable)
                    ));
                    return None;
                }
            };
            match params::secret_value(schema, key, &text) {
                Ok(v) => {
                    if let Value::Object(object) = &mut value {
                        object.insert(key.clone(), v);
                    }
                }
                Err(e) => {
                    self.error(e);
                    return None;
                }
            }
        }
        if !converted.asks.is_empty() && self.control.is_none() {
            self.error(format!(
                "{}=? asks for a secret on a terminal: give it as {0}=env:VARIABLE",
                clean(&converted.asks[0])
            ));
            return None;
        }
        for key in &converted.asks {
            let Some(text) = self.ask_secret(key).await else {
                self.say(format!("no value given for {}: nothing done", clean(key)));
                return None;
            };
            match params::secret_value(schema, key, &text) {
                Ok(v) => {
                    if let Value::Object(object) = &mut value {
                        object.insert(key.clone(), v);
                    }
                }
                Err(e) => {
                    self.error(e);
                    return None;
                }
            }
        }
        Some(value)
    }

    pub(crate) fn api_error(&self, error: &ApiError) {
        if let Some(failure) = self.failed() {
            // A client that has failed for good: 3 for a refused identity, 4 otherwise.
            let exit = if failure.kind == ConnectionErrorKind::Unauthenticated {
                code::NOT_ALLOWED
            } else {
                code::UNAVAILABLE
            };
            self.exit(exit);
            match &self.out {
                Output::Stream(streams) if streams.json => {
                    let record = crate::plain::ErrorRecord::connection(&failure);
                    streams.write(false, &crate::plain::json(&record));
                }
                _ => self.fail(exit, "connection", format!("connection failed: {failure}")),
            }
            return;
        }
        let exit = exit_code(error);
        match &self.out {
            Output::Stream(streams) if streams.json => {
                self.exit(exit);
                let record = crate::plain::ErrorRecord::engine(error);
                streams.write(false, &crate::plain::json(&record));
            }
            Output::Stream(_) => self.fail(exit, error.code(), error.to_string()),
            Output::Session(_) => self.fail(exit, error.code(), format!("error: {error}")),
        }
    }

    pub(crate) fn state(&self) -> Arc<MirrorState> {
        match &self.known {
            Known::Mirror(mirror) => mirror.state(),
            Known::Fixed(state) => state.clone(),
        }
    }

    fn follow(&self, run: Option<RunId>) {
        *self
            .following
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = run;
    }

    fn width(&self) -> usize {
        match &self.out {
            Output::Session(out) => usize::from(out.terminal_size().width.max(20)),
            Output::Stream(streams) => streams.width,
        }
    }

    /// The schema of a task, from the mirror's catalogue or else from the engine.
    async fn schema(&self, task: &TaskName) -> Result<Option<Value>, Refusal> {
        let state = self.state();
        let catalogue = match &state.catalogue {
            Some(c) => c.clone(),
            None => self.api.catalogue(&self.cx).await?,
        };
        catalogue
            .task(task.as_str())
            .map(|t| t.params_schema.clone())
            .ok_or_else(|| Refusal::Usage(format!("unknown task {task}")))
    }
}

/// Why the caller's roles forbid `command` (named `name` on its line), refused locally
/// instead of reaching the engine (CLIENT §3.6); `None` when allowed or not known yet.
pub(crate) fn forbidden(
    command: &crate::command::Command,
    name: &str,
    state: &MirrorState,
) -> Option<String> {
    let (role, info) = (command.role()?, state.info.as_ref()?);
    if role.granted_by(&info.caller.roles) {
        return None;
    }
    Some(format!(
        "not allowed: {} needs the role {}, and {} has {}",
        clean(name),
        role.name(),
        clean(&info.caller.identity),
        if info.caller.roles.is_empty() {
            "none".to_owned()
        } else {
            clean(&info.caller.roles.join(", "))
        }
    ))
}

// ---------------------------------------------------------------------------------------
// Resolving ids

fn ends_with(id: impl std::fmt::Display, suffix: &IdSuffix) -> bool {
    hex(id).ends_with(suffix.as_str())
}

fn ambiguous(text: &str, lines: Vec<String>) -> String {
    format!(
        "{text} matches several:\n  {}\ngive a longer suffix",
        lines.join("\n  ")
    )
}

/// A run from its full id or a suffix of at least 8 hexadecimal digits: among the runs the
/// mirror knows first, then with `list_runs`.
pub(crate) async fn resolve_run(ctx: &Ctx, text: &str) -> Result<RunId, Refusal> {
    if let Ok(id) = RunId::from_str(text) {
        return Ok(id);
    }
    let suffix = IdSuffix::from_str(text).map_err(|_| {
        Refusal::Usage(format!(
            "invalid run {text:?}: give its id or at least 8 hexadecimal digits"
        ))
    })?;
    if let Some(id) = resolve_known_run(&ctx.state(), text, &suffix)? {
        return Ok(id);
    }
    let page = ctx
        .api
        .list_runs(
            &ctx.cx,
            RunFilter::default().id_suffix(text),
            PageRequest::first().size(10),
        )
        .await?;
    match page.items.as_slice() {
        [one] => Ok(one.id),
        [] => Err(Refusal::Usage(format!("no run ends with {text}"))),
        many => Err(Refusal::Usage(ambiguous(
            text,
            many.iter()
                .map(|r| describe(r.id, r.task.as_str(), r.state))
                .collect(),
        ))),
    }
}

fn describe(id: RunId, task: &str, state: RunState) -> String {
    format!("{id}  {}  {}", clean(task), state_name(state))
}

/// A run among those the mirror knows: `None` when none matches.
fn resolve_known_run(
    state: &MirrorState,
    text: &str,
    suffix: &IdSuffix,
) -> Result<Option<RunId>, String> {
    let found: Vec<_> = state.runs().filter(|r| ends_with(r.id, suffix)).collect();
    match found.as_slice() {
        [] => Ok(None),
        [one] => Ok(Some(one.id)),
        many => Err(ambiguous(
            text,
            many.iter()
                .map(|r| describe(r.id, r.task.as_str(), r.state))
                .collect(),
        )),
    }
}

/// A schedule from its name, or a suffix of its id: the exact name first.
pub(crate) fn resolve_schedule(state: &MirrorState, text: &str) -> Result<ScheduleRef, String> {
    if let Some(s) = state.schedule_named(text) {
        return Ok(ScheduleRef::from(s.id));
    }
    if let Ok(id) = ScheduleId::from_str(text) {
        return Ok(ScheduleRef::from(id));
    }
    if let Ok(suffix) = IdSuffix::from_str(text) {
        let found: Vec<_> = state
            .schedules
            .values()
            .filter(|s| ends_with(s.id, &suffix))
            .collect();
        match found.as_slice() {
            [one] => return Ok(ScheduleRef::from(one.id)),
            [_, _, ..] => {
                return Err(ambiguous(
                    text,
                    found
                        .iter()
                        .map(|s| {
                            format!(
                                "{}  {}",
                                s.id,
                                s.name.as_ref().map_or("", ScheduleName::as_str)
                            )
                        })
                        .collect(),
                ));
            }
            [] => {}
        }
    }
    ScheduleName::try_from(text)
        .map(ScheduleRef::from)
        .map_err(|_| format!("no schedule named or ending with {text}"))
}

fn schedule_label(state: &MirrorState, schedule: &ScheduleRef) -> String {
    match schedule {
        ScheduleRef::Name(name) => name.to_string(),
        ScheduleRef::Id(id) => state
            .schedules
            .get(id)
            .and_then(|s| s.name.as_ref())
            .map_or_else(|| short(id), ToString::to_string),
    }
}

// ---------------------------------------------------------------------------------------
// Runs

fn outcome_line(ctx: &Ctx, run: &Run) -> Line<'static> {
    let mut spans = vec![
        Span::raw(format!("run {} ", short(run.id))),
        Span::styled(state_label(run.state), state_style(run.state)),
    ];
    if let (Some(started), Some(finished)) = (run.started, run.finished) {
        spans.push(Span::raw(format!(
            " in {}",
            seconds(between(started, finished))
        )));
    }
    if let Some(summary) = run.output.as_ref().and_then(|o| o.summary.as_deref()) {
        spans.push(Span::raw(format!("  \"{}\"", clean(summary))));
    }
    if let Some(error) = &run.error {
        spans.push(Span::raw("  "));
        spans.push(Span::styled(clean(error), state_style(run.state)));
    }
    let _ = ctx;
    Line::from(spans)
}

pub(crate) async fn run(ctx: Ctx, args: RunArgs) -> Next {
    let schema = match ctx.schema(&args.task).await {
        Ok(s) => s,
        Err(e) => {
            ctx.refused(e);
            return Next::Done;
        }
    };
    let converted = match params::convert(schema.as_ref(), &args.params) {
        Ok(c) => c,
        Err(e) => {
            ctx.error(e);
            return Next::Done;
        }
    };
    let Some(params) = ctx.fill_secrets(schema.as_ref(), converted).await else {
        return Next::Done;
    };
    let mut options = SubmitOptions::default();
    if let Some(p) = args.priority {
        options = options.priority(p);
    }
    if let Some(k) = &args.key {
        options = options.idempotency_key(k.clone());
    }
    if let Some(t) = args.not_before {
        options = options.not_before(t);
    }
    let id = match ctx.api.submit(&ctx.cx, &args.task, params, options).await {
        Ok(id) => {
            ctx.say(format!("run {id} submitted"));
            id
        }
        Err(ApiError::Duplicate { run }) => {
            ctx.say(format!("run {run} was already submitted with this key"));
            run
        }
        Err(e) => {
            ctx.api_error(&e);
            return Next::Done;
        }
    };
    if args.follow {
        match follow_logs(&ctx, id, None, LogLevel::Trace, args.timeout).await {
            Followed::Finished => match ctx.api.get_run(&ctx.cx, id).await {
                Ok(run) => finished(&ctx, &run),
                Err(ApiError::NotFound { .. }) => lost(&ctx, id, code::INTERRUPTED),
                Err(e) => ctx.api_error(&e),
            },
            Followed::TimedOut(d) => timed_out(&ctx, id, d),
            Followed::Lost => lost(&ctx, id, code::INTERRUPTED),
            Followed::Failed => {}
        }
    } else if args.wait {
        wait(&ctx, id, args.timeout).await;
    } else {
        ctx.result(&json!({ "run_id": id }));
    }
    Next::Done
}

/// The outcome of a finished run: its line, its record with `--output json`, its code.
fn finished(ctx: &Ctx, run: &Run) {
    ctx.lines(vec![outcome_line(ctx, run)]);
    ctx.result(run);
    ctx.exit(outcome_code(run.state));
}

/// A wait that reached its `--timeout`: the run goes on (code 6).
fn timed_out(ctx: &Ctx, id: RunId, after: Duration) {
    let text = format!(
        "run {} still running after {}; it goes on",
        short(id),
        seconds(after)
    );
    ctx.notice(code::TIMEOUT, "timeout", text);
}

/// A run seen before and now unknown: an engine restarted without a persistent store lost
/// it, since an active run is never purged (CLIENT §3.7).
fn lost(ctx: &Ctx, id: RunId, exit: u8) {
    let text = format!(
        "run {} was lost: the engine restarted without a persistent store",
        short(id)
    );
    ctx.notice(exit, "lost", text);
}

async fn wait(ctx: &Ctx, id: RunId, timeout: Option<Duration>) {
    ctx.follow(Some(id));
    match ctx.api.wait(&ctx.cx, id, timeout.unwrap_or(FOREVER)).await {
        Ok(run) => finished(ctx, &run),
        Err(ApiError::Timeout) => timed_out(ctx, id, timeout.unwrap_or_default()),
        Err(ApiError::NotFound { .. }) => lost(ctx, id, code::INTERRUPTED),
        Err(e) => ctx.api_error(&e),
    }
    ctx.follow(None);
}

/// How following a run's logs ended.
enum Followed {
    /// The run is finished.
    Finished,
    /// `--timeout` was reached: the run goes on.
    TimedOut(Duration),
    /// The run is no longer known: lost by an engine restart.
    Lost,
    /// An error, already shown.
    Failed,
}

/// Shows a run's logs, then follows them until the run is finished (or `timeout`).
/// `only` restricts them to one attempt.
async fn follow_logs(
    ctx: &Ctx,
    id: RunId,
    only: Option<u32>,
    level: LogLevel,
    timeout: Option<Duration>,
) -> Followed {
    ctx.follow(Some(id));
    let work = follow_inner(ctx, id, only, level);
    let followed = match timeout {
        Some(t) => tokio::time::timeout(t, work)
            .await
            .unwrap_or(Followed::TimedOut(t)),
        None => work.await,
    };
    ctx.follow(None);
    followed
}

async fn follow_inner(ctx: &Ctx, id: RunId, only: Option<u32>, level: LogLevel) -> Followed {
    let task = |run: &Run| run.task.to_string();
    // The last line shown of each attempt, to join the pages and the live lines.
    let mut shown: Vec<(u32, u64)> = Vec::new();
    let print = |shown: &mut Vec<(u32, u64)>, task: &str, record: &LogRecord| {
        let last = shown
            .iter()
            .find(|(a, _)| *a == record.attempt)
            .map_or(0, |(_, l)| *l);
        if record.line <= last {
            return;
        }
        shown.retain(|(a, _)| *a != record.attempt);
        shown.push((record.attempt, record.line));
        if record.level >= level {
            ctx.lines(vec![log_line(id, task, record, &ctx.zone)]);
            ctx.result(record);
        }
    };
    loop {
        // Subscribe first, then read the pages: a line is in one or the other.
        let cursor = match ctx.state().cursor {
            Some(cursor) => Some(cursor),
            // One-shot mode has no mirror: a snapshot without finished runs gives a cursor.
            None => ctx.api.snapshot(&ctx.cx, 0).await.ok().map(|s| s.cursor),
        };
        let filter = EventFilter::default()
            .kinds([
                EventKind::RunLog,
                EventKind::RunFinished,
                EventKind::RunStarted,
            ])
            .runs([id])
            .min_log_level(LogLevel::Trace);
        let stream = match cursor {
            Some(cursor) => ctx.api.subscribe(&ctx.cx, cursor, filter).await.ok(),
            None => None,
        };
        let run = match ctx.api.get_run(&ctx.cx, id).await {
            Ok(run) => run,
            Err(ApiError::NotFound { .. }) => return Followed::Lost,
            Err(e) => {
                ctx.api_error(&e);
                return Followed::Failed;
            }
        };
        let name = task(&run);
        let attempts: Vec<u32> = match only {
            Some(a) => vec![a],
            None => (1..=run.attempt).collect(),
        };
        for attempt in attempts {
            // Page tokens are opaque: the pages are read from the start, and the lines
            // already shown skipped.
            let mut page = PageRequest::first();
            loop {
                match ctx.api.run_logs(&ctx.cx, id, attempt, page.clone()).await {
                    Ok(p) => {
                        for record in &p.items {
                            print(&mut shown, &name, record);
                        }
                        match p.next_page_token {
                            Some(token) => page = PageRequest::first().after(token),
                            None => break,
                        }
                    }
                    Err(ApiError::NotFound { .. }) => return Followed::Lost,
                    Err(e) => {
                        ctx.api_error(&e);
                        return Followed::Failed;
                    }
                }
            }
        }
        if run.state.is_terminal() {
            return Followed::Finished;
        }
        let Some(mut stream) = stream else {
            // No subscription: read again a little later.
            tokio::time::sleep(Duration::from_millis(500)).await;
            continue;
        };
        loop {
            match stream.next().await {
                Some(Ok(StreamItem::Event(event))) => match &event.payload {
                    EventPayload::RunLog { record, .. } => {
                        if only.is_none_or(|a| a == record.attempt) {
                            print(&mut shown, &name, record);
                        }
                    }
                    // Read the pages once more: the last lines, then the end.
                    EventPayload::RunFinished { .. } => break,
                    _ => {}
                },
                Some(Ok(_)) => {}
                // Lagged, a broken stream or its end: read the pages again, skipping the
                // lines already shown.
                Some(Err(_)) | None => break,
            }
        }
    }
}

pub(crate) async fn cancel(ctx: Ctx, run: String, reason: Option<String>) -> Next {
    let id = match resolve_run(&ctx, &run).await {
        Ok(id) => id,
        Err(e) => {
            ctx.refused(e);
            return Next::Done;
        }
    };
    let state = ctx.state();
    let actor = match state.run(id) {
        Some(r) => Some(r.actor.clone()),
        None => ctx.api.get_run(&ctx.cx, id).await.ok().map(|r| r.actor),
    };
    let caller = state.info.as_ref().map(|i| i.caller.identity.clone());
    match (actor, caller) {
        (Some(actor), Some(caller)) if actor != caller => Next::Confirm {
            question: format!(
                "run {} was started by {}: cancel it? [y/N] ",
                short(id),
                clean(&actor)
            ),
            then: Confirmed::Cancel { run: id, reason },
        },
        _ => {
            do_cancel(&ctx, id, reason).await;
            Next::Done
        }
    }
}

pub(crate) async fn do_cancel(ctx: &Ctx, id: RunId, reason: Option<String>) {
    match ctx.api.cancel(&ctx.cx, id, reason).await {
        Ok(()) => {
            ctx.say(format!("run {} cancelled", short(id)));
            ctx.result(&json!({ "run_id": id, "cancelled": true }));
        }
        // The run is not running, which is what `cancel` asks: code 0 (CLIENT §3.7).
        Err(ApiError::AlreadyFinished { state, .. }) => {
            ctx.say(format!(
                "run {} already finished: {}",
                short(id),
                state_label(state)
            ));
            ctx.result(&json!({ "run_id": id, "cancelled": false, "state": state }));
        }
        Err(e) => ctx.api_error(&e),
    }
}

pub(crate) async fn runs(
    ctx: Ctx,
    states: Vec<RunState>,
    task: Option<TaskName>,
    since: Option<Since>,
    limit: Option<u32>,
) -> Next {
    let mut filter = RunFilter::default().states(states);
    if let Some(task) = task {
        filter = filter.tasks([task]);
    }
    if let Some(since) = since {
        let from = match since {
            Since::At(at) => at,
            Since::Ago(d) => {
                let d = jiff::SignedDuration::try_from(d).unwrap_or(jiff::SignedDuration::MAX);
                Timestamp::now().checked_sub(d).unwrap_or(Timestamp::MIN)
            }
        };
        filter = filter.created(TimeRange::new(Some(from), None));
    }
    let page = match ctx
        .api
        .list_runs(
            &ctx.cx,
            filter,
            PageRequest::first().size(limit.unwrap_or(20)),
        )
        .await
    {
        Ok(page) => page,
        Err(e) => {
            ctx.api_error(&e);
            return Next::Done;
        }
    };
    ctx.result(&page);
    if page.items.is_empty() {
        ctx.say("no runs");
        return Next::Done;
    }
    let now = Timestamp::now();
    let rows: Vec<Vec<String>> = page
        .items
        .iter()
        .map(|r| {
            vec![
                short(r.id),
                r.task.to_string(),
                state_name(r.state).to_owned(),
                date_time(r.created, &ctx.zone),
                r.started
                    .map(|s| seconds(between(s, r.finished.unwrap_or(now))))
                    .unwrap_or_default(),
                r.actor.clone(),
                r.output_summary
                    .clone()
                    .or_else(|| r.error.clone())
                    .unwrap_or_default(),
            ]
        })
        .collect();
    ctx.lines(table(
        &["run", "task", "state", "created", "time", "actor", "result"],
        &rows,
        ctx.width(),
    ));
    Next::Done
}

pub(crate) async fn show(ctx: Ctx, run: String) -> Next {
    let id = match resolve_run(&ctx, &run).await {
        Ok(id) => id,
        Err(e) => {
            ctx.refused(e);
            return Next::Done;
        }
    };
    let run = match ctx.api.get_run(&ctx.cx, id).await {
        Ok(run) => run,
        Err(e) => {
            ctx.api_error(&e);
            return Next::Done;
        }
    };
    ctx.result(&run);
    let z = &ctx.zone;
    let field = |name: &str, value: String| {
        Line::from(vec![
            Span::styled(
                format!("{name:<12}"),
                Style::new().add_modifier(Modifier::BOLD),
            ),
            Span::raw(clean(&value)),
        ])
    };
    let mut lines = vec![
        field("run", run.id.to_string()),
        field("task", run.task.to_string()),
        Line::from(vec![
            Span::styled(
                format!("{:<12}", "state"),
                Style::new().add_modifier(Modifier::BOLD),
            ),
            Span::styled(state_label(run.state), state_style(run.state)),
        ]),
        field("actor", run.actor.clone()),
        field("origin", format!("{:?}", run.origin)),
        field("priority", format!("{:?}", run.priority).to_lowercase()),
        field("created", date_time(run.created, z)),
    ];
    if let Some(t) = run.started {
        lines.push(field("started", date_time(t, z)));
    }
    if let Some(t) = run.finished {
        lines.push(field("finished", date_time(t, z)));
    }
    if let Some(t) = run.not_before {
        lines.push(field("not before", date_time(t, z)));
    }
    lines.push(field("params", run.params.to_string()));
    for a in &run.attempts {
        let mut text = format!("{}  started {}", a.number, date_time(a.started, z));
        if let Some(end) = a.ended {
            text.push_str(&format!("  took {}", seconds(between(a.started, end))));
        }
        if let Some(outcome) = &a.outcome {
            text.push_str(&format!("  {outcome:?}"));
        }
        if let Some(error) = &a.error {
            text.push_str(&format!("  {error}"));
        }
        lines.push(field("attempt", text));
    }
    if let Some(output) = &run.output {
        if let Some(summary) = &output.summary {
            lines.push(field("output", summary.clone()));
        }
        if let Some(data) = &output.data {
            lines.push(field("data", data.to_string()));
        }
    }
    if let Some(error) = &run.error {
        lines.push(field("error", error.clone()));
    }
    ctx.lines(lines);
    Next::Done
}

pub(crate) async fn logs(
    ctx: Ctx,
    run: String,
    attempt: Option<u32>,
    level: Option<LogLevel>,
    follow: bool,
) -> Next {
    let id = match resolve_run(&ctx, &run).await {
        Ok(id) => id,
        Err(e) => {
            ctx.refused(e);
            return Next::Done;
        }
    };
    let level = level.unwrap_or(LogLevel::Trace);
    if follow {
        // `logs -f` follows logs, not results: 0 once the run is finished, whatever its
        // outcome, or lost (CLIENT §3.7).
        if let Followed::Lost = follow_logs(&ctx, id, attempt, level, None).await {
            lost(&ctx, id, code::OK);
        }
        return Next::Done;
    }
    let record = match ctx.api.get_run(&ctx.cx, id).await {
        Ok(r) => r,
        Err(e) => {
            ctx.api_error(&e);
            return Next::Done;
        }
    };
    let attempts: Vec<u32> = match attempt {
        Some(a) => vec![a],
        None => (1..=record.attempt).collect(),
    };
    let mut any = false;
    let mut records = Vec::new();
    for a in attempts {
        let mut page = PageRequest::first();
        loop {
            match ctx.api.run_logs(&ctx.cx, id, a, page.clone()).await {
                Ok(p) => {
                    let lines: Vec<Line<'static>> = p
                        .items
                        .iter()
                        .filter(|r| r.level >= level)
                        .map(|r| log_line(id, record.task.as_str(), r, &ctx.zone))
                        .collect();
                    any |= !lines.is_empty();
                    ctx.lines(lines);
                    records.extend(p.items.into_iter().filter(|r| r.level >= level));
                    match p.next_page_token {
                        Some(token) => page = PageRequest::first().after(token),
                        None => break,
                    }
                }
                Err(e) => {
                    ctx.api_error(&e);
                    return Next::Done;
                }
            }
        }
    }
    if !any {
        ctx.say("no log lines");
    }
    ctx.result(&json!({ "run_id": id, "records": records }));
    Next::Done
}

// ---------------------------------------------------------------------------------------
// Schedules

fn trigger_text(trigger: &Trigger) -> String {
    match trigger {
        Trigger::Cron {
            expression,
            time_zone,
        } => format!("cron {expression} {time_zone}"),
        Trigger::Interval { period, start } => {
            let mut text = format!("every {}", display::elapsed(*period));
            if let Some(start) = start {
                text.push_str(&format!(" from {start}"));
            }
            text
        }
        Trigger::Once {
            local_time,
            time_zone,
        } => format!("at {local_time} {time_zone}"),
        _ => "trigger".to_owned(),
    }
}

pub(crate) fn schedules(ctx: &Ctx) {
    let state = ctx.state();
    ctx.result(&state.schedules.values().collect::<Vec<_>>());
    if state.schedules.is_empty() {
        ctx.say("no schedules");
        return;
    }
    let rows: Vec<Vec<String>> = state
        .schedules
        .values()
        .map(|s| {
            vec![
                s.name.as_ref().map(ToString::to_string).unwrap_or_default(),
                short(s.id),
                s.task.to_string(),
                format!("{:?}", s.state).to_lowercase(),
                trigger_text(&s.trigger),
                s.next_fires
                    .first()
                    .map(|t| date_time(*t, &ctx.zone))
                    .unwrap_or_default(),
            ]
        })
        .collect();
    ctx.lines(table(
        &["name", "id", "task", "state", "trigger", "next fire"],
        &rows,
        ctx.width(),
    ));
}

pub(crate) async fn schedule_action(ctx: Ctx, which: &'static str, text: String) -> Next {
    let state = ctx.state();
    let schedule = match resolve_schedule(&state, &text) {
        Ok(s) => s,
        Err(e) => {
            ctx.error(e);
            return Next::Done;
        }
    };
    let label = clean(&schedule_label(&state, &schedule));
    match which {
        "pause" => match ctx.api.pause_schedule(&ctx.cx, &schedule).await {
            Ok(s) => {
                ctx.say(format!("schedule {label} paused"));
                ctx.result(&s);
            }
            Err(e) => ctx.api_error(&e),
        },
        "resume" => match ctx.api.resume_schedule(&ctx.cx, &schedule).await {
            Ok(s) => {
                ctx.say(format!("schedule {label} resumed"));
                ctx.result(&s);
            }
            Err(e) => ctx.api_error(&e),
        },
        "show" => match ctx.api.get_schedule(&ctx.cx, &schedule).await {
            Ok(s) => {
                ctx.result(&s);
                let sum = &s.summary;
                let mut lines = vec![
                    format!("schedule    {}", sum.id),
                    format!(
                        "name        {}",
                        sum.name
                            .as_ref()
                            .map(ToString::to_string)
                            .unwrap_or_default()
                    ),
                    format!("kind        {:?}", sum.kind).to_lowercase(),
                    format!("task        {}", sum.task),
                    format!("trigger     {}", trigger_text(&sum.trigger)),
                    format!("state       {:?}", sum.state).to_lowercase(),
                    format!("misfire     {:?}", sum.misfire),
                    format!("overlap     {:?}", sum.overlap).to_lowercase(),
                    format!("params      {}", s.params),
                ];
                if let Some(j) = sum.jitter {
                    lines.push(format!("jitter      {}", seconds(j)));
                }
                for t in &sum.next_fires {
                    lines.push(format!("next fire   {}", date_time(*t, &ctx.zone)));
                }
                ctx.lines(lines.into_iter().map(|l| Line::raw(clean(&l))).collect());
            }
            Err(e) => ctx.api_error(&e),
        },
        // A skipped fire is a result, not an error: code 0 (CLIENT §3.7).
        _ => match ctx.api.trigger_schedule(&ctx.cx, &schedule).await {
            Ok(outcome) => {
                match &outcome {
                    TriggerOutcome::Fired { run } => {
                        ctx.say(format!("schedule {label} fired: run {run}"));
                    }
                    TriggerOutcome::Skipped { reason } => {
                        ctx.say(format!("schedule {label} skipped: {reason}"));
                    }
                    _ => ctx.say(format!("schedule {label} triggered")),
                }
                ctx.result(&outcome);
            }
            Err(e) => ctx.api_error(&e),
        },
    }
    Next::Done
}

fn trigger_of(ctx: &Ctx, args: &TriggerArgs) -> Trigger {
    match args {
        TriggerArgs::Cron { expression, zone } => {
            Trigger::cron_in(expression.clone(), zone.clone())
        }
        TriggerArgs::Every { period, start } => {
            if let Some(start) = start {
                ctx.say(format!("start: {start}"));
            }
            Trigger::Interval {
                period: *period,
                start: *start,
            }
        }
        TriggerArgs::At {
            when: When::Instant(at),
            ..
        } => Trigger::once_at(*at),
        TriggerArgs::At {
            when: When::Local(local),
            zone,
        } => Trigger::once_local(*local, zone.clone()),
    }
}

fn next_fires(ctx: &Ctx, fires: &[Timestamp]) -> String {
    if fires.is_empty() {
        return "no next fire".to_owned();
    }
    let list: Vec<String> = fires.iter().map(|t| date_time(*t, &ctx.zone)).collect();
    format!("next fires: {}", list.join(", "))
}

pub(crate) async fn schedule_create(ctx: Ctx, args: ScheduleArgs) -> Next {
    let task = match TaskName::try_from(args.target.as_str()) {
        Ok(t) => t,
        Err(e) => {
            ctx.error(e.to_string());
            return Next::Done;
        }
    };
    let schema = match ctx.schema(&task).await {
        Ok(s) => s,
        Err(e) => {
            ctx.refused(e);
            return Next::Done;
        }
    };
    let converted = match params::convert(schema.as_ref(), args.params.as_deref().unwrap_or(&[])) {
        Ok(c) => c,
        Err(e) => {
            ctx.error(e);
            return Next::Done;
        }
    };
    let Some(trigger) = args.trigger.as_ref() else {
        ctx.error("give one of --cron, --every and --at");
        return Next::Done;
    };
    let Some(params) = ctx.fill_secrets(schema.as_ref(), converted).await else {
        return Next::Done;
    };
    let mut spec = ScheduleSpec::new(task, trigger_of(&ctx, trigger)).params(params);
    if let Some(name) = args.name {
        spec = spec.name(name);
    }
    if let Some(m) = args.misfire {
        spec = spec.misfire(m);
    }
    if let Some(o) = args.overlap {
        spec = spec.overlap(o);
    }
    if let Some(j) = args.jitter {
        spec = spec.jitter(j);
    }
    if args.paused {
        spec = spec.enabled(false);
    }
    match ctx.api.create_schedule(&ctx.cx, spec).await {
        Ok(s) => {
            ctx.say(format!(
                "schedule {} created; {}",
                s.summary.id,
                next_fires(&ctx, &s.summary.next_fires)
            ));
            ctx.result(&s);
        }
        Err(e) => ctx.api_error(&e),
    }
    Next::Done
}

pub(crate) async fn schedule_update(ctx: Ctx, args: ScheduleArgs) -> Next {
    let state = ctx.state();
    let schedule = match resolve_schedule(&state, &args.target) {
        Ok(s) => s,
        Err(e) => {
            ctx.error(e);
            return Next::Done;
        }
    };
    let mut update = ScheduleUpdate::default();
    if let Some(pairs) = &args.params {
        let task = match ctx.api.get_schedule(&ctx.cx, &schedule).await {
            Ok(s) => s.summary.task,
            Err(e) => {
                ctx.api_error(&e);
                return Next::Done;
            }
        };
        let schema = match ctx.schema(&task).await {
            Ok(s) => s,
            Err(e) => {
                ctx.refused(e);
                return Next::Done;
            }
        };
        let converted = match params::convert(schema.as_ref(), pairs) {
            Ok(c) => c,
            Err(e) => {
                ctx.error(e);
                return Next::Done;
            }
        };
        let Some(params) = ctx.fill_secrets(schema.as_ref(), converted).await else {
            return Next::Done;
        };
        update = update.params(params);
    }
    if let Some(t) = &args.trigger {
        update = update.trigger(trigger_of(&ctx, t));
    }
    if let Some(name) = args.name {
        update = update.name(name);
    }
    if let Some(m) = args.misfire {
        update = update.misfire(m);
    }
    if let Some(o) = args.overlap {
        update = update.overlap(o);
    }
    if let Some(j) = args.jitter {
        update = update.jitter(j);
    }
    match ctx.api.update_schedule(&ctx.cx, &schedule, update).await {
        Ok(s) => {
            ctx.say(format!(
                "schedule {} updated; {}",
                s.summary.id,
                next_fires(&ctx, &s.summary.next_fires)
            ));
            ctx.result(&s);
        }
        Err(e) => ctx.api_error(&e),
    }
    Next::Done
}

pub(crate) fn schedule_delete(ctx: &Ctx, text: &str) -> Next {
    let state = ctx.state();
    match resolve_schedule(&state, text) {
        Ok(schedule) => {
            let label = clean(&schedule_label(&state, &schedule));
            Next::Confirm {
                question: format!("delete schedule {label}? [y/N] "),
                then: Confirmed::DeleteSchedule { schedule, label },
            }
        }
        Err(e) => {
            ctx.error(e);
            Next::Done
        }
    }
}

/// Runs a confirmed action.
pub(crate) async fn confirmed(ctx: Ctx, action: Confirmed) -> Next {
    match action {
        Confirmed::Cancel { run, reason } => do_cancel(&ctx, run, reason).await,
        Confirmed::DeleteSchedule { schedule, label } => {
            match ctx.api.delete_schedule(&ctx.cx, &schedule).await {
                Ok(()) => {
                    ctx.say(format!("schedule {label} deleted"));
                    ctx.result(&json!({ "schedule": label, "deleted": true }));
                }
                Err(e) => ctx.api_error(&e),
            }
        }
        Confirmed::Shutdown(mode) => match ctx.api.shutdown(&ctx.cx, mode).await {
            Ok(()) => {
                ctx.say("the engine is shutting down");
                ctx.result(&json!({ "shutdown": true }));
            }
            Err(e) => ctx.api_error(&e),
        },
    }
    Next::Done
}

pub(crate) async fn reconnect(ctx: Ctx) -> Next {
    match &ctx.reconnect {
        None => ctx.say("reconnect does not apply: this console runs in process"),
        Some(r) => match r.reconnect().await {
            Ok(()) => ctx.say("reconnecting"),
            Err(e) => ctx.error(format!("reconnect failed: {}", clean(&e))),
        },
    }
    Next::Done
}

/// The catalogue as a table.
pub(crate) async fn tasks(ctx: Ctx, tag: Option<String>) -> Next {
    let catalogue = match ctx.state().catalogue.clone() {
        Some(c) => c,
        None => match ctx.api.catalogue(&ctx.cx).await {
            Ok(c) => c,
            Err(e) => {
                ctx.api_error(&e);
                return Next::Done;
            }
        },
    };
    let entries: Vec<_> = catalogue
        .tasks
        .iter()
        .filter(|t| tag.as_ref().is_none_or(|tag| t.tags.contains(tag)))
        .collect();
    ctx.result(&entries);
    let rows: Vec<Vec<String>> = entries
        .iter()
        .map(|t| {
            vec![
                t.name.to_string(),
                t.description.lines().next().unwrap_or_default().to_owned(),
                t.tags.join(", "),
            ]
        })
        .collect();
    if rows.is_empty() {
        ctx.say("no tasks");
    } else {
        ctx.lines(table(&["task", "description", "tags"], &rows, ctx.width()));
    }
    Next::Done
}

/// A task's description, parameters and policy.
pub(crate) async fn task(ctx: Ctx, name: TaskName) -> Next {
    let catalogue = match ctx.state().catalogue.clone() {
        Some(c) => c,
        None => match ctx.api.catalogue(&ctx.cx).await {
            Ok(c) => c,
            Err(e) => {
                ctx.api_error(&e);
                return Next::Done;
            }
        },
    };
    let Some(entry) = catalogue.task(name.as_str()) else {
        ctx.error(format!("unknown task {name}"));
        return Next::Done;
    };
    ctx.result(entry);
    let mut lines = vec![Line::styled(
        entry.name.to_string(),
        Style::new().add_modifier(Modifier::BOLD),
    )];
    for l in entry.description.lines() {
        lines.push(Line::raw(format!("  {}", clean(l))));
    }
    let hint = params::hint(entry.params_schema.as_ref());
    lines.push(Line::raw(format!(
        "parameters  {}",
        if hint.is_empty() {
            "none".to_owned()
        } else {
            clean(&hint)
        }
    )));
    if let Some(props) = entry
        .params_schema
        .as_ref()
        .and_then(|s| s.get("properties"))
        .and_then(Value::as_object)
    {
        for (key, p) in props {
            let mut text = format!("  {key}");
            if p.get("writeOnly") == Some(&Value::Bool(true)) {
                text.push_str("  (secret: give it as key=?)");
            }
            if let Some(d) = p.get("description").and_then(Value::as_str) {
                text.push_str(&format!("  {d}"));
            }
            lines.push(Line::raw(clean(&text)));
        }
    }
    let policy = &entry.policy;
    let mut text = format!("policy      priority {:?}", policy.priority).to_lowercase();
    if let Some(t) = policy.timeout {
        text.push_str(&format!(", timeout {}", seconds(t)));
    }
    if let Some(n) = policy.max_concurrent {
        text.push_str(&format!(", at most {n} at once"));
    }
    lines.push(Line::raw(text));
    if !entry.tags.is_empty() {
        lines.push(Line::raw(clean(&format!(
            "tags        {}",
            entry.tags.join(", ")
        ))));
    }
    ctx.lines(lines);
    Next::Done
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::panic, reason = "tests")]

    use taskfab_api::{Origin, Priority, ScheduleSummary};

    use super::*;

    fn run(id: &str) -> taskfab_api::RunSummary {
        Run::queued(
            id.parse().unwrap(),
            TaskName::try_from("backup").unwrap(),
            serde_json::json!({}),
            "tester",
            Origin::Request,
            Priority::Normal,
            Timestamp::now(),
        )
        .summary()
    }

    #[test]
    fn two_runs_sharing_their_last_8_digits() {
        let a = run("0190a5b2-7c3d-7e4f-8a9b-aaaa3f2a9c1e");
        let b = run("0190a5b2-7c3d-7e4f-8a9b-bbbb3f2a9c1e");
        let mut state = MirrorState::default();
        state.active_runs.insert(a.id, a.clone());
        state.finished_runs.push_front(b.clone());
        let resolve =
            |text: &str| resolve_known_run(&state, text, &IdSuffix::from_str(text).unwrap());
        let error = resolve("3f2a9c1e").unwrap_err();
        assert!(error.contains("matches several"), "{error}");
        assert!(error.contains(&a.id.to_string()) && error.contains(&b.id.to_string()));
        assert!(error.contains("give a longer suffix"));
        // A longer suffix, hyphens ignored.
        assert_eq!(resolve("aaaa3f2a9c1e").unwrap(), Some(a.id));
        assert_eq!(resolve("8a9b-bbbb3f2a9c1e").unwrap(), Some(b.id));
        assert_eq!(resolve("00000000").unwrap(), None);
        assert!(IdSuffix::from_str("3f2a9c1").is_err());
    }

    fn schedule(id: &str, name: Option<&str>) -> ScheduleSummary {
        let mut s: ScheduleSummary = serde_json::from_value(serde_json::json!({
            "id": id,
            "kind": "runtime",
            "task": "backup",
            "trigger": {"interval": {"period": "60s"}},
            "misfire": "skip",
            "overlap": "skip",
            "enabled": true,
            "state": "active",
            "next_fires": [],
            "created": "2026-12-10T00:00:00Z",
            "created_by": "tester",
            "updated": "2026-12-10T00:00:00Z",
            "updated_by": "tester"
        }))
        .unwrap();
        s.name = name.map(|n| ScheduleName::try_from(n).unwrap());
        s
    }

    #[test]
    fn two_schedules_sharing_their_last_8_digits() {
        let a = schedule("0190a5b2-7c3d-7e4f-8a9b-aaaa12345678", Some("nightly"));
        let b = schedule("0190a5b2-7c3d-7e4f-8a9b-bbbb12345678", None);
        let mut state = MirrorState::default();
        state.schedules.insert(a.id, a.clone());
        state.schedules.insert(b.id, b.clone());
        let error = resolve_schedule(&state, "12345678").unwrap_err();
        assert!(error.contains("give a longer suffix"), "{error}");
        assert_eq!(
            resolve_schedule(&state, "bbbb12345678").unwrap(),
            ScheduleRef::from(b.id)
        );
        // The exact name first.
        assert_eq!(
            resolve_schedule(&state, "nightly").unwrap(),
            ScheduleRef::from(a.id)
        );
        // An unknown name goes to the engine, which answers NotFound.
        assert_eq!(
            resolve_schedule(&state, "weekly").unwrap(),
            ScheduleRef::from(ScheduleName::try_from("weekly").unwrap())
        );
    }
}
