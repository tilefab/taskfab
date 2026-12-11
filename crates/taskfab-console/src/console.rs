//! The interactive console: a terminal session over a mirror of the engine.

use std::fmt;
use std::future::pending;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::AtomicU8;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use jiff::Timestamp;
use jiff::tz::TimeZone;
use taskfab_api::async_trait::async_trait;
use taskfab_api::secrets::SecretPaths;
use taskfab_api::{
    ApiError, CallContext, EngineApi, EventFilter, EventKind, EventPayload, EventStream, LogLevel,
    RunState, ShutdownMode, StreamItem, TaskName,
};
use taskfab_mirror::{
    ConnectionState, Mirror, MirrorChange, MirrorChanges, MirrorOptions, MirrorState,
};
use tilefab::{
    AfterClose, Color, EditorConfig, History, Line, Modifier, Session, SessionEvent,
    SessionOptions, SessionStatus, Span, StatusRow, Style,
};
use tokio::sync::watch;
use tokio_stream::StreamExt;

use crate::command::{self, COMMANDS, Command, SCHEDULE_USAGE};
use crate::complete::{Complete, Hint, StateSource};
use crate::display::{self, clean, event_line, log_line, short, status_row};
use crate::ops::{self, Confirmed, Ctx, Known, Next, Op, Output};

/// The grace of `shutdown` without `--drain`.
const DEFAULT_DRAIN: Duration = Duration::from_secs(30);

/// How a console reconnects its client: implemented by the binary over `taskfab-client`.
#[async_trait]
pub trait Reconnect: Send + Sync + 'static {
    /// Reads the token and certificate files again and connects as if new.
    async fn reconnect(&self) -> Result<(), String>;
}

/// How a console is built.
#[derive(Clone, Default)]
#[non_exhaustive]
pub struct ConsoleOptions {
    connection: Option<watch::Receiver<ConnectionState>>,
    reconnect: Option<Arc<dyn Reconnect>>,
    history: Option<PathBuf>,
    context: Option<CallContext>,
    finished_runs: Option<u32>,
}

impl fmt::Debug for ConsoleOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConsoleOptions")
            .field("connection", &self.connection.is_some())
            .field("reconnect", &self.reconnect.is_some())
            .field("history", &self.history)
            .field("context", &self.context)
            .field("finished_runs", &self.finished_runs)
            .finish()
    }
}

impl ConsoleOptions {
    /// The connection state of a remote engine, shown in the prompt and given to the mirror.
    pub fn connection(mut self, connection: watch::Receiver<ConnectionState>) -> Self {
        self.connection = Some(connection);
        self
    }

    /// How the `reconnect` command connects again.
    pub fn reconnect(mut self, reconnect: impl Reconnect) -> Self {
        self.reconnect = Some(Arc::new(reconnect));
        self
    }

    /// The history file (default: a history in memory only).
    pub fn history(mut self, path: impl Into<PathBuf>) -> Self {
        self.history = Some(path.into());
        self
    }

    /// The context of the console's calls (default: the local actor `console`).
    pub fn context(mut self, context: CallContext) -> Self {
        self.context = Some(context);
        self
    }

    /// The finished runs the console's mirror keeps (default 200).
    pub fn finished_runs(mut self, n: u32) -> Self {
        self.finished_runs = Some(n);
        self
    }
}

/// Why a console could not be opened.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ConsoleError {
    /// The terminal could not be set up.
    #[error("the terminal could not be set up: {0}")]
    Terminal(#[source] io::Error),
    /// The history file cannot be opened.
    #[error("the history file {} cannot be opened: {source}", path.display())]
    History {
        /// The file.
        path: PathBuf,
        /// Why.
        #[source]
        source: io::Error,
    },
}

/// An interactive console over an `EngineApi`.
pub struct Console {
    session: Session,
    api: Arc<dyn EngineApi>,
    options: ConsoleOptions,
}

impl fmt::Debug for Console {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Console")
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

fn session_options(options: &ConsoleOptions) -> Result<SessionOptions, ConsoleError> {
    // Lines are recorded once parsed, and never when they hold a secret.
    let editor = EditorConfig::default().auto_history(false);
    let capacity = editor.history_capacity;
    let mut session = SessionOptions::new(Line::raw("taskfab › "))
        .editor(editor)
        .after_close(AfterClose::Discard);
    if let Some(path) = &options.history {
        let (history, error) = History::with_file(path, capacity);
        if let Some(source) = error
            && source.kind() != io::ErrorKind::NotFound
        {
            return Err(ConsoleError::History {
                path: path.clone(),
                source,
            });
        }
        session = session.history(history);
    }
    Ok(session)
}

impl Console {
    /// Opens a console on the terminal: `Ok(None)` when stdin or stdout is not a terminal.
    pub fn open(
        api: Arc<dyn EngineApi>,
        options: ConsoleOptions,
    ) -> Result<Option<Self>, ConsoleError> {
        let session_options = session_options(&options)?;
        match Session::open(session_options) {
            Ok(Some(session)) => Ok(Some(Self {
                session,
                api,
                options,
            })),
            Ok(None) => Ok(None),
            Err(e) => Err(ConsoleError::Terminal(e)),
        }
    }

    /// A console on a simulated terminal of `size`, for tests.
    #[cfg(feature = "testing")]
    pub fn simulated(
        api: Arc<dyn EngineApi>,
        options: ConsoleOptions,
        size: tilefab::Size,
    ) -> Result<(Self, tilefab::SimulatedTerminal), ConsoleError> {
        let session_options = session_options(&options)?;
        let (session, terminal) =
            Session::open_simulated(session_options, size).map_err(ConsoleError::Terminal)?;
        Ok((
            Self {
                session,
                api,
                options,
            },
            terminal,
        ))
    }

    /// Runs the console until the user quits (`quit`, Ctrl+D) or the engine has stopped.
    /// Must be called within a tokio runtime.
    pub async fn run(self) {
        let Self {
            session,
            api,
            options,
        } = self;
        let Some(cx) = options
            .context
            .clone()
            .or_else(|| CallContext::local("console").ok())
        else {
            let _ = session.finish(Some("no valid call context")).await;
            return;
        };
        let mut mirror_options = MirrorOptions::default().context(cx.clone());
        if let Some(n) = options.finished_runs {
            mirror_options = mirror_options.finished_runs(n);
        }
        if let Some(connection) = &options.connection {
            mirror_options = mirror_options.connection(connection.clone());
        }
        let mirror = Mirror::new(api.clone(), mirror_options);
        let changes = mirror.subscribe();
        let source: StateSource = {
            let mirror = mirror.clone();
            Arc::new(move || mirror.state())
        };
        let mut ticker = tokio::time::interval(Duration::from_millis(250));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let runner = Runner {
            ctx: Ctx {
                api,
                cx,
                out: Output::Session(session.writer()),
                known: Known::Mirror(mirror),
                zone: TimeZone::try_system().unwrap_or(TimeZone::UTC),
                following: Arc::new(Mutex::new(None)),
                reconnect: options.reconnect.clone(),
                control: Some(session.control()),
                secret: Arc::new(Mutex::new(None)),
                code: Arc::new(AtomicU8::new(0)),
                connection: options.connection.clone(),
            },
            status: session.status(),
            session,
            changes,
            source,
            logs: None,
            log_level: LogLevel::Warn,
            tasks: None,
            logs_on: true,
            busy: None,
            pending: None,
            dropped: 0,
            prompt: String::new(),
            tick: 0,
            rows_shown: false,
            ticker,
            synced: false,
        };
        runner.run().await;
    }
}

/// The lines of `help`, or of `help <topic>`.
pub(crate) fn help_lines(topic: Option<&str>) -> Result<Vec<Line<'static>>, String> {
    Ok(match topic {
        None => COMMANDS
            .iter()
            .map(|c| {
                Line::from(vec![
                    Span::styled(
                        format!("{:<10}", c.name),
                        Style::new().add_modifier(Modifier::BOLD),
                    ),
                    Span::raw(c.text),
                ])
            })
            .collect(),
        Some("schedule") => SCHEDULE_USAGE.iter().map(|u| Line::raw(*u)).collect(),
        Some(name) => match COMMANDS.iter().find(|c| c.name == name) {
            Some(c) => vec![Line::raw(c.usage), Line::raw(format!("  {}", c.text))],
            None => return Err(format!("unknown command {name:?}")),
        },
    })
}

/// The grace of `shutdown [--drain d]`, and its mode.
pub(crate) fn shutdown_mode(drain: Option<Duration>) -> (Duration, ShutdownMode) {
    let grace = drain.unwrap_or(DEFAULT_DRAIN);
    let mode = if grace.is_zero() {
        ShutdownMode::Now
    } else {
        ShutdownMode::Drain { grace }
    };
    (grace, mode)
}

/// One step of the loop.
enum Step {
    Input(io::Result<SessionEvent>),
    Change(Option<MirrorChange>),
    Log(Box<Option<Result<StreamItem, ApiError>>>),
    Done(Next),
    Tick,
}

struct Runner {
    session: Session,
    status: SessionStatus,
    ctx: Ctx,
    changes: MirrorChanges,
    source: StateSource,
    /// The second subscription, for the logs shown in the output area.
    logs: Option<EventStream>,
    log_level: LogLevel,
    /// The tasks shown; `None`: all.
    tasks: Option<Vec<TaskName>>,
    logs_on: bool,
    /// The operation in progress: no other command starts meanwhile.
    busy: Option<Op>,
    /// An action waiting for its confirmation.
    pending: Option<Confirmed>,
    /// Lines not shown because the terminal lagged.
    dropped: u64,
    prompt: String,
    tick: usize,
    rows_shown: bool,
    ticker: tokio::time::Interval,
    synced: bool,
}

async fn next_log(logs: &mut Option<EventStream>) -> Option<Result<StreamItem, ApiError>> {
    match logs {
        Some(stream) => stream.next().await,
        None => pending().await,
    }
}

async fn next_done(busy: &mut Option<Op>) -> Next {
    match busy {
        Some(op) => op.as_mut().await,
        None => pending().await,
    }
}

impl Runner {
    fn state(&self) -> Arc<MirrorState> {
        self.ctx.state()
    }

    async fn run(mut self) {
        let message = loop {
            self.refresh_prompt();
            let step = tokio::select! {
                event = self.session.next_event() => Step::Input(event),
                change = self.changes.recv() => Step::Change(change),
                item = next_log(&mut self.logs) => Step::Log(Box::new(item)),
                next = next_done(&mut self.busy) => Step::Done(next),
                _ = self.ticker.tick() => Step::Tick,
            };
            let quit = match step {
                Step::Input(event) => self.on_input(event),
                Step::Change(change) => self.on_change(change).await,
                Step::Log(item) => {
                    self.on_log(*item);
                    None
                }
                Step::Done(next) => {
                    self.end_busy();
                    self.on_next(next);
                    None
                }
                Step::Tick => {
                    self.on_tick();
                    None
                }
            };
            if let Some(message) = quit {
                break message;
            }
            // The second subscription, closed by `filter`, a lag or a broken stream, is
            // opened again at once: a live log line is never replayed.
            if self.synced && self.logs_on && self.logs.is_none() && !self.state().stale {
                self.open_logs().await;
            }
        };
        // An operation still running ends with the console.
        self.end_busy();
        self.logs = None;
        let _ = self.session.finish(Some(&message)).await;
    }

    // -----------------------------------------------------------------------------------
    // Output

    /// Writes an event line without ever waiting for the terminal: when it lags, lines are
    /// dropped and counted, and the count is printed as soon as it can be.
    fn emit(&mut self, line: Line<'static>) {
        let Output::Session(out) = &self.ctx.out else {
            return;
        };
        let mut out = out.clone();
        if self.dropped > 0 {
            let summary = Line::styled(
                format!("… {} events not shown", self.dropped),
                Style::new().add_modifier(Modifier::DIM),
            );
            match out.try_write_lines([summary]) {
                Ok(()) => self.dropped = 0,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    self.dropped += 1;
                    return;
                }
                Err(_) => return,
            }
        }
        if let Err(e) = out.try_write_lines([line])
            && e.kind() == io::ErrorKind::WouldBlock
        {
            self.dropped += 1;
        }
    }

    fn rows(&self, state: &MirrorState) -> Vec<StatusRow> {
        let now = Timestamp::now();
        let mut running: Vec<_> = state
            .active_runs
            .values()
            .filter(|r| r.state == RunState::Running)
            .filter(|r| self.shows_task(r.task.as_str()))
            .collect();
        running.sort_by_key(|r| (r.started, r.id));
        running
            .into_iter()
            .map(|r| StatusRow::Line(status_row(r, now, self.tick)))
            .collect()
    }

    fn refresh_rows(&mut self) {
        let rows = self.rows(&self.state());
        if rows.is_empty() && !self.rows_shown {
            return;
        }
        self.rows_shown = !rows.is_empty();
        self.status.set(rows);
    }

    fn shows_task(&self, task: &str) -> bool {
        self.tasks
            .as_ref()
            .is_none_or(|tasks| tasks.iter().any(|t| t.as_str() == task))
    }

    fn base_prompt(&self) -> Line<'static> {
        let state = self.state();
        let name = state
            .info
            .as_ref()
            .map_or_else(|| "taskfab".to_owned(), |i| clean(&i.name));
        let mut spans = vec![Span::styled(
            name,
            Style::new().add_modifier(Modifier::BOLD),
        )];
        let note = match &state.connection {
            Some(ConnectionState::Failed { error }) => Some((
                format!(" (failed: {}; reconnect)", clean(&error.message)),
                Color::Red,
            )),
            Some(ConnectionState::Connecting | ConnectionState::Reconnecting { .. }) => {
                Some((" (reconnecting…)".to_owned(), Color::Yellow))
            }
            _ if state.stale && self.synced => Some((" (stale)".to_owned(), Color::Yellow)),
            _ => None,
        };
        if let Some((text, color)) = note {
            spans.push(Span::styled(text, Style::new().fg(color)));
        }
        spans.push(Span::raw(" › "));
        Line::from(spans)
    }

    fn refresh_prompt(&mut self) {
        let prompt = match &self.pending {
            Some(_) => return,
            None => self.base_prompt(),
        };
        let text: String = prompt.spans.iter().map(|s| s.content.as_ref()).collect();
        if text != self.prompt {
            self.prompt = text;
            self.session.set_prompt(prompt);
        }
    }

    fn ask(&mut self, question: String, then: Confirmed) {
        self.prompt = question.clone();
        self.session
            .set_prompt(Line::styled(question, Style::new().fg(Color::Yellow)));
        self.pending = Some(then);
    }

    fn install_completion(&self) {
        self.session
            .set_completer(Some(Box::new(Complete::new(self.source.clone()))));
        self.session
            .set_hinter(Some(Box::new(Hint::new(self.source.clone()))));
    }

    // -----------------------------------------------------------------------------------
    // Input

    fn on_input(&mut self, event: io::Result<SessionEvent>) -> Option<String> {
        match event {
            Ok(SessionEvent::Line(line)) => {
                if let Some(action) = self.pending.take() {
                    self.prompt.clear();
                    if matches!(line.trim().to_lowercase().as_str(), "y" | "yes") {
                        self.busy = Some(Box::pin(ops::confirmed(self.ctx.clone(), action)));
                    } else {
                        self.ctx.say("not confirmed: nothing done");
                    }
                    return None;
                }
                if line.trim().is_empty() {
                    return None;
                }
                if self.busy.is_some() {
                    self.ctx
                        .error("a command is running: wait for it, or press Ctrl+C to stop it");
                    return None;
                }
                self.on_line(&line)
            }
            Ok(SessionEvent::Interrupted { .. }) => {
                if self.pending.take().is_some() {
                    self.prompt.clear();
                    self.ctx.say("not confirmed: nothing done");
                } else if self.end_busy() {
                    let following = self
                        .ctx
                        .following
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .take();
                    match following {
                        Some(run) => {
                            let id = short(run);
                            self.ctx.say(format!(
                                "stopped following {id} (still running; cancel {id} to stop it)"
                            ));
                        }
                        None => self.ctx.say("interrupted"),
                    }
                }
                None
            }
            Ok(SessionEvent::Secret(secret)) => {
                self.answer_secret(Some(secret.into_string()));
                None
            }
            Ok(SessionEvent::SecretCancelled) => {
                self.answer_secret(None);
                None
            }
            Ok(SessionEvent::Eof) => Some("bye".to_owned()),
            Ok(_) => None,
            Err(e) => Some(format!("the terminal failed: {e}")),
        }
    }

    /// Hands the secret typed (or `None`: abandoned) to the operation that asked for it.
    fn answer_secret(&self, answer: Option<String>) {
        let waiting = self
            .ctx
            .secret
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(tx) = waiting {
            // The operation may be gone: nobody to tell.
            let _ = tx.send(answer);
        }
    }

    /// Ends the operation in progress; a secret it was asking for is abandoned.
    fn end_busy(&mut self) -> bool {
        let ended = self.busy.take().is_some();
        let waiting = self
            .ctx
            .secret
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if waiting.is_some() {
            self.session.cancel_secret();
        }
        ended
    }

    /// Whether a command line holds a secret value: then it is never recorded.
    fn holds_secret(&self, command: &Command) -> bool {
        let state = self.state();
        let schema_of = |task: &str| {
            state
                .catalogue
                .as_ref()
                .map(|c| c.task(task).and_then(|t| t.params_schema.clone()))
        };
        let (task, pairs) = match command {
            Command::Run(args) => (Some(args.task.to_string()), Some(&args.params)),
            Command::ScheduleCreate(args) => (Some(args.target.clone()), args.params.as_ref()),
            Command::ScheduleUpdate(args) => {
                let task = ops::resolve_schedule(&state, &args.target)
                    .ok()
                    .and_then(|r| match r {
                        taskfab_api::ScheduleRef::Id(id) => {
                            state.schedules.get(&id).map(|s| s.task.to_string())
                        }
                        _ => None,
                    });
                (task, args.params.as_ref())
            }
            _ => return false,
        };
        let Some(pairs) = pairs.filter(|p| !p.is_empty()) else {
            return false;
        };
        // Unknown schema: keep the line out, to be safe.
        let Some(Some(schema)) = task.as_deref().map(schema_of).and_then(|s| s.map(Some)) else {
            return true;
        };
        let Some(schema) = schema else {
            return false;
        };
        let Ok(secrets) = SecretPaths::from_schema(&schema) else {
            return true;
        };
        pairs
            .iter()
            .any(|(key, value)| value != "?" && secrets.touches_property(key))
    }

    fn on_line(&mut self, line: &str) -> Option<String> {
        let command = match command::parse(line) {
            Ok(Some(command)) => command,
            Ok(None) => return None,
            Err(e) => {
                self.ctx.error(e);
                return None;
            }
        };
        let state = self.state();
        let name = line.split_whitespace().next().unwrap_or_default();
        if let Some(refusal) = ops::forbidden(&command, name, &state) {
            self.ctx.error(refusal);
            return None;
        }
        if !self.holds_secret(&command) {
            self.session.add_history(line.trim());
        }
        let ctx = self.ctx.clone();
        let op: Op = match command {
            Command::Help(topic) => {
                self.help(topic.as_deref());
                return None;
            }
            Command::Tasks(tag) => Box::pin(ops::tasks(ctx, tag)),
            Command::Task(name) => Box::pin(ops::task(ctx, name)),
            Command::Run(args) => Box::pin(ops::run(ctx, args)),
            Command::Cancel { run, reason } => Box::pin(ops::cancel(ctx, run, reason)),
            Command::Runs {
                states,
                task,
                since,
                limit,
            } => Box::pin(ops::runs(ctx, states, task, since, limit)),
            Command::Show(run) => Box::pin(ops::show(ctx, run)),
            Command::Logs {
                run,
                attempt,
                level,
                follow,
            } => Box::pin(ops::logs(ctx, run, attempt, level, follow)),
            Command::Schedules => {
                ops::schedules(&ctx);
                return None;
            }
            Command::Pause(s) => Box::pin(ops::schedule_action(ctx, "pause", s)),
            Command::Resume(s) => Box::pin(ops::schedule_action(ctx, "resume", s)),
            Command::Trigger(s) => Box::pin(ops::schedule_action(ctx, "trigger", s)),
            Command::ScheduleShow(s) => Box::pin(ops::schedule_action(ctx, "show", s)),
            Command::ScheduleCreate(args) => Box::pin(ops::schedule_create(ctx, args)),
            Command::ScheduleUpdate(args) => Box::pin(ops::schedule_update(ctx, args)),
            Command::ScheduleDelete(s) => {
                let next = ops::schedule_delete(&ctx, &s);
                self.on_next(next);
                return None;
            }
            Command::Filter { level, tasks, logs } => {
                self.filter(level, tasks, logs);
                return None;
            }
            Command::Status => {
                self.status_report();
                return None;
            }
            Command::Reconnect => Box::pin(ops::reconnect(ctx)),
            Command::Shutdown { drain } => {
                let name = state
                    .info
                    .as_ref()
                    .map_or_else(|| "taskfab".to_owned(), |i| clean(&i.name));
                let (grace, mode) = shutdown_mode(drain);
                self.ask(
                    format!(
                        "shut down the engine {name} (drain {})? [y/N] ",
                        display::seconds(grace)
                    ),
                    Confirmed::Shutdown(mode),
                );
                return None;
            }
            Command::Clear => {
                self.session.clear_screen();
                return None;
            }
            Command::Quit => return Some("bye".to_owned()),
        };
        self.busy = Some(op);
        None
    }

    fn on_next(&mut self, next: Next) {
        match next {
            Next::Done => {}
            Next::Confirm { question, then } => self.ask(question, then),
        }
    }

    fn help(&self, topic: Option<&str>) {
        match help_lines(topic) {
            Ok(lines) => self.ctx.lines(lines),
            Err(e) => self.ctx.error(e),
        }
    }

    fn filter(
        &mut self,
        level: Option<LogLevel>,
        tasks: Option<Vec<TaskName>>,
        logs: Option<bool>,
    ) {
        if let Some(level) = level {
            self.log_level = level;
        }
        if let Some(tasks) = tasks {
            self.tasks = (!tasks.is_empty()).then_some(tasks);
        }
        if let Some(on) = logs {
            self.logs_on = on;
        }
        // The second subscription follows the filter: open it again.
        self.logs = None;
        let tasks = self.tasks.as_ref().map_or_else(
            || "all".to_owned(),
            |t| {
                t.iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", ")
            },
        );
        self.ctx.say(
            format!(
                "showing tasks: {tasks}; logs: {} at {:?} and above",
                if self.logs_on { "on" } else { "off" },
                self.log_level
            )
            .to_lowercase(),
        );
        self.refresh_rows();
    }

    fn status_report(&self) {
        let state = self.state();
        let z = &self.ctx.zone;
        let mut lines = Vec::new();
        if let Some(info) = &state.info {
            lines.push(format!("engine      {} {}", info.name, info.engine_version));
            lines.push(format!("api         {}", info.api_version));
            lines.push(format!("instance    {}", info.instance));
            lines.push(format!("state       {:?}", info.state));
            lines.push(format!(
                "identity    {} ({})",
                info.caller.identity,
                info.caller.roles.join(", ")
            ));
        } else {
            lines.push("engine      not known yet".to_owned());
        }
        lines.push(match &state.connection {
            None => "connection  in process".to_owned(),
            Some(ConnectionState::Connected { .. }) => "connection  connected".to_owned(),
            Some(ConnectionState::Connecting) => "connection  connecting".to_owned(),
            Some(ConnectionState::Reconnecting {
                attempt,
                next_in,
                last_error,
            }) => format!(
                "connection  reconnecting (attempt {attempt} in {}): {last_error}",
                display::seconds(*next_in)
            ),
            Some(ConnectionState::Failed { error }) => format!("connection  failed: {error}"),
            Some(_) => "connection  unknown".to_owned(),
        });
        lines.push(format!(
            "mirror      {} active runs, {} schedules{}",
            state.active_runs.len(),
            state.schedules.len(),
            if state.stale { ", stale" } else { "" }
        ));
        if let Some(at) = state.as_of {
            lines.push(format!("as of       {}", display::date_time(at, z)));
        }
        self.ctx
            .lines(lines.into_iter().map(|l| Line::raw(clean(&l))).collect());
    }

    // -----------------------------------------------------------------------------------
    // The mirror and the logs

    async fn on_change(&mut self, change: Option<MirrorChange>) -> Option<String> {
        let Some(change) = change else {
            return Some("the engine has stopped".to_owned());
        };
        match change {
            MirrorChange::Event(event) => {
                let state = self.state();
                let task = event.payload.task().map(ToString::to_string);
                let shown = task.as_deref().is_none_or(|t| self.shows_task(t));
                if let EventPayload::RunFinished { .. } = &event.payload {
                    let rows = self.rows(&state);
                    self.rows_shown = !rows.is_empty();
                    let line = event_line(&event, &self.ctx.zone, &state);
                    // The final line and the removal of the row, in one frame.
                    let lines: Vec<Line<'static>> = line.into_iter().filter(|_| shown).collect();
                    let _ = self.status.print_lines_and_set(lines, rows);
                } else if shown {
                    if let Some(line) = event_line(&event, &self.ctx.zone, &state) {
                        self.emit(line);
                    }
                    if matches!(event.payload, EventPayload::RunStarted { .. }) {
                        self.refresh_rows();
                    }
                }
            }
            MirrorChange::Resynced | MirrorChange::EngineRestarted => {
                let restarted = matches!(change, MirrorChange::EngineRestarted);
                let state = self.state();
                if !self.synced {
                    if let Some(info) = &state.info {
                        self.ctx.say(clean(&format!(
                            "engine {} {} ({:?}): {} active runs, {} schedules; type help",
                            info.name,
                            info.engine_version,
                            info.state,
                            state.active_runs.len(),
                            state.schedules.len()
                        )));
                    }
                } else if restarted {
                    self.emit(Line::styled(
                        "the engine restarted: state reloaded",
                        Style::new().fg(Color::Yellow),
                    ));
                } else {
                    self.emit(Line::styled(
                        "events were missed: state reloaded",
                        Style::new().add_modifier(Modifier::DIM),
                    ));
                }
                self.synced = true;
                self.install_completion();
                self.logs = None;
                self.open_logs().await;
                self.refresh_rows();
            }
            MirrorChange::Catalogue => self.install_completion(),
            MirrorChange::Lagged { missed } => self.dropped += missed,
            MirrorChange::EngineStopped if self.state().connection.is_none() => {
                return Some("the engine has stopped".to_owned());
            }
            _ => {}
        }
        None
    }

    async fn open_logs(&mut self) {
        if !self.logs_on || self.logs.is_some() {
            return;
        }
        let Some(cursor) = self.state().cursor else {
            return;
        };
        let mut filter = EventFilter::default()
            .kinds([EventKind::RunLog])
            .min_log_level(self.log_level);
        if let Some(tasks) = &self.tasks {
            filter = filter.tasks(tasks.iter().cloned());
        }
        if let Ok(stream) = self.ctx.api.subscribe(&self.ctx.cx, cursor, filter).await {
            self.logs = Some(stream);
        }
    }

    fn on_log(&mut self, item: Option<Result<StreamItem, ApiError>>) {
        match item {
            Some(Ok(StreamItem::Event(event))) => {
                if let EventPayload::RunLog { run_id, record } = &event.payload {
                    let task = self
                        .state()
                        .run(*run_id)
                        .map(|r| r.task.to_string())
                        .unwrap_or_default();
                    if self.shows_task(&task) {
                        self.emit(log_line(*run_id, &task, record, &self.ctx.zone));
                    }
                }
            }
            Some(Ok(StreamItem::Lagged { .. })) => {
                self.emit(Line::styled(
                    "… log lines lost: the console fell behind",
                    Style::new().add_modifier(Modifier::DIM),
                ));
                self.logs = None;
            }
            Some(Ok(_)) => {}
            // Opened again by the loop.
            Some(Err(_)) | None => self.logs = None,
        }
    }

    fn on_tick(&mut self) {
        self.tick = self.tick.wrapping_add(1);
        self.refresh_rows();
    }
}
