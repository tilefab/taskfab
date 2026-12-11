//! One-shot mode: one command given on the command line, its result on stdout, and an exit
//! code (CLIENT §3.7).

use std::fmt;
use std::future::{Future, pending};
use std::io::{self, Write};
use std::pin::Pin;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use jiff::tz::TimeZone;
use taskfab_api::{CallContext, EngineApi};
use taskfab_mirror::{ConnectionState, MirrorState};
use tokio::sync::watch;

use crate::Console;
use crate::command::{self, Command};
use crate::console::{help_lines, shutdown_mode};
use crate::display::{self, clean, short};
use crate::ops::{self, Confirmed, Ctx, Known, Next, Output, Streams, code};

/// The shape of a one-shot command's result: `--output text|json`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum CommandOutput {
    /// Lines and tables for a person; errors on stderr.
    #[default]
    Text,
    /// One JSON object per result, and errors as the same `error` object as plain mode, all
    /// on stdout.
    Json,
}

/// A future that ends when the user interrupts the command (Ctrl+C).
type Interrupt = Pin<Box<dyn Future<Output = ()> + Send>>;

/// How a one-shot command runs.
#[derive(Default)]
#[non_exhaustive]
pub struct CommandOptions {
    output: CommandOutput,
    yes: bool,
    context: Option<CallContext>,
    connection: Option<watch::Receiver<ConnectionState>>,
    width: Option<usize>,
    stdout: Option<Box<dyn Write + Send>>,
    stderr: Option<Box<dyn Write + Send>>,
    interrupt: Option<Interrupt>,
}

impl fmt::Debug for CommandOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CommandOptions")
            .field("output", &self.output)
            .field("yes", &self.yes)
            .field("context", &self.context)
            .field("connection", &self.connection.is_some())
            .field("width", &self.width)
            .finish_non_exhaustive()
    }
}

impl CommandOptions {
    /// The shape of the result (default: text).
    pub fn output(mut self, output: CommandOutput) -> Self {
        self.output = output;
        self
    }

    /// `--yes`: confirms in advance what the interactive console would ask (`shutdown`,
    /// `schedule delete`, `cancel` of another actor's run). Without it, they fail with code 2.
    pub fn yes(mut self, yes: bool) -> Self {
        self.yes = yes;
        self
    }

    /// The context of the calls (default: the local actor `console`).
    pub fn context(mut self, context: CallContext) -> Self {
        self.context = Some(context);
        self
    }

    /// The connection state of a remote engine: a call refused once it is `Failed` exits
    /// with the code of its kind (3 for a refused identity, 4 otherwise).
    pub fn connection(mut self, connection: watch::Receiver<ConnectionState>) -> Self {
        self.connection = Some(connection);
        self
    }

    /// The width of tables, in columns (default 100).
    pub fn width(mut self, width: usize) -> Self {
        self.width = Some(width);
        self
    }

    /// Where results go (default: stdout).
    pub fn stdout(mut self, writer: impl Write + Send + 'static) -> Self {
        self.stdout = Some(Box::new(writer));
        self
    }

    /// Where text errors go (default: stderr).
    pub fn stderr(mut self, writer: impl Write + Send + 'static) -> Self {
        self.stderr = Some(Box::new(writer));
        self
    }

    /// A future that ends on Ctrl+C: the command stops waiting and exits with code 130; a
    /// run it follows goes on (default: never).
    pub fn interrupt(mut self, interrupt: impl Future<Output = ()> + Send + 'static) -> Self {
        self.interrupt = Some(Box::pin(interrupt));
        self
    }
}

impl Console {
    /// Runs one command given as words (`["run", "backup", "db=main", "--wait"]`), writes its
    /// result, and returns its exit code (CLIENT §3.7). Must be called within a tokio
    /// runtime.
    pub async fn command(
        api: Arc<dyn EngineApi>,
        words: &[String],
        mut options: CommandOptions,
    ) -> u8 {
        let streams = Arc::new(Streams {
            out: Mutex::new(
                options
                    .stdout
                    .take()
                    .unwrap_or_else(|| Box::new(io::stdout())),
            ),
            err: Mutex::new(
                options
                    .stderr
                    .take()
                    .unwrap_or_else(|| Box::new(io::stderr())),
            ),
            json: options.output == CommandOutput::Json,
            width: options.width.unwrap_or(100).max(20),
        });
        let interrupt = options
            .interrupt
            .take()
            .unwrap_or_else(|| Box::pin(pending()));
        let cx = match options.context.clone() {
            Some(cx) => cx,
            None => match CallContext::local("console") {
                Ok(cx) => cx,
                Err(e) => {
                    streams.write(true, &format!("error: no valid call context: {e}"));
                    return code::USAGE;
                }
            },
        };
        let ctx = Ctx {
            api,
            cx,
            out: Output::Stream(streams),
            known: Known::Fixed(Arc::new(MirrorState::default())),
            zone: TimeZone::try_system().unwrap_or(TimeZone::UTC),
            following: Arc::new(Mutex::new(None)),
            reconnect: None,
            control: None,
            secret: Arc::new(Mutex::new(None)),
            code: Arc::new(AtomicU8::new(code::OK)),
            connection: options.connection.clone(),
        };
        let work = one(ctx.clone(), words, options.yes);
        tokio::pin!(work);
        tokio::select! {
            () = &mut work => ctx.code.load(Ordering::SeqCst),
            () = interrupt => {
                let following = *ctx.following.lock().unwrap_or_else(PoisonError::into_inner);
                if let Some(run) = following {
                    let run = short(run);
                    ctx.notice(
                        code::CTRL_C,
                        "interrupted",
                        format!("stopped following {run} (still running; cancel {run} to stop it)"),
                    );
                }
                code::CTRL_C
            }
        }
    }
}

/// Parses and runs the command; its exit code is left in `ctx.code`.
async fn one(mut ctx: Ctx, words: &[String], yes: bool) {
    let command = match command::parse_words(words) {
        Ok(Some(command)) => command,
        Ok(None) => return ctx.error("give a command: help lists them"),
        Err(e) => return ctx.error(e),
    };
    let name = words.first().map_or("", String::as_str);
    match &command {
        Command::Help(topic) => {
            match help_lines(topic.as_deref()) {
                Ok(lines) => ctx.lines(lines),
                Err(e) => ctx.error(e),
            }
            return;
        }
        Command::Filter { .. } | Command::Reconnect | Command::Clear | Command::Quit => {
            return ctx.error(format!(
                "{} applies only to the interactive console",
                clean(name)
            ));
        }
        _ => {}
    }
    // No mirror: what the command needs of the engine's state is read first. The info gives
    // the caller's roles and identity (CLIENT §3.6); the schedules resolve names and suffixes.
    let mut state = MirrorState::default();
    match ctx.api.info(&ctx.cx).await {
        Ok(info) => state.info = Some(info),
        Err(e) => return ctx.api_error(&e),
    }
    if let Some(refusal) = ops::forbidden(&command, name, &state) {
        return ctx.fail(code::NOT_ALLOWED, "permission_denied", refusal);
    }
    if matches!(
        command,
        Command::Schedules
            | Command::Pause(_)
            | Command::Resume(_)
            | Command::Trigger(_)
            | Command::ScheduleShow(_)
            | Command::ScheduleUpdate(_)
            | Command::ScheduleDelete(_)
    ) {
        match ctx.api.list_schedules(&ctx.cx).await {
            Ok(schedules) => {
                state.schedules = schedules.into_iter().map(|s| (s.id, s)).collect();
            }
            Err(e) => return ctx.api_error(&e),
        }
    }
    ctx.known = Known::Fixed(Arc::new(state));
    let next = match command {
        Command::Tasks(tag) => ops::tasks(ctx.clone(), tag).await,
        Command::Task(name) => ops::task(ctx.clone(), name).await,
        Command::Run(args) => ops::run(ctx.clone(), args).await,
        Command::Cancel { run, reason } => ops::cancel(ctx.clone(), run, reason).await,
        Command::Runs {
            states,
            task,
            since,
            limit,
        } => ops::runs(ctx.clone(), states, task, since, limit).await,
        Command::Show(run) => ops::show(ctx.clone(), run).await,
        Command::Logs {
            run,
            attempt,
            level,
            follow,
        } => ops::logs(ctx.clone(), run, attempt, level, follow).await,
        Command::Schedules => {
            ops::schedules(&ctx);
            Next::Done
        }
        Command::Pause(s) => ops::schedule_action(ctx.clone(), "pause", s).await,
        Command::Resume(s) => ops::schedule_action(ctx.clone(), "resume", s).await,
        Command::Trigger(s) => ops::schedule_action(ctx.clone(), "trigger", s).await,
        Command::ScheduleShow(s) => ops::schedule_action(ctx.clone(), "show", s).await,
        Command::ScheduleCreate(args) => ops::schedule_create(ctx.clone(), args).await,
        Command::ScheduleUpdate(args) => ops::schedule_update(ctx.clone(), args).await,
        Command::ScheduleDelete(s) => ops::schedule_delete(&ctx, &s),
        Command::Status => {
            status(&ctx);
            Next::Done
        }
        Command::Shutdown { drain } => {
            let (grace, mode) = shutdown_mode(drain);
            let name = ctx
                .state()
                .info
                .as_ref()
                .map_or_else(|| "taskfab".to_owned(), |i| clean(&i.name));
            Next::Confirm {
                question: format!(
                    "shut down the engine {name} (drain {})? [y/N] ",
                    display::seconds(grace)
                ),
                then: Confirmed::Shutdown(mode),
            }
        }
        Command::Help(_)
        | Command::Filter { .. }
        | Command::Reconnect
        | Command::Clear
        | Command::Quit => Next::Done,
    };
    if let Next::Confirm { question, then } = next {
        // No prompt in one-shot mode: `--yes` answers in advance (CLIENT §3.6).
        if yes {
            ops::confirmed(ctx, then).await;
        } else {
            ctx.error(format!(
                "{} (confirm with --yes)",
                question.trim_end_matches(" [y/N] ")
            ));
        }
    }
}

/// `status` in one-shot mode: the engine and the caller, from `info()`.
fn status(ctx: &Ctx) {
    let state = ctx.state();
    let Some(info) = &state.info else { return };
    let lines = [
        format!("engine      {} {}", info.name, info.engine_version),
        format!("api         {}", info.api_version),
        format!("instance    {}", info.instance),
        format!("state       {:?}", info.state),
        format!(
            "identity    {} ({})",
            info.caller.identity,
            info.caller.roles.join(", ")
        ),
    ];
    ctx.lines(lines.iter().map(|l| tilefab::Line::raw(clean(l))).collect());
    ctx.result(info);
}
