//! The commands of the console and their parsing. Every argument is checked here, so that
//! an invalid value is refused locally, before any call.

use std::time::Duration;

use jiff::Timestamp;
use taskfab_api::limits;
use taskfab_api::{
    LogLevel, MisfirePolicy, OverlapPolicy, Priority, RunState, ScheduleName, TaskName,
};

use crate::args::{self, When};

/// The role a command needs from a remote engine (TRANSPORT roles), from the weakest.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Role {
    Observer,
    Operator,
    Admin,
}

impl Role {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Observer => "observer",
            Self::Operator => "operator",
            Self::Admin => "admin",
        }
    }

    /// Whether `roles` grant this role: each role includes the weaker ones.
    pub(crate) fn granted_by(self, roles: &[String]) -> bool {
        roles.iter().any(|r| match r.as_str() {
            "admin" => true,
            "operator" => self <= Self::Operator,
            "observer" => self == Self::Observer,
            _ => false,
        })
    }
}

/// `run <task> …`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RunArgs {
    pub(crate) task: TaskName,
    pub(crate) params: Vec<(String, String)>,
    pub(crate) wait: bool,
    pub(crate) follow: bool,
    pub(crate) timeout: Option<Duration>,
    pub(crate) priority: Option<Priority>,
    pub(crate) key: Option<String>,
    pub(crate) not_before: Option<Timestamp>,
}

/// `--since`: a duration before now, or an instant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Since {
    Ago(Duration),
    At(Timestamp),
}

/// The trigger of `schedule create` or `update`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum TriggerArgs {
    Cron {
        expression: String,
        zone: String,
    },
    Every {
        period: Duration,
        start: Option<Timestamp>,
    },
    At {
        when: When,
        zone: String,
    },
}

/// `schedule create` and `schedule update`.
#[derive(Debug, Clone, PartialEq, Default)]
pub(crate) struct ScheduleArgs {
    /// The task (create) or the schedule (update).
    pub(crate) target: String,
    pub(crate) trigger: Option<TriggerArgs>,
    pub(crate) name: Option<ScheduleName>,
    pub(crate) params: Option<Vec<(String, String)>>,
    pub(crate) misfire: Option<MisfirePolicy>,
    pub(crate) overlap: Option<OverlapPolicy>,
    pub(crate) jitter: Option<Duration>,
    pub(crate) paused: bool,
}

/// A parsed command.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Command {
    Help(Option<String>),
    Tasks(Option<String>),
    Task(TaskName),
    Run(RunArgs),
    Cancel {
        run: String,
        reason: Option<String>,
    },
    Runs {
        states: Vec<RunState>,
        task: Option<TaskName>,
        since: Option<Since>,
        limit: Option<u32>,
    },
    Show(String),
    Logs {
        run: String,
        attempt: Option<u32>,
        level: Option<LogLevel>,
        follow: bool,
    },
    Schedules,
    Pause(String),
    Resume(String),
    Trigger(String),
    ScheduleShow(String),
    ScheduleCreate(ScheduleArgs),
    ScheduleUpdate(ScheduleArgs),
    ScheduleDelete(String),
    Filter {
        level: Option<LogLevel>,
        tasks: Option<Vec<TaskName>>,
        logs: Option<bool>,
    },
    Status,
    Reconnect,
    Shutdown {
        drain: Option<Duration>,
    },
    Clear,
    Quit,
}

impl Command {
    /// The role it needs from a remote engine; `None` for a local command.
    pub(crate) fn role(&self) -> Option<Role> {
        match self {
            Self::Help(_) | Self::Filter { .. } | Self::Reconnect | Self::Clear | Self::Quit => {
                None
            }
            Self::Run(_)
            | Self::Cancel { .. }
            | Self::Pause(_)
            | Self::Resume(_)
            | Self::Trigger(_) => Some(Role::Operator),
            Self::ScheduleCreate(_)
            | Self::ScheduleUpdate(_)
            | Self::ScheduleDelete(_)
            | Self::Shutdown { .. } => Some(Role::Admin),
            _ => Some(Role::Observer),
        }
    }
}

/// A command's name, usage and help line.
pub(crate) struct Help {
    pub(crate) name: &'static str,
    pub(crate) usage: &'static str,
    pub(crate) text: &'static str,
    pub(crate) options: &'static [&'static str],
}

pub(crate) const COMMANDS: &[Help] = &[
    Help {
        name: "help",
        usage: "help [command]",
        text: "help on the commands",
        options: &[],
    },
    Help {
        name: "tasks",
        usage: "tasks [tag]",
        text: "the catalogue: names and descriptions",
        options: &[],
    },
    Help {
        name: "task",
        usage: "task <name>",
        text: "a task's description, parameters and policy",
        options: &[],
    },
    Help {
        name: "run",
        usage: "run <task> [key=value…] [--wait] [--follow] [--timeout d] [--priority p] [--key k] [--not-before t]",
        text: "submit a run; --wait waits for its outcome, --follow shows its logs",
        options: &[
            "--wait",
            "--follow",
            "--timeout",
            "--priority",
            "--key",
            "--not-before",
        ],
    },
    Help {
        name: "cancel",
        usage: "cancel <run> [reason]",
        text: "cancel a run",
        options: &[],
    },
    Help {
        name: "runs",
        usage: "runs [--state s] [--task t] [--since d] [--limit n]",
        text: "list runs, newest first",
        options: &["--state", "--task", "--since", "--limit"],
    },
    Help {
        name: "show",
        usage: "show <run>",
        text: "a run's details: attempts, errors, output",
        options: &[],
    },
    Help {
        name: "logs",
        usage: "logs <run> [--attempt n] [--level l] [-f]",
        text: "a run's logs; -f follows them",
        options: &["--attempt", "--level", "-f"],
    },
    Help {
        name: "schedules",
        usage: "schedules",
        text: "schedules, state, next fires",
        options: &[],
    },
    Help {
        name: "pause",
        usage: "pause <schedule>",
        text: "pause a schedule",
        options: &[],
    },
    Help {
        name: "resume",
        usage: "resume <schedule>",
        text: "resume a schedule",
        options: &[],
    },
    Help {
        name: "trigger",
        usage: "trigger <schedule>",
        text: "fire a schedule now",
        options: &[],
    },
    Help {
        name: "schedule",
        usage: "schedule show|create|update|delete …",
        text: "show, create, change or delete a schedule (help schedule)",
        options: &[
            "--cron",
            "--tz",
            "--every",
            "--start",
            "--at",
            "--name",
            "--misfire",
            "--overlap",
            "--jitter",
            "--paused",
            "--params",
        ],
    },
    Help {
        name: "filter",
        usage: "filter [--level l] [--task t…] [--logs on|off]",
        text: "what the output area displays",
        options: &["--level", "--task", "--logs"],
    },
    Help {
        name: "status",
        usage: "status",
        text: "engine and connection details",
        options: &[],
    },
    Help {
        name: "reconnect",
        usage: "reconnect",
        text: "connect again (remote mode)",
        options: &[],
    },
    Help {
        name: "shutdown",
        usage: "shutdown [--drain d]",
        text: "stop the engine, after a confirmation",
        options: &["--drain"],
    },
    Help {
        name: "clear",
        usage: "clear",
        text: "clear the screen",
        options: &[],
    },
    Help {
        name: "quit",
        usage: "quit",
        text: "leave the console",
        options: &[],
    },
];

pub(crate) const SCHEDULE_USAGE: &[&str] = &[
    "schedule show <schedule>",
    "schedule create <task> (--cron \"expr\" [--tz zone] | --every d [--start t] | --at t [--tz zone]) [--name n] [key=value…] [--misfire m] [--overlap o] [--jitter d] [--paused]",
    "schedule update <schedule> [--cron … [--tz zone] | --every … [--start t] | --at … [--tz zone]] [--name n] [--params key=value…] [--misfire m] [--overlap o] [--jitter d]",
    "schedule delete <schedule>",
];

/// The words of a command line once its options are taken out.
struct Words {
    positional: Vec<String>,
    flags: Vec<&'static str>,
    values: Vec<(&'static str, String)>,
}

impl Words {
    fn flag(&self, name: &str) -> bool {
        self.flags.contains(&name)
    }

    fn value(&self, name: &str) -> Option<&str> {
        self.values
            .iter()
            .rev()
            .find(|(n, _)| *n == name)
            .map(|(_, v)| v.as_str())
    }

    fn all(&self, name: &str) -> impl Iterator<Item = &str> {
        self.values
            .iter()
            .filter(move |(n, _)| *n == name)
            .map(|(_, v)| v.as_str())
    }
}

fn options(
    words: &[String],
    flags: &[&'static str],
    valued: &[&'static str],
) -> Result<Words, String> {
    let mut out = Words {
        positional: Vec::new(),
        flags: Vec::new(),
        values: Vec::new(),
    };
    let mut iter = words.iter();
    while let Some(word) = iter.next() {
        if !word.starts_with('-') || word.len() < 2 {
            out.positional.push(word.clone());
            continue;
        }
        let (name, inline) = match word.split_once('=') {
            Some((name, value)) => (name, Some(value.to_owned())),
            None => (word.as_str(), None),
        };
        if let Some(flag) = flags.iter().find(|f| **f == name) {
            if inline.is_some() {
                return Err(format!("{name} takes no value"));
            }
            out.flags.push(flag);
        } else if let Some(option) = valued.iter().find(|v| **v == name) {
            let value = match inline {
                Some(value) => value,
                None => iter
                    .next()
                    .cloned()
                    .ok_or_else(|| format!("{name} needs a value"))?,
            };
            out.values.push((option, value));
        } else {
            return Err(format!("unknown option {name}"));
        }
    }
    Ok(out)
}

fn task_name(text: &str) -> Result<TaskName, String> {
    TaskName::try_from(text).map_err(|e| e.to_string())
}

fn one(words: &Words, what: &str, usage: &str) -> Result<String, String> {
    match words.positional.as_slice() {
        [one] => Ok(one.clone()),
        [] => Err(format!("missing {what}: {usage}")),
        _ => Err(format!("too many arguments: {usage}")),
    }
}

fn none(words: &Words, usage: &str) -> Result<(), String> {
    if words.positional.is_empty() {
        Ok(())
    } else {
        Err(format!("too many arguments: {usage}"))
    }
}

/// Splits `key=value` parameters.
fn params(words: &[String]) -> Result<Vec<(String, String)>, String> {
    words
        .iter()
        .map(|w| {
            w.split_once('=')
                .filter(|(k, _)| !k.is_empty())
                .map(|(k, v)| (k.to_owned(), v.to_owned()))
                .ok_or_else(|| format!("expected key=value, got {w:?}"))
        })
        .collect()
}

fn usage_of(name: &str) -> &'static str {
    COMMANDS
        .iter()
        .find(|c| c.name == name)
        .map_or("", |c| c.usage)
}

/// Parses a command line.
pub(crate) fn parse(line: &str) -> Result<Option<Command>, String> {
    parse_words(&args::split(line)?)
}

/// A command from words already split, as a shell gives them in one-shot mode.
pub(crate) fn parse_words(words: &[String]) -> Result<Option<Command>, String> {
    let Some((name, rest)) = words.split_first() else {
        return Ok(None);
    };
    let usage = usage_of(name);
    let command = match name.as_str() {
        "help" => {
            let w = options(rest, &[], &[])?;
            match w.positional.as_slice() {
                [] => Command::Help(None),
                [one] => Command::Help(Some(one.clone())),
                _ => return Err(format!("too many arguments: {usage}")),
            }
        }
        "tasks" => {
            let w = options(rest, &[], &[])?;
            match w.positional.as_slice() {
                [] => Command::Tasks(None),
                [tag] => Command::Tasks(Some(tag.clone())),
                _ => return Err(format!("too many arguments: {usage}")),
            }
        }
        "task" => Command::Task(task_name(&one(&options(rest, &[], &[])?, "task", usage)?)?),
        "run" => parse_run(rest, usage)?,
        "cancel" => {
            let w = options(rest, &[], &[])?;
            match w.positional.as_slice() {
                [run] => Command::Cancel {
                    run: run.clone(),
                    reason: None,
                },
                [run, reason @ ..] => Command::Cancel {
                    run: run.clone(),
                    reason: Some(reason.join(" ")),
                },
                [] => return Err(format!("missing run: {usage}")),
            }
        }
        "runs" => {
            let w = options(rest, &[], &["--state", "--task", "--since", "--limit"])?;
            none(&w, usage)?;
            let states = w
                .all("--state")
                .map(args::state)
                .collect::<Result<_, _>>()?;
            let task = w.value("--task").map(task_name).transpose()?;
            let since = w
                .value("--since")
                .map(|text| match args::duration(text) {
                    Ok(d) => Ok(Since::Ago(d)),
                    Err(_) => args::instant(text, taskfab_api::UTC)
                        .map(Since::At)
                        .map_err(|_| {
                            format!("invalid --since {text:?}: give a duration (1h) or a time")
                        }),
                })
                .transpose()?;
            let limit = w
                .value("--limit")
                .map(|n| {
                    n.parse::<u32>()
                        .ok()
                        .filter(|n| *n > 0)
                        .ok_or_else(|| format!("invalid --limit {n:?}: give a positive number"))
                })
                .transpose()?;
            Command::Runs {
                states,
                task,
                since,
                limit,
            }
        }
        "show" => Command::Show(one(&options(rest, &[], &[])?, "run", usage)?),
        "logs" => {
            let w = options(rest, &["-f", "--follow"], &["--attempt", "--level"])?;
            let run = one(&w, "run", usage)?;
            let attempt =
                w.value("--attempt")
                    .map(|n| {
                        n.parse::<u32>().ok().filter(|n| *n > 0).ok_or_else(|| {
                            format!("invalid --attempt {n:?}: give a positive number")
                        })
                    })
                    .transpose()?;
            Command::Logs {
                run,
                attempt,
                level: w.value("--level").map(args::level).transpose()?,
                follow: w.flag("-f") || w.flag("--follow"),
            }
        }
        "schedules" => {
            none(&options(rest, &[], &[])?, usage)?;
            Command::Schedules
        }
        "pause" => Command::Pause(one(&options(rest, &[], &[])?, "schedule", usage)?),
        "resume" => Command::Resume(one(&options(rest, &[], &[])?, "schedule", usage)?),
        "trigger" => Command::Trigger(one(&options(rest, &[], &[])?, "schedule", usage)?),
        "schedule" => parse_schedule(rest)?,
        "filter" => {
            let w = options(rest, &[], &["--level", "--task", "--logs"])?;
            let mut tasks: Vec<TaskName> =
                w.all("--task").map(task_name).collect::<Result<_, _>>()?;
            if !w.positional.is_empty() {
                if tasks.is_empty() {
                    return Err(format!("too many arguments: {usage}"));
                }
                for t in &w.positional {
                    tasks.push(task_name(t)?);
                }
            }
            let logs = w
                .value("--logs")
                .map(|v| match v {
                    "on" => Ok(true),
                    "off" => Ok(false),
                    other => Err(format!("invalid --logs {other:?}: expected on, off")),
                })
                .transpose()?;
            Command::Filter {
                level: w.value("--level").map(args::level).transpose()?,
                tasks: (!tasks.is_empty() || w.value("--task").is_some()).then_some(tasks),
                logs,
            }
        }
        "status" => {
            none(&options(rest, &[], &[])?, usage)?;
            Command::Status
        }
        "reconnect" => {
            none(&options(rest, &[], &[])?, usage)?;
            Command::Reconnect
        }
        "shutdown" => {
            let w = options(rest, &[], &["--drain"])?;
            none(&w, usage)?;
            Command::Shutdown {
                drain: w.value("--drain").map(args::duration).transpose()?,
            }
        }
        "clear" => {
            none(&options(rest, &[], &[])?, usage)?;
            Command::Clear
        }
        "quit" | "exit" => {
            none(&options(rest, &[], &[])?, usage)?;
            Command::Quit
        }
        other => return Err(format!("unknown command {other:?}: type help")),
    };
    Ok(Some(command))
}

fn parse_run(rest: &[String], usage: &str) -> Result<Command, String> {
    let w = options(
        rest,
        &["--wait", "--follow"],
        &["--timeout", "--priority", "--key", "--not-before"],
    )?;
    let (task, params_words) = w
        .positional
        .split_first()
        .ok_or_else(|| format!("missing task: {usage}"))?;
    let wait = w.flag("--wait");
    let follow = w.flag("--follow");
    let timeout = w.value("--timeout").map(args::duration).transpose()?;
    if let Some(timeout) = timeout {
        if timeout.is_zero() {
            return Err("--timeout must be more than zero".to_owned());
        }
        if !wait && !follow {
            return Err("--timeout needs --wait or --follow".to_owned());
        }
    }
    let key = w.value("--key").map(str::to_owned);
    if let Some(key) = &key
        && (key.is_empty() || key.len() > limits::IDEMPOTENCY_KEY_BYTES)
    {
        return Err(format!(
            "--key must hold 1 to {} bytes",
            limits::IDEMPOTENCY_KEY_BYTES
        ));
    }
    Ok(Command::Run(RunArgs {
        task: task_name(task)?,
        params: params(params_words)?,
        wait,
        follow,
        timeout,
        priority: w.value("--priority").map(args::priority).transpose()?,
        key,
        not_before: w
            .value("--not-before")
            .map(|t| args::instant(t, taskfab_api::UTC))
            .transpose()?,
    }))
}

fn parse_schedule(rest: &[String]) -> Result<Command, String> {
    let usage = SCHEDULE_USAGE.join("\n");
    let Some((sub, rest)) = rest.split_first() else {
        return Err(format!("missing subcommand:\n{usage}"));
    };
    match sub.as_str() {
        "show" => Ok(Command::ScheduleShow(one(
            &options(rest, &[], &[])?,
            "schedule",
            SCHEDULE_USAGE[0],
        )?)),
        "delete" => Ok(Command::ScheduleDelete(one(
            &options(rest, &[], &[])?,
            "schedule",
            SCHEDULE_USAGE[3],
        )?)),
        "create" | "update" => {
            let create = sub == "create";
            let w = options(
                rest,
                &["--paused", "--params"],
                &[
                    "--cron",
                    "--tz",
                    "--every",
                    "--start",
                    "--at",
                    "--name",
                    "--misfire",
                    "--overlap",
                    "--jitter",
                ],
            )?;
            let line_usage = if create {
                SCHEDULE_USAGE[1]
            } else {
                SCHEDULE_USAGE[2]
            };
            let (target, param_words) = w.positional.split_first().ok_or_else(|| {
                format!(
                    "missing {}: {line_usage}",
                    if create { "task" } else { "schedule" }
                )
            })?;
            let zone = w.value("--tz").unwrap_or(taskfab_api::UTC).to_owned();
            if w.value("--tz").is_some() {
                args::time_zone(&zone)?;
            }
            let triggers = [w.value("--cron"), w.value("--every"), w.value("--at")]
                .iter()
                .filter(|t| t.is_some())
                .count();
            if triggers > 1 {
                return Err("give one of --cron, --every and --at".to_owned());
            }
            if create && triggers == 0 {
                return Err(format!(
                    "give one of --cron, --every and --at: {line_usage}"
                ));
            }
            if w.value("--start").is_some() && w.value("--every").is_none() {
                return Err("--start goes with --every".to_owned());
            }
            if w.value("--tz").is_some()
                && w.value("--every").is_some()
                && w.value("--start").is_none()
            {
                return Err("--tz goes with --cron, --at or --start".to_owned());
            }
            let trigger = if let Some(expression) = w.value("--cron") {
                Some(TriggerArgs::Cron {
                    expression: expression.to_owned(),
                    zone: zone.clone(),
                })
            } else if let Some(every) = w.value("--every") {
                let period = args::duration(every)?;
                if period < Duration::from_secs(1) {
                    return Err("--every must be at least 1s".to_owned());
                }
                let start = w
                    .value("--start")
                    .map(|t| args::instant(t, &zone))
                    .transpose()?;
                Some(TriggerArgs::Every { period, start })
            } else if let Some(at) = w.value("--at") {
                Some(TriggerArgs::At {
                    when: args::when(at)?,
                    zone: zone.clone(),
                })
            } else {
                None
            };
            let params_given = create || w.flag("--params");
            if !params_given && !param_words.is_empty() {
                return Err(format!("parameters go after --params: {line_usage}"));
            }
            if create && w.flag("--params") {
                return Err("--params is for update: give key=value after the task".to_owned());
            }
            if !create && w.flag("--paused") {
                return Err("--paused is for create: use pause and resume".to_owned());
            }
            Ok(ScheduleArgs {
                target: target.clone(),
                trigger,
                name: w
                    .value("--name")
                    .map(|n| ScheduleName::try_from(n).map_err(|e| e.to_string()))
                    .transpose()?,
                params: params_given.then(|| params(param_words)).transpose()?,
                misfire: w.value("--misfire").map(args::misfire).transpose()?,
                overlap: w.value("--overlap").map(args::overlap).transpose()?,
                jitter: w.value("--jitter").map(args::duration).transpose()?,
                paused: w.flag("--paused"),
            })
            .map(|a| {
                if create {
                    Command::ScheduleCreate(a)
                } else {
                    Command::ScheduleUpdate(a)
                }
            })
        }
        other => Err(format!("unknown subcommand {other:?}:\n{usage}")),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::panic, reason = "tests")]

    use super::*;

    fn ok(line: &str) -> Command {
        parse(line).unwrap().unwrap()
    }

    fn refused(line: &str) -> String {
        match parse(line) {
            Err(e) => e,
            Ok(c) => panic!("{line:?} was accepted: {c:?}"),
        }
    }

    #[test]
    fn run_with_every_option() {
        let Command::Run(run) = ok(
            "run backup db=main 'note=a b' --wait --timeout 1h30m --priority high --key nightly-1 --not-before 2027-01-01T00:00:00Z",
        ) else {
            panic!("not a run");
        };
        assert_eq!(run.task.as_str(), "backup");
        assert_eq!(
            run.params,
            vec![
                ("db".to_owned(), "main".to_owned()),
                ("note".to_owned(), "a b".to_owned())
            ]
        );
        assert!(run.wait && !run.follow);
        assert_eq!(run.timeout, Some(Duration::from_secs(5400)));
        assert_eq!(run.priority, Some(Priority::High));
        assert_eq!(run.key.as_deref(), Some("nightly-1"));
        assert_eq!(
            run.not_before,
            Some("2027-01-01T00:00:00Z".parse().unwrap())
        );
    }

    #[test]
    fn refused_locally() {
        refused("run");
        refused("run backup --timeout 5s");
        refused("run backup --wait --timeout 0s");
        refused("run backup --wait --timeout 30");
        refused("run backup --priority urgent");
        refused("run backup oops");
        refused(&format!("run backup --key {}", "k".repeat(129)));
        refused("run backup --not-before tomorrow");
        refused("run Backup");
        refused("runs --state done");
        refused("runs --since -5m");
        refused("runs --limit 0");
        refused("logs");
        refused("logs abc --level loud");
        refused("frobnicate");
        refused("run backup --bogus");
        refused("shutdown --drain -1s");
        refused("schedule create backup");
        refused("schedule create backup --cron '* * * * *' --every 5m");
        refused("schedule create backup --every 500ms");
        refused("schedule create backup --every 5m --misfire fire-all=0");
        refused("schedule create backup --every 5m --overlap sometimes");
        refused("schedule create backup --at 2027-01-01T10:00 --tz Nowhere/Land");
        refused("schedule update nightly db=x");
        refused("schedule frob");
        refused("filter --logs maybe");
        refused("say 'unterminated");
    }

    #[test]
    fn schedule_create_and_update() {
        let Command::ScheduleCreate(a) = ok(
            "schedule create backup --cron '0 2 * * *' --tz Europe/Paris --name nightly db=main --misfire fire-all=3 --overlap queue --jitter 30s --paused",
        ) else {
            panic!("not a create");
        };
        assert_eq!(a.target, "backup");
        assert_eq!(
            a.trigger,
            Some(TriggerArgs::Cron {
                expression: "0 2 * * *".to_owned(),
                zone: "Europe/Paris".to_owned()
            })
        );
        assert_eq!(a.name.unwrap().as_str(), "nightly");
        assert_eq!(
            a.params.unwrap(),
            vec![("db".to_owned(), "main".to_owned())]
        );
        assert_eq!(a.misfire, Some(MisfirePolicy::FireAll { max: 3 }));
        assert_eq!(a.overlap, Some(OverlapPolicy::Queue));
        assert_eq!(a.jitter, Some(Duration::from_secs(30)));
        assert!(a.paused);
        let Command::ScheduleCreate(a) =
            ok("schedule create backup --every 1h --start '2027-03-28 02:30' --tz Europe/Paris")
        else {
            panic!("not a create");
        };
        // A start in a gap moves after it.
        assert_eq!(
            a.trigger,
            Some(TriggerArgs::Every {
                period: Duration::from_secs(3600),
                start: Some("2027-03-28T01:30:00Z".parse().unwrap())
            })
        );
        let Command::ScheduleUpdate(a) = ok("schedule update nightly --every 2h --params db=x")
        else {
            panic!("not an update");
        };
        assert_eq!(a.target, "nightly");
        assert_eq!(a.params.unwrap(), vec![("db".to_owned(), "x".to_owned())]);
        let Command::ScheduleUpdate(a) = ok("schedule update nightly --overlap allow") else {
            panic!("not an update");
        };
        assert!(a.params.is_none() && a.trigger.is_none());
    }

    #[test]
    fn roles() {
        assert_eq!(ok("runs").role(), Some(Role::Observer));
        assert_eq!(ok("cancel 01234567").role(), Some(Role::Operator));
        assert_eq!(ok("shutdown").role(), Some(Role::Admin));
        assert_eq!(ok("filter --level info").role(), None);
        assert!(Role::Operator.granted_by(&["admin".to_owned()]));
        assert!(!Role::Admin.granted_by(&["operator".to_owned()]));
        assert!(Role::Observer.granted_by(&["operator".to_owned()]));
        assert!(!Role::Observer.granted_by(&[]));
    }
}
