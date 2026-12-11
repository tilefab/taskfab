//! The `taskfab-console` binary: the command line, the profiles and, with the feature
//! `remote` (on by default), the connection to a remote engine.
//!
//! With a command after the options, it runs that command and exits with its code (one-shot
//! mode); without one, it opens the interactive console on a terminal, or writes the
//! engine's journal to stdout (plain mode) without a terminal or with `--plain`.

#![forbid(unsafe_code)]

mod config;
#[cfg(feature = "remote")]
mod remote;

use std::process::ExitCode;

use clap::{Parser, ValueEnum};
use taskfab_api::LogLevel;

use crate::config::{Pq, Profile};

/// The exit code of a wrong command line or configuration (CLIENT §3.7).
const USAGE: u8 = 2;

/// A terminal console of a taskfab engine.
#[derive(Debug, Parser)]
#[command(
    name = "taskfab-console",
    version,
    after_help = "Give the console's options before the command; `--yes` and `--output` are also \
                  accepted after it. Without a command: the interactive console on a terminal, \
                  the journal of the engine otherwise. `taskfab-console help` lists the commands."
)]
struct Cli {
    /// The profile of the configuration file to use (default: its `default`).
    #[arg(long)]
    profile: Option<String>,
    /// The configuration file (default: config.toml in the console's configuration
    /// directory).
    #[arg(long, value_name = "FILE")]
    config: Option<String>,
    /// The engine: https://host:port, http:// towards a loopback address, or unix:///path.
    #[arg(long, value_name = "URL")]
    endpoint: Option<String>,
    /// The CAs of the server's certificate, in a PEM file (default: the system's roots).
    #[arg(long, value_name = "FILE")]
    ca: Option<String>,
    /// The client certificate, in a PEM file (with --key).
    #[arg(long, value_name = "FILE")]
    cert: Option<String>,
    /// The key of the client certificate, in a PEM file.
    #[arg(long, value_name = "FILE")]
    key: Option<String>,
    /// The file holding the bearer token.
    #[arg(long, value_name = "FILE")]
    token_file: Option<String>,
    /// The environment variable holding the bearer token.
    #[arg(long, value_name = "VARIABLE")]
    token_env: Option<String>,
    /// The post-quantum key exchange policy of TLS.
    #[arg(long, value_enum)]
    pq_key_exchange: Option<Pq>,
    /// Writes the engine's journal even on a terminal.
    #[arg(long)]
    plain: bool,
    /// The format of the journal.
    #[arg(long, value_enum, default_value_t = Format::Text)]
    format: Format,
    /// The runs' logs in the journal, from this level (default: none).
    #[arg(long, value_enum)]
    logs: Option<Level>,
    /// The shape of a command's result.
    #[arg(long, value_enum, default_value_t = Output::Text)]
    output: Output,
    /// Confirms in advance what the console would ask (shutdown, schedule delete, cancel of
    /// another actor's run).
    #[arg(short = 'y', long)]
    yes: bool,
    /// A command and its arguments, run once (one-shot mode).
    #[arg(
        trailing_var_arg = true,
        allow_hyphen_values = true,
        value_name = "COMMAND"
    )]
    command: Vec<String>,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Format {
    Text,
    Jsonl,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Output {
    Text,
    Json,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Level {
    Trace,
    Debug,
    Info,
    Warn,
    Error,
}

impl From<Level> for LogLevel {
    fn from(level: Level) -> Self {
        match level {
            Level::Trace => Self::Trace,
            Level::Debug => Self::Debug,
            Level::Info => Self::Info,
            Level::Warn => Self::Warn,
            Level::Error => Self::Error,
        }
    }
}

impl Cli {
    /// Takes `--yes` and `--output` given after the command, where a user often puts them.
    fn options_after_the_command(&mut self) -> Result<(), String> {
        let mut words = Vec::with_capacity(self.command.len());
        let mut rest = std::mem::take(&mut self.command).into_iter();
        while let Some(word) = rest.next() {
            match word.as_str() {
                "--yes" | "-y" => self.yes = true,
                "--output" => {
                    let value = rest.next().ok_or("--output needs a value: text or json")?;
                    self.output = Output::from_str(&value, false)
                        .map_err(|_| format!("--output {value:?}: give text or json"))?;
                }
                _ => match word.strip_prefix("--output=") {
                    Some(value) => {
                        self.output = Output::from_str(value, false)
                            .map_err(|_| format!("--output {value:?}: give text or json"))?;
                    }
                    None => words.push(word),
                },
            }
        }
        self.command = words;
        Ok(())
    }

    /// The connection settings given on the command line.
    fn profile(&self) -> Profile {
        Profile {
            endpoint: self.endpoint.clone(),
            ca: self.ca.clone(),
            cert: self.cert.clone(),
            key: self.key.clone(),
            token_file: self.token_file.clone(),
            token_env: self.token_env.clone(),
            pq_key_exchange: self.pq_key_exchange,
        }
    }
}

fn main() -> ExitCode {
    let mut cli = Cli::parse();
    if let Err(e) = cli.options_after_the_command() {
        eprintln!("error: {e}");
        return ExitCode::from(USAGE);
    }
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(e) => {
            eprintln!("error: the runtime cannot start: {e}");
            return ExitCode::FAILURE;
        }
    };
    ExitCode::from(runtime.block_on(run(cli)))
}

async fn run(cli: Cli) -> u8 {
    let home = config::home();
    let config_file = cli
        .config
        .as_deref()
        .map(|p| config::expand(p, home.as_deref()));
    let config = match config::load(config_file.as_deref()) {
        Ok(config) => config,
        Err(e) => {
            eprintln!("error: {e}");
            return USAGE;
        }
    };
    let (name, profile) = match config.profile(cli.profile.as_deref()) {
        Ok(found) => found,
        Err(e) => {
            eprintln!("error: {e}");
            return USAGE;
        }
    };
    let profile = profile.overridden_by(cli.profile());
    connect_and_run(&cli, name, &profile, home.as_deref()).await
}

#[cfg(not(feature = "remote"))]
async fn connect_and_run(
    _: &Cli,
    _: Option<String>,
    _: &Profile,
    _: Option<&std::path::Path>,
) -> u8 {
    eprintln!("error: this taskfab-console was built without the feature `remote`");
    USAGE
}

#[cfg(feature = "remote")]
async fn connect_and_run(
    cli: &Cli,
    name: Option<String>,
    profile: &Profile,
    home: Option<&std::path::Path>,
) -> u8 {
    use taskfab_console::{
        CommandOptions, CommandOutput, Console, ConsoleOptions, PlainFormat, PlainOptions,
    };

    let client = match remote::client(profile, home) {
        Ok(client) => client,
        Err(e) => {
            eprintln!("error: {e}");
            return USAGE;
        }
    };
    let api = client.api();
    if !cli.command.is_empty() {
        let mut options = CommandOptions::default()
            .output(match cli.output {
                Output::Text => CommandOutput::Text,
                Output::Json => CommandOutput::Json,
            })
            .yes(cli.yes)
            .connection(client.state())
            .interrupt(async {
                if tokio::signal::ctrl_c().await.is_err() {
                    // No Ctrl+C handler: the default one ends the process.
                    std::future::pending::<()>().await;
                }
            });
        if let Some(width) = std::env::var("COLUMNS")
            .ok()
            .and_then(|c| c.parse::<usize>().ok())
        {
            options = options.width(width);
        }
        return Console::command(api, &cli.command, options).await;
    }
    if !cli.plain {
        let mut options = ConsoleOptions::default()
            .connection(client.state())
            .reconnect(remote::ClientReconnect(client.clone()));
        if let Some(history) = history_file(name.as_deref()) {
            options = options.history(history);
        }
        match Console::open(api.clone(), options) {
            Ok(Some(console)) => {
                console.run().await;
                return 0;
            }
            // No terminal: the journal.
            Ok(None) => {}
            Err(e) => {
                eprintln!("error: {e}");
                return USAGE;
            }
        }
    }
    let mut options = PlainOptions::default()
        .format(match cli.format {
            Format::Text => PlainFormat::Text,
            Format::Jsonl => PlainFormat::Jsonl,
        })
        .connection(client.state());
    if let Some(level) = cli.logs {
        options = options.logs(level.into());
    }
    match Console::plain(api, std::io::stdout(), options).await {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("error: {e}");
            e.exit_code()
        }
    }
}

/// The history file of a profile: one per profile, in the console's data directory.
#[cfg(feature = "remote")]
fn history_file(profile: Option<&str>) -> Option<std::path::PathBuf> {
    let dir = config::dirs()?.data_dir().join("history");
    std::fs::create_dir_all(&dir).ok()?;
    Some(dir.join(history_name(profile)))
}

#[cfg(feature = "remote")]
/// The file name of a profile's history: its name, with any character that a file name
/// could not hold safely replaced by `_`.
fn history_name(profile: Option<&str>) -> String {
    let name: String = profile
        .unwrap_or("default")
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    format!("{name}.txt")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[cfg(feature = "remote")]
    fn one_history_file_per_profile() {
        assert_eq!(history_name(None), "default.txt");
        assert_eq!(history_name(Some("prod")), "prod.txt");
        assert_eq!(history_name(Some("../etc/x")), "___etc_x.txt");
    }

    #[test]
    fn yes_and_output_after_the_command() {
        let mut cli = Cli::parse_from(["taskfab-console", "shutdown", "--drain", "0s", "--yes"]);
        cli.options_after_the_command().unwrap_or_default();
        assert!(cli.yes);
        assert_eq!(cli.command, ["shutdown", "--drain", "0s"]);
        let mut cli = Cli::parse_from(["taskfab-console", "runs", "--output=json"]);
        cli.options_after_the_command().unwrap_or_default();
        assert_eq!(
            (cli.output, cli.command.as_slice()),
            (Output::Json, ["runs".to_owned()].as_slice())
        );
        let mut cli = Cli::parse_from([
            "taskfab-console",
            "--endpoint",
            "unix:///s",
            "runs",
            "--output",
            "yaml",
        ]);
        assert!(cli.options_after_the_command().is_err());
        assert_eq!(cli.endpoint.as_deref(), Some("unix:///s"));
    }
}
