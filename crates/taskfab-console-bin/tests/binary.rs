//! The `taskfab-console` binary against a server on loopback: one-shot mode with its exit
//! codes, a profile, and the journal.

#![cfg(feature = "remote")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers fail the test on any unexpected value"
)]

use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Output as Ended, Stdio};
use std::time::Duration;

use serde_json::Value;
use taskfab_api::async_trait::async_trait;
use taskfab_api::{CallContext, ShutdownMode};
use taskfab_core::{Engine, Output, RunContext, TaskError, TaskHandler, TaskSpec};
use taskfab_server::{RoleMap, Server, ServerHandle, TokenStore, generate_token};

struct Succeed;
#[async_trait]
impl TaskHandler for Succeed {
    async fn run(&self, _: RunContext, _: Value) -> Result<Output, TaskError> {
        Ok(Output::summary("42 pages"))
    }
}

struct Fail;
#[async_trait]
impl TaskHandler for Fail {
    async fn run(&self, _: RunContext, _: Value) -> Result<Output, TaskError> {
        Err(TaskError::permanent("disk full"))
    }
}

/// A new directory under the system's temporary directory.
fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "tfab-bin-{name}-{}-{}",
        std::process::id(),
        taskfab_api::RunId::generate()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Writes `text` to `path` with mode `0600`.
fn write_private(path: &Path, text: &str) {
    std::fs::write(path, text).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
}

/// An engine behind a plaintext loopback server, with a token file per role in `dir`.
struct Stack {
    engine: Engine,
    _server: ServerHandle,
    addr: SocketAddr,
    dir: PathBuf,
}

impl Stack {
    async fn start() -> Self {
        let engine = Engine::builder()
            .name("engine-b")
            .task(TaskSpec::new("ok", Succeed))
            .task(TaskSpec::new("fail", Fail))
            .build()
            .unwrap();
        engine.start().await.unwrap();
        let dir = scratch("stack");
        let (mut tokens, mut roles) = (String::new(), String::new());
        for role in ["observer", "operator", "admin"] {
            let generated = generate_token(role, None).unwrap();
            tokens.push_str(&generated.line);
            write_private(&dir.join(role), &generated.token);
            roles.push_str(&format!(
                "[[roles]]\nidentity = \"token:{role}\"\nroles = [\"{role}\"]\n"
            ));
        }
        write_private(&dir.join("tokens.toml"), &tokens);
        write_private(&dir.join("roles.toml"), &roles);
        // An empty configuration, so that the user's own is never read.
        std::fs::write(dir.join("none.toml"), "").unwrap();
        let server = Server::builder(engine.api())
            .listen_tcp("127.0.0.1:0".parse().unwrap())
            .allow_insecure_loopback(true)
            .tokens(TokenStore::from_file(dir.join("tokens.toml")).unwrap())
            .roles(RoleMap::from_file(dir.join("roles.toml")).unwrap())
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();
        let addr = server.local_addrs()[0];
        Self {
            engine,
            _server: server,
            addr,
            dir,
        }
    }

    fn endpoint(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// The console as `role`, with `args`, without a configuration file of the user's.
    fn console(&self, role: &str, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_taskfab-console"));
        command
            .arg("--config")
            .arg(self.dir.join("none.toml"))
            .args(["--endpoint", &self.endpoint(), "--token-file"])
            .arg(self.dir.join(role))
            .args(args)
            .stdin(Stdio::null());
        command
    }
}

/// The console with `args` only.
fn bare(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_taskfab-console"));
    command.args(args).stdin(Stdio::null());
    command
}

async fn output(mut command: Command) -> Ended {
    tokio::task::spawn_blocking(move || command.output().unwrap())
        .await
        .unwrap()
}

fn code(ended: &Ended) -> i32 {
    ended.status.code().unwrap()
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

#[tokio::test(flavor = "multi_thread")]
async fn one_shot_commands_and_their_codes() {
    let stack = Stack::start().await;
    let ended = output(stack.console("operator", &["run", "ok", "--wait"])).await;
    assert_eq!(code(&ended), 0, "{}", text(&ended.stderr));
    assert!(text(&ended.stdout).contains("42 pages"));
    let ended = output(stack.console("operator", &["run", "fail", "--wait"])).await;
    assert_eq!(code(&ended), 1, "{}", text(&ended.stderr));
    // The caller's roles are checked locally.
    let ended = output(stack.console("observer", &["run", "ok"])).await;
    assert_eq!(code(&ended), 3, "{}", text(&ended.stderr));
    assert!(text(&ended.stderr).contains("needs the role operator"));
    // A usage error, and a confirmation without --yes.
    let ended = output(stack.console("admin", &["run", "ok", "--timeout", "5"])).await;
    assert_eq!(code(&ended), 2, "{}", text(&ended.stderr));
    let ended = output(stack.console("admin", &["shutdown"])).await;
    assert_eq!(code(&ended), 2, "{}", text(&ended.stderr));
    assert!(text(&ended.stderr).contains("--yes"));
    // --output json after the command.
    let ended = output(stack.console("observer", &["tasks", "--output", "json"])).await;
    assert_eq!(code(&ended), 0, "{}", text(&ended.stderr));
    let tasks: Value = serde_json::from_slice(&ended.stdout).unwrap();
    assert_eq!(tasks.as_array().unwrap().len(), 2);
    // A refused token: 3.
    write_private(
        &stack.dir.join("wrong"),
        &format!("tfab_{}", "A".repeat(43)),
    );
    let ended = output(stack.console("wrong", &["status"])).await;
    assert_eq!(code(&ended), 3, "{}", text(&ended.stderr));
    // A wrong command line or configuration: 2.
    let none = stack.dir.join("none.toml");
    let ended = output(bare(&[
        "--config",
        none.to_str().unwrap(),
        "--profile",
        "staging",
        "status",
    ]))
    .await;
    assert_eq!(code(&ended), 2, "{}", text(&ended.stderr));
    assert!(text(&ended.stderr).contains("no profile named \"staging\""));
    // A token never goes over http:// outside loopback.
    let ended = output(bare(&[
        "--config",
        none.to_str().unwrap(),
        "--endpoint",
        "http://192.0.2.1:7443",
        "status",
    ]))
    .await;
    assert_eq!(code(&ended), 2, "{}", text(&ended.stderr));
}

/// A profile whose paths start with `~/`, from a configuration file.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_profile_with_paths_under_the_home_directory() {
    let stack = Stack::start().await;
    let home = scratch("home");
    let token = std::fs::read_to_string(stack.dir.join("operator")).unwrap();
    write_private(&home.join("ops.token"), &token);
    let config = home.join("config.toml");
    std::fs::write(
        &config,
        format!(
            "default = \"local\"\n\n[profiles.local]\nendpoint = \"{}\"\ntoken_file = \"~/ops.token\"\n\n\
             [profiles.literal]\nendpoint = \"{}\"\ntoken_file = \"$HOME/ops.token\"\n",
            stack.endpoint(),
            stack.endpoint()
        ),
    )
    .unwrap();
    let console = |args: &[&str]| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_taskfab-console"));
        command
            .env("HOME", &home)
            .args(["--config", "~/config.toml"])
            .args(args)
            .stdin(Stdio::null());
        command
    };
    let ended = output(console(&["run", "ok", "--wait"])).await;
    assert_eq!(code(&ended), 0, "{}", text(&ended.stderr));
    // `$HOME` is not expanded: the file does not exist.
    let ended = output(console(&["--profile", "literal", "status"])).await;
    assert_eq!(code(&ended), 2, "{}", text(&ended.stderr));
    assert!(
        text(&ended.stderr).contains("$HOME/ops.token"),
        "{}",
        text(&ended.stderr)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_journal_in_json_lines() {
    let stack = Stack::start().await;
    let mut command = stack.console("observer", &["--plain", "--format", "jsonl"]);
    let mut child = command.stdout(Stdio::piped()).spawn().unwrap();
    let stdout = child.stdout.take().unwrap();
    let (tx, mut lines) = tokio::sync::mpsc::unbounded_channel();
    let reader = tokio::task::spawn_blocking(move || {
        for line in BufReader::new(stdout).lines() {
            let _ = tx.send(line.unwrap());
        }
    });
    let first = tokio::time::timeout(Duration::from_secs(30), lines.recv())
        .await
        .unwrap()
        .unwrap();
    let start: Value = serde_json::from_str(&first).unwrap();
    assert_eq!(start["kind"], "start");
    assert_eq!(start["info"]["name"], "engine-b");
    // Once a run's start is in the journal, its subscription is live: the engine stops, and
    // the journal ends with it. (A journal that subscribes after the engine has stopped
    // waits for it to come back.)
    let cx = CallContext::local("tester").unwrap();
    stack
        .engine
        .api()
        .submit(
            &cx,
            &"ok".parse().unwrap(),
            serde_json::json!({}),
            taskfab_api::SubmitOptions::default(),
        )
        .await
        .unwrap();
    loop {
        let line = tokio::time::timeout(Duration::from_secs(30), lines.recv())
            .await
            .unwrap()
            .unwrap();
        if line.contains("\"run_started\"") {
            break;
        }
    }
    stack
        .engine
        .api()
        .shutdown(
            &cx,
            ShutdownMode::Drain {
                grace: Duration::from_secs(1),
            },
        )
        .await
        .unwrap();
    reader.await.unwrap();
    let mut rest = Vec::new();
    while let Ok(line) = lines.try_recv() {
        rest.push(line);
    }
    let status = tokio::task::spawn_blocking(move || child.wait().unwrap())
        .await
        .unwrap();
    assert!(
        rest.iter().any(|l| l.contains("\"engine_state\"")),
        "{rest:?}"
    );
    // The engine stopping ends the journal normally, or the connection with it: never a
    // usage error.
    assert!(matches!(status.code(), Some(0 | 4)), "{status:?}");
}
