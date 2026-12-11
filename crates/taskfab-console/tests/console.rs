//! The interactive console on a simulated terminal, over an in-process engine.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers fail the test on any unexpected value"
)]

use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use serde_json::{Value, json};
use taskfab_api::async_trait::async_trait;
use taskfab_api::{CallContext, EngineApi, RunState, SubmitOptions, TaskName};
use taskfab_console::{Console, ConsoleOptions};
use taskfab_core::{Engine, EngineLayer, Output, RunContext, TaskError, TaskHandler, TaskSpec};
use tilefab::crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use tilefab::{SimulatedTerminal, Size};
use tokio::sync::Semaphore;

fn init_logs() {
    static INIT: OnceLock<()> = OnceLock::new();
    INIT.get_or_init(|| {
        use tracing_subscriber::layer::SubscriberExt;
        let subscriber = tracing_subscriber::registry().with(EngineLayer::new());
        let _ = tracing::subscriber::set_global_default(subscriber);
    });
}

fn cx() -> CallContext {
    CallContext::local("tester").unwrap()
}

fn name(s: &str) -> TaskName {
    TaskName::try_from(s).unwrap()
}

struct Succeed;
#[async_trait]
impl TaskHandler for Succeed {
    async fn run(&self, _: RunContext, _: Value) -> Result<Output, TaskError> {
        Ok(Output::summary("42 pages"))
    }
}

/// Accepts one password, and never shows it.
struct Login;
#[async_trait]
impl TaskHandler for Login {
    async fn run(&self, _: RunContext, params: Value) -> Result<Output, TaskError> {
        match params.get("password").and_then(Value::as_str) {
            Some("hunter2" | "letmein") => Ok(Output::summary("password accepted")),
            _ => Err(TaskError::permanent("wrong password")),
        }
    }
}

/// Logs a warning holding control characters, a bidirectional override and a line break.
struct Noisy;
#[async_trait]
impl TaskHandler for Noisy {
    async fn run(&self, _: RunContext, _: Value) -> Result<Output, TaskError> {
        tracing::warn!("slow\u{9b}disk\u{202e}x\nend");
        Ok(Output::summary("noisy done"))
    }
}

/// Holds until a permit is released or the run is cancelled.
struct Hold(Arc<Semaphore>);
#[async_trait]
impl TaskHandler for Hold {
    async fn run(&self, ctx: RunContext, _: Value) -> Result<Output, TaskError> {
        ctx.progress(Some(0.5), Some("halfway".to_owned()));
        tokio::select! {
            permit = self.0.acquire() => {
                permit.map_err(|e| TaskError::permanent(e.to_string()))?.forget();
                Ok(Output::summary("released"))
            }
            () = ctx.cancelled() => Err(TaskError::Cancelled),
        }
    }
}

async fn engine(gate: &Arc<Semaphore>) -> Engine {
    init_logs();
    let engine = Engine::builder()
        .name("engine-a")
        .task(TaskSpec::new("ok", Succeed).description("Succeeds at once"))
        .task(TaskSpec::new("noisy", Noisy))
        .task(TaskSpec::new("hold", Hold(gate.clone())))
        .task(TaskSpec::new("login", Login).params_schema_json(json!({
            "type": "object",
            "properties": {
                "user": {"type": "string"},
                "password": {"type": "string", "writeOnly": true}
            }
        })))
        .schedule(
            taskfab_api::ScheduleSpec::new(
                name("ok"),
                taskfab_api::Trigger::every(Duration::from_secs(3600)),
            )
            .name("hourly".try_into().unwrap())
            .enabled(false),
        )
        .build()
        .unwrap();
    engine.start().await.unwrap();
    engine
}

struct Screen {
    terminal: SimulatedTerminal,
    task: tokio::task::JoinHandle<()>,
}

impl Screen {
    async fn open(api: Arc<dyn EngineApi>, options: ConsoleOptions) -> Self {
        let (console, terminal) = Console::simulated(api, options, Size::new(120, 30)).unwrap();
        let task = tokio::spawn(console.run());
        let screen = Self { terminal, task };
        screen.expect("type help").await;
        screen
    }

    fn key(&self, code: KeyCode, modifiers: KeyModifiers) {
        self.terminal
            .push(Event::Key(KeyEvent::new(code, modifiers)));
    }

    fn type_line(&self, line: &str) {
        for c in line.chars() {
            self.key(KeyCode::Char(c), KeyModifiers::NONE);
        }
        self.key(KeyCode::Enter, KeyModifiers::NONE);
    }

    /// Waits until no operation runs: `filter`, a local command, is refused while one does.
    async fn idle(&self) {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let (shown, refused) = (
                self.count("showing tasks"),
                self.count("a command is running"),
            );
            self.type_line("filter");
            loop {
                if self.count("showing tasks") > shown {
                    return;
                }
                if self.count("a command is running") > refused {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "never idle:\n{}",
                    self.text()
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Types a command once the previous one has ended.
    async fn command(&self, line: &str) {
        self.idle().await;
        self.type_line(line);
    }

    fn ctrl(&self, c: char) {
        self.key(KeyCode::Char(c), KeyModifiers::CONTROL);
    }

    fn text(&self) -> String {
        self.terminal.all_lines().join("\n")
    }

    /// Waits until the screen holds `text`.
    async fn expect(&self, text: &str) {
        let found = tokio::time::timeout(Duration::from_secs(10), async {
            while !self.text().contains(text) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        assert!(
            found.is_ok(),
            "never shown: {text:?}\n--- screen ---\n{}",
            self.text()
        );
    }

    /// Waits until the screen holds `text` at least `n` times.
    async fn expect_count(&self, text: &str, n: usize) {
        let found = tokio::time::timeout(Duration::from_secs(10), async {
            while self.count(text) < n {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        assert!(
            found.is_ok(),
            "not shown {n} times: {text:?}\n--- screen ---\n{}",
            self.text()
        );
    }

    fn count(&self, text: &str) -> usize {
        self.text().matches(text).count()
    }

    /// Waits until the console has ended.
    async fn ended(self) {
        tokio::time::timeout(Duration::from_secs(10), self.task)
            .await
            .expect("the console did not end")
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn in_process_the_prompt_has_no_connection_state() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine(&gate).await;
    let screen = Screen::open(engine.api(), ConsoleOptions::default()).await;
    screen.expect("engine-a ›").await;
    assert!(!screen.text().contains("reconnecting"));
    screen.command("reconnect").await;
    screen
        .expect("reconnect does not apply: this console runs in process")
        .await;
    screen.command("status").await;
    screen.expect("connection  in process").await;
    screen.command("quit").await;
    screen.ended().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn run_wait_tasks_runs_and_show() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine(&gate).await;
    let screen = Screen::open(engine.api(), ConsoleOptions::default()).await;
    screen.command("run ok --wait").await;
    screen.expect("Succeeded in").await;
    screen.expect("\"42 pages\"").await;
    screen.command("tasks").await;
    screen.expect("Succeeds at once").await;
    screen.command("runs --state succeeded").await;
    screen.expect("succeeded").await;
    let run = engine
        .api()
        .list_runs(
            &cx(),
            taskfab_api::RunFilter::default(),
            taskfab_api::PageRequest::first(),
        )
        .await
        .unwrap()
        .items[0]
        .id;
    let hex: String = run.to_string().replace('-', "");
    screen
        .command(&format!("show {}", &hex[hex.len() - 10..]))
        .await;
    screen.expect(&format!("run         {run}")).await;
    // An argument refused locally, before any call.
    screen.command("run ok --wait --timeout 30").await;
    screen.expect("invalid duration \"30\"").await;
    screen
        .command("schedule create ok --every 5m --misfire fire-all=0")
        .await;
    screen.expect("invalid misfire policy").await;
    screen.ctrl('d');
    screen.ended().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ctrl_c_ends_the_follow_not_the_run() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine(&gate).await;
    let screen = Screen::open(engine.api(), ConsoleOptions::default()).await;
    screen.command("run hold --follow").await;
    screen.expect("submitted").await;
    // A new command is refused while the operation runs.
    screen.type_line("runs");
    screen.expect("a command is running").await;
    screen.ctrl('c');
    screen.expect("stopped following").await;
    screen.expect("(still running; cancel").await;
    let runs = engine
        .api()
        .list_runs(
            &cx(),
            taskfab_api::RunFilter::default(),
            taskfab_api::PageRequest::first(),
        )
        .await
        .unwrap();
    assert_eq!(runs.items[0].state, RunState::Running);
    // The prompt is usable again.
    screen.command("runs").await;
    screen.expect("running").await;
    gate.add_permits(1);
    screen.expect("finished  Succeeded").await;
    screen.command("quit").await;
    screen.ended().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn confirmations() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine(&gate).await;
    let api = engine.api();
    let screen = Screen::open(api.clone(), ConsoleOptions::default()).await;
    // A run of another actor.
    let run = api
        .submit(&cx(), &name("hold"), json!({}), SubmitOptions::default())
        .await
        .unwrap();
    let hex: String = run.to_string().replace('-', "");
    let suffix = &hex[hex.len() - 8..];
    screen.expect(&format!("{suffix}  started")).await;
    screen.command(&format!("cancel {suffix}")).await;
    screen
        .expect("was started by tester: cancel it? [y/N]")
        .await;
    screen.type_line("n");
    screen.expect("not confirmed: nothing done").await;
    assert_eq!(
        api.get_run(&cx(), run).await.unwrap().state,
        RunState::Running
    );
    screen.command(&format!("cancel {suffix}")).await;
    screen.expect_count("cancel it? [y/N]", 2).await;
    screen.type_line("y");
    screen.expect(&format!("run {suffix} cancelled")).await;
    // A run of the console's own actor is cancelled at once.
    screen.command("run hold").await;
    screen.expect_count("submitted", 1).await;
    let own = api
        .list_runs(
            &cx(),
            taskfab_api::RunFilter::default().states([RunState::Queued, RunState::Running]),
            taskfab_api::PageRequest::first(),
        )
        .await
        .unwrap()
        .items[0]
        .id;
    let own_hex: String = own.to_string().replace('-', "");
    screen
        .command(&format!("cancel {}", &own_hex[own_hex.len() - 8..]))
        .await;
    screen
        .expect(&format!("run {} cancelled", &own_hex[own_hex.len() - 8..]))
        .await;
    // A schedule deletion; a code schedule cannot be deleted, but the question comes first.
    screen.command("schedule delete hourly").await;
    screen.expect("delete schedule hourly? [y/N]").await;
    screen.ctrl('c');
    screen.expect("not confirmed").await;
    // Shutdown.
    screen.command("shutdown --drain 0s").await;
    screen.expect("shut down the engine engine-a").await;
    screen.type_line("no");
    screen.expect_count("not confirmed", 3).await;
    screen.command("shutdown --drain 0s").await;
    screen
        .expect_count("shut down the engine engine-a", 2)
        .await;
    screen.type_line("y");
    screen.expect("the engine has stopped").await;
    screen.ended().await;
}

fn history_file(test: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("taskfab-console-{}-{test}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("history");
    let _ = std::fs::remove_file(&path);
    path
}

#[tokio::test(flavor = "multi_thread")]
async fn a_secret_never_reaches_the_history() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine(&gate).await;
    let path = history_file("secret");
    let screen = Screen::open(engine.api(), ConsoleOptions::default().history(&path)).await;
    screen
        .command("run login user=me password=hunter2 --wait")
        .await;
    screen.expect("Succeeded").await;
    screen.command("run ok --wait").await;
    screen.expect("\"42 pages\"").await;
    // `key=?` is only for a secret, and asks for it.
    screen.command("run login user=?").await;
    screen.expect("user is not a secret").await;
    screen.command("quit").await;
    screen.ended().await;
    let history = std::fs::read_to_string(&path).unwrap_or_default();
    assert!(history.contains("run ok --wait"), "{history}");
    assert!(!history.contains("hunter2"), "{history}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_secret_is_asked_for_masked() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine(&gate).await;
    let path = history_file("ask");
    let screen = Screen::open(engine.api(), ConsoleOptions::default().history(&path)).await;
    screen.command("run login user=me password=? --wait").await;
    // Typed once the prompt asks for it: keys typed before go to the normal line.
    screen.expect("password (secret) ›").await;
    screen.type_line("letmein");
    screen.expect("password accepted").await;

    // Ctrl+C gives up: nothing is submitted.
    screen.command("run login password=?").await;
    screen.expect_count("password (secret) ›", 2).await;
    screen.ctrl('c');
    screen
        .expect("no value given for password: nothing done")
        .await;

    // A schedule too; then the prompt is back with the line typed before.
    screen
        .command("schedule create login --every 1h --name nightly-login password=?")
        .await;
    screen.expect_count("password (secret) ›", 3).await;
    screen.type_line("letmein");
    screen.expect("created; ").await;

    let shown = screen.text();
    assert!(!shown.contains("letmein"), "{shown}");
    screen.command("quit").await;
    screen.ended().await;
    let history = std::fs::read_to_string(&path).unwrap_or_default();
    assert!(
        history.contains("run login user=me password=? --wait"),
        "{history}"
    );
    assert!(!history.contains("letmein"), "{history}");
}

#[tokio::test(flavor = "multi_thread")]
async fn values_are_cleaned_on_screen() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine(&gate).await;
    let screen = Screen::open(engine.api(), ConsoleOptions::default()).await;
    screen.command("run noisy --wait").await;
    screen.expect("noisy done").await;
    // The log line arrives through the second subscription (warn and above). The engine
    // replaced the controls with U+FFFD, shown as they are, and split the message at its
    // line break.
    screen.expect("warn  slow\u{fffd}disk\u{fffd}x").await;
    screen.expect("warn  end").await;
    screen.command("quit").await;
    screen.ended().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn run_key_and_not_before() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine(&gate).await;
    let screen = Screen::open(engine.api(), ConsoleOptions::default()).await;
    screen.command("run hold --key nightly-1").await;
    screen.expect("submitted").await;
    screen.command("run hold --key nightly-1").await;
    screen.expect("was already submitted with this key").await;
    let runs = engine
        .api()
        .list_runs(
            &cx(),
            taskfab_api::RunFilter::default(),
            taskfab_api::PageRequest::first(),
        )
        .await
        .unwrap();
    assert_eq!(runs.items.len(), 1);
    // A year and a day ahead: refused by the engine.
    let far = taskfab_api::jiff::Timestamp::now()
        .checked_add(taskfab_api::jiff::SignedDuration::from_hours(367 * 24))
        .unwrap();
    screen.command(&format!("run ok --not-before {far}")).await;
    screen.expect("error:").await;
    let near = taskfab_api::jiff::Timestamp::now()
        .checked_add(taskfab_api::jiff::SignedDuration::from_hours(1))
        .unwrap();
    screen.command(&format!("run ok --not-before {near}")).await;
    // The third: "was already submitted" counts too.
    screen.expect_count("submitted", 3).await;
    let page = engine
        .api()
        .list_runs(
            &cx(),
            taskfab_api::RunFilter::default().tasks([name("ok")]),
            taskfab_api::PageRequest::first(),
        )
        .await
        .unwrap();
    assert_eq!(
        page.items[0].not_before.map(|t| t.as_second()),
        Some(near.as_second())
    );
    screen.command("quit").await;
    screen.ended().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ends_when_the_engine_stops() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine(&gate).await;
    let screen = Screen::open(engine.api(), ConsoleOptions::default()).await;
    engine
        .api()
        .shutdown(&cx(), taskfab_api::ShutdownMode::Now)
        .await
        .unwrap();
    screen.expect("the engine has stopped").await;
    screen.ended().await;
}
