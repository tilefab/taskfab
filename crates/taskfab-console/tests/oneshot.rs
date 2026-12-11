//! One-shot mode: one command, its result on stdout, and its exit code (CLIENT §3.7), over
//! an in-process engine and a wrapper that changes some of its answers.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers fail the test on any unexpected value"
)]

use std::io::Write;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use serde_json::{Value, json};
use taskfab_api::async_trait::async_trait;
use taskfab_api::jiff::{SignedDuration, Timestamp};
use taskfab_api::{
    ApiError, ApiResult, CallContext, Catalogue, Cursor, EngineApi, EventFilter, EventStream, Info,
    LogRecord, Origin, Page, PageRequest, Priority, Run, RunFilter, RunId, RunState, RunSummary,
    Schedule, ScheduleRef, ScheduleSpec, ScheduleSummary, ScheduleUpdate, ShutdownMode, Snapshot,
    SubmitOptions, TaskName, TriggerOutcome,
};
use taskfab_console::{
    CommandOptions, CommandOutput, ConnectionError, ConnectionErrorKind, ConnectionState, Console,
};
use taskfab_core::{Engine, EngineLayer, Output, RunContext, TaskError, TaskHandler, TaskSpec};
use tokio::sync::{Semaphore, watch};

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

struct Fail;
#[async_trait]
impl TaskHandler for Fail {
    async fn run(&self, _: RunContext, _: Value) -> Result<Output, TaskError> {
        Err(TaskError::permanent("disk full"))
    }
}

/// Holds until a permit is released or the run is cancelled.
struct Hold(Arc<Semaphore>);
#[async_trait]
impl TaskHandler for Hold {
    async fn run(&self, ctx: RunContext, _: Value) -> Result<Output, TaskError> {
        tracing::info!("holding");
        tokio::select! {
            permit = self.0.acquire() => {
                permit.map_err(|e| TaskError::permanent(e.to_string()))?.forget();
                Ok(Output::summary("released"))
            }
            () = ctx.cancelled() => Err(TaskError::Cancelled),
        }
    }
}

fn init_logs() {
    static INIT: OnceLock<()> = OnceLock::new();
    INIT.get_or_init(|| {
        use tracing_subscriber::layer::SubscriberExt;
        let subscriber = tracing_subscriber::registry().with(EngineLayer::new());
        let _ = tracing::subscriber::set_global_default(subscriber);
    });
}

async fn engine(gate: &Arc<Semaphore>) -> Engine {
    init_logs();
    let engine = Engine::builder()
        .name("engine-a")
        .task(TaskSpec::new("ok", Succeed))
        .task(TaskSpec::new("fail", Fail))
        .task(TaskSpec::new("hold", Hold(gate.clone())))
        .schedule(
            ScheduleSpec::new(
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

/// The engine, with some answers changed.
struct Over {
    inner: Arc<dyn EngineApi>,
    /// The caller's roles that `info` reports.
    roles: Option<Vec<String>>,
    /// The calls other than `info`.
    calls: AtomicUsize,
    /// The answer of `submit` and `cancel`.
    error: Mutex<Option<ApiError>>,
    /// Every run is unknown: `get_run`, `wait` and `run_logs` answer `NotFound`.
    lost: AtomicBool,
    /// The state `wait` reports.
    ended: Option<RunState>,
    /// The page `list_runs` answers.
    runs: Option<Vec<RunSummary>>,
}

impl Over {
    fn new(engine: &Engine) -> Self {
        Self {
            inner: engine.api(),
            roles: None,
            calls: AtomicUsize::new(0),
            error: Mutex::new(None),
            lost: AtomicBool::new(false),
            ended: None,
            runs: None,
        }
    }

    fn call(&self) {
        self.calls.fetch_add(1, Ordering::SeqCst);
    }

    fn error(&self) -> ApiResult<()> {
        match self.error.lock().unwrap().clone() {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    fn known(&self, run: RunId) -> ApiResult<()> {
        if self.lost.load(Ordering::SeqCst) {
            return Err(ApiError::NotFound {
                target: format!("run {run}"),
            });
        }
        Ok(())
    }
}

#[async_trait]
impl EngineApi for Over {
    async fn info(&self, cx: &CallContext) -> ApiResult<Info> {
        let mut info = self.inner.info(cx).await?;
        if let Some(roles) = &self.roles {
            info.caller.roles.clone_from(roles);
        }
        Ok(info)
    }
    async fn catalogue(&self, cx: &CallContext) -> ApiResult<Catalogue> {
        self.call();
        self.inner.catalogue(cx).await
    }
    async fn submit(
        &self,
        cx: &CallContext,
        task: &TaskName,
        params: Value,
        options: SubmitOptions,
    ) -> ApiResult<RunId> {
        self.call();
        self.error()?;
        self.inner.submit(cx, task, params, options).await
    }
    async fn cancel(&self, cx: &CallContext, run: RunId, reason: Option<String>) -> ApiResult<()> {
        self.call();
        self.error()?;
        self.inner.cancel(cx, run, reason).await
    }
    async fn get_run(&self, cx: &CallContext, run: RunId) -> ApiResult<Run> {
        self.call();
        self.known(run)?;
        self.inner.get_run(cx, run).await
    }
    async fn list_runs(
        &self,
        cx: &CallContext,
        filter: RunFilter,
        page: PageRequest,
    ) -> ApiResult<Page<RunSummary>> {
        self.call();
        match &self.runs {
            Some(runs) => Ok(Page::new(runs.clone(), None)),
            None => self.inner.list_runs(cx, filter, page).await,
        }
    }
    async fn run_logs(
        &self,
        cx: &CallContext,
        run: RunId,
        attempt: u32,
        page: PageRequest,
    ) -> ApiResult<Page<LogRecord>> {
        self.call();
        self.known(run)?;
        self.inner.run_logs(cx, run, attempt, page).await
    }
    async fn wait(&self, cx: &CallContext, run: RunId, timeout: Duration) -> ApiResult<Run> {
        self.call();
        self.known(run)?;
        let mut record = self.inner.wait(cx, run, timeout).await?;
        if let Some(state) = self.ended {
            record.state = state;
        }
        Ok(record)
    }
    async fn list_schedules(&self, cx: &CallContext) -> ApiResult<Vec<ScheduleSummary>> {
        self.call();
        self.inner.list_schedules(cx).await
    }
    async fn get_schedule(&self, cx: &CallContext, schedule: &ScheduleRef) -> ApiResult<Schedule> {
        self.call();
        self.inner.get_schedule(cx, schedule).await
    }
    async fn create_schedule(&self, cx: &CallContext, spec: ScheduleSpec) -> ApiResult<Schedule> {
        self.call();
        self.inner.create_schedule(cx, spec).await
    }
    async fn update_schedule(
        &self,
        cx: &CallContext,
        schedule: &ScheduleRef,
        update: ScheduleUpdate,
    ) -> ApiResult<Schedule> {
        self.call();
        self.inner.update_schedule(cx, schedule, update).await
    }
    async fn delete_schedule(&self, cx: &CallContext, schedule: &ScheduleRef) -> ApiResult<()> {
        self.call();
        self.inner.delete_schedule(cx, schedule).await
    }
    async fn pause_schedule(
        &self,
        cx: &CallContext,
        schedule: &ScheduleRef,
    ) -> ApiResult<Schedule> {
        self.call();
        self.inner.pause_schedule(cx, schedule).await
    }
    async fn resume_schedule(
        &self,
        cx: &CallContext,
        schedule: &ScheduleRef,
    ) -> ApiResult<Schedule> {
        self.call();
        self.inner.resume_schedule(cx, schedule).await
    }
    async fn trigger_schedule(
        &self,
        cx: &CallContext,
        schedule: &ScheduleRef,
    ) -> ApiResult<TriggerOutcome> {
        self.call();
        self.inner.trigger_schedule(cx, schedule).await
    }
    async fn snapshot(&self, cx: &CallContext, finished_runs: u32) -> ApiResult<Snapshot> {
        self.call();
        self.inner.snapshot(cx, finished_runs).await
    }
    async fn subscribe(
        &self,
        cx: &CallContext,
        from: Cursor,
        filter: EventFilter,
    ) -> ApiResult<EventStream> {
        self.call();
        self.inner.subscribe(cx, from, filter).await
    }
    async fn shutdown(&self, cx: &CallContext, mode: ShutdownMode) -> ApiResult<()> {
        self.call();
        self.inner.shutdown(cx, mode).await
    }
}

/// A writer whose bytes the test reads back.
#[derive(Clone, Default)]
struct Buffer(Arc<Mutex<Vec<u8>>>);

impl Write for Buffer {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Buffer {
    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

/// What a command gave.
#[derive(Debug)]
struct Ended {
    code: u8,
    out: String,
    err: String,
}

impl Ended {
    /// The JSON objects of stdout, one per line.
    fn json(&self) -> Vec<Value> {
        self.out
            .lines()
            .map(|l| serde_json::from_str(l).unwrap_or_else(|e| panic!("{e}: {l}")))
            .collect()
    }
}

async fn command(api: Arc<dyn EngineApi>, line: &str, options: CommandOptions) -> Ended {
    let (out, err) = (Buffer::default(), Buffer::default());
    let words: Vec<String> = line.split_whitespace().map(str::to_owned).collect();
    let code = Console::command(api, &words, options.stdout(out.clone()).stderr(err.clone())).await;
    Ended {
        code,
        out: out.text(),
        err: err.text(),
    }
}

async fn text(api: &Arc<dyn EngineApi>, line: &str) -> Ended {
    command(api.clone(), line, CommandOptions::default()).await
}

async fn json(api: &Arc<dyn EngineApi>, line: &str) -> Ended {
    command(
        api.clone(),
        line,
        CommandOptions::default().output(CommandOutput::Json),
    )
    .await
}

fn hex(id: RunId) -> String {
    id.to_string().replace('-', "")
}

#[tokio::test(flavor = "multi_thread")]
async fn run_and_its_outcome_codes() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine(&gate).await;
    let api = engine.api();
    // Submitted: 0, with the id.
    let ended = text(&api, "run ok").await;
    assert_eq!(ended.code, 0, "{ended:?}");
    assert!(ended.out.contains("submitted"), "{ended:?}");
    let ended = json(&api, "run ok").await;
    assert_eq!(ended.code, 0, "{ended:?}");
    let id = ended.json()[0]["run_id"].as_str().unwrap().to_owned();
    RunId::from_str(&id).unwrap();
    // Waited for: the outcome gives the code.
    let ended = text(&api, "run ok --wait").await;
    assert_eq!(ended.code, 0, "{ended:?}");
    assert!(ended.out.contains("42 pages"), "{ended:?}");
    let ended = text(&api, "run fail --wait").await;
    assert_eq!(ended.code, 1, "{ended:?}");
    assert!(ended.out.contains("disk full"), "{ended:?}");
    let ended = json(&api, "run fail --follow").await;
    assert_eq!(ended.code, 1, "{ended:?}");
    let records = ended.json();
    assert_eq!(records.last().unwrap()["state"], "failed", "{ended:?}");
    // The run record with --output json.
    let ended = json(&api, "run ok --wait").await;
    assert_eq!(ended.json()[0]["state"], "succeeded", "{ended:?}");
    // --timeout: 6, and the run goes on.
    let ended = text(&api, "run hold --wait --timeout 200ms").await;
    assert_eq!(ended.code, 6, "{ended:?}");
    assert!(ended.err.contains("still running after"), "{ended:?}");
    let ended = json(&api, "run hold --follow --timeout 200ms").await;
    assert_eq!(ended.code, 6, "{ended:?}");
    let last = ended.json().pop().unwrap();
    assert_eq!(
        (&last["kind"], &last["code"]),
        (&json!("error"), &json!("timeout"))
    );
    let active = api
        .list_runs(
            &cx(),
            RunFilter::default().states([RunState::Running, RunState::Queued]),
            PageRequest::first(),
        )
        .await
        .unwrap();
    assert_eq!(active.items.len(), 2);
    // Interrupted: 5.
    let mut over = Over::new(&engine);
    over.ended = Some(RunState::Interrupted);
    let ended = text(&(Arc::new(over) as Arc<dyn EngineApi>), "run ok --wait").await;
    assert_eq!(ended.code, 5, "{ended:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_given_twice_and_a_far_not_before() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine(&gate).await;
    let api = engine.api();
    let first = json(&api, "run hold --key nightly-1").await;
    let second = json(&api, "run hold --key nightly-1").await;
    assert_eq!((first.code, second.code), (0, 0), "{second:?}");
    assert_eq!(first.json()[0]["run_id"], second.json()[0]["run_id"]);
    let far = Timestamp::now()
        .checked_add(SignedDuration::from_hours(367 * 24))
        .unwrap();
    let ended = text(&api, &format!("run ok --not-before {far}")).await;
    assert_eq!(ended.code, 2, "{ended:?}");
    assert!(ended.err.starts_with("error: "), "{ended:?}");
    assert!(ended.out.is_empty(), "{ended:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn usage_errors() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine(&gate).await;
    let api = engine.api();
    for line in [
        "",
        "frobnicate",
        "run",
        "run nosuchtask",
        "run ok --timeout 5",
        "run ok --timeout -5s",
        "run ok --priority urgent",
        "runs --state lost",
        "show 1234",
        "show 00000000",
        "pause weekly",
        "schedule create ok --every 1h --misfire fire-all=0",
        "filter --level warn",
        "reconnect",
        "clear",
        "quit",
        "help nosuchcommand",
    ] {
        let ended = text(&api, line).await;
        assert_eq!(ended.code, 2, "{line}: {ended:?}");
        assert!(ended.err.starts_with("error: "), "{line}: {ended:?}");
    }
    // The same error as an object on stdout.
    let ended = json(&api, "show 00000000").await;
    assert_eq!(ended.code, 2);
    let error = &ended.json()[0];
    assert_eq!(error["kind"], "error");
    assert!(error["message"].as_str().unwrap().contains("00000000"));
    assert!(ended.err.is_empty());
    let ended = text(&api, "help").await;
    assert_eq!(ended.code, 0, "{ended:?}");
    assert!(ended.out.contains("schedule"), "{ended:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn confirmations_need_yes() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine(&gate).await;
    let api = engine.api();
    // A run of another actor: the console's actor is `console`.
    let run = api
        .submit(&cx(), &name("hold"), json!({}), SubmitOptions::default())
        .await
        .unwrap();
    let suffix = &hex(run)[24..];
    for line in [
        format!("cancel {suffix}"),
        "schedule delete hourly".to_owned(),
        "shutdown --drain 0s".to_owned(),
    ] {
        let ended = text(&api, &line).await;
        assert_eq!(ended.code, 2, "{line}: {ended:?}");
        assert!(
            ended.err.contains("confirm with --yes"),
            "{line}: {ended:?}"
        );
    }
    // Nothing was cancelled: the run is still active (queued or running).
    assert!(!api.get_run(&cx(), run).await.unwrap().state.is_terminal());
    let yes = || CommandOptions::default().yes(true);
    let ended = command(api.clone(), &format!("cancel {suffix}"), yes()).await;
    assert_eq!(ended.code, 0, "{ended:?}");
    assert!(ended.out.contains("cancelled"), "{ended:?}");
    api.wait(&cx(), run, Duration::from_secs(10)).await.unwrap();
    // Already finished: 0, with its state.
    let ended = command(api.clone(), &format!("cancel {suffix}"), yes()).await;
    assert_eq!(ended.code, 0, "{ended:?}");
    assert!(ended.out.contains("already finished"), "{ended:?}");
    // A code schedule cannot be deleted: the engine refuses it (ReadOnly, 2).
    let ended = command(api.clone(), "schedule delete hourly", yes()).await;
    assert_eq!(ended.code, 2, "{ended:?}");
    let ended = command(api.clone(), "shutdown --drain 0s", yes()).await;
    assert_eq!(ended.code, 0, "{ended:?}");
    assert!(ended.out.contains("shutting down"), "{ended:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_forbidden_command_is_refused_without_a_call() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine(&gate).await;
    let mut over = Over::new(&engine);
    over.roles = Some(vec!["observer".to_owned()]);
    let over = Arc::new(over);
    let api: Arc<dyn EngineApi> = over.clone();
    for line in ["run ok", "pause hourly", "shutdown --drain 0s"] {
        let ended = command(api.clone(), line, CommandOptions::default().yes(true)).await;
        assert_eq!(ended.code, 3, "{line}: {ended:?}");
        assert!(ended.err.contains("needs the role"), "{line}: {ended:?}");
    }
    assert_eq!(over.calls.load(Ordering::SeqCst), 0);
    let ended = json(&api, "tasks").await;
    assert_eq!(ended.code, 0, "{ended:?}");
    assert_eq!(ended.json()[0].as_array().unwrap().len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn every_error_has_its_code() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine(&gate).await;
    let over = Arc::new(Over::new(&engine));
    let api: Arc<dyn EngineApi> = over.clone();
    let run = RunId::from_str("0190f1a2-0000-7000-8000-0000000091bd").unwrap();
    let message = || "refused".to_owned();
    let cases = [
        (ApiError::UnknownTask { task: "x".into() }, 2),
        (ApiError::InvalidParams { violations: vec![] }, 2),
        (ApiError::InvalidSchedule { message: message() }, 2),
        (ApiError::NotFound { target: "x".into() }, 2),
        (
            ApiError::AlreadyExists {
                name: "x".try_into().unwrap(),
            },
            2,
        ),
        (
            ApiError::ReadOnly {
                schedule: "0190f1a2-0000-7000-8000-00000000c0de".parse().unwrap(),
            },
            2,
        ),
        (ApiError::IdempotencyConflict { run }, 2),
        (ApiError::QueueFull, 4),
        (ApiError::LimitReached { limit: "x".into() }, 4),
        (ApiError::ShuttingDown, 4),
        (ApiError::Unavailable { message: message() }, 4),
        (ApiError::Internal { message: message() }, 4),
        (ApiError::Unauthenticated { message: message() }, 3),
        (ApiError::PermissionDenied { message: message() }, 3),
        (ApiError::Duplicate { run }, 0),
    ];
    for (error, code) in cases {
        let name = error.code();
        *over.error.lock().unwrap() = Some(error);
        let ended = text(&api, "run ok").await;
        assert_eq!(ended.code, code, "{name}: {ended:?}");
        let ended = json(&api, "run ok").await;
        assert_eq!(ended.code, code, "{name}: {ended:?}");
        if code != 0 {
            assert_eq!(ended.json()[0]["code"], name, "{ended:?}");
        }
    }
    *over.error.lock().unwrap() = Some(ApiError::AlreadyFinished {
        run,
        state: RunState::Succeeded,
    });
    let ended = text(&api, &format!("cancel {run}")).await;
    assert_eq!(ended.code, 0, "{ended:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_run() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine(&gate).await;
    let over = Arc::new(Over::new(&engine));
    over.lost.store(true, Ordering::SeqCst);
    let api: Arc<dyn EngineApi> = over.clone();
    for line in ["run hold --wait", "run hold --follow"] {
        let ended = text(&api, line).await;
        assert_eq!(ended.code, 5, "{line}: {ended:?}");
        assert!(
            ended
                .err
                .contains("was lost: the engine restarted without a persistent store"),
            "{line}: {ended:?}"
        );
    }
    let run = RunId::from_str("0190f1a2-0000-7000-8000-0000000091bd").unwrap();
    let ended = text(&api, &format!("logs -f {run}")).await;
    assert_eq!(ended.code, 0, "{ended:?}");
    assert!(ended.err.contains("was lost"), "{ended:?}");
    let ended = json(&api, &format!("logs -f {run}")).await;
    assert_eq!(ended.json()[0]["code"], "lost", "{ended:?}");
    // Not seen before: an unknown run is a usage error.
    let ended = text(&api, &format!("logs {run}")).await;
    assert_eq!(ended.code, 2, "{ended:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn two_runs_sharing_their_last_8_digits() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine(&gate).await;
    let summary = |id: &str| {
        Run::queued(
            id.parse().unwrap(),
            name("ok"),
            json!({}),
            "tester",
            Origin::Request,
            Priority::Normal,
            Timestamp::now(),
        )
        .summary()
    };
    let mut over = Over::new(&engine);
    over.runs = Some(vec![
        summary("0190a5b2-7c3d-7e4f-8a9b-aaaa3f2a9c1e"),
        summary("0190a5b2-7c3d-7e4f-8a9b-bbbb3f2a9c1e"),
    ]);
    let api: Arc<dyn EngineApi> = Arc::new(over);
    let ended = text(&api, "show 3f2a9c1e").await;
    assert_eq!(ended.code, 2, "{ended:?}");
    assert!(ended.err.contains("give a longer suffix"), "{ended:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn logs_and_their_follow() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine(&gate).await;
    let api = engine.api();
    let run = json(&api, "run hold").await.json()[0]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let follow = tokio::spawn({
        let api = api.clone();
        let run = run.clone();
        async move { text(&api, &format!("logs -f {run}")).await }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    gate.add_permits(1);
    let ended = follow.await.unwrap();
    assert_eq!(ended.code, 0, "{ended:?}");
    assert!(ended.out.contains("holding"), "{ended:?}");
    let ended = json(&api, &format!("logs {run}")).await;
    assert_eq!(ended.code, 0, "{ended:?}");
    let result = &ended.json()[0];
    assert_eq!(result["run_id"], json!(run));
    assert_eq!(result["records"][0]["message"], "holding");
    // A failed run's logs: still 0.
    let failed = json(&api, "run fail --wait").await.json()[0]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let ended = text(&api, &format!("logs -f {failed}")).await;
    assert_eq!(ended.code, 0, "{ended:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn ctrl_c_stops_following_not_the_run() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine(&gate).await;
    let api = engine.api();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let follow = tokio::spawn({
        let api = api.clone();
        async move {
            command(
                api,
                "run hold --follow",
                CommandOptions::default().interrupt(async {
                    let _ = stopped.await;
                }),
            )
            .await
        }
    });
    // Once the run is started, the command follows it.
    let running = || async {
        api.list_runs(
            &cx(),
            RunFilter::default().states([RunState::Running]),
            PageRequest::first(),
        )
        .await
        .unwrap()
        .items
        .len()
    };
    for _ in 0..200 {
        if running().await == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    stop.send(()).unwrap();
    let ended = follow.await.unwrap();
    assert_eq!(ended.code, 130, "{ended:?}");
    assert!(ended.err.contains("stopped following"), "{ended:?}");
    assert!(ended.err.contains("still running; cancel"), "{ended:?}");
    assert_eq!(running().await, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_connection_gives_the_code_of_its_kind() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine(&gate).await;
    let over = Arc::new(Over::new(&engine));
    *over.error.lock().unwrap() = Some(ApiError::Unavailable {
        message: "client failed".into(),
    });
    let api: Arc<dyn EngineApi> = over.clone();
    for (kind, code) in [
        (ConnectionErrorKind::Unauthenticated, 3),
        (
            ConnectionErrorKind::Incompatible {
                server: "2.0.0".into(),
                client: "1.0.0".into(),
            },
            4,
        ),
    ] {
        let (_tx, rx) = watch::channel(ConnectionState::Failed {
            error: ConnectionError::new(kind, "refused"),
        });
        let options = CommandOptions::default().connection(rx.clone());
        let ended = command(api.clone(), "run ok --follow", options).await;
        assert_eq!(ended.code, code, "{ended:?}");
        assert!(ended.err.contains("connection failed"), "{ended:?}");
        let options = CommandOptions::default()
            .connection(rx)
            .output(CommandOutput::Json);
        let ended = command(api.clone(), "run ok --wait", options).await;
        assert_eq!(ended.code, code, "{ended:?}");
        assert_eq!(ended.json()[0]["code"], "connection", "{ended:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn schedules_and_status() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine(&gate).await;
    let api = engine.api();
    let ended = json(&api, "schedules").await;
    assert_eq!(ended.code, 0, "{ended:?}");
    assert_eq!(ended.json()[0][0]["name"], "hourly");
    let ended = json(&api, "resume hourly").await;
    assert_eq!(ended.code, 0, "{ended:?}");
    assert_eq!(ended.json()[0]["state"], "active", "{ended:?}");
    let ended = json(&api, "trigger hourly").await;
    assert_eq!(ended.code, 0, "{ended:?}");
    assert!(ended.json()[0].get("fired").is_some(), "{ended:?}");
    let ended = text(&api, "schedule create ok --name daily --every 1d").await;
    assert_eq!(ended.code, 0, "{ended:?}");
    assert!(ended.out.contains("created"), "{ended:?}");
    let ended = command(
        api.clone(),
        "schedule delete daily",
        CommandOptions::default().yes(true),
    )
    .await;
    assert_eq!(ended.code, 0, "{ended:?}");
    let ended = text(&api, "status").await;
    assert_eq!(ended.code, 0, "{ended:?}");
    assert!(ended.out.contains("engine-a"), "{ended:?}");
}
