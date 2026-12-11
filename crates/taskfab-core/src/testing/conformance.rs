//! The `EngineApi` conformance suite.
//!
//! [`check`] builds, for each case, an engine with a fixed test catalogue, the test clock and
//! a [`MemoryStore`], hands its `Arc<dyn EngineApi>` to `wrap`, and runs the case against
//! what `wrap` returns: the engine itself (`wrap` is the identity), or another
//! implementation of `EngineApi` in front of it, such as a client talking to a server.
//!
//! The suite covers every method of `EngineApi`, every error the engine raises, the
//! snapshot / subscribe pairing and `prev_seq`, the join of logs between the event stream
//! and `run_logs`, idempotency, secret masking and the bounds of the API.
//!
//! Run logs reach the engine through [`EngineLayer`]: [`check`] installs it as the global
//! `tracing` subscriber when none is set. A program that sets its own global subscriber
//! must include the layer, or the log cases fail.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};
use taskfab_api::{
    API_VERSION, ApiError, ApiResult, AttemptOutcome, CallContext, Cursor, EngineApi,
    EngineInstance, EngineState, Event, EventFilter, EventKind, EventPayload, EventStream,
    ExecutionPolicy, LogLevel, MisfirePolicy, Origin, PageRequest, RetryPolicy, Run, RunFilter,
    RunId, RunState, ScheduleKind, ScheduleName, ScheduleRef, ScheduleSpec, ScheduleState,
    ScheduleUpdate, ShutdownMode, StreamItem, SubmitOptions, TaskName, Trigger, TriggerOutcome,
    limits,
};

use crate::clock::{Clock, TestClock};
use crate::{
    Engine, EngineLayer, MemoryStore, Output, RunContext, TaskError, TaskHandler, TaskSpec,
};

/// The schedule limit of the conformance engine, its code schedule included.
pub const SCHEDULE_LIMIT: usize = 4;
/// The waiting-run limit of the conformance engine.
pub const WAITING_RUN_LIMIT: u32 = 8;
/// The name of the conformance engine's code schedule (paused, never due).
pub const CODE_SCHEDULE: &str = "conformance-code";
/// A secret parameter value used by the cases; it must never come back.
const SECRET: &str = "conformance-secret-value";
/// How long a case may take, in real time.
const CASE_TIMEOUT: Duration = Duration::from_secs(30);
/// How long a case of calls refused with `Unavailable` may take: through a client, each of
/// them is retried for about 15 s before the error comes back (CLIENT §2.2).
const UNAVAILABLE_CASE_TIMEOUT: Duration = Duration::from_secs(120);
/// How long a case waits for a condition, in real time.
const WAIT_LIMIT: Duration = Duration::from_secs(10);

/// The outcome of the suite.
#[derive(Debug, Default)]
pub struct Report {
    /// The cases that passed.
    pub passed: Vec<&'static str>,
    /// The cases that failed, with why.
    pub failed: Vec<(&'static str, String)>,
}

impl Report {
    /// Whether every case passed.
    pub fn is_success(&self) -> bool {
        self.failed.is_empty()
    }
}

impl std::fmt::Display for Report {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(
            f,
            "{} conformance cases passed, {} failed",
            self.passed.len(),
            self.failed.len()
        )?;
        for (case, why) in &self.failed {
            writeln!(f, "- {case}: {why}")?;
        }
        Ok(())
    }
}

/// Runs the suite and fails (panics) with the list of failed cases if any.
pub async fn check<W, F>(wrap: W)
where
    W: Fn(Arc<dyn EngineApi>) -> F,
    F: Future<Output = Arc<dyn EngineApi>>,
{
    let report = run(wrap).await;
    assert!(report.is_success(), "{report}");
}

/// Runs the suite and returns its report.
pub async fn run<W, F>(wrap: W) -> Report
where
    W: Fn(Arc<dyn EngineApi>) -> F,
    F: Future<Output = Arc<dyn EngineApi>>,
{
    install_log_layer();
    let mut report = Report::default();
    // The time limit of a case: its own, or `CASE_TIMEOUT`.
    macro_rules! limit {
        () => {
            CASE_TIMEOUT
        };
        ($limit:expr) => {
            $limit
        };
    }
    macro_rules! cases {
        ($($start:expr => $case:ident $(within $limit:expr)?),* $(,)?) => {$(
            let limit = limit!($($limit)?);
            let outcome = match Fixture::new(&wrap, $start).await {
                Ok(fixture) => {
                    let outcome = tokio::time::timeout(limit, $case(&fixture))
                        .await
                        .unwrap_or_else(|_| Err("the case did not end in time".to_owned()));
                    fixture.close().await;
                    outcome
                }
                Err(e) => Err(e),
            };
            match outcome {
                Ok(()) => report.passed.push(stringify!($case)),
                Err(why) => report.failed.push((stringify!($case), why)),
            }
        )*};
    }
    cases! {
        true => info_and_catalogue,
        true => submit_wait_and_get,
        true => wait_times_out,
        true => run_errors,
        true => cancel_running,
        true => cancel_queued,
        true => retries_and_failures,
        true => invalid_submissions,
        true => idempotency,
        true => secrets_never_come_back,
        true => list_runs_paging_and_filters,
        true => logs_join_and_paging,
        true => snapshot_and_subscribe,
        true => progress_bounds,
        true => output_bounds,
        true => schedule_methods,
        true => schedule_errors,
        true => values_out_of_range,
        true => schedule_limit,
        true => schedules_fire,
        true => queue_full,
        true => store_outage,
        true => subscription_limit,
        true => shutdown,
        false => before_start within UNAVAILABLE_CASE_TIMEOUT,
    }
    report
}

fn install_log_layer() {
    use tracing_subscriber::layer::SubscriberExt as _;
    let subscriber = tracing_subscriber::registry().with(EngineLayer::new());
    let _ = tracing::subscriber::set_global_default(subscriber);
}

// ---------------------------------------------------------------------------------------
// The fixture

struct Fixture {
    /// The implementation under test.
    api: Arc<dyn EngineApi>,
    clock: TestClock,
    store: Arc<MemoryStore>,
    engine: Engine,
    cx: CallContext,
}

impl Fixture {
    async fn new<W, F>(wrap: &W, start: bool) -> Result<Self, String>
    where
        W: Fn(Arc<dyn EngineApi>) -> F,
        F: Future<Output = Arc<dyn EngineApi>>,
    {
        let clock = TestClock::at_default();
        let store = Arc::new(MemoryStore::new());
        let engine = catalogue(&clock)
            .clock(clock.clone())
            .shared_store(store.clone())
            .max_running(4)
            .max_waiting_runs(usize::try_from(WAITING_RUN_LIMIT).unwrap_or(usize::MAX))
            .max_schedules(SCHEDULE_LIMIT)
            .progress_period(Duration::from_millis(50))
            .build()
            .map_err(|e| format!("the conformance engine does not build: {e}"))?;
        if start {
            engine
                .start()
                .await
                .map_err(|e| format!("the conformance engine does not start: {e}"))?;
        }
        let api = wrap(engine.api()).await;
        let cx = CallContext::local("conformance").map_err(|e| e.to_string())?;
        Ok(Self {
            api,
            clock,
            store,
            engine,
            cx,
        })
    }

    /// Stops the engine, whatever the case left behind.
    async fn close(self) {
        let _ = self
            .engine
            .api()
            .shutdown(&self.cx, ShutdownMode::Now)
            .await;
        let _ = tokio::time::timeout(WAIT_LIMIT, self.engine.stopped()).await;
    }

    fn now(&self) -> Timestamp {
        self.clock.now()
    }

    fn later(&self, d: SignedDuration) -> Timestamp {
        self.now().checked_add(d).unwrap_or(Timestamp::MAX)
    }

    async fn identity(&self) -> Result<String, String> {
        Ok(ok(self.api.info(&self.cx).await, "info")?.caller.identity)
    }

    async fn submit(&self, task: &str, params: Value) -> Result<RunId, String> {
        self.submit_with(task, params, SubmitOptions::new()).await
    }

    async fn submit_with(
        &self,
        task: &str,
        params: Value,
        options: SubmitOptions,
    ) -> Result<RunId, String> {
        ok(
            self.api
                .submit(&self.cx, &name(task)?, params, options)
                .await,
            &format!("submit {task}"),
        )
    }

    async fn get(&self, run: RunId) -> Result<Run, String> {
        ok(self.api.get_run(&self.cx, run).await, "get_run")
    }

    /// Waits for the run to end, advancing the test clock by `step` while it does not.
    async fn finish(&self, run: RunId, step: Duration) -> Result<Run, String> {
        let deadline = tokio::time::Instant::now() + WAIT_LIMIT;
        loop {
            let r = self.get(run).await?;
            if r.state.is_terminal() {
                return Ok(r);
            }
            if tokio::time::Instant::now() > deadline {
                return Err(format!("run {run} still {:?}", r.state));
            }
            if !step.is_zero() && r.state == RunState::Retrying {
                self.clock.advance(step);
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    async fn until_state(&self, run: RunId, state: RunState) -> Result<(), String> {
        until(&format!("run {run} in {state:?}"), || async move {
            Ok(self.get(run).await?.state == state)
        })
        .await
    }

    async fn subscribe(&self, filter: EventFilter) -> Result<(Cursor, EventStream), String> {
        let snap = ok(self.api.snapshot(&self.cx, 0).await, "snapshot")?;
        let stream = ok(
            self.api.subscribe(&self.cx, snap.cursor, filter).await,
            "subscribe",
        )?;
        Ok((snap.cursor, stream))
    }
}

// ---------------------------------------------------------------------------------------
// The catalogue

/// Succeeds with the given summary and data, or a string of `data_bytes` bytes.
struct Succeed;
#[async_trait]
impl TaskHandler for Succeed {
    async fn run(&self, _: RunContext, p: Value) -> Result<Output, TaskError> {
        let mut out = Output::new();
        out.summary = p.get("summary").and_then(Value::as_str).map(str::to_owned);
        out.data = match p.get("data_bytes").and_then(Value::as_u64) {
            Some(n) => Some(Value::String("x".repeat(usize::try_from(n).unwrap_or(0)))),
            None => p.get("data").cloned(),
        };
        Ok(out)
    }
}

/// Fails with the given message: retryable unless `permanent`.
struct Fail;
#[async_trait]
impl TaskHandler for Fail {
    async fn run(&self, _: RunContext, p: Value) -> Result<Output, TaskError> {
        let message = p
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("failed")
            .to_owned();
        if p.get("permanent").and_then(Value::as_bool).unwrap_or(false) {
            Err(TaskError::permanent(message))
        } else {
            Err(TaskError::retryable(message))
        }
    }
}

/// Sleeps `secs` seconds of the engine clock, or until cancelled.
struct Sleep(TestClock);
#[async_trait]
impl TaskHandler for Sleep {
    async fn run(&self, ctx: RunContext, p: Value) -> Result<Output, TaskError> {
        let secs = p.get("secs").and_then(Value::as_u64).unwrap_or(3600);
        let until = crate::clock::add(self.0.now(), Duration::from_secs(secs));
        tokio::select! {
            () = self.0.sleep_until(until) => Ok(Output::summary("slept")),
            () = ctx.cancelled() => Err(TaskError::Cancelled),
        }
    }
}

/// Logs `lines` lines, `line {n}`, or the given text once.
struct Log;
#[async_trait]
impl TaskHandler for Log {
    async fn run(&self, _: RunContext, p: Value) -> Result<Output, TaskError> {
        if let Some(text) = p.get("text").and_then(Value::as_str) {
            tracing::info!("{text}");
        }
        let lines = p.get("lines").and_then(Value::as_u64).unwrap_or(0);
        for n in 1..=lines {
            tracing::info!(n, "line {n}");
        }
        Ok(Output::new())
    }
}

/// Reports the given progress, then waits for its cancellation.
struct Progressing;
#[async_trait]
impl TaskHandler for Progressing {
    async fn run(&self, ctx: RunContext, p: Value) -> Result<Output, TaskError> {
        #[allow(clippy::cast_possible_truncation, reason = "a test fraction")]
        let fraction = p.get("fraction").and_then(Value::as_f64).map(|f| f as f32);
        let message = p.get("message").and_then(Value::as_str).map(str::to_owned);
        ctx.progress(fraction, message);
        ctx.cancelled().await;
        Err(TaskError::Cancelled)
    }
}

/// Takes a secret, and echoes it everywhere a task can.
struct Secret;
#[async_trait]
impl TaskHandler for Secret {
    async fn run(&self, ctx: RunContext, p: Value) -> Result<Output, TaskError> {
        let token = p
            .get("token")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        ctx.progress(Some(0.5), Some(format!("using {token}")));
        tracing::info!(token = %token, "login with {token}");
        if p.get("fail").and_then(Value::as_bool).unwrap_or(false) {
            return Err(TaskError::permanent(format!("refused {token}")));
        }
        Ok(Output::summary(format!("used {token}")).with_data(json!({ "echo": token })))
    }
}

fn catalogue(clock: &TestClock) -> crate::EngineBuilder {
    let object = |properties: Value| json!({ "type": "object", "properties": properties });
    let code = ScheduleName::try_from(CODE_SCHEDULE).ok();
    let mut code_schedule =
        ScheduleSpec::new(task_name("succeed"), Trigger::cron("0 0 1 1 *")).enabled(false);
    if let Some(code) = code {
        code_schedule = code_schedule.name(code);
    }
    Engine::builder()
        .name("conformance")
        .task(
            TaskSpec::new("succeed", Succeed)
                .description("Succeeds with the given summary and data.")
                .params_schema_json(object(json!({
                    "summary": { "type": "string" },
                    "data": {},
                    "data_bytes": { "type": "integer", "minimum": 0 },
                }))),
        )
        .task(
            TaskSpec::new("fail", Fail)
                .params_schema_json(object(json!({
                    "message": { "type": "string" },
                    "permanent": { "type": "boolean" },
                })))
                .policy(
                    ExecutionPolicy::default()
                        .retries(RetryPolicy::fixed(2, Duration::from_secs(1)).jitter(false)),
                ),
        )
        .task(
            TaskSpec::new("sleep", Sleep(clock.clone()))
                .params_schema_json(object(
                    json!({ "secs": { "type": "integer", "minimum": 0 } }),
                ))
                .policy(ExecutionPolicy::default().cancel_grace(Duration::from_secs(5))),
        )
        .task(TaskSpec::new("log", Log).params_schema_json(object(json!({
            "lines": { "type": "integer", "minimum": 0 },
            "text": { "type": "string" },
        }))))
        .task(
            TaskSpec::new("progress", Progressing).params_schema_json(object(json!({
                "fraction": { "type": "number" },
                "message": { "type": "string" },
            }))),
        )
        .task(TaskSpec::new("secret", Secret).params_schema_json(json!({
            "type": "object",
            "properties": {
                "user": { "type": "string" },
                "token": { "type": "string", "writeOnly": true },
                "fail": { "type": "boolean" },
            },
            "required": ["user", "token"],
        })))
        .schedule(code_schedule)
}

// ---------------------------------------------------------------------------------------
// Helpers

#[allow(
    clippy::expect_used,
    reason = "the fixed task names of the suite are valid"
)]
fn task_name(s: &str) -> TaskName {
    TaskName::try_from(s).expect("the conformance task names are valid")
}

fn name(s: &str) -> Result<TaskName, String> {
    TaskName::try_from(s).map_err(|e| format!("{s}: {e}"))
}

fn schedule_name(s: &str) -> Result<ScheduleName, String> {
    ScheduleName::try_from(s).map_err(|e| format!("{s}: {e}"))
}

fn ok<T>(r: ApiResult<T>, what: &str) -> Result<T, String> {
    r.map_err(|e| format!("{what}: unexpected error {}: {e}", e.code()))
}

fn err<T: std::fmt::Debug>(r: ApiResult<T>, code: &str, what: &str) -> Result<ApiError, String> {
    match r {
        Err(e) if e.code() == code => Ok(e),
        Err(e) => Err(format!("{what}: expected {code}, got {}: {e}", e.code())),
        Ok(v) => Err(format!("{what}: expected {code}, got {v:?}")),
    }
}

macro_rules! ensure {
    ($cond:expr, $($fmt:tt)+) => {
        if !$cond {
            return Err(format!($($fmt)+));
        }
    };
}

fn ensure_eq<T: PartialEq + std::fmt::Debug>(got: T, want: T, what: &str) -> Result<(), String> {
    ensure!(got == want, "{what}: got {got:?}, expected {want:?}");
    Ok(())
}

/// Waits, in real time, until `f` is true.
async fn until<F, Fut>(what: &str, mut f: F) -> Result<(), String>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<bool, String>>,
{
    let deadline = tokio::time::Instant::now() + WAIT_LIMIT;
    loop {
        if f().await? {
            return Ok(());
        }
        if tokio::time::Instant::now() > deadline {
            return Err(format!("never reached: {what}"));
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// The next item of a stream, waiting in real time.
async fn next(stream: &mut EventStream) -> Result<Option<StreamItem>, String> {
    let item = tokio::time::timeout(
        WAIT_LIMIT,
        std::future::poll_fn(|c| stream.as_mut().poll_next(c)),
    )
    .await
    .map_err(|_| "no event came".to_owned())?;
    item.transpose().map_err(|e| format!("stream error: {e}"))
}

/// The events of a stream until `stop` is true for one (included).
async fn events_until(
    stream: &mut EventStream,
    mut stop: impl FnMut(&Event) -> bool,
) -> Result<Vec<Event>, String> {
    let mut out = Vec::new();
    loop {
        match next(stream).await? {
            Some(StreamItem::Event(e)) => {
                let done = stop(&e);
                out.push(e);
                if done {
                    return Ok(out);
                }
            }
            Some(StreamItem::Heartbeat { .. }) => {}
            Some(StreamItem::Lagged { .. }) => return Err("the subscription lagged".to_owned()),
            Some(_) => {}
            None => return Err("the stream ended".to_owned()),
        }
    }
}

fn finished_event(run: RunId) -> impl FnMut(&Event) -> bool {
    move |e| matches!(&e.payload, EventPayload::RunFinished { run: r, .. } if r.id == run)
}

/// Checks that the events chain through `prev_seq`, starting after `from`.
fn ensure_chained(events: &[Event], from: u64) -> Result<(), String> {
    let mut prev = from;
    for e in events {
        ensure!(
            e.prev_seq == prev,
            "event {} has prev_seq {}, expected {prev}",
            e.seq,
            e.prev_seq
        );
        ensure!(e.seq > prev, "event seq {} not after {prev}", e.seq);
        prev = e.seq;
    }
    Ok(())
}

fn ensure_no_secret(what: &str, value: &impl serde::Serialize) -> Result<(), String> {
    let text = serde_json::to_string(value).map_err(|e| e.to_string())?;
    ensure!(!text.contains(SECRET), "{what} holds the secret: {text}");
    Ok(())
}

fn ensure_clean_text(what: &str, text: &str, max: usize) -> Result<(), String> {
    ensure!(
        text.len() <= max,
        "{what}: {} bytes, over {max}",
        text.len()
    );
    ensure!(
        !text
            .chars()
            .any(|c| c.is_control() && c != '\n' && c != '\t'),
        "{what} holds control characters: {text:?}"
    );
    Ok(())
}

// ---------------------------------------------------------------------------------------
// Cases

async fn info_and_catalogue(f: &Fixture) -> Result<(), String> {
    let info = ok(f.api.info(&f.cx).await, "info")?;
    ensure_eq(info.state, EngineState::Running, "info.state")?;
    ensure_eq(info.api_version.as_str(), API_VERSION, "info.api_version")?;
    ensure_eq(info.name.as_str(), "conformance", "info.name")?;
    ensure_eq(
        info.limits.max_waiting_runs,
        WAITING_RUN_LIMIT,
        "max_waiting_runs",
    )?;
    ensure!(
        !info.caller.identity.is_empty(),
        "info.caller.identity is empty"
    );
    let catalogue = ok(f.api.catalogue(&f.cx).await, "catalogue")?;
    ensure_eq(
        &catalogue.version,
        &info.catalogue_version,
        "catalogue version",
    )?;
    let mut names: Vec<&str> = catalogue.tasks.iter().map(|t| t.name.as_str()).collect();
    names.sort_unstable();
    ensure_eq(
        names,
        vec!["fail", "log", "progress", "secret", "sleep", "succeed"],
        "catalogue tasks",
    )?;
    let succeed = catalogue.task("succeed").ok_or("no task succeed")?;
    ensure!(succeed.params_schema.is_some(), "succeed has no schema");
    ensure_eq(
        succeed.description.as_str(),
        "Succeeds with the given summary and data.",
        "description",
    )?;
    Ok(())
}

async fn submit_wait_and_get(f: &Fixture) -> Result<(), String> {
    let me = f.identity().await?;
    let run = f
        .submit("succeed", json!({ "summary": "done", "data": { "n": 1 } }))
        .await?;
    let done = ok(
        f.api.wait(&f.cx, run, Duration::from_secs(3600)).await,
        "wait",
    )?;
    ensure_eq(done.state, RunState::Succeeded, "state")?;
    ensure_eq(done.attempt, 1, "attempt")?;
    let output = done.output.clone().ok_or("no output")?;
    ensure_eq(output.summary.as_deref(), Some("done"), "summary")?;
    ensure_eq(output.data, Some(json!({ "n": 1 })), "data")?;
    ensure_eq(done.actor.as_str(), me.as_str(), "actor")?;
    ensure_eq(done.origin, Origin::Request, "origin")?;
    ensure!(
        done.started.is_some() && done.finished.is_some(),
        "no start or end time"
    );
    let again = f.get(run).await?;
    ensure_eq(again.state, RunState::Succeeded, "get_run state")?;
    // `wait` on a finished run returns at once.
    let at_once = ok(
        f.api.wait(&f.cx, run, Duration::ZERO).await,
        "wait finished",
    )?;
    ensure_eq(at_once.id, run, "wait finished id")?;
    Ok(())
}

async fn wait_times_out(f: &Fixture) -> Result<(), String> {
    let run = f.submit("sleep", json!({ "secs": 3600 })).await?;
    f.until_state(run, RunState::Running).await?;
    let api = f.api.clone();
    let cx = f.cx.clone();
    let waiting = tokio::spawn(async move { api.wait(&cx, run, Duration::from_secs(5)).await });
    let deadline = tokio::time::Instant::now() + WAIT_LIMIT;
    while !waiting.is_finished() {
        ensure!(
            tokio::time::Instant::now() < deadline,
            "wait never timed out"
        );
        f.clock.advance(Duration::from_secs(1));
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let r = waiting.await.map_err(|e| e.to_string())?;
    err(r, "timeout", "wait with a timeout")?;
    ok(f.api.cancel(&f.cx, run, None).await, "cancel")?;
    Ok(())
}

async fn run_errors(f: &Fixture) -> Result<(), String> {
    let unknown = RunId::generate();
    err(f.api.get_run(&f.cx, unknown).await, "not_found", "get_run")?;
    err(
        f.api.cancel(&f.cx, unknown, None).await,
        "not_found",
        "cancel",
    )?;
    err(
        f.api.wait(&f.cx, unknown, Duration::ZERO).await,
        "not_found",
        "wait",
    )?;
    err(
        f.api
            .run_logs(&f.cx, unknown, 1, PageRequest::first())
            .await,
        "not_found",
        "run_logs",
    )?;
    let run = f.submit("succeed", json!({})).await?;
    f.finish(run, Duration::ZERO).await?;
    let e = err(
        f.api.cancel(&f.cx, run, None).await,
        "already_finished",
        "cancel finished",
    )?;
    ensure!(
        matches!(
            e,
            ApiError::AlreadyFinished {
                state: RunState::Succeeded,
                ..
            }
        ),
        "AlreadyFinished does not carry the state: {e:?}"
    );
    Ok(())
}

async fn cancel_running(f: &Fixture) -> Result<(), String> {
    let me = f.identity().await?;
    let run = f.submit("sleep", json!({ "secs": 3600 })).await?;
    f.until_state(run, RunState::Running).await?;
    let reason = format!("stop\u{7}\u{202e} {}", "é".repeat(300));
    ok(f.api.cancel(&f.cx, run, Some(reason)).await, "cancel")?;
    let done = f.finish(run, Duration::ZERO).await?;
    ensure_eq(done.state, RunState::Cancelled, "state")?;
    let c = done.cancellation.clone().ok_or("no cancellation record")?;
    ensure_eq(c.actor.as_str(), me.as_str(), "cancellation actor")?;
    let reason = c.reason.ok_or("no cancellation reason")?;
    ensure!(reason.starts_with("stop"), "reason changed: {reason:?}");
    ensure!(
        !reason.contains('\u{202e}'),
        "bidirectional character kept: {reason:?}"
    );
    ensure_clean_text("cancellation reason", &reason, limits::SHORT_TEXT_BYTES)?;
    ensure_eq(
        done.attempts.last().and_then(|a| a.outcome),
        Some(AttemptOutcome::Cancelled),
        "attempt outcome",
    )?;
    Ok(())
}

async fn cancel_queued(f: &Fixture) -> Result<(), String> {
    let me = f.identity().await?;
    let later = f.later(SignedDuration::from_hours(1));
    let run = f
        .submit_with("succeed", json!({}), SubmitOptions::new().not_before(later))
        .await?;
    let r = f.get(run).await?;
    ensure_eq(r.state, RunState::Queued, "state before")?;
    ok(
        f.api.cancel(&f.cx, run, Some("not needed".into())).await,
        "cancel",
    )?;
    let done = f.finish(run, Duration::ZERO).await?;
    ensure_eq(done.state, RunState::Cancelled, "state")?;
    ensure!(done.attempts.is_empty(), "a queued run got an attempt");
    let c = done.cancellation.ok_or("no cancellation record")?;
    ensure_eq(c.actor.as_str(), me.as_str(), "actor")?;
    ensure_eq(c.reason.as_deref(), Some("not needed"), "reason")?;
    Ok(())
}

async fn retries_and_failures(f: &Fixture) -> Result<(), String> {
    let run = f.submit("fail", json!({ "message": "try again" })).await?;
    let done = f.finish(run, Duration::from_secs(1)).await?;
    ensure_eq(done.state, RunState::Failed, "state")?;
    ensure_eq(done.attempts.len(), 2, "attempts")?;
    ensure_eq(done.consumed_attempts, 2, "consumed attempts")?;
    for a in &done.attempts {
        ensure_eq(
            a.outcome,
            Some(AttemptOutcome::Retryable),
            "attempt outcome",
        )?;
        ensure_eq(a.error.as_deref(), Some("try again"), "attempt error")?;
    }
    let permanent = f
        .submit("fail", json!({ "message": "no", "permanent": true }))
        .await?;
    let done = f.finish(permanent, Duration::from_secs(1)).await?;
    ensure_eq(done.state, RunState::Failed, "permanent state")?;
    ensure_eq(done.attempts.len(), 1, "permanent attempts")?;
    ensure_eq(
        done.attempts[0].outcome,
        Some(AttemptOutcome::Permanent),
        "permanent outcome",
    )?;
    // A long error is cut.
    let long = f
        .submit(
            "fail",
            json!({ "message": "e".repeat(10_000), "permanent": true }),
        )
        .await?;
    let done = f.finish(long, Duration::from_secs(1)).await?;
    let error = done.attempts[0].error.clone().unwrap_or_default();
    ensure!(
        error.len() <= limits::ATTEMPT_ERROR_BYTES,
        "attempt error of {} bytes",
        error.len()
    );
    let summary_error = done.summary().error.unwrap_or_default();
    ensure!(
        summary_error.len() <= limits::SHORT_TEXT_BYTES,
        "summary error of {} bytes",
        summary_error.len()
    );
    Ok(())
}

async fn invalid_submissions(f: &Fixture) -> Result<(), String> {
    let submit = |task: &str, params: Value, options: SubmitOptions| {
        let task = name(task);
        async move { Ok::<_, String>(f.api.submit(&f.cx, &task?, params, options).await) }
    };
    let code = |r: ApiResult<RunId>, want: &str, what: &str| err(r, want, what);
    code(
        submit("nope", json!({}), SubmitOptions::new()).await?,
        "unknown_task",
        "unknown task",
    )?;
    let e = code(
        submit(
            "succeed",
            json!({ "summary": 5, "data_bytes": -1 }),
            SubmitOptions::new(),
        )
        .await?,
        "invalid_params",
        "bad types",
    )?;
    let ApiError::InvalidParams { violations } = e else {
        return Err("not InvalidParams".to_owned());
    };
    ensure!(
        violations.len() >= 2,
        "every violation is listed: {violations:?}"
    );
    ensure!(
        violations.iter().any(|v| v.path == "/summary"),
        "no violation at /summary: {violations:?}"
    );
    let big = "x".repeat(65 * 1024);
    code(
        submit("succeed", json!({ "summary": big }), SubmitOptions::new()).await?,
        "invalid_params",
        "parameters over 64 KiB",
    )?;
    let far = f.later(SignedDuration::from_hours(24 * 367));
    code(
        submit("succeed", json!({}), SubmitOptions::new().not_before(far)).await?,
        "invalid_params",
        "not_before over 366 days",
    )?;
    code(
        submit(
            "succeed",
            json!({}),
            SubmitOptions::new().idempotency_key("k".repeat(limits::IDEMPOTENCY_KEY_BYTES + 1)),
        )
        .await?,
        "invalid_params",
        "idempotency key over 128 bytes",
    )?;
    // A violation never shows a secret value.
    let e = code(
        submit(
            "secret",
            json!({ "user": 5, "token": SECRET }),
            SubmitOptions::new(),
        )
        .await?,
        "invalid_params",
        "secret with a bad user",
    )?;
    ensure_no_secret("the error", &e.to_string())?;
    ensure_no_secret("the violations", &format!("{e:?}"))?;
    code(
        submit(
            "secret",
            json!({ "user": "u", "token": "***" }),
            SubmitOptions::new(),
        )
        .await?,
        "invalid_params",
        "the mask as a secret value",
    )?;
    Ok(())
}

async fn idempotency(f: &Fixture) -> Result<(), String> {
    let key = || SubmitOptions::new().idempotency_key("conformance-key");
    let a = f
        .submit_with("succeed", json!({ "summary": "a" }), key())
        .await?;
    let again = f
        .api
        .submit(&f.cx, &name("succeed")?, json!({ "summary": "a" }), key())
        .await;
    ensure_eq(
        again,
        Err(ApiError::Duplicate { run: a }),
        "the same submission",
    )?;
    let other = f
        .api
        .submit(&f.cx, &name("succeed")?, json!({ "summary": "b" }), key())
        .await;
    ensure_eq(
        other,
        Err(ApiError::IdempotencyConflict { run: a }),
        "other parameters",
    )?;
    let task = f.api.submit(&f.cx, &name("log")?, json!({}), key()).await;
    ensure_eq(
        task,
        Err(ApiError::IdempotencyConflict { run: a }),
        "another task",
    )?;
    Ok(())
}

async fn secrets_never_come_back(f: &Fixture) -> Result<(), String> {
    let filter = EventFilter::new()
        .kinds(EventKind::ALL)
        .min_log_level(LogLevel::Trace);
    let (_, mut stream) = f.subscribe(filter).await?;
    let run = f
        .submit("secret", json!({ "user": "alice", "token": SECRET }))
        .await?;
    let failed = f
        .submit(
            "secret",
            json!({ "user": "bob", "token": SECRET, "fail": true }),
        )
        .await?;
    let done = f.finish(run, Duration::ZERO).await?;
    ensure_eq(done.state, RunState::Succeeded, "state")?;
    ensure_eq(&done.params["token"], &json!("***"), "masked parameter")?;
    ensure_eq(&done.params["user"], &json!("alice"), "other parameter")?;
    ensure_no_secret("the run", &done)?;
    let done_failed = f.finish(failed, Duration::ZERO).await?;
    ensure_no_secret("the failed run", &done_failed)?;
    let mut events = events_until(&mut stream, finished_event(run)).await?;
    if !events
        .iter()
        .any(|e| matches!(&e.payload, EventPayload::RunFinished { run: r, .. } if r.id == failed))
    {
        events.extend(events_until(&mut stream, finished_event(failed)).await?);
    }
    ensure_no_secret("the events", &events)?;
    let logs = ok(
        f.api.run_logs(&f.cx, run, 1, PageRequest::first()).await,
        "run_logs",
    )?;
    ensure!(
        !logs.items.is_empty(),
        "no log line (is EngineLayer installed?)"
    );
    ensure_no_secret("the logs", &logs)?;
    let page = ok(
        f.api
            .list_runs(&f.cx, RunFilter::new(), PageRequest::first())
            .await,
        "list_runs",
    )?;
    ensure_no_secret("list_runs", &page)?;
    let snap = ok(f.api.snapshot(&f.cx, 10).await, "snapshot")?;
    ensure_no_secret("the snapshot", &snap)?;
    // A schedule's parameters are masked too.
    let spec = ScheduleSpec::new(name("secret")?, Trigger::cron("0 0 1 1 *"))
        .params(json!({ "user": "carol", "token": SECRET }))
        .enabled(false);
    let s = ok(f.api.create_schedule(&f.cx, spec).await, "create_schedule")?;
    ensure_no_secret("the schedule", &s)?;
    let got = ok(
        f.api
            .get_schedule(&f.cx, &ScheduleRef::Id(s.summary.id))
            .await,
        "get_schedule",
    )?;
    ensure_no_secret("get_schedule", &got)?;
    ensure_eq(
        &got.params["token"],
        &json!("***"),
        "masked schedule parameter",
    )?;
    Ok(())
}

async fn list_runs_paging_and_filters(f: &Fixture) -> Result<(), String> {
    let mut ids = Vec::new();
    for i in 0..5 {
        let run = f
            .submit("succeed", json!({ "summary": format!("{i}") }))
            .await?;
        f.finish(run, Duration::ZERO).await?;
        ids.push(run);
        f.clock.advance(Duration::from_secs(1));
    }
    let failed = f.submit("fail", json!({ "permanent": true })).await?;
    f.finish(failed, Duration::ZERO).await?;

    let filter = || RunFilter::new().tasks([task_name("succeed")]);
    let mut seen = Vec::new();
    let mut page = PageRequest::first().size(2);
    let mut pages = 0;
    loop {
        let p = ok(
            f.api.list_runs(&f.cx, filter(), page.clone()).await,
            "list_runs",
        )?;
        pages += 1;
        ensure!(
            p.items.len() <= 2,
            "a page of {} over its size",
            p.items.len()
        );
        seen.extend(p.items.iter().map(|r| r.id));
        match p.next_page_token {
            Some(token) => page = PageRequest::first().size(2).after(token),
            None => break,
        }
        ensure!(pages < 10, "paging does not end");
    }
    let newest_first: Vec<RunId> = ids.iter().rev().copied().collect();
    ensure_eq(seen, newest_first, "the pages, newest first")?;

    // A token is valid only with the filter it was issued for.
    let first = ok(
        f.api
            .list_runs(&f.cx, filter(), PageRequest::first().size(2))
            .await,
        "list_runs",
    )?;
    let token = first.next_page_token.ok_or("no next page")?;
    err(
        f.api
            .list_runs(
                &f.cx,
                RunFilter::new(),
                PageRequest::first().size(2).after(token),
            )
            .await,
        "invalid_params",
        "a token with another filter",
    )?;

    let states = ok(
        f.api
            .list_runs(
                &f.cx,
                RunFilter::new().states([RunState::Failed]),
                PageRequest::first(),
            )
            .await,
        "list_runs by state",
    )?;
    ensure_eq(
        states.items.iter().map(|r| r.id).collect::<Vec<_>>(),
        vec![failed],
        "runs by state",
    )?;
    let suffix = ok(
        f.api
            .list_runs(
                &f.cx,
                RunFilter::new().id_suffix(ids[2].short()),
                PageRequest::first(),
            )
            .await,
        "list_runs by suffix",
    )?;
    ensure_eq(
        suffix.items.iter().map(|r| r.id).collect::<Vec<_>>(),
        vec![ids[2]],
        "runs by suffix",
    )?;
    err(
        f.api
            .list_runs(
                &f.cx,
                RunFilter::new().id_suffix("abc"),
                PageRequest::first(),
            )
            .await,
        "invalid_params",
        "a suffix too short",
    )?;
    err(
        f.api
            .list_runs(
                &f.cx,
                RunFilter::new().id_suffix("zzzzzzzz"),
                PageRequest::first(),
            )
            .await,
        "invalid_params",
        "a suffix not hexadecimal",
    )?;
    Ok(())
}

async fn logs_join_and_paging(f: &Fixture) -> Result<(), String> {
    let filter = EventFilter::new().kinds([EventKind::RunLog, EventKind::RunFinished]);
    let (_, mut stream) = f.subscribe(filter).await?;
    let run = f.submit("log", json!({ "lines": 30 })).await?;
    let done = f.finish(run, Duration::ZERO).await?;
    ensure_eq(done.state, RunState::Succeeded, "state")?;
    let events = events_until(&mut stream, finished_event(run)).await?;
    let streamed: Vec<(u64, String)> = events
        .iter()
        .filter_map(|e| match &e.payload {
            EventPayload::RunLog { run_id, record } if *run_id == run => {
                Some((record.line, record.message.clone()))
            }
            _ => None,
        })
        .collect();

    let mut read = Vec::new();
    let mut page = PageRequest::first().size(7);
    let mut pages = 0;
    loop {
        let p = ok(
            f.api.run_logs(&f.cx, run, 1, page.clone()).await,
            "run_logs",
        )?;
        pages += 1;
        ensure!(
            p.items.len() <= 7,
            "a page of {} lines over its size",
            p.items.len()
        );
        read.extend(p.items.iter().map(|r| (r.line, r.message.clone())));
        match p.next_page_token {
            Some(token) => page = PageRequest::first().size(7).after(token),
            None => break,
        }
        ensure!(pages < 20, "paging does not end");
    }
    ensure_eq(read.len(), 30, "lines read (is EngineLayer installed?)")?;
    for (i, (line, message)) in read.iter().enumerate() {
        ensure_eq(*line, i as u64 + 1, "line number")?;
        ensure_eq(
            message.as_str(),
            format!("line {}", i + 1).as_str(),
            "line text",
        )?;
    }
    // The stream and `run_logs` agree on every line the stream delivered.
    for line in &streamed {
        ensure!(
            read.contains(line),
            "streamed line {line:?} not in run_logs"
        );
    }
    // A token is valid only with the run and attempt it was issued for.
    let first = ok(
        f.api
            .run_logs(&f.cx, run, 1, PageRequest::first().size(7))
            .await,
        "run_logs",
    )?;
    let token = first.next_page_token.ok_or("no next page")?;
    err(
        f.api
            .run_logs(&f.cx, run, 2, PageRequest::first().size(7).after(token))
            .await,
        "invalid_params",
        "a token with another attempt",
    )?;

    // A long line is cut, cleaned, and line breaks split records.
    let text = format!("{}\nsecond\u{1b}[31m", "é".repeat(limits::LOG_LINE_BYTES));
    let run = f.submit("log", json!({ "text": text })).await?;
    f.finish(run, Duration::ZERO).await?;
    let logs = ok(
        f.api.run_logs(&f.cx, run, 1, PageRequest::first()).await,
        "run_logs",
    )?;
    ensure_eq(logs.items.len(), 2, "records of a line with a break")?;
    ensure_clean_text(
        "a long line",
        &logs.items[0].message,
        limits::LOG_LINE_BYTES,
    )?;
    ensure_clean_text(
        "an escape sequence",
        &logs.items[1].message,
        limits::LOG_LINE_BYTES,
    )?;
    Ok(())
}

async fn snapshot_and_subscribe(f: &Fixture) -> Result<(), String> {
    let busy = f.submit("sleep", json!({ "secs": 3600 })).await?;
    f.until_state(busy, RunState::Running).await?;
    let snap = ok(f.api.snapshot(&f.cx, 10).await, "snapshot")?;
    ensure_eq(
        snap.active_runs.iter().map(|r| r.id).collect::<Vec<_>>(),
        vec![busy],
        "active runs",
    )?;
    ensure!(
        snap.schedules
            .iter()
            .any(|s| s.name.as_ref().map(ScheduleName::as_str) == Some(CODE_SCHEDULE)),
        "the code schedule is not in the snapshot"
    );
    ensure_eq(snap.info.state, EngineState::Running, "snapshot info")?;
    let mut stream = ok(
        f.api
            .subscribe(&f.cx, snap.cursor, EventFilter::new())
            .await,
        "subscribe",
    )?;
    let run = f.submit("succeed", json!({})).await?;
    let events = events_until(&mut stream, finished_event(run)).await?;
    ensure_chained(&events, snap.cursor.seq)?;
    let kinds: Vec<EventKind> = events.iter().map(Event::kind).collect();
    ensure_eq(
        kinds,
        vec![
            EventKind::RunQueued,
            EventKind::RunStarted,
            EventKind::RunFinished,
        ],
        "event kinds",
    )?;
    for e in &events {
        ensure_eq(e.instance, snap.cursor.instance, "event instance")?;
        ensure_eq(e.v, 1, "event version")?;
    }
    if let Some(EventPayload::RunFinished { state, run: r, .. }) = events.last().map(|e| &e.payload)
    {
        ensure_eq(*state, RunState::Succeeded, "finished state")?;
        ensure_eq(r.state, RunState::Succeeded, "finished summary")?;
    }
    // A cursor of another instance, or ahead of the engine, needs a resync.
    let other = Cursor::new(EngineInstance::generate(), 0);
    err(
        f.api
            .subscribe(&f.cx, other, EventFilter::new())
            .await
            .map(|_| ()),
        "resync_required",
        "a cursor of another instance",
    )?;
    let ahead = Cursor::new(snap.cursor.instance, snap.cursor.seq + 1_000_000);
    err(
        f.api
            .subscribe(&f.cx, ahead, EventFilter::new())
            .await
            .map(|_| ()),
        "resync_required",
        "a cursor ahead",
    )?;
    // A filter by run selects that run only.
    let (cursor, mut by_run) = f.subscribe(EventFilter::new().runs([busy])).await?;
    let other_run = f.submit("succeed", json!({})).await?;
    f.finish(other_run, Duration::ZERO).await?;
    ok(f.api.cancel(&f.cx, busy, None).await, "cancel")?;
    let events = events_until(&mut by_run, finished_event(busy)).await?;
    ensure!(
        events.iter().all(|e| e.payload.run_id() == Some(busy)),
        "a run filter let another run through"
    );
    ensure!(
        events.first().is_some_and(|e| e.prev_seq >= cursor.seq),
        "prev_seq before the cursor"
    );
    // The number of finished runs in a snapshot is capped.
    let capped = ok(f.api.snapshot(&f.cx, u32::MAX).await, "snapshot")?;
    ensure!(
        capped.finished_runs.len() as u64
            <= u64::from(capped.info.limits.max_finished_runs_in_snapshot),
        "the snapshot holds more finished runs than its cap"
    );
    Ok(())
}

async fn progress_bounds(f: &Fixture) -> Result<(), String> {
    let (_, mut stream) = f
        .subscribe(EventFilter::new().kinds([EventKind::RunProgress]))
        .await?;
    let message = format!("{}\u{7}", "p".repeat(1000));
    let run = f
        .submit("progress", json!({ "fraction": 7.5, "message": message }))
        .await?;
    let events = events_until(&mut stream, |e| e.kind() == EventKind::RunProgress).await?;
    let Some(EventPayload::RunProgress { run_id, progress }) = events.last().map(|e| &e.payload)
    else {
        return Err("no progress event".to_owned());
    };
    ensure_eq(*run_id, run, "progress run")?;
    ensure_eq(progress.fraction, Some(1.0), "a fraction over 1 is clamped")?;
    ensure_clean_text(
        "progress message",
        progress.message.as_deref().unwrap_or_default(),
        limits::SHORT_TEXT_BYTES,
    )?;
    ok(f.api.cancel(&f.cx, run, None).await, "cancel")?;
    f.finish(run, Duration::ZERO).await?;
    Ok(())
}

async fn output_bounds(f: &Fixture) -> Result<(), String> {
    let run = f
        .submit(
            "succeed",
            json!({ "summary": format!("{}\u{1b}", "s".repeat(1000)) }),
        )
        .await?;
    let done = f.finish(run, Duration::ZERO).await?;
    let summary = done.output.and_then(|o| o.summary).unwrap_or_default();
    ensure_clean_text("output summary", &summary, limits::SHORT_TEXT_BYTES)?;
    let big = f
        .submit("succeed", json!({ "data_bytes": 300 * 1024 }))
        .await?;
    let done = f.finish(big, Duration::ZERO).await?;
    ensure_eq(
        done.state,
        RunState::Failed,
        "a run with too large an output",
    )?;
    ensure_eq(
        done.attempts.last().and_then(|a| a.outcome),
        Some(AttemptOutcome::OutputTooLarge),
        "attempt outcome",
    )?;
    Ok(())
}

async fn schedule_methods(f: &Fixture) -> Result<(), String> {
    let me = f.identity().await?;
    let n = schedule_name("conformance-daily")?;
    let spec = ScheduleSpec::new(
        name("succeed")?,
        Trigger::cron_in("0 30 4 * * *", "Europe/Paris"),
    )
    .name(n.clone())
    .params(json!({ "summary": "daily" }));
    let created = ok(f.api.create_schedule(&f.cx, spec).await, "create_schedule")?;
    let s = &created.summary;
    ensure_eq(s.kind, ScheduleKind::Runtime, "kind")?;
    ensure_eq(s.state, ScheduleState::Active, "state")?;
    ensure_eq(s.next_fires.len(), limits::NEXT_FIRES, "next fires")?;
    ensure_eq(s.created_by.as_str(), me.as_str(), "created_by")?;
    let by_id = ScheduleRef::Id(s.id);
    let by_name = ScheduleRef::Name(n.clone());
    let got = ok(
        f.api.get_schedule(&f.cx, &by_name).await,
        "get_schedule by name",
    )?;
    ensure_eq(got.summary.id, s.id, "get by name")?;
    ensure_eq(&got.params, &json!({ "summary": "daily" }), "params")?;
    let list = ok(f.api.list_schedules(&f.cx).await, "list_schedules")?;
    ensure_eq(
        list.len(),
        2,
        "schedules listed, the code schedule included",
    )?;

    let updated = ok(
        f.api
            .update_schedule(
                &f.cx,
                &by_id,
                ScheduleUpdate::new().trigger(Trigger::every(Duration::from_secs(3600))),
            )
            .await,
        "update_schedule",
    )?;
    ensure_eq(
        updated.summary.trigger,
        Trigger::every(Duration::from_secs(3600)),
        "updated trigger",
    )?;
    let paused = ok(f.api.pause_schedule(&f.cx, &by_id).await, "pause_schedule")?;
    ensure_eq(paused.summary.state, ScheduleState::Paused, "paused state")?;
    ensure!(
        paused.summary.next_fires.is_empty(),
        "a paused schedule has next fires"
    );
    let resumed = ok(
        f.api.resume_schedule(&f.cx, &by_id).await,
        "resume_schedule",
    )?;
    ensure_eq(
        resumed.summary.state,
        ScheduleState::Active,
        "resumed state",
    )?;

    let fired = ok(
        f.api.trigger_schedule(&f.cx, &by_name).await,
        "trigger_schedule",
    )?;
    let TriggerOutcome::Fired { run } = fired else {
        return Err(format!("not fired: {fired:?}"));
    };
    let done = f.finish(run, Duration::ZERO).await?;
    ensure_eq(done.origin, Origin::Schedule(s.id), "origin")?;
    ensure_eq(
        done.actor.as_str(),
        me.as_str(),
        "the actor of a manual fire",
    )?;

    ok(
        f.api.delete_schedule(&f.cx, &by_id).await,
        "delete_schedule",
    )?;
    err(
        f.api.get_schedule(&f.cx, &by_id).await,
        "not_found",
        "a deleted schedule",
    )?;
    err(
        f.api.delete_schedule(&f.cx, &by_id).await,
        "not_found",
        "delete twice",
    )?;
    err(
        f.api.pause_schedule(&f.cx, &by_name).await,
        "not_found",
        "pause",
    )?;
    err(
        f.api.resume_schedule(&f.cx, &by_name).await,
        "not_found",
        "resume",
    )?;
    err(
        f.api.trigger_schedule(&f.cx, &by_name).await,
        "not_found",
        "trigger",
    )?;
    err(
        f.api
            .update_schedule(&f.cx, &by_name, ScheduleUpdate::new().enabled(false))
            .await,
        "not_found",
        "update",
    )?;
    Ok(())
}

/// Instants before year 1 and durations over the longest a protobuf message holds are
/// refused where they enter the API, so that every value converts exactly (TRN-021).
async fn values_out_of_range(f: &Fixture) -> Result<(), String> {
    let succeed = name("succeed")?;
    let ancient = Timestamp::MIN;
    err(
        f.api
            .submit(
                &f.cx,
                &succeed,
                json!({}),
                SubmitOptions::new().not_before(ancient),
            )
            .await,
        "invalid_params",
        "not_before before year 1",
    )?;
    err(
        f.api
            .list_runs(
                &f.cx,
                RunFilter::new().created(taskfab_api::TimeRange::new(Some(ancient), None)),
                PageRequest::default(),
            )
            .await,
        "invalid_params",
        "a time range before year 1",
    )?;
    let create = |spec: ScheduleSpec| f.api.create_schedule(&f.cx, spec);
    let too_long = limits::LONGEST_DURATION + Duration::from_secs(1);
    err(
        create(ScheduleSpec::new(succeed.clone(), Trigger::every(too_long))).await,
        "invalid_schedule",
        "a period over the longest duration",
    )?;
    let mut early = Trigger::every(Duration::from_secs(60));
    if let Trigger::Interval { start, .. } = &mut early {
        *start = Some(ancient);
    }
    err(
        create(ScheduleSpec::new(succeed.clone(), early)).await,
        "invalid_schedule",
        "an interval starting before year 1",
    )?;
    let mut jittery = ScheduleSpec::new(succeed, Trigger::every(Duration::from_secs(60)));
    jittery.jitter = Some(too_long);
    err(
        create(jittery).await,
        "invalid_schedule",
        "a jitter over the longest duration",
    )?;
    Ok(())
}

async fn schedule_errors(f: &Fixture) -> Result<(), String> {
    let succeed = name("succeed")?;
    let create = |spec: ScheduleSpec| f.api.create_schedule(&f.cx, spec);
    let n = schedule_name("conformance-taken")?;
    ok(
        create(
            ScheduleSpec::new(succeed.clone(), Trigger::every(Duration::from_secs(3600)))
                .name(n.clone()),
        )
        .await,
        "create_schedule",
    )?;
    err(
        create(ScheduleSpec::new(succeed.clone(), Trigger::every(Duration::from_secs(60))).name(n))
            .await,
        "already_exists",
        "a name taken",
    )?;
    err(
        create(ScheduleSpec::new(
            name("nope")?,
            Trigger::every(Duration::from_secs(60)),
        ))
        .await,
        "unknown_task",
        "an unknown task",
    )?;
    err(
        create(
            ScheduleSpec::new(succeed.clone(), Trigger::every(Duration::from_secs(60)))
                .params(json!({ "summary": 1 })),
        )
        .await,
        "invalid_params",
        "bad parameters",
    )?;
    let invalid = [
        ("a bad cron", Trigger::cron("61 * * * *")),
        (
            "a cron too long",
            Trigger::cron(format!(
                "0 0 * * * {}",
                " ".repeat(limits::CRON_EXPRESSION_BYTES)
            )),
        ),
        (
            "an unknown time zone",
            Trigger::cron_in("0 0 * * *", "Mars/Olympus"),
        ),
        (
            "a time zone too long",
            Trigger::cron_in("0 0 * * *", "Z".repeat(limits::TIME_ZONE_BYTES + 1)),
        ),
        (
            "an interval under 1 s",
            Trigger::every(Duration::from_millis(500)),
        ),
        (
            "a Once in the past",
            Trigger::once_at(f.later(SignedDuration::from_mins(-5))),
        ),
    ];
    for (what, trigger) in invalid {
        err(
            create(ScheduleSpec::new(succeed.clone(), trigger)).await,
            "invalid_schedule",
            what,
        )?;
    }
    err(
        create(
            ScheduleSpec::new(succeed.clone(), Trigger::every(Duration::from_secs(60))).misfire(
                MisfirePolicy::FireAll {
                    max: limits::MAX_FIRE_ALL + 1,
                },
            ),
        )
        .await,
        "invalid_schedule",
        "FireAll over its maximum",
    )?;
    // A code schedule is read-only, but can be paused and resumed.
    let code = ScheduleRef::Name(schedule_name(CODE_SCHEDULE)?);
    let got = ok(
        f.api.get_schedule(&f.cx, &code).await,
        "get the code schedule",
    )?;
    ensure_eq(got.summary.kind, ScheduleKind::Code, "code schedule kind")?;
    err(
        f.api
            .update_schedule(&f.cx, &code, ScheduleUpdate::new().enabled(true))
            .await,
        "read_only",
        "update a code schedule",
    )?;
    err(
        f.api.delete_schedule(&f.cx, &code).await,
        "read_only",
        "delete a code schedule",
    )?;
    ok(
        f.api.resume_schedule(&f.cx, &code).await,
        "resume a code schedule",
    )?;
    ok(
        f.api.pause_schedule(&f.cx, &code).await,
        "pause a code schedule",
    )?;
    Ok(())
}

async fn schedule_limit(f: &Fixture) -> Result<(), String> {
    let spec = || {
        ScheduleSpec::new(
            task_name("succeed"),
            Trigger::every(Duration::from_secs(3600)),
        )
        .enabled(false)
    };
    // The code schedule counts.
    let mut created = Vec::new();
    for _ in 1..SCHEDULE_LIMIT {
        created.push(
            ok(
                f.api.create_schedule(&f.cx, spec()).await,
                "create_schedule",
            )?
            .summary
            .id,
        );
    }
    let e = err(
        f.api.create_schedule(&f.cx, spec()).await,
        "limit_reached",
        "one schedule too many",
    )?;
    ensure!(
        matches!(e, ApiError::LimitReached { .. }),
        "not LimitReached: {e:?}"
    );
    // An update is never refused by the limit.
    let first = ScheduleRef::Id(created[0]);
    ok(
        f.api
            .update_schedule(
                &f.cx,
                &first,
                ScheduleUpdate::new().trigger(Trigger::every(Duration::from_secs(7200))),
            )
            .await,
        "an update at the limit",
    )?;
    ok(f.api.delete_schedule(&f.cx, &first).await, "delete")?;
    ok(
        f.api.create_schedule(&f.cx, spec()).await,
        "create after a delete",
    )?;
    Ok(())
}

async fn schedules_fire(f: &Fixture) -> Result<(), String> {
    let s = ok(
        f.api
            .create_schedule(
                &f.cx,
                ScheduleSpec::new(name("succeed")?, Trigger::every(Duration::from_secs(60))),
            )
            .await,
        "create_schedule",
    )?;
    let id = s.summary.id;
    let runs = || async move {
        let page = ok(
            f.api
                .list_runs(
                    &f.cx,
                    RunFilter::new().origin(Origin::Schedule(id)),
                    PageRequest::first(),
                )
                .await,
            "list_runs",
        )?;
        Ok::<_, String>(page.items)
    };
    until("the first fire", || async { Ok(runs().await?.len() == 1) }).await?;
    f.clock.advance(Duration::from_secs(60));
    until("the second fire", || async { Ok(runs().await?.len() == 2) }).await?;
    for r in runs().await? {
        ensure_eq(r.actor.as_str(), "scheduler", "the actor of a fire")?;
    }
    let got = ok(
        f.api.get_schedule(&f.cx, &ScheduleRef::Id(id)).await,
        "get_schedule",
    )?;
    ensure!(got.summary.last_fire.is_some(), "no last fire");
    Ok(())
}

async fn queue_full(f: &Fixture) -> Result<(), String> {
    let later = f.later(SignedDuration::from_hours(1));
    for _ in 0..WAITING_RUN_LIMIT {
        f.submit_with("succeed", json!({}), SubmitOptions::new().not_before(later))
            .await?;
    }
    err(
        f.api
            .submit(&f.cx, &name("succeed")?, json!({}), SubmitOptions::new())
            .await,
        "queue_full",
        "submit with a full queue",
    )?;
    let code = ScheduleRef::Name(schedule_name(CODE_SCHEDULE)?);
    err(
        f.api.trigger_schedule(&f.cx, &code).await,
        "queue_full",
        "trigger_schedule with a full queue",
    )?;
    Ok(())
}

async fn store_outage(f: &Fixture) -> Result<(), String> {
    f.store.set_failing(true);
    let r = f
        .api
        .submit(&f.cx, &name("succeed")?, json!({}), SubmitOptions::new())
        .await;
    f.store.set_failing(false);
    err(r, "unavailable", "submit while the store fails")?;
    until("the store is back", || async {
        Ok(f.api
            .submit(&f.cx, &name("succeed")?, json!({}), SubmitOptions::new())
            .await
            .is_ok())
    })
    .await?;
    let info = ok(f.api.info(&f.cx).await, "info")?;
    ensure_eq(info.state, EngineState::Running, "state after the outage")?;
    Ok(())
}

async fn subscription_limit(f: &Fixture) -> Result<(), String> {
    let snap = ok(f.api.snapshot(&f.cx, 0).await, "snapshot")?;
    let mut streams = Vec::new();
    for _ in 0..=limits::defaults::SUBSCRIBERS {
        match f
            .api
            .subscribe(&f.cx, snap.cursor, EventFilter::new())
            .await
        {
            Ok(s) => streams.push(s),
            Err(e) => {
                ensure_eq(
                    e.code(),
                    "unavailable",
                    "the error beyond the subscription limit",
                )?;
                return Ok(());
            }
        }
    }
    Err("no subscription limit".to_owned())
}

async fn shutdown(f: &Fixture) -> Result<(), String> {
    let run = f.submit("sleep", json!({ "secs": 3600 })).await?;
    f.until_state(run, RunState::Running).await?;
    let (_, mut stream) = f
        .subscribe(EventFilter::new().kinds([EventKind::RunQueued]))
        .await?;
    let api = f.api.clone();
    let cx = f.cx.clone();
    let waiting =
        tokio::spawn(async move { api.wait(&cx, run, Duration::from_secs(86_400)).await });

    ok(
        f.api
            .shutdown(
                &f.cx,
                ShutdownMode::Drain {
                    grace: Duration::from_secs(10),
                },
            )
            .await,
        "shutdown",
    )?;
    let info = ok(f.api.info(&f.cx).await, "info while draining")?;
    ensure_eq(info.state, EngineState::Draining, "state while draining")?;
    err(
        f.api
            .submit(&f.cx, &name("succeed")?, json!({}), SubmitOptions::new())
            .await,
        "shutting_down",
        "submit while draining",
    )?;
    err(
        f.api
            .create_schedule(
                &f.cx,
                ScheduleSpec::new(name("succeed")?, Trigger::every(Duration::from_secs(60))),
            )
            .await,
        "shutting_down",
        "create_schedule while draining",
    )?;
    ok(f.api.get_run(&f.cx, run).await, "get_run while draining")?;

    // Past the grace, the running attempt is stopped and the engine stops.
    let deadline = tokio::time::Instant::now() + WAIT_LIMIT;
    while !waiting.is_finished() {
        ensure!(
            tokio::time::Instant::now() < deadline,
            "the engine never stopped"
        );
        f.clock.advance(Duration::from_secs(1));
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    err(
        waiting.await.map_err(|e| e.to_string())?,
        "shutting_down",
        "a wait pending at the stop",
    )?;
    tokio::time::timeout(WAIT_LIMIT, f.engine.stopped())
        .await
        .map_err(|_| "the engine never stopped".to_owned())?;

    let mut last = None;
    while let Some(item) = next(&mut stream).await? {
        if let StreamItem::Event(e) = item {
            last = Some(e.payload);
        }
    }
    ensure!(
        matches!(
            last,
            Some(EventPayload::EngineState {
                state: EngineState::Stopped
            })
        ),
        "the last event is not EngineState Stopped: {last:?}"
    );
    let info = ok(f.api.info(&f.cx).await, "info once stopped")?;
    ensure_eq(info.state, EngineState::Stopped, "state once stopped")?;
    ok(f.api.catalogue(&f.cx).await, "catalogue once stopped")?;
    err(
        f.api.get_run(&f.cx, run).await,
        "shutting_down",
        "get_run once stopped",
    )?;
    err(
        f.api.list_schedules(&f.cx).await,
        "shutting_down",
        "list_schedules once stopped",
    )?;
    err(
        f.api.snapshot(&f.cx, 0).await,
        "shutting_down",
        "snapshot once stopped",
    )?;
    ok(
        f.api.shutdown(&f.cx, ShutdownMode::Now).await,
        "shutdown once stopped",
    )?;
    Ok(())
}

async fn before_start(f: &Fixture) -> Result<(), String> {
    let info = ok(f.api.info(&f.cx).await, "info before start")?;
    ensure_eq(info.state, EngineState::Starting, "state before start")?;
    ok(f.api.catalogue(&f.cx).await, "catalogue before start")?;
    err(
        f.api
            .submit(&f.cx, &name("succeed")?, json!({}), SubmitOptions::new())
            .await,
        "unavailable",
        "submit before start",
    )?;
    err(
        f.api.get_run(&f.cx, RunId::generate()).await,
        "unavailable",
        "get_run before start",
    )?;
    err(
        f.api.list_schedules(&f.cx).await,
        "unavailable",
        "list_schedules before start",
    )?;
    err(
        f.api.snapshot(&f.cx, 0).await,
        "unavailable",
        "snapshot before start",
    )?;
    // A shutdown before start stops the engine for good.
    ok(
        f.api.shutdown(&f.cx, ShutdownMode::Now).await,
        "shutdown before start",
    )?;
    tokio::time::timeout(WAIT_LIMIT, f.engine.stopped())
        .await
        .map_err(|_| "a shutdown before start did not stop the engine".to_owned())?;
    ensure!(
        matches!(f.engine.start().await, Err(crate::StartError::Stopped)),
        "start after a shutdown is not refused"
    );
    Ok(())
}
