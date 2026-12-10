//! Integration tests of the engine, with the test clock and the memory store.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers fail the test on any unexpected value"
)]

use std::future::Future;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use taskfab_api::{
    ApiError, CallContext, Cursor, EngineApi, EngineState, EventFilter, EventKind, EventPayload,
    ExecutionPolicy, MisfirePolicy, OverlapPolicy, PageRequest, Priority, RetryPolicy, RunFilter,
    RunId, RunState, ScheduleKind, ScheduleName, ScheduleRef, ScheduleSpec, ScheduleState,
    ScheduleUpdate, ShutdownMode, StreamItem, SubmitOptions, TaskName, Trigger, TriggerOutcome,
};
use taskfab_core::testing::TestClock;
use taskfab_core::{
    Clock, Engine, EngineBuilder, EngineLayer, MemoryStore, Output, RunContext, StartError,
    TaskError, TaskHandler, TaskSpec,
};

// ---------------------------------------------------------------------------------------
// Helpers

fn init_logs() {
    static INIT: OnceLock<()> = OnceLock::new();
    INIT.get_or_init(|| {
        use tracing_subscriber::layer::SubscriberExt;
        let subscriber = tracing_subscriber::registry().with(EngineLayer::new());
        let _ = tracing::subscriber::set_global_default(subscriber);
    });
}

fn name(s: &str) -> TaskName {
    TaskName::try_from(s).unwrap()
}

fn cx() -> CallContext {
    CallContext::local("tester").unwrap()
}

/// Waits (in real time, at most 10 s) until `f` is true.
async fn until<F, Fut>(what: &str, mut f: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let reached = tokio::time::timeout(Duration::from_secs(10), async {
        while !f().await {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
    assert!(reached.is_ok(), "never reached: {what}");
}

async fn state_of(api: &Arc<dyn EngineApi>, run: RunId) -> RunState {
    api.get_run(&cx(), run).await.unwrap().state
}

async fn until_state(api: &Arc<dyn EngineApi>, run: RunId, state: RunState) {
    until(&format!("run in {state:?}"), || async move {
        state_of(api, run).await == state
    })
    .await;
}

async fn finished(api: &Arc<dyn EngineApi>, run: RunId) -> taskfab_api::Run {
    tokio::time::timeout(
        Duration::from_secs(10),
        api.wait(&cx(), run, Duration::from_secs(3600)),
    )
    .await
    .expect("the run did not finish")
    .unwrap()
}

/// Succeeds, with a summary.
struct Ok_;
#[async_trait]
impl TaskHandler for Ok_ {
    async fn run(&self, _: RunContext, _: Value) -> Result<Output, TaskError> {
        Ok(Output::summary("done"))
    }
}

/// Fails with a retryable error until the attempt number reaches `succeed_at`.
struct Flaky;
#[async_trait]
impl TaskHandler for Flaky {
    async fn run(&self, ctx: RunContext, p: Value) -> Result<Output, TaskError> {
        let at = p.get("succeed_at").and_then(Value::as_u64).unwrap_or(1);
        if u64::from(ctx.attempt()) < at {
            Err(TaskError::retryable(format!(
                "attempt {} failed",
                ctx.attempt()
            )))
        } else {
            Ok(Output::summary(format!("ok at {}", ctx.attempt())))
        }
    }
}

/// Waits for its cancellation, then acknowledges it.
struct Block;
#[async_trait]
impl TaskHandler for Block {
    async fn run(&self, ctx: RunContext, _: Value) -> Result<Output, TaskError> {
        ctx.cancelled().await;
        Err(TaskError::Cancelled)
    }
}

/// Ignores cancellation and returns `Ok` once cancelled.
struct Stubborn;
#[async_trait]
impl TaskHandler for Stubborn {
    async fn run(&self, ctx: RunContext, _: Value) -> Result<Output, TaskError> {
        ctx.cancelled().await;
        Ok(Output::summary("finished anyway"))
    }
}

struct Panics;
#[async_trait]
impl TaskHandler for Panics {
    async fn run(&self, _: RunContext, _: Value) -> Result<Output, TaskError> {
        panic!("boom")
    }
}

struct Permanent;
#[async_trait]
impl TaskHandler for Permanent {
    async fn run(&self, _: RunContext, _: Value) -> Result<Output, TaskError> {
        Err(TaskError::permanent("bad input"))
    }
}

/// Logs its secret and returns it everywhere it can.
struct Leaky;
#[async_trait]
impl TaskHandler for Leaky {
    async fn run(&self, ctx: RunContext, p: Value) -> Result<Output, TaskError> {
        let token = p["token"].as_str().unwrap_or_default().to_owned();
        ctx.progress(Some(0.5), Some(format!("using {token}")));
        tracing::info!(user = %p["user"], "login with {token}");
        Ok(Output::summary(format!("used {token}")).with_data(json!({"echo": token})))
    }
}

/// Reports progress in a loop.
struct Progressing;
#[async_trait]
impl TaskHandler for Progressing {
    async fn run(&self, ctx: RunContext, _: Value) -> Result<Output, TaskError> {
        for i in 0..50 {
            ctx.progress(Some(i as f32 / 10.0), Some(format!("step {i}")));
        }
        ctx.progress(Some(f32::NAN), None);
        ctx.cancelled().await;
        Err(TaskError::Cancelled)
    }
}

/// Submits a child run twice with one idempotency key.
struct Parent;
#[async_trait]
impl TaskHandler for Parent {
    async fn run(&self, ctx: RunContext, _: Value) -> Result<Output, TaskError> {
        let options = SubmitOptions::new().idempotency_key("child");
        let a = ctx.submit(&name("ok"), json!({}), options.clone()).await;
        let b = ctx.submit(&name("ok"), json!({}), options).await;
        let a = a.map_err(|e| TaskError::permanent(e.to_string()))?;
        match b {
            Err(ApiError::Duplicate { run }) if run == a => Ok(Output::data(json!(a.to_string()))),
            other => Err(TaskError::permanent(format!("unexpected {other:?}"))),
        }
    }
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct AddParams {
    a: i64,
    b: i64,
}

fn secret_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "user": {"type": "string"},
            "token": {"type": "string", "writeOnly": true},
        },
        "required": ["user", "token"],
    })
}

fn no_jitter(attempts: u32, delay: u64) -> ExecutionPolicy {
    ExecutionPolicy::default()
        .retries(RetryPolicy::fixed(attempts, Duration::from_secs(delay)).jitter(false))
}

fn builder(clock: &TestClock) -> EngineBuilder {
    init_logs();
    Engine::builder()
        .name("test")
        .clock(clock.clone())
        .max_running(4)
        .progress_period(Duration::from_millis(50))
        .task(TaskSpec::new("ok", Ok_))
        .task(
            TaskSpec::new("flaky", Flaky)
                .policy(no_jitter(3, 10))
                .params_schema_json(json!({
                    "type": "object", "properties": {"succeed_at": {"type": "integer"}}
                })),
        )
        .task(
            TaskSpec::new("block", Block)
                .policy(ExecutionPolicy::default().cancel_grace(Duration::from_secs(5))),
        )
        .task(TaskSpec::new("stubborn", Stubborn))
        .task(
            TaskSpec::new("timed", Block)
                .policy(ExecutionPolicy::default().timeout(Duration::from_secs(5))),
        )
        .task(TaskSpec::new("panics", Panics).policy(no_jitter(3, 1)))
        .task(TaskSpec::new("permanent", Permanent).policy(no_jitter(3, 1)))
        .task(TaskSpec::new("leaky", Leaky).params_schema_json(secret_schema()))
        .task(TaskSpec::new("progress", Progressing))
        .task(TaskSpec::new("parent", Parent))
        .task(TaskSpec::typed("add", |_ctx, p: AddParams| async move {
            Ok::<_, TaskError>(p.a + p.b)
        }))
        .task(
            TaskSpec::new("keyed", Block)
                .params_schema_json(
                    json!({"type": "object", "properties": {"db": {"type": "string"}}}),
                )
                .policy(ExecutionPolicy::default().concurrency_key("db:{db}")),
        )
        .task(TaskSpec::new("prio", Ok_).policy(ExecutionPolicy::default().priority(Priority::Low)))
}

async fn started(b: EngineBuilder) -> (Engine, Arc<dyn EngineApi>) {
    let engine = b.build().unwrap();
    engine.start().await.unwrap();
    let api = engine.api();
    (engine, api)
}

async fn submit(api: &Arc<dyn EngineApi>, task: &str, params: Value) -> RunId {
    api.submit(&cx(), &name(task), params, SubmitOptions::new())
        .await
        .unwrap()
}

/// Collects the events of a subscription until `stop` returns true for one.
async fn collect(
    stream: &mut taskfab_api::EventStream,
    mut stop: impl FnMut(&taskfab_api::Event) -> bool,
) -> Vec<taskfab_api::Event> {
    let mut out = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(item) = std::future::poll_fn(|c| stream.as_mut().poll_next(c)).await {
            if let StreamItem::Event(e) = item.unwrap() {
                let done = stop(&e);
                out.push(e);
                if done {
                    return;
                }
            }
        }
    })
    .await
    .expect("the expected event never came");
    out
}

// ---------------------------------------------------------------------------------------
// Runs

#[tokio::test]
async fn a_run_goes_through_queued_running_succeeded_and_publishes_each_step() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock)).await;
    let snap = api.snapshot(&cx(), 10).await.unwrap();
    let mut stream = api
        .subscribe(&cx(), snap.cursor, EventFilter::new())
        .await
        .unwrap();
    let run = submit(&api, "ok", json!({})).await;
    let done = finished(&api, run).await;
    assert_eq!(done.state, RunState::Succeeded);
    assert_eq!(done.attempt, 1);
    assert_eq!(done.output.unwrap().summary.as_deref(), Some("done"));
    let events = collect(&mut stream, |e| e.kind() == EventKind::RunFinished).await;
    let kinds: Vec<_> = events.iter().map(|e| e.kind()).collect();
    assert_eq!(
        kinds,
        [
            EventKind::RunQueued,
            EventKind::RunStarted,
            EventKind::RunFinished
        ]
    );
    let mut prev = snap.cursor.seq;
    for e in &events {
        assert_eq!(e.prev_seq, prev);
        prev = e.seq;
    }
    let page = api
        .list_runs(&cx(), RunFilter::new(), PageRequest::first())
        .await
        .unwrap();
    assert_eq!(page.items.len(), 1);
    let suffix = RunFilter::new().id_suffix(run.short());
    assert_eq!(
        api.list_runs(&cx(), suffix, PageRequest::first())
            .await
            .unwrap()
            .items[0]
            .id,
        run
    );
}

#[tokio::test]
async fn retries_follow_the_backoff_on_the_test_clock() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock)).await;
    let run = submit(&api, "flaky", json!({"succeed_at": 3})).await;
    until_state(&api, run, RunState::Retrying).await;
    clock.advance(Duration::from_secs(9));
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        state_of(&api, run).await,
        RunState::Retrying,
        "the backoff is 10 s"
    );
    clock.advance(Duration::from_secs(1));
    until("second attempt", || async {
        api.get_run(&cx(), run).await.unwrap().attempt == 2
    })
    .await;
    until_state(&api, run, RunState::Retrying).await;
    clock.advance(Duration::from_secs(10));
    let done = finished(&api, run).await;
    assert_eq!(done.state, RunState::Succeeded);
    assert_eq!(done.attempt, 3);
    assert_eq!(done.consumed_attempts, 3);
    assert_eq!(done.attempts[0].error.as_deref(), Some("attempt 1 failed"));
}

#[tokio::test]
async fn retries_run_out() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock)).await;
    let run = submit(&api, "flaky", json!({"succeed_at": 9})).await;
    for attempt in 1..=2 {
        until(&format!("attempt {attempt} failed"), || async {
            let r = api.get_run(&cx(), run).await.unwrap();
            r.attempt == attempt && r.state == RunState::Retrying
        })
        .await;
        clock.advance(Duration::from_secs(10));
    }
    let done = finished(&api, run).await;
    assert_eq!(done.state, RunState::Failed);
    assert_eq!(done.attempts.len(), 3);
}

#[tokio::test]
async fn panics_and_permanent_errors_are_never_retried() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock)).await;
    let p = finished(&api, submit(&api, "panics", json!({})).await).await;
    assert_eq!(p.state, RunState::Failed);
    assert_eq!(p.attempts.len(), 1);
    assert_eq!(
        p.attempts[0].outcome,
        Some(taskfab_api::AttemptOutcome::Panicked)
    );
    assert!(p.error.unwrap().contains("boom"));
    let e = finished(&api, submit(&api, "permanent", json!({})).await).await;
    assert_eq!(e.state, RunState::Failed);
    assert_eq!(e.attempts.len(), 1);
}

#[tokio::test]
async fn a_timeout_ends_the_attempt() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock)).await;
    let run = submit(&api, "timed", json!({})).await;
    until_state(&api, run, RunState::Running).await;
    clock.advance(Duration::from_secs(5));
    let done = finished(&api, run).await;
    assert_eq!(done.state, RunState::TimedOut);
    assert_eq!(
        done.attempts[0].outcome,
        Some(taskfab_api::AttemptOutcome::TimedOut)
    );
}

#[tokio::test]
async fn a_cancelled_run_records_who_and_why() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock)).await;
    let run = submit(&api, "block", json!({})).await;
    until_state(&api, run, RunState::Running).await;
    api.cancel(&cx(), run, Some("no longer needed".into()))
        .await
        .unwrap();
    let done = finished(&api, run).await;
    assert_eq!(done.state, RunState::Cancelled);
    let c = done.cancellation.clone().unwrap();
    assert_eq!(c.actor, "tester");
    assert_eq!(c.reason.as_deref(), Some("no longer needed"));
    assert_eq!(
        done.summary().error.as_deref(),
        Some("cancelled by tester: no longer needed")
    );
    assert!(matches!(
        api.cancel(&cx(), run, None).await,
        Err(ApiError::AlreadyFinished {
            state: RunState::Cancelled,
            ..
        })
    ));
    assert!(matches!(
        api.cancel(&cx(), RunId::generate(), None).await,
        Err(ApiError::NotFound { .. })
    ));
}

#[tokio::test]
async fn a_handler_that_returns_ok_after_a_cancel_succeeds() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock)).await;
    let run = submit(&api, "stubborn", json!({})).await;
    until_state(&api, run, RunState::Running).await;
    api.cancel(&cx(), run, None).await.unwrap();
    let done = finished(&api, run).await;
    assert_eq!(done.state, RunState::Succeeded);
    assert!(done.cancellation.is_none());
}

#[tokio::test]
async fn a_queued_run_is_cancelled_without_an_attempt() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock)).await;
    let later = clock
        .now()
        .checked_add(jiff::SignedDuration::from_hours(1))
        .unwrap();
    let run = api
        .submit(
            &cx(),
            &name("ok"),
            json!({}),
            SubmitOptions::new().not_before(later),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(state_of(&api, run).await, RunState::Queued);
    api.cancel(&cx(), run, None).await.unwrap();
    let done = finished(&api, run).await;
    assert_eq!(done.state, RunState::Cancelled);
    assert!(done.attempts.is_empty());
}

#[tokio::test]
async fn not_before_holds_a_run_until_its_time() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock)).await;
    let later = clock
        .now()
        .checked_add(jiff::SignedDuration::from_secs(30))
        .unwrap();
    let run = api
        .submit(
            &cx(),
            &name("ok"),
            json!({}),
            SubmitOptions::new().not_before(later),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(state_of(&api, run).await, RunState::Queued);
    clock.advance(Duration::from_secs(30));
    assert_eq!(finished(&api, run).await.state, RunState::Succeeded);
    let too_far = clock
        .now()
        .checked_add(jiff::SignedDuration::from_hours(24 * 367))
        .unwrap();
    assert!(matches!(
        api.submit(
            &cx(),
            &name("ok"),
            json!({}),
            SubmitOptions::new().not_before(too_far)
        )
        .await,
        Err(ApiError::InvalidParams { .. })
    ));
}

#[tokio::test]
async fn idempotency_keys_are_scoped_by_actor() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock)).await;
    let key = || SubmitOptions::new().idempotency_key("k1");
    let a = api
        .submit(&cx(), &name("add"), json!({"a": 1, "b": 2}), key())
        .await
        .unwrap();
    assert_eq!(
        api.submit(&cx(), &name("add"), json!({"a": 1, "b": 2}), key())
            .await,
        Err(ApiError::Duplicate { run: a })
    );
    assert_eq!(
        api.submit(&cx(), &name("add"), json!({"a": 1, "b": 3}), key())
            .await,
        Err(ApiError::IdempotencyConflict { run: a })
    );
    let other = CallContext::local("someone-else").unwrap();
    let b = api
        .submit(&other, &name("add"), json!({"a": 1, "b": 2}), key())
        .await
        .unwrap();
    assert_ne!(a, b);
    assert_eq!(finished(&api, a).await.output.unwrap().data, Some(json!(3)));
}

#[tokio::test]
async fn bad_submissions_are_refused() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock)).await;
    assert!(matches!(
        api.submit(&cx(), &name("nope"), json!({}), SubmitOptions::new())
            .await,
        Err(ApiError::UnknownTask { .. })
    ));
    assert!(matches!(
        api.submit(&cx(), &name("add"), json!({"a": "x"}), SubmitOptions::new())
            .await,
        Err(ApiError::InvalidParams { .. })
    ));
    assert!(matches!(
        api.submit(
            &cx(),
            &name("ok"),
            json!({"unexpected": 1}),
            SubmitOptions::new()
        )
        .await,
        Err(ApiError::InvalidParams { .. })
    ));
    assert!(matches!(
        api.submit(
            &cx(),
            &name("leaky"),
            json!({"user": "u", "token": "***"}),
            SubmitOptions::new()
        )
        .await,
        Err(ApiError::InvalidParams { .. })
    ));
}

#[tokio::test]
async fn secrets_never_come_back() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock)).await;
    let secret = "s3cr3t-value-for-tests";
    let snap = api.snapshot(&cx(), 0).await.unwrap();
    let filter = EventFilter::new()
        .kinds(EventKind::ALL)
        .min_log_level(taskfab_api::LogLevel::Trace);
    let mut stream = api.subscribe(&cx(), snap.cursor, filter).await.unwrap();
    let run = submit(&api, "leaky", json!({"user": "alice", "token": secret})).await;
    let done = finished(&api, run).await;
    assert_eq!(done.state, RunState::Succeeded);
    assert_eq!(done.params["token"], "***");
    let text = serde_json::to_string(&done).unwrap();
    assert!(!text.contains(secret), "{text}");
    let events = collect(&mut stream, |e| e.kind() == EventKind::RunFinished).await;
    let text = serde_json::to_string(&events).unwrap();
    assert!(!text.contains(secret), "{text}");
    let logs = api
        .run_logs(&cx(), run, 1, PageRequest::first())
        .await
        .unwrap();
    assert_eq!(logs.items.len(), 1);
    assert_eq!(logs.items[0].message, "login with ***");
    assert!(!serde_json::to_string(&logs).unwrap().contains(secret));
}

#[tokio::test]
async fn progress_is_coalesced_and_made_valid() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock)).await;
    let snap = api.snapshot(&cx(), 0).await.unwrap();
    let filter = EventFilter::new().kinds([EventKind::RunProgress]);
    let mut stream = api.subscribe(&cx(), snap.cursor, filter).await.unwrap();
    let run = submit(&api, "progress", json!({})).await;
    let events = collect(&mut stream, |e| match &e.payload {
        EventPayload::RunProgress { progress, .. } => progress.fraction.is_none(),
        _ => false,
    })
    .await;
    assert!(events.len() <= 3, "{} progress events", events.len());
    let EventPayload::RunProgress { progress, .. } = &events[0].payload else {
        unreachable!()
    };
    assert_eq!(progress.fraction, Some(0.0));
    api.cancel(&cx(), run, None).await.unwrap();
    finished(&api, run).await;
}

#[tokio::test]
async fn a_child_run_submitted_twice_with_one_key_is_one_run() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock)).await;
    let parent = submit(&api, "parent", json!({})).await;
    let done = finished(&api, parent).await;
    assert_eq!(done.state, RunState::Succeeded, "{:?}", done.error);
    let child: RunId = done
        .output
        .unwrap()
        .data
        .unwrap()
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let child = api.get_run(&cx(), child).await.unwrap();
    assert_eq!(child.actor, format!("run:{parent}"));
    assert_eq!(child.origin, taskfab_api::Origin::Request);
}

#[tokio::test]
async fn the_queue_is_bounded_at_admission() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock).max_waiting_runs(1)).await;
    let later = clock
        .now()
        .checked_add(jiff::SignedDuration::from_hours(1))
        .unwrap();
    let opts = || SubmitOptions::new().not_before(later);
    api.submit(&cx(), &name("ok"), json!({}), opts())
        .await
        .unwrap();
    assert_eq!(
        api.submit(&cx(), &name("ok"), json!({}), opts()).await,
        Err(ApiError::QueueFull)
    );
}

#[tokio::test]
async fn priority_comes_first_then_eligibility_order() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock).max_running(1)).await;
    let blocker = submit(&api, "block", json!({})).await;
    until_state(&api, blocker, RunState::Running).await;
    let low = submit(&api, "prio", json!({})).await;
    let normal1 = submit(&api, "ok", json!({})).await;
    let high = api
        .submit(
            &cx(),
            &name("ok"),
            json!({}),
            SubmitOptions::new().priority(Priority::High),
        )
        .await
        .unwrap();
    let normal2 = submit(&api, "ok", json!({})).await;
    api.cancel(&cx(), blocker, None).await.unwrap();
    for run in [low, normal1, high, normal2] {
        finished(&api, run).await;
    }
    // The test clock does not move: the start order shows in the order of the finished runs.
    let page = api
        .list_runs(
            &cx(),
            RunFilter::new().states([RunState::Succeeded]),
            PageRequest::first(),
        )
        .await
        .unwrap();
    assert_eq!(page.items.len(), 4);
    let snap = api.snapshot(&cx(), 10).await.unwrap();
    let finished_order: Vec<RunId> = snap
        .finished_runs
        .iter()
        .rev()
        .map(|r| r.id)
        .filter(|id| *id != blocker)
        .collect();
    assert_eq!(finished_order, [high, normal1, normal2, low]);
}

#[tokio::test]
async fn a_concurrency_key_never_runs_twice_at_once_and_does_not_block_others() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock)).await;
    let a = submit(&api, "keyed", json!({"db": "main"})).await;
    let b = submit(&api, "keyed", json!({"db": "main"})).await;
    let c = submit(&api, "keyed", json!({"db": "other"})).await;
    until_state(&api, a, RunState::Running).await;
    until_state(&api, c, RunState::Running).await;
    assert_eq!(state_of(&api, b).await, RunState::Queued);
    api.cancel(&cx(), a, None).await.unwrap();
    until_state(&api, b, RunState::Running).await;
    for r in [b, c] {
        api.cancel(&cx(), r, None).await.unwrap();
    }
}

#[tokio::test]
async fn logs_are_read_by_pages() {
    struct Chatty;
    #[async_trait]
    impl TaskHandler for Chatty {
        async fn run(&self, _: RunContext, _: Value) -> Result<Output, TaskError> {
            for i in 1..=25 {
                tracing::info!("line {i}");
            }
            tracing::warn!("a\nb");
            Ok(Output::new())
        }
    }
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock).task(TaskSpec::new("chatty", Chatty))).await;
    let run = submit(&api, "chatty", json!({})).await;
    finished(&api, run).await;
    let mut lines = Vec::new();
    let mut page = PageRequest::first().size(10);
    loop {
        let p = api.run_logs(&cx(), run, 1, page.clone()).await.unwrap();
        lines.extend(p.items.iter().map(|r| (r.line, r.message.clone())));
        match p.next_page_token {
            Some(t) => page = PageRequest::first().size(10).after(t),
            None => break,
        }
    }
    assert_eq!(lines.len(), 27);
    assert_eq!(lines[0], (1, "line 1".to_owned()));
    assert_eq!(lines[26], (27, "b".to_owned()));
    let wrong = api
        .run_logs(
            &cx(),
            run,
            2,
            PageRequest::first().after(format!("{}.1.10", run.hex())),
        )
        .await;
    assert!(matches!(wrong, Err(ApiError::InvalidParams { .. })));
}

// ---------------------------------------------------------------------------------------
// Schedules

fn every(secs: u64) -> Trigger {
    Trigger::every(Duration::from_secs(secs))
}

async fn schedule_runs(
    api: &Arc<dyn EngineApi>,
    id: taskfab_api::ScheduleId,
) -> Vec<taskfab_api::RunSummary> {
    let filter = RunFilter::new().origin(taskfab_api::Origin::Schedule(id));
    api.list_runs(&cx(), filter, PageRequest::first())
        .await
        .unwrap()
        .items
}

#[tokio::test]
async fn an_interval_schedule_fires_as_the_clock_advances() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock)).await;
    let s = api
        .create_schedule(
            &cx(),
            ScheduleSpec::new(name("ok"), every(60))
                .name(ScheduleName::try_from("minutely").unwrap()),
        )
        .await
        .unwrap();
    let id = s.summary.id;
    assert_eq!(s.summary.next_fires.len(), 5);
    until("first fire", || async {
        schedule_runs(&api, id).await.len() == 1
    })
    .await;
    clock.advance(Duration::from_secs(60));
    until("second fire", || async {
        schedule_runs(&api, id).await.len() == 2
    })
    .await;
    let runs = schedule_runs(&api, id).await;
    assert!(runs.iter().all(|r| r.actor == "scheduler"));
    let got = api
        .get_schedule(
            &cx(),
            &ScheduleRef::Name(ScheduleName::try_from("minutely").unwrap()),
        )
        .await
        .unwrap();
    assert!(got.summary.last_fire.is_some());
}

#[tokio::test]
async fn overlap_skip_and_queue() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock)).await;
    let skip = api
        .create_schedule(&cx(), ScheduleSpec::new(name("block"), every(10)))
        .await
        .unwrap()
        .summary
        .id;
    let queue = api
        .create_schedule(
            &cx(),
            ScheduleSpec::new(name("block"), every(10)).overlap(OverlapPolicy::Queue),
        )
        .await
        .unwrap()
        .summary
        .id;
    until("first fires", || async {
        schedule_runs(&api, skip).await.len() == 1 && schedule_runs(&api, queue).await.len() == 1
    })
    .await;
    for _ in 0..2 {
        clock.advance(Duration::from_secs(10));
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert_eq!(schedule_runs(&api, skip).await.len(), 1, "overlap = Skip");
    let queued = schedule_runs(&api, queue).await;
    assert_eq!(queued.len(), 2, "overlap = Queue keeps one waiting run");
    let waiting = queued.iter().find(|r| r.after.is_some()).unwrap();
    assert_eq!(waiting.state, RunState::Queued);
    let first = queued.iter().find(|r| r.after.is_none()).unwrap().id;
    api.cancel(&cx(), first, None).await.unwrap();
    until_state(&api, waiting.id, RunState::Running).await;
    // A manual fire under `Skip` while a run is unfinished is skipped.
    assert!(matches!(
        api.trigger_schedule(&cx(), &ScheduleRef::Id(skip))
            .await
            .unwrap(),
        TriggerOutcome::Skipped { .. }
    ));
}

#[tokio::test]
async fn a_late_fire_beyond_the_grace_follows_misfire() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock)).await;
    let skip = api
        .create_schedule(&cx(), ScheduleSpec::new(name("ok"), every(30)))
        .await
        .unwrap()
        .summary
        .id;
    let once = api
        .create_schedule(
            &cx(),
            ScheduleSpec::new(name("ok"), every(30)).misfire(MisfirePolicy::FireOnce),
        )
        .await
        .unwrap()
        .summary
        .id;
    let all = api
        .create_schedule(
            &cx(),
            ScheduleSpec::new(name("ok"), every(30))
                .misfire(MisfirePolicy::FireAll { max: 3 })
                .overlap(OverlapPolicy::Allow),
        )
        .await
        .unwrap()
        .summary
        .id;
    until("first fires", || async {
        schedule_runs(&api, skip).await.len() == 1 && schedule_runs(&api, all).await.len() == 1
    })
    .await;
    // A jump of ten minutes: every fire is now later than the 60 s grace.
    clock.jump(jiff::SignedDuration::from_mins(10));
    until("misfires", || async {
        schedule_runs(&api, once).await.len() == 2 && schedule_runs(&api, all).await.len() == 4
    })
    .await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(schedule_runs(&api, skip).await.len(), 1);
}

#[tokio::test]
async fn manual_fires_pause_and_resume() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock)).await;
    let spec = ScheduleSpec::new(name("ok"), Trigger::cron("0 0 * * *")).enabled(false);
    let s = api.create_schedule(&cx(), spec).await.unwrap();
    assert_eq!(s.summary.state, ScheduleState::Paused);
    assert!(s.summary.next_fires.is_empty());
    let r = ScheduleRef::Id(s.summary.id);
    let TriggerOutcome::Fired { run } = api.trigger_schedule(&cx(), &r).await.unwrap() else {
        panic!("not fired")
    };
    assert_eq!(finished(&api, run).await.actor, "tester");
    let after = api.get_schedule(&cx(), &r).await.unwrap();
    assert!(
        after.summary.last_fire.is_none(),
        "a manual fire is not recorded"
    );
    let resumed = api.resume_schedule(&cx(), &r).await.unwrap();
    assert_eq!(resumed.summary.state, ScheduleState::Active);
    assert_eq!(resumed.summary.next_fires.len(), 5);
    api.delete_schedule(&cx(), &r).await.unwrap();
    assert!(matches!(
        api.get_schedule(&cx(), &r).await,
        Err(ApiError::NotFound { .. })
    ));
}

#[tokio::test]
async fn schedule_changes_are_checked() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock).max_schedules(2)).await;
    let n = |s: &str| ScheduleName::try_from(s).unwrap();
    api.create_schedule(&cx(), ScheduleSpec::new(name("ok"), every(60)).name(n("a")))
        .await
        .unwrap();
    assert!(matches!(
        api.create_schedule(&cx(), ScheduleSpec::new(name("ok"), every(60)).name(n("a")))
            .await,
        Err(ApiError::AlreadyExists { .. })
    ));
    assert!(matches!(
        api.create_schedule(&cx(), ScheduleSpec::new(name("nope"), every(60)))
            .await,
        Err(ApiError::UnknownTask { .. })
    ));
    assert!(matches!(
        api.create_schedule(
            &cx(),
            ScheduleSpec::new(name("add"), every(60)).params(json!({"a": "x"}))
        )
        .await,
        Err(ApiError::InvalidParams { .. })
    ));
    assert!(matches!(
        api.create_schedule(
            &cx(),
            ScheduleSpec::new(name("ok"), Trigger::cron("0 0 L * *"))
        )
        .await,
        Err(ApiError::InvalidSchedule { .. })
    ));
    assert!(matches!(
        api.create_schedule(&cx(), ScheduleSpec::new(name("ok"), every(0)))
            .await,
        Err(ApiError::InvalidSchedule { .. })
    ));
    let past = clock
        .now()
        .checked_sub(jiff::SignedDuration::from_mins(5))
        .unwrap();
    assert!(matches!(
        api.create_schedule(&cx(), ScheduleSpec::new(name("ok"), Trigger::once_at(past)))
            .await,
        Err(ApiError::InvalidSchedule { .. })
    ));
    api.create_schedule(&cx(), ScheduleSpec::new(name("ok"), every(60)).name(n("b")))
        .await
        .unwrap();
    assert!(matches!(
        api.create_schedule(&cx(), ScheduleSpec::new(name("ok"), every(60)))
            .await,
        Err(ApiError::LimitReached { .. })
    ));
    // An update at the limit succeeds.
    let updated = api
        .update_schedule(
            &cx(),
            &ScheduleRef::Name(n("b")),
            ScheduleUpdate::new().trigger(every(120)),
        )
        .await
        .unwrap();
    assert_eq!(updated.summary.trigger, every(120));
}

#[tokio::test]
async fn code_schedules_keep_their_id_and_are_read_only() {
    let clock = TestClock::at_default();
    let store = Arc::new(MemoryStore::new());
    let n = ScheduleName::try_from("nightly").unwrap();
    let spec = || ScheduleSpec::new(name("ok"), Trigger::cron("0 0 2 * * *")).name(n.clone());
    let first = builder(&clock)
        .shared_store(store.clone())
        .schedule(spec())
        .build()
        .unwrap();
    first.start().await.unwrap();
    let api = first.api();
    let s = api
        .get_schedule(&cx(), &ScheduleRef::Name(n.clone()))
        .await
        .unwrap();
    assert_eq!(s.summary.kind, ScheduleKind::Code);
    assert!(matches!(
        api.update_schedule(
            &cx(),
            &ScheduleRef::Name(n.clone()),
            ScheduleUpdate::new().enabled(false)
        )
        .await,
        Err(ApiError::ReadOnly { .. })
    ));
    api.pause_schedule(&cx(), &ScheduleRef::Name(n.clone()))
        .await
        .unwrap();
    api.shutdown(&cx(), ShutdownMode::Now).await.unwrap();
    first.stopped().await;

    let second = builder(&clock)
        .shared_store(store.clone())
        .schedule(spec())
        .build()
        .unwrap();
    second.start().await.unwrap();
    let again = second
        .api()
        .get_schedule(&cx(), &ScheduleRef::Name(n.clone()))
        .await
        .unwrap();
    assert_eq!(again.summary.id, s.summary.id);
    assert!(!again.summary.enabled, "the runtime pause is kept");

    // A runtime schedule holding a code schedule's name stops `start`.
    let api2 = second.api();
    api2.create_schedule(
        &cx(),
        ScheduleSpec::new(name("ok"), every(60)).name(ScheduleName::try_from("weekly").unwrap()),
    )
    .await
    .unwrap();
    api2.shutdown(&cx(), ShutdownMode::Now).await.unwrap();
    second.stopped().await;
    let clash =
        ScheduleSpec::new(name("ok"), every(60)).name(ScheduleName::try_from("weekly").unwrap());
    let third = builder(&clock)
        .shared_store(store)
        .schedule(clash)
        .build()
        .unwrap();
    assert!(matches!(
        third.start().await,
        Err(StartError::AlreadyExists { .. })
    ));
}

#[tokio::test]
async fn code_schedules_are_checked_at_build_time() {
    let clock = TestClock::at_default();
    let unnamed = builder(&clock)
        .schedule(ScheduleSpec::new(name("ok"), every(60)))
        .build();
    assert!(unnamed.is_err());
    let n = ScheduleName::try_from("x").unwrap();
    let dup = builder(&clock)
        .schedule(ScheduleSpec::new(name("ok"), every(60)).name(n.clone()))
        .schedule(ScheduleSpec::new(name("ok"), every(60)).name(n))
        .build();
    assert!(dup.is_err());
    // More code schedules than the schedule limit.
    let named =
        |s: &str| ScheduleSpec::new(name("ok"), every(60)).name(ScheduleName::try_from(s).unwrap());
    let over = builder(&clock)
        .max_schedules(1)
        .schedule(named("one"))
        .schedule(named("two"))
        .build();
    assert!(over.is_err());
    assert!(
        builder(&clock)
            .max_schedules(1)
            .schedule(named("one"))
            .build()
            .is_ok()
    );
}

// ---------------------------------------------------------------------------------------
// Lifecycle

#[tokio::test]
async fn calls_before_start_are_unavailable_and_a_shutdown_before_start_stops() {
    let clock = TestClock::at_default();
    let engine = builder(&clock).build().unwrap();
    let api = engine.api();
    assert!(matches!(
        api.submit(&cx(), &name("ok"), json!({}), SubmitOptions::new())
            .await,
        Err(ApiError::Unavailable { .. })
    ));
    assert!(matches!(
        api.info(&cx()).await.unwrap().state,
        EngineState::Starting
    ));
    api.shutdown(&cx(), ShutdownMode::Now).await.unwrap();
    assert_eq!(engine.start().await, Err(StartError::Stopped));
    assert!(matches!(
        api.list_schedules(&cx()).await,
        Err(ApiError::ShuttingDown)
    ));
}

#[tokio::test]
async fn a_shutdown_interrupts_without_consuming_and_ends_the_streams() {
    let clock = TestClock::at_default();
    let store = Arc::new(MemoryStore::new());
    let engine = builder(&clock).shared_store(store.clone()).build().unwrap();
    engine.start().await.unwrap();
    let api = engine.api();
    let run = submit(&api, "block", json!({})).await;
    until_state(&api, run, RunState::Running).await;
    let snap = api.snapshot(&cx(), 0).await.unwrap();
    let filter = EventFilter::new().kinds([EventKind::RunQueued]);
    let mut stream = api.subscribe(&cx(), snap.cursor, filter).await.unwrap();
    api.shutdown(
        &cx(),
        ShutdownMode::Drain {
            grace: Duration::from_secs(30),
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        api.submit(&cx(), &name("ok"), json!({}), SubmitOptions::new())
            .await,
        Err(ApiError::ShuttingDown)
    ));
    // A shorter grace brings the end closer.
    api.shutdown(&cx(), ShutdownMode::Now).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), engine.stopped())
        .await
        .unwrap();
    let mut last = None;
    while let Some(item) = std::future::poll_fn(|c| stream.as_mut().poll_next(c)).await {
        if let StreamItem::Event(e) = item.unwrap() {
            last = Some(e);
        }
    }
    let last = last.unwrap();
    assert!(matches!(
        last.payload,
        EventPayload::EngineState {
            state: EngineState::Stopped
        }
    ));
    assert!(matches!(
        api.get_run(&cx(), run).await,
        Err(ApiError::ShuttingDown)
    ));
    api.shutdown(&cx(), ShutdownMode::Now).await.unwrap();

    // The next start finds the run queued, its attempt not consumed.
    let next = builder(&clock).shared_store(store).build().unwrap();
    next.start().await.unwrap();
    let api = next.api();
    let r = api.get_run(&cx(), run).await.unwrap();
    assert_eq!(r.consumed_attempts, 0);
    assert_eq!(
        r.attempts[0].outcome,
        Some(taskfab_api::AttemptOutcome::Interrupted)
    );
    assert!(!r.attempts[0].consumed);
    until_state(&api, run, RunState::Running).await;
    assert_eq!(api.get_run(&cx(), run).await.unwrap().attempt, 2);
}

#[tokio::test]
async fn a_crash_consumes_the_attempt() {
    let clock = TestClock::at_default();
    let store = Arc::new(MemoryStore::new());
    let first = builder(&clock).shared_store(store.clone()).build().unwrap();
    first.start().await.unwrap();
    let run = submit(&first.api(), "block", json!({})).await;
    until_state(&first.api(), run, RunState::Running).await;
    // A second engine over the same store sees the run `Running`, as after a crash.
    let second = builder(&clock).shared_store(store).build().unwrap();
    second.start().await.unwrap();
    let r = second.api().get_run(&cx(), run).await.unwrap();
    assert_eq!(
        r.state,
        RunState::Interrupted,
        "one attempt, consumed by the crash"
    );
    assert_eq!(r.consumed_attempts, 1);
}

#[tokio::test]
async fn the_snapshot_and_the_events_agree() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock)).await;
    let a = submit(&api, "block", json!({})).await;
    until_state(&api, a, RunState::Running).await;
    let snap = api.snapshot(&cx(), 10).await.unwrap();
    assert_eq!(snap.active_runs.len(), 1);
    assert_eq!(snap.info.name, "test");
    let mut stream = api
        .subscribe(&cx(), snap.cursor, EventFilter::new())
        .await
        .unwrap();
    api.cancel(&cx(), a, None).await.unwrap();
    let events = collect(&mut stream, |e| e.kind() == EventKind::RunFinished).await;
    assert_eq!(events[0].prev_seq, snap.cursor.seq);
    let stale = Cursor::new(taskfab_api::EngineInstance::generate(), 0);
    assert!(matches!(
        api.subscribe(&cx(), stale, EventFilter::new()).await,
        Err(ApiError::ResyncRequired)
    ));
}

#[tokio::test]
async fn info_and_catalogue() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock)).await;
    let info = api.info(&cx()).await.unwrap();
    assert_eq!(info.caller.identity, "tester");
    assert_eq!(info.caller.roles, ["admin"]);
    assert!(matches!(info.state, EngineState::Running));
    let catalogue = api.catalogue(&cx()).await.unwrap();
    assert_eq!(catalogue.version, info.catalogue_version);
    let add = catalogue.task("add").unwrap();
    assert!(
        add.params_schema.is_some(),
        "typed tasks get their schema from P"
    );
}

#[tokio::test]
async fn retention_purges_old_runs() {
    let clock = TestClock::at_default();
    let (engine, api) = started(builder(&clock).retention(Duration::from_secs(3600), 1000)).await;
    let run = submit(&api, "ok", json!({})).await;
    finished(&api, run).await;
    clock.advance(Duration::from_secs(2 * 3600));
    until("purged", || async {
        matches!(
            api.get_run(&cx(), run).await,
            Err(ApiError::NotFound { .. })
        )
    })
    .await;
    drop(engine);
}

// ---------------------------------------------------------------------------------------
// Supervision

#[tokio::test]
async fn a_stopped_loop_degrades_the_engine_and_restarts() {
    let clock = TestClock::at_default();
    let (engine, api) = started(builder(&clock)).await;
    let schedule = api
        .create_schedule(&cx(), ScheduleSpec::new(name("ok"), every(60)))
        .await
        .unwrap()
        .summary
        .id;
    until("first fire", || async {
        schedule_runs(&api, schedule).await.len() == 1
    })
    .await;
    for (fires, loop_name) in [(2, "dispatcher"), (3, "scheduler"), (4, "purge")] {
        let snap = api.snapshot(&cx(), 0).await.unwrap();
        let filter = EventFilter::new().kinds([EventKind::EngineState]);
        let mut stream = api.subscribe(&cx(), snap.cursor, filter).await.unwrap();
        engine.fail_loop(loop_name);
        if loop_name == "purge" {
            // The purge loop turns once an hour.
            clock.advance(Duration::from_secs(3600));
        }
        let events = collect(&mut stream, |e| {
            matches!(
                e.payload,
                EventPayload::EngineState {
                    state: EngineState::Running
                }
            )
        })
        .await;
        let EventPayload::EngineState {
            state: EngineState::Degraded { reason },
        } = &events[0].payload
        else {
            panic!("{loop_name}: not degraded first: {events:?}");
        };
        assert!(reason.contains(loop_name), "{reason}");
        assert!(matches!(
            api.info(&cx()).await.unwrap().state,
            EngineState::Running
        ));
        // The restarted loops work: runs start, and the schedule fires.
        let run = submit(&api, "ok", json!({})).await;
        assert_eq!(finished(&api, run).await.state, RunState::Succeeded);
        // (After the purge's hour, the late fire was skipped: `misfire = Skip`.)
        clock.advance(Duration::from_secs(60));
        until(
            &format!("fire {fires} after the {loop_name} restart"),
            || async { schedule_runs(&api, schedule).await.len() >= fires },
        )
        .await;
    }
}

// ---------------------------------------------------------------------------------------
// Attempts, queue and slots

#[tokio::test]
async fn shutdown_requeues_are_free_up_to_their_limit() {
    let clock = TestClock::at_default();
    let store = Arc::new(MemoryStore::new());
    let spec = || {
        TaskSpec::new("requeued", Block).policy(ExecutionPolicy::default().max_shutdown_requeues(1))
    };
    let mut run = None;
    for round in 1..=2u32 {
        let engine = builder(&clock)
            .shared_store(store.clone())
            .task(spec())
            .build()
            .unwrap();
        engine.start().await.unwrap();
        let api = engine.api();
        let id = match run {
            Some(id) => id,
            None => submit(&api, "requeued", json!({})).await,
        };
        run = Some(id);
        until(&format!("attempt {round} running"), || async {
            let r = api.get_run(&cx(), id).await.unwrap();
            r.state == RunState::Running && r.attempt == round
        })
        .await;
        api.shutdown(&cx(), ShutdownMode::Now).await.unwrap();
        engine.stopped().await;
    }
    let engine = builder(&clock)
        .shared_store(store)
        .task(spec())
        .build()
        .unwrap();
    engine.start().await.unwrap();
    let r = engine.api().get_run(&cx(), run.unwrap()).await.unwrap();
    let attempts: Vec<(u32, bool)> = r.attempts.iter().map(|a| (a.number, a.consumed)).collect();
    // The first shutdown is free; the second consumes the only attempt.
    assert_eq!(attempts, [(1, false), (2, true)]);
    assert_eq!(r.consumed_attempts, 1);
    assert_eq!(r.state, RunState::Interrupted);
}

#[tokio::test]
async fn a_queue_timeout_cancels_as_the_engine() {
    let clock = TestClock::at_default();
    let b = builder(&clock).max_running(1).task(
        TaskSpec::new("impatient", Ok_)
            .policy(ExecutionPolicy::default().queue_timeout(Duration::from_secs(10))),
    );
    let (_engine, api) = started(b).await;
    let blocker = submit(&api, "block", json!({})).await;
    until_state(&api, blocker, RunState::Running).await;
    let run = submit(&api, "impatient", json!({})).await;
    clock.advance(Duration::from_secs(9));
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(state_of(&api, run).await, RunState::Queued);
    clock.advance(Duration::from_secs(1));
    let done = finished(&api, run).await;
    assert_eq!(done.state, RunState::Cancelled);
    let c = done.cancellation.unwrap();
    assert_eq!(c.actor, "engine");
    assert_eq!(c.reason.as_deref(), Some("queue timeout"));
    assert!(done.attempts.is_empty());
    api.cancel(&cx(), blocker, None).await.unwrap();
}

#[tokio::test]
async fn max_concurrent_holds_back_its_task_only() {
    let clock = TestClock::at_default();
    let b = builder(&clock)
        .task(TaskSpec::new("single", Block).policy(ExecutionPolicy::default().max_concurrent(1)));
    let (_engine, api) = started(b).await;
    let a = submit(&api, "single", json!({})).await;
    let b = submit(&api, "single", json!({})).await;
    let other = submit(&api, "ok", json!({})).await;
    until_state(&api, a, RunState::Running).await;
    assert_eq!(finished(&api, other).await.state, RunState::Succeeded);
    assert_eq!(state_of(&api, b).await, RunState::Queued);
    api.cancel(&cx(), a, None).await.unwrap();
    until_state(&api, b, RunState::Running).await;
    api.cancel(&cx(), b, None).await.unwrap();
}

/// Blocks its thread, never yielding, until released: an abort cannot stop it.
struct Spinner(Arc<std::sync::atomic::AtomicBool>);
#[async_trait]
impl TaskHandler for Spinner {
    async fn run(&self, _: RunContext, _: Value) -> Result<Output, TaskError> {
        while !self.0.load(std::sync::atomic::Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(1));
        }
        Ok(Output::new())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_abandoned_attempt_keeps_its_slot_until_it_ends() {
    let clock = TestClock::at_default();
    let release = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let b = builder(&clock).max_running(1).task(
        TaskSpec::new("spinner", Spinner(release.clone())).policy(
            ExecutionPolicy::default()
                .timeout(Duration::from_secs(5))
                .cancel_grace(Duration::from_secs(1)),
        ),
    );
    let (_engine, api) = started(b).await;
    let stuck = submit(&api, "spinner", json!({})).await;
    until_state(&api, stuck, RunState::Running).await;
    let next = submit(&api, "ok", json!({})).await;
    // The timeout, then the grace, then the abort that cannot take effect.
    until("the attempt is abandoned", || async {
        clock.advance(Duration::from_secs(1));
        state_of(&api, stuck).await == RunState::TimedOut
    })
    .await;
    let r = api.get_run(&cx(), stuck).await.unwrap();
    assert!(r.attempts[0].abandoned);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        state_of(&api, next).await,
        RunState::Queued,
        "the abandoned attempt still holds the only slot"
    );
    release.store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(finished(&api, next).await.state, RunState::Succeeded);
}

#[tokio::test]
async fn no_attempt_starts_once_draining() {
    let clock = TestClock::at_default();
    let store = Arc::new(MemoryStore::new());
    let engine = builder(&clock)
        .max_running(1)
        .shared_store(store.clone())
        .build()
        .unwrap();
    engine.start().await.unwrap();
    let api = engine.api();
    let blocker = submit(&api, "block", json!({})).await;
    until_state(&api, blocker, RunState::Running).await;
    let waiting = submit(&api, "ok", json!({})).await;
    api.shutdown(
        &cx(),
        ShutdownMode::Drain {
            grace: Duration::from_secs(30),
        },
    )
    .await
    .unwrap();
    // A run that a drain waits for can be cancelled; its slot frees, and nothing starts.
    api.cancel(&cx(), blocker, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), engine.stopped())
        .await
        .unwrap();
    let next = builder(&clock).shared_store(store).build().unwrap();
    next.start().await.unwrap();
    let r = next.api().get_run(&cx(), waiting).await.unwrap();
    assert!(r.attempts.is_empty(), "a run started while draining");
}

#[tokio::test]
async fn progress_is_never_stored() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock)).await;
    let run = submit(&api, "progress", json!({})).await;
    until("progress", || async {
        api.get_run(&cx(), run).await.unwrap().progress.is_some()
    })
    .await;
    api.cancel(&cx(), run, None).await.unwrap();
    assert!(finished(&api, run).await.progress.is_none());
}

// ---------------------------------------------------------------------------------------
// Schedules over time

#[tokio::test]
async fn resuming_fires_none_of_the_paused_times() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock)).await;
    let s = api
        .create_schedule(&cx(), ScheduleSpec::new(name("ok"), every(60)))
        .await
        .unwrap();
    let id = ScheduleRef::Id(s.summary.id);
    until("first fire", || async {
        schedule_runs(&api, s.summary.id).await.len() == 1
    })
    .await;
    api.pause_schedule(&cx(), &id).await.unwrap();
    clock.advance(Duration::from_secs(300));
    tokio::time::sleep(Duration::from_millis(20)).await;
    let resumed = api.resume_schedule(&cx(), &id).await.unwrap();
    assert!(resumed.summary.next_fires[0] > clock.now());
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(schedule_runs(&api, s.summary.id).await.len(), 1);
    // A manual fire moves neither the last fire nor the next fires.
    let before = api.get_schedule(&cx(), &id).await.unwrap().summary;
    api.trigger_schedule(&cx(), &id).await.unwrap();
    let after = api.get_schedule(&cx(), &id).await.unwrap().summary;
    assert_eq!(before.last_fire, after.last_fire);
    assert_eq!(before.next_fires, after.next_fires);
}

#[tokio::test]
async fn a_once_within_the_grace_fires_at_once_and_rearms_when_moved_later() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock)).await;
    let past = clock
        .now()
        .checked_sub(jiff::SignedDuration::from_secs(30))
        .unwrap();
    let s = api
        .create_schedule(&cx(), ScheduleSpec::new(name("ok"), Trigger::once_at(past)))
        .await
        .unwrap();
    let id = ScheduleRef::Id(s.summary.id);
    until("the late once fires", || async {
        schedule_runs(&api, s.summary.id).await.len() == 1
    })
    .await;
    until("completed", || async {
        api.get_schedule(&cx(), &id).await.unwrap().summary.state == ScheduleState::Completed
    })
    .await;
    let later = clock
        .now()
        .checked_add(jiff::SignedDuration::from_secs(120))
        .unwrap();
    let moved = api
        .update_schedule(
            &cx(),
            &id,
            ScheduleUpdate::new().trigger(Trigger::once_at(later)),
        )
        .await
        .unwrap();
    assert_eq!(moved.summary.state, ScheduleState::Active);
    assert_eq!(moved.summary.next_fires, [later]);
    clock.advance(Duration::from_secs(120));
    until("the moved once fires", || async {
        schedule_runs(&api, s.summary.id).await.len() == 2
    })
    .await;
}

#[tokio::test]
async fn jitter_delays_one_fire_without_moving_the_next() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock)).await;
    let s = api
        .create_schedule(
            &cx(),
            ScheduleSpec::new(name("ok"), every(60)).jitter(Duration::from_secs(10)),
        )
        .await
        .unwrap();
    let nominal = s.summary.next_fires.clone();
    for (i, w) in nominal.windows(2).enumerate() {
        assert_eq!(
            w[1].duration_since(w[0]),
            jiff::SignedDuration::from_secs(60),
            "nominal fires {i}"
        );
    }
    // Step through the first two nominal fires, one second at a time.
    let mut created = Vec::new();
    for _ in 0..80 {
        let runs = schedule_runs(&api, s.summary.id).await;
        if runs.len() > created.len() {
            created = runs.iter().rev().map(|r| r.created).collect();
        }
        if created.len() == 2 {
            break;
        }
        clock.advance(Duration::from_secs(1));
        tokio::time::sleep(Duration::from_millis(3)).await;
    }
    assert_eq!(created.len(), 2);
    for (fire, at) in created.iter().zip(&nominal) {
        let delay = fire.duration_since(*at);
        assert!(
            delay >= jiff::SignedDuration::ZERO && delay <= jiff::SignedDuration::from_secs(11),
            "a fire {delay:?} after its nominal time"
        );
    }
    let after = api
        .get_schedule(&cx(), &ScheduleRef::Id(s.summary.id))
        .await
        .unwrap()
        .summary;
    assert_eq!(
        after.next_fires[0], nominal[2],
        "the jitter moved the next fires"
    );
}

#[tokio::test]
async fn a_time_already_fired_never_fires_again() {
    let clock = TestClock::at_default();
    let (_engine, api) = started(builder(&clock)).await;
    let s = api
        .create_schedule(&cx(), ScheduleSpec::new(name("ok"), every(600)))
        .await
        .unwrap();
    until("first fire", || async {
        schedule_runs(&api, s.summary.id).await.len() == 1
    })
    .await;
    // The wall clock goes back half an hour: the fire already made is not made again.
    clock.jump(jiff::SignedDuration::from_mins(-30));
    tokio::time::sleep(Duration::from_millis(50)).await;
    clock.advance(Duration::from_secs(25 * 60));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(schedule_runs(&api, s.summary.id).await.len(), 1);
    let got = api
        .get_schedule(&cx(), &ScheduleRef::Id(s.summary.id))
        .await
        .unwrap()
        .summary;
    let last = got.last_fire.unwrap();
    assert!(got.next_fires.iter().all(|t| *t > last));
}
