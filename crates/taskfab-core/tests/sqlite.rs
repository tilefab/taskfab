//! The engine over `SqliteStore`: recovery after a killed process, the queue order across a
//! restart, the store lock, stored runs and schedules of an unknown task, and retention.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers fail the test on any unexpected value"
)]

use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use serde_json::{Value, json};
use taskfab_api::{
    ApiError, AttemptOutcome, CallContext, EngineApi, ExecutionPolicy, Priority, RetryPolicy,
    RunId, RunState, ScheduleSpec, ScheduleState, ShutdownMode, SubmitOptions, TaskName, Trigger,
};
use taskfab_core::testing::TestClock;
use taskfab_core::{
    Clock, Engine, EngineBuilder, EngineLayer, OpenError, Output, RunContext, SqliteStore, Store,
    TaskError, TaskHandler, TaskSpec,
};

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

/// A directory of its own, removed when dropped.
struct TempDir(PathBuf);

impl TempDir {
    fn new(test: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "taskfab-engine-{test}-{}-{}",
            std::process::id(),
            fastrand::u64(..)
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn db(&self) -> PathBuf {
        self.0.join("engine.db")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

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

fn plus(t: taskfab_api::jiff::Timestamp, seconds: u64) -> taskfab_api::jiff::Timestamp {
    let seconds = i64::try_from(seconds).unwrap();
    t.checked_add(taskfab_api::jiff::SignedDuration::from_secs(seconds))
        .unwrap()
}

async fn submit(api: &Arc<dyn EngineApi>, task: &str, options: SubmitOptions) -> RunId {
    api.submit(&cx(), &name(task), json!({}), options)
        .await
        .unwrap()
}

struct Ok_;
#[taskfab_core::async_trait]
impl TaskHandler for Ok_ {
    async fn run(&self, _: RunContext, _: Value) -> Result<Output, TaskError> {
        Ok(Output::summary("done"))
    }
}

/// Blocks until cancelled.
struct Block;
#[taskfab_core::async_trait]
impl TaskHandler for Block {
    async fn run(&self, ctx: RunContext, _: Value) -> Result<Output, TaskError> {
        ctx.cancelled().await;
        Err(TaskError::Cancelled)
    }
}

struct Retry;
#[taskfab_core::async_trait]
impl TaskHandler for Retry {
    async fn run(&self, _: RunContext, _: Value) -> Result<Output, TaskError> {
        Err(TaskError::retryable("not yet"))
    }
}

/// Records the order in which its runs start.
#[derive(Clone, Default)]
struct Order(Arc<Mutex<Vec<RunId>>>);
#[taskfab_core::async_trait]
impl TaskHandler for Order {
    async fn run(&self, ctx: RunContext, _: Value) -> Result<Output, TaskError> {
        self.0.lock().unwrap().push(ctx.run_id());
        Ok(Output::summary("done"))
    }
}

// ---------------------------------------------------------------------------------------
// Recovery after a killed process (ENGINE §8.3)

/// The tasks of the killed engine (`crashing`) and of the next one: same names and
/// policies, the next one's handlers succeed.
fn recovery_builder(db: &std::path::Path, crashing: bool) -> EngineBuilder {
    init_logs();
    let spec = |task: &str, blocking: bool| -> TaskSpec {
        match (crashing, blocking) {
            (true, true) => TaskSpec::new(task, Block),
            (true, false) => TaskSpec::new(task, Retry),
            (false, _) => TaskSpec::new(task, Ok_),
        }
    };
    let retries = |attempts| {
        ExecutionPolicy::default()
            .retries(RetryPolicy::fixed(attempts, Duration::from_secs(3600)).jitter(false))
    };
    Engine::builder()
        .name("recovery")
        .store(SqliteStore::open(db).unwrap())
        .task(spec("requeue", true).policy(retries(3)))
        .task(spec("once", true))
        .task(spec("failing", false).policy(retries(3)))
        .task(spec("gate", true).policy(ExecutionPolicy::default().max_concurrent(1)))
}

/// The engine killed by `a_killed_engine_is_recovered_at_the_next_start`.
#[test]
#[ignore = "run by a_killed_engine_is_recovered_at_the_next_start as a child process"]
fn child_engine_until_killed() {
    let Ok(db) = std::env::var("TASKFAB_ENGINE_CHILD_DB") else {
        return;
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async move {
        let engine = recovery_builder(std::path::Path::new(&db), true)
            .build()
            .unwrap();
        engine.start().await.unwrap();
        let api = engine.api();
        let requeue = submit(&api, "requeue", SubmitOptions::new()).await;
        let once = submit(&api, "once", SubmitOptions::new()).await;
        let failing = submit(&api, "failing", SubmitOptions::new()).await;
        let gate_running = submit(&api, "gate", SubmitOptions::new()).await;
        until_state(&api, gate_running, RunState::Running).await;
        let gate_queued = submit(&api, "gate", SubmitOptions::new()).await;
        until_state(&api, requeue, RunState::Running).await;
        until_state(&api, once, RunState::Running).await;
        until_state(&api, failing, RunState::Retrying).await;
        println!("runs {requeue} {once} {failing} {gate_running} {gate_queued}");
        // Killed here.
        std::future::pending::<()>().await;
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn a_killed_engine_is_recovered_at_the_next_start() {
    let dir = TempDir::new("killed");
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "child_engine_until_killed",
            "--nocapture",
            "--test-threads=1",
        ])
        .env("TASKFAB_ENGINE_CHILD_DB", dir.db())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let line = BufReader::new(stdout)
        .lines()
        .map_while(Result::ok)
        // libtest prints the test name on the same line, before the report.
        .find_map(|l| l.split_once("runs ").map(|(_, ids)| ids.to_owned()))
        .expect("the child never reported its runs");
    child.kill().unwrap();
    child.wait().unwrap();
    let ids: Vec<RunId> = line
        .split_whitespace()
        .map(|id| id.parse().unwrap())
        .collect();
    let [requeue, once, failing, gate_running, gate_queued] = ids[..] else {
        panic!("{line}");
    };

    let engine = recovery_builder(&dir.db(), false).build().unwrap();
    engine.start().await.unwrap();
    let api = engine.api();

    // `Running` with attempts left: back to `Queued`, its attempt interrupted and consumed.
    let r = finished(&api, requeue).await;
    assert_eq!(r.state, RunState::Succeeded);
    assert_eq!(r.attempt, 2);
    assert_eq!(r.attempts[0].outcome, Some(AttemptOutcome::Interrupted));
    assert!(r.attempts[0].consumed);
    assert_eq!(r.consumed_attempts, 2);
    // `Running` without attempts left: `Interrupted`.
    let r = finished(&api, once).await;
    assert_eq!(r.state, RunState::Interrupted);
    assert_eq!(r.attempts.len(), 1);
    // `Retrying`: back to `Queued`, its consumed attempts unchanged, no backoff replayed.
    let r = finished(&api, failing).await;
    assert_eq!(r.state, RunState::Succeeded);
    assert_eq!(r.attempt, 2);
    assert_eq!(r.attempts[0].outcome, Some(AttemptOutcome::Retryable));
    assert!(
        r.attempts
            .iter()
            .all(|a| a.outcome != Some(AttemptOutcome::Interrupted))
    );
    // `Queued`: started, no attempt consumed before.
    let r = finished(&api, gate_queued).await;
    assert_eq!((r.state, r.attempt), (RunState::Succeeded, 1));
    // The run holding the gate had a single attempt: `Interrupted`, which frees the gate.
    assert_eq!(
        finished(&api, gate_running).await.state,
        RunState::Interrupted
    );
}

// ---------------------------------------------------------------------------------------
// Queue order across a restart (ENGINE §4, §8.3)

fn order_builder(clock: &TestClock, store: Arc<dyn Store>, order: &Order) -> EngineBuilder {
    init_logs();
    Engine::builder()
        .name("order")
        .clock(clock.clone())
        .shared_store(store)
        .task(
            TaskSpec::new("work", order.clone())
                .policy(ExecutionPolicy::default().max_concurrent(1)),
        )
        .task(TaskSpec::new("hold", Block).policy(ExecutionPolicy::default().max_concurrent(1)))
        .task(
            TaskSpec::new("expiring", Block).policy(
                ExecutionPolicy::default()
                    .max_concurrent(1)
                    .queue_timeout(Duration::from_secs(30)),
            ),
        )
}

#[tokio::test(flavor = "multi_thread")]
async fn the_queue_order_and_queue_timeouts_survive_a_restart() {
    let dir = TempDir::new("order");
    let store: Arc<dyn Store> = Arc::new(SqliteStore::open(dir.db()).unwrap());
    let clock = TestClock::at_default();
    let t0 = clock.now();
    let first_order = Order::default();
    let first = order_builder(&clock, Arc::clone(&store), &first_order)
        .build()
        .unwrap();
    first.start().await.unwrap();
    let api = first.api();

    // `work` runs are held back by `not_before`, past by the restart.
    let at = |s: u64| SubmitOptions::new().not_before(plus(t0, s));
    let r1 = submit(&api, "work", at(40)).await;
    let r2 = submit(&api, "work", at(1)).await;
    let r3 = submit(&api, "work", at(20)).await;
    let r4 = submit(&api, "work", at(1)).await;
    let high = submit(&api, "work", at(50).priority(Priority::High)).await;
    // An `expiring` run waits behind a running one, past its queue timeout once restarted.
    let holder = submit(&api, "expiring", SubmitOptions::new()).await;
    until_state(&api, holder, RunState::Running).await;
    let expiring = submit(&api, "expiring", SubmitOptions::new()).await;
    api.shutdown(&cx(), ShutdownMode::Now).await.unwrap();
    first.stopped().await;
    assert!(first_order.0.lock().unwrap().is_empty());

    clock.advance(Duration::from_secs(60));
    let order = Order::default();
    let next = order_builder(&clock, store, &order).build().unwrap();
    next.start().await.unwrap();
    let api = next.api();
    for run in [r1, r2, r3, r4, high] {
        finished(&api, run).await;
    }
    // Priority first, then the eligibility times, ties by run id.
    assert_eq!(*order.0.lock().unwrap(), vec![high, r2, r4, r3, r1]);
    let r = finished(&api, expiring).await;
    assert_eq!(r.state, RunState::Cancelled);
    let cancellation = r.cancellation.unwrap();
    assert_eq!(cancellation.actor, "engine");
    assert_eq!(cancellation.reason.as_deref(), Some("queue timeout"));
}

// ---------------------------------------------------------------------------------------
// The lock, and stored runs and schedules of an unknown task (ENGINE §8.1)

#[tokio::test(flavor = "multi_thread")]
async fn one_engine_per_database_and_unknown_tasks_are_handled() {
    let dir = TempDir::new("unknown");
    let clock = TestClock::at_default();
    let store: Arc<dyn Store> = Arc::new(SqliteStore::open(dir.db()).unwrap());
    // A second engine cannot open the database.
    assert!(matches!(
        SqliteStore::open(dir.db()),
        Err(OpenError::StoreLocked { holder: Some(pid) }) if pid == std::process::id()
    ));

    init_logs();
    let first = Engine::builder()
        .name("unknown")
        .clock(clock.clone())
        .shared_store(Arc::clone(&store))
        .task(TaskSpec::new("gone", Ok_))
        .task(TaskSpec::new("kept", Ok_))
        .build()
        .unwrap();
    first.start().await.unwrap();
    let api = first.api();
    let later = SubmitOptions::new().not_before(plus(clock.now(), 3600));
    let run = submit(&api, "gone", later).await;
    let schedule = api
        .create_schedule(
            &cx(),
            ScheduleSpec::new(name("gone"), Trigger::every(Duration::from_secs(600))),
        )
        .await
        .unwrap()
        .summary
        .id;
    api.shutdown(&cx(), ShutdownMode::Now).await.unwrap();
    first.stopped().await;

    let next = Engine::builder()
        .name("unknown")
        .clock(clock.clone())
        .shared_store(store)
        .task(TaskSpec::new("kept", Ok_))
        .build()
        .unwrap();
    next.start().await.unwrap();
    let api = next.api();
    let r = api.get_run(&cx(), run).await.unwrap();
    assert_eq!(r.state, RunState::Failed);
    assert!(r.error.unwrap().contains("unknown task"));
    let s = api.get_schedule(&cx(), &schedule.into()).await.unwrap();
    assert_eq!(s.summary.state, ScheduleState::Invalid);
}

// ---------------------------------------------------------------------------------------
// Retention (ENGINE §8.4, §10)

#[tokio::test(flavor = "multi_thread")]
async fn retention_purges_runs_with_their_keys() {
    let dir = TempDir::new("retention");
    let clock = TestClock::at_default();
    init_logs();
    let engine = Engine::builder()
        .name("retention")
        .clock(clock.clone())
        .store(SqliteStore::open(dir.db()).unwrap())
        .retention(Duration::from_secs(3600), 1000)
        .task(TaskSpec::new("ok", Ok_))
        .task(TaskSpec::new("hold", Block))
        .build()
        .unwrap();
    engine.start().await.unwrap();
    let api = engine.api();
    let keyed = SubmitOptions::new().idempotency_key("nightly");
    let run = submit(&api, "ok", keyed.clone()).await;
    finished(&api, run).await;
    let active = submit(&api, "hold", SubmitOptions::new()).await;
    until_state(&api, active, RunState::Running).await;

    clock.advance(Duration::from_secs(2 * 3600));
    until("purged", || async {
        matches!(
            api.get_run(&cx(), run).await,
            Err(ApiError::NotFound { .. })
        )
    })
    .await;
    // An active run is never purged.
    assert_eq!(state_of(&api, active).await, RunState::Running);
    // Purged within 24 hours of its submission, the run took its key: a new run.
    let again = submit(&api, "ok", keyed).await;
    assert_ne!(again, run);
    finished(&api, again).await;
}
