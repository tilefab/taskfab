//! Store outages (ENGINE §13.3): held transitions, held logs, bounds and recovery.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers fail the test on any unexpected value"
)]

use std::future::Future;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use taskfab_api::{
    CallContext, EngineApi, EngineState, Event, EventFilter, EventKind, EventPayload, EventStream,
    LogLevel, PageRequest, RunId, RunState, StreamItem, SubmitOptions, TaskName,
};
use taskfab_core::testing::TestClock;
use taskfab_core::{
    Engine, EngineBuilder, EngineLayer, MemoryStore, Output, RunContext, TaskError, TaskHandler,
    TaskSpec,
};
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

/// Counts its starts, waits for a permit, logs `lines` lines and succeeds.
struct Gate {
    permits: Arc<Semaphore>,
    started: Arc<AtomicU32>,
}

#[async_trait]
impl TaskHandler for Gate {
    async fn run(&self, ctx: RunContext, p: Value) -> Result<Output, TaskError> {
        self.started.fetch_add(1, Ordering::SeqCst);
        tokio::select! {
            permit = self.permits.acquire() => permit.unwrap().forget(),
            () = ctx.cancelled() => return Err(TaskError::Cancelled),
        }
        for i in 1..=p["lines"].as_u64().unwrap_or(0) {
            tracing::info!("line {i}");
        }
        Ok(Output::summary("done"))
    }
}

struct Fixture {
    _engine: Engine,
    api: Arc<dyn EngineApi>,
    store: Arc<MemoryStore>,
    permits: Arc<Semaphore>,
    started: Arc<AtomicU32>,
}

async fn fixture(configure: impl FnOnce(EngineBuilder) -> EngineBuilder) -> Fixture {
    init_logs();
    let store = Arc::new(MemoryStore::new());
    let permits = Arc::new(Semaphore::new(0));
    let started = Arc::new(AtomicU32::new(0));
    let gate = Gate {
        permits: permits.clone(),
        started: started.clone(),
    };
    let builder = Engine::builder()
        .clock(TestClock::at_default())
        .shared_store(store.clone())
        .task(TaskSpec::new("gate", gate).params_schema_json(json!({
            "type": "object", "properties": { "lines": { "type": "integer" } }
        })));
    let engine = configure(builder).build().unwrap();
    engine.start().await.unwrap();
    let api = engine.api();
    Fixture {
        _engine: engine,
        api,
        store,
        permits,
        started,
    }
}

impl Fixture {
    async fn submit(&self, lines: u64) -> RunId {
        self.api
            .submit(
                &cx(),
                &TaskName::try_from("gate").unwrap(),
                json!({ "lines": lines }),
                SubmitOptions::new(),
            )
            .await
            .unwrap()
    }

    async fn state(&self, run: RunId) -> RunState {
        self.api.get_run(&cx(), run).await.unwrap().state
    }

    async fn engine_state(&self) -> EngineState {
        self.api.info(&cx()).await.unwrap().state
    }

    async fn subscribe(&self) -> EventStream {
        let snap = self.api.snapshot(&cx(), 0).await.unwrap();
        let filter = EventFilter::new()
            .kinds(EventKind::ALL)
            .min_log_level(LogLevel::Trace);
        self.api
            .subscribe(&cx(), snap.cursor, filter)
            .await
            .unwrap()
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

/// The events delivered so far (waiting `quiet` for each next one).
async fn drain(stream: &mut EventStream, quiet: Duration) -> Vec<Event> {
    let mut out = Vec::new();
    while let Ok(Some(item)) = tokio::time::timeout(
        quiet,
        std::future::poll_fn(|c| stream.as_mut().poll_next(c)),
    )
    .await
    {
        if let StreamItem::Event(e) = item.unwrap() {
            out.push(e);
        }
    }
    out
}

fn finished(events: &[Event], run: RunId) -> Option<usize> {
    events
        .iter()
        .position(|e| matches!(&e.payload, EventPayload::RunFinished { run: r, .. } if r.id == run))
}

#[tokio::test]
async fn held_transitions_are_published_in_order_once_the_store_returns() {
    let f = fixture(|b| b).await;
    let mut stream = f.subscribe().await;
    let a = f.submit(3).await;
    let b = f.submit(3).await;
    until("both running", || async {
        f.started.load(Ordering::SeqCst) == 2
    })
    .await;
    let before = drain(&mut stream, Duration::from_millis(20)).await;

    f.store.set_failing(true);
    f.permits.add_permits(1);
    until("degraded", || async {
        matches!(f.engine_state().await, EngineState::Degraded { .. })
    })
    .await;
    // One of the two ended: its end is held, so both still read as running.
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(f.state(a).await, RunState::Running);
    assert_eq!(f.state(b).await, RunState::Running);
    // A running run can be cancelled during the outage; a submission cannot be made.
    // The run still running can be cancelled during the outage; the one whose end is
    // held is no longer running, and cancelling it would write: `Unavailable`.
    let ca = f.api.cancel(&cx(), a, None).await.map_err(|e| e.code());
    let cb = f.api.cancel(&cx(), b, None).await.map_err(|e| e.code());
    let ran = match (ca, cb) {
        (Ok(()), Err("unavailable")) => b,
        (Err("unavailable"), Ok(())) => a,
        other => panic!("expected one cancel to succeed and one Unavailable: {other:?}"),
    };
    assert_eq!(
        f.api
            .submit(
                &cx(),
                &TaskName::try_from("gate").unwrap(),
                json!({}),
                SubmitOptions::new()
            )
            .await
            .map_err(|e| e.code()),
        Err("unavailable")
    );
    let during = drain(&mut stream, Duration::from_millis(30)).await;
    assert!(
        during
            .iter()
            .all(|e| !matches!(e.kind(), EventKind::RunFinished | EventKind::RunLog)),
        "a held transition or line was published: {during:?}"
    );

    f.store.set_failing(false);
    until("running again", || async {
        f.engine_state().await == EngineState::Running
    })
    .await;
    until("both finished", || async {
        f.state(a).await.is_terminal() && f.state(b).await.is_terminal()
    })
    .await;
    let after = drain(&mut stream, Duration::from_millis(30)).await;
    let mut all = before;
    all.extend(during);
    all.extend(after.iter().cloned());
    let mut prev = all[0].prev_seq;
    for e in &all {
        assert_eq!(e.prev_seq, prev, "events in seq order without gaps");
        prev = e.seq;
    }
    // The journal is written before the held lines.
    let ended = finished(&after, ran).unwrap();
    let first_log = after
        .iter()
        .position(|e| e.kind() == EventKind::RunLog)
        .unwrap();
    assert!(
        ended < first_log,
        "a line was published before the held end"
    );
    assert_eq!(f.state(ran).await, RunState::Succeeded);
    let logs = f
        .api
        .run_logs(&cx(), ran, 1, PageRequest::first())
        .await
        .unwrap();
    assert_eq!(logs.items.len(), 3);
}

#[tokio::test]
async fn held_lines_are_bounded_and_the_drop_is_recorded() {
    let f = fixture(|b| b.outage_logs(5, 1024 * 1024)).await;
    let run = f.submit(20).await;
    until("running", || async {
        f.started.load(Ordering::SeqCst) == 1
    })
    .await;
    f.store.set_failing(true);
    f.permits.add_permits(1);
    until("degraded", || async {
        matches!(f.engine_state().await, EngineState::Degraded { .. })
    })
    .await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    f.store.set_failing(false);
    until("finished", || async { f.state(run).await.is_terminal() }).await;
    until("running again", || async {
        f.engine_state().await == EngineState::Running
    })
    .await;
    let logs = f
        .api
        .run_logs(&cx(), run, 1, PageRequest::first())
        .await
        .unwrap();
    let messages: Vec<&str> = logs.items.iter().map(|r| r.message.as_str()).collect();
    assert_eq!(messages.len(), 6, "{messages:?}");
    assert_eq!(
        &messages[..5],
        ["line 1", "line 2", "line 3", "line 4", "line 5"]
    );
    assert_eq!(
        messages[5],
        "15 log lines dropped: the store was unavailable"
    );
}

#[tokio::test]
async fn a_full_journal_stops_new_starts_but_not_the_end_of_running_attempts() {
    for (journal, starts_during_outage) in [(1, false), (100, true)] {
        let f = fixture(|b| b.max_running(1).outage_journal(journal, 1024 * 1024)).await;
        let a = f.submit(0).await;
        until("a running", || async {
            f.started.load(Ordering::SeqCst) == 1
        })
        .await;
        let c = f.submit(0).await;
        f.store.set_failing(true);
        f.permits.add_permits(1);
        until("degraded", || async {
            matches!(f.engine_state().await, EngineState::Degraded { .. })
        })
        .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        let started = f.started.load(Ordering::SeqCst) == 2;
        assert_eq!(
            started, starts_during_outage,
            "journal of {journal}: did the queued run start during the outage?"
        );
        f.store.set_failing(false);
        f.permits.add_permits(1);
        until("both finished", || async {
            f.state(a).await == RunState::Succeeded && f.state(c).await == RunState::Succeeded
        })
        .await;
    }
}

#[tokio::test]
async fn the_journal_and_hold_settings_are_bounded() {
    let too_big = 2 * 1024 * 1024 * 1024;
    assert!(
        Engine::builder()
            .outage_journal(10, too_big)
            .build()
            .is_err()
    );
    assert!(Engine::builder().outage_logs(10, too_big).build().is_err());
}

#[tokio::test]
async fn a_failed_insert_gives_an_error_no_run_and_no_event() {
    let f = fixture(|b| b).await;
    let mut stream = f.subscribe().await;
    f.store.set_failing(true);
    let r = f
        .api
        .submit(
            &cx(),
            &TaskName::try_from("gate").unwrap(),
            json!({}),
            SubmitOptions::new(),
        )
        .await;
    assert_eq!(r.map_err(|e| e.code()), Err("unavailable"));
    f.store.set_failing(false);
    until("running again", || async {
        f.engine_state().await == EngineState::Running
    })
    .await;
    let runs = f
        .api
        .list_runs(&cx(), taskfab_api::RunFilter::new(), PageRequest::first())
        .await
        .unwrap();
    assert!(runs.items.is_empty());
    let events = drain(&mut stream, Duration::from_millis(30)).await;
    assert!(
        events.iter().all(|e| e.kind() == EventKind::EngineState),
        "{events:?}"
    );
}
