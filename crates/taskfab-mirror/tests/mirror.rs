//! Tests of the mirror's rules, over an in-process engine and over a scripted fake
//! `EngineApi`, with no network.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers fail the test on any unexpected value"
)]

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{Flaky, cx, engine_with, name, same_as, until};
use serde_json::{Value, json};
use taskfab_api::async_trait::async_trait;
use taskfab_api::jiff::Timestamp;
use taskfab_api::{
    ApiError, ApiResult, CallContext, Caller, Catalogue, Cursor, EngineApi, EngineInstance,
    EngineState, Event, EventFilter, EventKind, EventPayload, EventStream, Info, Limits, LogRecord,
    Origin, Page, PageRequest, Priority, Run, RunFilter, RunId, RunState, RunSummary, Schedule,
    ScheduleRef, ScheduleSpec, ScheduleSummary, ScheduleUpdate, ShutdownMode, Snapshot, StreamItem,
    SubmitOptions, TaskName, TriggerOutcome,
};
use taskfab_mirror::{
    ConnectionError, ConnectionErrorKind, ConnectionState, Mirror, MirrorChange, MirrorChanges,
    MirrorOptions,
};
use tokio::sync::{Semaphore, mpsc, watch};
use tokio_stream::wrappers::UnboundedReceiverStream;

/// Collects the changes received so far.
fn drain(changes: &mut MirrorChanges) -> Vec<MirrorChange> {
    let mut out = Vec::new();
    while let Some(change) = changes.try_recv() {
        out.push(change);
    }
    out
}

fn count(changes: &[MirrorChange], f: impl Fn(&MirrorChange) -> bool) -> usize {
    changes.iter().filter(|c| f(c)).count()
}

async fn until_same(mirror: &Mirror, api: &Arc<dyn EngineApi>) {
    let mut last = String::new();
    let reached = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let snapshot = api.snapshot(&cx(), 200).await.unwrap();
            let state = mirror.state();
            match same_as(&state, &snapshot) {
                Ok(()) if !state.stale => return,
                Ok(()) => last = "stale".to_owned(),
                Err(e) => last = e,
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert!(
        reached.is_ok(),
        "the mirror never matched a snapshot: {last}"
    );
}

// ---------------------------------------------------------------------------------------
// Over an in-process engine

#[tokio::test]
async fn follows_runs_and_schedules() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine_with(&gate, |b| b);
    engine.start().await.unwrap();
    let api = engine.api();
    let mirror = Mirror::new(api.clone(), MirrorOptions::default());
    let mut changes = mirror.subscribe();
    mirror.live().await;
    let state = mirror.state();
    assert!(!state.stale);
    assert!(state.as_of.is_some());
    assert_eq!(state.catalogue.as_ref().unwrap().tasks.len(), 3);
    assert!(state.schedule_named("hourly").is_some());
    // A run over its whole life, a failed one, and one held running with its progress.
    let ok = api
        .submit(&cx(), &name("ok"), json!({}), SubmitOptions::default())
        .await
        .unwrap();
    let failed = api
        .submit(&cx(), &name("fail"), json!({}), SubmitOptions::default())
        .await
        .unwrap();
    let held = api
        .submit(&cx(), &name("hold"), json!({}), SubmitOptions::default())
        .await
        .unwrap();
    until("progress mirrored", || {
        let mirror = mirror.clone();
        async move {
            mirror
                .state()
                .active_runs
                .get(&held)
                .and_then(|r| r.progress.as_ref())
                .is_some_and(|p| p.message.as_deref() == Some("halfway"))
        }
    })
    .await;
    api.wait(&cx(), ok, Duration::from_secs(10)).await.unwrap();
    api.wait(&cx(), failed, Duration::from_secs(10))
        .await
        .unwrap();
    let hourly = ScheduleRef::from(taskfab_api::ScheduleName::try_from("hourly").unwrap());
    api.resume_schedule(&cx(), &hourly).await.unwrap();
    until_same(&mirror, &api).await;
    let state = mirror.state();
    assert_eq!(state.run(ok).unwrap().state, RunState::Succeeded);
    assert_eq!(state.run(failed).unwrap().state, RunState::Failed);
    assert_eq!(state.run(held).unwrap().state, RunState::Running);
    assert!(state.schedule_named("hourly").unwrap().enabled);
    let seen = drain(&mut changes);
    assert_eq!(count(&seen, |c| matches!(c, MirrorChange::Resynced)), 1);
    assert!(count(&seen, |c| matches!(c, MirrorChange::Event(_))) >= 7);
    gate.add_permits(1);
    api.wait(&cx(), held, Duration::from_secs(10))
        .await
        .unwrap();
    until_same(&mirror, &api).await;
    assert_eq!(mirror.state().run(held).unwrap().state, RunState::Succeeded);
    assert!(mirror.state().active_runs.is_empty());
}

#[tokio::test]
async fn a_filter_leaves_holes_that_are_not_losses() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine_with(&gate, |b| b);
    engine.start().await.unwrap();
    let api = engine.api();
    let flaky = Flaky::new(api.clone());
    // Only the runs of `ok`: those of `fail` leave holes in `seq`.
    let mirror = Mirror::new(
        flaky.clone(),
        MirrorOptions::default().filter(EventFilter::default().tasks([name("ok")])),
    );
    mirror.live().await;
    let mut changes = mirror.subscribe();
    for task in ["ok", "fail", "fail", "ok", "fail"] {
        let run = api
            .submit(&cx(), &name(task), json!({}), SubmitOptions::default())
            .await
            .unwrap();
        api.wait(&cx(), run, Duration::from_secs(10)).await.unwrap();
    }
    until("the last event seen", || {
        let mirror = mirror.clone();
        let api = api.clone();
        async move {
            let snapshot = api.snapshot(&cx(), 0).await.unwrap();
            mirror.state().cursor == Some(snapshot.cursor)
        }
    })
    .await;
    let seen = drain(&mut changes);
    assert_eq!(
        count(&seen, |c| matches!(
            c,
            MirrorChange::Stale | MirrorChange::Resynced
        )),
        0,
        "a filtered hole was taken for a loss: {seen:?}"
    );
    assert_eq!(flaky.subscription_count(), 1);
    let state = mirror.state();
    assert_eq!(state.finished_runs.len(), 2);
    assert!(state.finished_runs.iter().all(|r| r.task.as_str() == "ok"));
}

#[tokio::test]
async fn a_broken_stream_resubscribes_from_the_cursor() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine_with(&gate, |b| b);
    engine.start().await.unwrap();
    let api = engine.api();
    let flaky = Flaky::new(api.clone());
    let mirror = Mirror::new(flaky.clone(), MirrorOptions::default());
    mirror.live().await;
    let mut changes = mirror.subscribe();
    let run = api
        .submit(&cx(), &name("ok"), json!({}), SubmitOptions::default())
        .await
        .unwrap();
    api.wait(&cx(), run, Duration::from_secs(10)).await.unwrap();
    until_same(&mirror, &api).await;
    let cursor = mirror.state().cursor.unwrap();
    flaky.break_streams();
    until("resubscribed", || {
        let flaky = flaky.clone();
        async move { flaky.subscription_count() == 2 }
    })
    .await;
    assert_eq!(flaky.subscriptions.lock().unwrap()[1], cursor);
    // Changes made while it was away are replayed, without a new snapshot.
    let run = api
        .submit(&cx(), &name("fail"), json!({}), SubmitOptions::default())
        .await
        .unwrap();
    api.wait(&cx(), run, Duration::from_secs(10)).await.unwrap();
    until_same(&mirror, &api).await;
    let seen = drain(&mut changes);
    assert_eq!(count(&seen, |c| matches!(c, MirrorChange::Stale)), 1);
    assert_eq!(count(&seen, |c| matches!(c, MirrorChange::Live)), 1);
    assert_eq!(count(&seen, |c| matches!(c, MirrorChange::Resynced)), 0);
}

#[tokio::test]
async fn a_wrapped_ring_buffer_gives_a_resync() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine_with(&gate, |b| b.event_buffer(4));
    engine.start().await.unwrap();
    let api = engine.api();
    let flaky = Flaky::new(api.clone());
    let mirror = Mirror::new(flaky.clone(), MirrorOptions::default());
    mirror.live().await;
    let mut changes = mirror.subscribe();
    // Away while more events than the ring holds are published.
    flaky.hold(true);
    for _ in 0..4 {
        let run = api
            .submit(&cx(), &name("ok"), json!({}), SubmitOptions::default())
            .await
            .unwrap();
        api.wait(&cx(), run, Duration::from_secs(10)).await.unwrap();
    }
    flaky.break_streams();
    flaky.hold(false);
    until_same(&mirror, &api).await;
    let seen = drain(&mut changes);
    assert_eq!(
        count(&seen, |c| matches!(c, MirrorChange::Resynced)),
        1,
        "{seen:?}"
    );
    assert_eq!(mirror.state().finished_runs.len(), 4);
}

#[tokio::test]
async fn a_queue_overflow_is_recovered() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine_with(&gate, |b| {
        b.subscriber_queue(2, 1024 * 1024).event_buffer(4)
    });
    engine.start().await.unwrap();
    let api = engine.api();
    let flaky = Flaky::new(api.clone());
    let mirror = Mirror::new(flaky.clone(), MirrorOptions::default());
    mirror.live().await;
    let mut changes = mirror.subscribe();
    // A slow reader: the engine's queue for it overflows and ends with `Lagged`.
    flaky.hold(true);
    for _ in 0..3 {
        let run = api
            .submit(&cx(), &name("ok"), json!({}), SubmitOptions::default())
            .await
            .unwrap();
        api.wait(&cx(), run, Duration::from_secs(10)).await.unwrap();
    }
    flaky.hold(false);
    until_same(&mirror, &api).await;
    let seen = drain(&mut changes);
    assert!(flaky.subscription_count() >= 2);
    assert_eq!(
        count(&seen, |c| matches!(c, MirrorChange::Resynced)),
        1,
        "{seen:?}"
    );
}

#[tokio::test]
async fn ends_when_the_engine_stops() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine_with(&gate, |b| b);
    engine.start().await.unwrap();
    let api = engine.api();
    let mirror = Mirror::new(api.clone(), MirrorOptions::default());
    mirror.live().await;
    let mut changes = mirror.subscribe();
    api.shutdown(&cx(), ShutdownMode::Now).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), mirror.ended())
        .await
        .expect("the mirror did not end");
    let state = mirror.state();
    assert_eq!(state.info.as_ref().unwrap().state, EngineState::Stopped);
    assert!(state.stale);
    let seen = drain(&mut changes);
    assert_eq!(
        count(&seen, |c| matches!(c, MirrorChange::EngineStopped)),
        1
    );
    assert!(changes.recv().await.is_none());
}

#[tokio::test]
async fn waits_for_an_engine_not_started_yet() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine_with(&gate, |b| b);
    let mirror = Mirror::new(engine.api(), MirrorOptions::default());
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(mirror.state().stale);
    assert!(mirror.state().info.is_none());
    engine.start().await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), mirror.live())
        .await
        .expect("the mirror never synchronized");
}

#[tokio::test]
async fn a_slow_ui_gets_lagged() {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine_with(&gate, |b| b);
    engine.start().await.unwrap();
    let api = engine.api();
    let mirror = Mirror::new(api.clone(), MirrorOptions::default().changes_capacity(2));
    mirror.live().await;
    let mut changes = mirror.subscribe();
    for _ in 0..3 {
        let run = api
            .submit(&cx(), &name("ok"), json!({}), SubmitOptions::default())
            .await
            .unwrap();
        api.wait(&cx(), run, Duration::from_secs(10)).await.unwrap();
    }
    until_same(&mirror, &api).await;
    assert!(matches!(
        changes.recv().await,
        Some(MirrorChange::Lagged { missed }) if missed > 0
    ));
    // The state is always complete.
    assert_eq!(mirror.state().finished_runs.len(), 3);
}

// ---------------------------------------------------------------------------------------
// Over a scripted fake

type Sender = mpsc::UnboundedSender<Result<StreamItem, ApiError>>;

#[derive(Default)]
struct Script {
    snapshot: Option<Snapshot>,
    catalogue_version: String,
    resync_required: bool,
    subscriptions: Vec<(Cursor, Sender)>,
    snapshots: usize,
    catalogues: usize,
}

#[derive(Default)]
struct Fake(Mutex<Script>);

impl Fake {
    fn script<R>(&self, f: impl FnOnce(&mut Script) -> R) -> R {
        f(&mut self.0.lock().unwrap())
    }

    fn sender(&self, n: usize) -> Sender {
        self.script(|s| s.subscriptions[n].1.clone())
    }

    fn subscriptions(&self) -> usize {
        self.script(|s| s.subscriptions.len())
    }
}

fn info(instance: EngineInstance, catalogue_version: &str) -> Info {
    Info::new(
        "fake",
        "0.0.0",
        instance,
        EngineState::Running,
        catalogue_version,
        Limits::new(1024, 100, 200, 100, 100),
        Vec::new(),
        Caller::new("tester", Vec::new()),
    )
}

fn snapshot(instance: EngineInstance, seq: u64, catalogue_version: &str) -> Snapshot {
    Snapshot::new(
        info(instance, catalogue_version),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Cursor::new(instance, seq),
    )
}

fn queued(task: &str) -> RunSummary {
    Run::queued(
        RunId::generate(),
        name(task),
        json!({}),
        "tester",
        Origin::Request,
        Priority::Normal,
        Timestamp::now(),
    )
    .summary()
}

fn event(instance: EngineInstance, seq: u64, prev_seq: u64, run: RunSummary) -> StreamItem {
    StreamItem::Event(Event::new(
        instance,
        seq,
        prev_seq,
        Timestamp::now(),
        EventPayload::RunQueued { run },
    ))
}

fn unavailable() -> ApiError {
    ApiError::unavailable("not scripted")
}

#[async_trait]
impl EngineApi for Fake {
    async fn info(&self, _: &CallContext) -> ApiResult<Info> {
        self.script(|s| s.snapshot.as_ref().map(|s| s.info.clone()))
            .ok_or_else(unavailable)
    }
    async fn catalogue(&self, _: &CallContext) -> ApiResult<Catalogue> {
        Ok(self.script(|s| {
            s.catalogues += 1;
            Catalogue::new(s.catalogue_version.clone(), Vec::new())
        }))
    }
    async fn submit(
        &self,
        _: &CallContext,
        _: &TaskName,
        _: Value,
        _: SubmitOptions,
    ) -> ApiResult<RunId> {
        Err(unavailable())
    }
    async fn cancel(&self, _: &CallContext, _: RunId, _: Option<String>) -> ApiResult<()> {
        Err(unavailable())
    }
    async fn get_run(&self, _: &CallContext, _: RunId) -> ApiResult<Run> {
        Err(unavailable())
    }
    async fn list_runs(
        &self,
        _: &CallContext,
        _: RunFilter,
        _: PageRequest,
    ) -> ApiResult<Page<RunSummary>> {
        Err(unavailable())
    }
    async fn run_logs(
        &self,
        _: &CallContext,
        _: RunId,
        _: u32,
        _: PageRequest,
    ) -> ApiResult<Page<LogRecord>> {
        Err(unavailable())
    }
    async fn wait(&self, _: &CallContext, _: RunId, _: Duration) -> ApiResult<Run> {
        Err(unavailable())
    }
    async fn list_schedules(&self, _: &CallContext) -> ApiResult<Vec<ScheduleSummary>> {
        Err(unavailable())
    }
    async fn get_schedule(&self, _: &CallContext, _: &ScheduleRef) -> ApiResult<Schedule> {
        Err(unavailable())
    }
    async fn create_schedule(&self, _: &CallContext, _: ScheduleSpec) -> ApiResult<Schedule> {
        Err(unavailable())
    }
    async fn update_schedule(
        &self,
        _: &CallContext,
        _: &ScheduleRef,
        _: ScheduleUpdate,
    ) -> ApiResult<Schedule> {
        Err(unavailable())
    }
    async fn delete_schedule(&self, _: &CallContext, _: &ScheduleRef) -> ApiResult<()> {
        Err(unavailable())
    }
    async fn pause_schedule(&self, _: &CallContext, _: &ScheduleRef) -> ApiResult<Schedule> {
        Err(unavailable())
    }
    async fn resume_schedule(&self, _: &CallContext, _: &ScheduleRef) -> ApiResult<Schedule> {
        Err(unavailable())
    }
    async fn trigger_schedule(
        &self,
        _: &CallContext,
        _: &ScheduleRef,
    ) -> ApiResult<TriggerOutcome> {
        Err(unavailable())
    }
    async fn snapshot(&self, _: &CallContext, _: u32) -> ApiResult<Snapshot> {
        self.script(|s| {
            s.snapshots += 1;
            s.snapshot.clone()
        })
        .ok_or_else(unavailable)
    }
    async fn subscribe(
        &self,
        _: &CallContext,
        from: Cursor,
        _: EventFilter,
    ) -> ApiResult<EventStream> {
        self.script(|s| {
            if std::mem::take(&mut s.resync_required) {
                return Err(ApiError::ResyncRequired);
            }
            let (tx, rx) = mpsc::unbounded_channel();
            s.subscriptions.push((from, tx));
            Ok(Box::pin(UnboundedReceiverStream::new(rx)) as EventStream)
        })
    }
    async fn shutdown(&self, _: &CallContext, _: ShutdownMode) -> ApiResult<()> {
        Err(unavailable())
    }
}

/// A fake engine at `seq` 10, and a mirror of it, synchronized.
async fn fake_mirror(options: MirrorOptions) -> (Arc<Fake>, EngineInstance, Mirror, MirrorChanges) {
    let fake = Arc::new(Fake::default());
    let instance = EngineInstance::generate();
    fake.script(|s| {
        s.snapshot = Some(snapshot(instance, 10, "v1"));
        s.catalogue_version = "v1".to_owned();
    });
    let mirror = Mirror::new(fake.clone(), options);
    let mut changes = mirror.subscribe();
    until("subscribed", || {
        let fake = fake.clone();
        async move { fake.subscriptions() == 1 }
    })
    .await;
    // Only the changes after the first synchronization count.
    drain(&mut changes);
    (fake, instance, mirror, changes)
}

#[tokio::test]
async fn applies_in_order_and_ignores_what_it_has_seen() {
    let (fake, instance, mirror, mut changes) = fake_mirror(MirrorOptions::default()).await;
    let tx = fake.sender(0);
    let (a, b) = (queued("a"), queued("b"));
    tx.send(Ok(event(instance, 11, 10, a.clone()))).unwrap();
    // A repeated event is ignored.
    tx.send(Ok(event(instance, 11, 10, b.clone()))).unwrap();
    // A hole that `prev_seq` accounts for is not a loss.
    tx.send(Ok(event(instance, 14, 11, b.clone()))).unwrap();
    // A heartbeat advances the cursor.
    tx.send(Ok(StreamItem::Heartbeat {
        seq: 20,
        prev_seq: 14,
    }))
    .unwrap();
    until("heartbeat applied", || {
        let mirror = mirror.clone();
        async move { mirror.state().cursor.map(|c| c.seq) == Some(20) }
    })
    .await;
    let state = mirror.state();
    assert_eq!(state.active_runs.len(), 2);
    assert_eq!(state.active_runs[&a.id], a);
    assert_eq!(fake.subscriptions(), 1);
    let seen = drain(&mut changes);
    assert_eq!(count(&seen, |c| matches!(c, MirrorChange::Event(_))), 2);
}

#[tokio::test]
async fn a_real_loss_resubscribes_from_the_last_applied() {
    let (fake, instance, mirror, _changes) = fake_mirror(MirrorOptions::default()).await;
    let tx = fake.sender(0);
    tx.send(Ok(event(instance, 11, 10, queued("a")))).unwrap();
    // 12 was delivered on this subscription but never arrived: a loss.
    tx.send(Ok(event(instance, 13, 12, queued("b")))).unwrap();
    until("resubscribed", || {
        let fake = fake.clone();
        async move { fake.subscriptions() == 2 }
    })
    .await;
    assert_eq!(
        fake.script(|s| s.subscriptions[1].0),
        Cursor::new(instance, 11)
    );
    assert_eq!(mirror.state().active_runs.len(), 1);
    // The same holds for a heartbeat, and for `Lagged`.
    fake.sender(1)
        .send(Ok(StreamItem::Heartbeat {
            seq: 15,
            prev_seq: 12,
        }))
        .unwrap();
    until("resubscribed after a heartbeat", || {
        let fake = fake.clone();
        async move { fake.subscriptions() == 3 }
    })
    .await;
    fake.sender(2)
        .send(Ok(StreamItem::Lagged {
            missed_from_seq: 12,
        }))
        .unwrap();
    until("resubscribed after Lagged", || {
        let fake = fake.clone();
        async move { fake.subscriptions() == 4 }
    })
    .await;
    assert_eq!(fake.script(|s| s.snapshots), 1);
}

#[tokio::test]
async fn resync_required_takes_a_new_snapshot() {
    let (fake, instance, mirror, mut changes) = fake_mirror(MirrorOptions::default()).await;
    let run = queued("a");
    fake.script(|s| {
        let mut snap = snapshot(instance, 40, "v1");
        snap.active_runs.push(run.clone());
        s.snapshot = Some(snap);
        s.resync_required = true;
    });
    fake.sender(0)
        .send(Ok(StreamItem::Lagged {
            missed_from_seq: 11,
        }))
        .unwrap();
    until("resubscribed after the resync", || {
        let fake = fake.clone();
        async move { fake.subscriptions() == 2 }
    })
    .await;
    assert_eq!(
        fake.script(|s| s.subscriptions[1].0),
        Cursor::new(instance, 40)
    );
    assert!(mirror.state().active_runs.contains_key(&run.id));
    let seen = drain(&mut changes);
    assert_eq!(count(&seen, |c| matches!(c, MirrorChange::Resynced)), 1);
    // The catalogue did not change: it was read once.
    assert_eq!(fake.script(|s| s.catalogues), 1);
}

#[tokio::test]
async fn a_new_instance_is_an_engine_restart() {
    let (fake, _, mirror, mut changes) = fake_mirror(MirrorOptions::default()).await;
    let restarted = EngineInstance::generate();
    fake.script(|s| s.snapshot = Some(snapshot(restarted, 3, "v1")));
    // An event of another instance on the stream.
    fake.sender(0)
        .send(Ok(event(restarted, 3, 2, queued("a"))))
        .unwrap();
    until("resubscribed", || {
        let fake = fake.clone();
        async move { fake.subscriptions() == 2 }
    })
    .await;
    assert_eq!(mirror.state().info.as_ref().unwrap().instance, restarted);
    let seen = drain(&mut changes);
    assert_eq!(
        count(&seen, |c| matches!(c, MirrorChange::EngineRestarted)),
        1
    );
    assert_eq!(count(&seen, |c| matches!(c, MirrorChange::Resynced)), 0);
}

#[tokio::test]
async fn a_new_catalogue_version_is_fetched_and_signalled() {
    let (fake, instance, mirror, mut changes) = fake_mirror(MirrorOptions::default()).await;
    assert_eq!(mirror.state().catalogue.as_ref().unwrap().version, "v1");
    fake.script(|s| {
        s.snapshot = Some(snapshot(instance, 12, "v2"));
        s.catalogue_version = "v2".to_owned();
        s.resync_required = true;
    });
    fake.sender(0)
        .send(Ok(StreamItem::Lagged {
            missed_from_seq: 11,
        }))
        .unwrap();
    until("resubscribed", || {
        let fake = fake.clone();
        async move { fake.subscriptions() == 2 }
    })
    .await;
    assert_eq!(mirror.state().catalogue.as_ref().unwrap().version, "v2");
    let seen = drain(&mut changes);
    assert_eq!(count(&seen, |c| matches!(c, MirrorChange::Catalogue)), 1);
    assert_eq!(fake.script(|s| s.catalogues), 2);
}

#[tokio::test]
async fn a_disconnection_is_never_silent() {
    let fake = Arc::new(Fake::default());
    let instance = EngineInstance::generate();
    fake.script(|s| {
        s.snapshot = Some(snapshot(instance, 10, "v1"));
        s.catalogue_version = "v1".to_owned();
    });
    let connection = watch::Sender::new(ConnectionState::Connected {
        info: info(instance, "v1"),
    });
    let mirror = Mirror::new(
        fake.clone(),
        MirrorOptions::default().connection(connection.subscribe()),
    );
    let mut changes = mirror.subscribe();
    mirror.live().await;
    let as_of = mirror.state().as_of.unwrap();
    // The connection is lost: the stream breaks and the state is marked stale.
    connection.send_replace(ConnectionState::Reconnecting {
        attempt: 1,
        next_in: Duration::from_millis(500),
        last_error: ConnectionError::new(ConnectionErrorKind::Other, "connection reset"),
    });
    fake.sender(0)
        .send(Err(ApiError::unavailable("connection lost")))
        .unwrap();
    until("stale", || {
        let mirror = mirror.clone();
        async move { mirror.state().stale }
    })
    .await;
    let state = mirror.state();
    assert!(matches!(
        state.connection,
        Some(ConnectionState::Reconnecting { attempt: 1, .. })
    ));
    assert_eq!(state.as_of, Some(as_of), "the stale state keeps its time");
    // Reconnected to the same engine: it resubscribes from its cursor.
    connection.send_replace(ConnectionState::Connected {
        info: info(instance, "v1"),
    });
    tokio::time::timeout(Duration::from_secs(10), mirror.live())
        .await
        .expect("the mirror did not come back");
    until("resubscribed", || {
        let fake = fake.clone();
        async move { fake.subscriptions() == 2 }
    })
    .await;
    assert_eq!(
        fake.script(|s| s.subscriptions[1].0),
        Cursor::new(instance, 10)
    );
    assert!(mirror.state().connection.as_ref().unwrap().is_connected());
    let seen = drain(&mut changes);
    assert!(count(&seen, |c| matches!(c, MirrorChange::Connection(_))) >= 2);
    assert!(count(&seen, |c| matches!(c, MirrorChange::Stale)) >= 1);
    // A failure is shown as it is, and the state stays stale.
    connection.send_replace(ConnectionState::Failed {
        error: ConnectionError::new(ConnectionErrorKind::Unauthenticated, "token refused"),
    });
    until("failed and stale", || {
        let mirror = mirror.clone();
        async move {
            let state = mirror.state();
            state.stale && matches!(state.connection, Some(ConnectionState::Failed { .. }))
        }
    })
    .await;
    // A connection to another instance resynchronizes.
    let restarted = EngineInstance::generate();
    fake.script(|s| {
        s.snapshot = Some(snapshot(restarted, 1, "v1"));
        s.resync_required = true;
    });
    connection.send_replace(ConnectionState::Connected {
        info: info(restarted, "v1"),
    });
    until("resynchronized", || {
        let mirror = mirror.clone();
        async move {
            mirror
                .state()
                .info
                .as_ref()
                .is_some_and(|i| i.instance == restarted)
        }
    })
    .await;
    let seen = drain(&mut changes);
    assert_eq!(
        count(&seen, |c| matches!(c, MirrorChange::EngineRestarted)),
        1
    );
}

#[tokio::test]
async fn logs_are_not_mirrored() {
    let (fake, instance, mirror, _changes) = fake_mirror(
        MirrorOptions::default()
            .filter(EventFilter::default().kinds([EventKind::RunQueued, EventKind::RunLog])),
    )
    .await;
    let run = queued("a");
    let tx = fake.sender(0);
    tx.send(Ok(event(instance, 11, 10, run.clone()))).unwrap();
    tx.send(Ok(StreamItem::Event(Event::new(
        instance,
        12,
        11,
        Timestamp::now(),
        EventPayload::RunLog {
            run_id: run.id,
            record: LogRecord::new(
                1,
                1,
                taskfab_api::LogLevel::Warn,
                "t",
                "a line",
                Vec::new(),
                Timestamp::now(),
            ),
        },
    ))))
    .unwrap();
    until("both applied", || {
        let mirror = mirror.clone();
        async move { mirror.state().cursor.map(|c| c.seq) == Some(12) }
    })
    .await;
    assert_eq!(mirror.state().active_runs[&run.id], run);
}

#[tokio::test]
async fn finished_runs_are_bounded() {
    let (fake, instance, mirror, _changes) =
        fake_mirror(MirrorOptions::default().finished_runs(2)).await;
    let tx = fake.sender(0);
    for i in 0..5u64 {
        let mut run = queued("a");
        run.state = RunState::Succeeded;
        tx.send(Ok(StreamItem::Event(Event::new(
            instance,
            11 + i,
            10 + i,
            Timestamp::now(),
            EventPayload::RunFinished {
                state: RunState::Succeeded,
                output_summary: None,
                error: None,
                run,
            },
        ))))
        .unwrap();
    }
    until("all applied", || {
        let mirror = mirror.clone();
        async move { mirror.state().cursor.map(|c| c.seq) == Some(15) }
    })
    .await;
    assert_eq!(mirror.state().finished_runs.len(), 2);
}
