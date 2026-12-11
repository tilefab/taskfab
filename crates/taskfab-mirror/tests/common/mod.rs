//! Helpers shared by the mirror's tests: an in-process engine, a wrapper that breaks or
//! holds subscriptions, and the comparison with a fresh snapshot.

#![allow(
    dead_code,
    unreachable_pub,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers fail the test on any unexpected value"
)]

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::Value;
use taskfab_api::async_trait::async_trait;
use taskfab_api::{
    ApiResult, CallContext, Catalogue, Cursor, EngineApi, EventFilter, EventStream, Info,
    LogRecord, Page, PageRequest, Run, RunFilter, RunId, RunSummary, Schedule, ScheduleRef,
    ScheduleSpec, ScheduleSummary, ScheduleUpdate, ShutdownMode, Snapshot, SubmitOptions, TaskName,
    TriggerOutcome,
};
use taskfab_core::{Engine, Output, RunContext, TaskError, TaskHandler, TaskSpec};
use taskfab_mirror::MirrorState;
use tokio::sync::{Semaphore, mpsc, watch};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::UnboundedReceiverStream;

pub fn cx() -> CallContext {
    CallContext::local("tester").unwrap()
}

pub fn name(s: &str) -> TaskName {
    TaskName::try_from(s).unwrap()
}

/// Waits (in real time, at most 10 s) until `f` is true.
pub async fn until<F, Fut>(what: &str, mut f: F)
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

/// Succeeds at once.
pub struct Succeed;
#[async_trait]
impl TaskHandler for Succeed {
    async fn run(&self, _: RunContext, _: Value) -> Result<Output, TaskError> {
        Ok(Output::summary("done"))
    }
}

/// Fails at once, permanently.
pub struct Fail;
#[async_trait]
impl TaskHandler for Fail {
    async fn run(&self, _: RunContext, _: Value) -> Result<Output, TaskError> {
        Err(TaskError::permanent("failed on purpose"))
    }
}

/// Reports progress, then holds until a permit is released or the run is cancelled.
pub struct Hold(pub Arc<Semaphore>);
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

/// An engine with the tasks `ok`, `fail` and `hold`, and a disabled code schedule `hourly`.
pub fn engine_with(
    gate: &Arc<Semaphore>,
    configure: impl FnOnce(taskfab_core::EngineBuilder) -> taskfab_core::EngineBuilder,
) -> Engine {
    let builder = Engine::builder()
        .name("mirrored")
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
        .heartbeat(Duration::from_millis(20))
        // More than the runs a test starts: the default (CPUs × 2) would leave a run
        // queued behind held ones on a small machine, and the engine never quiet.
        .max_running(64);
    configure(builder).build().unwrap()
}

/// Strips what a mirror may hold differently from a snapshot: the last progress of
/// active runs, which is not replayed.
fn without_progress(runs: impl IntoIterator<Item = RunSummary>) -> Vec<RunSummary> {
    runs.into_iter()
        .map(|mut r| {
            r.progress = None;
            r
        })
        .collect()
}

/// Whether the mirror's state equals `snapshot`, except the last progress of active runs.
pub fn same_as(state: &MirrorState, snapshot: &Snapshot) -> Result<(), String> {
    let info = state.info.as_ref().ok_or("no info")?;
    if info.instance != snapshot.info.instance || info.state != snapshot.info.state {
        return Err(format!(
            "info differs: {:?} / {:?}",
            info.state, snapshot.info.state
        ));
    }
    let mine = without_progress(state.active_runs.values().cloned());
    let theirs = without_progress(snapshot.active_runs.iter().cloned());
    if mine != theirs {
        return Err(format!("active runs differ:\n{mine:#?}\n{theirs:#?}"));
    }
    let mine: Vec<&RunSummary> = state.finished_runs.iter().collect();
    let theirs: Vec<&RunSummary> = snapshot.finished_runs.iter().collect();
    if mine != theirs {
        return Err(format!("finished runs differ:\n{mine:#?}\n{theirs:#?}"));
    }
    let mine: Vec<&ScheduleSummary> = state.schedules.values().collect();
    let mut theirs: Vec<&ScheduleSummary> = snapshot.schedules.iter().collect();
    theirs.sort_by_key(|s| s.id);
    if mine != theirs {
        return Err(format!("schedules differ:\n{mine:#?}\n{theirs:#?}"));
    }
    Ok(())
}

/// An `EngineApi` in front of another, whose subscriptions a test can break (as a lost
/// connection would) or hold (as a slow reader would).
pub struct Flaky {
    inner: Arc<dyn EngineApi>,
    breaks: watch::Sender<u64>,
    held: Arc<AtomicBool>,
    pub subscriptions: Mutex<Vec<Cursor>>,
}

impl Flaky {
    pub fn new(inner: Arc<dyn EngineApi>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            breaks: watch::Sender::new(0),
            held: Arc::new(AtomicBool::new(false)),
            subscriptions: Mutex::new(Vec::new()),
        })
    }

    /// Breaks every open subscription with `Unavailable`.
    pub fn break_streams(&self) {
        self.breaks.send_modify(|n| *n += 1);
    }

    /// Stops or resumes reading the engine's subscriptions.
    pub fn hold(&self, held: bool) {
        self.held.store(held, Ordering::SeqCst);
    }

    pub fn subscription_count(&self) -> usize {
        self.subscriptions.lock().unwrap().len()
    }
}

#[async_trait]
impl EngineApi for Flaky {
    async fn info(&self, cx: &CallContext) -> ApiResult<Info> {
        self.inner.info(cx).await
    }
    async fn catalogue(&self, cx: &CallContext) -> ApiResult<Catalogue> {
        self.inner.catalogue(cx).await
    }
    async fn submit(
        &self,
        cx: &CallContext,
        task: &TaskName,
        params: Value,
        options: SubmitOptions,
    ) -> ApiResult<RunId> {
        self.inner.submit(cx, task, params, options).await
    }
    async fn cancel(&self, cx: &CallContext, run: RunId, reason: Option<String>) -> ApiResult<()> {
        self.inner.cancel(cx, run, reason).await
    }
    async fn get_run(&self, cx: &CallContext, run: RunId) -> ApiResult<Run> {
        self.inner.get_run(cx, run).await
    }
    async fn list_runs(
        &self,
        cx: &CallContext,
        filter: RunFilter,
        page: PageRequest,
    ) -> ApiResult<Page<RunSummary>> {
        self.inner.list_runs(cx, filter, page).await
    }
    async fn run_logs(
        &self,
        cx: &CallContext,
        run: RunId,
        attempt: u32,
        page: PageRequest,
    ) -> ApiResult<Page<LogRecord>> {
        self.inner.run_logs(cx, run, attempt, page).await
    }
    async fn wait(&self, cx: &CallContext, run: RunId, timeout: Duration) -> ApiResult<Run> {
        self.inner.wait(cx, run, timeout).await
    }
    async fn list_schedules(&self, cx: &CallContext) -> ApiResult<Vec<ScheduleSummary>> {
        self.inner.list_schedules(cx).await
    }
    async fn get_schedule(&self, cx: &CallContext, s: &ScheduleRef) -> ApiResult<Schedule> {
        self.inner.get_schedule(cx, s).await
    }
    async fn create_schedule(&self, cx: &CallContext, spec: ScheduleSpec) -> ApiResult<Schedule> {
        self.inner.create_schedule(cx, spec).await
    }
    async fn update_schedule(
        &self,
        cx: &CallContext,
        s: &ScheduleRef,
        update: ScheduleUpdate,
    ) -> ApiResult<Schedule> {
        self.inner.update_schedule(cx, s, update).await
    }
    async fn delete_schedule(&self, cx: &CallContext, s: &ScheduleRef) -> ApiResult<()> {
        self.inner.delete_schedule(cx, s).await
    }
    async fn pause_schedule(&self, cx: &CallContext, s: &ScheduleRef) -> ApiResult<Schedule> {
        self.inner.pause_schedule(cx, s).await
    }
    async fn resume_schedule(&self, cx: &CallContext, s: &ScheduleRef) -> ApiResult<Schedule> {
        self.inner.resume_schedule(cx, s).await
    }
    async fn trigger_schedule(
        &self,
        cx: &CallContext,
        s: &ScheduleRef,
    ) -> ApiResult<TriggerOutcome> {
        self.inner.trigger_schedule(cx, s).await
    }
    async fn snapshot(&self, cx: &CallContext, finished_runs: u32) -> ApiResult<Snapshot> {
        self.inner.snapshot(cx, finished_runs).await
    }
    async fn subscribe(
        &self,
        cx: &CallContext,
        from: Cursor,
        filter: EventFilter,
    ) -> ApiResult<EventStream> {
        self.subscriptions.lock().unwrap().push(from);
        let mut inner = self.inner.subscribe(cx, from, filter).await?;
        let (tx, rx) = mpsc::unbounded_channel();
        let mut breaks = self.breaks.subscribe();
        breaks.borrow_and_update();
        let held = self.held.clone();
        tokio::spawn(async move {
            loop {
                if held.load(Ordering::SeqCst) {
                    tokio::select! {
                        _ = breaks.changed() => {
                            let _ = tx.send(Err(taskfab_api::ApiError::unavailable("connection lost")));
                            return;
                        }
                        () = tokio::time::sleep(Duration::from_millis(2)) => continue,
                    }
                }
                tokio::select! {
                    item = inner.next() => match item {
                        Some(item) => {
                            if tx.send(item).is_err() {
                                return;
                            }
                        }
                        None => return,
                    },
                    _ = breaks.changed() => {
                        let _ = tx.send(Err(taskfab_api::ApiError::unavailable("connection lost")));
                        return;
                    }
                }
            }
        });
        Ok(Box::pin(UnboundedReceiverStream::new(rx)))
    }
    async fn shutdown(&self, cx: &CallContext, mode: ShutdownMode) -> ApiResult<()> {
        self.inner.shutdown(cx, mode).await
    }
}
