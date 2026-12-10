//! The `EngineApi` trait, implemented by the engine in process and by the network client.

use std::time::Duration;

use async_trait::async_trait;

use crate::call::{
    CallContext, Catalogue, Page, PageRequest, RunFilter, ShutdownMode, SubmitOptions,
};
use crate::error::ApiResult;
use crate::event::{EventFilter, EventStream, LogRecord, Snapshot};
use crate::ids::{Cursor, RunId, ScheduleRef, TaskName};
use crate::info::Info;
use crate::run::{Run, RunSummary};
use crate::schedule::{Schedule, ScheduleSpec, ScheduleSummary, ScheduleUpdate, TriggerOutcome};

/// What an engine offers to its callers, in process or through a transport.
///
/// It is used as `Arc<dyn EngineApi>`, so that a view works the same over either
/// implementation.
#[async_trait]
pub trait EngineApi: Send + Sync + 'static {
    /// The engine's info.
    async fn info(&self, cx: &CallContext) -> ApiResult<Info>;

    /// The registered tasks.
    async fn catalogue(&self, cx: &CallContext) -> ApiResult<Catalogue>;

    /// Validates, stores and queues a run.
    async fn submit(
        &self,
        cx: &CallContext,
        task: &TaskName,
        params: serde_json::Value,
        options: SubmitOptions,
    ) -> ApiResult<RunId>;

    /// Cancels a queued, retrying or running run.
    async fn cancel(&self, cx: &CallContext, run: RunId, reason: Option<String>) -> ApiResult<()>;

    /// The full record of a run.
    async fn get_run(&self, cx: &CallContext, run: RunId) -> ApiResult<Run>;

    /// A page of runs, newest first.
    async fn list_runs(
        &self,
        cx: &CallContext,
        filter: RunFilter,
        page: PageRequest,
    ) -> ApiResult<Page<RunSummary>>;

    /// A page of the logs of one attempt.
    async fn run_logs(
        &self,
        cx: &CallContext,
        run: RunId,
        attempt: u32,
        page: PageRequest,
    ) -> ApiResult<Page<LogRecord>>;

    /// The full record of a run once it is in a terminal state; `Timeout` otherwise.
    async fn wait(&self, cx: &CallContext, run: RunId, timeout: Duration) -> ApiResult<Run>;

    /// Every schedule, without parameters.
    async fn list_schedules(&self, cx: &CallContext) -> ApiResult<Vec<ScheduleSummary>>;

    /// The full record of a schedule.
    async fn get_schedule(&self, cx: &CallContext, schedule: &ScheduleRef) -> ApiResult<Schedule>;

    /// Creates a runtime schedule.
    async fn create_schedule(&self, cx: &CallContext, spec: ScheduleSpec) -> ApiResult<Schedule>;

    /// Changes a runtime schedule.
    async fn update_schedule(
        &self,
        cx: &CallContext,
        schedule: &ScheduleRef,
        update: ScheduleUpdate,
    ) -> ApiResult<Schedule>;

    /// Deletes a runtime schedule.
    async fn delete_schedule(&self, cx: &CallContext, schedule: &ScheduleRef) -> ApiResult<()>;

    /// Disables a schedule.
    async fn pause_schedule(&self, cx: &CallContext, schedule: &ScheduleRef)
    -> ApiResult<Schedule>;

    /// Enables a schedule.
    async fn resume_schedule(
        &self,
        cx: &CallContext,
        schedule: &ScheduleRef,
    ) -> ApiResult<Schedule>;

    /// Fires a schedule now.
    async fn trigger_schedule(
        &self,
        cx: &CallContext,
        schedule: &ScheduleRef,
    ) -> ApiResult<TriggerOutcome>;

    /// The engine's state, with the last `finished_runs` finished runs.
    async fn snapshot(&self, cx: &CallContext, finished_runs: u32) -> ApiResult<Snapshot>;

    /// The events after `from`. Returns once the subscription is registered.
    async fn subscribe(
        &self,
        cx: &CallContext,
        from: Cursor,
        filter: EventFilter,
    ) -> ApiResult<EventStream>;

    /// Stops the engine.
    async fn shutdown(&self, cx: &CallContext, mode: ShutdownMode) -> ApiResult<()>;
}
