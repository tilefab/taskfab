//! The in-process implementation of `EngineApi`.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use taskfab_api::{
    ApiError, ApiResult, CallContext, Catalogue, Cursor, EngineApi, EventFilter, EventStream, Info,
    LogRecord, Page, PageRequest, Run, RunFilter, RunId, RunSummary, Schedule, ScheduleRef,
    ScheduleSpec, ScheduleSummary, ScheduleUpdate, ShutdownMode, Snapshot, SubmitOptions, TaskName,
    TriggerOutcome,
};

use super::runs::mask_run;
use super::{Inner, readable};
use crate::catalogue::fnv1a;

pub(crate) struct LocalApi(pub(crate) Arc<Inner>);

fn bad_token() -> ApiError {
    ApiError::invalid_params("", "the page token does not belong to these arguments")
}

fn page_size(requested: Option<u32>, max: u32) -> u32 {
    match requested {
        Some(n) if n > 0 => n.min(max),
        _ => max,
    }
}

fn filter_hash(filter: &RunFilter) -> u64 {
    fnv1a(serde_json::to_string(filter).unwrap_or_default().as_bytes())
}

impl LocalApi {
    fn check_read(&self) -> ApiResult<()> {
        readable(self.0.lock().phase)
    }

    async fn find_run(&self, run: RunId) -> ApiResult<Run> {
        if let Some(entry) = self.0.lock().runs.get(&run) {
            return Ok(mask_run(entry.visible(), entry.task.as_deref()));
        }
        match self.0.store.get_run(run).await {
            Ok(Some(r)) => {
                let task = self.0.tasks.get(&r.task).cloned();
                Ok(mask_run(&r, task.as_deref()))
            }
            Ok(None) => Err(ApiError::run_not_found(run)),
            Err(e) => Err(ApiError::unavailable(e.message)),
        }
    }
}

#[async_trait]
impl EngineApi for LocalApi {
    async fn info(&self, cx: &CallContext) -> ApiResult<Info> {
        let st = self.0.lock();
        Ok(self.0.info(&st, cx.actor()))
    }

    async fn catalogue(&self, _cx: &CallContext) -> ApiResult<Catalogue> {
        Ok(self.0.tasks.catalogue.clone())
    }

    async fn submit(
        &self,
        cx: &CallContext,
        task: &TaskName,
        params: serde_json::Value,
        options: SubmitOptions,
    ) -> ApiResult<RunId> {
        self.0.submit_run(cx.actor(), task, params, options).await
    }

    async fn cancel(&self, cx: &CallContext, run: RunId, reason: Option<String>) -> ApiResult<()> {
        self.0.cancel_run(cx.actor(), run, reason).await
    }

    async fn get_run(&self, _cx: &CallContext, run: RunId) -> ApiResult<Run> {
        self.check_read()?;
        self.find_run(run).await
    }

    async fn list_runs(
        &self,
        _cx: &CallContext,
        filter: RunFilter,
        page: PageRequest,
    ) -> ApiResult<Page<RunSummary>> {
        self.check_read()?;
        if let Some(range) = &filter.created
            && [range.from, range.to]
                .into_iter()
                .flatten()
                .any(|t| !taskfab_api::limits::time_in_range(t))
        {
            return Err(ApiError::invalid_params(
                "/created",
                "the time range starts or ends before year 1",
            ));
        }
        let suffix = filter
            .parsed_suffix()
            .map_err(|e| ApiError::invalid_params("/id_suffix", e.to_string()))?;
        let hash = filter_hash(&filter);
        let after = match &page.page_token {
            None => None,
            Some(token) => {
                let (h, id) = token.split_once('.').ok_or_else(bad_token)?;
                if u64::from_str_radix(h, 16).ok() != Some(hash) {
                    return Err(bad_token());
                }
                Some(id.parse::<RunId>().map_err(|_| bad_token())?)
            }
        };
        let size = page_size(page.page_size, self.0.config.run_page);
        let mut items = self
            .0
            .store
            .list_runs(&filter, suffix.as_ref(), after, size + 1)
            .await
            .map_err(|e| ApiError::unavailable(e.message))?;
        let next = if items.len() > size as usize {
            items.truncate(size as usize);
            items.last().map(|r| format!("{hash:016x}.{}", r.id))
        } else {
            None
        };
        // Active runs carry their last progress, which only the engine knows.
        let st = self.0.lock();
        for item in &mut items {
            if let Some(entry) = st.runs.get(&item.id) {
                *item = entry.visible().summary();
            }
        }
        Ok(Page::new(items, next))
    }

    async fn run_logs(
        &self,
        _cx: &CallContext,
        run: RunId,
        attempt: u32,
        page: PageRequest,
    ) -> ApiResult<Page<LogRecord>> {
        self.check_read()?;
        self.find_run(run).await?;
        let after = match &page.page_token {
            None => 0,
            Some(token) => {
                let mut parts = token.split('.');
                let (Some(r), Some(a), Some(l), None) =
                    (parts.next(), parts.next(), parts.next(), parts.next())
                else {
                    return Err(bad_token());
                };
                if r != run.hex() || a.parse::<u32>().ok() != Some(attempt) {
                    return Err(bad_token());
                }
                l.parse::<u64>().map_err(|_| bad_token())?
            }
        };
        let size = page_size(page.page_size, self.0.config.log_page_lines);
        let store = &self.0.store;
        let items = store
            .read_logs(run, attempt, after, size, self.0.config.log_page_bytes)
            .await
            .map_err(|e| ApiError::unavailable(e.message))?;
        let next = match items.last() {
            Some(last) => {
                let more = store
                    .read_logs(run, attempt, last.line, 1, usize::MAX)
                    .await
                    .map_err(|e| ApiError::unavailable(e.message))?;
                (!more.is_empty()).then(|| format!("{}.{attempt}.{}", run.hex(), last.line))
            }
            None => None,
        };
        Ok(Page::new(items, next))
    }

    async fn wait(&self, _cx: &CallContext, run: RunId, timeout: Duration) -> ApiResult<Run> {
        self.check_read()?;
        let rx = {
            let mut st = self.0.lock();
            if st.runs.contains_key(&run) {
                let (tx, rx) = tokio::sync::oneshot::channel();
                st.waiters.entry(run).or_default().push(tx);
                Some(rx)
            } else {
                None
            }
        };
        let Some(rx) = rx else {
            return self.find_run(run).await;
        };
        let clock = self.0.clock.clone();
        let deadline = crate::clock::add(clock.now(), timeout);
        tokio::select! {
            r = rx => r.unwrap_or(Err(ApiError::ShuttingDown)),
            () = clock.sleep_until(deadline) => Err(ApiError::Timeout),
        }
    }

    async fn list_schedules(&self, _cx: &CallContext) -> ApiResult<Vec<ScheduleSummary>> {
        self.check_read()?;
        Ok(self.0.list_schedules())
    }

    async fn get_schedule(&self, _cx: &CallContext, schedule: &ScheduleRef) -> ApiResult<Schedule> {
        self.check_read()?;
        self.0.get_schedule(schedule)
    }

    async fn create_schedule(&self, cx: &CallContext, spec: ScheduleSpec) -> ApiResult<Schedule> {
        self.0.create_schedule(cx.actor(), spec).await
    }

    async fn update_schedule(
        &self,
        cx: &CallContext,
        schedule: &ScheduleRef,
        update: ScheduleUpdate,
    ) -> ApiResult<Schedule> {
        self.0.update_schedule(cx.actor(), schedule, update).await
    }

    async fn delete_schedule(&self, _cx: &CallContext, schedule: &ScheduleRef) -> ApiResult<()> {
        self.0.delete_schedule(schedule).await
    }

    async fn pause_schedule(
        &self,
        cx: &CallContext,
        schedule: &ScheduleRef,
    ) -> ApiResult<Schedule> {
        self.0.set_enabled(cx.actor(), schedule, false).await
    }

    async fn resume_schedule(
        &self,
        cx: &CallContext,
        schedule: &ScheduleRef,
    ) -> ApiResult<Schedule> {
        self.0.set_enabled(cx.actor(), schedule, true).await
    }

    async fn trigger_schedule(
        &self,
        cx: &CallContext,
        schedule: &ScheduleRef,
    ) -> ApiResult<TriggerOutcome> {
        self.0.trigger_schedule(cx.actor(), schedule).await
    }

    async fn snapshot(&self, cx: &CallContext, finished_runs: u32) -> ApiResult<Snapshot> {
        self.check_read()?;
        let n = finished_runs.min(self.0.config.snapshot_finished_max) as usize;
        let st = self.0.lock();
        let mut active: Vec<RunSummary> = st.runs.values().map(|e| e.visible().summary()).collect();
        active.sort_by_key(|r| r.id);
        let mut schedules: Vec<ScheduleSummary> = st
            .schedules
            .values()
            .map(|e| e.stored.summary.clone())
            .collect();
        schedules.sort_by(|a, b| a.created.cmp(&b.created).then(a.id.cmp(&b.id)));
        let finished = st.recent.iter().take(n).cloned().collect();
        Ok(Snapshot::new(
            self.0.info(&st, cx.actor()),
            active,
            schedules,
            finished,
            st.bus.cursor(),
        ))
    }

    async fn subscribe(
        &self,
        cx: &CallContext,
        from: Cursor,
        filter: EventFilter,
    ) -> ApiResult<EventStream> {
        self.check_read()?;
        let mut st = self.0.lock();
        let super::State { bus, runs, .. } = &mut *st;
        bus.subscribe(from, filter, !cx.via_transport(), &|p| {
            p.run_id()
                .and_then(|id| runs.get(&id))
                .map(|e| e.run.task.clone())
        })
    }

    async fn shutdown(&self, _cx: &CallContext, mode: ShutdownMode) -> ApiResult<()> {
        self.0.shutdown(mode.grace())
    }
}
