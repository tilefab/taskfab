//! Run transitions: each is stored, then published. Submission, cancellation, progress.

use std::sync::Arc;

use jiff::Timestamp;
use serde_json::Value;
use taskfab_api::secrets::redact;
use taskfab_api::{
    ApiError, ApiResult, Cancellation, EventPayload, Origin, Progress, Run, RunId, RunState,
    SubmitOptions, TaskName, limits, text,
};

use super::{Inner, Phase, RunEntry, State, writable};
use crate::catalogue::{Task, params_hash};
use crate::clock;
use crate::store::{IdempotencyKey, Inserted, StoredRun};

/// The finished runs kept in memory for snapshots.
const RECENT: usize = 1_000;

/// The coalescing state of a run's progress.
#[derive(Debug, Default)]
pub(crate) struct ProgressState {
    pub(crate) last_sent: Option<tokio::time::Instant>,
    pub(crate) timer: bool,
}

/// A new run, `Queued`.
#[allow(clippy::too_many_arguments, reason = "the fields of a new run")]
pub(crate) fn new_run(
    task: &Task,
    params: Value,
    actor: &str,
    origin: Origin,
    priority: Option<taskfab_api::Priority>,
    not_before: Option<Timestamp>,
    after: Option<RunId>,
    now: Timestamp,
) -> Run {
    let mut run = Run::queued(
        RunId::generate(),
        task.name.clone(),
        params,
        actor,
        origin,
        priority.unwrap_or(task.entry.policy.priority),
        now,
    );
    run.not_before = not_before;
    run.after = after;
    run
}

/// The event of a run's transition.
pub(crate) fn run_payload(run: &Run, retry_at: Option<Timestamp>, now: Timestamp) -> EventPayload {
    let summary = run.summary();
    match run.state {
        RunState::Queued => EventPayload::RunQueued { run: summary },
        RunState::Running => EventPayload::RunStarted {
            attempt: run.attempt,
            run: summary,
        },
        RunState::Retrying => EventPayload::RunRetrying {
            attempt: run.attempt,
            at: retry_at.unwrap_or(now),
            error: text::truncate_utf8(
                run.attempts
                    .last()
                    .and_then(|a| a.error.as_deref())
                    .unwrap_or(""),
                limits::SHORT_TEXT_BYTES,
            )
            .to_owned(),
            run: summary,
        },
        _ => EventPayload::RunFinished {
            state: run.state,
            output_summary: summary.output_summary.clone(),
            error: summary.error.clone(),
            run: summary,
        },
    }
}

impl Inner {
    /// Applies a stored run to the published state and publishes its transition.
    pub(crate) fn publish_run(&self, st: &mut State, mut run: Run, retry_at: Option<Timestamp>) {
        let now = self.now();
        let old_state = st.runs.get(&run.id).map(|e| e.run.state);
        let was_waiting = matches!(old_state, Some(RunState::Queued | RunState::Retrying));
        let is_waiting = matches!(run.state, RunState::Queued | RunState::Retrying);
        match (was_waiting, is_waiting) {
            (false, true) => st.waiting += 1,
            (true, false) => st.waiting = st.waiting.saturating_sub(1),
            _ => {}
        }
        if run.state == RunState::Running
            && let Some(entry) = st.runs.get(&run.id)
            && entry.run.state == RunState::Running
        {
            run.progress = entry.run.progress.clone();
        }
        let payload = run_payload(&run, retry_at, now);
        if run.state.is_terminal() {
            self.publish_finished(st, run, payload, now);
            return;
        }
        match st.runs.get_mut(&run.id) {
            Some(entry) => {
                entry.run = run;
                entry.retry_at = retry_at;
            }
            None => {
                let task = self.tasks.get(&run.task).cloned();
                let secrets = task
                    .as_ref()
                    .map(|t| t.secrets.values(&run.params))
                    .unwrap_or_default();
                let key = task.as_ref().and_then(|t| t.concurrency_key(&run.params));
                st.runs.insert(
                    run.id,
                    RunEntry {
                        run,
                        task,
                        secrets,
                        retry_at,
                        attempt: None,
                        cancel: None,
                        key,
                        progress: ProgressState::default(),
                        shown: None,
                    },
                );
            }
        }
        st.publish(now, payload);
    }

    /// Publishes a run that reached a terminal state: it leaves the active runs, and its
    /// waiters get it.
    pub(crate) fn publish_finished(
        &self,
        st: &mut State,
        run: Run,
        payload: EventPayload,
        now: Timestamp,
    ) {
        let entry = st.runs.remove(&run.id);
        st.recent.push_front(run.summary());
        st.recent.truncate(RECENT);
        if let Some(waiters) = st.waiters.remove(&run.id) {
            let task = entry
                .as_ref()
                .and_then(|e| e.task.clone())
                .or_else(|| self.tasks.get(&run.task).cloned());
            let masked = mask_run(&run, task.as_deref());
            for w in waiters {
                let _ = w.send(Ok(masked.clone()));
            }
        }
        // The entry is dropped after the event, so that the filter still finds its task.
        st.publish(now, payload);
        drop(entry);
    }

    /// Validates and stores a new run.
    pub(crate) async fn submit_run(
        &self,
        actor: &str,
        task_name: &TaskName,
        params: Value,
        options: SubmitOptions,
    ) -> ApiResult<RunId> {
        writable(self.lock().phase)?;
        self.check_store_up()?;
        let task = self
            .tasks
            .get(task_name)
            .cloned()
            .ok_or_else(|| ApiError::UnknownTask {
                task: task_name.to_string(),
            })?;
        let violations = task.check_params(&params, self.config.params_bytes);
        if !violations.is_empty() {
            return Err(ApiError::InvalidParams { violations });
        }
        let now = self.now();
        if let Some(nb) = options.not_before
            && !limits::time_in_range(nb)
        {
            return Err(ApiError::invalid_params("", "not_before is before year 1"));
        }
        if let Some(nb) = options.not_before
            && nb > clock::add(now, limits::MAX_NOT_BEFORE)
        {
            return Err(ApiError::invalid_params(
                "",
                "not_before is more than 366 days ahead",
            ));
        }
        if let Some(key) = &options.idempotency_key
            && (key.is_empty() || key.len() > limits::IDEMPOTENCY_KEY_BYTES)
        {
            return Err(ApiError::invalid_params(
                "",
                "the idempotency key must have 1 to 128 bytes",
            ));
        }
        let run = new_run(
            &task,
            params,
            actor,
            Origin::Request,
            options.priority,
            options.not_before,
            None,
            now,
        );
        let hash = params_hash(&run.params);
        let key = options.idempotency_key.map(|key| IdempotencyKey {
            actor: actor.to_owned(),
            key,
            hash,
            run: run.id,
            time: now,
        });
        let _w = self.writer.lock().await;
        {
            let st = self.lock();
            writable(st.phase)?;
            if st.waiting >= self.config.max_waiting {
                return Err(ApiError::QueueFull);
            }
        }
        let stored = StoredRun {
            run: run.clone(),
            key,
        };
        let inserted = self.store.insert_run(stored).await.map_err(|e| {
            self.store_failed(&e);
            ApiError::unavailable(e.message)
        })?;
        self.store_recovered();
        match inserted {
            Inserted::Existing {
                run: existing,
                hash: h,
            } if h == hash => Err(ApiError::Duplicate { run: existing }),
            Inserted::Existing { run: existing, .. } => {
                Err(ApiError::IdempotencyConflict { run: existing })
            }
            Inserted::New => {
                let id = run.id;
                self.publish_run(&mut self.lock(), run, None);
                self.wake_dispatcher.notify_one();
                Ok(id)
            }
        }
    }

    /// Cancels a run.
    pub(crate) async fn cancel_run(
        &self,
        actor: &str,
        run_id: RunId,
        reason: Option<String>,
    ) -> ApiResult<()> {
        let phase = self.lock().phase;
        match phase {
            Phase::Built | Phase::Starting => {
                return Err(ApiError::unavailable("the engine is starting"));
            }
            Phase::Stopped => return Err(ApiError::ShuttingDown),
            Phase::Running | Phase::Draining => {}
        }
        let _w = self.writer.lock().await;
        let now = self.now();
        let cancellation = Cancellation::new(actor, reason, now);
        let waiting = {
            let mut st = self.lock();
            match st.runs.get_mut(&run_id) {
                Some(entry) if entry.run.state == RunState::Running => {
                    // The final transition records the cancellation once the attempt ends.
                    if entry.cancel.is_none() {
                        let mut c = cancellation.clone();
                        c.reason = c.reason.map(|r| redact(&r, &entry.secrets));
                        entry.cancel = Some(c);
                    }
                    if let Some(ctl) = &entry.attempt {
                        ctl.stop(super::Cause::Cancel);
                    }
                    return Ok(());
                }
                Some(entry) => {
                    let mut run = entry.run.clone();
                    let mut c = cancellation;
                    c.reason = c.reason.map(|r| redact(&r, &entry.secrets));
                    run.state = RunState::Cancelled;
                    run.finished = Some(now);
                    run.cancellation = Some(c);
                    Some(run)
                }
                None => None,
            }
        };
        match waiting {
            Some(run) => {
                if self.lock().store_down.is_some() {
                    return Err(ApiError::unavailable("the store is unavailable"));
                }
                self.commit(run, None).await;
                self.wake_dispatcher.notify_one();
                Ok(())
            }
            None => match self.store.get_run(run_id).await {
                Ok(Some(run)) => Err(ApiError::AlreadyFinished {
                    run: run_id,
                    state: run.state,
                }),
                Ok(None) => Err(ApiError::run_not_found(run_id)),
                Err(e) => Err(ApiError::unavailable(e.message)),
            },
        }
    }

    /// Records a progress report of a running run, publishing at most one per period.
    pub(crate) fn report_progress(
        &self,
        run_id: RunId,
        fraction: Option<f32>,
        message: Option<String>,
    ) {
        let now = self.now();
        let mut st = self.lock();
        let Some(entry) = st.runs.get_mut(&run_id) else {
            return;
        };
        if entry.run.state != RunState::Running {
            return;
        }
        let message = message.map(|m| redact(&text::clean_text(&m, usize::MAX), &entry.secrets));
        entry.run.progress = Some(Progress::new(fraction, message, now));
        if entry.shown.is_some() {
            // Held with the run's transition: the last value is published with it.
            return;
        }
        let period = self.config.progress_period;
        let elapsed_ok = entry
            .progress
            .last_sent
            .is_none_or(|t| t.elapsed() >= period);
        if elapsed_ok && !entry.progress.timer {
            entry.progress.last_sent = Some(tokio::time::Instant::now());
            if let Some(progress) = entry.run.progress.clone() {
                st.publish(now, EventPayload::RunProgress { run_id, progress });
            }
        } else if !entry.progress.timer {
            entry.progress.timer = true;
            let wait = entry
                .progress
                .last_sent
                .map_or(period, |t| period.saturating_sub(t.elapsed()));
            let Some(inner) = self.arc() else { return };
            tokio::spawn(async move {
                tokio::time::sleep(wait).await;
                inner.flush_progress(run_id);
            });
        }
    }

    /// Publishes the last progress of a run, once its period is over.
    fn flush_progress(&self, run_id: RunId) {
        let now = self.now();
        let mut st = self.lock();
        let Some(entry) = st.runs.get_mut(&run_id) else {
            return;
        };
        entry.progress.timer = false;
        if entry.run.state != RunState::Running || entry.shown.is_some() {
            return;
        }
        entry.progress.last_sent = Some(tokio::time::Instant::now());
        if let Some(progress) = entry.run.progress.clone() {
            st.publish(now, EventPayload::RunProgress { run_id, progress });
        }
    }

    /// Releases the slots of an attempt.
    pub(crate) fn release_slots(&self, st: &mut State, task: &TaskName, key: Option<&String>) {
        st.running = st.running.saturating_sub(1);
        if let Some(n) = st.per_task.get_mut(task) {
            *n = n.saturating_sub(1);
        }
        if let Some(k) = key
            && let Some(n) = st.keys_held.get_mut(k)
        {
            *n -= 1;
            if *n == 0 {
                st.keys_held.remove(k);
            }
        }
    }
}

/// A copy of a run with its secrets masked.
pub(crate) fn mask_run(run: &Run, task: Option<&Task>) -> Run {
    let mut masked = run.clone();
    if let Some(task) = task {
        task.secrets.mask(&mut masked.params);
    }
    masked
}

/// The host of a run context: the engine, weakly.
pub(crate) struct Host(pub(crate) std::sync::Weak<Inner>);

#[async_trait::async_trait]
impl crate::task::ContextHost for Host {
    fn progress(&self, run: RunId, fraction: Option<f32>, message: Option<String>) {
        if let Some(inner) = self.0.upgrade() {
            inner.report_progress(run, fraction, message);
        }
    }

    async fn submit_child(
        &self,
        parent: RunId,
        task: &TaskName,
        params: Value,
        options: SubmitOptions,
    ) -> ApiResult<RunId> {
        let inner: Arc<Inner> = self.0.upgrade().ok_or(ApiError::ShuttingDown)?;
        let actor = format!("{}{parent}", taskfab_api::reserved_actors::RUN_PREFIX);
        inner.submit_run(&actor, task, params, options).await
    }
}
