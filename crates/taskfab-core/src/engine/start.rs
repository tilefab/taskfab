//! Start (code schedules, recovery), shutdown (drain), and the retention job.

use std::collections::HashSet;
use std::sync::Arc;

use jiff::Timestamp;
use taskfab_api::{
    ApiError, ApiResult, AttemptOutcome, EngineState, EventPayload, OnInterrupted, RunState,
    ScheduleKind, ScheduleState,
};

use super::{Inner, Phase, StartError};
use crate::store::StoredSchedule;
use crate::triggers::Compiled;

fn same_definition(a: &StoredSchedule, b: &StoredSchedule) -> bool {
    let (x, y) = (&a.summary, &b.summary);
    x.task == y.task
        && x.trigger == y.trigger
        && x.misfire == y.misfire
        && x.overlap == y.overlap
        && x.jitter == y.jitter
        && a.params == b.params
}

pub(crate) async fn start(inner: &Arc<Inner>) -> Result<(), StartError> {
    {
        let mut st = inner.lock();
        match st.phase {
            Phase::Built => st.phase = Phase::Starting,
            Phase::Stopped => return Err(StartError::Stopped),
            _ => return Err(StartError::AlreadyStarted),
        }
    }
    match recover(inner).await {
        Ok(()) => {}
        Err(e) => {
            let mut st = inner.lock();
            if st.phase == Phase::Starting {
                st.phase = Phase::Built;
            }
            return Err(e);
        }
    }
    {
        let mut st = inner.lock();
        if st.phase == Phase::Stopped {
            return Err(StartError::Stopped);
        }
        st.phase = Phase::Running;
        let state = st.engine_state();
        st.publish(inner.now(), EventPayload::EngineState { state });
    }
    inner.supervise("dispatcher", |inner| Box::pin(inner.dispatch_loop()));
    inner.supervise("scheduler", |inner| Box::pin(inner.scheduler_loop()));
    inner.supervise("purge", |inner| Box::pin(inner.purge_loop()));
    Ok(())
}

async fn recover(inner: &Arc<Inner>) -> Result<(), StartError> {
    let loaded = inner.store.load().await.map_err(StartError::Store)?;
    let now = inner.now();

    // Code schedules: a runtime schedule may not hold one's name.
    for code in &inner.code_schedules {
        if let Some(runtime) = loaded.schedules.iter().find(|s| {
            s.summary.kind == ScheduleKind::Runtime && s.summary.name == code.summary.name
        }) && let Some(name) = &code.summary.name
        {
            return Err(StartError::AlreadyExists {
                code_schedule: name.clone(),
                runtime_schedule: runtime.summary.id,
            });
        }
    }
    let code_ids: HashSet<_> = inner.code_schedules.iter().map(|s| s.summary.id).collect();
    let mut schedules = Vec::new();
    let mut stored_code = std::collections::HashMap::new();
    for stored in loaded.schedules {
        if stored.summary.kind == ScheduleKind::Runtime {
            schedules.push(stored);
        } else if code_ids.contains(&stored.summary.id) {
            stored_code.insert(stored.summary.id, stored);
        } else {
            inner
                .store
                .delete_schedule(stored.summary.id)
                .await
                .map_err(StartError::Store)?;
        }
    }
    for code in &inner.code_schedules {
        let stored = stored_code.remove(&code.summary.id);
        let merged = match stored {
            Some(old) if same_definition(&old, code) => old,
            Some(old) => {
                let mut new = code.clone();
                let s = &mut new.summary;
                s.enabled = old.summary.enabled;
                s.last_fire = old.summary.last_fire;
                s.created = old.summary.created;
                s.updated = now;
                s.state = if old.summary.state == ScheduleState::Completed {
                    ScheduleState::Completed
                } else if s.enabled {
                    ScheduleState::Active
                } else {
                    ScheduleState::Paused
                };
                if let Ok(compiled) = Compiled::new(&s.trigger, s.created) {
                    super::schedules::rearm_code_once(s, &compiled);
                }
                inner
                    .store
                    .save_schedule(new.clone())
                    .await
                    .map_err(StartError::Store)?;
                new
            }
            None => {
                inner
                    .store
                    .save_schedule(code.clone())
                    .await
                    .map_err(StartError::Store)?;
                code.clone()
            }
        };
        schedules.push(merged);
    }

    // Runs: `Retrying` goes back to `Queued`; a `Running` attempt was interrupted.
    let mut runs = Vec::new();
    for stored in loaded.active {
        let mut run = stored.run;
        let task = inner.tasks.get(&run.task).cloned();
        let mut changed = false;
        match run.state {
            RunState::Retrying => {
                run.state = RunState::Queued;
                run.queued_at = now;
                changed = true;
            }
            RunState::Running => {
                if let Some(record) = run.attempts.last_mut() {
                    record.ended = Some(now);
                    record.outcome = Some(AttemptOutcome::Interrupted);
                    record.error = Some("interrupted: the engine stopped while it ran".to_owned());
                    record.consumed = true;
                }
                run.consumed_attempts += 1;
                let requeue = task.as_ref().is_some_and(|t| {
                    t.entry.policy.on_interrupted == OnInterrupted::Requeue
                        && run.consumed_attempts < t.entry.policy.retries.max_attempts
                });
                if requeue || task.is_none() {
                    run.state = RunState::Queued;
                    run.queued_at = now;
                } else {
                    run.state = RunState::Interrupted;
                    run.finished = Some(now);
                    run.error = Some("interrupted: the engine stopped while it ran".to_owned());
                }
                changed = true;
            }
            _ => {}
        }
        if run.state == RunState::Queued && task.is_none() {
            tracing::warn!(target: "taskfab", run = %run.id, task = %run.task, "a stored run's task is not in the catalogue");
            run.state = RunState::Failed;
            run.finished = Some(now);
            run.error = Some(format!("unknown task {:?}", run.task.as_str()));
            changed = true;
        }
        if changed {
            inner
                .store
                .record(run.clone())
                .await
                .map_err(StartError::Store)?;
        }
        runs.push(run);
    }

    let mut st = inner.lock();
    st.recent = loaded.finished.into_iter().collect();
    for stored in schedules {
        if inner.tasks.get(&stored.summary.task).is_none() {
            tracing::warn!(target: "taskfab", schedule = %stored.summary.id, task = %stored.summary.task, "a stored schedule's task is not in the catalogue");
        }
        inner.insert_schedule(&mut st, stored);
    }
    for run in runs {
        inner.publish_run(&mut st, run, None);
    }
    Ok(())
}

impl Inner {
    /// Begins a shutdown, or brings it closer. Returns once `Draining` is published.
    pub(crate) fn shutdown(&self, grace: std::time::Duration) -> ApiResult<()> {
        let now = self.now();
        let deadline = crate::clock::add(now, grace);
        let mut st = self.lock();
        match st.phase {
            Phase::Built | Phase::Starting => {
                st.phase = Phase::Stopped;
                st.publish(
                    now,
                    EventPayload::EngineState {
                        state: EngineState::Stopped,
                    },
                );
                st.bus.close_all();
                drop(st);
                self.stopped.send_replace(true);
            }
            Phase::Running => {
                st.phase = Phase::Draining;
                st.drain_deadline = Some(deadline);
                st.publish(
                    now,
                    EventPayload::EngineState {
                        state: EngineState::Draining,
                    },
                );
                drop(st);
                if let Some(inner) = self.arc() {
                    tokio::spawn(inner.drain());
                }
                self.wake_scheduler.notify_one();
            }
            Phase::Draining => {
                if st.drain_deadline.is_none_or(|d| deadline < d) {
                    st.drain_deadline = Some(deadline);
                }
                drop(st);
                self.wake_drain.notify_one();
            }
            Phase::Stopped => {}
        }
        Ok(())
    }

    async fn drain(self: Arc<Self>) {
        loop {
            let notified = self.wake_drain.notified();
            let (running, deadline) = {
                let st = self.lock();
                let running: Vec<_> = st.runs.values().filter_map(|e| e.attempt.clone()).collect();
                (running, st.drain_deadline.unwrap_or(Timestamp::MIN))
            };
            if running.is_empty() {
                break;
            }
            if self.now() >= deadline {
                // Past the deadline: stop what still runs, then wait for each attempt to
                // end (it wakes the drain); sleeping until a past deadline would spin.
                for ctl in &running {
                    ctl.stop(super::Cause::Shutdown);
                }
                notified.await;
                continue;
            }
            tokio::select! {
                () = notified => {}
                () = self.clock.sleep_until(deadline) => {}
            }
        }
        // `Retrying` runs wait in `Queued` for the next start.
        {
            let _w = self.writer.lock().await;
            let now = self.now();
            let retrying: Vec<_> = self
                .lock()
                .runs
                .values()
                .filter(|e| e.run.state == RunState::Retrying)
                .map(|e| e.run.clone())
                .collect();
            for mut run in retrying {
                run.state = RunState::Queued;
                run.queued_at = now;
                self.commit(run, None).await;
            }
        }
        // What an outage still holds is written if the store is back, and lost otherwise.
        if self.lock().store_down.is_some() && !self.write_held().await {
            tracing::warn!(
                target: "taskfab",
                "the engine stops during a store outage: unwritten transitions and log lines are lost"
            );
        }
        let _ = self.store.flush().await;
        let mut st = self.lock();
        st.phase = Phase::Stopped;
        st.publish(
            self.now(),
            EventPayload::EngineState {
                state: EngineState::Stopped,
            },
        );
        st.bus.close_all();
        for (_, waiters) in st.waiters.drain() {
            for w in waiters {
                let _ = w.send(Err(ApiError::ShuttingDown));
            }
        }
        drop(st);
        self.wake_dispatcher.notify_one();
        self.wake_scheduler.notify_one();
        self.stopped.send_replace(true);
    }

    /// Purges what retention no longer keeps, periodically.
    async fn purge_loop(self: Arc<Self>) {
        let mut stopped = self.stopped.subscribe();
        loop {
            tokio::select! {
                () = crate::clock::sleep_for(&self.clock, self.config.purge_every) => {}
                _ = stopped.changed() => return,
            }
            self.check_fault("purge");
            self.purge_now().await;
        }
    }

    /// One purge.
    pub(crate) async fn purge_now(&self) {
        let now = self.now();
        if let Err(e) = self.store.purge(now, &self.config.retention).await {
            tracing::warn!(target: "taskfab", error = %e, "the retention purge failed");
            return;
        }
        let age = self.config.retention.age;
        self.lock()
            .recent
            .retain(|r| r.finished.is_none_or(|f| crate::clock::add(f, age) >= now));
    }
}
