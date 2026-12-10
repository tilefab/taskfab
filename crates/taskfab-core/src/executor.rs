//! The executor: which run starts when, and how one attempt runs and ends.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use jiff::Timestamp;
use taskfab_api::secrets::{redact, redact_value};
use taskfab_api::{
    AttemptOutcome, AttemptRecord, Cancellation, EventPayload, OnInterrupted, Output, Run, RunId,
    RunState, limits, reserved_actors, text,
};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use crate::catalogue::Task;
use crate::clock;
use crate::engine::runs::Host;
use crate::engine::{AttemptCtl, Cause, Inner, Phase};
use crate::logs::{AttemptLog, SINK_FIELD};
use crate::store::LogLine;
use crate::task::{RunContext, TaskError, TaskKind};

/// The prefix of the error a typed handler returns for a result that does not serialize.
pub(crate) const INVALID_OUTPUT_PREFIX: &str = "invalid output: ";

/// How long the engine waits for an aborted attempt to end before it is abandoned.
const ABORT_WAIT: Duration = Duration::from_secs(1);

/// What a handler, or a process, gave.
#[derive(Debug)]
pub(crate) enum HandlerResult {
    Ok(Output),
    Err(TaskError),
    Panicked(String),
    OutputTooLarge,
    InvalidOutput(String),
}

/// The result of an attempt, as the engine saw it.
#[derive(Debug)]
enum Ended {
    Result(HandlerResult),
    /// Aborted after its grace; `abandoned` when its task did not end once aborted.
    Aborted,
}

fn panic_message(e: tokio::task::JoinError) -> String {
    match e.try_into_panic() {
        Ok(payload) => payload
            .downcast_ref::<&str>()
            .map(|s| (*s).to_owned())
            .or_else(|| payload.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "a panic without a message".to_owned()),
        Err(_) => "the attempt's task was cancelled".to_owned(),
    }
}

impl Inner {
    /// The executor loop: starts what can start, then sleeps until something changes or the
    /// next time-based change.
    pub(crate) async fn dispatch_loop(self: Arc<Self>) {
        let mut stopped = self.stopped.subscribe();
        loop {
            let notified = self.wake_dispatcher.notified();
            let next = self.dispatch_once().await;
            if self.lock().phase == Phase::Stopped {
                return;
            }
            let sleep = async {
                match next {
                    Some(at) => self.clock.sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                () = notified => {}
                () = sleep => {}
                _ = stopped.changed() => return,
            }
        }
    }

    /// One pass: ends backoffs and queue timeouts, then starts the first startable runs.
    /// Returns the next time something changes by itself.
    pub(crate) async fn dispatch_once(&self) -> Option<Timestamp> {
        let _w = self.writer.lock().await;
        let now = self.now();
        let mut next: Option<Timestamp> = None;
        let mut soonest = |t: Timestamp| {
            next = Some(next.map_or(t, |n: Timestamp| n.min(t)));
        };

        // Backoffs that are over, and runs that waited too long.
        let mut changes: Vec<(Run, bool)> = Vec::new();
        {
            let st = self.lock();
            for entry in st.runs.values() {
                let run = &entry.run;
                match run.state {
                    RunState::Retrying => match entry.retry_at {
                        Some(at) if at > now => soonest(at),
                        _ => {
                            let mut r = run.clone();
                            r.state = RunState::Queued;
                            r.queued_at = now;
                            changes.push((r, false));
                        }
                    },
                    RunState::Queued if run.attempt == 0 => {
                        let Some(limit) = entry
                            .task
                            .as_ref()
                            .and_then(|t| t.entry.policy.queue_timeout)
                        else {
                            continue;
                        };
                        let eligible = eligible_since(run, &st);
                        let deadline = clock::add(eligible, limit);
                        if deadline <= now {
                            let mut r = run.clone();
                            r.state = RunState::Cancelled;
                            r.finished = Some(now);
                            r.cancellation = Some(Cancellation::new(
                                reserved_actors::ENGINE,
                                Some("queue timeout".to_owned()),
                                now,
                            ));
                            changes.push((r, true));
                        } else {
                            soonest(deadline);
                        }
                    }
                    _ => {}
                }
            }
        }
        if !changes.is_empty() && self.lock().store_down.is_some() {
            // Not written during an outage: tried again once the store is back.
            soonest(clock::add(now, Duration::from_secs(1)));
            changes.clear();
        }
        for (run, _) in changes {
            self.commit(run, None).await;
        }

        // Start what can start, in order.
        let phase = self.lock().phase;
        if phase != Phase::Running || self.lock().store_down.is_some() {
            return next;
        }
        let mut candidates: Vec<(taskfab_api::Priority, Timestamp, RunId)> = Vec::new();
        {
            let st = self.lock();
            for entry in st.runs.values() {
                let run = &entry.run;
                if run.state != RunState::Queued {
                    continue;
                }
                if let Some(nb) = run.not_before
                    && nb > now
                {
                    soonest(nb);
                    continue;
                }
                if let Some(after) = run.after
                    && st.runs.contains_key(&after)
                {
                    continue;
                }
                candidates.push((run.priority, eligible_since(run, &st), run.id));
            }
        }
        candidates.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)).then(a.2.cmp(&b.2)));
        for (_, _, id) in candidates {
            let decision = {
                let mut st = self.lock();
                self.decide_start(&mut st, id, now)
            };
            let start = match decision {
                Decision::Stop => break,
                Decision::Skip => continue,
                Decision::Fail(run) => {
                    self.commit(run, None).await;
                    continue;
                }
                Decision::Start(run, task) => (run, task),
            };
            let (run, task) = start;
            self.commit(run.clone(), None).await;
            let ctl = AttemptCtl {
                token: CancellationToken::new(),
                cause: Arc::new(Mutex::new(None)),
            };
            let secrets = {
                let mut st = self.lock();
                match st.runs.get_mut(&run.id) {
                    Some(entry) => {
                        entry.attempt = Some(ctl.clone());
                        entry.secrets.clone()
                    }
                    None => Vec::new(),
                }
            };
            if let Some(inner) = self.arc() {
                tokio::spawn(inner.run_attempt(run, task, ctl, secrets));
            }
        }
        next
    }

    /// Runs one attempt to its end, then records its outcome.
    async fn run_attempt(
        self: Arc<Self>,
        run: Run,
        task: Arc<Task>,
        ctl: AttemptCtl,
        secrets: Vec<String>,
    ) {
        let policy = task.entry.policy.clone();
        let attempt = run.attempt;
        let started = self.now();
        let log = AttemptLog::new(
            run.id,
            attempt,
            self.config.logs,
            secrets.clone(),
            self.clock.clone(),
        );
        let (pump_stop, pump) = self.clone().spawn_log_pump(log.clone());
        let span = tracing::info_span!(
            target: "taskfab",
            "taskfab.attempt",
            taskfab.sink = log.key(),
            run = %run.id,
            task = %run.task,
            attempt
        );
        debug_assert_eq!(SINK_FIELD, "taskfab.sink");
        let attempts_left = policy
            .retries
            .max_attempts
            .saturating_sub(run.consumed_attempts + 1);
        let ctx = RunContext {
            run_id: run.id,
            attempt,
            attempts_left,
            task: run.task.clone(),
            token: ctl.token.clone(),
            span: span.clone(),
            host: Arc::new(Host(self.me.clone())),
        };
        let params = run.params.clone();
        let mut handle = match &task.kind {
            TaskKind::Handler(h) => {
                let h = h.clone();
                tokio::spawn(
                    async move {
                        match h.run(ctx, params).await {
                            Ok(o) => HandlerResult::Ok(o),
                            Err(e) => HandlerResult::Err(e),
                        }
                    }
                    .instrument(span),
                )
            }
            TaskKind::Process(spec) => {
                let spec = spec.clone();
                let schema = task.entry.params_schema.clone();
                let run_id = run.id.to_string();
                let log = log.clone();
                let token = ctl.token.clone();
                let max = self.config.output_bytes;
                tokio::spawn(
                    async move {
                        crate::process::run(crate::process::ProcessRun {
                            spec: &spec,
                            schema: schema.as_ref(),
                            params: &params,
                            run_id,
                            attempt,
                            log,
                            token,
                            max_output_bytes: max,
                        })
                        .await
                    }
                    .instrument(span),
                )
            }
        };

        // Wait for the end, the timeout or a stop.
        let timeout = async {
            match policy.timeout {
                Some(t) => self.clock.sleep_until(clock::add(started, t)).await,
                None => std::future::pending().await,
            }
        };
        let joined = tokio::select! {
            r = &mut handle => Some(r),
            () = timeout => { ctl.stop(Cause::Timeout); None }
            () = ctl.token.cancelled() => None,
        };
        let mut abandoned = false;
        let ended = match joined {
            Some(r) => {
                Ended::Result(r.unwrap_or_else(|e| HandlerResult::Panicked(panic_message(e))))
            }
            None => {
                let grace = clock::add(self.now(), policy.cancel_grace);
                let in_grace = tokio::select! {
                    r = &mut handle => Some(r),
                    () = self.clock.sleep_until(grace) => None,
                };
                match in_grace {
                    Some(r) => Ended::Result(
                        r.unwrap_or_else(|e| HandlerResult::Panicked(panic_message(e))),
                    ),
                    None => {
                        handle.abort();
                        match tokio::time::timeout(ABORT_WAIT, &mut handle).await {
                            Ok(Ok(r)) => Ended::Result(r),
                            Ok(Err(_)) => Ended::Aborted,
                            Err(_) => {
                                abandoned = true;
                                Ended::Aborted
                            }
                        }
                    }
                }
            }
        };
        if abandoned {
            tracing::warn!(
                target: "taskfab",
                run = %run.id,
                attempt,
                "an attempt did not end once aborted: it is abandoned and keeps its slots until it ends"
            );
        }

        // The logs of the attempt are written before its end is published.
        let _ = pump_stop.send(());
        let _ = pump.await;
        let last = log.close(self.now());
        self.write_logs(run.id, last).await;

        let cause = ctl.cause();
        self.finish_attempt(run.id, &task, ended, cause, abandoned, &secrets)
            .await;

        if abandoned {
            let inner = self.clone();
            let key = task.concurrency_key(&run.params);
            let name = task.name.clone();
            tokio::spawn(async move {
                let _ = handle.await;
                inner.release_slots(&mut inner.lock(), &name, key.as_ref());
                inner.wake_dispatcher.notify_one();
                inner.wake_drain.notify_one();
            });
        }
    }

    /// Writes log lines, then publishes them.
    pub(crate) async fn write_logs(&self, run: RunId, records: Vec<taskfab_api::LogRecord>) {
        if records.is_empty() {
            return;
        }
        let lines: Vec<LogLine> = records
            .iter()
            .map(|r| LogLine {
                run,
                record: r.clone(),
            })
            .collect();
        self.store_retry(|| self.store.append_logs(lines.clone()))
            .await;
        let now = self.now();
        let mut st = self.lock();
        for record in records {
            st.publish(
                now,
                EventPayload::RunLog {
                    run_id: run,
                    record,
                },
            );
        }
    }

    fn spawn_log_pump(
        self: Arc<Self>,
        log: Arc<AttemptLog>,
    ) -> (
        tokio::sync::oneshot::Sender<()>,
        tokio::task::JoinHandle<()>,
    ) {
        let (stop, mut stopped) = tokio::sync::oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            loop {
                let notified = log.notify.notified();
                let lines = log.take();
                self.write_logs(log.run, lines).await;
                tokio::select! {
                    () = notified => {}
                    _ = &mut stopped => {
                        let lines = log.take();
                        self.write_logs(log.run, lines).await;
                        return;
                    }
                }
            }
        });
        (stop, handle)
    }

    /// Decides the outcome of an attempt and records the run's next state.
    async fn finish_attempt(
        &self,
        run_id: RunId,
        task: &Arc<Task>,
        ended: Ended,
        cause: Option<Cause>,
        abandoned: bool,
        secrets: &[String],
    ) {
        let _w = self.writer.lock().await;
        let now = self.now();
        let (mut run, cancel) = {
            let st = self.lock();
            let Some(entry) = st.runs.get(&run_id) else {
                return;
            };
            (entry.run.clone(), entry.cancel.clone())
        };
        let policy = &task.entry.policy;
        let clean_error =
            |m: &str| redact(&text::clean_text(m, limits::ATTEMPT_ERROR_BYTES), secrets);

        // (attempt outcome, error, run state)
        let mut output = None;
        let (outcome, error) = match (&ended, cause) {
            (Ended::Result(HandlerResult::Panicked(m)), _) => {
                (AttemptOutcome::Panicked, Some(format!("panicked: {m}")))
            }
            (Ended::Result(HandlerResult::Ok(o)), _) => {
                let size = o.data.as_ref().map_or(0, |d| d.to_string().len());
                if size > self.config.output_bytes {
                    (
                        AttemptOutcome::OutputTooLarge,
                        Some(format!(
                            "the output data takes {size} bytes, more than the limit of {}",
                            self.config.output_bytes
                        )),
                    )
                } else {
                    let mut o = o.clone();
                    o.summary = o
                        .summary
                        .map(|s| redact(&text::clean_text(&s, limits::SHORT_TEXT_BYTES), secrets));
                    if let Some(d) = &mut o.data {
                        redact_value(d, secrets);
                    }
                    output = Some(o);
                    (AttemptOutcome::Succeeded, None)
                }
            }
            (Ended::Result(HandlerResult::OutputTooLarge), _) => (
                AttemptOutcome::OutputTooLarge,
                Some("the output data is over its size limit".to_owned()),
            ),
            (Ended::Result(HandlerResult::InvalidOutput(m)), _) => (
                AttemptOutcome::InvalidOutput,
                Some(format!("invalid output: {m}")),
            ),
            (Ended::Result(HandlerResult::Err(TaskError::Permanent(m))), None)
                if m.starts_with(INVALID_OUTPUT_PREFIX) =>
            {
                (AttemptOutcome::InvalidOutput, Some(m.clone()))
            }
            (_, Some(Cause::Cancel)) => (AttemptOutcome::Cancelled, Some("cancelled".to_owned())),
            (_, Some(Cause::Timeout)) => (AttemptOutcome::TimedOut, Some("timed out".to_owned())),
            (_, Some(Cause::Shutdown)) => (
                AttemptOutcome::Interrupted,
                Some("interrupted by a shutdown".to_owned()),
            ),
            (Ended::Result(HandlerResult::Err(TaskError::Retryable(m))), None) => {
                (AttemptOutcome::Retryable, Some(m.clone()))
            }
            (Ended::Result(HandlerResult::Err(TaskError::Permanent(m))), None) => {
                (AttemptOutcome::Permanent, Some(m.clone()))
            }
            (Ended::Result(HandlerResult::Err(TaskError::Cancelled)), None) => (
                AttemptOutcome::Permanent,
                Some("the handler acknowledged a cancellation nobody requested".to_owned()),
            ),
            (Ended::Aborted, None) => (AttemptOutcome::Permanent, Some("aborted".to_owned())),
        };
        let error = error.map(|e| clean_error(&e));

        // Close the attempt record.
        let unconsumed = run.attempts.iter().filter(|a| !a.consumed).count();
        let shutdown_free = outcome == AttemptOutcome::Interrupted
            && policy.on_interrupted == OnInterrupted::Requeue
            && unconsumed < policy.max_shutdown_requeues as usize;
        if let Some(record) = run.attempts.last_mut() {
            record.ended = Some(now);
            record.outcome = Some(outcome);
            record.error = error.clone();
            record.consumed = !shutdown_free;
            record.abandoned = abandoned;
        }
        if !shutdown_free {
            run.consumed_attempts += 1;
        }
        let left = run.consumed_attempts < policy.retries.max_attempts;
        let mut retry_at = None;
        run.state = match outcome {
            AttemptOutcome::Succeeded => RunState::Succeeded,
            AttemptOutcome::Cancelled => RunState::Cancelled,
            AttemptOutcome::Retryable | AttemptOutcome::TimedOut if left => {
                let delay = policy.retries.apply_jitter(
                    policy.retries.delay_after(run.consumed_attempts),
                    fastrand::f64(),
                );
                retry_at = Some(clock::add(now, delay));
                RunState::Retrying
            }
            AttemptOutcome::TimedOut => RunState::TimedOut,
            AttemptOutcome::Interrupted if shutdown_free => RunState::Queued,
            AttemptOutcome::Interrupted
                if policy.on_interrupted == OnInterrupted::Requeue && left =>
            {
                RunState::Queued
            }
            AttemptOutcome::Interrupted => RunState::Interrupted,
            _ => RunState::Failed,
        };
        match run.state {
            RunState::Queued => run.queued_at = now,
            RunState::Cancelled => {
                run.cancellation = Some(
                    cancel.unwrap_or_else(|| Cancellation::new(reserved_actors::ENGINE, None, now)),
                );
                run.finished = Some(now);
            }
            s if s.is_terminal() => run.finished = Some(now),
            _ => {}
        }
        if run.state.is_terminal()
            && run.state != RunState::Succeeded
            && run.state != RunState::Cancelled
        {
            run.error = error;
        }
        run.output = output;
        {
            let mut st = self.lock();
            if let Some(entry) = st.runs.get_mut(&run_id) {
                entry.attempt = None;
                entry.cancel = None;
                entry.progress = Default::default();
                entry.run.progress = None;
            }
            if !abandoned {
                let key = task.concurrency_key(&run.params);
                self.release_slots(&mut st, &task.name, key.as_ref());
            }
        }
        self.commit(run, retry_at).await;
        self.wake_dispatcher.notify_one();
        self.wake_drain.notify_one();
    }
}

/// What the dispatcher does with one candidate.
enum Decision {
    Stop,
    Skip,
    Fail(Run),
    Start(Run, Arc<Task>),
}

impl Inner {
    /// Takes the slots of a run that can start, under the state lock.
    fn decide_start(&self, st: &mut crate::engine::State, id: RunId, now: Timestamp) -> Decision {
        if st.running >= self.config.max_running {
            return Decision::Stop;
        }
        let Some(entry) = st.runs.get(&id) else {
            return Decision::Skip;
        };
        let (run, task, key) = (entry.run.clone(), entry.task.clone(), entry.key.clone());
        let Some(task) = task else {
            // A run of a task no longer in the catalogue fails at once.
            let mut r = run;
            r.state = RunState::Failed;
            r.finished = Some(now);
            r.error = Some(format!("unknown task {:?}", r.task.as_str()));
            return Decision::Fail(r);
        };
        if let Some(max) = task.entry.policy.max_concurrent
            && st.per_task.get(&task.name).copied().unwrap_or(0) >= max as usize
        {
            return Decision::Skip;
        }
        if let Some(k) = &key
            && st.keys_held.contains_key(k)
        {
            return Decision::Skip;
        }
        st.running += 1;
        *st.per_task.entry(task.name.clone()).or_default() += 1;
        if let Some(k) = &key {
            *st.keys_held.entry(k.clone()).or_default() += 1;
        }
        let mut r = run;
        r.state = RunState::Running;
        r.attempt += 1;
        r.started = r.started.or(Some(now));
        r.attempts.push(AttemptRecord::started(r.attempt, now));
        r.error = None;
        Decision::Start(r, task)
    }
}

/// When a `Queued` run became eligible: the latest of its `queued_at`, its `not_before`
/// and the end of its `after` run.
fn eligible_since(run: &Run, st: &crate::engine::State) -> Timestamp {
    let mut t = run.queued_at;
    if let Some(nb) = run.not_before {
        t = t.max(nb);
    }
    if let Some(after) = run.after
        && !st.runs.contains_key(&after)
        && let Some(done) = st
            .recent
            .iter()
            .find(|r| r.id == after)
            .and_then(|r| r.finished)
    {
        t = t.max(done);
    }
    t
}
