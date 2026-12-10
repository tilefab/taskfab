//! Writing transitions and log lines, and the store outage (ENGINE §13.3).
//!
//! A transition is stored, then published. While the store fails, transitions wait in a
//! bounded journal and log lines in a bounded hold, in order, and their events wait with
//! them: a run's actual state moves on (it decides what the engine does), while readers
//! keep seeing its published state. Once the store answers again, the journal is written,
//! then the held lines, each published once written; then the outage ends.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use jiff::Timestamp;
use taskfab_api::{EventPayload, LogLevel, LogRecord, Run, RunId, RunState};

use super::{Inner, Phase, State};
use crate::store::{LogLine, StoreError};

/// The bounds of a store outage.
#[derive(Debug, Clone, Copy)]
pub(crate) struct OutageLimits {
    pub(crate) transitions: usize,
    pub(crate) transition_bytes: usize,
    pub(crate) log_lines: usize,
    pub(crate) log_bytes: usize,
}

/// A transition not yet written.
#[derive(Debug, Clone)]
pub(crate) struct Held {
    run: Run,
    retry_at: Option<Timestamp>,
    bytes: usize,
}

/// The transitions not yet written, in order.
#[derive(Debug, Default)]
pub(crate) struct Journal {
    entries: VecDeque<Held>,
    bytes: usize,
}

impl Journal {
    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn holds(&self, run: RunId) -> bool {
        self.entries.iter().any(|h| h.run.id == run)
    }
}

/// A held log line, or the place of the lines of an attempt dropped beyond the bounds.
#[derive(Debug, Clone)]
enum HeldLog {
    Line(LogLine),
    Dropped {
        run: RunId,
        attempt: u32,
        line: u64,
        time: Timestamp,
    },
}

/// The log lines not yet written, in order.
#[derive(Debug, Default)]
pub(crate) struct LogHold {
    items: VecDeque<HeldLog>,
    lines: usize,
    bytes: usize,
    /// Lines dropped per attempt whose record is still in `items`.
    dropped: HashMap<(RunId, u32), u64>,
}

impl LogHold {
    pub(crate) fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    fn push(&mut self, lines: Vec<LogLine>, limits: &OutageLimits) {
        for line in lines {
            let size = line.record.message.len();
            if self.lines < limits.log_lines && self.bytes + size <= limits.log_bytes {
                self.lines += 1;
                self.bytes += size;
                self.items.push_back(HeldLog::Line(line));
                continue;
            }
            let key = (line.run, line.record.attempt);
            match self.dropped.get_mut(&key) {
                Some(n) => *n += 1,
                None => {
                    self.dropped.insert(key, 1);
                    self.items.push_back(HeldLog::Dropped {
                        run: line.run,
                        attempt: line.record.attempt,
                        line: line.record.line,
                        time: line.record.time,
                    });
                }
            }
        }
    }

    /// The first `max` items, as lines to write (dropped lines become one record).
    fn peek(&self, max: usize) -> Vec<LogLine> {
        self.items
            .iter()
            .take(max)
            .map(|item| match item {
                HeldLog::Line(line) => line.clone(),
                HeldLog::Dropped {
                    run,
                    attempt,
                    line,
                    time,
                } => LogLine {
                    run: *run,
                    record: LogRecord::new(
                        *attempt,
                        *line,
                        LogLevel::Warn,
                        "taskfab",
                        format!(
                            "{} log lines dropped: the store was unavailable",
                            self.dropped.get(&(*run, *attempt)).copied().unwrap_or(0)
                        ),
                        Vec::new(),
                        *time,
                    ),
                },
            })
            .collect()
    }

    /// Removes the first `n` items, once written.
    fn pop(&mut self, n: usize) {
        for _ in 0..n {
            match self.items.pop_front() {
                Some(HeldLog::Line(line)) => {
                    self.lines = self.lines.saturating_sub(1);
                    self.bytes = self.bytes.saturating_sub(line.record.message.len());
                }
                Some(HeldLog::Dropped { run, attempt, .. }) => {
                    self.dropped.remove(&(run, attempt));
                }
                None => return,
            }
        }
    }
}

/// Held lines written at once on recovery.
const LOG_BATCH: usize = 1_000;
/// The first and the longest wait between two probes of a failing store.
const PROBE_FIRST: Duration = Duration::from_millis(50);
const PROBE_MAX: Duration = Duration::from_secs(5);

impl State {
    /// Whether the store is written directly: no outage, nothing held.
    fn writes_directly(&self) -> bool {
        self.store_down.is_none() && self.journal.is_empty() && self.log_hold.is_empty()
    }

    /// Whether a transition the engine may put off (a start, a requeue, a queue timeout) can
    /// be made now: always outside an outage, while the journal has room during one. The
    /// final transition of a running attempt is always taken.
    pub(crate) fn may_write(&self, limits: &OutageLimits) -> bool {
        self.writes_directly()
            || (self.journal.entries.len() < limits.transitions
                && self.journal.bytes < limits.transition_bytes)
    }
}

impl Inner {
    /// Stores a transition, then publishes it; during an outage, holds both. The caller
    /// holds the writer lock.
    pub(crate) async fn commit(&self, mut run: Run, retry_at: Option<Timestamp>) {
        // Progress is kept in memory only.
        run.progress = None;
        if self.lock().writes_directly() {
            match self.store.record(run.clone()).await {
                Ok(()) => {
                    let mut st = self.lock();
                    self.publish_run(&mut st, run, retry_at);
                    return;
                }
                Err(e) => self.store_failed(&e),
            }
        }
        let mut st = self.lock();
        hold_run(&mut st, run, retry_at);
    }

    /// Writes log lines, then publishes them; during an outage, holds both.
    pub(crate) async fn write_logs(&self, run: RunId, records: Vec<LogRecord>) {
        if records.is_empty() {
            return;
        }
        let lines: Vec<LogLine> = records
            .into_iter()
            .map(|record| LogLine { run, record })
            .collect();
        if self.lock().writes_directly() {
            match self.store.append_logs(lines.clone()).await {
                Ok(()) => {
                    let now = self.now();
                    let mut st = self.lock();
                    publish_logs(&mut st, lines, now);
                    return;
                }
                Err(e) => self.store_failed(&e),
            }
        }
        let limits = self.config.outage;
        self.lock().log_hold.push(lines, &limits);
    }

    /// Records a store failure: the engine becomes `Degraded`, and a probe starts.
    pub(crate) fn store_failed(&self, e: &StoreError) {
        let mut st = self.lock();
        if st.store_down.is_some() {
            return;
        }
        st.store_down = Some(format!("store unavailable: {}", e.message));
        if st.phase == Phase::Running {
            let state = st.engine_state();
            st.publish(self.now(), EventPayload::EngineState { state });
        }
        drop(st);
        if let Some(inner) = self.arc() {
            tokio::spawn(inner.probe_store());
        }
    }

    /// Records that a write succeeded: the outage ends here only when nothing is held;
    /// otherwise the probe ends it, once what is held is written.
    pub(crate) fn store_recovered(&self) {
        let mut st = self.lock();
        if st.store_down.is_none() || !st.journal.is_empty() || !st.log_hold.is_empty() {
            return;
        }
        self.end_outage(&mut st);
    }

    fn end_outage(&self, st: &mut State) {
        st.store_down = None;
        if st.phase == Phase::Running {
            // `Running`, unless a stopped loop keeps the engine `Degraded`.
            let state = st.engine_state();
            st.publish(self.now(), EventPayload::EngineState { state });
        }
        // Fires and starts held back during the outage are due again.
        self.wake_scheduler.notify_one();
        self.wake_dispatcher.notify_one();
    }

    /// Probes the store with backoff until what is held is written. Paced by
    /// `tokio::time`: the retry interval decides no outcome (§6.4).
    async fn probe_store(self: Arc<Self>) {
        let mut delay = PROBE_FIRST;
        loop {
            tokio::time::sleep(delay).await;
            {
                let st = self.lock();
                if st.store_down.is_none() || st.phase == Phase::Stopped {
                    return;
                }
            }
            if self.store.probe().await.is_ok() && self.write_held().await {
                return;
            }
            delay = (delay * 2).min(PROBE_MAX);
        }
    }

    /// Writes the journal, then the held lines, publishing each once written; ends the
    /// outage once nothing is held. Returns whether it did.
    pub(crate) async fn write_held(&self) -> bool {
        let _w = self.writer.lock().await;
        loop {
            // The journal first: no client sees the logs of a start it has not seen.
            let next = self.lock().journal.entries.front().cloned();
            if let Some(held) = next {
                if self.store.record(held.run.clone()).await.is_err() {
                    return false;
                }
                let mut st = self.lock();
                if let Some(h) = st.journal.entries.pop_front() {
                    st.journal.bytes = st.journal.bytes.saturating_sub(h.bytes);
                }
                self.publish_held(&mut st, held.run, held.retry_at);
                continue;
            }
            let lines = self.lock().log_hold.peek(LOG_BATCH);
            if !lines.is_empty() {
                let n = lines.len();
                if self.store.append_logs(lines.clone()).await.is_err() {
                    return false;
                }
                let now = self.now();
                let mut st = self.lock();
                st.log_hold.pop(n);
                publish_logs(&mut st, lines, now);
                continue;
            }
            let mut st = self.lock();
            if st.journal.is_empty() && st.log_hold.is_empty() {
                if st.store_down.is_some() {
                    self.end_outage(&mut st);
                }
                return true;
            }
        }
    }

    /// Publishes a held transition once written.
    fn publish_held(&self, st: &mut State, run: Run, retry_at: Option<Timestamp>) {
        let now = self.now();
        let more = st.journal.holds(run.id);
        let tracked = st.runs.get(&run.id).is_some_and(|e| e.shown.is_some());
        if !tracked {
            self.publish_run(st, run, retry_at);
            return;
        }
        let payload = super::runs::run_payload(&run, retry_at, now);
        if more {
            if let Some(entry) = st.runs.get_mut(&run.id) {
                entry.shown = Some(run);
            }
            st.publish(now, payload);
            return;
        }
        // The last held transition of the run: its published state meets its actual one.
        if run.state.is_terminal() {
            self.publish_finished(st, run, payload, now);
            return;
        }
        let progress = st.runs.get_mut(&run.id).and_then(|entry| {
            entry.shown = None;
            entry.progress.last_sent = Some(tokio::time::Instant::now());
            (entry.run.state == RunState::Running)
                .then(|| entry.run.progress.clone())
                .flatten()
        });
        st.publish(now, payload);
        // The last progress held with the transition.
        if let Some(progress) = progress {
            st.publish(
                now,
                EventPayload::RunProgress {
                    run_id: run.id,
                    progress,
                },
            );
        }
    }
}

/// Holds a transition: the run's actual state moves on, its published state stays.
fn hold_run(st: &mut State, run: Run, retry_at: Option<Timestamp>) {
    let bytes = serde_json::to_vec(&run).map_or(0, |v| v.len());
    let mut was_waiting = None;
    if let Some(entry) = st.runs.get_mut(&run.id) {
        if entry.shown.is_none() {
            entry.shown = Some(entry.run.clone());
        }
        was_waiting = Some(is_waiting(entry.run.state));
        let progress = entry.run.progress.take();
        entry.run = run.clone();
        if entry.run.state == RunState::Running {
            entry.run.progress = progress;
        }
        entry.retry_at = retry_at;
    }
    match (was_waiting, is_waiting(run.state)) {
        (Some(false), true) => st.waiting += 1,
        (Some(true), false) => st.waiting = st.waiting.saturating_sub(1),
        _ => {}
    }
    st.journal.bytes += bytes;
    st.journal.entries.push_back(Held {
        run,
        retry_at,
        bytes,
    });
}

fn is_waiting(state: RunState) -> bool {
    matches!(state, RunState::Queued | RunState::Retrying)
}

fn publish_logs(st: &mut State, lines: Vec<LogLine>, now: Timestamp) {
    for line in lines {
        st.publish(
            now,
            EventPayload::RunLog {
                run_id: line.run,
                record: line.record,
            },
        );
    }
}
