//! The mirrored state, and how snapshots and events change it.

use std::collections::{BTreeMap, VecDeque};

use taskfab_api::jiff::Timestamp;
use taskfab_api::{
    Catalogue, Cursor, Event, EventPayload, Info, RunId, RunState, RunSummary, ScheduleId,
    ScheduleSummary, Snapshot,
};

use crate::connection::ConnectionState;

/// A consistent copy of the mirrored state.
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct MirrorState {
    /// The engine's info, from the last snapshot; its `state` follows the events.
    pub info: Option<Info>,
    /// The catalogue.
    pub catalogue: Option<Catalogue>,
    /// The `Queued`, `Running` and `Retrying` runs, with the last progress the mirror knows.
    pub active_runs: BTreeMap<RunId, RunSummary>,
    /// The last finished runs, newest first, at most `MirrorOptions::finished_runs`.
    pub finished_runs: VecDeque<RunSummary>,
    /// Every schedule.
    pub schedules: BTreeMap<ScheduleId, ScheduleSummary>,
    /// The position of the last event or heartbeat applied.
    pub cursor: Option<Cursor>,
    /// The connection state, when the mirror follows a remote engine.
    pub connection: Option<ConnectionState>,
    /// When the mirror last knew its state to be current (a snapshot, an event or a
    /// heartbeat applied while following); absent before the first snapshot.
    pub as_of: Option<Timestamp>,
    /// Whether changes may be missing: before the first snapshot, while disconnected,
    /// and while resubscribing or resynchronizing. A UI must show it.
    pub stale: bool,
}

impl MirrorState {
    pub(crate) fn new() -> Self {
        Self {
            stale: true,
            ..Self::default()
        }
    }

    /// A run the mirror knows, active or recently finished.
    pub fn run(&self, id: RunId) -> Option<&RunSummary> {
        self.active_runs
            .get(&id)
            .or_else(|| self.finished_runs.iter().find(|r| r.id == id))
    }

    /// Every run the mirror knows: the active ones, then the finished ones.
    pub fn runs(&self) -> impl Iterator<Item = &RunSummary> {
        self.active_runs.values().chain(self.finished_runs.iter())
    }

    /// The schedule with this name, if any.
    pub fn schedule_named(&self, name: &str) -> Option<&ScheduleSummary> {
        self.schedules
            .values()
            .find(|s| s.name.as_ref().is_some_and(|n| n.as_str() == name))
    }

    /// Replaces the whole state with `snapshot`'s, keeping the connection state and the
    /// catalogue (fetched separately).
    pub(crate) fn replace(&mut self, snapshot: Snapshot, finished_cap: usize) {
        self.info = Some(snapshot.info);
        self.active_runs = snapshot
            .active_runs
            .into_iter()
            .map(|r| (r.id, r))
            .collect();
        self.finished_runs = snapshot
            .finished_runs
            .into_iter()
            .take(finished_cap)
            .collect();
        self.schedules = snapshot.schedules.into_iter().map(|s| (s.id, s)).collect();
        self.cursor = Some(snapshot.cursor);
        self.as_of = Some(Timestamp::now());
    }

    /// Applies one event, already checked against the cursor.
    pub(crate) fn apply(&mut self, event: &Event, finished_cap: usize) {
        match &event.payload {
            EventPayload::RunQueued { run } | EventPayload::RunRetrying { run, .. } => {
                let mut run = run.clone();
                run.progress = None;
                self.active_runs.insert(run.id, run);
            }
            EventPayload::RunStarted { run, .. } => {
                let mut run = run.clone();
                if run.progress.is_none() {
                    // A transition carries no progress; keep the one this attempt reported.
                    run.progress = self
                        .active_runs
                        .get(&run.id)
                        .filter(|old| old.state == RunState::Running && old.attempt == run.attempt)
                        .and_then(|old| old.progress.clone());
                }
                self.active_runs.insert(run.id, run);
            }
            EventPayload::RunFinished { run, .. } => {
                self.active_runs.remove(&run.id);
                self.finished_runs.retain(|r| r.id != run.id);
                let mut run = run.clone();
                run.progress = None;
                self.finished_runs.push_front(run);
                self.finished_runs.truncate(finished_cap);
            }
            EventPayload::RunProgress { run_id, progress } => {
                if let Some(run) = self.active_runs.get_mut(run_id) {
                    run.progress = Some(progress.clone());
                }
            }
            EventPayload::ScheduleChanged { schedule } => {
                self.schedules.insert(schedule.id, schedule.clone());
            }
            EventPayload::ScheduleFired { summary, .. } => {
                self.schedules.insert(summary.id, summary.clone());
            }
            EventPayload::ScheduleRemoved { schedule_id } => {
                self.schedules.remove(schedule_id);
            }
            EventPayload::EngineState { state } => {
                if let Some(info) = &mut self.info {
                    info.state = state.clone();
                }
            }
            // Logs are not mirrored (rule 8), and a later payload kind changes nothing
            // this version knows.
            _ => {}
        }
        self.cursor = Some(event.cursor());
        self.as_of = Some(Timestamp::now());
    }
}
