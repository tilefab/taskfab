//! Schedules: triggers, policies and records.

use std::fmt;
use std::time::Duration;

use jiff::Timestamp;
use jiff::civil::DateTime;
use serde::{Deserialize, Serialize};

use crate::ids::{RunId, ScheduleId, ScheduleName, TaskName};

/// The time zone of a trigger that names none.
pub const UTC: &str = "UTC";

fn utc() -> String {
    UTC.to_owned()
}

/// When a schedule fires.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Trigger {
    /// A cron expression of 5 or 6 fields, in an IANA time zone.
    Cron {
        /// The expression, at most 256 bytes.
        expression: String,
        /// The IANA time zone name, at most 64 bytes.
        #[serde(default = "utc")]
        time_zone: String,
    },
    /// A fixed rate, counted from the previous nominal fire time.
    Interval {
        /// The period, at least 1 s.
        #[serde(with = "crate::serde_util::duration")]
        period: Duration,
        /// The first fire; absent: the schedule's creation.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        start: Option<Timestamp>,
    },
    /// A single fire at a local time in a time zone.
    Once {
        /// The local time, resolved by the engine (gaps and folds).
        local_time: DateTime,
        /// The IANA time zone name, at most 64 bytes.
        #[serde(default = "utc")]
        time_zone: String,
    },
}

impl Trigger {
    /// A cron trigger in UTC.
    pub fn cron(expression: impl Into<String>) -> Self {
        Self::Cron {
            expression: expression.into(),
            time_zone: utc(),
        }
    }

    /// A cron trigger in the time zone `time_zone`.
    pub fn cron_in(expression: impl Into<String>, time_zone: impl Into<String>) -> Self {
        Self::Cron {
            expression: expression.into(),
            time_zone: time_zone.into(),
        }
    }

    /// An interval trigger starting at the schedule's creation.
    pub fn every(period: Duration) -> Self {
        Self::Interval {
            period,
            start: None,
        }
    }

    /// A single fire at one instant.
    pub fn once_at(at: Timestamp) -> Self {
        Self::Once {
            local_time: jiff::tz::TimeZone::UTC.to_datetime(at),
            time_zone: utc(),
        }
    }

    /// A single fire at a local time in `time_zone`.
    pub fn once_local(local_time: DateTime, time_zone: impl Into<String>) -> Self {
        Self::Once {
            local_time,
            time_zone: time_zone.into(),
        }
    }

    /// The default misfire policy of this trigger.
    pub fn default_misfire(&self) -> MisfirePolicy {
        match self {
            Self::Once { .. } => MisfirePolicy::FireOnce,
            Self::Cron { .. } | Self::Interval { .. } => MisfirePolicy::Skip,
        }
    }
}

/// What a schedule does with fires later than the misfire grace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum MisfirePolicy {
    /// Skip them.
    Skip,
    /// One run for all of them.
    FireOnce,
    /// One run for each, up to `max` (at most 100).
    FireAll {
        /// The most runs.
        max: u32,
    },
}

/// What a fire does while a run of its schedule is not finished.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum OverlapPolicy {
    /// Skip the fire.
    #[default]
    Skip,
    /// Create the run, waiting for the unfinished one; at most one waits.
    Queue,
    /// Create the run.
    Allow,
}

/// Whether a schedule is defined in code or at runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleKind {
    /// Defined at build time; read-only except pause and resume.
    Code,
    /// Created through the API.
    Runtime,
}

/// The state of a schedule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ScheduleState {
    /// It fires.
    Active,
    /// It is disabled.
    Paused,
    /// A `Once` that fired or was skipped.
    Completed,
    /// Its task is not in the catalogue.
    Invalid,
}

/// Why a fire created no run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum SkipReason {
    /// The `overlap` policy.
    Overlap,
    /// The `misfire` policy.
    Misfire,
    /// The queue of waiting runs is full.
    QueueFull,
}

impl fmt::Display for SkipReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Overlap => "overlap",
            Self::Misfire => "misfire",
            Self::QueueFull => "queue full",
        })
    }
}

/// A schedule without its parameters, used by lists, snapshots and events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ScheduleSummary {
    /// Its id.
    pub id: ScheduleId,
    /// Its name; always set for a code schedule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<ScheduleName>,
    /// Code or runtime.
    pub kind: ScheduleKind,
    /// Its task.
    pub task: TaskName,
    /// When it fires.
    pub trigger: Trigger,
    /// Its misfire policy.
    pub misfire: MisfirePolicy,
    /// Its overlap policy.
    pub overlap: OverlapPolicy,
    /// Its jitter bound.
    #[serde(
        default,
        with = "crate::serde_util::opt_duration",
        skip_serializing_if = "Option::is_none"
    )]
    pub jitter: Option<Duration>,
    /// Whether it is enabled.
    pub enabled: bool,
    /// Its state.
    pub state: ScheduleState,
    /// Its last recorded fire (a manual fire is not recorded).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_fire: Option<Timestamp>,
    /// Its next fire times, at most 5.
    #[serde(default)]
    pub next_fires: Vec<Timestamp>,
    /// When it was created.
    pub created: Timestamp,
    /// Who created it.
    pub created_by: String,
    /// When it was last changed.
    pub updated: Timestamp,
    /// Who last changed it.
    pub updated_by: String,
}

impl ScheduleSummary {
    /// A new schedule, `Active` (or `Paused` when not enabled), without fires yet.
    #[allow(clippy::too_many_arguments, reason = "the fields of a schedule")]
    pub fn new(
        id: ScheduleId,
        name: Option<ScheduleName>,
        kind: ScheduleKind,
        task: TaskName,
        trigger: Trigger,
        misfire: MisfirePolicy,
        overlap: OverlapPolicy,
        jitter: Option<Duration>,
        enabled: bool,
        created: Timestamp,
        created_by: impl Into<String>,
    ) -> Self {
        let created_by = created_by.into();
        Self {
            id,
            name,
            kind,
            task,
            trigger,
            misfire,
            overlap,
            jitter,
            enabled,
            state: if enabled {
                ScheduleState::Active
            } else {
                ScheduleState::Paused
            },
            last_fire: None,
            next_fires: Vec::new(),
            created,
            updated: created,
            updated_by: created_by.clone(),
            created_by,
        }
    }

    /// The way to designate this schedule: its name if it has one, its id otherwise.
    pub fn reference(&self) -> crate::ScheduleRef {
        match &self.name {
            Some(name) => crate::ScheduleRef::Name(name.clone()),
            None => crate::ScheduleRef::Id(self.id),
        }
    }
}

/// The full record of a schedule.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Schedule {
    /// Every field but the parameters.
    #[serde(flatten)]
    pub summary: ScheduleSummary,
    /// Its parameters, secrets masked.
    pub params: serde_json::Value,
}

impl Schedule {
    /// A full record.
    pub fn new(summary: ScheduleSummary, params: serde_json::Value) -> Self {
        Self { summary, params }
    }
}

/// A new schedule, for `create_schedule` and for code schedules.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ScheduleSpec {
    /// Its name: required for a code schedule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<ScheduleName>,
    /// Its task.
    pub task: TaskName,
    /// Its parameters, a JSON object.
    pub params: serde_json::Value,
    /// When it fires.
    pub trigger: Trigger,
    /// Its misfire policy; absent: the trigger's default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub misfire: Option<MisfirePolicy>,
    /// Its overlap policy.
    #[serde(default)]
    pub overlap: OverlapPolicy,
    /// Its jitter bound.
    #[serde(
        default,
        with = "crate::serde_util::opt_duration",
        skip_serializing_if = "Option::is_none"
    )]
    pub jitter: Option<Duration>,
    /// Whether it starts enabled.
    #[serde(default = "default_enabled")]
    pub enabled: bool,
}

fn default_enabled() -> bool {
    true
}

impl ScheduleSpec {
    /// A schedule of `task` with empty parameters and the default policies.
    pub fn new(task: TaskName, trigger: Trigger) -> Self {
        Self {
            name: None,
            task,
            params: serde_json::Value::Object(serde_json::Map::new()),
            trigger,
            misfire: None,
            overlap: OverlapPolicy::default(),
            jitter: None,
            enabled: true,
        }
    }

    /// Sets the name.
    pub fn name(mut self, name: ScheduleName) -> Self {
        self.name = Some(name);
        self
    }

    /// Sets the parameters.
    pub fn params(mut self, params: serde_json::Value) -> Self {
        self.params = params;
        self
    }

    /// Sets the misfire policy.
    pub fn misfire(mut self, misfire: MisfirePolicy) -> Self {
        self.misfire = Some(misfire);
        self
    }

    /// Sets the overlap policy.
    pub fn overlap(mut self, overlap: OverlapPolicy) -> Self {
        self.overlap = overlap;
        self
    }

    /// Sets the jitter bound.
    pub fn jitter(mut self, jitter: Duration) -> Self {
        self.jitter = Some(jitter);
        self
    }

    /// Sets whether it starts enabled.
    pub fn enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }

    /// The misfire policy that applies: the given one, or the trigger's default.
    pub fn effective_misfire(&self) -> MisfirePolicy {
        self.misfire
            .unwrap_or_else(|| self.trigger.default_misfire())
    }
}

/// A change of a schedule: only the fields given change.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ScheduleUpdate {
    /// A new name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<ScheduleName>,
    /// A new task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<TaskName>,
    /// New parameters, replacing the stored ones as a whole.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<serde_json::Value>,
    /// A new trigger.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger: Option<Trigger>,
    /// A new misfire policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub misfire: Option<MisfirePolicy>,
    /// A new overlap policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overlap: Option<OverlapPolicy>,
    /// A new jitter bound; `Some(Duration::ZERO)` removes it.
    #[serde(
        default,
        with = "crate::serde_util::opt_duration",
        skip_serializing_if = "Option::is_none"
    )]
    pub jitter: Option<Duration>,
    /// Enable or disable it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
}

impl ScheduleUpdate {
    /// An update that changes nothing.
    pub fn new() -> Self {
        Self::default()
    }

    /// Changes the name.
    pub fn name(mut self, name: ScheduleName) -> Self {
        self.name = Some(name);
        self
    }

    /// Changes the task.
    pub fn task(mut self, task: TaskName) -> Self {
        self.task = Some(task);
        self
    }

    /// Replaces the parameters.
    pub fn params(mut self, params: serde_json::Value) -> Self {
        self.params = Some(params);
        self
    }

    /// Changes the trigger.
    pub fn trigger(mut self, trigger: Trigger) -> Self {
        self.trigger = Some(trigger);
        self
    }

    /// Changes the misfire policy.
    pub fn misfire(mut self, misfire: MisfirePolicy) -> Self {
        self.misfire = Some(misfire);
        self
    }

    /// Changes the overlap policy.
    pub fn overlap(mut self, overlap: OverlapPolicy) -> Self {
        self.overlap = Some(overlap);
        self
    }

    /// Changes the jitter bound.
    pub fn jitter(mut self, jitter: Duration) -> Self {
        self.jitter = Some(jitter);
        self
    }

    /// Enables or disables it.
    pub fn enabled(mut self, enabled: bool) -> Self {
        self.enabled = Some(enabled);
        self
    }
}

/// The result of `trigger_schedule`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum TriggerOutcome {
    /// A run was created.
    Fired {
        /// The new run.
        run: RunId,
    },
    /// The `overlap` policy skipped the fire.
    Skipped {
        /// Why.
        reason: SkipReason,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn once_defaults_to_fire_once() {
        let once = Trigger::once_at(Timestamp::UNIX_EPOCH);
        assert_eq!(once.default_misfire(), MisfirePolicy::FireOnce);
        assert_eq!(
            Trigger::cron("* * * * *").default_misfire(),
            MisfirePolicy::Skip
        );
    }

    #[test]
    fn a_cron_without_zone_is_utc() {
        let trigger: Trigger =
            serde_json::from_str(r#"{"cron":{"expression":"0 0 * * *"}}"#).unwrap();
        assert_eq!(trigger, Trigger::cron("0 0 * * *"));
        let json = serde_json::to_value(Trigger::every(Duration::from_secs(90))).unwrap();
        assert_eq!(json["interval"]["period"], "90s");
    }

    #[test]
    fn skip_reasons_read_as_text() {
        assert_eq!(SkipReason::QueueFull.to_string(), "queue full");
    }
}
