//! The types the methods of `EngineApi` take or return, besides the records.

use std::time::Duration;

use jiff::Timestamp;
use serde::{Deserialize, Serialize};

use crate::ids::{IdSuffix, TaskName};
use crate::limits;
use crate::policy::ExecutionPolicy;
use crate::run::{Origin, Priority, RunState, RunSummary};

/// The actors the engine reserves for itself.
pub mod reserved_actors {
    /// A scheduled fire.
    pub const SCHEDULER: &str = "scheduler";
    /// The engine itself (`queue_timeout`, recovery).
    pub const ENGINE: &str = "engine";
    /// The prefix of the actor of a run submitted by a task: `run:<run id>`.
    pub const RUN_PREFIX: &str = "run:";

    /// Whether `actor` is reserved.
    pub fn is_reserved(actor: &str) -> bool {
        actor == SCHEDULER || actor == ENGINE || actor.starts_with(RUN_PREFIX)
    }
}

/// Why an actor was refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ActorError {
    /// Empty.
    #[error("the actor is empty")]
    Empty,
    /// Longer than 256 bytes.
    #[error("the actor is longer than {} bytes", limits::ACTOR_BYTES)]
    TooLong,
    /// Holds a control or bidirectional formatting character.
    #[error("the actor holds a control character")]
    ControlCharacter,
    /// One of the engine's own actors.
    #[error("the actor {0:?} is reserved by the engine")]
    Reserved(String),
}

/// Checks an actor given by a caller.
pub fn check_actor(actor: &str) -> Result<(), ActorError> {
    if actor.is_empty() {
        return Err(ActorError::Empty);
    }
    if actor.len() > limits::ACTOR_BYTES {
        return Err(ActorError::TooLong);
    }
    if actor.chars().any(crate::text::is_forbidden_in_actor) {
        return Err(ActorError::ControlCharacter);
    }
    if reserved_actors::is_reserved(actor) {
        return Err(ActorError::Reserved(actor.to_owned()));
    }
    Ok(())
}

/// Who makes a call, passed to every method of `EngineApi`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CallContext {
    actor: String,
    via_transport: bool,
}

impl CallContext {
    /// The context of a call made in process by `actor`.
    pub fn local(actor: impl Into<String>) -> Result<Self, ActorError> {
        let actor = actor.into();
        check_actor(&actor)?;
        Ok(Self {
            actor,
            via_transport: false,
        })
    }

    /// The context of a call a transport forwards for `identity`.
    pub fn remote(identity: impl Into<String>) -> Result<Self, ActorError> {
        let actor = identity.into();
        check_actor(&actor)?;
        Ok(Self {
            actor,
            via_transport: true,
        })
    }

    /// Who makes the call.
    pub fn actor(&self) -> &str {
        &self.actor
    }

    /// Whether the call came through a transport.
    pub fn via_transport(&self) -> bool {
        self.via_transport
    }
}

/// A registered task, as the catalogue shows it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct TaskEntry {
    /// Its name.
    pub name: TaskName,
    /// Its description, at most 4 KiB.
    pub description: String,
    /// Its parameter JSON Schema; absent: the task takes `{}`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params_schema: Option<serde_json::Value>,
    /// Its execution policy.
    pub policy: ExecutionPolicy,
    /// Its tags, at most 16 of 64 bytes.
    #[serde(default)]
    pub tags: Vec<String>,
}

impl TaskEntry {
    /// A catalogue entry.
    pub fn new(
        name: TaskName,
        description: impl Into<String>,
        params_schema: Option<serde_json::Value>,
        policy: ExecutionPolicy,
        tags: Vec<String>,
    ) -> Self {
        Self {
            name,
            description: description.into(),
            params_schema,
            policy,
            tags,
        }
    }
}

/// The registered tasks.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Catalogue {
    /// A hash of the catalogue's content.
    pub version: String,
    /// The tasks, by name.
    pub tasks: Vec<TaskEntry>,
}

impl Catalogue {
    /// A catalogue.
    pub fn new(version: impl Into<String>, tasks: Vec<TaskEntry>) -> Self {
        Self {
            version: version.into(),
            tasks,
        }
    }

    /// The task named `name`.
    pub fn task(&self, name: &str) -> Option<&TaskEntry> {
        self.tasks.iter().find(|t| t.name.as_str() == name)
    }
}

/// The options of `submit`; none is set by default.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct SubmitOptions {
    /// The run's priority; absent: the task's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<Priority>,
    /// A key that makes a repeated submit return the first run; at most 128 bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// The run is not eligible before this time; at most 366 days ahead.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_before: Option<Timestamp>,
}

impl SubmitOptions {
    /// No option.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the priority.
    pub fn priority(mut self, priority: Priority) -> Self {
        self.priority = Some(priority);
        self
    }

    /// Sets the idempotency key.
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    /// Sets the time before which the run is not eligible.
    pub fn not_before(mut self, at: Timestamp) -> Self {
        self.not_before = Some(at);
        self
    }
}

/// A time range; each bound is optional, `from` included and `to` excluded.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct TimeRange {
    /// The first instant included.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<Timestamp>,
    /// The first instant excluded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to: Option<Timestamp>,
}

impl TimeRange {
    /// A range.
    pub fn new(from: Option<Timestamp>, to: Option<Timestamp>) -> Self {
        Self { from, to }
    }

    /// Whether `t` is in the range.
    pub fn contains(&self, t: Timestamp) -> bool {
        self.from.is_none_or(|from| t >= from) && self.to.is_none_or(|to| t < to)
    }
}

/// The filter of `list_runs`: absent or empty fields select everything; the fields combine
/// with AND.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct RunFilter {
    /// The states.
    #[serde(default)]
    pub states: Vec<RunState>,
    /// The tasks.
    #[serde(default)]
    pub tasks: Vec<TaskName>,
    /// The origin.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<Origin>,
    /// The creation time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created: Option<TimeRange>,
    /// A suffix of the run id, at least 8 hexadecimal digits, hyphens ignored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id_suffix: Option<String>,
}

impl RunFilter {
    /// Every run.
    pub fn new() -> Self {
        Self::default()
    }

    /// Selects these states.
    pub fn states(mut self, states: impl IntoIterator<Item = RunState>) -> Self {
        self.states = states.into_iter().collect();
        self
    }

    /// Selects these tasks.
    pub fn tasks(mut self, tasks: impl IntoIterator<Item = TaskName>) -> Self {
        self.tasks = tasks.into_iter().collect();
        self
    }

    /// Selects this origin.
    pub fn origin(mut self, origin: Origin) -> Self {
        self.origin = Some(origin);
        self
    }

    /// Selects this creation time range.
    pub fn created(mut self, range: TimeRange) -> Self {
        self.created = Some(range);
        self
    }

    /// Selects the ids ending with this suffix.
    pub fn id_suffix(mut self, suffix: impl Into<String>) -> Self {
        self.id_suffix = Some(suffix.into());
        self
    }

    /// The parsed id suffix; an error for one too short or not hexadecimal.
    pub fn parsed_suffix(&self) -> Result<Option<IdSuffix>, crate::IdError> {
        self.id_suffix.as_deref().map(str::parse).transpose()
    }

    /// Whether `run` passes the filter, given its parsed suffix.
    pub fn matches(&self, run: &RunSummary, suffix: Option<&IdSuffix>) -> bool {
        (self.states.is_empty() || self.states.contains(&run.state))
            && (self.tasks.is_empty() || self.tasks.contains(&run.task))
            && self.origin.is_none_or(|o| o == run.origin)
            && self.created.is_none_or(|r| r.contains(run.created))
            && suffix.is_none_or(|s| run.id.matches(s))
    }
}

/// A page request of `list_runs` or `run_logs`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PageRequest {
    /// The most items; absent or 0: the engine's maximum.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_size: Option<u32>,
    /// The token of the previous page; absent: the first page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_token: Option<String>,
}

impl PageRequest {
    /// The first page, at the engine's maximum size.
    pub fn first() -> Self {
        Self::default()
    }

    /// Sets the page size.
    pub fn size(mut self, size: u32) -> Self {
        self.page_size = Some(size);
        self
    }

    /// Asks for the page after the one that returned `token`.
    pub fn after(mut self, token: impl Into<String>) -> Self {
        self.page_token = Some(token.into());
        self
    }
}

/// A page of items.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Page<T> {
    /// The items.
    pub items: Vec<T>,
    /// The token of the next page; absent: the last page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_page_token: Option<String>,
}

impl<T> Page<T> {
    /// A page.
    pub fn new(items: Vec<T>, next_page_token: Option<String>) -> Self {
        Self {
            items,
            next_page_token,
        }
    }
}

/// How the engine stops.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ShutdownMode {
    /// Stop starting runs, wait up to `grace` for the running ones, then interrupt them.
    Drain {
        /// How long to wait.
        #[serde(with = "crate::serde_util::duration")]
        grace: Duration,
    },
    /// `Drain` with a grace of zero.
    Now,
}

impl ShutdownMode {
    /// The grace of this mode.
    pub fn grace(self) -> Duration {
        match self {
            Self::Drain { grace } => grace,
            Self::Now => Duration::ZERO,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn actors_are_checked() {
        assert!(CallContext::local("token:alice").is_ok());
        assert_eq!(CallContext::local(""), Err(ActorError::Empty));
        assert_eq!(
            CallContext::local("a".repeat(257)),
            Err(ActorError::TooLong)
        );
        assert!(CallContext::local("a".repeat(256)).is_ok());
        assert_eq!(
            CallContext::local("a\nb"),
            Err(ActorError::ControlCharacter)
        );
        for reserved in ["scheduler", "engine", "run:0190"] {
            assert!(matches!(
                CallContext::remote(reserved),
                Err(ActorError::Reserved(_))
            ));
        }
        assert!(CallContext::remote("cert:CN=ops").unwrap().via_transport());
    }

    #[test]
    fn time_ranges_include_from_and_exclude_to() {
        let t = |s| Timestamp::from_second(s).unwrap();
        let range = TimeRange::new(Some(t(10)), Some(t(20)));
        assert!(range.contains(t(10)));
        assert!(range.contains(t(19)));
        assert!(!range.contains(t(20)));
        assert!(!range.contains(t(9)));
        assert!(TimeRange::default().contains(t(0)));
    }
}
