//! The engine: its builder, its lifecycle and its shared state.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use jiff::Timestamp;
use taskfab_api::limits::defaults;
use taskfab_api::{
    ApiError, Caller, EngineApi, EngineInstance, EngineState, EventPayload, Info, Limits, Run,
    RunId, RunSummary, ScheduleId, ScheduleName, ScheduleSpec, TaskName, capabilities,
};
use tokio::sync::{Notify, oneshot, watch};

use crate::bus::{Bus, BusLimits};
use crate::catalogue::{Task, Tasks};
use crate::clock::{Clock, SystemClock};
use crate::logs::LogLimits;
use crate::store::{MemoryStore, Retention, Store, StoreError};
use crate::task::TaskSpec;

mod api;
pub(crate) mod outage;
pub(crate) mod runs;
pub(crate) mod schedules;
mod start;
mod supervise;

/// Why `EngineBuilder::build` failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum BuildError {
    /// Two tasks have the same name.
    #[error("two tasks are named {task}")]
    DuplicateTask {
        /// The name.
        task: String,
    },
    /// Two code schedules have the same name.
    #[error("two code schedules are named {schedule}")]
    DuplicateSchedule {
        /// The name.
        schedule: String,
    },
    /// A name does not follow the syntax of names.
    #[error("invalid name {name:?}: {reason}")]
    InvalidName {
        /// The name.
        name: String,
        /// Why.
        reason: String,
    },
    /// A parameter schema cannot be used.
    #[error("invalid parameter schema of task {task}: {reason}")]
    InvalidSchema {
        /// The task.
        task: String,
        /// Why.
        reason: String,
    },
    /// A process definition is invalid.
    #[error("invalid process definition of task {task}: {reason}")]
    InvalidProcess {
        /// The task.
        task: String,
        /// Why.
        reason: String,
    },
    /// A code schedule is invalid.
    #[error("invalid code schedule {schedule}: {reason}")]
    InvalidSchedule {
        /// The schedule (its name, or its task when it has none).
        schedule: String,
        /// Why.
        reason: String,
    },
    /// The catalogue is over one of its bounds.
    #[error("catalogue too large: {what}")]
    CatalogueTooLarge {
        /// What is over its bound.
        what: String,
    },
    /// More code schedules than the schedule limit.
    #[error("limit reached: {limit}")]
    LimitReached {
        /// The limit and its value.
        limit: String,
    },
    /// A setting is beyond its bounds.
    #[error("invalid setting {setting}: {reason}")]
    InvalidSetting {
        /// The setting.
        setting: String,
        /// Why.
        reason: String,
    },
}

/// Why `Engine::start` failed. Nothing is running after an error.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum StartError {
    /// A code schedule's name is held by a runtime schedule in the store.
    #[error(
        "the code schedule {code_schedule} has the name of the runtime schedule {runtime_schedule}"
    )]
    AlreadyExists {
        /// The code schedule's name.
        code_schedule: ScheduleName,
        /// The runtime schedule's id.
        runtime_schedule: ScheduleId,
    },
    /// The store could not be read for recovery.
    #[error("cannot read the store: {0}")]
    Store(StoreError),
    /// `start` was already called.
    #[error("the engine was already started")]
    AlreadyStarted,
    /// A shutdown came before `start`.
    #[error("the engine was stopped before it started")]
    Stopped,
}

/// The settings of an engine.
#[derive(Debug, Clone)]
pub(crate) struct Config {
    pub(crate) name: String,
    pub(crate) max_running: usize,
    pub(crate) max_waiting: usize,
    pub(crate) params_bytes: usize,
    pub(crate) output_bytes: usize,
    pub(crate) progress_period: Duration,
    pub(crate) bus: BusLimits,
    pub(crate) logs: LogLimits,
    pub(crate) snapshot_finished_max: u32,
    pub(crate) clock_tolerance: Duration,
    pub(crate) misfire_grace: Duration,
    pub(crate) sleep_step: Duration,
    pub(crate) retention: Retention,
    pub(crate) purge_every: Duration,
    pub(crate) max_schedules: usize,
    pub(crate) run_page: u32,
    pub(crate) log_page_lines: u32,
    pub(crate) log_page_bytes: usize,
    pub(crate) outage: outage::OutageLimits,
}

impl Default for Config {
    fn default() -> Self {
        let cpus = std::thread::available_parallelism().map_or(1, std::num::NonZero::get);
        Self {
            name: std::env::current_exe()
                .ok()
                .and_then(|p| p.file_stem().map(|s| s.to_string_lossy().into_owned()))
                .unwrap_or_else(|| "taskfab".to_owned()),
            max_running: cpus * 2,
            max_waiting: defaults::WAITING_RUNS as usize,
            params_bytes: defaults::PARAMS_BYTES,
            output_bytes: defaults::OUTPUT_DATA_BYTES,
            progress_period: defaults::PROGRESS_PERIOD,
            bus: BusLimits {
                ring: defaults::RING_BUFFER_EVENTS,
                queue_events: defaults::SUBSCRIBER_QUEUE_EVENTS,
                queue_bytes: defaults::SUBSCRIBER_QUEUE_BYTES,
                total_bytes: defaults::SUBSCRIBER_QUEUES_TOTAL_BYTES,
                subscribers: defaults::SUBSCRIBERS,
                reserved_local: defaults::RESERVED_LOCAL_SUBSCRIBERS,
                heartbeat: defaults::HEARTBEAT,
            },
            logs: LogLimits {
                lines: defaults::LOG_LINES_PER_ATTEMPT,
                bytes: defaults::LOG_BYTES_PER_ATTEMPT,
            },
            snapshot_finished_max: defaults::SNAPSHOT_FINISHED_RUNS_MAX,
            clock_tolerance: defaults::CLOCK_TOLERANCE,
            misfire_grace: defaults::MISFIRE_GRACE,
            sleep_step: defaults::SCHEDULER_SLEEP_STEP,
            retention: Retention {
                age: defaults::RETENTION_AGE,
                per_task: defaults::RETENTION_PER_TASK,
                log_age: defaults::LOG_RETENTION,
                key_window: defaults::IDEMPOTENCY_WINDOW,
                max_keys: defaults::IDEMPOTENCY_KEYS,
            },
            purge_every: Duration::from_secs(3600),
            max_schedules: defaults::SCHEDULES,
            run_page: defaults::RUN_PAGE_SIZE,
            log_page_lines: defaults::LOG_PAGE_LINES,
            log_page_bytes: defaults::LOG_PAGE_BYTES,
            outage: outage::OutageLimits {
                transitions: defaults::OUTAGE_JOURNAL_TRANSITIONS,
                transition_bytes: defaults::OUTAGE_JOURNAL_BYTES,
                log_lines: defaults::OUTAGE_LOG_LINES,
                log_bytes: defaults::OUTAGE_LOG_BYTES,
            },
        }
    }
}

/// Builds an engine. `build` is synchronous and never reads the store.
#[derive(Debug)]
pub struct EngineBuilder {
    config: Config,
    tasks: Vec<TaskSpec>,
    schedules: Vec<ScheduleSpec>,
    store: Option<Arc<dyn Store>>,
    clock: Option<Arc<dyn Clock>>,
    errors: Vec<BuildError>,
}

macro_rules! setting {
    ($(#[$doc:meta])* $method:ident, $field:ident, $ty:ty, $max:expr) => {
        $(#[$doc])*
        pub fn $method(mut self, value: $ty) -> Self {
            let max: Option<$ty> = $max;
            if max.is_some_and(|max| value > max) {
                self.errors.push(BuildError::InvalidSetting {
                    setting: stringify!($method).to_owned(),
                    reason: format!("{value:?} is over the maximum {max:?}"),
                });
            } else {
                self.config.$field = value;
            }
            self
        }
    };
}

impl EngineBuilder {
    fn new() -> Self {
        Self {
            config: Config::default(),
            tasks: Vec::new(),
            schedules: Vec::new(),
            store: None,
            clock: None,
            errors: Vec::new(),
        }
    }

    /// The display name shown by consoles (default: the executable's name).
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.config.name = name.into();
        self
    }

    /// Registers a task.
    pub fn task(mut self, task: TaskSpec) -> Self {
        self.tasks.push(task);
        self
    }

    /// Defines a code schedule; it must have a name.
    pub fn schedule(mut self, schedule: ScheduleSpec) -> Self {
        self.schedules.push(schedule);
        self
    }

    /// Sets the store (default: a `MemoryStore`).
    pub fn store(mut self, store: impl Store) -> Self {
        self.store = Some(Arc::new(store));
        self
    }

    /// Sets the store, shared.
    pub fn shared_store(mut self, store: Arc<dyn Store>) -> Self {
        self.store = Some(store);
        self
    }

    /// Sets the clock (default: the system clock).
    pub fn clock(mut self, clock: impl Clock) -> Self {
        self.clock = Some(Arc::new(clock));
        self
    }

    setting!(
        /// Runs running at once (default: CPUs × 2).
        max_running,
        max_running,
        usize,
        None
    );
    setting!(
        /// Waiting runs (default 10 000).
        max_waiting_runs,
        max_waiting,
        usize,
        None
    );
    setting!(
        /// The size of parameters, in bytes (default 64 KiB).
        max_params_bytes,
        params_bytes,
        usize,
        None
    );
    setting!(
        /// The size of output data, in bytes (default 256 KiB).
        max_output_bytes,
        output_bytes,
        usize,
        None
    );
    setting!(
        /// At most one progress event per run per this period (default 250 ms).
        progress_period,
        progress_period,
        Duration,
        None
    );
    setting!(
        /// The misfire grace (default 60 s).
        misfire_grace,
        misfire_grace,
        Duration,
        None
    );
    setting!(
        /// The clock tolerance (default 2 s).
        clock_tolerance,
        clock_tolerance,
        Duration,
        None
    );
    setting!(
        /// The schedule limit (default 1 000).
        max_schedules,
        max_schedules,
        usize,
        None
    );

    /// The ring buffer of state events (default 10 000).
    pub fn event_buffer(mut self, events: usize) -> Self {
        self.config.bus.ring = events.max(1);
        self
    }

    /// One subscriber queue, in events and bytes (default 1 024 and 4 MiB, at most 64 MiB).
    pub fn subscriber_queue(mut self, events: usize, bytes: usize) -> Self {
        if bytes > 64 * 1024 * 1024 {
            self.errors.push(BuildError::InvalidSetting {
                setting: "subscriber_queue".to_owned(),
                reason: "over 64 MiB".to_owned(),
            });
        } else {
            self.config.bus.queue_events = events.max(1);
            self.config.bus.queue_bytes = bytes;
        }
        self
    }

    /// The journal of transitions held during a store outage, in transitions and bytes
    /// (default 10 000 and 64 MiB, at most 1 GiB). Beyond it no new attempt starts; the
    /// final transition of a running attempt always has room.
    pub fn outage_journal(mut self, transitions: usize, bytes: usize) -> Self {
        if bytes > defaults::OUTAGE_BYTES_MAX {
            self.errors.push(BuildError::InvalidSetting {
                setting: "outage_journal".to_owned(),
                reason: "over 1 GiB".to_owned(),
            });
        } else {
            self.config.outage.transitions = transitions.max(1);
            self.config.outage.transition_bytes = bytes;
        }
        self
    }

    /// The log lines held during a store outage, in lines and bytes (default 100 000 and
    /// 64 MiB, at most 1 GiB). Beyond it lines are dropped, with one record per attempt
    /// stating how many.
    pub fn outage_logs(mut self, lines: usize, bytes: usize) -> Self {
        if bytes > defaults::OUTAGE_BYTES_MAX {
            self.errors.push(BuildError::InvalidSetting {
                setting: "outage_logs".to_owned(),
                reason: "over 1 GiB".to_owned(),
            });
        } else {
            self.config.outage.log_lines = lines;
            self.config.outage.log_bytes = bytes;
        }
        self
    }

    /// The heartbeat period of subscriptions (default 15 s).
    pub fn heartbeat(mut self, period: Duration) -> Self {
        self.config.bus.heartbeat = period;
        self
    }

    /// Log lines and bytes kept per attempt (default 10 000 and 10 MiB).
    pub fn logs_per_attempt(mut self, lines: u64, bytes: usize) -> Self {
        self.config.logs = LogLimits { lines, bytes };
        self
    }

    /// Retention of finished runs: their age and count per task (default 30 days, 1 000).
    pub fn retention(mut self, age: Duration, per_task: usize) -> Self {
        self.config.retention.age = age;
        self.config.retention.per_task = per_task;
        self
    }

    /// Retention of logs (default 7 days).
    pub fn log_retention(mut self, age: Duration) -> Self {
        self.config.retention.log_age = age;
        self
    }

    /// How long idempotency keys are kept, and how many (default 24 h, 100 000).
    pub fn idempotency(mut self, window: Duration, max_keys: usize) -> Self {
        self.config.retention.key_window = window;
        self.config.retention.max_keys = max_keys;
        self
    }

    /// Checks everything and builds the engine. Never reads the store.
    pub fn build(self) -> Result<Engine, BuildError> {
        if let Some(e) = self.errors.into_iter().next() {
            return Err(e);
        }
        let tasks = Tasks::build(self.tasks)?;
        let config = self.config;
        let clock = self.clock.unwrap_or_else(|| Arc::new(SystemClock::new()));
        let code = schedules::check_code_schedules(self.schedules, &tasks, &config, clock.now())?;
        let instance = EngineInstance::generate();
        let store = self.store.unwrap_or_else(|| Arc::new(MemoryStore::new()));
        let (stopped, _) = watch::channel(false);
        let inner = Arc::new_cyclic(|me| Inner {
            me: me.clone(),
            state: Mutex::new(State {
                phase: Phase::Built,
                store_down: None,
                bus: Bus::new(instance, config.bus.clone()),
                runs: HashMap::new(),
                recent: VecDeque::new(),
                schedules: HashMap::new(),
                names: HashMap::new(),
                running: 0,
                per_task: HashMap::new(),
                keys_held: HashMap::new(),
                waiting: 0,
                waiters: HashMap::new(),
                drain_deadline: None,
                journal: outage::Journal::default(),
                log_hold: outage::LogHold::default(),
                loops_down: Default::default(),
                #[cfg(any(test, feature = "testing"))]
                loop_faults: Default::default(),
            }),
            writer: tokio::sync::Mutex::new(()),
            wake_dispatcher: Notify::new(),
            wake_scheduler: Notify::new(),
            wake_drain: Notify::new(),
            stopped,
            tasks,
            code_schedules: code,
            config,
            store,
            clock,
            instance,
        });
        Ok(Engine { inner })
    }
}

/// The engine: build it, `start` it, use it through `api()`.
#[derive(Debug, Clone)]
pub struct Engine {
    pub(crate) inner: Arc<Inner>,
}

impl Engine {
    /// A builder.
    pub fn builder() -> EngineBuilder {
        EngineBuilder::new()
    }

    /// Checks the code schedules against the store, recovers the stored runs, then starts
    /// the scheduler and the executor.
    pub async fn start(&self) -> Result<(), StartError> {
        start::start(&self.inner).await
    }

    /// The in-process implementation of `EngineApi`, cheap to clone.
    pub fn api(&self) -> Arc<dyn EngineApi> {
        Arc::new(api::LocalApi(self.inner.clone()))
    }

    /// Test hook: makes an internal loop (`"dispatcher"`, `"scheduler"` or `"purge"`)
    /// panic at its next turn, to test its supervision.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn fail_loop(&self, name: &str) {
        match name {
            "dispatcher" => self.inner.fail_loop("dispatcher"),
            "scheduler" => self.inner.fail_loop("scheduler"),
            "purge" => self.inner.fail_loop("purge"),
            _ => {}
        }
    }

    /// Completes once the engine is stopped.
    pub async fn stopped(&self) {
        let mut rx = self.inner.stopped.subscribe();
        let _ = rx.wait_for(|stopped| *stopped).await;
    }

    /// The engine instance.
    pub fn instance(&self) -> EngineInstance {
        self.inner.instance
    }
}

/// The lifecycle phase.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Phase {
    Built,
    Starting,
    Running,
    Draining,
    Stopped,
}

/// Why an attempt was told to stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Cause {
    Cancel,
    Timeout,
    Shutdown,
}

/// The control of a running attempt.
#[derive(Debug, Clone)]
pub(crate) struct AttemptCtl {
    pub(crate) token: tokio_util::sync::CancellationToken,
    pub(crate) cause: Arc<Mutex<Option<Cause>>>,
}

impl AttemptCtl {
    /// Records the first cause and fires the token.
    pub(crate) fn stop(&self, cause: Cause) {
        let mut c = self.cause.lock().unwrap_or_else(|e| e.into_inner());
        if c.is_none() {
            *c = Some(cause);
        }
        drop(c);
        self.token.cancel();
    }

    pub(crate) fn cause(&self) -> Option<Cause> {
        *self.cause.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// An active run, as published.
#[derive(Debug)]
pub(crate) struct RunEntry {
    /// The record, with clear parameters.
    pub(crate) run: Run,
    pub(crate) task: Option<Arc<Task>>,
    pub(crate) secrets: Vec<String>,
    pub(crate) retry_at: Option<Timestamp>,
    pub(crate) attempt: Option<AttemptCtl>,
    pub(crate) cancel: Option<taskfab_api::Cancellation>,
    pub(crate) key: Option<String>,
    pub(crate) progress: runs::ProgressState,
    /// The published record while transitions of the run wait in the outage journal;
    /// `run` is then its actual state.
    pub(crate) shown: Option<Run>,
}

impl RunEntry {
    /// The record readers see: the published one.
    pub(crate) fn visible(&self) -> &Run {
        self.shown.as_ref().unwrap_or(&self.run)
    }
}

/// A schedule, as published.
#[derive(Debug)]
pub(crate) struct ScheduleEntry {
    pub(crate) stored: crate::store::StoredSchedule,
    pub(crate) compiled: Option<crate::triggers::Compiled>,
    /// The next nominal fire time and the time it fires, jitter included.
    pub(crate) due: Option<(Timestamp, Timestamp)>,
}

/// The published state of the engine, under a lock never held across an `.await`.
#[derive(Debug)]
pub(crate) struct State {
    pub(crate) phase: Phase,
    /// Set while the store fails: the reason.
    pub(crate) store_down: Option<String>,
    pub(crate) bus: Bus,
    pub(crate) runs: HashMap<RunId, RunEntry>,
    /// The last finished runs, newest first.
    pub(crate) recent: VecDeque<RunSummary>,
    pub(crate) schedules: HashMap<ScheduleId, ScheduleEntry>,
    pub(crate) names: HashMap<ScheduleName, ScheduleId>,
    pub(crate) running: usize,
    pub(crate) per_task: HashMap<TaskName, usize>,
    pub(crate) keys_held: HashMap<String, usize>,
    pub(crate) waiting: usize,
    pub(crate) waiters: HashMap<RunId, Vec<oneshot::Sender<Result<Run, ApiError>>>>,
    pub(crate) drain_deadline: Option<Timestamp>,
    /// Transitions not yet written, during a store outage.
    pub(crate) journal: outage::Journal,
    /// Log lines not yet written, during a store outage.
    pub(crate) log_hold: outage::LogHold,
    /// The internal loops that stopped and wait to restart, with why.
    pub(crate) loops_down: std::collections::BTreeMap<&'static str, String>,
    /// Loops a test asked to fail.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) loop_faults: std::collections::BTreeSet<&'static str>,
}

impl State {
    /// Publishes an event, finding the task of progress and log payloads.
    pub(crate) fn publish(&mut self, time: Timestamp, payload: EventPayload) {
        let State { bus, runs, .. } = self;
        bus.publish(time, payload, &|p| {
            p.run_id()
                .and_then(|id| runs.get(&id))
                .map(|e| e.run.task.clone())
        });
    }

    pub(crate) fn engine_state(&self) -> EngineState {
        match self.phase {
            Phase::Built | Phase::Starting => EngineState::Starting,
            Phase::Running => {
                let reasons: Vec<&str> = self
                    .store_down
                    .iter()
                    .map(String::as_str)
                    .chain(self.loops_down.values().map(String::as_str))
                    .collect();
                if reasons.is_empty() {
                    EngineState::Running
                } else {
                    EngineState::Degraded {
                        reason: reasons.join("; "),
                    }
                }
            }
            Phase::Draining => EngineState::Draining,
            Phase::Stopped => EngineState::Stopped,
        }
    }
}

/// Everything the engine shares between its tasks.
pub(crate) struct Inner {
    pub(crate) me: std::sync::Weak<Inner>,
    pub(crate) state: Mutex<State>,
    /// Serializes the changes: each is stored, then published, before the next one.
    pub(crate) writer: tokio::sync::Mutex<()>,
    pub(crate) wake_dispatcher: Notify,
    pub(crate) wake_scheduler: Notify,
    pub(crate) wake_drain: Notify,
    pub(crate) stopped: watch::Sender<bool>,
    pub(crate) tasks: Tasks,
    pub(crate) code_schedules: Vec<crate::store::StoredSchedule>,
    pub(crate) config: Config,
    pub(crate) store: Arc<dyn Store>,
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) instance: EngineInstance,
}

impl std::fmt::Debug for Inner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Inner")
            .field("name", &self.config.name)
            .field("instance", &self.instance)
            .finish_non_exhaustive()
    }
}

impl Inner {
    pub(crate) fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn now(&self) -> Timestamp {
        self.clock.now()
    }

    pub(crate) fn arc(&self) -> Option<Arc<Inner>> {
        self.me.upgrade()
    }

    pub(crate) fn info(&self, st: &State, caller: &str) -> Info {
        let mut caps = vec![
            capabilities::SCHEDULES_WRITE.to_owned(),
            capabilities::LOGS_FOLLOW.to_owned(),
        ];
        if self.store.is_persistent() {
            caps.push(capabilities::STORE_PERSISTENT.to_owned());
        }
        Info::new(
            self.config.name.clone(),
            env!("CARGO_PKG_VERSION"),
            self.instance,
            st.engine_state(),
            self.tasks.catalogue.version.clone(),
            Limits::new(
                u32::try_from(self.config.params_bytes).unwrap_or(u32::MAX),
                u32::try_from(self.config.max_waiting).unwrap_or(u32::MAX),
                self.config.snapshot_finished_max,
                self.config.run_page,
                self.config.log_page_lines,
            ),
            caps,
            Caller::new(caller, vec!["admin".to_owned()]),
        )
    }

    /// The error of a writing call while the store fails.
    pub(crate) fn check_store_up(&self) -> Result<(), ApiError> {
        match &self.lock().store_down {
            Some(reason) => Err(ApiError::unavailable(reason.clone())),
            None => Ok(()),
        }
    }
}

/// The error of a call that changes something, by phase.
pub(crate) fn writable(phase: Phase) -> Result<(), ApiError> {
    match phase {
        Phase::Built | Phase::Starting => Err(ApiError::unavailable("the engine is starting")),
        Phase::Running => Ok(()),
        Phase::Draining | Phase::Stopped => Err(ApiError::ShuttingDown),
    }
}

/// The error of a call that reads, by phase.
pub(crate) fn readable(phase: Phase) -> Result<(), ApiError> {
    match phase {
        Phase::Built | Phase::Starting => Err(ApiError::unavailable("the engine is starting")),
        Phase::Running | Phase::Draining => Ok(()),
        Phase::Stopped => Err(ApiError::ShuttingDown),
    }
}

/// The text of a limit for `LimitReached`.
pub(crate) fn schedules_limit(max: usize) -> String {
    format!("schedules ({max})")
}
