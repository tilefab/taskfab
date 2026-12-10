//! What `info()` returns.

use serde::{Deserialize, Serialize};

use crate::ids::EngineInstance;

/// The state of an engine.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum EngineState {
    /// `start()` has not completed.
    Starting,
    /// Running normally.
    Running,
    /// Running, but something is wrong (the store is unavailable, for example).
    Degraded {
        /// What is wrong.
        reason: String,
    },
    /// A shutdown is in progress.
    Draining,
    /// Stopped.
    Stopped,
}

/// The limits a client needs to know.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Limits {
    /// The size of the parameters, in bytes.
    pub max_params_bytes: u32,
    /// The waiting runs.
    pub max_waiting_runs: u32,
    /// The finished runs a snapshot returns at most.
    pub max_finished_runs_in_snapshot: u32,
    /// The items of a `list_runs` page.
    pub max_run_page_size: u32,
    /// The lines of a `run_logs` page.
    pub max_log_page_lines: u32,
}

impl Limits {
    /// Limits with the given values.
    pub fn new(
        max_params_bytes: u32,
        max_waiting_runs: u32,
        max_finished_runs_in_snapshot: u32,
        max_run_page_size: u32,
        max_log_page_lines: u32,
    ) -> Self {
        Self {
            max_params_bytes,
            max_waiting_runs,
            max_finished_runs_in_snapshot,
            max_run_page_size,
            max_log_page_lines,
        }
    }
}

/// The identity of a caller and its roles.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Caller {
    /// The identity (the actor in process).
    pub identity: String,
    /// Its roles.
    pub roles: Vec<String>,
}

impl Caller {
    /// A caller with roles.
    pub fn new(identity: impl Into<String>, roles: Vec<String>) -> Self {
        Self {
            identity: identity.into(),
            roles,
        }
    }
}

/// The capability strings an engine may report.
pub mod capabilities {
    /// Schedules can be created, changed and deleted.
    pub const SCHEDULES_WRITE: &str = "schedules.write";
    /// Logs can be followed live.
    pub const LOGS_FOLLOW: &str = "logs.follow";
    /// The store survives a restart.
    pub const STORE_PERSISTENT: &str = "store.persistent";
}

/// What an engine says about itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Info {
    /// The display name set by the application.
    pub name: String,
    /// The version of the engine.
    pub engine_version: String,
    /// The version of `taskfab-api` the engine was built with.
    pub api_version: String,
    /// The engine instance.
    pub instance: EngineInstance,
    /// Its state.
    pub state: EngineState,
    /// The hash of the catalogue.
    pub catalogue_version: String,
    /// The limits a client needs.
    pub limits: Limits,
    /// What it can do.
    pub capabilities: Vec<String>,
    /// The caller.
    pub caller: Caller,
}

impl Info {
    /// Builds the info of an engine.
    #[allow(clippy::too_many_arguments, reason = "a plain record of nine fields")]
    pub fn new(
        name: impl Into<String>,
        engine_version: impl Into<String>,
        instance: EngineInstance,
        state: EngineState,
        catalogue_version: impl Into<String>,
        limits: Limits,
        capabilities: Vec<String>,
        caller: Caller,
    ) -> Self {
        Self {
            name: name.into(),
            engine_version: engine_version.into(),
            api_version: crate::API_VERSION.to_owned(),
            instance,
            state,
            catalogue_version: catalogue_version.into(),
            limits,
            capabilities,
            caller,
        }
    }
}
