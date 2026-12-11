//! A local mirror of an engine's state over any `EngineApi`: a snapshot, then events,
//! resynchronization and staleness. It has no network dependency.
//!
//! ```no_run
//! # async fn example(api: std::sync::Arc<dyn taskfab_api::EngineApi>) {
//! use taskfab_mirror::{Mirror, MirrorChange, MirrorOptions};
//!
//! let mirror = Mirror::new(api, MirrorOptions::default().finished_runs(200));
//! let mut changes = mirror.subscribe();
//! while let Some(change) = changes.recv().await {
//!     if let MirrorChange::Event(event) = change {
//!         println!("{:?}", event.kind());
//!     }
//!     let state = mirror.state(); // always complete
//!     println!("{} active runs", state.active_runs.len());
//! }
//! # }
//! ```
//!
//! The rules it follows are the contract of every client: start from a snapshot, apply
//! events in `seq` order chained by `prev_seq`, resubscribe after a loss, resynchronize from a new snapshot when the
//! subscription cannot be resumed or the engine restarted, and never hide staleness.

#![forbid(unsafe_code)]

mod connection;
mod mirror;
mod state;

pub use connection::{ConnectionError, ConnectionErrorKind, ConnectionState};
pub use mirror::{
    DEFAULT_CHANGES_CAPACITY, DEFAULT_FINISHED_RUNS, Mirror, MirrorChange, MirrorChanges,
    MirrorOptions,
};
pub use state::MirrorState;
