//! A local mirror of an engine's state over any `EngineApi`: a snapshot, then events,
//! resynchronization and staleness. It has no network dependency.

#![forbid(unsafe_code)]
