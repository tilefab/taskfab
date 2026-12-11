//! The audit (TRANSPORT §6.3): every mutating call and every refused call, through
//! `tracing` at target `taskfab_server::audit`, and optionally to an [`AuditSink`].
//!
//! Parameters are never recorded: only their size and a SHA-256 hash computed after the
//! secret values were replaced by `"***"`. Refused calls are aggregated: the first refusal
//! of a minute for a key (peer or identity, RPC, reason) is recorded in full, the next ones
//! are counted, and one record at the end of the minute carries the count.

use std::collections::HashMap;
use std::fs::File;
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::Serialize;
use sha2::{Digest, Sha256};
use taskfab_api::jiff::Timestamp;
use tokio::sync::mpsc;

use crate::error::ServerError;

/// One audit record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct AuditRecord {
    /// When.
    pub time: Timestamp,
    /// The prefixed identity, or `-` before authentication.
    pub identity: String,
    /// The peer address, or `local`.
    pub peer: String,
    /// The RPC.
    pub rpc: String,
    /// What it acted on: a run, a schedule, a task; empty when none.
    pub target: String,
    /// `ok`, or the error code of the refusal or failure.
    pub result: String,
    /// The size of the parameters, in bytes, when the call had some.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub params_bytes: Option<usize>,
    /// The SHA-256 of the parameters with their secrets masked.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub params_sha256: Option<String>,
    /// How many refusals of the same key this record stands for (aggregated records).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub count: Option<u64>,
    /// How many records were dropped before this one because the sink's queue was full.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dropped_before: Option<u64>,
}

impl AuditRecord {
    pub(crate) fn new(identity: &str, peer: &str, rpc: &str, target: &str, result: &str) -> Self {
        Self {
            time: Timestamp::now(),
            identity: identity.to_owned(),
            peer: peer.to_owned(),
            rpc: rpc.to_owned(),
            target: target.to_owned(),
            result: result.to_owned(),
            params_bytes: None,
            params_sha256: None,
            count: None,
            dropped_before: None,
        }
    }

    /// Adds the size and the hash of parameters already masked.
    pub(crate) fn with_params(mut self, masked: &serde_json::Value, bytes: usize) -> Self {
        let hash = Sha256::digest(masked.to_string().as_bytes());
        self.params_bytes = Some(bytes);
        self.params_sha256 = Some(hash.iter().map(|b| format!("{b:02x}")).collect());
        self
    }
}

/// A destination of audit records, independent of the `tracing` filters. `record` is
/// called from a task of its own, never from a call.
pub trait AuditSink: Send + Sync + 'static {
    /// Records one record.
    fn record(&self, record: AuditRecord);
}

/// A sink that appends JSON Lines to a file, mode `0600` on Unix.
#[derive(Debug)]
pub struct FileAuditSink {
    file: Mutex<File>,
}

impl FileAuditSink {
    /// Opens `path` for appending, creating it with mode `0600` on Unix.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ServerError> {
        let path = path.as_ref();
        let mut options = std::fs::OpenOptions::new();
        options.create(true).append(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options
            .open(path)
            .map_err(|e| ServerError::io(path.display().to_string(), &e))?;
        Ok(Self {
            file: Mutex::new(file),
        })
    }
}

impl AuditSink for FileAuditSink {
    fn record(&self, record: AuditRecord) {
        let Ok(mut line) = serde_json::to_string(&record) else {
            return;
        };
        line.push('\n');
        let mut file = self
            .file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Err(e) = file.write_all(line.as_bytes()) {
            tracing::warn!(target: "taskfab_server::audit", error = %e, "the audit file cannot be written");
        }
    }
}

/// The key under which refusals are counted.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct RefusalKey {
    who: String,
    rpc: String,
    reason: String,
}

#[derive(Debug)]
struct Aggregate {
    first: AuditRecord,
    extra: u64,
}

/// The auditor of a server.
pub(crate) struct Auditor {
    queue: Option<mpsc::Sender<AuditRecord>>,
    dropped: AtomicU64,
    refusals: Mutex<HashMap<RefusalKey, Aggregate>>,
    max_counters: usize,
}

impl std::fmt::Debug for Auditor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Auditor")
            .field("sink", &self.queue.is_some())
            .finish_non_exhaustive()
    }
}

/// The key shared by refusals beyond the counters' bound.
const OVERFLOW: &str = "(other)";

impl Auditor {
    /// An auditor writing to `tracing` and, if given, to `sink` through a queue of
    /// `queue` records; it starts its tasks on the current runtime.
    pub(crate) fn start(
        sink: Option<Arc<dyn AuditSink>>,
        queue: usize,
        max_counters: usize,
    ) -> Arc<Self> {
        let queue = sink.map(|sink| {
            let (tx, mut rx) = mpsc::channel::<AuditRecord>(queue);
            tokio::spawn(async move {
                while let Some(record) = rx.recv().await {
                    let sink = Arc::clone(&sink);
                    // The sink is synchronous: it may block on a file.
                    let _ = tokio::task::spawn_blocking(move || sink.record(record)).await;
                }
            });
            tx
        });
        let auditor = Arc::new(Self {
            queue,
            dropped: AtomicU64::new(0),
            refusals: Mutex::new(HashMap::new()),
            max_counters,
        });
        let weak = Arc::downgrade(&auditor);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(60));
            tick.tick().await;
            loop {
                tick.tick().await;
                match weak.upgrade() {
                    Some(auditor) => auditor.flush_refusals(),
                    None => break,
                }
            }
        });
        auditor
    }

    /// Records a mutating call, successful or failed. Never aggregated.
    pub(crate) fn call(&self, record: AuditRecord) {
        self.emit(record);
    }

    /// Records a refused call: in full the first time in the minute for its key, counted
    /// afterwards.
    pub(crate) fn refusal(&self, record: AuditRecord) {
        let who = if record.identity == "-" {
            record.peer.clone()
        } else {
            record.identity.clone()
        };
        let mut key = RefusalKey {
            who,
            rpc: record.rpc.clone(),
            reason: record.result.clone(),
        };
        let mut refusals = self
            .refusals
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !refusals.contains_key(&key) && refusals.len() >= self.max_counters {
            key = RefusalKey {
                who: OVERFLOW.to_owned(),
                rpc: OVERFLOW.to_owned(),
                reason: OVERFLOW.to_owned(),
            };
        }
        match refusals.get_mut(&key) {
            Some(aggregate) => aggregate.extra += 1,
            None => {
                refusals.insert(
                    key,
                    Aggregate {
                        first: record.clone(),
                        extra: 0,
                    },
                );
                drop(refusals);
                self.emit(record);
            }
        }
    }

    /// Ends the minute: one record per key refused again since its first record.
    pub(crate) fn flush_refusals(&self) {
        let refusals = std::mem::take(
            &mut *self
                .refusals
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        for (_, aggregate) in refusals {
            if aggregate.extra > 0 {
                let mut record = aggregate.first;
                record.time = Timestamp::now();
                record.count = Some(aggregate.extra);
                self.emit(record);
            }
        }
    }

    fn emit(&self, mut record: AuditRecord) {
        tracing::info!(
            target: "taskfab_server::audit",
            identity = %record.identity,
            peer = %record.peer,
            rpc = %record.rpc,
            target_ = %record.target,
            result = %record.result,
            params_bytes = record.params_bytes,
            params_sha256 = record.params_sha256.as_deref(),
            count = record.count,
            "audit"
        );
        let Some(queue) = &self.queue else {
            return;
        };
        let dropped = self.dropped.swap(0, Ordering::Relaxed);
        if dropped > 0 {
            record.dropped_before = Some(dropped);
        }
        if let Err(e) = queue.try_send(record) {
            // The record is lost, and so is the count it carried: both are counted again.
            let lost = e.into_inner().dropped_before.unwrap_or(0) + 1;
            if self.dropped.fetch_add(lost, Ordering::Relaxed) == 0 {
                tracing::warn!(target: "taskfab_server::audit", "the audit sink's queue is full: records are dropped and counted");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct Collect(Mutex<Vec<AuditRecord>>);

    impl AuditSink for Collect {
        fn record(&self, record: AuditRecord) {
            self.0.lock().unwrap().push(record);
        }
    }

    impl AuditSink for Arc<Collect> {
        fn record(&self, record: AuditRecord) {
            self.0.lock().unwrap().push(record);
        }
    }

    async fn settle() {
        for _ in 0..50 {
            tokio::task::yield_now().await;
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    #[tokio::test]
    async fn refusals_are_aggregated_per_minute() {
        let sink = Arc::new(Collect::default());
        let auditor = Auditor::start(Some(Arc::new(Arc::clone(&sink))), 100, 100);
        for _ in 0..1_000 {
            auditor.refusal(AuditRecord::new(
                "-",
                "10.0.0.9",
                "GetInfo",
                "",
                "unauthenticated",
            ));
        }
        auditor.flush_refusals();
        settle().await;
        let records = sink.0.lock().unwrap().clone();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].count, None);
        assert_eq!(records[1].count, Some(999));
    }

    #[tokio::test]
    async fn a_full_queue_gives_a_counted_gap() {
        let sink = Arc::new(Collect::default());
        let auditor = Auditor::start(Some(Arc::new(Arc::clone(&sink))), 1, 100);
        for i in 0..20 {
            auditor.call(AuditRecord::new(
                "token:a",
                "local",
                "SubmitRun",
                &i.to_string(),
                "ok",
            ));
        }
        settle().await;
        auditor.call(AuditRecord::new(
            "token:a",
            "local",
            "SubmitRun",
            "last",
            "ok",
        ));
        settle().await;
        let records = sink.0.lock().unwrap().clone();
        let delivered = records.len() as u64;
        let dropped: u64 = records.iter().filter_map(|r| r.dropped_before).sum();
        assert_eq!(delivered + dropped, 21, "{records:?}");
        assert!(dropped > 0);
    }

    #[test]
    fn the_hash_does_not_change_with_a_secret() {
        let a = serde_json::json!({ "user": "a", "token": "***" });
        let r1 = AuditRecord::new("t", "p", "SubmitRun", "x", "ok").with_params(&a, 10);
        let r2 = AuditRecord::new("t", "p", "SubmitRun", "x", "ok").with_params(&a, 12);
        assert_eq!(r1.params_sha256, r2.params_sha256);
    }
}
