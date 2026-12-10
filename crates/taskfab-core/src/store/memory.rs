//! `MemoryStore`: nothing survives a restart; bounded in memory.

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use jiff::Timestamp;
use taskfab_api::limits::defaults;
use taskfab_api::{IdSuffix, LogLevel, LogRecord, Run, RunFilter, RunId, RunSummary, ScheduleId};

use super::{
    Fire, IdempotencyKey, Inserted, Loaded, LogLine, Purged, Retention, Store, StoreError,
    StoredRun, StoredSchedule, sealed,
};

/// The finished runs `load` returns at most.
const LOADED_FINISHED: usize = 1_000;

/// A store in memory: for tests, development, and services that need no history. Its logs
/// and its finished runs are bounded in total: beyond, the oldest finished runs lose their
/// logs first, then go.
#[derive(Debug)]
pub struct MemoryStore {
    inner: Mutex<Mem>,
    max_log_bytes: usize,
    max_finished_bytes: usize,
    failing: AtomicBool,
}

#[derive(Debug, Default)]
struct Mem {
    runs: BTreeMap<RunId, StoredRun>,
    short: HashMap<u32, Vec<RunId>>,
    keys: HashMap<(String, String), IdempotencyKey>,
    schedules: BTreeMap<ScheduleId, StoredSchedule>,
    logs: HashMap<(RunId, u32), Vec<LogRecord>>,
    log_bytes: usize,
    finished_bytes: usize,
}

fn short_form(id: &RunId) -> u32 {
    let b = id.as_bytes();
    u32::from_be_bytes([b[12], b[13], b[14], b[15]])
}

fn suffix_short(suffix: &IdSuffix) -> Option<u32> {
    let s = suffix.as_str();
    u32::from_str_radix(&s[s.len() - 8..], 16).ok()
}

fn record_bytes(r: &LogRecord) -> usize {
    64 + r.message.len()
        + r.target.len()
        + r.fields
            .iter()
            .map(|f| f.name.len() + f.value.len())
            .sum::<usize>()
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryStore {
    /// A memory store with the default bounds (64 MiB of logs, 128 MiB of finished runs).
    pub fn new() -> Self {
        Self::with_limits(
            defaults::MEMORY_STORE_LOG_BYTES,
            defaults::MEMORY_STORE_FINISHED_BYTES,
        )
    }

    /// A memory store with other bounds, in bytes.
    pub fn with_limits(max_log_bytes: usize, max_finished_bytes: usize) -> Self {
        Self {
            inner: Mutex::new(Mem::default()),
            max_log_bytes,
            max_finished_bytes,
            failing: AtomicBool::new(false),
        }
    }

    /// Makes every write fail with a transient error, or stop failing: for tests of a
    /// store outage.
    #[cfg(any(test, feature = "testing"))]
    pub fn set_failing(&self, failing: bool) {
        self.failing.store(failing, Ordering::SeqCst);
    }

    fn check_write(&self) -> Result<(), StoreError> {
        if self.failing.load(Ordering::SeqCst) {
            Err(StoreError::transient("the store is failing (test)"))
        } else {
            Ok(())
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Mem> {
        // A poisoned lock means a panic while it was held; the data is still usable.
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl Mem {
    fn put_run(&mut self, stored: StoredRun) {
        let id = stored.run.id;
        if stored.run.state.is_terminal() {
            self.finished_bytes += stored.size();
        }
        if let Some(old) = self.runs.insert(id, stored) {
            if old.run.state.is_terminal() {
                self.finished_bytes = self.finished_bytes.saturating_sub(old.size());
            }
        } else {
            self.short.entry(short_form(&id)).or_default().push(id);
        }
    }

    fn remove_run(&mut self, id: RunId) -> usize {
        let Some(old) = self.runs.remove(&id) else {
            return 0;
        };
        if old.run.state.is_terminal() {
            self.finished_bytes = self.finished_bytes.saturating_sub(old.size());
        }
        if let Some(ids) = self.short.get_mut(&short_form(&id)) {
            ids.retain(|r| *r != id);
            if ids.is_empty() {
                self.short.remove(&short_form(&id));
            }
        }
        if let Some(key) = &old.key {
            let k = (key.actor.clone(), key.key.clone());
            if self.keys.get(&k).is_some_and(|kept| kept.run == id) {
                self.keys.remove(&k);
            }
        }
        let mut lines = 0;
        for attempt in old.run.attempts.iter().map(|a| a.number) {
            if let Some(records) = self.logs.remove(&(id, attempt)) {
                lines += records.len();
                self.log_bytes = self
                    .log_bytes
                    .saturating_sub(records.iter().map(record_bytes).sum());
            }
        }
        lines
    }

    fn oldest_finished(&self) -> impl Iterator<Item = RunId> + '_ {
        self.runs
            .values()
            .filter(|r| r.run.state.is_terminal())
            .map(|r| r.run.id)
    }

    /// Drops the logs of the oldest finished runs until the total is under `max`.
    fn bound_logs(&mut self, max: usize) {
        if self.log_bytes <= max {
            return;
        }
        let finished: Vec<RunId> = self.oldest_finished().collect();
        for id in finished {
            if self.log_bytes <= max {
                break;
            }
            let attempts: Vec<u32> = self.runs[&id]
                .run
                .attempts
                .iter()
                .map(|a| a.number)
                .collect();
            for attempt in attempts {
                let Some(records) = self.logs.get_mut(&(id, attempt)) else {
                    continue;
                };
                let dropped = records.len();
                if dropped == 1 && records[0].target == "taskfab" {
                    continue;
                }
                let freed: usize = records.iter().map(record_bytes).sum();
                let time = records.last().map_or(Timestamp::UNIX_EPOCH, |r| r.time);
                let note = LogRecord::new(
                    attempt,
                    1,
                    LogLevel::Warn,
                    "taskfab",
                    format!(
                        "{dropped} log lines dropped: the memory store's log limit was reached"
                    ),
                    Vec::new(),
                    time,
                );
                self.log_bytes = self.log_bytes.saturating_sub(freed) + record_bytes(&note);
                *records = vec![note];
            }
        }
    }

    /// Drops the oldest finished runs until their total is under `max`.
    fn bound_finished(&mut self, max: usize) {
        while self.finished_bytes > max {
            let Some(id) = self.oldest_finished().next() else {
                break;
            };
            self.remove_run(id);
        }
    }
}

impl sealed::Sealed for MemoryStore {}

#[async_trait]
impl Store for MemoryStore {
    async fn load(&self) -> Result<Loaded, StoreError> {
        let mem = self.lock();
        let active = mem
            .runs
            .values()
            .filter(|r| r.run.state.is_active())
            .cloned()
            .collect();
        let finished = mem
            .runs
            .values()
            .rev()
            .filter(|r| r.run.state.is_terminal())
            .take(LOADED_FINISHED)
            .map(|r| r.run.summary())
            .collect();
        Ok(Loaded {
            active,
            finished,
            schedules: mem.schedules.values().cloned().collect(),
        })
    }

    async fn insert_run(&self, run: StoredRun) -> Result<Inserted, StoreError> {
        self.check_write()?;
        let mut mem = self.lock();
        if let Some(key) = &run.key {
            let k = (key.actor.clone(), key.key.clone());
            if let Some(kept) = mem.keys.get(&k) {
                return Ok(Inserted::Existing {
                    run: kept.run,
                    hash: kept.hash,
                });
            }
            mem.keys.insert(k, key.clone());
        }
        mem.put_run(run);
        Ok(Inserted::New)
    }

    async fn record(&self, run: Run) -> Result<(), StoreError> {
        self.check_write()?;
        let mut mem = self.lock();
        let key = mem.runs.get(&run.id).and_then(|r| r.key.clone());
        let finished = run.state.is_terminal();
        mem.put_run(StoredRun { run, key });
        if finished {
            mem.bound_finished(self.max_finished_bytes);
        }
        Ok(())
    }

    async fn get_run(&self, run: RunId) -> Result<Option<Run>, StoreError> {
        Ok(self.lock().runs.get(&run).map(|r| r.run.clone()))
    }

    async fn list_runs(
        &self,
        filter: &RunFilter,
        suffix: Option<&IdSuffix>,
        after: Option<RunId>,
        limit: u32,
    ) -> Result<Vec<RunSummary>, StoreError> {
        let mem = self.lock();
        let limit = usize::try_from(limit).unwrap_or(usize::MAX);
        let before = |id: &RunId| after.is_none_or(|a| *id < a);
        let out = match suffix {
            Some(suffix) => {
                let mut ids: Vec<RunId> = suffix_short(suffix)
                    .and_then(|s| mem.short.get(&s))
                    .map(|ids| ids.iter().copied().filter(|id| before(id)).collect())
                    .unwrap_or_default();
                ids.sort_unstable_by(|a, b| b.cmp(a));
                ids.iter()
                    .filter_map(|id| mem.runs.get(id))
                    .map(|r| r.run.summary())
                    .filter(|s| filter.matches(s, Some(suffix)))
                    .take(limit)
                    .collect()
            }
            None => {
                let range = match after {
                    Some(a) => mem.runs.range(..a),
                    None => mem.runs.range(..),
                };
                range
                    .rev()
                    .map(|(_, r)| r.run.summary())
                    .filter(|s| filter.matches(s, None))
                    .take(limit)
                    .collect()
            }
        };
        Ok(out)
    }

    async fn save_schedule(&self, schedule: StoredSchedule) -> Result<(), StoreError> {
        self.check_write()?;
        self.lock().schedules.insert(schedule.summary.id, schedule);
        Ok(())
    }

    async fn delete_schedule(&self, schedule: ScheduleId) -> Result<(), StoreError> {
        self.check_write()?;
        self.lock().schedules.remove(&schedule);
        Ok(())
    }

    async fn record_fire(&self, fire: Fire) -> Result<(), StoreError> {
        self.check_write()?;
        let mut mem = self.lock();
        mem.schedules
            .insert(fire.schedule.summary.id, fire.schedule);
        for run in fire.runs {
            mem.put_run(run);
        }
        Ok(())
    }

    async fn append_logs(&self, lines: Vec<LogLine>) -> Result<(), StoreError> {
        self.check_write()?;
        let mut mem = self.lock();
        for line in lines {
            mem.log_bytes += record_bytes(&line.record);
            mem.logs
                .entry((line.run, line.record.attempt))
                .or_default()
                .push(line.record);
        }
        mem.bound_logs(self.max_log_bytes);
        Ok(())
    }

    async fn read_logs(
        &self,
        run: RunId,
        attempt: u32,
        after_line: u64,
        max_lines: u32,
        max_bytes: usize,
    ) -> Result<Vec<LogRecord>, StoreError> {
        let mem = self.lock();
        let Some(records) = mem.logs.get(&(run, attempt)) else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        let mut bytes = 0;
        for r in records.iter().filter(|r| r.line > after_line) {
            if out.len() >= usize::try_from(max_lines).unwrap_or(usize::MAX)
                || (!out.is_empty() && bytes + r.message.len() > max_bytes)
            {
                break;
            }
            bytes += r.message.len();
            out.push(r.clone());
        }
        Ok(out)
    }

    async fn purge(&self, now: Timestamp, retention: &Retention) -> Result<Purged, StoreError> {
        self.check_write()?;
        let mut mem = self.lock();
        let mut purged = Purged::default();
        let older = |t: Timestamp, age| crate::clock::add(t, age) < now;

        // Finished runs: by age, then beyond the count per task (newest kept).
        let mut per_task: HashMap<String, usize> = HashMap::new();
        let mut doomed = Vec::new();
        for r in mem
            .runs
            .values()
            .rev()
            .filter(|r| r.run.state.is_terminal())
        {
            let count = per_task.entry(r.run.task.to_string()).or_default();
            *count += 1;
            let finished = r.run.finished.unwrap_or(r.run.created);
            if older(finished, retention.age) || *count > retention.per_task {
                doomed.push(r.run.id);
            }
        }
        for id in doomed {
            purged.log_lines += mem.remove_run(id);
            purged.runs += 1;
        }

        // Logs, by their own age.
        let mut freed = 0;
        for records in mem.logs.values_mut() {
            let before = records.len();
            records.retain(|r| {
                let keep = !older(r.time, retention.log_age);
                if !keep {
                    freed += record_bytes(r);
                }
                keep
            });
            purged.log_lines += before - records.len();
        }
        mem.logs.retain(|_, records| !records.is_empty());
        mem.log_bytes = mem.log_bytes.saturating_sub(freed);

        // Idempotency keys: by age, then beyond the cap (oldest first).
        let before = mem.keys.len();
        mem.keys.retain(|_, k| !older(k.time, retention.key_window));
        if mem.keys.len() > retention.max_keys {
            let mut by_age: Vec<(Timestamp, (String, String))> =
                mem.keys.iter().map(|(k, v)| (v.time, k.clone())).collect();
            by_age.sort();
            let excess = mem.keys.len() - retention.max_keys;
            for (_, k) in by_age.into_iter().take(excess) {
                mem.keys.remove(&k);
            }
        }
        purged.keys = before - mem.keys.len();
        Ok(purged)
    }

    async fn flush(&self) -> Result<(), StoreError> {
        Ok(())
    }

    async fn probe(&self) -> Result<(), StoreError> {
        self.check_write()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use taskfab_api::{AttemptRecord, Origin, Priority, RunState, TaskName};

    fn time() -> Timestamp {
        Timestamp::from_second(1_767_225_600).unwrap_or(Timestamp::UNIX_EPOCH)
    }

    /// Stores a run, with an idempotency key, then its end.
    async fn finished_run(store: &MemoryStore, pad: usize, key: &str) -> RunId {
        let task = TaskName::try_from("t").unwrap_or_else(|_| unreachable!());
        let mut run = Run::queued(
            RunId::generate(),
            task,
            json!({ "pad": "x".repeat(pad) }),
            "tester",
            Origin::Request,
            Priority::Normal,
            time(),
        );
        let id = run.id;
        let key = IdempotencyKey {
            actor: "tester".to_owned(),
            key: key.to_owned(),
            hash: 1,
            run: id,
            time: time(),
        };
        let inserted = store
            .insert_run(StoredRun {
                run: run.clone(),
                key: Some(key),
            })
            .await;
        assert!(matches!(inserted, Ok(Inserted::New)));
        run.state = RunState::Succeeded;
        run.attempt = 1;
        run.attempts = vec![AttemptRecord::started(1, time())];
        run.finished = Some(time());
        store.record(run).await.unwrap_or_else(|_| unreachable!());
        id
    }

    async fn log(store: &MemoryStore, run: RunId, lines: u64) {
        let lines = (1..=lines)
            .map(|n| LogLine {
                run,
                record: LogRecord::new(
                    1,
                    n,
                    LogLevel::Info,
                    "t",
                    "y".repeat(100),
                    Vec::new(),
                    time(),
                ),
            })
            .collect();
        store
            .append_logs(lines)
            .await
            .unwrap_or_else(|_| unreachable!());
    }

    async fn read(store: &MemoryStore, run: RunId) -> Vec<LogRecord> {
        store
            .read_logs(run, 1, 0, 1_000, usize::MAX)
            .await
            .unwrap_or_else(|_| unreachable!())
    }

    #[tokio::test]
    async fn the_oldest_finished_runs_lose_their_logs_first() {
        let store = MemoryStore::with_limits(10_000, usize::MAX);
        let runs = [
            finished_run(&store, 10, "a").await,
            finished_run(&store, 10, "b").await,
            finished_run(&store, 10, "c").await,
        ];
        for run in runs {
            log(&store, run, 40).await;
        }
        let oldest = read(&store, runs[0]).await;
        assert_eq!(oldest.len(), 1);
        assert_eq!(
            oldest[0].message,
            "40 log lines dropped: the memory store's log limit was reached"
        );
        assert_eq!(read(&store, runs[2]).await.len(), 40);
    }

    #[tokio::test]
    async fn the_oldest_finished_runs_go_with_their_logs_and_keys() {
        let store = MemoryStore::with_limits(usize::MAX, 2_500);
        let first = finished_run(&store, 1_000, "first").await;
        log(&store, first, 3).await;
        let _second = finished_run(&store, 1_000, "second").await;
        let third = finished_run(&store, 1_000, "third").await;
        assert!(matches!(store.get_run(first).await, Ok(None)));
        assert!(read(&store, first).await.is_empty());
        assert!(matches!(store.get_run(third).await, Ok(Some(_))));
        // Its key went with it: the same key makes a new run.
        let _again = finished_run(&store, 10, "first").await;
    }
}
