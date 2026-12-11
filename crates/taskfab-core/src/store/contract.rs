//! The store contract (ENGINE §8.1, §14): the same tests over `MemoryStore` and
//! `SqliteStore`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers fail the test on any unexpected value"
)]

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use jiff::Timestamp;
use serde_json::json;
use taskfab_api::{
    AttemptOutcome, AttemptRecord, Cancellation, IdSuffix, LogField, LogLevel, LogRecord,
    MisfirePolicy, Origin, Output, OverlapPolicy, Priority, Run, RunFilter, RunId, RunState,
    ScheduleId, ScheduleKind, ScheduleName, ScheduleSummary, TaskName, TimeRange, Trigger,
};

use super::{
    Fire, IdempotencyKey, Inserted, LogLine, MemoryStore, Retention, SqliteStore, Store, StoredRun,
    StoredSchedule,
};

/// A directory of its own in the temporary directory, removed when dropped.
pub(crate) struct TempDir(pub(crate) PathBuf);

impl TempDir {
    pub(crate) fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "taskfab-{name}-{}-{}",
            std::process::id(),
            fastrand::u64(..)
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    pub(crate) fn db(&self) -> PathBuf {
        self.0.join("engine.db")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub(crate) fn time(second: i64) -> Timestamp {
    Timestamp::from_second(1_767_225_600 + second).unwrap()
}

pub(crate) fn task(name: &str) -> TaskName {
    TaskName::try_from(name).unwrap()
}

/// A queued run of `task_name`, created at `time(second)`.
pub(crate) fn queued(task_name: &str, second: i64) -> Run {
    let mut run = Run::queued(
        RunId::generate(),
        task(task_name),
        json!({"db": "main", "n": second}),
        "tester",
        Origin::Request,
        Priority::High,
        time(second),
    );
    run.not_before = Some(time(second + 5));
    run
}

/// `run` once it succeeded, with everything a run can carry.
pub(crate) fn succeeded(mut run: Run, second: i64) -> Run {
    run.state = RunState::Succeeded;
    run.started = Some(time(second));
    run.finished = Some(time(second + 1));
    run.attempt = 2;
    run.consumed_attempts = 1;
    let mut first = AttemptRecord::started(1, time(second));
    first.ended = Some(time(second));
    first.outcome = Some(AttemptOutcome::Interrupted);
    first.error = Some("interrupted".to_owned());
    first.consumed = false;
    first.abandoned = true;
    let mut second_attempt = AttemptRecord::started(2, time(second));
    second_attempt.ended = Some(time(second + 1));
    second_attempt.outcome = Some(AttemptOutcome::Succeeded);
    run.attempts = vec![first, second_attempt];
    run.output = Some(Output::summary("3 files").with_data(json!({"files": [1, 2, 3]})));
    run
}

pub(crate) fn key(run: &Run, key: &str, second: i64) -> IdempotencyKey {
    IdempotencyKey {
        actor: "tester".to_owned(),
        key: key.to_owned(),
        hash: u64::MAX - 7,
        run: run.id,
        time: time(second),
    }
}

pub(crate) fn schedule(name: &str) -> StoredSchedule {
    let mut summary = ScheduleSummary::new(
        ScheduleId::generate(),
        Some(ScheduleName::try_from(name).unwrap()),
        ScheduleKind::Runtime,
        task("t"),
        Trigger::cron_in("*/5 * * * *", "Europe/Paris"),
        MisfirePolicy::FireAll { max: 3 },
        OverlapPolicy::Queue,
        Some(Duration::from_millis(1_500)),
        true,
        time(0),
        "tester",
    );
    summary.next_fires = vec![time(300), time(600)];
    StoredSchedule {
        summary,
        params: json!({"db": "main"}),
    }
}

pub(crate) fn log_line(run: RunId, attempt: u32, line: u64, message: &str) -> LogLine {
    LogLine {
        run,
        record: LogRecord::new(
            attempt,
            line,
            LogLevel::Warn,
            "app::db",
            message,
            vec![LogField {
                name: "table".to_owned(),
                value: "users".to_owned(),
            }],
            time(i64::try_from(line).unwrap()),
        ),
    }
}

fn retention() -> Retention {
    Retention {
        age: Duration::from_secs(30 * 86_400),
        per_task: 1_000,
        log_age: Duration::from_secs(7 * 86_400),
        key_window: Duration::from_secs(86_400),
        max_keys: 100_000,
    }
}

async fn insert(store: &dyn Store, run: Run, k: Option<IdempotencyKey>) -> Inserted {
    store.insert_run(StoredRun { run, key: k }).await.unwrap()
}

// ---------------------------------------------------------------------------------------
// The cases, each over a store.

async fn a_run_comes_back_as_stored(store: Arc<dyn Store>) {
    let run = queued("t", 0);
    assert_eq!(insert(&*store, run.clone(), None).await, Inserted::New);
    assert_eq!(store.get_run(run.id).await.unwrap(), Some(run.clone()));
    let done = succeeded(run.clone(), 10);
    store.record(done.clone()).await.unwrap();
    assert_eq!(store.get_run(run.id).await.unwrap(), Some(done.clone()));

    // A cancelled run of a schedule, with its cancellation.
    let mut cancelled = queued("t", 20);
    cancelled.origin = Origin::Schedule(ScheduleId::generate());
    cancelled.priority = Priority::Low;
    cancelled.after = Some(run.id);
    insert(&*store, cancelled.clone(), None).await;
    cancelled.state = RunState::Cancelled;
    cancelled.finished = Some(time(21));
    cancelled.cancellation = Some(Cancellation::new(
        "ops",
        Some("no longer needed".into()),
        time(21),
    ));
    store.record(cancelled.clone()).await.unwrap();
    assert_eq!(
        store.get_run(cancelled.id).await.unwrap(),
        Some(cancelled.clone())
    );
    let page = store
        .list_runs(&RunFilter::new(), None, None, 10)
        .await
        .unwrap();
    assert_eq!(page, vec![cancelled.summary(), done.summary()]);
    assert_eq!(store.get_run(RunId::generate()).await.unwrap(), None);
}

async fn one_key_of_one_actor_never_creates_two_runs(store: Arc<dyn Store>) {
    let first = queued("t", 0);
    let k = key(&first, "nightly", 0);
    assert_eq!(
        insert(&*store, first.clone(), Some(k.clone())).await,
        Inserted::New
    );
    let again = queued("t", 1);
    assert_eq!(
        insert(&*store, again.clone(), Some(key(&again, "nightly", 1))).await,
        Inserted::Existing {
            run: first.id,
            hash: k.hash
        }
    );
    assert_eq!(store.get_run(again.id).await.unwrap(), None);
    // Another actor holds its own keys.
    let mut other = key(&again, "nightly", 1);
    other.actor = "someone".to_owned();
    assert_eq!(
        insert(&*store, again.clone(), Some(other)).await,
        Inserted::New
    );

    // Concurrent submissions with one key: one run.
    let tasks: Vec<_> = (0..16)
        .map(|i| {
            let store = Arc::clone(&store);
            tokio::spawn(async move {
                let run = queued("t", i);
                let k = key(&run, "race", i);
                store
                    .insert_run(StoredRun { run, key: Some(k) })
                    .await
                    .unwrap()
            })
        })
        .collect();
    let mut new = 0;
    for t in tasks {
        if t.await.unwrap() == Inserted::New {
            new += 1;
        }
    }
    assert_eq!(new, 1);
}

async fn runs_are_listed_newest_first_by_pages_and_filters(store: Arc<dyn Store>) {
    let schedule = ScheduleId::generate();
    let mut ids = Vec::new();
    for i in 0..10 {
        let mut run = queued(if i % 2 == 0 { "even" } else { "odd" }, i);
        if i % 3 == 0 {
            run.origin = Origin::Schedule(schedule);
        }
        insert(&*store, run.clone(), None).await;
        if i < 4 {
            store.record(succeeded(run.clone(), i)).await.unwrap();
        }
        ids.push(run.id);
    }
    let all = RunFilter::new();
    let first = store.list_runs(&all, None, None, 4).await.unwrap();
    let ids_of = |page: &[taskfab_api::RunSummary]| page.iter().map(|r| r.id).collect::<Vec<_>>();
    assert_eq!(ids_of(&first), vec![ids[9], ids[8], ids[7], ids[6]]);
    let next = store.list_runs(&all, None, Some(ids[6]), 4).await.unwrap();
    assert_eq!(ids_of(&next), vec![ids[5], ids[4], ids[3], ids[2]]);

    let odd_done = RunFilter::new()
        .tasks([task("odd")])
        .states([RunState::Succeeded]);
    let page = store.list_runs(&odd_done, None, None, 10).await.unwrap();
    assert_eq!(ids_of(&page), vec![ids[3], ids[1]]);
    let scheduled = RunFilter::new().origin(Origin::Schedule(schedule));
    let page = store.list_runs(&scheduled, None, None, 10).await.unwrap();
    assert_eq!(ids_of(&page), vec![ids[9], ids[6], ids[3], ids[0]]);
    let requested = RunFilter::new().origin(Origin::Request);
    assert_eq!(
        store
            .list_runs(&requested, None, None, 10)
            .await
            .unwrap()
            .len(),
        6
    );
    // The creation time: from included, to excluded, to the nanosecond.
    let range = RunFilter::new().created(TimeRange::new(Some(time(2)), Some(time(5))));
    let page = store.list_runs(&range, None, None, 10).await.unwrap();
    assert_eq!(ids_of(&page), vec![ids[4], ids[3], ids[2]]);
    let just_after = time(2)
        .checked_add(jiff::SignedDuration::from_nanos(1))
        .unwrap();
    let range = RunFilter::new().created(TimeRange::new(Some(just_after), None));
    let page = store.list_runs(&range, None, None, 10).await.unwrap();
    assert_eq!(page.len(), 7);

    // A suffix: with or without hyphens, any length from 8 digits.
    let target = ids[5];
    let hex = target.hex();
    for suffix in [
        hex[24..].to_owned(),
        hex[20..].to_owned(),
        target.to_string(),
    ] {
        let suffix: IdSuffix = suffix.parse().unwrap();
        let page = store
            .list_runs(&all, Some(&suffix), None, 10)
            .await
            .unwrap();
        assert_eq!(ids_of(&page), vec![target], "{suffix:?}");
    }
    let none: IdSuffix = "ffffffff00000000".parse().unwrap();
    assert!(
        store
            .list_runs(&all, Some(&none), None, 10)
            .await
            .unwrap()
            .is_empty()
    );
}

async fn a_fire_is_stored_with_its_runs(store: Arc<dyn Store>) {
    let mut s = schedule("nightly");
    store.save_schedule(s.clone()).await.unwrap();
    s.summary.last_fire = Some(time(300));
    let mut run = queued("t", 300);
    run.origin = Origin::Schedule(s.summary.id);
    store
        .record_fire(Fire {
            schedule: s.clone(),
            runs: vec![StoredRun {
                run: run.clone(),
                key: None,
            }],
        })
        .await
        .unwrap();
    let loaded = store.load().await.unwrap();
    assert_eq!(loaded.schedules, vec![s.clone()]);
    assert_eq!(loaded.active.len(), 1);
    assert_eq!(loaded.active[0].run, run);
    store.delete_schedule(s.summary.id).await.unwrap();
    let loaded = store.load().await.unwrap();
    assert!(loaded.schedules.is_empty());
    // The runs of a removed schedule keep their origin.
    assert_eq!(loaded.active[0].run.origin, Origin::Schedule(s.summary.id));
}

async fn load_reads_what_recovery_needs(store: Arc<dyn Store>) {
    let active = queued("t", 0);
    let k = key(&active, "k", 0);
    insert(&*store, active.clone(), Some(k.clone())).await;
    let mut finished = Vec::new();
    for i in 1..=3 {
        let run = queued("t", i);
        insert(&*store, run.clone(), None).await;
        let done = succeeded(run, i);
        store.record(done.clone()).await.unwrap();
        finished.push(done.summary());
    }
    let loaded = store.load().await.unwrap();
    assert_eq!(
        loaded.active,
        vec![StoredRun {
            run: active,
            key: Some(k)
        }]
    );
    finished.reverse();
    assert_eq!(loaded.finished, finished);
}

async fn logs_are_readable_once_appended(store: Arc<dyn Store>) {
    let run = queued("t", 0);
    insert(&*store, run.clone(), None).await;
    let lines: Vec<LogLine> = (1..=5)
        .map(|n| log_line(run.id, 1, n, &format!("line {n}")))
        .collect();
    store.append_logs(lines.clone()).await.unwrap();
    let read = store
        .read_logs(run.id, 1, 0, 100, usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        read,
        lines.iter().map(|l| l.record.clone()).collect::<Vec<_>>()
    );
    let after = store.read_logs(run.id, 1, 2, 2, usize::MAX).await.unwrap();
    assert_eq!(after.iter().map(|r| r.line).collect::<Vec<_>>(), vec![3, 4]);
    assert!(
        store
            .read_logs(run.id, 2, 0, 100, usize::MAX)
            .await
            .unwrap()
            .is_empty()
    );

    // At least one line, even one larger than the byte limit.
    let big = "x".repeat(16 * 1024);
    store
        .append_logs(vec![
            log_line(run.id, 2, 1, &big),
            log_line(run.id, 2, 2, &big),
        ])
        .await
        .unwrap();
    let page = store.read_logs(run.id, 2, 0, 100, 1_000).await.unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].message.len(), 16 * 1024);
}

async fn retention_purges_what_it_no_longer_keeps(store: Arc<dyn Store>) {
    let day = 86_400;
    // Old and finished: purged with its logs and its key.
    let old = queued("t", 0);
    insert(&*store, old.clone(), Some(key(&old, "old", 0))).await;
    store.record(succeeded(old.clone(), 0)).await.unwrap();
    store
        .append_logs(vec![log_line(old.id, 2, 1, "old")])
        .await
        .unwrap();
    // Old but active: never purged.
    let waiting = queued("t", 1);
    insert(&*store, waiting.clone(), None).await;
    // Recent and finished, beyond the count per task: the oldest go first.
    let mut recent = Vec::new();
    for i in 0..3 {
        let run = queued("u", 40 * day + i);
        insert(&*store, run.clone(), None).await;
        store
            .record(succeeded(run.clone(), 40 * day + i))
            .await
            .unwrap();
        recent.push(run.id);
    }
    // A log line older than its own limit, of a run that is kept.
    store
        .append_logs(vec![
            LogLine {
                run: recent[2],
                record: LogRecord::new(
                    2,
                    1,
                    LogLevel::Info,
                    "t",
                    "early",
                    Vec::new(),
                    time(30 * day),
                ),
            },
            LogLine {
                run: recent[2],
                record: LogRecord::new(
                    2,
                    2,
                    LogLevel::Info,
                    "t",
                    "late",
                    Vec::new(),
                    time(40 * day),
                ),
            },
        ])
        .await
        .unwrap();

    let mut limits = retention();
    limits.per_task = 2;
    let purged = store.purge(time(41 * day), &limits).await.unwrap();
    assert_eq!(purged.runs, 2, "{purged:?}");
    assert_eq!(purged.log_lines, 2, "{purged:?}");
    assert_eq!(purged.keys, 0, "the key went with its run: {purged:?}");
    assert_eq!(store.get_run(old.id).await.unwrap(), None);
    assert_eq!(store.get_run(recent[0]).await.unwrap(), None);
    assert!(store.get_run(recent[1]).await.unwrap().is_some());
    assert!(store.get_run(waiting.id).await.unwrap().is_some());
    let kept = store
        .read_logs(recent[2], 2, 0, 10, usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        kept.iter().map(|r| r.message.as_str()).collect::<Vec<_>>(),
        vec!["late"]
    );
    // The purged run took its key: the same key makes a new run.
    let again = queued("t", 41 * day);
    assert_eq!(
        insert(&*store, again.clone(), Some(key(&again, "old", 41 * day))).await,
        Inserted::New
    );

    // Keys: by age, then beyond the cap, oldest first.
    for (i, k) in ["a", "b", "c"].iter().enumerate() {
        let run = queued("v", 42 * day);
        let second = 42 * day + i64::try_from(i).unwrap();
        insert(&*store, run.clone(), Some(key(&run, k, second))).await;
    }
    limits.max_keys = 2;
    let purged = store.purge(time(42 * day + 10), &limits).await.unwrap();
    // `old`'s new key (41 days) is beyond the window, `a` beyond the cap.
    assert_eq!(purged.keys, 2, "{purged:?}");
    let run = queued("v", 43 * day);
    assert_eq!(
        insert(&*store, run.clone(), Some(key(&run, "a", 43 * day))).await,
        Inserted::New
    );
    let run = queued("v", 43 * day);
    assert!(matches!(
        insert(&*store, run.clone(), Some(key(&run, "c", 43 * day))).await,
        Inserted::Existing { .. }
    ));
}

async fn a_reader_never_sees_half_a_unit(store: Arc<dyn Store>) {
    let s = schedule("often");
    store.save_schedule(s.clone()).await.unwrap();
    let writer = {
        let store = Arc::clone(&store);
        let s = s.clone();
        tokio::spawn(async move {
            for i in 1..=60 {
                let mut s = s.clone();
                s.summary.last_fire = Some(time(i));
                let mut run = queued("t", i);
                run.origin = Origin::Schedule(s.summary.id);
                store
                    .record_fire(Fire {
                        schedule: s,
                        runs: vec![StoredRun { run, key: None }],
                    })
                    .await
                    .unwrap();
            }
        })
    };
    loop {
        let loaded = store.load().await.unwrap();
        let fires = loaded.schedules[0]
            .summary
            .last_fire
            .map_or(0, |t| t.as_second() - time(0).as_second());
        assert_eq!(i64::try_from(loaded.active.len()).unwrap(), fires);
        if fires == 60 {
            break;
        }
        tokio::task::yield_now().await;
    }
    writer.await.unwrap();
}

/// The cases over a store made by `make`.
macro_rules! contract {
    ($module:ident, $make:expr) => {
        mod $module {
            use super::*;

            async fn with(case: impl AsyncFnOnce(Arc<dyn Store>)) {
                let dir = TempDir::new("contract");
                let make: fn(&TempDir) -> Arc<dyn Store> = $make;
                case(make(&dir)).await;
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn a_run_comes_back_as_stored() {
                with(super::a_run_comes_back_as_stored).await;
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn one_key_of_one_actor_never_creates_two_runs() {
                with(super::one_key_of_one_actor_never_creates_two_runs).await;
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn runs_are_listed_newest_first_by_pages_and_filters() {
                with(super::runs_are_listed_newest_first_by_pages_and_filters).await;
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn a_fire_is_stored_with_its_runs() {
                with(super::a_fire_is_stored_with_its_runs).await;
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn load_reads_what_recovery_needs() {
                with(super::load_reads_what_recovery_needs).await;
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn logs_are_readable_once_appended() {
                with(super::logs_are_readable_once_appended).await;
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn retention_purges_what_it_no_longer_keeps() {
                with(super::retention_purges_what_it_no_longer_keeps).await;
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn a_reader_never_sees_half_a_unit() {
                with(super::a_reader_never_sees_half_a_unit).await;
            }
        }
    };
}

contract!(memory, |_| Arc::new(MemoryStore::new()));
contract!(sqlite, |dir| Arc::new(SqliteStore::open(dir.db()).unwrap()));
