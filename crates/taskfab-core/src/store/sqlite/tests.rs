//! Tests of `SqliteStore` beyond the shared store contract (`store::contract`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers fail the test on any unexpected value"
)]

use std::io::{BufRead, BufReader};
use std::process::{Command as Process, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rusqlite::Connection;
use taskfab_api::{IdSuffix, Origin, RunFilter, RunId};

use super::{Durability, OpenError, SqliteOptions, SqliteStore, list_query, schema};
use crate::store::contract::{TempDir, key, log_line, queued, schedule, succeeded, time};
use crate::store::{Fire, Inserted, Store, StoredRun};

/// A connection of the test itself, beside the store's.
fn raw(store: &SqliteStore) -> Connection {
    Connection::open(store.path()).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn everything_survives_a_reopening() {
    let dir = TempDir::new("reopen");
    let run = queued("t", 0);
    let finished = queued("t", 1);
    let s = schedule("nightly");
    {
        let store = SqliteStore::open(dir.db()).unwrap();
        store
            .insert_run(StoredRun {
                run: run.clone(),
                key: Some(key(&run, "k", 0)),
            })
            .await
            .unwrap();
        store
            .insert_run(StoredRun {
                run: finished.clone(),
                key: None,
            })
            .await
            .unwrap();
        store.record(succeeded(finished.clone(), 1)).await.unwrap();
        store.save_schedule(s.clone()).await.unwrap();
        store
            .append_logs(vec![log_line(run.id, 1, 1, "kept")])
            .await
            .unwrap();
    }
    let store = SqliteStore::open(dir.db()).unwrap();
    let loaded = store.load().await.unwrap();
    assert_eq!(loaded.active.len(), 1);
    assert_eq!(loaded.active[0].run, run);
    assert_eq!(loaded.active[0].key, Some(key(&run, "k", 0)));
    assert_eq!(loaded.finished, vec![succeeded(finished, 1).summary()]);
    assert_eq!(loaded.schedules, vec![s]);
    let logs = store.read_logs(run.id, 1, 0, 10, usize::MAX).await.unwrap();
    assert_eq!(logs[0].message, "kept");
    // The key is still held.
    let again = queued("t", 2);
    assert!(matches!(
        store
            .insert_run(StoredRun {
                run: again.clone(),
                key: Some(key(&again, "k", 2)),
            })
            .await
            .unwrap(),
        Inserted::Existing { .. }
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn one_engine_per_database() {
    let dir = TempDir::new("locked");
    let first = SqliteStore::open(dir.db()).unwrap();
    match SqliteStore::open(dir.db()) {
        Err(OpenError::StoreLocked { holder }) => assert_eq!(holder, Some(std::process::id())),
        other => panic!("expected StoreLocked, got {other:?}"),
    }
    drop(first);
    SqliteStore::open(dir.db()).unwrap();
}

#[test]
fn a_database_of_a_newer_version_is_refused() {
    let dir = TempDir::new("newer");
    drop(SqliteStore::open(dir.db()).unwrap());
    Connection::open(dir.db())
        .unwrap()
        .pragma_update(None, "user_version", 99)
        .unwrap();
    match SqliteStore::open(dir.db()) {
        Err(OpenError::SchemaTooNew { found, supported }) => {
            assert_eq!((found, supported), (99, schema::VERSION));
        }
        other => panic!("expected SchemaTooNew, got {other:?}"),
    }
}

#[test]
fn settings_out_of_bounds_are_refused() {
    let dir = TempDir::new("settings");
    for n in [0, 33] {
        let options = SqliteOptions::new().read_connections(n);
        assert!(matches!(
            SqliteStore::open_with(dir.db(), options),
            Err(OpenError::InvalidSetting { .. })
        ));
    }
    let full = SqliteOptions::new()
        .durability(Durability::Full)
        .read_connections(1);
    SqliteStore::open_with(dir.db(), full).unwrap();
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn the_files_are_private_to_their_owner() {
    use std::os::unix::fs::PermissionsExt;
    let dir = TempDir::new("modes");
    let store = SqliteStore::open(dir.db()).unwrap();
    store
        .insert_run(StoredRun {
            run: queued("t", 0),
            key: None,
        })
        .await
        .unwrap();
    for name in [
        "engine.db",
        "engine.db-wal",
        "engine.db-shm",
        "engine.db.lock",
    ] {
        let mode = std::fs::metadata(dir.0.join(name))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600, "{name}: {mode:o}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failure_inside_a_unit_stores_none_of_it() {
    let dir = TempDir::new("units");
    let store = SqliteStore::open(dir.db()).unwrap();
    let s = schedule("nightly");
    store.save_schedule(s.clone()).await.unwrap();
    let run = queued("t", 0);
    store
        .insert_run(StoredRun {
            run: run.clone(),
            key: None,
        })
        .await
        .unwrap();
    store.set_failing_inside_units(true);

    // (c) A run and its key.
    let keyed = queued("t", 1);
    let stored = StoredRun {
        run: keyed.clone(),
        key: Some(key(&keyed, "k", 1)),
    };
    assert!(store.insert_run(stored.clone()).await.is_err());
    // (b) A transition and its attempt record.
    assert!(store.record(succeeded(run.clone(), 1)).await.is_err());
    // (a) A fire and its run.
    let mut fired = s.clone();
    fired.summary.last_fire = Some(time(300));
    let mut fire_run = queued("t", 300);
    fire_run.origin = Origin::Schedule(s.summary.id);
    let fire = Fire {
        schedule: fired,
        runs: vec![StoredRun {
            run: fire_run.clone(),
            key: None,
        }],
    };
    assert!(store.record_fire(fire.clone()).await.is_err());

    store.set_failing_inside_units(false);
    assert_eq!(store.get_run(keyed.id).await.unwrap(), None);
    assert_eq!(store.get_run(run.id).await.unwrap(), Some(run.clone()));
    assert_eq!(store.get_run(fire_run.id).await.unwrap(), None);
    assert_eq!(store.load().await.unwrap().schedules, vec![s]);
    // Nothing was half stored: the same writes now succeed whole.
    assert_eq!(store.insert_run(stored).await.unwrap(), Inserted::New);
    store.record_fire(fire).await.unwrap();
    assert!(store.get_run(fire_run.id).await.unwrap().is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn flush_returns_once_the_writes_before_it_are_committed() {
    let dir = TempDir::new("flush");
    let store = Arc::new(SqliteStore::open(dir.db()).unwrap());
    let run = queued("t", 0);
    store
        .insert_run(StoredRun {
            run: run.clone(),
            key: None,
        })
        .await
        .unwrap();
    // A log append held in its batch, then a flush.
    let append = {
        let store = Arc::clone(&store);
        let id = run.id;
        tokio::spawn(async move { store.append_logs(vec![log_line(id, 1, 1, "held")]).await })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    store.flush().await.unwrap();
    let lines: i64 = raw(&store)
        .query_row("SELECT count(*) FROM logs", [], |r| r.get(0))
        .unwrap();
    assert_eq!(lines, 1);
    append.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_corrupt_row_is_reported_and_skipped() {
    let dir = TempDir::new("corrupt");
    let store = SqliteStore::open(dir.db()).unwrap();
    let good = queued("t", 0);
    let bad = queued("t", 1);
    for run in [&good, &bad] {
        store
            .insert_run(StoredRun {
                run: run.clone(),
                key: None,
            })
            .await
            .unwrap();
    }
    let s = schedule("broken");
    store.save_schedule(s.clone()).await.unwrap();
    store
        .append_logs(vec![
            log_line(good.id, 1, 1, "one"),
            log_line(good.id, 1, 2, "two"),
        ])
        .await
        .unwrap();
    let conn = raw(&store);
    conn.execute(
        "UPDATE runs SET head = '{not json' WHERE id = ?1",
        [bad.id.as_bytes().as_slice()],
    )
    .unwrap();
    conn.execute("UPDATE schedules SET body = 'x'", []).unwrap();
    conn.execute("UPDATE logs SET body = '[]' WHERE line = 1", [])
        .unwrap();

    let ids: Vec<RunId> = store
        .list_runs(&RunFilter::new(), None, None, 10)
        .await
        .unwrap()
        .iter()
        .map(|r| r.id)
        .collect();
    assert_eq!(ids, vec![good.id]);
    assert_eq!(store.get_run(bad.id).await.unwrap(), None);
    let loaded = store.load().await.unwrap();
    assert_eq!(loaded.active.len(), 1);
    assert!(loaded.schedules.is_empty());
    let logs = store
        .read_logs(good.id, 1, 0, 10, usize::MAX)
        .await
        .unwrap();
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0].message, "two");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_suffix_goes_through_the_index_of_short_forms() {
    let dir = TempDir::new("plan");
    let store = SqliteStore::open(dir.db()).unwrap();
    let suffix: IdSuffix = "0123456789abcdef".parse().unwrap();
    let (sql, _) = list_query(&RunFilter::new(), Some(&suffix), Some(RunId::generate()))
        .unwrap()
        .unwrap();
    let conn = raw(&store);
    let mut explain = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
    let count = explain.parameter_count();
    let params = vec![rusqlite::types::Value::Null; count];
    let plan: Vec<String> = explain
        .query_map(rusqlite::params_from_iter(params), |r| {
            r.get::<_, String>(3)
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let plan = plan.join("\n");
    assert!(plan.contains("USING INDEX runs_short"), "{plan}");
    assert!(!plan.contains("SCAN runs"), "{plan}");
}

#[tokio::test(flavor = "multi_thread")]
async fn reads_go_on_beside_a_busy_writer() {
    let dir = TempDir::new("readers");
    let store = Arc::new(SqliteStore::open(dir.db()).unwrap());
    let run = queued("t", 0);
    store
        .insert_run(StoredRun {
            run: run.clone(),
            key: None,
        })
        .await
        .unwrap();
    let busy = {
        let store = Arc::clone(&store);
        tokio::spawn(async move {
            store
                .write(|_| {
                    std::thread::sleep(Duration::from_millis(600));
                    Ok(())
                })
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    let start = Instant::now();
    let reads: Vec<_> = (0..8)
        .map(|_| {
            let store = Arc::clone(&store);
            tokio::spawn(async move { store.get_run(run.id).await })
        })
        .collect();
    for read in reads {
        assert!(read.await.unwrap().unwrap().is_some());
    }
    assert!(
        start.elapsed() < Duration::from_millis(400),
        "{:?}",
        start.elapsed()
    );
    busy.await.unwrap().unwrap();
}

/// The child of `a_killed_writer_leaves_whole_units_and_a_free_lock`: writes units until
/// it is killed. Does nothing without its environment variable.
#[test]
#[ignore = "run by a_killed_writer_leaves_whole_units_and_a_free_lock as a child process"]
fn child_writes_until_killed() {
    let Ok(db) = std::env::var("TASKFAB_SQLITE_CHILD_DB") else {
        return;
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async move {
        let store = SqliteStore::open(&db).unwrap();
        let s = schedule("often");
        store.save_schedule(s.clone()).await.unwrap();
        // Until the parent kills the process.
        for i in 1..i64::MAX {
            let mut fired = s.clone();
            fired.summary.last_fire = Some(time(i));
            let mut run = queued("t", i);
            run.origin = Origin::Schedule(s.summary.id);
            store
                .record_fire(Fire {
                    schedule: fired,
                    runs: vec![StoredRun { run, key: None }],
                })
                .await
                .unwrap();
            let keyed = queued("t", i);
            let k = key(&keyed, &format!("k{i}"), i);
            store
                .insert_run(StoredRun {
                    run: keyed,
                    key: Some(k),
                })
                .await
                .unwrap();
            if i == 20 {
                println!("ready");
            }
        }
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn a_killed_writer_leaves_whole_units_and_a_free_lock() {
    let dir = TempDir::new("killed");
    let mut child = Process::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "store::sqlite::tests::child_writes_until_killed",
            "--nocapture",
            "--test-threads=1",
        ])
        .env("TASKFAB_SQLITE_CHILD_DB", dir.db())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let mut lines = BufReader::new(stdout).lines();
    let ready = lines.any(|line| line.is_ok_and(|l| l.contains("ready")));
    assert!(ready, "the child never got ready");
    std::thread::sleep(Duration::from_millis(fastrand::u64(10..150)));
    child.kill().unwrap();
    child.wait().unwrap();

    // The lock went with the process.
    let store = SqliteStore::open(dir.db()).unwrap();
    let loaded = store.load().await.unwrap();
    let fires = loaded.schedules[0]
        .summary
        .last_fire
        .map_or(0, |t| t.as_second() - time(0).as_second());
    let (from_fires, keyed): (Vec<_>, Vec<_>) = loaded
        .active
        .iter()
        .partition(|r| matches!(r.run.origin, Origin::Schedule(_)));
    assert!(fires >= 20);
    // (a) Each fire with its run.
    assert_eq!(i64::try_from(from_fires.len()).unwrap(), fires);
    // (c) Each run with its key, each key with its run.
    assert!(keyed.iter().all(|r| r.key.is_some()));
    let keys: i64 = raw(&store)
        .query_row("SELECT count(*) FROM idempotency_keys", [], |r| r.get(0))
        .unwrap();
    assert_eq!(i64::try_from(keyed.len()).unwrap(), keys);
}
