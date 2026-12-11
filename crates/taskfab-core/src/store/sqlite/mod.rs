//! `SqliteStore`: everything survives a restart (feature `sqlite`, ENGINE §8.1).
//!
//! - **One writer.** A dedicated thread owns the only writing connection and runs the writes
//!   in the order they are issued, each atomic unit in one transaction. It holds the
//!   `append_logs` calls of up to 100 ms or 1 000 lines and commits them together; a call
//!   returns once its lines are committed, so readable.
//! - **Readers.** A fixed set of read-only connections (4 by default) serve the reads on
//!   blocking threads, beside the writer: WAL mode lets them read the last committed state,
//!   so a unit is never seen in halves.
//! - **Lock.** `open` takes an exclusive lock on `<database>.lock` for the life of the store:
//!   a second engine on the same database fails with `OpenError::StoreLocked`.
//! - **Files.** The database, its WAL files and the lock file are created with mode `0600`
//!   on Unix. Secret parameters are stored in clear text: protect the database and its
//!   backups like the secrets themselves. A database on a network file system, where
//!   advisory locks are unreliable, is not supported.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use jiff::{SignedDuration, Timestamp};
use rusqlite::{Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior};
use taskfab_api::{IdSuffix, LogRecord, Origin, Run, RunFilter, RunId, RunSummary, ScheduleId};
use tokio::sync::{Semaphore, oneshot};

use super::{
    Fire, IdempotencyKey, Inserted, Loaded, LogLine, Purged, Retention, Store, StoreError,
    StoredRun, StoredSchedule, sealed,
};
use crate::lock_file::{LockError, LockFile, holder_text};

mod codec;
mod schema;
#[cfg(test)]
mod tests;

/// The finished runs `load` returns at most (the cap of a snapshot, API §9.1).
const LOADED_FINISHED: i64 = 1_000;
/// How long `append_logs` calls are held to be committed together.
const LOG_BATCH_TIME: Duration = Duration::from_millis(100);
/// How many log lines are committed together at most.
const LOG_BATCH_LINES: usize = 1_000;
/// The default number of read connections (API §9.1).
pub const DEFAULT_READ_CONNECTIONS: usize = 4;
/// The most read connections (API §9.1).
pub const MAX_READ_CONNECTIONS: usize = 32;
/// How long a connection waits for a lock held by another one before failing (transient).
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// How durable a commit is (ENGINE §8.2).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Durability {
    /// `synchronous=NORMAL` (the default): a commit survives a crash of the process, but a
    /// power loss or an OS crash may lose the last commits.
    #[default]
    Normal,
    /// `synchronous=FULL`: every commit is on disk before it returns, at the cost of one
    /// synchronous write per transition.
    Full,
}

/// The settings of [`SqliteStore::open_with`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SqliteOptions {
    /// How durable a commit is (default [`Durability::Normal`]).
    pub durability: Durability,
    /// The read connections (default 4, at most 32).
    pub read_connections: usize,
}

impl Default for SqliteOptions {
    fn default() -> Self {
        Self {
            durability: Durability::Normal,
            read_connections: DEFAULT_READ_CONNECTIONS,
        }
    }
}

impl SqliteOptions {
    /// The default settings.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the durability.
    pub fn durability(mut self, durability: Durability) -> Self {
        self.durability = durability;
        self
    }

    /// Sets the number of read connections, from 1 to 32.
    pub fn read_connections(mut self, n: usize) -> Self {
        self.read_connections = n;
        self
    }
}

/// Why [`SqliteStore::open`] failed (API §11.4).
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum OpenError {
    /// Another engine holds the database: one engine per database (ENGINE §8.1).
    #[error("the store is locked by {}: one engine per database", holder_text(*holder))]
    StoreLocked {
        /// The holder's process id, read from the lock file, when it can be read.
        holder: Option<u32>,
    },
    /// A file could not be created, opened or locked.
    #[error("cannot open the store: {0}")]
    Io(#[from] std::io::Error),
    /// SQLite refused the database.
    #[error("cannot open the store: {message}")]
    Sqlite {
        /// What SQLite said.
        message: String,
    },
    /// The database was written by a newer version of taskfab.
    #[error(
        "the store's schema is version {found}, newer than the version {supported} this version of taskfab supports"
    )]
    SchemaTooNew {
        /// The version found.
        found: u32,
        /// The newest version this code supports.
        supported: u32,
    },
    /// A setting is out of its bounds.
    #[error("invalid store setting {setting}: {reason}")]
    InvalidSetting {
        /// The setting.
        setting: &'static str,
        /// Why.
        reason: String,
    },
}

impl From<rusqlite::Error> for OpenError {
    fn from(e: rusqlite::Error) -> Self {
        Self::Sqlite {
            message: e.to_string(),
        }
    }
}

/// A store in an SQLite database: everything survives a restart, within its durability.
///
/// ```no_run
/// # fn demo() -> Result<(), Box<dyn std::error::Error>> {
/// use taskfab_core::{Engine, SqliteStore};
///
/// // The directory exists (mode 0700 recommended); the database is created if needed.
/// let engine = Engine::builder()
///     .name("demo")
///     .store(SqliteStore::open("/var/lib/demo/engine.db")?)
///     .build()?;
/// # Ok(()) }
/// ```
pub struct SqliteStore {
    path: PathBuf,
    writer: Option<mpsc::Sender<Command>>,
    thread: Option<JoinHandle<()>>,
    readers: Arc<Readers>,
    faults: Arc<Faults>,
    // Released last, once the connections are closed.
    lock: LockFile,
}

impl std::fmt::Debug for SqliteStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteStore")
            .field("path", &self.path)
            .field("lock", &self.lock.path())
            .finish_non_exhaustive()
    }
}

/// Failures injected by tests.
#[derive(Debug, Default)]
struct Faults {
    /// Every write fails at once.
    failing: AtomicBool,
    /// Each atomic unit fails after its first statement, inside its transaction.
    inside_units: AtomicBool,
}

impl Faults {
    fn check(&self) -> Result<(), StoreError> {
        if self.failing.load(Ordering::SeqCst) {
            return Err(StoreError::transient("the store is failing (test)"));
        }
        Ok(())
    }

    fn inside_unit(&self) -> Result<(), StoreError> {
        if self.inside_units.load(Ordering::SeqCst) {
            return Err(StoreError::transient("a failure inside a unit (test)"));
        }
        Ok(())
    }
}

/// The read connections: a fixed set, each lent to one blocking task at a time.
struct Readers {
    path: PathBuf,
    idle: Mutex<Vec<Connection>>,
    permits: Semaphore,
}

impl Readers {
    fn take(&self) -> Result<Connection, StoreError> {
        let conn = self
            .idle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pop();
        match conn {
            Some(conn) => Ok(conn),
            // A read whose future was dropped kept its connection: open another one.
            None => open_reader(&self.path).map_err(sql_error),
        }
    }

    fn put(&self, conn: Connection) {
        self.idle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(conn);
    }
}

type Job = Box<dyn FnOnce(&mut Connection) + Send>;
type Reply = oneshot::Sender<Result<(), StoreError>>;

enum Command {
    Job(Job),
    Logs(Vec<LogLine>, Reply),
}

/// An SQLite error as a store error: a damaged database is corrupt, anything else transient.
fn sql_error(e: rusqlite::Error) -> StoreError {
    let corrupt = matches!(
        e.sqlite_error_code(),
        Some(rusqlite::ErrorCode::DatabaseCorrupt | rusqlite::ErrorCode::NotADatabase)
    );
    let message = format!("sqlite: {e}");
    if corrupt {
        StoreError::corrupt(message)
    } else {
        StoreError::transient(message)
    }
}

fn stopped() -> StoreError {
    StoreError::transient("the store's writer has stopped")
}

fn open_reader(path: &Path) -> rusqlite::Result<Connection> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(BUSY_TIMEOUT)?;
    Ok(conn)
}

/// Creates the database file with mode `0600` if it does not exist, so that SQLite creates
/// its WAL files with the same mode; warns when its directory is writable by others.
fn prepare_files(path: &Path) -> std::io::Result<()> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        options.mode(0o600);
        let dir = match path.parent() {
            Some(dir) if !dir.as_os_str().is_empty() => dir,
            _ => Path::new("."),
        };
        if let Ok(meta) = std::fs::metadata(dir)
            && meta.permissions().mode() & 0o022 != 0
        {
            tracing::warn!(
                target: "taskfab",
                directory = %dir.display(),
                "the store's directory is writable by group or others: whoever can write there can replace the database"
            );
        }
    }
    options.open(path).map(drop)
}

impl SqliteStore {
    /// Opens (or creates) the database at `path`, with the default settings. The directory
    /// must exist.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, OpenError> {
        Self::open_with(path, SqliteOptions::default())
    }

    /// Opens (or creates) the database at `path`.
    pub fn open_with(path: impl AsRef<Path>, options: SqliteOptions) -> Result<Self, OpenError> {
        if !(1..=MAX_READ_CONNECTIONS).contains(&options.read_connections) {
            return Err(OpenError::InvalidSetting {
                setting: "read_connections",
                reason: format!("from 1 to {MAX_READ_CONNECTIONS}"),
            });
        }
        let path = path.as_ref().to_path_buf();
        let mut lock_path = path.clone().into_os_string();
        lock_path.push(".lock");
        let lock = LockFile::acquire(Path::new(&lock_path)).map_err(|e| match e {
            LockError::Locked { holder, .. } => OpenError::StoreLocked { holder },
            LockError::Io { source, .. } => OpenError::Io(source),
        })?;
        prepare_files(&path)?;

        let mut conn = Connection::open_with_flags(
            &path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(BUSY_TIMEOUT)?;
        let mode: String =
            conn.pragma_update_and_check(None, "journal_mode", "WAL", |r| r.get(0))?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(OpenError::Sqlite {
                message: format!("the database cannot use WAL mode (journal mode {mode})"),
            });
        }
        let synchronous = match options.durability {
            Durability::Normal => "NORMAL",
            Durability::Full => "FULL",
        };
        conn.pragma_update(None, "synchronous", synchronous)?;
        schema::migrate(&mut conn).map_err(|e| match e {
            schema::SchemaError::TooNew { found } => OpenError::SchemaTooNew {
                found,
                supported: schema::VERSION,
            },
            schema::SchemaError::Sqlite(e) => e.into(),
        })?;

        let mut idle = Vec::with_capacity(options.read_connections);
        for _ in 0..options.read_connections {
            idle.push(open_reader(&path)?);
        }
        let readers = Arc::new(Readers {
            path: path.clone(),
            idle: Mutex::new(idle),
            permits: Semaphore::new(options.read_connections),
        });

        let (tx, rx) = mpsc::channel();
        let thread = std::thread::Builder::new()
            .name("taskfab-sqlite-writer".to_owned())
            .spawn(move || write_loop(conn, &rx))?;
        Ok(Self {
            path,
            writer: Some(tx),
            thread: Some(thread),
            readers,
            faults: Arc::new(Faults::default()),
            lock,
        })
    }

    /// The path of the database.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Makes every write fail with a transient error, or stop failing: for tests of a
    /// store outage.
    #[cfg(any(test, feature = "testing"))]
    pub fn set_failing(&self, failing: bool) {
        self.faults.failing.store(failing, Ordering::SeqCst);
    }

    /// Makes each atomic unit fail after its first statement, inside its transaction: for
    /// tests of the store contract.
    #[cfg(test)]
    fn set_failing_inside_units(&self, failing: bool) {
        self.faults.inside_units.store(failing, Ordering::SeqCst);
    }

    fn send(&self, command: Command) -> Result<(), StoreError> {
        self.writer
            .as_ref()
            .ok_or_else(stopped)?
            .send(command)
            .map_err(|_| stopped())
    }

    /// Runs `f` on the writer, in order with the other writes.
    async fn write<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T, StoreError> + Send + 'static,
    ) -> Result<T, StoreError> {
        let (tx, rx) = oneshot::channel();
        let job: Job = Box::new(move |conn| {
            let _ = tx.send(f(conn));
        });
        self.send(Command::Job(job))?;
        rx.await.map_err(|_| stopped())?
    }

    /// Runs `f` on a read connection, on a blocking thread.
    async fn read<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T, StoreError> + Send + 'static,
    ) -> Result<T, StoreError> {
        let _permit = self
            .readers
            .permits
            .acquire()
            .await
            .map_err(|_| stopped())?;
        let mut conn = self.readers.take()?;
        let (conn, result) = tokio::task::spawn_blocking(move || {
            let result = f(&mut conn);
            (conn, result)
        })
        .await
        .map_err(|e| StoreError::transient(format!("a read of the store failed: {e}")))?;
        self.readers.put(conn);
        result
    }
}

impl Drop for SqliteStore {
    fn drop(&mut self) {
        // The writer commits what it holds, then ends; the lock goes last.
        self.writer = None;
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// The writer thread: runs the commands in order; holds log appends to commit them together.
fn write_loop(mut conn: Connection, rx: &mpsc::Receiver<Command>) {
    let mut next = None;
    loop {
        let command = match next.take() {
            Some(command) => command,
            None => match rx.recv() {
                Ok(command) => command,
                Err(_) => return,
            },
        };
        match command {
            Command::Job(job) => run_job(&mut conn, job),
            Command::Logs(lines, reply) => {
                let mut batch = vec![(lines, reply)];
                let mut count = batch[0].0.len();
                let deadline = Instant::now() + LOG_BATCH_TIME;
                while count < LOG_BATCH_LINES {
                    let wait = deadline.saturating_duration_since(Instant::now());
                    match rx.recv_timeout(wait) {
                        Ok(Command::Logs(lines, reply)) => {
                            count += lines.len();
                            batch.push((lines, reply));
                        }
                        // Any other write ends the batch, and runs after it.
                        Ok(other) => {
                            next = Some(other);
                            break;
                        }
                        Err(_) => break,
                    }
                }
                let result = commit_logs(&mut conn, batch.iter().flat_map(|(l, _)| l));
                for (_, reply) in batch {
                    let _ = reply.send(result.clone());
                }
            }
        }
    }
}

/// Runs a job; a panic in it fails that job only (its caller gets an error).
fn run_job(conn: &mut Connection, job: Job) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| job(conn)));
}

fn commit_logs<'a>(
    conn: &mut Connection,
    lines: impl Iterator<Item = &'a LogLine>,
) -> Result<(), StoreError> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(sql_error)?;
    {
        let mut insert = tx
            .prepare_cached(
                "INSERT OR IGNORE INTO logs (run, attempt, line, time, body) VALUES (?1, ?2, ?3, ?4, ?5)",
            )
            .map_err(sql_error)?;
        for line in lines {
            let r = &line.record;
            let line_number = i64::try_from(r.line)
                .map_err(|_| codec::corrupt(format!("log line number {}", r.line)))?;
            insert
                .execute(rusqlite::params![
                    line.run.as_bytes().as_slice(),
                    r.attempt,
                    line_number,
                    codec::micros(r.time),
                    codec::encode_log(r)?,
                ])
                .map_err(sql_error)?;
        }
    }
    tx.commit().map_err(sql_error)
}

fn immediate(conn: &mut Connection) -> Result<Transaction<'_>, StoreError> {
    conn.transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(sql_error)
}

/// Inserts or replaces the row of a run.
fn put_run(tx: &Transaction<'_>, run: &Run) -> Result<(), StoreError> {
    let row = codec::encode_run(run)?;
    tx.prepare_cached(
        "INSERT INTO runs (id, short, task, state, active, origin, created, finished, head, detail)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
         ON CONFLICT (id) DO UPDATE SET state = excluded.state, active = excluded.active,
             finished = excluded.finished, head = excluded.head, detail = excluded.detail",
    )
    .and_then(|mut s| {
        s.execute(rusqlite::params![
            row.id.as_slice(),
            row.short,
            row.task,
            row.state,
            row.active,
            row.origin.as_ref().map(<[u8; 16]>::as_slice),
            row.created,
            row.finished,
            row.head,
            row.detail,
        ])
    })
    .map(drop)
    .map_err(sql_error)
}

fn put_key(tx: &Transaction<'_>, key: &IdempotencyKey) -> Result<(), StoreError> {
    tx.prepare_cached(
        "INSERT OR REPLACE INTO idempotency_keys (actor, key, hash, run, time) VALUES (?1, ?2, ?3, ?4, ?5)",
    )
    .and_then(|mut s| {
        s.execute(rusqlite::params![
            key.actor,
            key.key,
            codec::hash_to_sql(key.hash),
            key.run.as_bytes().as_slice(),
            codec::micros(key.time),
        ])
    })
    .map(drop)
    .map_err(sql_error)
}

fn put_schedule(tx: &Transaction<'_>, schedule: &StoredSchedule) -> Result<(), StoreError> {
    let body = codec::encode_schedule(schedule)?;
    tx.prepare_cached("INSERT OR REPLACE INTO schedules (id, body) VALUES (?1, ?2)")
        .and_then(|mut s| {
            s.execute(rusqlite::params![
                schedule.summary.id.as_bytes().as_slice(),
                body
            ])
        })
        .map(drop)
        .map_err(sql_error)
}

/// Reports a corrupt row, which the read then skips (§8.1, §13.6).
fn skip_corrupt(what: &str, error: &StoreError) {
    tracing::warn!(target: "taskfab", error = %error, "a corrupt {what} row of the store was skipped");
}

/// The run columns a query selects, in this order.
const RUN_COLUMNS: &str = "id, task, state, origin, head";

fn run_from_row(
    row: &rusqlite::Row<'_>,
    detail: bool,
) -> rusqlite::Result<Result<Run, StoreError>> {
    let id: Vec<u8> = row.get(0)?;
    let task: String = row.get(1)?;
    let state: String = row.get(2)?;
    let origin: Option<Vec<u8>> = row.get(3)?;
    let head: String = row.get(4)?;
    let detail: Option<String> = if detail { row.get(5)? } else { None };
    Ok(codec::decode_run(
        &id,
        task,
        &state,
        origin.as_deref(),
        &head,
        detail.as_deref(),
    ))
}

/// The key of a run, by its run id.
fn key_of(conn: &Connection, run: &RunId) -> Result<Option<IdempotencyKey>, StoreError> {
    conn.prepare_cached("SELECT actor, key, hash, time FROM idempotency_keys WHERE run = ?1")
        .and_then(|mut s| {
            s.query_row([run.as_bytes().as_slice()], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                ))
            })
            .optional()
        })
        .map_err(sql_error)?
        .map(|(actor, key, hash, time)| {
            Ok(IdempotencyKey {
                actor,
                key,
                hash: codec::hash_from_sql(hash),
                run: *run,
                time: Timestamp::from_microsecond(time).map_err(codec::corrupt)?,
            })
        })
        .transpose()
}

/// `t - age`, or the earliest instant when that is out of range (nothing is older).
fn cutoff(now: Timestamp, age: Duration) -> i64 {
    SignedDuration::try_from(age)
        .ok()
        .and_then(|age| now.checked_sub(age).ok())
        .map_or(i64::MIN, codec::micros)
}

/// The query of `list_runs` and its values; `None` when nothing can match.
fn list_query(
    filter: &RunFilter,
    suffix: Option<&IdSuffix>,
    after: Option<RunId>,
) -> Result<Option<(String, Vec<rusqlite::types::Value>)>, StoreError> {
    let mut conditions: Vec<String> = Vec::new();
    let mut values: Vec<rusqlite::types::Value> = Vec::new();
    let bind = |values: &mut Vec<rusqlite::types::Value>, v: rusqlite::types::Value| {
        values.push(v);
        format!("?{}", values.len())
    };
    let mut source = "runs";
    if let Some(suffix) = suffix {
        let s = suffix.as_str();
        let Ok(short) = u32::from_str_radix(&s[s.len().saturating_sub(8)..], 16) else {
            return Ok(None);
        };
        // Through the index of short forms, never a scan (§8.1).
        source = "runs INDEXED BY runs_short";
        let p = bind(&mut values, i64::from(short).into());
        conditions.push(format!("short = {p}"));
    }
    if let Some(after) = after {
        let p = bind(&mut values, after.as_bytes().to_vec().into());
        conditions.push(format!("id < {p}"));
    }
    if !filter.states.is_empty() {
        let mut ps = Vec::new();
        for state in &filter.states {
            ps.push(bind(
                &mut values,
                codec::state_code(*state)?.to_owned().into(),
            ));
        }
        conditions.push(format!("state IN ({})", ps.join(", ")));
    }
    if !filter.tasks.is_empty() {
        let ps: Vec<String> = filter
            .tasks
            .iter()
            .map(|t| bind(&mut values, t.as_str().to_owned().into()))
            .collect();
        conditions.push(format!("task IN ({})", ps.join(", ")));
    }
    match filter.origin {
        None => {}
        Some(Origin::Request) => conditions.push("origin IS NULL".to_owned()),
        Some(Origin::Schedule(id)) => {
            let p = bind(&mut values, id.as_bytes().to_vec().into());
            conditions.push(format!("origin = {p}"));
        }
    }
    if let Some(range) = &filter.created {
        // Microseconds here; the exact instants are checked below.
        if let Some(from) = range.from {
            let p = bind(&mut values, codec::micros(from).into());
            conditions.push(format!("created >= {p}"));
        }
        if let Some(to) = range.to {
            let p = bind(&mut values, codec::micros(to).into());
            conditions.push(format!("created <= {p}"));
        }
    }
    let mut sql = format!("SELECT {RUN_COLUMNS} FROM {source}");
    if !conditions.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&conditions.join(" AND "));
    }
    sql.push_str(" ORDER BY id DESC");
    Ok(Some((sql, values)))
}

impl sealed::Sealed for SqliteStore {}

#[async_trait]
impl Store for SqliteStore {
    async fn load(&self) -> Result<Loaded, StoreError> {
        self.read(|conn| {
            let tx = conn.transaction().map_err(sql_error)?;
            let mut loaded = Loaded::default();
            {
                let mut active = tx
                    .prepare(&format!(
                        "SELECT {RUN_COLUMNS}, detail FROM runs WHERE active = 1 ORDER BY id"
                    ))
                    .map_err(sql_error)?;
                let mut rows = active.query([]).map_err(sql_error)?;
                while let Some(row) = rows.next().map_err(sql_error)? {
                    match run_from_row(row, true).map_err(sql_error)? {
                        Ok(run) => {
                            let key = key_of(&tx, &run.id)?;
                            loaded.active.push(StoredRun { run, key });
                        }
                        Err(e) => skip_corrupt("run", &e),
                    }
                }
                let mut finished = tx
                    .prepare(&format!(
                        "SELECT {RUN_COLUMNS} FROM runs WHERE active = 0 ORDER BY id DESC LIMIT ?1"
                    ))
                    .map_err(sql_error)?;
                let mut rows = finished.query([LOADED_FINISHED]).map_err(sql_error)?;
                while let Some(row) = rows.next().map_err(sql_error)? {
                    match run_from_row(row, false).map_err(sql_error)? {
                        Ok(run) => loaded.finished.push(run.summary()),
                        Err(e) => skip_corrupt("run", &e),
                    }
                }
                let mut schedules = tx
                    .prepare("SELECT id, body FROM schedules ORDER BY id")
                    .map_err(sql_error)?;
                let mut rows = schedules.query([]).map_err(sql_error)?;
                while let Some(row) = rows.next().map_err(sql_error)? {
                    let id: Vec<u8> = row.get(0).map_err(sql_error)?;
                    let body: String = row.get(1).map_err(sql_error)?;
                    match codec::decode_schedule(&id, &body) {
                        Ok(schedule) => loaded.schedules.push(schedule),
                        Err(e) => skip_corrupt("schedule", &e),
                    }
                }
            }
            tx.commit().map_err(sql_error)?;
            Ok(loaded)
        })
        .await
    }

    async fn insert_run(&self, run: StoredRun) -> Result<Inserted, StoreError> {
        self.faults.check()?;
        let faults = Arc::clone(&self.faults);
        self.write(move |conn| {
            let tx = immediate(conn)?;
            if let Some(key) = &run.key {
                let existing = tx
                    .prepare_cached(
                        "SELECT run, hash FROM idempotency_keys WHERE actor = ?1 AND key = ?2",
                    )
                    .and_then(|mut s| {
                        s.query_row(rusqlite::params![key.actor, key.key], |row| {
                            Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, i64>(1)?))
                        })
                        .optional()
                    })
                    .map_err(sql_error)?;
                if let Some((id, hash)) = existing {
                    return Ok(Inserted::Existing {
                        run: RunId::from_bytes(codec::id_bytes(&id)?),
                        hash: codec::hash_from_sql(hash),
                    });
                }
                put_key(&tx, key)?;
                faults.inside_unit()?;
            }
            put_run(&tx, &run.run)?;
            faults.inside_unit()?;
            tx.commit().map_err(sql_error)?;
            Ok(Inserted::New)
        })
        .await
    }

    async fn record(&self, run: Run) -> Result<(), StoreError> {
        self.faults.check()?;
        let faults = Arc::clone(&self.faults);
        self.write(move |conn| {
            let tx = immediate(conn)?;
            put_run(&tx, &run)?;
            faults.inside_unit()?;
            tx.commit().map_err(sql_error)
        })
        .await
    }

    async fn get_run(&self, run: RunId) -> Result<Option<Run>, StoreError> {
        self.read(move |conn| {
            let found = conn
                .prepare_cached(&format!(
                    "SELECT {RUN_COLUMNS}, detail FROM runs WHERE id = ?1"
                ))
                .and_then(|mut s| {
                    s.query_row([run.as_bytes().as_slice()], |row| run_from_row(row, true))
                        .optional()
                })
                .map_err(sql_error)?;
            match found {
                None => Ok(None),
                Some(Ok(run)) => Ok(Some(run)),
                Some(Err(e)) => {
                    skip_corrupt("run", &e);
                    Ok(None)
                }
            }
        })
        .await
    }

    async fn list_runs(
        &self,
        filter: &RunFilter,
        suffix: Option<&IdSuffix>,
        after: Option<RunId>,
        limit: u32,
    ) -> Result<Vec<RunSummary>, StoreError> {
        let filter = filter.clone();
        let suffix = suffix.cloned();
        self.read(move |conn| {
            let limit = usize::try_from(limit).unwrap_or(usize::MAX);
            let Some((sql, values)) = list_query(&filter, suffix.as_ref(), after)? else {
                return Ok(Vec::new());
            };
            let mut statement = conn.prepare(&sql).map_err(sql_error)?;
            let mut rows = statement
                .query(rusqlite::params_from_iter(values))
                .map_err(sql_error)?;
            let mut out = Vec::new();
            while out.len() < limit {
                let Some(row) = rows.next().map_err(sql_error)? else {
                    break;
                };
                match run_from_row(row, false).map_err(sql_error)? {
                    Ok(run) => {
                        let summary = run.summary();
                        if filter.matches(&summary, suffix.as_ref()) {
                            out.push(summary);
                        }
                    }
                    Err(e) => skip_corrupt("run", &e),
                }
            }
            Ok(out)
        })
        .await
    }

    async fn save_schedule(&self, schedule: StoredSchedule) -> Result<(), StoreError> {
        self.faults.check()?;
        self.write(move |conn| {
            let tx = immediate(conn)?;
            put_schedule(&tx, &schedule)?;
            tx.commit().map_err(sql_error)
        })
        .await
    }

    async fn delete_schedule(&self, schedule: ScheduleId) -> Result<(), StoreError> {
        self.faults.check()?;
        self.write(move |conn| {
            conn.execute(
                "DELETE FROM schedules WHERE id = ?1",
                [schedule.as_bytes().as_slice()],
            )
            .map(drop)
            .map_err(sql_error)
        })
        .await
    }

    async fn record_fire(&self, fire: Fire) -> Result<(), StoreError> {
        self.faults.check()?;
        let faults = Arc::clone(&self.faults);
        self.write(move |conn| {
            let tx = immediate(conn)?;
            put_schedule(&tx, &fire.schedule)?;
            faults.inside_unit()?;
            for stored in &fire.runs {
                put_run(&tx, &stored.run)?;
                if let Some(key) = &stored.key {
                    put_key(&tx, key)?;
                }
            }
            tx.commit().map_err(sql_error)
        })
        .await
    }

    async fn append_logs(&self, lines: Vec<LogLine>) -> Result<(), StoreError> {
        self.faults.check()?;
        if lines.is_empty() {
            return Ok(());
        }
        let (tx, rx) = oneshot::channel();
        self.send(Command::Logs(lines, tx))?;
        rx.await.map_err(|_| stopped())?
    }

    async fn read_logs(
        &self,
        run: RunId,
        attempt: u32,
        after_line: u64,
        max_lines: u32,
        max_bytes: usize,
    ) -> Result<Vec<LogRecord>, StoreError> {
        self.read(move |conn| {
            let after = i64::try_from(after_line).unwrap_or(i64::MAX);
            let mut statement = conn
                .prepare_cached(
                    "SELECT line, body FROM logs WHERE run = ?1 AND attempt = ?2 AND line > ?3
                     ORDER BY line LIMIT ?4",
                )
                .map_err(sql_error)?;
            let mut rows = statement
                .query(rusqlite::params![
                    run.as_bytes().as_slice(),
                    attempt,
                    after,
                    max_lines
                ])
                .map_err(sql_error)?;
            let mut out: Vec<LogRecord> = Vec::new();
            let mut bytes = 0;
            while let Some(row) = rows.next().map_err(sql_error)? {
                let line: i64 = row.get(0).map_err(sql_error)?;
                let body: String = row.get(1).map_err(sql_error)?;
                let record = u64::try_from(line)
                    .map_err(|_| codec::corrupt(format!("log line number {line}")))
                    .and_then(|line| codec::decode_log(attempt, line, &body));
                match record {
                    Ok(record) => {
                        // At least one line, whatever its size (§8.1).
                        if !out.is_empty() && bytes + record.message.len() > max_bytes {
                            break;
                        }
                        bytes += record.message.len();
                        out.push(record);
                    }
                    Err(e) => skip_corrupt("log", &e),
                }
            }
            Ok(out)
        })
        .await
    }

    async fn purge(&self, now: Timestamp, retention: &Retention) -> Result<Purged, StoreError> {
        self.faults.check()?;
        let retention = retention.clone();
        self.write(move |conn| {
            let tx = immediate(conn)?;
            let mut purged = Purged::default();
            let old_runs = cutoff(now, retention.age);
            let per_task = i64::try_from(retention.per_task).unwrap_or(i64::MAX);
            let doomed: Vec<Vec<u8>> = {
                let mut statement = tx
                    .prepare(
                        "SELECT id FROM runs WHERE active = 0 AND finished < ?1
                         UNION
                         SELECT id FROM (
                             SELECT id, ROW_NUMBER() OVER (PARTITION BY task ORDER BY id DESC) AS n
                             FROM runs WHERE active = 0
                         ) WHERE n > ?2",
                    )
                    .map_err(sql_error)?;
                statement
                    .query_map(rusqlite::params![old_runs, per_task], |row| row.get(0))
                    .map_err(sql_error)?
                    .collect::<rusqlite::Result<_>>()
                    .map_err(sql_error)?
            };
            for id in &doomed {
                let id = id.as_slice();
                purged.log_lines += tx
                    .execute("DELETE FROM logs WHERE run = ?1", [id])
                    .map_err(sql_error)?;
                tx.execute("DELETE FROM idempotency_keys WHERE run = ?1", [id])
                    .map_err(sql_error)?;
                purged.runs += tx
                    .execute("DELETE FROM runs WHERE id = ?1", [id])
                    .map_err(sql_error)?;
            }
            purged.log_lines += tx
                .execute(
                    "DELETE FROM logs WHERE time < ?1",
                    [cutoff(now, retention.log_age)],
                )
                .map_err(sql_error)?;
            purged.keys += tx
                .execute(
                    "DELETE FROM idempotency_keys WHERE time < ?1",
                    [cutoff(now, retention.key_window)],
                )
                .map_err(sql_error)?;
            let max_keys = i64::try_from(retention.max_keys).unwrap_or(i64::MAX);
            purged.keys += tx
                .execute(
                    "DELETE FROM idempotency_keys WHERE (actor, key) IN (
                         SELECT actor, key FROM idempotency_keys ORDER BY time
                         LIMIT max(0, (SELECT count(*) FROM idempotency_keys) - ?1)
                     )",
                    [max_keys],
                )
                .map_err(sql_error)?;
            tx.commit().map_err(sql_error)?;
            Ok(purged)
        })
        .await
    }

    async fn flush(&self) -> Result<(), StoreError> {
        // Every write before it is committed once the writer reaches it.
        self.write(|_| Ok(())).await
    }

    async fn probe(&self) -> Result<(), StoreError> {
        self.faults.check()?;
        self.write(|conn| immediate(conn)?.commit().map_err(sql_error))
            .await
    }

    fn is_persistent(&self) -> bool {
        true
    }
}
