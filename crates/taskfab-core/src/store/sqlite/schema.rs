//! The schema of `SqliteStore` and its migrations, versioned with `PRAGMA user_version`.
//!
//! Migrations only go forward: each one takes the database from version `n` to `n + 1` in
//! one transaction, at open. A database written by a newer version is refused
//! (`OpenError::SchemaTooNew`), never changed.

use rusqlite::Connection;

/// The schema version this code writes.
pub(super) const VERSION: u32 = 1;

/// The migrations, in order: `MIGRATIONS[n]` takes a database from version `n` to `n + 1`.
const MIGRATIONS: [&str; VERSION as usize] = [
    // 1: runs, their idempotency keys, schedules and logs.
    "
    CREATE TABLE runs (
        id BLOB PRIMARY KEY NOT NULL,   -- 16 bytes, UUIDv7: creation order
        short INTEGER NOT NULL,         -- the last 8 hexadecimal digits of the id
        task TEXT NOT NULL,
        state TEXT NOT NULL,
        active INTEGER NOT NULL,        -- 1 while Queued, Running or Retrying
        origin BLOB,                    -- the schedule id; NULL for a request
        created INTEGER NOT NULL,       -- microseconds
        finished INTEGER,               -- microseconds, for a finished run
        head TEXT NOT NULL,             -- what a summary needs
        detail TEXT NOT NULL            -- parameters, attempt records, output data
    ) WITHOUT ROWID;
    CREATE INDEX runs_short ON runs (short);
    CREATE INDEX runs_active ON runs (id) WHERE active = 1;
    CREATE INDEX runs_finished ON runs (finished) WHERE active = 0;
    CREATE INDEX runs_task ON runs (task, id) WHERE active = 0;

    CREATE TABLE idempotency_keys (
        actor TEXT NOT NULL,
        key TEXT NOT NULL,
        hash INTEGER NOT NULL,
        run BLOB NOT NULL,
        time INTEGER NOT NULL,          -- microseconds
        PRIMARY KEY (actor, key)
    ) WITHOUT ROWID;
    CREATE INDEX idempotency_keys_run ON idempotency_keys (run);
    CREATE INDEX idempotency_keys_time ON idempotency_keys (time);

    CREATE TABLE schedules (
        id BLOB PRIMARY KEY NOT NULL,
        body TEXT NOT NULL
    ) WITHOUT ROWID;

    CREATE TABLE logs (
        run BLOB NOT NULL,
        attempt INTEGER NOT NULL,
        line INTEGER NOT NULL,
        time INTEGER NOT NULL,          -- microseconds
        body TEXT NOT NULL,
        PRIMARY KEY (run, attempt, line)
    ) WITHOUT ROWID;
    CREATE INDEX logs_time ON logs (time);
    ",
];

/// Why the schema could not be brought up to date.
#[derive(Debug)]
pub(super) enum SchemaError {
    TooNew { found: u32 },
    Sqlite(rusqlite::Error),
}

impl From<rusqlite::Error> for SchemaError {
    fn from(e: rusqlite::Error) -> Self {
        Self::Sqlite(e)
    }
}

/// Applies the migrations the database lacks.
pub(super) fn migrate(conn: &mut Connection) -> Result<(), SchemaError> {
    let found: u32 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if found > VERSION {
        return Err(SchemaError::TooNew { found });
    }
    for (to, sql) in (1..=VERSION)
        .zip(MIGRATIONS)
        .skip_while(|(to, _)| *to <= found)
    {
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        tx.execute_batch(sql)?;
        tx.pragma_update(None, "user_version", to)?;
        tx.commit()?;
    }
    Ok(())
}
