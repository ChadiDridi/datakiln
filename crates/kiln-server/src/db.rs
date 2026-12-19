//! Metadata store: SQLite in the server's data directory.
//!
//! Calls are short and synchronous; the connection sits behind a mutex and no lock is held
//! across an `.await`. Several processes on one host may open the same file (WAL mode, busy
//! timeout); the run queue coordinates them with leases (see `runner`). Do not put the file
//! on a network filesystem: SQLite's locking is not reliable there.

use crate::error::ApiError;
use rusqlite::Connection;
use std::path::Path;
use std::sync::Mutex;

pub struct Db(Mutex<Connection>);

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS users (
    id            INTEGER PRIMARY KEY,
    name          TEXT NOT NULL UNIQUE,
    password_hash TEXT NOT NULL,
    role          TEXT NOT NULL CHECK (role IN ('admin', 'editor', 'viewer')),
    created_at    TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS tokens (
    id           INTEGER PRIMARY KEY,
    user_id      INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    name         TEXT NOT NULL,
    hash         TEXT NOT NULL UNIQUE,
    created_at   TEXT NOT NULL,
    last_used_at TEXT,
    expires_at   TEXT
);
CREATE TABLE IF NOT EXISTS pipelines (
    name       TEXT PRIMARY KEY,
    version    INTEGER NOT NULL,
    spec       TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    updated_by TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS pipeline_versions (
    name       TEXT NOT NULL,
    version    INTEGER NOT NULL,
    spec       TEXT NOT NULL,
    created_at TEXT NOT NULL,
    created_by TEXT NOT NULL,
    PRIMARY KEY (name, version)
);
CREATE TABLE IF NOT EXISTS connections (
    name       TEXT PRIMARY KEY,
    kind       TEXT NOT NULL,
    url        TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    updated_by TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS secrets (
    name       TEXT PRIMARY KEY,
    nonce      BLOB NOT NULL,
    ciphertext BLOB NOT NULL,
    updated_at TEXT NOT NULL,
    updated_by TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS runs (
    id          INTEGER PRIMARY KEY,
    pipeline    TEXT NOT NULL,
    version     INTEGER NOT NULL,
    status      TEXT NOT NULL CHECK (status IN ('queued', 'running', 'succeeded', 'failed', 'cancelled')),
    trigger     TEXT NOT NULL,
    params      TEXT NOT NULL,
    created_at  TEXT NOT NULL,
    created_by  TEXT NOT NULL,
    started_at  TEXT,
    finished_at TEXT,
    rows        INTEGER,
    error       TEXT,
    report      TEXT,
    claimed_by  TEXT,
    lease_until TEXT,
    cancel_requested INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS runs_status ON runs (status, id);
CREATE INDEX IF NOT EXISTS runs_pipeline ON runs (pipeline, id);
CREATE TABLE IF NOT EXISTS run_logs (
    id      INTEGER PRIMARY KEY,
    run_id  INTEGER NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    ts      TEXT NOT NULL,
    level   TEXT NOT NULL,
    message TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS run_logs_run ON run_logs (run_id, id);
CREATE TABLE IF NOT EXISTS schedules (
    id          INTEGER PRIMARY KEY,
    pipeline    TEXT NOT NULL,
    cron        TEXT NOT NULL,
    params      TEXT NOT NULL,
    enabled     INTEGER NOT NULL,
    next_at     TEXT NOT NULL,
    last_run_id INTEGER,
    created_at  TEXT NOT NULL,
    created_by  TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS lineage (
    run_id     INTEGER NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    pipeline   TEXT NOT NULL,
    direction  TEXT NOT NULL CHECK (direction IN ('in', 'out')),
    step       TEXT NOT NULL,
    dataset    TEXT NOT NULL,
    kind       TEXT NOT NULL,
    connection TEXT,
    name       TEXT NOT NULL,
    rows       INTEGER
);
CREATE INDEX IF NOT EXISTS lineage_dataset ON lineage (dataset);
CREATE INDEX IF NOT EXISTS lineage_pipeline ON lineage (pipeline, run_id);
CREATE TABLE IF NOT EXISTS audit (
    id     INTEGER PRIMARY KEY,
    ts     TEXT NOT NULL,
    actor  TEXT NOT NULL,
    action TEXT NOT NULL,
    target TEXT NOT NULL,
    detail TEXT NOT NULL
);
"#;

/// Timestamps are stored as fixed-width UTC text, so they sort and compare as strings.
pub fn now() -> String {
    ts(chrono::Utc::now())
}

pub fn ts(t: chrono::DateTime<chrono::Utc>) -> String {
    t.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()
}

fn init(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA foreign_keys = ON;")?;
    conn.execute_batch(SCHEMA)?;
    // Columns added after the first release.
    let has_cancel: bool =
        conn.query_row("SELECT count(*) FROM pragma_table_info('runs') WHERE name = 'cancel_requested'", [], |r| {
            r.get::<_, i64>(0)
        })? > 0;
    if !has_cancel
        && let Err(e) = conn.execute_batch("ALTER TABLE runs ADD COLUMN cancel_requested INTEGER NOT NULL DEFAULT 0")
        // Another process starting at the same time may have added it.
        && !e.to_string().contains("duplicate column")
    {
        return Err(e);
    }
    Ok(())
}

impl Db {
    pub fn open(path: &Path) -> Result<Self, ApiError> {
        let conn = Connection::open(path).map_err(ApiError::db)?;
        conn.busy_timeout(std::time::Duration::from_secs(5)).map_err(ApiError::db)?;
        // Processes starting together on a new file contend for the locks that switching to
        // WAL and creating the schema take; SQLite reports some of these at once instead of
        // waiting, so retry for a while.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            match init(&conn) {
                Err(rusqlite::Error::SqliteFailure(f, _))
                    if f.code == rusqlite::ErrorCode::DatabaseBusy && std::time::Instant::now() < deadline =>
                {
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
                other => break other.map_err(ApiError::db)?,
            }
        }
        Ok(Self(Mutex::new(conn)))
    }

    /// Runs `f` with the connection. Keep it short: other requests wait meanwhile.
    pub fn with<T>(&self, f: impl FnOnce(&mut Connection) -> rusqlite::Result<T>) -> Result<T, ApiError> {
        let mut conn = self.0.lock().unwrap_or_else(|p| p.into_inner());
        f(&mut conn).map_err(ApiError::db)
    }

    pub fn audit(&self, actor: &str, action: &str, target: &str, detail: &str) -> Result<(), ApiError> {
        self.with(|c| {
            c.execute(
                "INSERT INTO audit (ts, actor, action, target, detail) VALUES (?1, ?2, ?3, ?4, ?5)",
                (now(), actor, action, target, detail),
            )
        })
        .map(|_| ())
    }

    pub fn log(&self, run_id: i64, level: &str, message: &str) {
        let _ = self.with(|c| {
            c.execute(
                "INSERT INTO run_logs (run_id, ts, level, message) VALUES (?1, ?2, ?3, ?4)",
                (run_id, now(), level, message),
            )
        });
    }
}
