use crate::domain::geo::{GeoInfo, GEO_CACHE_TTL_SECS};
use crate::domain::models::ComputeTask;
use rusqlite::{params, Connection, OptionalExtension};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone)]
pub struct PendingResult {
    pub id: i64,
    pub orchestrator_pubkey: String,
    pub sub_task_id: String,
    pub wire_body: Vec<u8>,
    pub attempts: u32,
}

/// A pending result without its body: what the retry loop lists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingResultKey {
    pub id: i64,
    pub orchestrator_pubkey: String,
    pub sub_task_id: String,
}

/// A pending PCS job without its proof: what the retry loop decides on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingPcsMeta {
    pub id: i64,
    pub orchestrator_pubkey: String,
    pub sub_task_id: String,
    pub requested: bool,
    pub attempts: u32,
    pub created_at: i64,
}

/// A v2 leaf this node delivered, kept until its task's on-chain settlement is checked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettleWatch {
    pub parent_task_id: String,
    pub sub_task_id: String,
    pub node_id: String,
    pub sv_digest: [u64; 4],
    pub created_at: i64,
}

pub struct Storage {
    conn: Arc<Mutex<Connection>>,
    /// Rows in `pending_results`, kept here so the bid and metrics paths read
    /// it without the connection lock.
    pending_results: Arc<AtomicUsize>,
}

impl Storage {
    pub fn new(url: &str) -> anyhow::Result<Self> {
        let path = url.strip_prefix("sqlite:").unwrap_or(url);
        let conn = Connection::open(path)?;
        release_pages_incrementally(&conn);

        conn.execute(
            "CREATE TABLE IF NOT EXISTS tasks (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                orchestrator_pubkey TEXT NOT NULL,
                task_id TEXT NOT NULL,
                payload TEXT NOT NULL,
                status TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                UNIQUE(orchestrator_pubkey, task_id)
            )",
            [],
        )?;

        conn.execute(
            "CREATE TABLE IF NOT EXISTS pending_results (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                orchestrator_pubkey TEXT NOT NULL,
                sub_task_id TEXT NOT NULL,
                wire_body BLOB NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                created_at INTEGER NOT NULL,
                UNIQUE(orchestrator_pubkey, sub_task_id)
            )",
            [],
        )?;

        conn.execute(
            "CREATE TABLE IF NOT EXISTS pending_pcs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                orchestrator_pubkey TEXT NOT NULL,
                sub_task_id TEXT NOT NULL,
                job_json BLOB NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                created_at INTEGER NOT NULL,
                requested INTEGER NOT NULL DEFAULT 0,
                UNIQUE(orchestrator_pubkey, sub_task_id)
            )",
            [],
        )?;
        add_pending_pcs_requested(&conn)?;

        conn.execute(
            "CREATE TABLE IF NOT EXISTS geo_cache (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                latitude REAL NOT NULL,
                longitude REAL NOT NULL,
                country TEXT NOT NULL,
                city TEXT NOT NULL,
                updated_at INTEGER NOT NULL
            )",
            [],
        )?;

        conn.execute(
            "CREATE TABLE IF NOT EXISTS settle_watch (
                parent_task_id TEXT NOT NULL,
                sub_task_id TEXT NOT NULL,
                node_id TEXT NOT NULL,
                sv_digest TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                PRIMARY KEY(parent_task_id, sub_task_id)
            )",
            [],
        )?;

        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_tasks_status_created
             ON tasks(status, created_at)",
            [],
        )?;

        let pending_results = count_pending_results(&conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            pending_results: Arc::new(AtomicUsize::new(pending_results)),
        })
    }

    /// Runs `f` on the connection. On a multi-thread runtime the wait for the
    /// lock and the query run in `block_in_place`, so a large blob write does
    /// not hold an async worker (and the p2p swarm it may be polling) still.
    /// Each caller frees only its own worker: if every worker waits on the
    /// database at once, nothing polls the swarm until one returns.
    ///
    /// Do not call it inside `Handle::block_on` on a multi-thread runtime:
    /// `block_in_place` panics there. Use `spawn_blocking` instead.
    fn with_conn<T>(&self, f: impl FnOnce(&Connection) -> T) -> T {
        let run = || f(&self.conn.lock().unwrap());
        match tokio::runtime::Handle::try_current() {
            Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
                tokio::task::block_in_place(run)
            }
            _ => run(),
        }
    }

    pub fn save_task(&self, task: &ComputeTask) -> anyhow::Result<()> {
        self.with_conn(|conn| {
            let payload = serde_json::to_string(task)?;
            let now = unix_now();

            conn.execute(
                "INSERT INTO tasks (orchestrator_pubkey, task_id, payload, status, created_at) VALUES (?1, ?2, ?3, 'pending', ?4)",
                params![task.orchestrator_pubkey, task.request.task_id, payload, now],
            )?;
            Ok(())
        })
    }

    pub fn load_task(
        &self,
        orchestrator_pubkey: &str,
        task_id: &str,
    ) -> anyhow::Result<Option<ComputeTask>> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare(
                "SELECT payload FROM tasks WHERE orchestrator_pubkey = ?1 AND task_id = ?2",
            )?;

            let mut rows = stmt.query(params![orchestrator_pubkey, task_id])?;
            if let Some(row) = rows.next()? {
                let payload: String = row.get(0)?;
                return Ok(Some(serde_json::from_str(&payload)?));
            }
            Ok(None)
        })
    }

    pub fn update_status(
        &self,
        orchestrator_pubkey: &str,
        task_id: &str,
        status: &str,
    ) -> anyhow::Result<()> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE tasks SET status = ?1 WHERE orchestrator_pubkey = ?2 AND task_id = ?3",
                params![status, orchestrator_pubkey, task_id],
            )?;
            Ok(())
        })
    }

    pub fn get_pending_tasks(&self) -> anyhow::Result<Vec<ComputeTask>> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare(
                "SELECT payload FROM tasks WHERE status = 'pending' ORDER BY created_at ASC",
            )?;

            let tasks = stmt
                .query_map([], |row| {
                    let payload: String = row.get(0)?;
                    Ok(payload)
                })?
                .collect::<Result<Vec<_>, _>>()?;

            let mut out = Vec::with_capacity(tasks.len());
            for p in tasks {
                out.push(serde_json::from_str(&p)?);
            }
            Ok(out)
        })
    }

    /// Deletes terminal (`completed` / `failed`) tasks older than `older_than_unix`.
    /// Skips rows that still have a matching `pending_results` outbox entry.
    /// Returns the number of deleted rows.
    pub fn prune_terminal_tasks(&self, older_than_unix: i64) -> anyhow::Result<u64> {
        self.with_conn(|conn| {
            let deleted = conn.execute(
                "DELETE FROM tasks
                 WHERE status IN ('completed', 'failed')
                   AND created_at < ?1
                   AND NOT EXISTS (
                     SELECT 1 FROM pending_results pr
                     WHERE pr.orchestrator_pubkey = tasks.orchestrator_pubkey
                       AND pr.sub_task_id = tasks.task_id
                   )",
                params![older_than_unix],
            )?;
            release_free_pages(conn);
            Ok(deleted as u64)
        })
    }

    /// Counts rows in `tasks` by status bucket: (pending, completed, failed).
    pub fn count_tasks_by_status(&self) -> anyhow::Result<(u64, u64, u64)> {
        self.with_conn(|conn| {
            let mut pending = 0u64;
            let mut completed = 0u64;
            let mut failed = 0u64;
            let mut stmt = conn.prepare("SELECT status, COUNT(*) FROM tasks GROUP BY status")?;
            let rows = stmt.query_map([], |row| {
                let status: String = row.get(0)?;
                let count: i64 = row.get(1)?;
                Ok((status, count as u64))
            })?;
            for row in rows {
                let (status, count) = row?;
                match status.as_str() {
                    "pending" => pending = count,
                    "completed" => completed = count,
                    "failed" => failed = count,
                    _ => {}
                }
            }
            Ok((pending, completed, failed))
        })
    }

    pub fn add_settle_watch(&self, w: &SettleWatch) -> anyhow::Result<()> {
        self.with_conn(|conn| {
            conn.execute(
                "INSERT OR IGNORE INTO settle_watch (parent_task_id, sub_task_id, node_id, sv_digest, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    w.parent_task_id,
                    w.sub_task_id,
                    w.node_id,
                    serde_json::to_string(&w.sv_digest)?,
                    w.created_at
                ],
            )?;
            Ok(())
        })
    }

    pub fn list_settle_watch(&self) -> anyhow::Result<Vec<SettleWatch>> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare(
                "SELECT parent_task_id, sub_task_id, node_id, sv_digest, created_at
                 FROM settle_watch ORDER BY created_at ASC",
            )?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, i64>(4)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            rows.into_iter()
                .map(
                    |(parent_task_id, sub_task_id, node_id, digest, created_at)| {
                        Ok(SettleWatch {
                            parent_task_id,
                            sub_task_id,
                            node_id,
                            sv_digest: serde_json::from_str(&digest)?,
                            created_at,
                        })
                    },
                )
                .collect()
        })
    }

    /// Stops watching a task (checked, challenged, or past its window).
    pub fn drop_settle_watch(&self, parent_task_id: &str) -> anyhow::Result<()> {
        self.with_conn(|conn| {
            conn.execute(
                "DELETE FROM settle_watch WHERE parent_task_id = ?1",
                params![parent_task_id],
            )?;
            Ok(())
        })
    }

    /// Recounts the outbox after a write. The write is already committed, so
    /// a failed count is logged rather than returned: the caller would take
    /// an error for a write that went through.
    fn refresh_pending_results(&self, conn: &Connection) {
        match count_pending_results(conn) {
            Ok(n) => self.pending_results.store(n, Ordering::Relaxed),
            Err(e) => tracing::warn!(error = %e, "[Storage] Could not count pending results"),
        }
    }

    /// Queues a result body, replacing any queued for the same sub_task, and
    /// returns the row id. Each call gets a new id, so a sender that deletes
    /// by the id it sent never removes a body queued after it.
    pub fn upsert_pending_result(
        &self,
        orchestrator_pubkey: &str,
        sub_task_id: &str,
        wire_body: &[u8],
    ) -> anyhow::Result<i64> {
        self.with_conn(|conn| {
            let now = unix_now();
            conn.execute(
                "INSERT OR REPLACE INTO pending_results
                   (orchestrator_pubkey, sub_task_id, wire_body, attempts, created_at)
                 VALUES (?1, ?2, ?3, 0, ?4)",
                params![orchestrator_pubkey, sub_task_id, wire_body, now],
            )?;
            let id = conn.last_insert_rowid();
            // A failed result replaces an oversize body with a short one.
            release_free_pages(conn);
            self.refresh_pending_results(conn);
            Ok(id)
        })
    }

    /// Deletes the queued row `id`: the one a sender delivered.
    pub fn delete_pending_result(&self, id: i64) -> anyhow::Result<()> {
        self.with_conn(|conn| {
            conn.execute("DELETE FROM pending_results WHERE id = ?1", params![id])?;
            self.refresh_pending_results(conn);
            release_free_pages(conn);
            Ok(())
        })
    }

    /// Every pending result with its body. Tests only: the retry loop reads
    /// bodies one at a time.
    #[cfg(test)]
    pub fn list_pending_results(&self) -> anyhow::Result<Vec<PendingResult>> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare(
                "SELECT id, orchestrator_pubkey, sub_task_id, wire_body, attempts
                 FROM pending_results
                 ORDER BY created_at ASC",
            )?;

            let rows = stmt
                .query_map([], |row| {
                    Ok(PendingResult {
                        id: row.get(0)?,
                        orchestrator_pubkey: row.get(1)?,
                        sub_task_id: row.get(2)?,
                        wire_body: row.get(3)?,
                        attempts: row.get::<_, i64>(4)? as u32,
                    })
                })?
                .collect::<Result<Vec<_>, _>>()?;

            Ok(rows)
        })
    }

    /// Every pending result, oldest first, without its body. A body can be
    /// tens of MB; the retry loop reads one at a time (`get_pending_result`).
    pub fn list_pending_result_keys(&self) -> anyhow::Result<Vec<PendingResultKey>> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare(
                "SELECT id, orchestrator_pubkey, sub_task_id
                 FROM pending_results ORDER BY created_at ASC",
            )?;
            let keys = stmt
                .query_map([], |row| {
                    Ok(PendingResultKey {
                        id: row.get(0)?,
                        orchestrator_pubkey: row.get(1)?,
                        sub_task_id: row.get(2)?,
                    })
                })?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(keys)
        })
    }

    /// The pending result `id` with its body, if it is still queued.
    pub fn get_pending_result(&self, id: i64) -> anyhow::Result<Option<PendingResult>> {
        self.with_conn(|conn| {
            let entry = conn
                .query_row(
                    "SELECT id, orchestrator_pubkey, sub_task_id, wire_body, attempts
                     FROM pending_results WHERE id = ?1",
                    params![id],
                    |row| {
                        Ok(PendingResult {
                            id: row.get(0)?,
                            orchestrator_pubkey: row.get(1)?,
                            sub_task_id: row.get(2)?,
                            wire_body: row.get(3)?,
                            attempts: row.get::<_, i64>(4)? as u32,
                        })
                    },
                )
                .optional()?;
            Ok(entry)
        })
    }

    /// Rows in `pending_results`, without taking the connection lock.
    pub fn count_pending_results(&self) -> anyhow::Result<usize> {
        Ok(self.pending_results.load(Ordering::Relaxed))
    }

    pub fn increment_pending_result_attempts(&self, id: i64) -> anyhow::Result<()> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE pending_results SET attempts = attempts + 1 WHERE id = ?1",
                params![id],
            )?;
            Ok(())
        })
    }

    pub fn upsert_pending_pcs(
        &self,
        orchestrator_pubkey: &str,
        sub_task_id: &str,
        job: &crate::domain::pcs::PendingPcsJob,
    ) -> anyhow::Result<()> {
        self.with_conn(|conn| {
            let now = unix_now();
            let job_json = serde_json::to_vec(job)?;
            conn.execute(
                // created_at is kept on conflict so the unrequested-job TTL measures
                // how long the winner signal has actually been outstanding.
                "INSERT INTO pending_pcs (orchestrator_pubkey, sub_task_id, job_json, attempts, created_at, requested)
                 VALUES (?1, ?2, ?3, 0, ?4, ?5)
                 ON CONFLICT(orchestrator_pubkey, sub_task_id) DO UPDATE SET
                   job_json = excluded.job_json,
                   attempts = 0,
                   requested = excluded.requested",
                params![orchestrator_pubkey, sub_task_id, job_json, now, job.requested],
            )?;
            Ok(())
        })
    }

    pub fn delete_pending_pcs(
        &self,
        orchestrator_pubkey: &str,
        sub_task_id: &str,
    ) -> anyhow::Result<()> {
        self.with_conn(|conn| {
            conn.execute(
                "DELETE FROM pending_pcs WHERE orchestrator_pubkey = ?1 AND sub_task_id = ?2",
                params![orchestrator_pubkey, sub_task_id],
            )?;
            release_free_pages(conn);
            Ok(())
        })
    }

    /// The job JSON (with its proof) of one pending PCS job.
    pub fn get_pending_pcs(
        &self,
        orchestrator_pubkey: &str,
        sub_task_id: &str,
    ) -> anyhow::Result<Option<Vec<u8>>> {
        self.with_conn(|conn| {
            let job_json = conn
                .query_row(
                    "SELECT job_json FROM pending_pcs WHERE orchestrator_pubkey = ?1 AND sub_task_id = ?2",
                    params![orchestrator_pubkey, sub_task_id],
                    |row| row.get(0),
                )
                .optional()?;
            Ok(job_json)
        })
    }

    /// Every pending PCS job, oldest first, without the proofs. A proof can
    /// be tens of MB; the retry loop reads one only for a job it sends
    /// (`get_pending_pcs_by_id`).
    pub fn list_pending_pcs_meta(&self) -> anyhow::Result<Vec<PendingPcsMeta>> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare(
                "SELECT id, orchestrator_pubkey, sub_task_id, requested, attempts, created_at
                 FROM pending_pcs
                 ORDER BY created_at ASC",
            )?;

            let rows = stmt
                .query_map([], |row| {
                    Ok(PendingPcsMeta {
                        id: row.get(0)?,
                        orchestrator_pubkey: row.get(1)?,
                        sub_task_id: row.get(2)?,
                        requested: row.get(3)?,
                        attempts: row.get::<_, i64>(4)? as u32,
                        created_at: row.get(5)?,
                    })
                })?
                .collect::<Result<Vec<_>, _>>()?;

            Ok(rows)
        })
    }

    /// The job JSON (with its proof) of the pending PCS job `id`.
    pub fn get_pending_pcs_by_id(&self, id: i64) -> anyhow::Result<Option<Vec<u8>>> {
        self.with_conn(|conn| {
            let job_json = conn
                .query_row(
                    "SELECT job_json FROM pending_pcs WHERE id = ?1",
                    params![id],
                    |row| row.get(0),
                )
                .optional()?;
            Ok(job_json)
        })
    }

    pub fn delete_pending_pcs_by_id(&self, id: i64) -> anyhow::Result<()> {
        self.with_conn(|conn| {
            conn.execute("DELETE FROM pending_pcs WHERE id = ?1", params![id])?;
            release_free_pages(conn);
            Ok(())
        })
    }

    pub fn increment_pending_pcs_attempts(&self, id: i64) -> anyhow::Result<()> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE pending_pcs SET attempts = attempts + 1 WHERE id = ?1",
                params![id],
            )?;
            Ok(())
        })
    }

    /// Returns cached geo when `updated_at` is within the last 24 hours.
    pub fn get_cached_geo(&self) -> anyhow::Result<Option<GeoInfo>> {
        let now = unix_now();
        self.with_conn(|conn| {
            let mut stmt = conn.prepare(
                "SELECT latitude, longitude, country, city FROM geo_cache
                 WHERE id = 1 AND (?1 - updated_at) < ?2",
            )?;
            let mut rows = stmt.query(params![now, GEO_CACHE_TTL_SECS])?;
            if let Some(row) = rows.next()? {
                return Ok(Some(GeoInfo {
                    latitude: row.get(0)?,
                    longitude: row.get(1)?,
                    country: row.get(2)?,
                    city: row.get(3)?,
                }));
            }
            Ok(None)
        })
    }

    pub fn save_geo_cache(&self, geo: &GeoInfo) -> anyhow::Result<()> {
        let now = unix_now();
        self.with_conn(|conn| {
            conn.execute(
                "INSERT INTO geo_cache (id, latitude, longitude, country, city, updated_at)
                 VALUES (1, ?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(id) DO UPDATE SET
                   latitude = excluded.latitude,
                   longitude = excluded.longitude,
                   country = excluded.country,
                   city = excluded.city,
                   updated_at = excluded.updated_at",
                params![geo.latitude, geo.longitude, geo.country, geo.city, now],
            )?;
            Ok(())
        })
    }

    #[cfg(test)]
    fn set_task_created_at(
        &self,
        orchestrator_pubkey: &str,
        task_id: &str,
        created_at: i64,
    ) -> anyhow::Result<()> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE tasks SET created_at = ?1 WHERE orchestrator_pubkey = ?2 AND task_id = ?3",
                params![created_at, orchestrator_pubkey, task_id],
            )?;
            Ok(())
        })
    }
}

/// Adds `pending_pcs.requested` to a database made before it, filled from
/// each job's JSON. The JSON holds the proof, so the flag is found by a byte
/// search, not by parsing it: serde writes `"requested":true` with no space,
/// and no other key of a job is named so.
fn add_pending_pcs_requested(conn: &Connection) -> anyhow::Result<()> {
    let has_column = conn
        .prepare("SELECT 1 FROM pragma_table_info('pending_pcs') WHERE name = 'requested'")?
        .exists([])?;
    if has_column {
        return Ok(());
    }
    conn.execute(
        "ALTER TABLE pending_pcs ADD COLUMN requested INTEGER NOT NULL DEFAULT 0",
        [],
    )?;
    conn.execute(
        "UPDATE pending_pcs SET requested = 1
         WHERE instr(job_json, CAST('\"requested\":true' AS BLOB)) > 0",
        [],
    )?;
    Ok(())
}

/// Puts the file in `auto_vacuum = INCREMENTAL`, rebuilding it once if it was
/// made without. Results and proofs of tens of MB come and go, and without it
/// the file keeps their pages: a testnet node's file reached 306 MB with
/// 267 MB free, and its page cache counted against the container's memory.
///
/// The rebuild needs free disk space about the size of the live data. If it
/// fails, the node starts anyway with the file as it was: it keeps growing,
/// but the node still works.
fn release_pages_incrementally(conn: &Connection) {
    if let Err(e) = rebuild_for_incremental_vacuum(conn) {
        tracing::warn!(error = %e, "[Storage] Could not rebuild the database; freed pages stay in the file");
    }
}

fn rebuild_for_incremental_vacuum(conn: &Connection) -> anyhow::Result<()> {
    const INCREMENTAL: i64 = 2;
    let mode: i64 = conn.query_row("PRAGMA auto_vacuum", [], |row| row.get(0))?;
    if mode == INCREMENTAL {
        return Ok(());
    }
    let bytes = |conn: &Connection| -> anyhow::Result<i64> {
        let pages: i64 = conn.query_row("PRAGMA page_count", [], |row| row.get(0))?;
        let size: i64 = conn.query_row("PRAGMA page_size", [], |row| row.get(0))?;
        Ok(pages * size)
    };
    let before = bytes(conn)?;
    let started = std::time::Instant::now();
    conn.execute_batch("PRAGMA auto_vacuum = INCREMENTAL; VACUUM;")?;
    tracing::info!(
        before,
        after = bytes(conn)?,
        elapsed_ms = started.elapsed().as_millis() as u64,
        "[Storage] Rebuilt the database to release freed pages"
    );
    Ok(())
}

/// Returns the free pages to the file system. Called after deleting or
/// shrinking rows that may hold large blobs. Best effort: the rows are already
/// gone, so a failure here is logged, not returned. An error would make the
/// caller skip what follows a successful delete (for a result: the challenge
/// watch and keeping its PCS proof), and nothing would redo it.
fn release_free_pages(conn: &Connection) {
    if let Err(e) = step_incremental_vacuum(conn) {
        tracing::warn!(error = %e, "[Storage] incremental_vacuum failed");
    }
}

fn step_incremental_vacuum(conn: &Connection) -> anyhow::Result<()> {
    // Each step of the pragma releases one page, so step it to the end.
    let mut stmt = conn.prepare_cached("PRAGMA incremental_vacuum")?;
    let mut rows = stmt.query([])?;
    while rows.next()?.is_some() {}
    Ok(())
}

fn count_pending_results(conn: &Connection) -> anyhow::Result<usize> {
    let count: i64 =
        conn.query_row("SELECT COUNT(*) FROM pending_results", [], |row| row.get(0))?;
    Ok(count as usize)
}

fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::models::{ComputeRequest, ComputeTask};

    fn sample_task(task_id: &str) -> ComputeTask {
        ComputeTask {
            request: ComputeRequest {
                task_id: task_id.to_string(),
                parent_task_id: Some("parent-1".to_string()),
                circuit_id: "circuit-1".to_string(),
                node_id: None,
                qubit_count: 2,
                original_qubit_count: 3,
                slice_id: "0".to_string(),
                slice_assignments: vec![],
                circuit: vec![],
                required_votes: Some(2),
                mps_max_bond_dim: None,
                mps_site_order: None,
                mps_time_split: None,
                contraction_tree: None,
                output_mode: String::new(),
                classical_bit_count: None,
                shots: None,
                sample_seed: None,
                observables: vec![],
                noise_model: None,
                security_level: String::new(),
                sv_leaf_rows: None,
                sv_segment: None,
                cproof: None,
            },
            orchestrator_pubkey: "orch-pubkey".to_string(),
            budget: None,
            accepted_at_ms: 0,
            dispatch_deadline_secs: None,
        }
    }

    #[test]
    fn geo_cache_round_trip_within_ttl() {
        use crate::domain::geo::GeoInfo;

        let storage = Storage::new(":memory:").unwrap();
        let geo = GeoInfo {
            latitude: 35.6762,
            longitude: 139.6503,
            country: "Japan".into(),
            city: "Tokyo".into(),
        };
        storage.save_geo_cache(&geo).unwrap();
        let loaded = storage.get_cached_geo().unwrap().expect("cached geo");
        assert_eq!(loaded, geo);
    }

    #[test]
    fn load_task_returns_none_for_missing_row() {
        let storage = Storage::new(":memory:").unwrap();
        assert!(storage
            .load_task("orch-pubkey", "missing")
            .unwrap()
            .is_none());
    }

    #[test]
    fn load_task_round_trip() {
        let storage = Storage::new(":memory:").unwrap();
        let task = sample_task("sub-1");
        storage.save_task(&task).unwrap();

        let loaded = storage
            .load_task("orch-pubkey", "sub-1")
            .unwrap()
            .expect("task row");
        assert_eq!(loaded.request.task_id, "sub-1");
    }

    #[test]
    fn pending_result_outbox_round_trip() {
        let storage = Storage::new(":memory:").unwrap();
        let body = br#"{"sub_task_id":"sub-1"}"#.to_vec();

        let id = storage
            .upsert_pending_result("orch-pubkey", "sub-1", &body)
            .unwrap();
        assert_eq!(storage.count_pending_results().unwrap(), 1);

        let pending = storage.list_pending_results().unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].sub_task_id, "sub-1");
        assert_eq!(pending[0].wire_body, body);

        storage.delete_pending_result(id).unwrap();
        assert_eq!(storage.count_pending_results().unwrap(), 0);
    }

    // A replaced body gets a new id, so deleting the one that was sent
    // keeps the newer body.
    #[test]
    fn upsert_pending_result_replaces_wire_body() {
        let storage = Storage::new(":memory:").unwrap();
        let v1 = storage
            .upsert_pending_result("orch-pubkey", "sub-1", b"v1")
            .unwrap();
        let v2 = storage
            .upsert_pending_result("orch-pubkey", "sub-1", b"v2")
            .unwrap();
        assert_ne!(v1, v2);

        let pending = storage.list_pending_results().unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].wire_body, b"v2");
        assert_eq!(pending[0].attempts, 0);

        storage.delete_pending_result(v1).unwrap();
        assert_eq!(storage.list_pending_results().unwrap()[0].wire_body, b"v2");
        storage.delete_pending_result(v2).unwrap();
        assert_eq!(storage.count_pending_results().unwrap(), 0);
    }

    #[test]
    fn task_status_update_does_not_touch_outbox() {
        let storage = Storage::new(":memory:").unwrap();
        let task = sample_task("sub-1");
        storage.save_task(&task).unwrap();
        storage
            .upsert_pending_result("orch-pubkey", "sub-1", b"body")
            .unwrap();

        storage
            .update_status("orch-pubkey", "sub-1", "completed")
            .unwrap();

        assert_eq!(storage.count_pending_results().unwrap(), 1);
        let pending_tasks = storage.get_pending_tasks().unwrap();
        assert!(pending_tasks.is_empty());
    }

    #[test]
    fn prune_terminal_tasks_deletes_old_completed_keeps_pending() {
        let storage = Storage::new(":memory:").unwrap();
        let done = sample_task("done-1");
        let pending = sample_task("pending-1");
        storage.save_task(&done).unwrap();
        storage.save_task(&pending).unwrap();
        storage
            .update_status("orch-pubkey", "done-1", "completed")
            .unwrap();
        storage
            .set_task_created_at("orch-pubkey", "done-1", 1_000)
            .unwrap();
        storage
            .set_task_created_at("orch-pubkey", "pending-1", 1_000)
            .unwrap();

        let deleted = storage.prune_terminal_tasks(2_000).unwrap();
        assert_eq!(deleted, 1);
        assert!(storage
            .load_task("orch-pubkey", "done-1")
            .unwrap()
            .is_none());
        assert!(storage
            .load_task("orch-pubkey", "pending-1")
            .unwrap()
            .is_some());
    }

    #[test]
    fn prune_terminal_tasks_skips_rows_with_outbox() {
        let storage = Storage::new(":memory:").unwrap();
        let task = sample_task("sub-1");
        storage.save_task(&task).unwrap();
        storage
            .update_status("orch-pubkey", "sub-1", "completed")
            .unwrap();
        storage
            .set_task_created_at("orch-pubkey", "sub-1", 1_000)
            .unwrap();
        storage
            .upsert_pending_result("orch-pubkey", "sub-1", b"body")
            .unwrap();

        let deleted = storage.prune_terminal_tasks(2_000).unwrap();
        assert_eq!(deleted, 0);
        assert!(storage.load_task("orch-pubkey", "sub-1").unwrap().is_some());
    }

    #[test]
    fn prune_terminal_tasks_keeps_recent_completed() {
        let storage = Storage::new(":memory:").unwrap();
        let task = sample_task("sub-1");
        storage.save_task(&task).unwrap();
        storage
            .update_status("orch-pubkey", "sub-1", "completed")
            .unwrap();
        storage
            .set_task_created_at("orch-pubkey", "sub-1", 5_000)
            .unwrap();

        let deleted = storage.prune_terminal_tasks(2_000).unwrap();
        assert_eq!(deleted, 0);
        assert!(storage.load_task("orch-pubkey", "sub-1").unwrap().is_some());
    }

    #[test]
    fn count_tasks_by_status_buckets() {
        let storage = Storage::new(":memory:").unwrap();
        storage.save_task(&sample_task("p1")).unwrap();
        storage.save_task(&sample_task("c1")).unwrap();
        storage.save_task(&sample_task("f1")).unwrap();
        storage
            .update_status("orch-pubkey", "c1", "completed")
            .unwrap();
        storage
            .update_status("orch-pubkey", "f1", "failed")
            .unwrap();

        assert_eq!(storage.count_tasks_by_status().unwrap(), (1, 1, 1));
    }

    #[test]
    fn settle_watch_round_trips_and_drops_by_task() {
        let storage = Storage::new(":memory:").unwrap();
        let w = SettleWatch {
            parent_task_id: "p1".into(),
            sub_task_id: "s1".into(),
            node_id: "n".into(),
            sv_digest: [1, 2, 3, u64::MAX],
            created_at: 5,
        };
        storage.add_settle_watch(&w).unwrap();
        storage.add_settle_watch(&w).unwrap();
        storage
            .add_settle_watch(&SettleWatch {
                parent_task_id: "p2".into(),
                ..w.clone()
            })
            .unwrap();
        assert_eq!(storage.list_settle_watch().unwrap().len(), 2);
        storage.drop_settle_watch("p1").unwrap();
        assert_eq!(
            storage.list_settle_watch().unwrap(),
            vec![SettleWatch {
                parent_task_id: "p2".into(),
                ..w
            }]
        );
    }

    fn pcs_job(
        sub_task_id: &str,
        requested: bool,
        proof_b64: &str,
    ) -> crate::domain::pcs::PendingPcsJob {
        serde_json::from_value(serde_json::json!({
            "sub_task_id": sub_task_id,
            "proof": {
                "public_inputs": {
                    "circuit_id": "c",
                    "sub_task_id": sub_task_id,
                    "node_id": "n",
                    "slice_id": "0",
                    "output_result_hash": "h"
                },
                "stark_proof_b64": proof_b64
            },
            "requested": requested
        }))
        .expect("job")
    }

    #[test]
    fn pending_pcs_meta_carries_the_flag_without_the_proof() {
        let storage = Storage::new(":memory:").unwrap();
        storage
            .upsert_pending_pcs("orch", "a", &pcs_job("a", false, "AAAA"))
            .unwrap();
        storage
            .upsert_pending_pcs("orch", "b", &pcs_job("b", false, "BBBB"))
            .unwrap();
        // The orchestrator asks b for its bundle.
        storage
            .upsert_pending_pcs("orch", "b", &pcs_job("b", true, "BBBB"))
            .unwrap();

        let meta = storage.list_pending_pcs_meta().unwrap();
        let flags: Vec<(&str, bool)> = meta
            .iter()
            .map(|m| (m.sub_task_id.as_str(), m.requested))
            .collect();
        assert_eq!(flags, vec![("a", false), ("b", true)]);

        let json = storage
            .get_pending_pcs_by_id(meta[1].id)
            .unwrap()
            .expect("b");
        let job: crate::domain::pcs::PendingPcsJob = serde_json::from_slice(&json).unwrap();
        assert_eq!(job.proof.stark_proof_b64, "BBBB");
        assert!(job.requested);
        assert!(storage
            .get_pending_pcs_by_id(meta[1].id + 100)
            .unwrap()
            .is_none());
        assert!(storage.get_pending_pcs("orch", "a").unwrap().is_some());
    }

    #[test]
    fn an_older_database_gets_the_requested_flag_from_its_jobs() {
        let path = std::env::temp_dir().join(format!(
            "wqc-node-pcs-migration-{}-{}.db",
            std::process::id(),
            unix_now()
        ));
        let _ = std::fs::remove_file(&path);
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute(
                "CREATE TABLE pending_pcs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    orchestrator_pubkey TEXT NOT NULL,
                    sub_task_id TEXT NOT NULL,
                    job_json BLOB NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    created_at INTEGER NOT NULL,
                    UNIQUE(orchestrator_pubkey, sub_task_id)
                )",
                [],
            )
            .unwrap();
            for (id, requested) in [("asked", true), ("waiting", false)] {
                let json = serde_json::to_vec(&pcs_job(id, requested, "QUJD")).unwrap();
                conn.execute(
                    "INSERT INTO pending_pcs (orchestrator_pubkey, sub_task_id, job_json, attempts, created_at)
                     VALUES ('orch', ?1, ?2, 0, 1)",
                    params![id, json],
                )
                .unwrap();
            }
        }

        let storage = Storage::new(path.to_str().unwrap()).unwrap();
        let flags: Vec<(String, bool)> = storage
            .list_pending_pcs_meta()
            .unwrap()
            .into_iter()
            .map(|m| (m.sub_task_id, m.requested))
            .collect();
        assert_eq!(
            flags,
            vec![("asked".to_string(), true), ("waiting".to_string(), false)]
        );
        drop(storage);
        // Opening it again does not add the column twice.
        Storage::new(path.to_str().unwrap()).unwrap();
        let _ = std::fs::remove_file(&path);
    }

    fn temp_db(name: &str) -> std::path::PathBuf {
        let path = std::env::temp_dir().join(format!(
            "wqc-node-{name}-{}-{}.db",
            std::process::id(),
            unix_now()
        ));
        let _ = std::fs::remove_file(&path);
        path
    }

    fn file_len(path: &std::path::Path) -> u64 {
        std::fs::metadata(path).unwrap().len()
    }

    // A file made without auto_vacuum keeps the pages of deleted blobs until
    // it is rebuilt; opening it rebuilds it once.
    #[test]
    fn an_older_database_is_rebuilt_to_release_its_free_pages() {
        let path = temp_db("vacuum-migration");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch("CREATE TABLE junk (b BLOB)").unwrap();
            conn.execute("INSERT INTO junk VALUES (?1)", params![vec![7u8; 4 << 20]])
                .unwrap();
            conn.execute_batch("DELETE FROM junk").unwrap();
        }
        assert!(file_len(&path) > 4 << 20);
        let storage = Storage::new(path.to_str().unwrap()).unwrap();
        assert!(file_len(&path) < 1 << 20, "{}", file_len(&path));
        let mode: i64 = storage
            .with_conn(|c| c.query_row("PRAGMA auto_vacuum", [], |r| r.get(0)))
            .unwrap();
        assert_eq!(mode, 2);
        drop(storage);
        let _ = std::fs::remove_file(&path);
    }

    // Delivering a large result gives its pages back, and the outbox count
    // follows without a query.
    #[test]
    fn deleting_a_large_row_shrinks_the_file() {
        let path = temp_db("vacuum-delete");
        let storage = Storage::new(path.to_str().unwrap()).unwrap();
        let id = storage
            .upsert_pending_result("orch", "s", &vec![7u8; 4 << 20])
            .unwrap();
        assert_eq!(storage.count_pending_results().unwrap(), 1);
        assert!(file_len(&path) > 4 << 20);
        storage.delete_pending_result(id).unwrap();
        assert_eq!(storage.count_pending_results().unwrap(), 0);
        assert!(file_len(&path) < 1 << 20, "{}", file_len(&path));

        let job = pcs_job("p", false, &"A".repeat(4 << 20));
        storage.upsert_pending_pcs("orch", "p", &job).unwrap();
        assert!(file_len(&path) > 4 << 20);
        storage.delete_pending_pcs("orch", "p").unwrap();
        assert!(file_len(&path) < 1 << 20, "{}", file_len(&path));
        drop(storage);
        let _ = std::fs::remove_file(&path);
    }

    // Pruning old tasks and replacing an oversize result with a short one
    // give their pages back too.
    #[test]
    fn pruning_or_shrinking_a_large_row_shrinks_the_file() {
        let path = temp_db("vacuum-prune");
        let storage = Storage::new(path.to_str().unwrap()).unwrap();
        storage.save_task(&sample_task("done-1")).unwrap();
        storage
            .update_status("orch-pubkey", "done-1", "completed")
            .unwrap();
        storage
            .set_task_created_at("orch-pubkey", "done-1", 1_000)
            .unwrap();
        storage
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE tasks SET payload = ?1 WHERE task_id = 'done-1'",
                    params!["A".repeat(4 << 20)],
                )
            })
            .unwrap();
        assert!(file_len(&path) > 4 << 20);
        assert_eq!(storage.prune_terminal_tasks(2_000).unwrap(), 1);
        assert!(file_len(&path) < 1 << 20, "{}", file_len(&path));

        storage
            .upsert_pending_result("orch", "s", &vec![7u8; 4 << 20])
            .unwrap();
        assert!(file_len(&path) > 4 << 20);
        storage
            .upsert_pending_result("orch", "s", b"failed")
            .unwrap();
        assert_eq!(storage.count_pending_results().unwrap(), 1);
        assert!(file_len(&path) < 1 << 20, "{}", file_len(&path));
        drop(storage);
        let _ = std::fs::remove_file(&path);
    }

    // The retry loop lists keys and reads each body on its own.
    #[test]
    fn pending_results_are_listed_without_bodies() {
        let storage = Storage::new(":memory:").unwrap();
        storage
            .upsert_pending_result("orch", "a", b"first")
            .unwrap();
        storage
            .upsert_pending_result("orch", "b", b"second")
            .unwrap();
        let keys = storage.list_pending_result_keys().unwrap();
        assert_eq!(
            keys.iter()
                .map(|k| (k.orchestrator_pubkey.as_str(), k.sub_task_id.as_str()))
                .collect::<Vec<_>>(),
            [("orch", "a"), ("orch", "b")]
        );
        let first = storage.get_pending_result(keys[0].id).unwrap().unwrap();
        assert_eq!(
            (first.sub_task_id.as_str(), first.wire_body.as_slice()),
            ("a", &b"first"[..])
        );
        storage.delete_pending_result(keys[0].id).unwrap();
        assert!(storage.get_pending_result(keys[0].id).unwrap().is_none());
    }

    // On a multi-thread runtime a query runs in block_in_place, so a worker
    // waiting on the lock does not hold the runtime.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn queries_run_on_a_multi_thread_runtime() {
        let storage = Arc::new(Storage::new(":memory:").unwrap());
        storage.save_task(&sample_task("t")).unwrap();
        let on_worker = Arc::clone(&storage);
        let counts = tokio::spawn(async move { on_worker.count_tasks_by_status().unwrap() });
        assert_eq!(counts.await.unwrap(), (1, 0, 0));
        let on_blocking = Arc::clone(&storage);
        let counts =
            tokio::task::spawn_blocking(move || on_blocking.count_tasks_by_status().unwrap());
        assert_eq!(counts.await.unwrap(), (1, 0, 0));
    }
}
