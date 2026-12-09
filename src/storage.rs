//! Embedded SQLite (`rusqlite` bundled, WAL mode) backed by a dedicated
//! single-writer thread communicating over a bounded channel.
//!
//! Guarantees zero `SQLITE_BUSY` write contention, atomic alert fire-and-deactivate
//! transactions, bounded disk retention, and periodic `wal_checkpoint(TRUNCATE)`.

use std::path::Path;
use std::sync::mpsc as std_mpsc;

use rusqlite::{Connection, OptionalExtension, params};
use tokio::sync::oneshot;

use crate::alerts::{AlertDirection, AlertMetric, AlertRule, CreateAlertRequest, TriggeredAlert};
use crate::config::{ConfigAuditEntry, RuntimeConfig};
use crate::domain::{DailyRollup, PriceSample, UsdtStats};
use crate::jalali::{
    format_jalali_day, format_jalali_tehran, format_rfc3339_utc, now_unix_secs,
    tehran_gregorian_day,
};

/// Typed storage errors.
#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("database error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("serialization error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("storage actor unavailable")]
    Closed,
    #[error("resource not found")]
    NotFound,
}

enum DbCmd {
    LoadConfig(oneshot::Sender<Result<RuntimeConfig, StorageError>>),
    SaveConfig {
        config: RuntimeConfig,
        action: String,
        actor: String,
        patch_json: String,
        reply: oneshot::Sender<Result<RuntimeConfig, StorageError>>,
    },
    RollbackConfig {
        actor: String,
        reply: oneshot::Sender<Result<RuntimeConfig, StorageError>>,
    },
    ListConfigAudit {
        limit: usize,
        reply: oneshot::Sender<Result<Vec<ConfigAuditEntry>, StorageError>>,
    },
    RecordSample {
        ts_unix: i64,
        stats: UsdtStats,
        reply: oneshot::Sender<Result<(), StorageError>>,
    },
    QueryDaily {
        days: usize,
        reply: oneshot::Sender<Result<Vec<DailyRollup>, StorageError>>,
    },
    QuerySamples {
        day: Option<String>,
        limit: usize,
        reply: oneshot::Sender<Result<Vec<PriceSample>, StorageError>>,
    },
    ListAlerts(oneshot::Sender<Result<Vec<AlertRule>, StorageError>>),
    CreateAlert {
        req: CreateAlertRequest,
        validated_webhook: Option<String>,
        reply: oneshot::Sender<Result<AlertRule, StorageError>>,
    },
    DeleteAlert {
        id: i64,
        reply: oneshot::Sender<Result<bool, StorageError>>,
    },
    EvaluateAlerts {
        stats: UsdtStats,
        now_unix: i64,
        reply: oneshot::Sender<Result<Vec<TriggeredAlert>, StorageError>>,
    },
    PruneAndCheckpoint {
        retention_days: u64,
        reply: oneshot::Sender<Result<usize, StorageError>>,
    },
    Ping(oneshot::Sender<Result<(), StorageError>>),
}

/// Cloneable async handle to the single-writer SQLite WAL actor.
#[derive(Debug, Clone)]
pub struct Store {
    tx: std_mpsc::SyncSender<DbCmd>,
}

impl Store {
    /// Open (or create) SQLite database at `db_path` (supports `":memory:"` for tests)
    /// and spawn the dedicated single-writer OS thread.
    pub fn open(db_path: &str) -> Result<Self, StorageError> {
        if db_path != ":memory:"
            && let Some(parent) = Path::new(db_path).parent()
            && !parent.as_os_str().is_empty()
        {
            let _ = std::fs::create_dir_all(parent);
        }

        let conn = if db_path == ":memory:" {
            Connection::open_in_memory()?
        } else {
            Connection::open(db_path)?
        };
        configure_and_migrate(&conn)?;

        let (tx, rx) = std_mpsc::sync_channel::<DbCmd>(256);
        std::thread::Builder::new()
            .name("usdtapi-sqlite-writer".to_owned())
            .spawn(move || writer_loop(conn, &rx))
            .map_err(|_| StorageError::Closed)?;

        Ok(Self { tx })
    }

    /// Health ping confirming SQLite is responsive.
    pub async fn ping(&self) -> Result<(), StorageError> {
        let (reply, rx) = oneshot::channel();
        self.send(DbCmd::Ping(reply))?;
        rx.await.map_err(|_| StorageError::Closed)?
    }

    /// Load the latest persisted [`RuntimeConfig`] (or default if fresh DB).
    pub async fn load_config(&self) -> Result<RuntimeConfig, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.send(DbCmd::LoadConfig(reply))?;
        rx.await.map_err(|_| StorageError::Closed)?
    }

    /// Atomically persist a new [`RuntimeConfig`] and append an immutable audit row.
    pub async fn save_config(
        &self,
        config: RuntimeConfig,
        action: String,
        actor: String,
        patch_json: String,
    ) -> Result<RuntimeConfig, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.send(DbCmd::SaveConfig {
            config,
            action,
            actor,
            patch_json,
            reply,
        })?;
        rx.await.map_err(|_| StorageError::Closed)?
    }

    /// Roll back to the immediately preceding persisted config version.
    pub async fn rollback_config(&self, actor: String) -> Result<RuntimeConfig, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.send(DbCmd::RollbackConfig { actor, reply })?;
        rx.await.map_err(|_| StorageError::Closed)?
    }

    /// Fetch recent config audit trail entries (newest first).
    pub async fn list_config_audit(
        &self,
        limit: usize,
    ) -> Result<Vec<ConfigAuditEntry>, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.send(DbCmd::ListConfigAudit { limit, reply })?;
        rx.await.map_err(|_| StorageError::Closed)?
    }

    /// Record an intraday sample and atomically update the Tehran daily OHLC/avg rollup.
    pub async fn record_sample(&self, ts_unix: i64, stats: UsdtStats) -> Result<(), StorageError> {
        let (reply, rx) = oneshot::channel();
        self.send(DbCmd::RecordSample {
            ts_unix,
            stats,
            reply,
        })?;
        rx.await.map_err(|_| StorageError::Closed)?
    }

    /// Query up to `days` most recent daily OHLC/avg rollups.
    pub async fn query_daily(&self, days: usize) -> Result<Vec<DailyRollup>, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.send(DbCmd::QueryDaily { days, reply })?;
        rx.await.map_err(|_| StorageError::Closed)?
    }

    /// Query intraday samples optionally filtered by Tehran Gregorian day (`YYYY-MM-DD`).
    pub async fn query_samples(
        &self,
        day: Option<String>,
        limit: usize,
    ) -> Result<Vec<PriceSample>, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.send(DbCmd::QuerySamples { day, limit, reply })?;
        rx.await.map_err(|_| StorageError::Closed)?
    }

    /// List all persisted alert rules.
    pub async fn list_alerts(&self) -> Result<Vec<AlertRule>, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.send(DbCmd::ListAlerts(reply))?;
        rx.await.map_err(|_| StorageError::Closed)?
    }

    /// Create a new alert rule.
    pub async fn create_alert(
        &self,
        req: CreateAlertRequest,
        validated_webhook: Option<String>,
    ) -> Result<AlertRule, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.send(DbCmd::CreateAlert {
            req,
            validated_webhook,
            reply,
        })?;
        rx.await.map_err(|_| StorageError::Closed)?
    }

    /// Delete an alert rule by ID (returns `true` if existed).
    pub async fn delete_alert(&self, id: i64) -> Result<bool, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.send(DbCmd::DeleteAlert { id, reply })?;
        rx.await.map_err(|_| StorageError::Closed)?
    }

    /// Atomically evaluate active crossing alerts inside a single SQLite transaction,
    /// deactivating one-shot alerts or updating cooldown timestamps before returning
    /// triggered records (eliminates double-fire races).
    pub async fn evaluate_alerts(
        &self,
        stats: UsdtStats,
        now_unix: i64,
    ) -> Result<Vec<TriggeredAlert>, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.send(DbCmd::EvaluateAlerts {
            stats,
            now_unix,
            reply,
        })?;
        rx.await.map_err(|_| StorageError::Closed)?
    }

    /// Prune expired rows beyond `retention_days` and truncate the WAL file.
    pub async fn prune_and_checkpoint(&self, retention_days: u64) -> Result<usize, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.send(DbCmd::PruneAndCheckpoint {
            retention_days,
            reply,
        })?;
        rx.await.map_err(|_| StorageError::Closed)?
    }

    fn send(&self, cmd: DbCmd) -> Result<(), StorageError> {
        self.tx.send(cmd).map_err(|_| StorageError::Closed)
    }
}

fn configure_and_migrate(conn: &Connection) -> Result<(), StorageError> {
    conn.execute_batch(
        "
        PRAGMA journal_mode = WAL;
        PRAGMA synchronous = NORMAL;
        PRAGMA busy_timeout = 3000;
        PRAGMA temp_store = MEMORY;
        PRAGMA cache_size = -8000;
        PRAGMA foreign_keys = ON;

        CREATE TABLE IF NOT EXISTS runtime_config (
            version         INTEGER PRIMARY KEY,
            config_json     TEXT    NOT NULL,
            saved_at_unix   INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS config_audit (
            id                INTEGER PRIMARY KEY AUTOINCREMENT,
            version           INTEGER NOT NULL,
            changed_at_unix   INTEGER NOT NULL,
            action            TEXT    NOT NULL,
            actor_fingerprint TEXT    NOT NULL,
            patch_json        TEXT    NOT NULL
        );

        CREATE TABLE IF NOT EXISTS samples (
            ts_unix         INTEGER PRIMARY KEY,
            day_gregorian   TEXT    NOT NULL,
            median_toman    INTEGER NOT NULL,
            best_buy_toman  INTEGER NOT NULL,
            best_sell_toman INTEGER,
            trusted_count   INTEGER NOT NULL,
            mad_pct         REAL    NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_samples_day ON samples(day_gregorian, ts_unix);

        CREATE TABLE IF NOT EXISTS daily (
            day_gregorian   TEXT    PRIMARY KEY,
            day_jalali      TEXT    NOT NULL,
            open_toman      INTEGER NOT NULL,
            high_toman      INTEGER NOT NULL,
            low_toman       INTEGER NOT NULL,
            close_toman     INTEGER NOT NULL,
            sum_toman       INTEGER NOT NULL,
            sample_count    INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS alerts (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            label           TEXT    NOT NULL,
            metric          TEXT    NOT NULL,
            direction       TEXT    NOT NULL,
            target_toman    INTEGER NOT NULL,
            one_shot        INTEGER NOT NULL DEFAULT 1,
            cooldown_sec    INTEGER NOT NULL DEFAULT 300,
            active          INTEGER NOT NULL DEFAULT 1,
            webhook_url     TEXT,
            created_at_unix INTEGER NOT NULL,
            last_fired_unix INTEGER
        );
        CREATE INDEX IF NOT EXISTS idx_alerts_active ON alerts(active);
        ",
    )?;
    Ok(())
}

fn writer_loop(mut conn: Connection, rx: &std_mpsc::Receiver<DbCmd>) {
    while let Ok(cmd) = rx.recv() {
        match cmd {
            DbCmd::Ping(reply) => {
                let res = conn
                    .query_row("SELECT 1", [], |r| r.get::<_, i64>(0))
                    .map(|_| ())
                    .map_err(StorageError::from);
                let _ = reply.send(res);
            }
            DbCmd::LoadConfig(reply) => {
                let _ = reply.send(db_load_config(&conn));
            }
            DbCmd::SaveConfig {
                config,
                action,
                actor,
                patch_json,
                reply,
            } => {
                let _ = reply.send(db_save_config(
                    &mut conn,
                    config,
                    &action,
                    &actor,
                    &patch_json,
                ));
            }
            DbCmd::RollbackConfig { actor, reply } => {
                let _ = reply.send(db_rollback_config(&mut conn, &actor));
            }
            DbCmd::ListConfigAudit { limit, reply } => {
                let _ = reply.send(db_list_audit(&conn, limit));
            }
            DbCmd::RecordSample {
                ts_unix,
                stats,
                reply,
            } => {
                let _ = reply.send(db_record_sample(&mut conn, ts_unix, &stats));
            }
            DbCmd::QueryDaily { days, reply } => {
                let _ = reply.send(db_query_daily(&conn, days));
            }
            DbCmd::QuerySamples { day, limit, reply } => {
                let _ = reply.send(db_query_samples(&conn, day.as_deref(), limit));
            }
            DbCmd::ListAlerts(reply) => {
                let _ = reply.send(db_list_alerts(&conn));
            }
            DbCmd::CreateAlert {
                req,
                validated_webhook,
                reply,
            } => {
                let _ = reply.send(db_create_alert(&conn, &req, validated_webhook));
            }
            DbCmd::DeleteAlert { id, reply } => {
                let _ = reply.send(db_delete_alert(&conn, id));
            }
            DbCmd::EvaluateAlerts {
                stats,
                now_unix,
                reply,
            } => {
                let _ = reply.send(db_evaluate_alerts(&mut conn, &stats, now_unix));
            }
            DbCmd::PruneAndCheckpoint {
                retention_days,
                reply,
            } => {
                let _ = reply.send(db_prune_and_checkpoint(&mut conn, retention_days));
            }
        }
    }
}

fn db_load_config(conn: &Connection) -> Result<RuntimeConfig, StorageError> {
    let raw: Option<String> = conn
        .query_row(
            "SELECT config_json FROM runtime_config ORDER BY version DESC LIMIT 1",
            [],
            |r| r.get(0),
        )
        .optional()?;
    match raw {
        Some(json) => Ok(serde_json::from_str(&json)?),
        None => Ok(RuntimeConfig::default()),
    }
}

fn db_save_config(
    conn: &mut Connection,
    config: RuntimeConfig,
    action: &str,
    actor: &str,
    patch_json: &str,
) -> Result<RuntimeConfig, StorageError> {
    let now = now_unix_secs();
    let cfg_json = serde_json::to_string(&config)?;
    let tx = conn.transaction()?;
    tx.execute(
        "INSERT OR REPLACE INTO runtime_config (version, config_json, saved_at_unix) VALUES (?1, ?2, ?3)",
        params![config.version as i64, cfg_json, now],
    )?;
    tx.execute(
        "INSERT INTO config_audit (version, changed_at_unix, action, actor_fingerprint, patch_json) VALUES (?1, ?2, ?3, ?4, ?5)",
        params![config.version as i64, now, action, actor, patch_json],
    )?;
    // Keep audit table bounded at 10,000 rows to prevent unbounded disk growth
    tx.execute(
        "DELETE FROM config_audit WHERE id NOT IN (SELECT id FROM config_audit ORDER BY id DESC LIMIT 10000)",
        [],
    )?;
    tx.commit()?;
    Ok(config)
}

fn db_rollback_config(conn: &mut Connection, actor: &str) -> Result<RuntimeConfig, StorageError> {
    let mut stmt = conn
        .prepare("SELECT version, config_json FROM runtime_config ORDER BY version DESC LIMIT 2")?;
    let rows: Vec<(i64, String)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<Vec<_>, _>>()?;
    drop(stmt);

    if rows.len() < 2 {
        return Err(StorageError::NotFound);
    }

    let current_ver = rows[0].0 as u64;
    let mut prev_cfg: RuntimeConfig = serde_json::from_str(&rows[1].1)?;
    let rolled_from = prev_cfg.version;
    prev_cfg.version = current_ver.saturating_add(1);

    let patch_json = format!(r#"{{"rollback_to_version":{rolled_from}}}"#);
    db_save_config(conn, prev_cfg, "rollback", actor, &patch_json)
}

fn db_list_audit(conn: &Connection, limit: usize) -> Result<Vec<ConfigAuditEntry>, StorageError> {
    let cap = limit.clamp(1, 200) as i64;
    let mut stmt = conn.prepare(
        "SELECT id, version, changed_at_unix, action, actor_fingerprint, patch_json
         FROM config_audit ORDER BY id DESC LIMIT ?1",
    )?;
    let rows = stmt
        .query_map(params![cap], |r| {
            let ts: i64 = r.get(2)?;
            Ok(ConfigAuditEntry {
                id: r.get(0)?,
                version: r.get::<_, i64>(1)? as u64,
                changed_at_unix: ts,
                changed_at_utc: format_rfc3339_utc(ts),
                action: r.get(3)?,
                actor_fingerprint: r.get(4)?,
                patch_json: r.get(5)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

fn db_record_sample(
    conn: &mut Connection,
    ts_unix: i64,
    stats: &UsdtStats,
) -> Result<(), StorageError> {
    if !stats.quorum_ok || stats.median_toman <= 0 {
        return Ok(());
    }
    let day_g = tehran_gregorian_day(ts_unix);
    let day_j = format_jalali_day(ts_unix);
    let median = stats.median_toman;

    let tx = conn.transaction()?;
    tx.execute(
        "INSERT OR REPLACE INTO samples (ts_unix, day_gregorian, median_toman, best_buy_toman, best_sell_toman, trusted_count, mad_pct)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            ts_unix,
            day_g,
            median,
            stats.best_buy_toman,
            stats.best_sell_toman,
            stats.trusted_count as i64,
            stats.mad_pct,
        ],
    )?;

    tx.execute(
        "INSERT INTO daily (day_gregorian, day_jalali, open_toman, high_toman, low_toman, close_toman, sum_toman, sample_count)
         VALUES (?1, ?2, ?3, ?3, ?3, ?3, ?3, 1)
         ON CONFLICT(day_gregorian) DO UPDATE SET
             high_toman   = MAX(daily.high_toman, excluded.high_toman),
             low_toman    = MIN(daily.low_toman, excluded.low_toman),
             close_toman  = excluded.close_toman,
             sum_toman    = daily.sum_toman + excluded.sum_toman,
             sample_count = daily.sample_count + 1",
        params![day_g, day_j, median],
    )?;

    tx.commit()?;
    Ok(())
}

fn db_query_daily(conn: &Connection, days: usize) -> Result<Vec<DailyRollup>, StorageError> {
    let cap = days.clamp(1, 365) as i64;
    let mut stmt = conn.prepare(
        "SELECT day_gregorian, day_jalali, open_toman, high_toman, low_toman, close_toman, sum_toman, sample_count
         FROM daily ORDER BY day_gregorian DESC LIMIT ?1",
    )?;
    let mut rows = stmt
        .query_map(params![cap], |r| {
            let sum: i64 = r.get(6)?;
            let count: i64 = r.get(7)?;
            Ok(DailyRollup {
                day_gregorian: r.get(0)?,
                day_jalali: r.get(1)?,
                open_toman: r.get(2)?,
                high_toman: r.get(3)?,
                low_toman: r.get(4)?,
                close_toman: r.get(5)?,
                avg_toman: if count > 0 { sum / count } else { 0 },
                sample_count: count,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.reverse();
    Ok(rows)
}

fn db_query_samples(
    conn: &Connection,
    day: Option<&str>,
    limit: usize,
) -> Result<Vec<PriceSample>, StorageError> {
    let cap = limit.clamp(1, 500) as i64;
    let mut rows = if let Some(d) = day {
        let mut stmt = conn.prepare(
            "SELECT ts_unix, median_toman, best_buy_toman, best_sell_toman, trusted_count, mad_pct
             FROM samples WHERE day_gregorian = ?1 ORDER BY ts_unix DESC LIMIT ?2",
        )?;
        stmt.query_map(params![d, cap], map_sample_row)?
            .collect::<Result<Vec<_>, _>>()?
    } else {
        let mut stmt = conn.prepare(
            "SELECT ts_unix, median_toman, best_buy_toman, best_sell_toman, trusted_count, mad_pct
             FROM samples ORDER BY ts_unix DESC LIMIT ?1",
        )?;
        stmt.query_map(params![cap], map_sample_row)?
            .collect::<Result<Vec<_>, _>>()?
    };
    rows.reverse();
    Ok(rows)
}

fn map_sample_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<PriceSample> {
    let ts: i64 = r.get(0)?;
    Ok(PriceSample {
        ts_unix: ts,
        ts_utc: format_rfc3339_utc(ts),
        ts_jalali: format_jalali_tehran(ts),
        median_toman: r.get(1)?,
        best_buy_toman: r.get(2)?,
        best_sell_toman: r.get(3)?,
        trusted_count: r.get(4)?,
        mad_pct: r.get(5)?,
    })
}

fn db_list_alerts(conn: &Connection) -> Result<Vec<AlertRule>, StorageError> {
    let mut stmt = conn.prepare(
        "SELECT id, label, metric, direction, target_toman, one_shot, cooldown_sec, active, webhook_url, created_at_unix, last_fired_unix
         FROM alerts ORDER BY id DESC LIMIT 200",
    )?;
    let rows = stmt
        .query_map([], |r| {
            let metric_str: String = r.get(2)?;
            let dir_str: String = r.get(3)?;
            let created: i64 = r.get(9)?;
            Ok(AlertRule {
                id: r.get(0)?,
                label: r.get(1)?,
                metric: AlertMetric::parse(&metric_str).unwrap_or(AlertMetric::Median),
                direction: AlertDirection::parse(&dir_str).unwrap_or(AlertDirection::Above),
                target_toman: r.get(4)?,
                one_shot: r.get::<_, i64>(5)? != 0,
                cooldown_sec: r.get(6)?,
                active: r.get::<_, i64>(7)? != 0,
                webhook_url: r.get(8)?,
                created_at_unix: created,
                created_at_utc: format_rfc3339_utc(created),
                last_fired_unix: r.get(10)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

fn db_create_alert(
    conn: &Connection,
    req: &CreateAlertRequest,
    validated_webhook: Option<String>,
) -> Result<AlertRule, StorageError> {
    let now = now_unix_secs();
    let label = req
        .label
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("USDT Alert")
        .chars()
        .take(64)
        .collect::<String>();
    let cooldown = req.cooldown_sec.clamp(30, 86_400);

    conn.execute(
        "INSERT INTO alerts (label, metric, direction, target_toman, one_shot, cooldown_sec, active, webhook_url, created_at_unix)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, 1, ?7, ?8)",
        params![
            label,
            req.metric.as_str(),
            req.direction.as_str(),
            req.target_toman,
            i64::from(req.one_shot),
            cooldown,
            validated_webhook,
            now,
        ],
    )?;
    let id = conn.last_insert_rowid();
    Ok(AlertRule {
        id,
        label,
        metric: req.metric,
        direction: req.direction,
        target_toman: req.target_toman,
        one_shot: req.one_shot,
        cooldown_sec: cooldown,
        active: true,
        webhook_url: validated_webhook,
        created_at_unix: now,
        created_at_utc: format_rfc3339_utc(now),
        last_fired_unix: None,
    })
}

fn db_delete_alert(conn: &Connection, id: i64) -> Result<bool, StorageError> {
    let changed = conn.execute("DELETE FROM alerts WHERE id = ?1", params![id])?;
    Ok(changed > 0)
}

fn db_evaluate_alerts(
    conn: &mut Connection,
    stats: &UsdtStats,
    now_unix: i64,
) -> Result<Vec<TriggeredAlert>, StorageError> {
    if !stats.quorum_ok {
        return Ok(Vec::new());
    }

    let tx = conn.transaction()?;
    let active_rules: Vec<AlertRule> = {
        let mut stmt = tx.prepare(
            "SELECT id, label, metric, direction, target_toman, one_shot, cooldown_sec, active, webhook_url, created_at_unix, last_fired_unix
             FROM alerts WHERE active = 1",
        )?;
        stmt.query_map([], |r| {
            let metric_str: String = r.get(2)?;
            let dir_str: String = r.get(3)?;
            let created: i64 = r.get(9)?;
            Ok(AlertRule {
                id: r.get(0)?,
                label: r.get(1)?,
                metric: AlertMetric::parse(&metric_str).unwrap_or(AlertMetric::Median),
                direction: AlertDirection::parse(&dir_str).unwrap_or(AlertDirection::Above),
                target_toman: r.get(4)?,
                one_shot: r.get::<_, i64>(5)? != 0,
                cooldown_sec: r.get(6)?,
                active: true,
                webhook_url: r.get(8)?,
                created_at_unix: created,
                created_at_utc: format_rfc3339_utc(created),
                last_fired_unix: r.get(10)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?
    };

    let mut triggered = Vec::new();
    for rule in active_rules {
        let Some(observed) = rule.metric.extract(stats) else {
            continue;
        };
        if !rule.direction.matches(observed, rule.target_toman) {
            continue;
        }
        if let Some(last) = rule.last_fired_unix
            && now_unix.saturating_sub(last) < rule.cooldown_sec
        {
            continue;
        }

        // Atomic update inside the same transaction prevents double-fire races.
        let next_active = i64::from(!rule.one_shot);
        tx.execute(
            "UPDATE alerts SET active = ?1, last_fired_unix = ?2 WHERE id = ?3",
            params![next_active, now_unix, rule.id],
        )?;

        triggered.push(TriggeredAlert {
            alert_id: rule.id,
            label: rule.label,
            metric: rule.metric,
            direction: rule.direction,
            target_toman: rule.target_toman,
            observed_toman: observed,
            fired_at_unix: now_unix,
            webhook_url: rule.webhook_url,
        });
    }

    tx.commit()?;
    Ok(triggered)
}

fn db_prune_and_checkpoint(
    conn: &mut Connection,
    retention_days: u64,
) -> Result<usize, StorageError> {
    let cutoff = now_unix_secs().saturating_sub((retention_days as i64) * 86_400);
    let tx = conn.transaction()?;
    let deleted_samples = tx.execute("DELETE FROM samples WHERE ts_unix < ?1", params![cutoff])?;
    let deleted_alerts = tx.execute(
        "DELETE FROM alerts WHERE active = 0 AND last_fired_unix IS NOT NULL AND last_fired_unix < ?1",
        params![cutoff],
    )?;
    tx.commit()?;
    let _ = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
    Ok(deleted_samples + deleted_alerts)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::QuorumTier;

    fn sample_stats(median: i64) -> UsdtStats {
        UsdtStats {
            quorum_ok: true,
            quorum_tier: QuorumTier::Full,
            volatile: false,
            trusted_count: 4,
            tier1_count: 4,
            tier2_count: 0,
            excluded_count: 0,
            bad_bid_count: 0,
            delayed_count: 0,
            min_trusted_required: 3,
            median_toman: median,
            median_rial: median * 10,
            avg_toman: median,
            min_ask_toman: median - 100,
            max_ask_toman: median + 100,
            best_buy_toman: median - 100,
            best_buy_exchange: "Nobitex".to_owned(),
            best_sell_toman: Some(median - 200),
            best_sell_exchange: Some("Wallex".to_owned()),
            spread_toman: Some(100),
            spread_pct: Some(0.03),
            mad_pct: 0.1,
            band_pct: 2.5,
            log_dispersion_bps: 5.0,
        }
    }

    #[tokio::test]
    async fn sqlite_config_persist_audit_and_rollback() {
        let store = Store::open(":memory:");
        assert!(store.is_ok());
        if let Ok(store) = store {
            let c1 = RuntimeConfig {
                version: 1,
                ..RuntimeConfig::default()
            };
            let s1 = store
                .save_config(
                    c1.clone(),
                    "init".to_owned(),
                    "test".to_owned(),
                    "{}".to_owned(),
                )
                .await;
            assert!(s1.is_ok());

            let mut c2 = c1.clone();
            c2.version = 2;
            c2.quality.min_trusted = 5;
            let s2 = store
                .save_config(
                    c2,
                    "patch".to_owned(),
                    "test".to_owned(),
                    r#"{"min_trusted":5}"#.to_owned(),
                )
                .await;
            assert!(s2.is_ok());

            let rolled = store.rollback_config("test".to_owned()).await;
            assert!(rolled.is_ok());
            if let Ok(rc) = rolled {
                assert_eq!(rc.quality.min_trusted, 3);
                assert_eq!(rc.version, 3);
            }

            let audit = store.list_config_audit(10).await;
            assert!(audit.is_ok());
            if let Ok(entries) = audit {
                assert_eq!(entries.len(), 3);
            }
        }
    }

    #[tokio::test]
    async fn sqlite_one_shot_alert_fires_atomically_once() {
        let store = Store::open(":memory:");
        assert!(store.is_ok());
        if let Ok(store) = store {
            let req = CreateAlertRequest {
                label: Some("Breakout 300k".to_owned()),
                metric: AlertMetric::Median,
                direction: AlertDirection::Above,
                target_toman: 300_000,
                one_shot: true,
                cooldown_sec: 300,
                webhook_url: None,
            };
            let created = store.create_alert(req, None).await;
            assert!(created.is_ok());

            let t1 = store
                .evaluate_alerts(sample_stats(301_000), 1_796_760_000)
                .await;
            assert!(t1.is_ok());
            if let Ok(fired) = t1 {
                assert_eq!(fired.len(), 1);
            }

            // Second evaluation must NOT double-fire
            let t2 = store
                .evaluate_alerts(sample_stats(302_000), 1_796_760_010)
                .await;
            assert!(t2.is_ok());
            if let Ok(fired) = t2 {
                assert_eq!(fired.len(), 0);
            }
        }
    }

    #[tokio::test]
    async fn sqlite_daily_ohlc_rollup_and_samples() {
        let store = Store::open(":memory:");
        assert!(store.is_ok());
        if let Ok(store) = store {
            let base = 1_796_740_000i64;
            assert!(
                store
                    .record_sample(base, sample_stats(298_000))
                    .await
                    .is_ok()
            );
            assert!(
                store
                    .record_sample(base + 600, sample_stats(302_000))
                    .await
                    .is_ok()
            );
            assert!(
                store
                    .record_sample(base + 1200, sample_stats(300_000))
                    .await
                    .is_ok()
            );

            let daily = store.query_daily(7).await;
            assert!(daily.is_ok());
            if let Ok(rows) = daily {
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].open_toman, 298_000);
                assert_eq!(rows[0].high_toman, 302_000);
                assert_eq!(rows[0].low_toman, 298_000);
                assert_eq!(rows[0].close_toman, 300_000);
                assert_eq!(rows[0].avg_toman, 300_000);
                assert_eq!(rows[0].sample_count, 3);
            }
        }
    }
}
