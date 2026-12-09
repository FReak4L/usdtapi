//! Embedded SQLite (`rusqlite` bundled, WAL mode) backed by a dedicated
//! single-writer OS thread communicating over an async `tokio::sync::mpsc` channel.
//!
//! Hardened in v0.2.0:
//! - Uses `tokio::sync::mpsc::channel(256)` (`send().await`) so Tokio worker threads
//!   are NEVER blocked by SQLite I/O or WAL checkpoints (`CR-H1`).
//! - Uses strict `INSERT` (not `INSERT OR REPLACE`) for `runtime_config` (`CR-H3`).
//! - Seeds `version = 1` default config on fresh DBs and supports optional `target_version`
//!   rollback so first-patch rollback always works (`CR-M9`).
//! - Recomputes `daily` OHLC/average from `samples WHERE day_gregorian = ?1` inside the same
//!   transaction to prevent double-counting on duplicate/out-of-order timestamps (`CR-H12`).
//! - Prunes `daily` and old `runtime_config` rows, logs `wal_checkpoint(TRUNCATE)` stats,
//!   and cleanly checkpoints + joins the writer thread on [`Store::shutdown`] (`CR-M12`, `CR-M13`).

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex as StdMutex, RwLock as StdRwLock};
use std::thread::JoinHandle;

use rusqlite::{Connection, OptionalExtension, params};
use tokio::sync::{mpsc, oneshot};
use tracing::{info, warn};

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
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),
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
        target_version: Option<u64>,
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
    GetAlert {
        id: i64,
        reply: oneshot::Sender<Result<Option<AlertRule>, StorageError>>,
    },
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
        stats: Option<UsdtStats>,
        asset_prices: HashMap<String, i64>,
        now_unix: i64,
        reply: oneshot::Sender<Result<Vec<TriggeredAlert>, StorageError>>,
    },
    PruneAndCheckpoint {
        retention_days: u64,
        reply: oneshot::Sender<Result<usize, StorageError>>,
    },
    Ping(oneshot::Sender<Result<(), StorageError>>),
    Shutdown(oneshot::Sender<()>),
}

/// Lightweight in-memory alert watermark used to skip idle SQLite transactions
/// when no active alert threshold has been crossed.
#[derive(Debug, Clone)]
struct AlertWatermark {
    asset: String,
    metric: AlertMetric,
    direction: AlertDirection,
    target_toman: i64,
    cooldown_sec: i64,
    last_fired_unix: Option<i64>,
}

/// Cloneable async handle to the single-writer SQLite WAL actor.
#[derive(Debug, Clone)]
pub struct Store {
    tx: mpsc::Sender<DbCmd>,
    join_handle: Arc<StdMutex<Option<JoinHandle<()>>>>,
    watermarks: Arc<StdRwLock<Vec<AlertWatermark>>>,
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

        let initial_wm = load_active_watermarks(&conn).unwrap_or_default();
        let watermarks = Arc::new(StdRwLock::new(initial_wm));
        let wm_writer = Arc::clone(&watermarks);

        let (tx, rx) = mpsc::channel::<DbCmd>(256);
        let handle = std::thread::Builder::new()
            .name("usdtapi-sqlite-writer".to_owned())
            .spawn(move || writer_loop(conn, rx, &wm_writer))
            .map_err(|_| StorageError::Closed)?;

        Ok(Self {
            tx,
            join_handle: Arc::new(StdMutex::new(Some(handle))),
            watermarks,
        })
    }

    /// Fast lock-free-friendly O(rules) RAM pre-filter returning `true` ONLY when at least one
    /// active alert threshold is currently crossed and out of cooldown (avoids idle SQLite writes).
    pub fn any_watermark_crossed(
        &self,
        stats: Option<&UsdtStats>,
        asset_prices: &HashMap<String, i64>,
        now_unix: i64,
    ) -> bool {
        let Ok(guard) = self.watermarks.read() else {
            return true;
        };
        if guard.is_empty() {
            return false;
        }
        for wm in guard.iter() {
            if let Some(last) = wm.last_fired_unix
                && now_unix.saturating_sub(last) < wm.cooldown_sec
            {
                continue;
            }
            let observed = if wm.asset == "USDT" {
                stats
                    .filter(|s| s.quorum_ok)
                    .and_then(|s| wm.metric.extract(s))
            } else {
                asset_prices.get(&wm.asset).copied().filter(|&p| p > 0)
            };
            if let Some(obs) = observed
                && wm.direction.matches(obs, wm.target_toman)
            {
                return true;
            }
        }
        false
    }

    /// Gracefully flush/checkpoint WAL and join the writer OS thread before process exit.
    pub async fn shutdown(&self) {
        let (reply, rx) = oneshot::channel();
        if self.tx.send(DbCmd::Shutdown(reply)).await.is_ok() {
            let _ = rx.await;
        }
        let handle = self
            .join_handle
            .lock()
            .ok()
            .and_then(|mut guard| guard.take());
        if let Some(h) = handle {
            let _ = tokio::task::spawn_blocking(move || h.join()).await;
        }
    }

    /// Health ping confirming SQLite is responsive.
    pub async fn ping(&self) -> Result<(), StorageError> {
        let (reply, rx) = oneshot::channel();
        self.send(DbCmd::Ping(reply)).await?;
        rx.await.map_err(|_| StorageError::Closed)?
    }

    /// Load the latest persisted [`RuntimeConfig`] (seeding `v1` default on fresh DB).
    pub async fn load_config(&self) -> Result<RuntimeConfig, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.send(DbCmd::LoadConfig(reply)).await?;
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
        })
        .await?;
        rx.await.map_err(|_| StorageError::Closed)?
    }

    /// Roll back to the immediately preceding persisted config version (or explicit `target_version`).
    pub async fn rollback_config(
        &self,
        actor: String,
        target_version: Option<u64>,
    ) -> Result<RuntimeConfig, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.send(DbCmd::RollbackConfig {
            actor,
            target_version,
            reply,
        })
        .await?;
        rx.await.map_err(|_| StorageError::Closed)?
    }

    /// Fetch recent config audit trail entries (newest first).
    pub async fn list_config_audit(
        &self,
        limit: usize,
    ) -> Result<Vec<ConfigAuditEntry>, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.send(DbCmd::ListConfigAudit { limit, reply }).await?;
        rx.await.map_err(|_| StorageError::Closed)?
    }

    /// Record an intraday sample and atomically recompute the Tehran daily OHLC/avg rollup.
    pub async fn record_sample(&self, ts_unix: i64, stats: UsdtStats) -> Result<(), StorageError> {
        let (reply, rx) = oneshot::channel();
        self.send(DbCmd::RecordSample {
            ts_unix,
            stats,
            reply,
        })
        .await?;
        rx.await.map_err(|_| StorageError::Closed)?
    }

    /// Query up to `days` most recent daily OHLC/avg rollups.
    pub async fn query_daily(&self, days: usize) -> Result<Vec<DailyRollup>, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.send(DbCmd::QueryDaily { days, reply }).await?;
        rx.await.map_err(|_| StorageError::Closed)?
    }

    /// Query intraday samples optionally filtered by Tehran Gregorian day (`YYYY-MM-DD`).
    pub async fn query_samples(
        &self,
        day: Option<String>,
        limit: usize,
    ) -> Result<Vec<PriceSample>, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.send(DbCmd::QuerySamples { day, limit, reply }).await?;
        rx.await.map_err(|_| StorageError::Closed)?
    }

    /// List all persisted alert rules.
    pub async fn list_alerts(&self) -> Result<Vec<AlertRule>, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.send(DbCmd::ListAlerts(reply)).await?;
        rx.await.map_err(|_| StorageError::Closed)?
    }

    /// Fetch a single persisted alert rule by ID.
    pub async fn get_alert(&self, id: i64) -> Result<Option<AlertRule>, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.send(DbCmd::GetAlert { id, reply }).await?;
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
        })
        .await?;
        rx.await.map_err(|_| StorageError::Closed)?
    }

    /// Delete an alert rule by ID (returns `true` if existed).
    pub async fn delete_alert(&self, id: i64) -> Result<bool, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.send(DbCmd::DeleteAlert { id, reply }).await?;
        rx.await.map_err(|_| StorageError::Closed)?
    }

    /// Backwards-compatible USDT-only alert evaluation wrapper.
    pub async fn evaluate_alerts(
        &self,
        stats: UsdtStats,
        now_unix: i64,
    ) -> Result<Vec<TriggeredAlert>, StorageError> {
        self.evaluate_snapshot_alerts(Some(stats), HashMap::new(), now_unix)
            .await
    }

    /// Atomically evaluate active USDT and multi-asset crossing alerts inside SQLite.
    pub async fn evaluate_snapshot_alerts(
        &self,
        stats: Option<UsdtStats>,
        asset_prices: HashMap<String, i64>,
        now_unix: i64,
    ) -> Result<Vec<TriggeredAlert>, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.send(DbCmd::EvaluateAlerts {
            stats,
            asset_prices,
            now_unix,
            reply,
        })
        .await?;
        rx.await.map_err(|_| StorageError::Closed)?
    }

    /// Prune expired rows beyond `retention_days` and truncate the WAL file.
    pub async fn prune_and_checkpoint(&self, retention_days: u64) -> Result<usize, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.send(DbCmd::PruneAndCheckpoint {
            retention_days,
            reply,
        })
        .await?;
        rx.await.map_err(|_| StorageError::Closed)?
    }

    async fn send(&self, cmd: DbCmd) -> Result<(), StorageError> {
        self.tx.send(cmd).await.map_err(|_| StorageError::Closed)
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
            asset           TEXT    NOT NULL DEFAULT 'USDT',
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
    // Idempotent online column migration for pre-v0.3.0 databases lacking `alerts.asset`.
    let _ = conn.execute(
        "ALTER TABLE alerts ADD COLUMN asset TEXT NOT NULL DEFAULT 'USDT'",
        [],
    );
    Ok(())
}

fn load_active_watermarks(conn: &Connection) -> Result<Vec<AlertWatermark>, StorageError> {
    let mut stmt = conn.prepare(
        "SELECT asset, metric, direction, target_toman, cooldown_sec, last_fired_unix
         FROM alerts WHERE active = 1",
    )?;
    let rows = stmt
        .query_map([], |r| {
            let asset: String = r.get(0)?;
            let metric_str: String = r.get(1)?;
            let dir_str: String = r.get(2)?;
            Ok(AlertWatermark {
                asset: asset.to_ascii_uppercase(),
                metric: AlertMetric::parse(&metric_str).unwrap_or(AlertMetric::Median),
                direction: AlertDirection::parse(&dir_str).unwrap_or(AlertDirection::Above),
                target_toman: r.get(3)?,
                cooldown_sec: r.get(4)?,
                last_fired_unix: r.get(5)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

fn refresh_watermarks(conn: &Connection, watermarks: &StdRwLock<Vec<AlertWatermark>>) {
    if let Ok(fresh) = load_active_watermarks(conn)
        && let Ok(mut guard) = watermarks.write()
    {
        *guard = fresh;
    }
}

fn writer_loop(
    mut conn: Connection,
    mut rx: mpsc::Receiver<DbCmd>,
    watermarks: &StdRwLock<Vec<AlertWatermark>>,
) {
    while let Some(cmd) = rx.blocking_recv() {
        match cmd {
            DbCmd::Ping(reply) => {
                let res = conn
                    .query_row("SELECT 1", [], |r| r.get::<_, i64>(0))
                    .map(|_| ())
                    .map_err(StorageError::from);
                let _ = reply.send(res);
            }
            DbCmd::LoadConfig(reply) => {
                let _ = reply.send(db_load_or_seed_config(&mut conn));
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
            DbCmd::RollbackConfig {
                actor,
                target_version,
                reply,
            } => {
                let _ = reply.send(db_rollback_config(&mut conn, &actor, target_version));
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
            DbCmd::GetAlert { id, reply } => {
                let _ = reply.send(db_get_alert(&conn, id));
            }
            DbCmd::CreateAlert {
                req,
                validated_webhook,
                reply,
            } => {
                let res = db_create_alert(&conn, &req, validated_webhook);
                if res.is_ok() {
                    refresh_watermarks(&conn, watermarks);
                }
                let _ = reply.send(res);
            }
            DbCmd::DeleteAlert { id, reply } => {
                let res = db_delete_alert(&conn, id);
                if matches!(res, Ok(true)) {
                    refresh_watermarks(&conn, watermarks);
                }
                let _ = reply.send(res);
            }
            DbCmd::EvaluateAlerts {
                stats,
                asset_prices,
                now_unix,
                reply,
            } => {
                let res = db_evaluate_alerts(&mut conn, stats.as_ref(), &asset_prices, now_unix);
                if matches!(res, Ok(ref fired) if !fired.is_empty()) {
                    refresh_watermarks(&conn, watermarks);
                }
                let _ = reply.send(res);
            }
            DbCmd::PruneAndCheckpoint {
                retention_days,
                reply,
            } => {
                let _ = reply.send(db_prune_and_checkpoint(&mut conn, retention_days));
            }
            DbCmd::Shutdown(reply) => {
                run_wal_checkpoint(&conn);
                let _ = reply.send(());
                break;
            }
        }
    }
}

fn run_wal_checkpoint(conn: &Connection) {
    match conn.query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |r| {
        Ok((
            r.get::<_, i64>(0)?,
            r.get::<_, i64>(1)?,
            r.get::<_, i64>(2)?,
        ))
    }) {
        Ok((busy, log, checkpointed)) => {
            info!(busy, log, checkpointed, "SQLite WAL checkpoint complete");
        }
        Err(err) => {
            warn!(error = %err, "SQLite WAL checkpoint returned error");
        }
    }
}

fn db_load_or_seed_config(conn: &mut Connection) -> Result<RuntimeConfig, StorageError> {
    let latest: Option<(i64, String)> = conn
        .query_row(
            "SELECT version, config_json FROM runtime_config ORDER BY version DESC LIMIT 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    if let Some((db_ver, json)) = latest {
        let mut parsed: RuntimeConfig =
            serde_json::from_str::<RuntimeConfig>(&json)?.migrate_from_persisted();
        let db_ver_u64 = db_ver.max(0) as u64;
        if parsed.validate().is_ok() {
            if parsed.version < db_ver_u64 {
                parsed.version = db_ver_u64;
            }
            Ok(parsed)
        } else {
            warn!(
                db_version = db_ver,
                "persisted runtime_config failed validation; persisting monotonic default fallback"
            );
            let def = RuntimeConfig {
                version: db_ver_u64.saturating_add(1),
                ..RuntimeConfig::default()
            };
            db_save_config(conn, def, "fallback_default", "system", "{}")
        }
    } else {
        let def = RuntimeConfig::default();
        db_save_config(conn, def, "seed_default", "system", "{}")
    }
}

fn db_save_config(
    conn: &mut Connection,
    mut config: RuntimeConfig,
    action: &str,
    actor: &str,
    patch_json: &str,
) -> Result<RuntimeConfig, StorageError> {
    let now = now_unix_secs();
    let tx = conn.transaction()?;
    let max_ver: i64 = tx.query_row(
        "SELECT COALESCE(MAX(version), 0) FROM runtime_config",
        [],
        |r| r.get(0),
    )?;
    let min_next = (max_ver.max(0) as u64).saturating_add(1);
    if config.version < min_next {
        config.version = min_next;
    }
    let cfg_json = serde_json::to_string(&config)?;
    // Strict INSERT (never INSERT OR REPLACE) with monotonic version enforcement.
    tx.execute(
        "INSERT INTO runtime_config (version, config_json, saved_at_unix) VALUES (?1, ?2, ?3)",
        params![config.version as i64, cfg_json, now],
    )?;
    tx.execute(
        "INSERT INTO config_audit (version, changed_at_unix, action, actor_fingerprint, patch_json) VALUES (?1, ?2, ?3, ?4, ?5)",
        params![config.version as i64, now, action, actor, patch_json],
    )?;
    // Keep both tables bounded to prevent disk exhaustion
    tx.execute(
        "DELETE FROM config_audit WHERE id NOT IN (SELECT id FROM config_audit ORDER BY id DESC LIMIT 10000)",
        [],
    )?;
    tx.execute(
        "DELETE FROM runtime_config WHERE version NOT IN (SELECT version FROM runtime_config ORDER BY version DESC LIMIT 1000)",
        [],
    )?;
    tx.commit()?;
    Ok(config)
}

fn db_rollback_config(
    conn: &mut Connection,
    actor: &str,
    target_version: Option<u64>,
) -> Result<RuntimeConfig, StorageError> {
    let current_ver: Option<i64> = conn
        .query_row(
            "SELECT version FROM runtime_config ORDER BY version DESC LIMIT 1",
            [],
            |r| r.get(0),
        )
        .optional()?;
    let Some(cur_ver) = current_ver else {
        return Err(StorageError::NotFound);
    };

    let target_row: Option<(i64, String)> = if let Some(tv) = target_version {
        conn.query_row(
            "SELECT version, config_json FROM runtime_config WHERE version = ?1",
            params![tv as i64],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?
    } else {
        let mut stmt = conn.prepare(
            "SELECT version, config_json FROM runtime_config ORDER BY version DESC LIMIT 2",
        )?;
        let rows: Vec<(i64, String)> = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter().nth(1)
    };

    let Some((rolled_from, json)) = target_row else {
        return Err(StorageError::NotFound);
    };

    let mut prev_cfg: RuntimeConfig =
        serde_json::from_str::<RuntimeConfig>(&json)?.migrate_from_persisted();
    prev_cfg.validate().map_err(|errs| {
        let summary = errs
            .into_iter()
            .map(|v| format!("{}: {}", v.field, v.reason))
            .collect::<Vec<_>>()
            .join("; ");
        StorageError::InvalidConfig(summary)
    })?;
    prev_cfg.version = (cur_ver.max(0) as u64).saturating_add(1);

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

    // Deterministically recompute the affected day's OHLC/avg from `samples` inside the same
    // transaction (covered by idx_samples_day; immune to duplicate or out-of-order `ts_unix`).
    let (high_t, low_t, sum_t, cnt): (i64, i64, i64, i64) = tx.query_row(
        "SELECT MAX(median_toman), MIN(median_toman), SUM(median_toman), COUNT(*)
         FROM samples WHERE day_gregorian = ?1",
        params![day_g],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    )?;
    let open_t: i64 = tx.query_row(
        "SELECT median_toman FROM samples WHERE day_gregorian = ?1 ORDER BY ts_unix ASC LIMIT 1",
        params![day_g],
        |r| r.get(0),
    )?;
    let close_t: i64 = tx.query_row(
        "SELECT median_toman FROM samples WHERE day_gregorian = ?1 ORDER BY ts_unix DESC LIMIT 1",
        params![day_g],
        |r| r.get(0),
    )?;

    tx.execute(
        "INSERT OR REPLACE INTO daily (day_gregorian, day_jalali, open_toman, high_toman, low_toman, close_toman, sum_toman, sample_count)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![day_g, day_j, open_t, high_t, low_t, close_t, sum_t, cnt],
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
        "SELECT id, label, asset, metric, direction, target_toman, one_shot, cooldown_sec, active, webhook_url, created_at_unix, last_fired_unix
         FROM alerts ORDER BY id DESC LIMIT 200",
    )?;
    let rows = stmt
        .query_map([], map_alert_row)?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

fn db_get_alert(conn: &Connection, id: i64) -> Result<Option<AlertRule>, StorageError> {
    let row = conn
        .query_row(
            "SELECT id, label, asset, metric, direction, target_toman, one_shot, cooldown_sec, active, webhook_url, created_at_unix, last_fired_unix
             FROM alerts WHERE id = ?1",
            params![id],
            map_alert_row,
        )
        .optional()?;
    Ok(row)
}

fn map_alert_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<AlertRule> {
    let asset: String = r.get(2)?;
    let metric_str: String = r.get(3)?;
    let dir_str: String = r.get(4)?;
    let created: i64 = r.get(10)?;
    Ok(AlertRule {
        id: r.get(0)?,
        label: r.get(1)?,
        asset: asset.to_ascii_uppercase(),
        metric: AlertMetric::parse(&metric_str).unwrap_or(AlertMetric::Median),
        direction: AlertDirection::parse(&dir_str).unwrap_or(AlertDirection::Above),
        target_toman: r.get(5)?,
        one_shot: r.get::<_, i64>(6)? != 0,
        cooldown_sec: r.get(7)?,
        active: r.get::<_, i64>(8)? != 0,
        webhook_url: r.get(9)?,
        created_at_unix: created,
        created_at_utc: format_rfc3339_utc(created),
        last_fired_unix: r.get(11)?,
    })
}

fn db_create_alert(
    conn: &Connection,
    req: &CreateAlertRequest,
    validated_webhook: Option<String>,
) -> Result<AlertRule, StorageError> {
    let now = now_unix_secs();
    let asset = {
        let trimmed = req.asset.trim().to_ascii_uppercase();
        if trimmed.is_empty() {
            "USDT".to_owned()
        } else {
            trimmed
        }
    };
    let label = req
        .label
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map_or_else(|| format!("{asset} Alert"), ToOwned::to_owned);
    let cooldown = req.cooldown_sec.clamp(30, 86_400);

    conn.execute(
        "INSERT INTO alerts (label, asset, metric, direction, target_toman, one_shot, cooldown_sec, active, webhook_url, created_at_unix)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 1, ?8, ?9)",
        params![
            label,
            asset,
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
        asset,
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
    stats: Option<&UsdtStats>,
    asset_prices: &HashMap<String, i64>,
    now_unix: i64,
) -> Result<Vec<TriggeredAlert>, StorageError> {
    let tx = conn.transaction()?;
    let active_rules: Vec<AlertRule> = {
        let mut stmt = tx.prepare(
            "SELECT id, label, asset, metric, direction, target_toman, one_shot, cooldown_sec, active, webhook_url, created_at_unix, last_fired_unix
             FROM alerts WHERE active = 1",
        )?;
        stmt.query_map([], map_alert_row)?
            .collect::<Result<Vec<_>, _>>()?
    };

    let mut triggered = Vec::new();
    for rule in active_rules {
        let observed = if rule.asset == "USDT" {
            stats
                .filter(|s| s.quorum_ok)
                .and_then(|s| rule.metric.extract(s))
        } else {
            asset_prices.get(&rule.asset).copied().filter(|&p| p > 0)
        };
        let Some(observed) = observed else {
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

        let next_active = i64::from(!rule.one_shot);
        tx.execute(
            "UPDATE alerts SET active = ?1, last_fired_unix = ?2 WHERE id = ?3",
            params![next_active, now_unix, rule.id],
        )?;

        triggered.push(TriggeredAlert {
            alert_id: rule.id,
            label: rule.label,
            asset: rule.asset,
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
    let cutoff_day = tehran_gregorian_day(cutoff);
    let tx = conn.transaction()?;
    let deleted_samples = tx.execute("DELETE FROM samples WHERE ts_unix < ?1", params![cutoff])?;
    let deleted_daily = tx.execute(
        "DELETE FROM daily WHERE day_gregorian < ?1",
        params![cutoff_day],
    )?;
    let deleted_alerts = tx.execute(
        "DELETE FROM alerts WHERE active = 0 AND last_fired_unix IS NOT NULL AND last_fired_unix < ?1",
        params![cutoff],
    )?;
    tx.commit()?;
    run_wal_checkpoint(conn);
    Ok(deleted_samples + deleted_daily + deleted_alerts)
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
            quorum_drift: false,
        }
    }

    #[tokio::test]
    async fn sqlite_seeds_v1_and_supports_first_patch_rollback() {
        let store = Store::open(":memory:");
        assert!(store.is_ok());
        if let Ok(store) = store {
            // Load on fresh DB seeds v1 automatically so even the FIRST patch can roll back!
            let c1 = store.load_config().await;
            assert!(c1.is_ok());
            if let Ok(c1) = c1 {
                assert_eq!(c1.version, 1);
                let mut c2 = c1.clone();
                c2.version = 2;
                c2.quality.min_trusted = 5;
                assert!(
                    store
                        .save_config(
                            c2,
                            "patch".to_owned(),
                            "test".to_owned(),
                            r#"{"min_trusted":5}"#.to_owned()
                        )
                        .await
                        .is_ok()
                );

                let rolled = store.rollback_config("test".to_owned(), None).await;
                assert!(rolled.is_ok());
                if let Ok(rc) = rolled {
                    assert_eq!(rc.quality.min_trusted, 3);
                    assert_eq!(rc.version, 3);
                }

                // Target-version rollback jumps directly to v2 without ping-pong ambiguity
                let to_v2 = store.rollback_config("test".to_owned(), Some(2)).await;
                assert!(to_v2.is_ok());
                if let Ok(rc) = to_v2 {
                    assert_eq!(rc.quality.min_trusted, 5);
                    assert_eq!(rc.version, 4);
                }
            }
            store.shutdown().await;
        }
    }

    #[tokio::test]
    async fn sqlite_one_shot_alert_fires_atomically_once() {
        let store = Store::open(":memory:");
        assert!(store.is_ok());
        if let Ok(store) = store {
            let req = CreateAlertRequest {
                label: Some("Breakout 300k".to_owned()),
                asset: "USDT".to_owned(),
                metric: AlertMetric::Median,
                direction: AlertDirection::Above,
                target_toman: 300_000,
                one_shot: true,
                cooldown_sec: 300,
                webhook_url: None,
            };
            assert!(store.create_alert(req, None).await.is_ok());

            // In-memory watermark pre-filter returns false below threshold and true at/above threshold!
            let empty_prices = HashMap::new();
            assert!(!store.any_watermark_crossed(
                Some(&sample_stats(295_000)),
                &empty_prices,
                1_796_760_000
            ));
            assert!(store.any_watermark_crossed(
                Some(&sample_stats(301_000)),
                &empty_prices,
                1_796_760_000
            ));

            let t1 = store
                .evaluate_alerts(sample_stats(301_000), 1_796_760_000)
                .await;
            assert!(t1.is_ok());
            if let Ok(fired) = t1 {
                assert_eq!(fired.len(), 1);
            }

            // Multi-asset alert (GERAM18 >= 26,000,000) fires even without USDT!
            let gold_req = CreateAlertRequest {
                label: Some("Gold 26M".to_owned()),
                asset: "GERAM18".to_owned(),
                metric: AlertMetric::Median,
                direction: AlertDirection::Above,
                target_toman: 26_000_000,
                one_shot: true,
                cooldown_sec: 300,
                webhook_url: None,
            };
            assert!(store.create_alert(gold_req, None).await.is_ok());
            let mut prices = HashMap::new();
            prices.insert("GERAM18".to_owned(), 26_500_000);
            assert!(store.any_watermark_crossed(None, &prices, 1_796_760_020));
            let g_fired = store
                .evaluate_snapshot_alerts(None, prices, 1_796_760_020)
                .await;
            assert!(g_fired.is_ok());
            if let Ok(fired) = g_fired {
                assert_eq!(fired.len(), 1);
                assert_eq!(fired[0].asset, "GERAM18");
                assert_eq!(fired[0].observed_toman, 26_500_000);
            }

            let t2 = store
                .evaluate_alerts(sample_stats(302_000), 1_796_760_010)
                .await;
            assert!(t2.is_ok());
            if let Ok(fired) = t2 {
                assert_eq!(fired.len(), 0);
            }
            store.shutdown().await;
        }
    }

    #[tokio::test]
    async fn sqlite_daily_ohlc_is_idempotent_on_duplicate_and_out_of_order_timestamps() {
        let store = Store::open(":memory:");
        assert!(store.is_ok());
        if let Ok(store) = store {
            let base = 1_796_740_000i64;
            assert!(
                store
                    .record_sample(base + 1200, sample_stats(300_000))
                    .await
                    .is_ok()
            );
            // Out-of-order earlier sample becomes true open_toman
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
            // Duplicate timestamp must NOT double-count sum_toman or sample_count!
            assert!(
                store
                    .record_sample(base + 600, sample_stats(302_000))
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
            store.shutdown().await;
        }
    }

    #[tokio::test]
    async fn sqlite_loads_and_rolls_back_golden_v020_config_json() {
        // Exact v0.2.0 schema JSON (no schema_version, missing newer sources, plus a removed legacy source).
        let golden_v020_json = r#"{
            "version": 2,
            "quality": {
                "dev_tolerance_pct": 3.2,
                "mad_multiplier": 3.5,
                "max_band_pct": 12.0,
                "max_stale_minutes": 360,
                "stale_warn_minutes": 90,
                "max_future_skew_minutes": 15,
                "max_spread_pct": 5.0,
                "min_trusted": 3,
                "blocklist": ["پول نو"],
                "allowlist": []
            },
            "sources": {
                "nobitex": { "enabled": true, "poll_interval_sec": 45, "timeout_ms": 5000 },
                "legacy_removed_exchange": { "enabled": true, "poll_interval_sec": 30, "timeout_ms": 5000 }
            },
            "storage": { "snapshot_interval_min": 20, "retention_days": 90 },
            "http": {
                "cache_max_age_sec": 15,
                "stale_while_revalidate_sec": 60,
                "max_fresh_age_sec": 180,
                "rate_limit_rpm": 120,
                "rate_limit_burst": 30,
                "max_sse_clients": 500,
                "manual_poll_cooldown_sec": 10,
                "default_currency_unit": "IRT",
                "digest_hour": 21
            }
        }"#;

        let conn_res = Connection::open_in_memory();
        assert!(conn_res.is_ok());
        if let Ok(mut conn) = conn_res {
            assert!(configure_and_migrate(&conn).is_ok());
            assert!(
                conn.execute(
                    "INSERT INTO runtime_config (version, config_json, saved_at_unix) VALUES (2, ?1, 1796760000)",
                    params![golden_v020_json],
                )
                .is_ok()
            );

            let loaded_res = db_load_or_seed_config(&mut conn);
            assert!(loaded_res.is_ok());
            if let Ok(loaded) = loaded_res {
                assert_eq!(
                    loaded.schema_version,
                    crate::config::CURRENT_CONFIG_SCHEMA_VERSION
                );
                assert!((loaded.quality.dev_tolerance_pct - 3.2).abs() < 1e-9);
                assert_eq!(loaded.sources["nobitex"].poll_interval_sec, 45);
                assert!(!loaded.sources.contains_key("legacy_removed_exchange"));
                for id in crate::domain::SourceId::ALL {
                    assert!(
                        loaded.sources.contains_key(id.as_str()),
                        "missing backfilled source {}",
                        id.as_str()
                    );
                }

                // Save v3 then verify rollback to golden v2 succeeds cleanly.
                let mut v3 = loaded.clone();
                v3.version = 3;
                v3.quality.dev_tolerance_pct = 4.0;
                assert!(db_save_config(&mut conn, v3, "patch", "test", "{}").is_ok());

                let rolled_res = db_rollback_config(&mut conn, "test", Some(2));
                assert!(rolled_res.is_ok());
                if let Ok(rolled) = rolled_res {
                    assert_eq!(rolled.version, 4);
                    assert!((rolled.quality.dev_tolerance_pct - 3.2).abs() < 1e-9);
                    assert!(!rolled.sources.contains_key("legacy_removed_exchange"));
                }
            }
        }
    }

    #[tokio::test]
    async fn sqlite_validation_fallback_bumps_version_and_rollback_rejects_invalid_history() {
        let conn_res = Connection::open_in_memory();
        assert!(conn_res.is_ok());
        let Ok(mut conn) = conn_res else {
            return;
        };
        assert!(configure_and_migrate(&conn).is_ok());

        // Seed valid v1.
        let seeded = db_load_or_seed_config(&mut conn);
        assert!(seeded.is_ok());

        // Inject an invalid v2 row (dev_tolerance_pct = 999.0 violates [0.1..=25.0]).
        let mut bad_cfg = RuntimeConfig {
            version: 2,
            ..RuntimeConfig::default()
        };
        bad_cfg.quality.dev_tolerance_pct = 999.0;
        let bad_json_res = serde_json::to_string(&bad_cfg);
        assert!(bad_json_res.is_ok());
        let Ok(bad_json) = bad_json_res else {
            return;
        };
        assert!(
            conn.execute(
                "INSERT INTO runtime_config (version, config_json, saved_at_unix) VALUES (2, ?1, 1796760000)",
                params![bad_json],
            )
            .is_ok()
        );

        // Fallback MUST bump version above db max (v3) and persist it cleanly.
        let loaded_res = db_load_or_seed_config(&mut conn);
        assert!(loaded_res.is_ok());
        let Ok(loaded) = loaded_res else {
            return;
        };
        assert_eq!(loaded.version, 3);
        assert!(loaded.validate().is_ok());

        // Subsequent save succeeds (even if caller passes a lower/colliding version).
        let mut next = loaded.clone();
        next.version = 1;
        next.quality.dev_tolerance_pct = 3.0;
        let saved_res = db_save_config(&mut conn, next, "patch", "test", "{}");
        assert!(saved_res.is_ok());
        if let Ok(saved) = saved_res {
            assert_eq!(saved.version, 4);
        }

        // Rolling back to invalid historical v2 MUST be rejected BEFORE persisting.
        let rollback_bad = db_rollback_config(&mut conn, "test", Some(2));
        assert!(
            matches!(rollback_bad, Err(StorageError::InvalidConfig(_))),
            "expected InvalidConfig error, got {rollback_bad:?}"
        );

        // Confirm DB max version stayed at 4 (invalid rollback did NOT persist).
        let max_ver: Result<i64, _> =
            conn.query_row("SELECT MAX(version) FROM runtime_config", [], |r| r.get(0));
        assert_eq!(max_ver.ok(), Some(4));
    }
}
