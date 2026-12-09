#![forbid(unsafe_code)]
//! Production binary entrypoint for `usdtapi`.
//!
//! Wires together:
//! - Structured `tracing` (`text` or `json`)
//! - Embedded SQLite WAL single-writer [`usdtapi::storage::Store`]
//! - Decoupled background [`usdtapi::poller::MarketPoller`]
//! - Intraday snapshot recorder, atomic crossing alert evaluator, and hourly WAL checkpoint loop
//! - Axum 0.8 HTTP + SSE listener with graceful `SIGINT`/`SIGTERM` shutdown

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio::sync::{RwLock, broadcast, watch};
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

use usdtapi::api::AppState;
use usdtapi::api::metrics::MetricsRegistry;
use usdtapi::api::ratelimit::RateLimiter;
use usdtapi::api::router::build_router;
use usdtapi::config::EnvConfig;
use usdtapi::domain::MarketSnapshot;
use usdtapi::jalali::now_unix_secs;
use usdtapi::poller::{MarketPoller, MarketStreamEvent};
use usdtapi::sources::build_http_client;
use usdtapi::storage::Store;

#[tokio::main]
async fn main() {
    if let Err(err) = run().await {
        eprintln!("usdtapi fatal startup error: {err}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), String> {
    let env_cfg = EnvConfig::from_env()?;
    init_tracing(&env_cfg.log_format);

    if env_cfg.admin_api_key.is_none() {
        warn!(
            "USDTAPI_ADMIN_API_KEY is unset or < 32 bytes; /api/v1/admin/* and /api/v1/alerts are fail-closed (403)"
        );
    }

    let store = Store::open(&env_cfg.db_path).map_err(|e| format!("sqlite init failed: {e}"))?;
    let runtime_cfg = store
        .load_config()
        .await
        .map_err(|e| format!("failed to load runtime config: {e}"))?;

    let client = build_http_client(env_cfg.upstream_proxy_url.as_deref())?;

    let (snapshot_tx, snapshot_rx) =
        watch::channel(Arc::new(MarketSnapshot::empty(now_unix_secs())));
    let (event_tx, _) = broadcast::channel::<MarketStreamEvent>(128);
    let (poller_settings_tx, poller_settings_rx) =
        watch::channel(Arc::new(runtime_cfg.to_poller_settings()));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let poller = Arc::new(MarketPoller::new(
        client,
        snapshot_tx,
        event_tx.clone(),
        poller_settings_rx,
    ));
    let config_lock = Arc::new(RwLock::new(runtime_cfg));
    let metrics = Arc::new(MetricsRegistry::new());

    // Spawn decoupled background market poller
    let poller_handle = tokio::spawn(poller.clone().run_loop(shutdown_rx.clone()));

    // Spawn intraday sample recorder, atomic alert evaluator, and hourly retention/WAL checkpoint loop
    let maintenance_handle = tokio::spawn(run_maintenance_loop(
        store.clone(),
        snapshot_rx.clone(),
        config_lock.clone(),
        metrics.clone(),
        event_tx.clone(),
        shutdown_rx.clone(),
    ));

    let bind_addr = env_cfg.bind_addr;
    let state = AppState {
        env: Arc::new(env_cfg),
        store,
        poller,
        snapshot_rx,
        event_tx,
        config: config_lock,
        poller_settings_tx,
        rate_limiter: Arc::new(RateLimiter::new()),
        metrics,
    };

    let router = build_router(state);
    let listener = tokio::net::TcpListener::bind(bind_addr)
        .await
        .map_err(|e| format!("failed to bind {bind_addr}: {e}"))?;

    info!(version = usdtapi::VERSION, addr = %bind_addr, "usdtapi HTTP/SSE server listening");

    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal(shutdown_tx))
        .await
        .map_err(|e| format!("HTTP server error: {e}"))?;

    let _ = poller_handle.await;
    let _ = maintenance_handle.await;
    info!("usdtapi exited cleanly");
    Ok(())
}

async fn run_maintenance_loop(
    store: Store,
    mut snapshot_rx: watch::Receiver<Arc<MarketSnapshot>>,
    config: Arc<RwLock<usdtapi::config::RuntimeConfig>>,
    metrics: Arc<MetricsRegistry>,
    event_tx: broadcast::Sender<MarketStreamEvent>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut last_sample_unix: i64 = 0;
    let mut hourly = tokio::time::interval(Duration::from_secs(3600));
    hourly.tick().await; // skip immediate first tick

    loop {
        tokio::select! {
            changed = snapshot_rx.changed() => {
                if changed.is_err() {
                    break;
                }
                let snap = snapshot_rx.borrow().clone();
                if let Some(ref usdt) = snap.usdt
                    && usdt.stats.quorum_ok
                {
                    let now = now_unix_secs();
                    let interval_sec = (config.read().await.storage.snapshot_interval_min as i64) * 60;
                    if now.saturating_sub(last_sample_unix) >= interval_sec {
                        if let Err(err) = store.record_sample(now, usdt.stats.clone()).await {
                            error!(error = %err, "failed to persist intraday sample");
                        } else {
                            last_sample_unix = now;
                        }
                    }

                    match store.evaluate_alerts(usdt.stats.clone(), now).await {
                        Ok(fired) if !fired.is_empty() => {
                            metrics.alerts_fired_total.fetch_add(fired.len() as u64, Ordering::Relaxed);
                            for alert in fired {
                                info!(alert_id = alert.alert_id, observed = alert.observed_toman, "crossing alert fired");
                                let _ = event_tx.send(MarketStreamEvent {
                                    event: "alert_fired".to_owned(),
                                    version: snap.version,
                                    fetched_at_utc: snap.fetched_at_utc.clone(),
                                    median_toman: Some(alert.observed_toman),
                                    best_buy_toman: Some(usdt.stats.best_buy_toman),
                                    best_sell_toman: usdt.stats.best_sell_toman,
                                    trusted_count: usdt.stats.trusted_count,
                                    quorum_ok: true,
                                });
                            }
                        }
                        Err(err) => error!(error = %err, "failed to evaluate alerts"),
                        _ => {}
                    }
                }
            }
            _ = hourly.tick() => {
                let retention_days = config.read().await.storage.retention_days;
                match store.prune_and_checkpoint(retention_days).await {
                    Ok(pruned) => info!(pruned, retention_days, "hourly retention prune and WAL checkpoint complete"),
                    Err(err) => error!(error = %err, "hourly WAL checkpoint failed"),
                }
            }
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
        }
    }
}

async fn shutdown_signal(shutdown_tx: watch::Sender<bool>) {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            let _ = sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }

    info!("shutdown signal received; draining connections");
    let _ = shutdown_tx.send(true);
}

fn init_tracing(format: &str) {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("usdtapi=info,tower_http=info"));
    if format.eq_ignore_ascii_case("json") {
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .json()
            .init();
    } else {
        tracing_subscriber::fmt().with_env_filter(filter).init();
    }
}
