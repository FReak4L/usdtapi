#![forbid(unsafe_code)]
//! Production binary entrypoint for `usdtapi`.
//!
//! Hardened in v0.2.0:
//! - Binds `TcpListener` BEFORE spawning background pollers/maintenance (`CR-L4`).
//! - Delivers triggered alert webhooks via dedicated SSRF-hardened `reqwest::Client`
//!   with connect-time DNS validation and bounded concurrency (`CR-C5`, `CR-C6`).
//! - Never broadcasts private admin alerts onto the public unauthenticated SSE stream (`CR-M10`).
//! - Wires `shutdown_rx` into SSE streams and joins SQLite writer thread cleanly on exit (`CR-H2`, `CR-M13`).

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use reqwest::Client;
use tokio::sync::{Mutex, Semaphore, broadcast, watch};
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

use usdtapi::alerts::{build_webhook_client, deliver_webhook_with_retry, snapshot_asset_prices};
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
            "USDTAPI_ADMIN_API_KEY is unset; /api/v1/admin/* and /api/v1/alerts are fail-closed (403)"
        );
    }

    let store = Store::open(&env_cfg.db_path).map_err(|e| format!("sqlite init failed: {e}"))?;
    let runtime_cfg = store
        .load_config()
        .await
        .map_err(|e| format!("failed to load runtime config: {e}"))?;

    let client = build_http_client(env_cfg.upstream_proxy_url.as_deref())?;
    let webhook_client = build_webhook_client()?;

    // Bind TCP socket BEFORE spawning background pollers/maintenance so EADDRINUSE fails cleanly.
    let bind_addr = env_cfg.bind_addr;
    let listener = tokio::net::TcpListener::bind(bind_addr)
        .await
        .map_err(|e| format!("failed to bind {bind_addr}: {e}"))?;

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
    let (config_tx, config_rx) = watch::channel(Arc::new(runtime_cfg));
    let metrics = Arc::new(MetricsRegistry::new());

    let poller_handle = tokio::spawn(poller.clone().run_loop(shutdown_rx.clone()));
    let maintenance_handle = tokio::spawn(run_maintenance_loop(
        store.clone(),
        snapshot_rx.clone(),
        config_rx.clone(),
        metrics.clone(),
        webhook_client.clone(),
        env_cfg.webhook_secret.clone(),
        shutdown_rx.clone(),
    ));

    let state = AppState {
        env: Arc::new(env_cfg),
        store: store.clone(),
        poller,
        snapshot_rx,
        event_tx,
        shutdown_rx,
        config_rx,
        config_tx,
        config_write_lock: Arc::new(Mutex::new(())),
        poller_settings_tx,
        rate_limiter: Arc::new(RateLimiter::new()),
        metrics,
        webhook_client,
    };

    let router = build_router(state);
    info!(version = usdtapi::VERSION, addr = %bind_addr, "usdtapi HTTP/SSE server listening");

    axum::serve(
        listener,
        router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown_signal(shutdown_tx))
    .await
    .map_err(|e| format!("HTTP server error: {e}"))?;

    let _ = poller_handle.await;
    let _ = maintenance_handle.await;
    store.shutdown().await;
    info!("usdtapi exited cleanly");
    Ok(())
}

async fn run_maintenance_loop(
    store: Store,
    mut snapshot_rx: watch::Receiver<Arc<MarketSnapshot>>,
    config_rx: watch::Receiver<Arc<usdtapi::config::RuntimeConfig>>,
    metrics: Arc<MetricsRegistry>,
    webhook_client: Client,
    webhook_secret: Option<String>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut last_sample_unix: i64 = 0;
    let webhook_sem = Arc::new(Semaphore::new(8));
    let webhook_secret = webhook_secret.map(Arc::<str>::from);
    let mut hourly = tokio::time::interval(Duration::from_secs(3600));
    hourly.tick().await;

    loop {
        tokio::select! {
            changed = snapshot_rx.changed() => {
                if changed.is_err() {
                    break;
                }
                let snap = snapshot_rx.borrow().clone();
                let now = now_unix_secs();

                let usdt_stats = snap.usdt.as_ref().filter(|u| u.stats.quorum_ok).map(|u| &u.stats);
                if let Some(stats) = usdt_stats {
                    let interval_sec = (config_rx.borrow().storage.snapshot_interval_min as i64) * 60;
                    if now.saturating_sub(last_sample_unix) >= interval_sec {
                        if let Err(err) = store.record_sample(now, stats.clone()).await {
                            error!(error = %err, "failed to persist intraday sample");
                        } else {
                            last_sample_unix = now;
                        }
                    }
                }

                // In-memory watermark pre-filter: skip SQLite alert transaction on idle ticks.
                let asset_prices = snapshot_asset_prices(&snap);
                if store.any_watermark_crossed(usdt_stats, &asset_prices, now) {
                    match store
                        .evaluate_snapshot_alerts(usdt_stats.cloned(), asset_prices, now)
                        .await
                    {
                        Ok(fired) if !fired.is_empty() => {
                            metrics.alerts_fired_total.fetch_add(fired.len() as u64, Ordering::Relaxed);
                            for alert in fired {
                                info!(
                                    alert_id = alert.alert_id,
                                    asset = %alert.asset,
                                    metric = alert.metric.as_str(),
                                    observed = alert.observed_toman,
                                    has_webhook = alert.webhook_url.is_some(),
                                    "crossing alert fired"
                                );
                                // Private admin alerts are delivered strictly via SSRF-hardened HTTPS webhooks
                                // (never leaked onto the public unauthenticated SSE stream).
                                if alert.webhook_url.is_some() {
                                    let wc = webhook_client.clone();
                                    let m = metrics.clone();
                                    let sem = webhook_sem.clone();
                                    let sec = webhook_secret.clone();
                                    tokio::spawn(async move {
                                        let Ok(_permit) = sem.acquire_owned().await else {
                                            return;
                                        };
                                        if deliver_webhook_with_retry(
                                            &wc,
                                            &alert,
                                            sec.as_deref(),
                                            "usdtapi.alert.triggered",
                                            3,
                                        )
                                        .await
                                        {
                                            m.webhooks_delivered_total.fetch_add(1, Ordering::Relaxed);
                                        } else {
                                            m.webhooks_failed_total.fetch_add(1, Ordering::Relaxed);
                                        }
                                    });
                                }
                            }
                        }
                        Err(err) => error!(error = %err, "failed to evaluate alerts"),
                        _ => {}
                    }
                }
            }
            _ = hourly.tick() => {
                let retention_days = config_rx.borrow().storage.retention_days;
                match store.prune_and_checkpoint(retention_days).await {
                    Ok(pruned) => info!(pruned, retention_days, "hourly retention prune and WAL checkpoint complete"),
                    Err(err) => error!(error = %err, "hourly WAL checkpoint failed"),
                }
            }
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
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

    info!("shutdown signal received; draining HTTP/SSE connections");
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
