//! Axum 0.8 REST + SSE HTTP layer, RFC 9457 Problem Details, constant-time Auth,
//! bounded `O(1)` `RateLimiter`, and zero-crate Prometheus metrics.

pub mod auth;
pub mod error;
pub mod flex;
pub mod handlers;
pub mod metrics;
pub mod ratelimit;
pub mod router;
pub mod stream;

use std::sync::Arc;

use tokio::sync::{Mutex, broadcast, watch};

use crate::api::metrics::MetricsRegistry;
use crate::api::ratelimit::RateLimiter;
use crate::config::{EnvConfig, RuntimeConfig};
use crate::domain::MarketSnapshot;
use crate::poller::{MarketPoller, MarketStreamEvent, PollerSettings};
use crate::storage::Store;

/// Shared application state injected into Axum handlers.
#[derive(Debug, Clone)]
pub struct AppState {
    pub env: Arc<EnvConfig>,
    pub store: Store,
    pub poller: Arc<MarketPoller>,
    pub snapshot_rx: watch::Receiver<Arc<MarketSnapshot>>,
    pub event_tx: broadcast::Sender<MarketStreamEvent>,
    pub shutdown_rx: watch::Receiver<bool>,
    /// Lock-free zero-clone reader for active [`RuntimeConfig`].
    pub config_rx: watch::Receiver<Arc<RuntimeConfig>>,
    /// Publisher channel paired with [`Self::config_rx`] (mutated strictly under `config_write_lock`).
    pub config_tx: watch::Sender<Arc<RuntimeConfig>>,
    /// Serializes all Runtime Config mutations (patch/reset/rollback/source) across SQLite & RAM.
    pub config_write_lock: Arc<Mutex<()>>,
    pub poller_settings_tx: watch::Sender<Arc<PollerSettings>>,
    pub rate_limiter: Arc<RateLimiter>,
    pub metrics: Arc<MetricsRegistry>,
    /// Shared SSRF-hardened `reqwest::Client` reused across alert deliveries and `/alerts/{id}/test`.
    pub webhook_client: reqwest::Client,
}
