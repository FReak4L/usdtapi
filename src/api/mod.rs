//! Axum 0.8 REST + SSE HTTP layer, RFC 9457 Problem Details, constant-time Auth,
//! bounded `O(1)` `RateLimiter`, and zero-crate Prometheus metrics.

pub mod auth;
pub mod error;
pub mod handlers;
pub mod metrics;
pub mod ratelimit;
pub mod router;
pub mod stream;

use std::sync::Arc;

use tokio::sync::{RwLock, broadcast, watch};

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
    pub config: Arc<RwLock<RuntimeConfig>>,
    pub poller_settings_tx: watch::Sender<Arc<PollerSettings>>,
    pub rate_limiter: Arc<RateLimiter>,
    pub metrics: Arc<MetricsRegistry>,
}
