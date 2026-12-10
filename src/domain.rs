//! Core domain models with exact integer money math (`i64` Toman/Rial and
//! scaled micro-USD) and strongly typed market snapshots.

use serde::{Deserialize, Serialize};
use std::fmt;
use std::sync::Arc;

/// Exchange liquidity/execution classification used for weighted consensus and flash-volatility voting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExchangeKind {
    /// Two-sided spot limit orderbook exchange (highest consensus weight).
    Orderbook,
    /// Retail/OTC broker quoting wider spreads (reduced weight; never outvotes orderbooks).
    OtcBroker,
    /// Multi-exchange secondary aggregator (Tier-2 HTML/API enrichment).
    Aggregator,
    /// Non-USDT market data feed (crypto, gold, coins, fiat).
    MarketFeed,
}

impl ExchangeKind {
    /// Consensus weight assigned to quotes from this exchange class.
    pub const fn base_weight(self) -> u16 {
        match self {
            Self::Orderbook => 100,
            Self::OtcBroker => 40,
            Self::Aggregator => 25,
            Self::MarketFeed => 0,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Orderbook => "orderbook",
            Self::OtcBroker => "otc_broker",
            Self::Aggregator => "aggregator",
            Self::MarketFeed => "market_feed",
        }
    }
}

/// Declarative compile-time specification for every built-in upstream connector.
///
/// Single source of truth for URLs (SSRF-safe compile-time allowlist), tiers,
/// consensus weights, poll defaults/floors, timeouts, and body byte limits.
#[derive(Debug, Clone, Copy)]
pub struct SourceSpec {
    pub id: SourceId,
    pub slug: &'static str,
    pub display_name: &'static str,
    pub tier: SourceTier,
    pub kind: ExchangeKind,
    pub api_url: &'static str,
    pub reference_url: &'static str,
    pub default_poll_sec: u64,
    pub min_poll_sec: u64,
    pub default_timeout_ms: u64,
    pub max_bytes: usize,
    pub supports_etag: bool,
    pub has_upstream_timestamp: bool,
}

/// Canonical declarative registry of all built-in upstream sources.
///
/// Order MUST match `SourceId as usize` (enforced by unit test `source_specs_index_invariant`).
pub const SOURCE_SPECS: &[SourceSpec] = &[
    SourceSpec {
        id: SourceId::Nobitex,
        slug: "nobitex",
        display_name: "نوبیتکس",
        tier: SourceTier::Tier1Direct,
        kind: ExchangeKind::Orderbook,
        api_url: "https://apiv2.nobitex.ir/market/stats?srcCurrency=usdt&dstCurrency=rls",
        reference_url: "https://nobitex.ir/usdt/",
        default_poll_sec: 30,
        min_poll_sec: 15,
        default_timeout_ms: 6_000,
        max_bytes: 2 * 1024 * 1024,
        supports_etag: false,
        has_upstream_timestamp: false,
    },
    SourceSpec {
        id: SourceId::Wallex,
        slug: "wallex",
        display_name: "والکس",
        tier: SourceTier::Tier1Direct,
        kind: ExchangeKind::Orderbook,
        api_url: "https://api.wallex.ir/v1/markets",
        reference_url: "https://wallex.ir/markets/usdt",
        default_poll_sec: 30,
        min_poll_sec: 15,
        default_timeout_ms: 6_000,
        max_bytes: 2 * 1024 * 1024,
        supports_etag: false,
        has_upstream_timestamp: false,
    },
    SourceSpec {
        id: SourceId::Bitpin,
        slug: "bitpin",
        display_name: "بیت‌پین",
        tier: SourceTier::Tier1Direct,
        kind: ExchangeKind::Orderbook,
        api_url: "https://api.bitpin.ir/api/v1/mth/orderbook/USDT_IRT/",
        reference_url: "https://bitpin.ir/coin/USDT/",
        default_poll_sec: 30,
        min_poll_sec: 15,
        default_timeout_ms: 6_000,
        max_bytes: 2 * 1024 * 1024,
        supports_etag: false,
        has_upstream_timestamp: false,
    },
    SourceSpec {
        id: SourceId::Ompfinex,
        slug: "ompfinex",
        display_name: "اوام‌پی فینکس",
        tier: SourceTier::Tier1Direct,
        kind: ExchangeKind::Orderbook,
        api_url: "https://api.ompfinex.com/v1/orderbook",
        reference_url: "https://ompfinex.com/markets/usdt-irr",
        default_poll_sec: 30,
        min_poll_sec: 15,
        default_timeout_ms: 6_000,
        max_bytes: 2 * 1024 * 1024,
        supports_etag: false,
        has_upstream_timestamp: false,
    },
    SourceSpec {
        id: SourceId::Tabdeal,
        slug: "tabdeal",
        display_name: "تبدیل",
        tier: SourceTier::Tier1Direct,
        kind: ExchangeKind::Orderbook,
        api_url: "https://api1.tabdeal.org/api/v1/depth?symbol=USDTIRT",
        reference_url: "https://tabdeal.org/buy-usdt",
        default_poll_sec: 30,
        min_poll_sec: 15,
        default_timeout_ms: 6_000,
        max_bytes: 2 * 1024 * 1024,
        supports_etag: false,
        has_upstream_timestamp: false,
    },
    SourceSpec {
        id: SourceId::Exir,
        slug: "exir",
        display_name: "اکسیر",
        tier: SourceTier::Tier1Direct,
        kind: ExchangeKind::Orderbook,
        api_url: "https://api.exir.io/v2/orderbooks?symbol=usdt-irt",
        reference_url: "https://exir.io/markets/usdt-irt",
        default_poll_sec: 30,
        min_poll_sec: 15,
        default_timeout_ms: 6_000,
        max_bytes: 2 * 1024 * 1024,
        supports_etag: false,
        has_upstream_timestamp: true,
    },
    SourceSpec {
        id: SourceId::Bit24,
        slug: "bit24",
        display_name: "بیت۲۴",
        tier: SourceTier::Tier1Direct,
        kind: ExchangeKind::Orderbook,
        api_url: "https://pro.bit24.cash/api/v3/markets/USDT-IRT/order-books",
        reference_url: "https://bit24.cash/markets/usdt",
        default_poll_sec: 30,
        min_poll_sec: 15,
        default_timeout_ms: 6_000,
        max_bytes: 2 * 1024 * 1024,
        supports_etag: false,
        has_upstream_timestamp: false,
    },
    SourceSpec {
        id: SourceId::Tetherland,
        slug: "tetherland",
        display_name: "تترلند",
        tier: SourceTier::Tier1Direct,
        kind: ExchangeKind::OtcBroker,
        api_url: "https://api.tetherland.ir/currencies",
        reference_url: "https://tetherland.com/",
        default_poll_sec: 45,
        min_poll_sec: 15,
        default_timeout_ms: 6_000,
        max_bytes: 2 * 1024 * 1024,
        supports_etag: false,
        has_upstream_timestamp: false,
    },
    SourceSpec {
        id: SourceId::Abantether,
        slug: "abantether",
        display_name: "آبان‌تتر",
        tier: SourceTier::Tier1Direct,
        kind: ExchangeKind::OtcBroker,
        api_url: "https://api.abantether.ir/api/v2/manager/coins",
        reference_url: "https://abantether.com/",
        default_poll_sec: 45,
        min_poll_sec: 15,
        default_timeout_ms: 6_000,
        max_bytes: 2 * 1024 * 1024,
        supports_etag: false,
        has_upstream_timestamp: false,
    },
    SourceSpec {
        id: SourceId::Okex,
        slug: "okex",
        display_name: "اوکی‌اکسچنج",
        tier: SourceTier::Tier1Direct,
        kind: ExchangeKind::OtcBroker,
        api_url: "https://azapi.ok-ex.io/api/v1/asset/otc/tickers",
        reference_url: "https://ok-ex.io/",
        default_poll_sec: 45,
        min_poll_sec: 15,
        default_timeout_ms: 6_000,
        max_bytes: 2 * 1024 * 1024,
        supports_etag: false,
        has_upstream_timestamp: false,
    },
    SourceSpec {
        id: SourceId::Sarmayex,
        slug: "sarmayex",
        display_name: "سرمایکس",
        tier: SourceTier::Tier1Direct,
        kind: ExchangeKind::OtcBroker,
        api_url: "https://api.sarmayex.com/api/v1/public/currencies",
        reference_url: "https://sarmayex.com/",
        default_poll_sec: 60,
        min_poll_sec: 30,
        default_timeout_ms: 6_000,
        max_bytes: 2 * 1024 * 1024,
        supports_etag: false,
        has_upstream_timestamp: true,
    },
    SourceSpec {
        id: SourceId::TgjuUsdt,
        slug: "tgju_usdt",
        display_name: "TGJU USDT",
        tier: SourceTier::Tier2Aggregator,
        kind: ExchangeKind::Aggregator,
        api_url: "https://www.tgju.org/crypto/exchanges/local/asset/usdt",
        reference_url: "https://www.tgju.org/profile/crypto-tether-irr",
        default_poll_sec: 120,
        min_poll_sec: 30,
        default_timeout_ms: 15_000,
        max_bytes: 2 * 1024 * 1024,
        supports_etag: false,
        has_upstream_timestamp: true,
    },
    SourceSpec {
        id: SourceId::TgjuMarket,
        slug: "tgju_market",
        display_name: "TGJU Markets",
        tier: SourceTier::MarketFeed,
        kind: ExchangeKind::MarketFeed,
        api_url: "https://call.tgju.org/ajax.json",
        reference_url: "https://www.tgju.org/",
        default_poll_sec: 120,
        min_poll_sec: 30,
        default_timeout_ms: 15_000,
        max_bytes: 2 * 1024 * 1024,
        supports_etag: true,
        has_upstream_timestamp: true,
    },
    SourceSpec {
        id: SourceId::BinanceVision,
        slug: "binance_vision",
        display_name: "Binance Vision",
        tier: SourceTier::MarketFeed,
        kind: ExchangeKind::MarketFeed,
        api_url: "https://data-api.binance.vision/api/v3/ticker/24hr",
        reference_url: "https://data-api.binance.vision/",
        default_poll_sec: 60,
        min_poll_sec: 15,
        default_timeout_ms: 6_000,
        max_bytes: 2 * 1024 * 1024,
        supports_etag: false,
        has_upstream_timestamp: true,
    },
];

/// Identifier for built-in, compile-time allowlisted upstream sources.
///
/// Arbitrary runtime URLs are intentionally forbidden to eliminate SSRF.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceId {
    Nobitex = 0,
    Wallex = 1,
    Bitpin = 2,
    Ompfinex = 3,
    Tabdeal = 4,
    Exir = 5,
    Bit24 = 6,
    Tetherland = 7,
    Abantether = 8,
    Okex = 9,
    Sarmayex = 10,
    TgjuUsdt = 11,
    TgjuMarket = 12,
    BinanceVision = 13,
}

impl SourceId {
    /// All built-in source IDs in deterministic display order.
    pub const ALL: [Self; 14] = [
        Self::Nobitex,
        Self::Wallex,
        Self::Bitpin,
        Self::Ompfinex,
        Self::Tabdeal,
        Self::Exir,
        Self::Bit24,
        Self::Tetherland,
        Self::Abantether,
        Self::Okex,
        Self::Sarmayex,
        Self::TgjuUsdt,
        Self::TgjuMarket,
        Self::BinanceVision,
    ];

    /// O(1) lookup of the compile-time [`SourceSpec`] descriptor.
    pub const fn spec(self) -> &'static SourceSpec {
        &SOURCE_SPECS[self as usize]
    }

    /// Machine-readable string identifier.
    pub const fn as_str(self) -> &'static str {
        self.spec().slug
    }

    /// Parse a source ID from a URL path segment or config key.
    pub fn parse(s: &str) -> Option<Self> {
        SOURCE_SPECS
            .iter()
            .find(|spec| spec.slug == s)
            .map(|spec| spec.id)
    }

    /// Architectural tier for quorum prioritization and deduplication.
    pub const fn tier(self) -> SourceTier {
        self.spec().tier
    }

    /// Exchange liquidity/execution classification.
    pub const fn kind(self) -> ExchangeKind {
        self.spec().kind
    }

    /// Default poll interval in seconds.
    pub const fn default_poll_sec(self) -> u64 {
        self.spec().default_poll_sec
    }

    /// Minimum allowed poll interval in seconds (rate-limit safety floor).
    pub const fn min_poll_sec(self) -> u64 {
        self.spec().min_poll_sec
    }

    /// Default HTTP timeout in milliseconds.
    pub const fn default_timeout_ms(self) -> u64 {
        self.spec().default_timeout_ms
    }

    /// Whether this source contributes USDT/IRT exchange quotes.
    pub const fn is_usdt_source(self) -> bool {
        matches!(
            self.spec().tier,
            SourceTier::Tier1Direct | SourceTier::Tier2Aggregator
        )
    }
}

impl fmt::Display for SourceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Source reliability tier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceTier {
    Tier1Direct,
    Tier2Aggregator,
    MarketFeed,
}

/// Raw quote collected from a single upstream connector before quality filtering.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RawExchangeQuote {
    /// Canonical lowercase exchange slug (`nobitex`, `wallex`, ...).
    pub slug: String,
    /// Human-readable display name (Persian or English).
    pub name: String,
    /// Source connector that produced this quote.
    pub source: SourceId,
    /// Source tier (`tier1_direct` vs `tier2_aggregator`).
    pub tier: SourceTier,
    /// Exchange sell price (= user BUY price) in Tomans (`i64`, 0 if missing).
    pub ask_toman: i64,
    /// Exchange buy price (= user SELL price) in Tomans (`i64`, 0 if missing).
    pub bid_toman: i64,
    /// 24h high in Tomans (optional).
    pub high_toman: Option<i64>,
    /// 24h low in Tomans (optional).
    pub low_toman: Option<i64>,
    /// 24h percentage change (optional).
    pub change_24h_pct: Option<f64>,
    /// Quote timestamp in Unix UTC seconds (`None` if upstream omitted time).
    pub quoted_at_unix: Option<i64>,
    /// Reference URL for this exchange quote.
    pub url: String,
}

/// Non-fatal diagnostic flags attached to trusted quotes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuoteFlag {
    UnitRescaledAsk,
    UnitRescaledBid,
    FutureSkewClamped,
    Delayed,
    BadBidDropped,
    Allowlisted,
    FrozenWarning,
    ZeroSpread,
    OutOf24hRange,
    PhantomBidDropped,
    OtcWeighted,
}

/// Machine-readable reason why an exchange quote was excluded from the trusted pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ExclusionReason {
    Blocked,
    NoQuote,
    Stale,
    Outlier,
    FrozenQuote,
    VelocitySpike,
}

/// Per-validator execution telemetry emitted in [`UsdtSnapshot`] and `/metrics`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidatorStageStats {
    pub id: String,
    pub phase: String,
    pub inspected: usize,
    pub passed: usize,
    pub flagged: usize,
    pub rejected: usize,
}

/// Net-of-fee cross-exchange USDT/IRT arbitrage opportunity detected across trusted books.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ArbitrageOpportunity {
    pub buy_slug: String,
    pub buy_exchange: String,
    pub buy_ask_toman: i64,
    pub sell_slug: String,
    pub sell_exchange: String,
    pub sell_bid_toman: i64,
    pub gross_spread_toman: i64,
    pub gross_bps: f64,
    pub net_bps: f64,
    pub assumed_fee_bps: f64,
}

const fn default_exchange_kind() -> ExchangeKind {
    ExchangeKind::Orderbook
}

const fn default_trust_score() -> f64 {
    85.0
}

/// Validated, trusted exchange quote ready for public API responses.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TrustedExchange {
    pub slug: String,
    pub name: String,
    pub source: SourceId,
    pub tier: SourceTier,
    #[serde(default = "default_exchange_kind")]
    pub exchange_kind: ExchangeKind,
    #[serde(default = "default_trust_score")]
    pub trust_score: f64,
    pub ask_toman: i64,
    pub ask_rial: i64,
    pub bid_toman: Option<i64>,
    pub bid_rial: Option<i64>,
    pub spread_toman: Option<i64>,
    pub spread_pct: Option<f64>,
    pub high_toman: Option<i64>,
    pub low_toman: Option<i64>,
    pub change_24h_pct: Option<f64>,
    /// Signed percentage deviation from the trusted median: `(ask - M) / M * 100`.
    pub dev_pct: f64,
    /// Symmetric logarithmic deviation in basis points: `10_000 * ln(ask / M)`.
    pub log_dev_bps: f64,
    /// Modified Z-score: `0.67448975 * (ask - M) / MAD`.
    pub modified_z_score: f64,
    /// Age of the quote in minutes relative to snapshot timestamp.
    pub stale_minutes: i64,
    pub quoted_at_utc: Option<String>,
    pub quoted_at_jalali: Option<String>,
    pub flags: Vec<QuoteFlag>,
    pub url: String,
}

/// Transparent record of an excluded exchange quote.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExcludedExchange {
    pub slug: String,
    pub name: String,
    pub source: SourceId,
    pub raw_ask_toman: i64,
    pub raw_bid_toman: i64,
    pub reason: ExclusionReason,
    pub detail: String,
    pub stale_minutes: Option<i64>,
    pub dev_pct: Option<f64>,
    pub modified_z_score: Option<f64>,
}

/// Exchange whose `ask` passed quality checks but whose `bid` was rejected as corrupted.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BadBidExchange {
    pub slug: String,
    pub name: String,
    pub source: SourceId,
    pub ask_toman: i64,
    pub raw_bid_toman: i64,
    pub spread_pct: f64,
    pub detail: String,
}

/// Quorum health tier computed by the quality engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuorumTier {
    /// Both Tier-1 direct and Tier-2 aggregator quotes contributed to quorum.
    Full,
    /// Quorum met via fresh Tier-1 direct Iranian exchanges (even if TGJU is stale/frozen).
    Tier1Only,
    /// Quorum met exclusively via Tier-2 aggregator quotes (no Tier-1 direct online).
    Tier2Only,
    /// Fewer than `min_trusted` healthy exchanges available.
    Degraded,
}

impl QuorumTier {
    pub const fn as_header_str(self) -> &'static str {
        match self {
            Self::Full => "ok",
            Self::Tier1Only | Self::Tier2Only => "partial",
            Self::Degraded => "degraded",
        }
    }
}

/// Aggregate statistical summary of the trusted USDT/IRT market.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UsdtStats {
    pub quorum_ok: bool,
    pub quorum_tier: QuorumTier,
    pub volatile: bool,
    pub trusted_count: usize,
    pub tier1_count: usize,
    pub tier2_count: usize,
    pub excluded_count: usize,
    pub bad_bid_count: usize,
    pub delayed_count: usize,
    pub min_trusted_required: usize,
    pub median_toman: i64,
    pub median_rial: i64,
    pub avg_toman: i64,
    pub min_ask_toman: i64,
    pub max_ask_toman: i64,
    /// Lowest exchange `ask` = cheapest price for a user to BUY USDT.
    pub best_buy_toman: i64,
    pub best_buy_exchange: String,
    /// Highest valid exchange `bid` = best price for a user to SELL USDT.
    pub best_sell_toman: Option<i64>,
    pub best_sell_exchange: Option<String>,
    /// Market spread between `best_buy` and `best_sell` (`best_buy - best_sell`).
    pub spread_toman: Option<i64>,
    pub spread_pct: Option<f64>,
    /// Median Absolute Deviation in percent of median.
    pub mad_pct: f64,
    /// Effective outlier acceptance band in percent after floor & ceiling clamping.
    pub band_pct: f64,
    /// Root-mean-square logarithmic price dispersion across trusted quotes in basis points.
    pub log_dispersion_bps: f64,
    /// True when median jumped `> 100 bps` solely from exchange membership churn (surviving peers flat).
    #[serde(default)]
    pub quorum_drift: bool,
}

/// Complete filtered USDT market snapshot.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UsdtSnapshot {
    pub fetched_at_unix: i64,
    pub fetched_at_utc: String,
    pub fetched_at_jalali: String,
    pub stats: UsdtStats,
    pub trusted: Vec<TrustedExchange>,
    pub excluded: Vec<ExcludedExchange>,
    pub bad_bids: Vec<BadBidExchange>,
    #[serde(default)]
    pub validators: Vec<ValidatorStageStats>,
    #[serde(default)]
    pub arbitrage: Vec<ArbitrageOpportunity>,
}

/// Single cryptocurrency market item (USD from Binance Vision + IRT via USDT median).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CryptoAsset {
    pub symbol: String,
    pub name: String,
    pub name_fa: String,
    /// Exact micro-USD (`usd * 1_000_000`) to avoid binary float accumulation drift.
    pub price_micro_usd: i64,
    pub price_usd: f64,
    pub price_toman: i64,
    pub price_rial: i64,
    pub change_24h_pct: f64,
    pub high_24h_usd: f64,
    pub low_24h_usd: f64,
}

const fn default_unit_multiplier() -> u32 {
    1
}

/// Gold, coin, or fiat currency asset from `call.tgju.org/ajax.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TgjuAsset {
    pub key: String,
    pub symbol: String,
    pub name_en: String,
    pub name_fa: String,
    pub category: AssetCategory,
    /// Exact Toman integer price normalized to 1 unit (for Iranian assets).
    pub price_toman: Option<i64>,
    /// Exact micro-Toman (`toman * 1_000_000`) preserving sub-Toman precision (`JPY`, `IQD`, `KRW`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price_micro_toman: Option<i64>,
    pub price_rial: Option<i64>,
    pub price_usd: Option<f64>,
    /// Raw upstream lot multiplier (`100` for TGJU `price_jpy`, `1` for all other keys).
    #[serde(default = "default_unit_multiplier")]
    pub unit_multiplier: u32,
    pub change_val: i64,
    pub change_pct: f64,
    pub updated_time: String,
}

/// Asset classification for market endpoints and converter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AssetCategory {
    Gold,
    Coin,
    Fiat,
}

/// Data freshness indicator surfaced in API metadata and `X-Data-Freshness`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DataFreshness {
    Fresh,
    Stale,
    Degraded,
}

impl DataFreshness {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Fresh => "fresh",
            Self::Stale => "stale",
            Self::Degraded => "degraded",
        }
    }

    /// Combine two freshness states, preserving the more severe degradation
    /// (`Degraded` > `Stale` > `Fresh`).
    #[must_use]
    pub const fn combine(self, other: Self) -> Self {
        match (self, other) {
            (Self::Degraded, _) | (_, Self::Degraded) => Self::Degraded,
            (Self::Stale, _) | (_, Self::Stale) => Self::Stale,
            (Self::Fresh, Self::Fresh) => Self::Fresh,
        }
    }
}

/// Runtime health status for a single upstream source connector.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SourceHealth {
    pub id: SourceId,
    pub tier: SourceTier,
    pub enabled: bool,
    pub poll_interval_sec: u64,
    pub timeout_ms: u64,
    pub circuit_state: CircuitState,
    pub consecutive_failures: u32,
    pub last_success_unix: Option<i64>,
    pub last_success_utc: Option<String>,
    pub last_error: Option<String>,
    pub last_latency_ms: Option<u64>,
    pub last_quote_count: usize,
    pub etag_hits: u64,
    pub next_retry_unix: Option<i64>,
}

/// Per-source circuit breaker state machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CircuitState {
    Closed,
    Open,
    HalfOpen,
}

/// Domain partition for `ETag` scoping so unrelated polls never bust client caches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotDomain {
    All,
    Usdt,
    Crypto,
    Tgju,
}

/// Immutable unified market snapshot published via `tokio::sync::watch`.
///
/// Public HTTP handlers read `Arc<MarketSnapshot>` in O(1) without ever
/// blocking on upstream network I/O or SQLite locks, and sub-slices use `Arc<[T]>`
/// so each poll tick avoids deep-cloning unchanged market domains.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MarketSnapshot {
    pub version: u64,
    #[serde(default)]
    pub usdt_version: u64,
    #[serde(default)]
    pub crypto_version: u64,
    #[serde(default)]
    pub tgju_version: u64,
    pub fetched_at_unix: i64,
    pub fetched_at_utc: String,
    pub fetched_at_jalali: String,
    /// Last Unix timestamp when `tgju_market` (`call.tgju.org/ajax.json`) returned 200 or 304.
    #[serde(default)]
    pub tgju_fetched_at_unix: Option<i64>,
    /// Last Unix timestamp when `binance_vision` completed a clean full fetch.
    #[serde(default)]
    pub crypto_fetched_at_unix: Option<i64>,
    pub usdt: Option<Arc<UsdtSnapshot>>,
    pub crypto: Arc<[CryptoAsset]>,
    pub gold: Arc<[TgjuAsset]>,
    pub fiat: Arc<[TgjuAsset]>,
    pub sources: Arc<[SourceHealth]>,
}

impl MarketSnapshot {
    /// Initial empty snapshot before the first successful poll completes.
    pub fn empty(now_unix: i64) -> Self {
        Self {
            version: 0,
            usdt_version: 0,
            crypto_version: 0,
            tgju_version: 0,
            fetched_at_unix: now_unix,
            fetched_at_utc: crate::jalali::format_rfc3339_utc(now_unix),
            fetched_at_jalali: crate::jalali::format_jalali_tehran(now_unix),
            tgju_fetched_at_unix: None,
            crypto_fetched_at_unix: None,
            usdt: None,
            crypto: Arc::from([]),
            gold: Arc::from([]),
            fiat: Arc::from([]),
            sources: Arc::from([]),
        }
    }

    fn source_health(&self, id: SourceId) -> Option<&SourceHealth> {
        self.sources.iter().find(|s| s.id == id)
    }

    /// Return the effective last-verified Unix timestamp for the requested [`SnapshotDomain`].
    ///
    /// For [`SnapshotDomain::All`], returns the oldest active domain timestamp so unified
    /// market views never mask a stale upstream feed behind a fresher one.
    pub fn domain_fetched_at_unix(&self, domain: SnapshotDomain) -> Option<i64> {
        match domain {
            SnapshotDomain::Usdt => self.usdt.as_ref().map(|u| u.fetched_at_unix),
            SnapshotDomain::Tgju => self.tgju_fetched_at_unix.or_else(|| {
                self.source_health(SourceId::TgjuMarket)
                    .and_then(|s| s.last_success_unix)
            }),
            SnapshotDomain::Crypto => self.crypto_fetched_at_unix.or_else(|| {
                self.source_health(SourceId::BinanceVision)
                    .and_then(|s| s.last_success_unix)
            }),
            SnapshotDomain::All => {
                let usdt_ts = self.domain_fetched_at_unix(SnapshotDomain::Usdt);
                let tgju_ts = if !self.gold.is_empty()
                    || !self.fiat.is_empty()
                    || self.tgju_fetched_at_unix.is_some()
                {
                    self.domain_fetched_at_unix(SnapshotDomain::Tgju)
                } else {
                    None
                };
                let crypto_ts = if !self.crypto.is_empty() || self.crypto_fetched_at_unix.is_some()
                {
                    self.domain_fetched_at_unix(SnapshotDomain::Crypto)
                } else {
                    None
                };
                [usdt_ts, tgju_ts, crypto_ts].into_iter().flatten().min()
            }
        }
    }

    /// Compute current USDT data freshness given `now_unix` and stale threshold seconds.
    pub fn freshness(&self, now_unix: i64, max_fresh_age_sec: i64) -> DataFreshness {
        self.domain_freshness(SnapshotDomain::Usdt, now_unix, max_fresh_age_sec)
    }

    /// Compute domain-scoped data freshness so TGJU (Gold/Fiat) and Crypto staleness
    /// degrades independently of USDT polling.
    pub fn domain_freshness(
        &self,
        domain: SnapshotDomain,
        now_unix: i64,
        max_fresh_age_sec: i64,
    ) -> DataFreshness {
        match domain {
            SnapshotDomain::Usdt => {
                let Some(ref usdt) = self.usdt else {
                    return DataFreshness::Degraded;
                };
                if !usdt.stats.quorum_ok {
                    return DataFreshness::Degraded;
                }
                if now_unix.saturating_sub(usdt.fetched_at_unix) > max_fresh_age_sec {
                    DataFreshness::Stale
                } else {
                    DataFreshness::Fresh
                }
            }
            SnapshotDomain::Tgju => {
                if self.gold.is_empty() && self.fiat.is_empty() {
                    return DataFreshness::Degraded;
                }
                let Some(ts) = self.domain_fetched_at_unix(SnapshotDomain::Tgju) else {
                    return DataFreshness::Degraded;
                };
                if now_unix.saturating_sub(ts) > max_fresh_age_sec {
                    DataFreshness::Stale
                } else {
                    DataFreshness::Fresh
                }
            }
            SnapshotDomain::Crypto => {
                if self.crypto.is_empty() {
                    return DataFreshness::Degraded;
                }
                let Some(ts) = self.domain_fetched_at_unix(SnapshotDomain::Crypto) else {
                    return DataFreshness::Degraded;
                };
                if now_unix.saturating_sub(ts) > max_fresh_age_sec {
                    DataFreshness::Stale
                } else {
                    DataFreshness::Fresh
                }
            }
            SnapshotDomain::All => {
                let mut worst =
                    self.domain_freshness(SnapshotDomain::Usdt, now_unix, max_fresh_age_sec);
                if !self.gold.is_empty()
                    || !self.fiat.is_empty()
                    || self.tgju_fetched_at_unix.is_some()
                {
                    worst = worst.combine(self.domain_freshness(
                        SnapshotDomain::Tgju,
                        now_unix,
                        max_fresh_age_sec,
                    ));
                }
                if !self.crypto.is_empty() || self.crypto_fetched_at_unix.is_some() {
                    worst = worst.combine(self.domain_freshness(
                        SnapshotDomain::Crypto,
                        now_unix,
                        max_fresh_age_sec,
                    ));
                }
                worst
            }
        }
    }

    /// Compute domain-scoped `X-Source-Status` / `meta.source_status` string
    /// (`"ok" | "partial" | "degraded" | "unavailable"`).
    pub fn domain_source_status(&self, domain: SnapshotDomain) -> &'static str {
        const fn severity(status: &str) -> u8 {
            match status.as_bytes() {
                b"ok" => 0,
                b"partial" => 1,
                b"degraded" => 2,
                _ => 3,
            }
        }

        match domain {
            SnapshotDomain::Usdt => self
                .usdt
                .as_ref()
                .map_or("unavailable", |u| u.stats.quorum_tier.as_header_str()),
            SnapshotDomain::Tgju => {
                if self.gold.is_empty() && self.fiat.is_empty() {
                    return "unavailable";
                }
                if self.source_health(SourceId::TgjuMarket).is_some_and(|s| {
                    s.circuit_state == CircuitState::Open || s.consecutive_failures > 0
                }) || self.domain_fetched_at_unix(SnapshotDomain::Tgju).is_none()
                {
                    "degraded"
                } else {
                    "ok"
                }
            }
            SnapshotDomain::Crypto => {
                if self.crypto.is_empty() {
                    return "unavailable";
                }
                match self.source_health(SourceId::BinanceVision) {
                    Some(s) if s.circuit_state == CircuitState::Open => "degraded",
                    Some(s) if s.consecutive_failures > 0 => "partial",
                    _ if self
                        .domain_fetched_at_unix(SnapshotDomain::Crypto)
                        .is_none() =>
                    {
                        "degraded"
                    }
                    _ => "ok",
                }
            }
            SnapshotDomain::All => {
                let mut worst = self.domain_source_status(SnapshotDomain::Usdt);
                if !self.gold.is_empty()
                    || !self.fiat.is_empty()
                    || self.tgju_fetched_at_unix.is_some()
                {
                    let tgju = self.domain_source_status(SnapshotDomain::Tgju);
                    if severity(tgju) > severity(worst) {
                        worst = tgju;
                    }
                }
                if !self.crypto.is_empty() || self.crypto_fetched_at_unix.is_some() {
                    let crypto = self.domain_source_status(SnapshotDomain::Crypto);
                    if severity(crypto) > severity(worst) {
                        worst = crypto;
                    }
                }
                worst
            }
        }
    }

    /// Deterministic base `ETag` derived from snapshot version and USDT median/count.
    pub fn etag(&self) -> String {
        self.domain_etag(SnapshotDomain::All)
    }

    /// Domain-scoped base `ETag` so USDT ticks do not invalidate Gold/Fiat 304 caches.
    pub fn domain_etag(&self, domain: SnapshotDomain) -> String {
        let (median, count, ts) = self
            .usdt
            .as_ref()
            .map_or((0, 0, self.fetched_at_unix), |u| {
                (
                    u.stats.median_toman,
                    u.stats.trusted_count,
                    u.fetched_at_unix,
                )
            });
        match domain {
            SnapshotDomain::All => format!(
                "\"v{}-u{}-c{}-t{}-{}-{}-{}\"",
                self.version,
                self.usdt_version,
                self.crypto_version,
                self.tgju_version,
                ts,
                median,
                count
            ),
            SnapshotDomain::Usdt => {
                format!("\"u{}-{}-{}-{}\"", self.usdt_version, ts, median, count)
            }
            SnapshotDomain::Crypto => format!(
                "\"c{}-u{}-{}-{}\"",
                self.crypto_version,
                self.usdt_version,
                self.crypto.len(),
                median
            ),
            SnapshotDomain::Tgju => format!(
                "\"t{}-{}-{}\"",
                self.tgju_version,
                self.gold.len(),
                self.fiat.len()
            ),
        }
    }
}

/// Daily OHLC + average rollup stored in SQLite.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DailyRollup {
    pub day_gregorian: String,
    pub day_jalali: String,
    pub open_toman: i64,
    pub high_toman: i64,
    pub low_toman: i64,
    pub close_toman: i64,
    pub avg_toman: i64,
    pub sample_count: i64,
}

/// Intraday price sample stored in SQLite.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PriceSample {
    pub ts_unix: i64,
    pub ts_utc: String,
    pub ts_jalali: String,
    pub median_toman: i64,
    pub best_buy_toman: i64,
    pub best_sell_toman: Option<i64>,
    pub trusted_count: i64,
    pub mad_pct: f64,
}

/// Parse a decimal USD string (e.g. `"47258.84000000"`) into exact micro-USD (`i64`)
/// without intermediate floating-point inaccuracy.
///
/// Strictly rejects scientific notation, double signs, empty dots, or trailing junk.
pub fn parse_micro_usd(raw: &str) -> Option<i64> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    let (neg, body) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };
    if body.is_empty() || body.starts_with(['+', '-']) {
        return None;
    }
    let mut parts = body.split('.');
    let whole_str = parts.next()?;
    let frac_str = parts.next().unwrap_or("");
    if parts.next().is_some() || (whole_str.is_empty() && frac_str.is_empty()) {
        return None;
    }
    if !whole_str.bytes().all(|b| b.is_ascii_digit())
        || !frac_str.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }

    let whole: i64 = if whole_str.is_empty() {
        0
    } else {
        whole_str.parse().ok()?
    };

    let mut frac_micro: i64 = 0;
    let mut scale: i64 = 100_000;
    for b in frac_str.bytes().take(6) {
        frac_micro += i64::from(b - b'0') * scale;
        scale /= 10;
    }
    // Half-up rounding on 7th decimal digit if present
    if let Some(&seventh) = frac_str.as_bytes().get(6)
        && seventh >= b'5'
    {
        frac_micro += 1;
    }

    let total = whole.checked_mul(1_000_000)?.checked_add(frac_micro)?;
    Some(if neg { total.checked_neg()? } else { total })
}

/// Overflow-safe half-up integer division by 10 for positive Rial values.
pub const fn div10_half_up(rial: i64) -> i64 {
    (rial / 10) + if (rial % 10) >= 5 { 1 } else { 0 }
}

/// Parse a numeric price string (may contain commas or decimal `.00`) in Rials into exact Toman `i64`
/// using overflow-safe half-up integer division.
pub fn parse_rial_str_to_toman(raw: &str) -> Option<i64> {
    let rial = parse_whole_int_str(raw)?;
    if rial <= 0 {
        return None;
    }
    Some(div10_half_up(rial))
}

/// Parse a numeric Toman string (may contain commas, Persian digits, or `.0000` suffix) into exact `i64`.
///
/// Strictly rejects scientific notation, multiple dots, and non-digit junk.
pub fn parse_whole_int_str(raw: &str) -> Option<i64> {
    let en = crate::jalali::to_ascii_digits(raw);
    let cleaned: String = en
        .trim()
        .chars()
        .filter(|c| *c != ',' && *c != '_' && !c.is_whitespace())
        .collect();
    if cleaned.is_empty() {
        return None;
    }
    let (neg, body) = match cleaned.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, cleaned.strip_prefix('+').unwrap_or(&cleaned)),
    };
    if body.is_empty() || body.starts_with(['+', '-']) {
        return None;
    }
    let mut parts = body.split('.');
    let integer_part = parts.next()?;
    let frac_part = parts.next();
    if parts.next().is_some() || integer_part.is_empty() {
        return None;
    }
    if !integer_part.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if let Some(frac) = frac_part
        && !frac.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }

    let mut mag: i64 = integer_part.parse().ok()?;
    if let Some(frac) = frac_part
        && let Some(&first) = frac.as_bytes().first()
        && first >= b'5'
    {
        mag = mag.checked_add(1)?;
    }
    if neg { mag.checked_neg() } else { Some(mag) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn micro_usd_parsing_is_exact() {
        assert_eq!(parse_micro_usd("47258.84000000"), Some(47_258_840_000));
        assert_eq!(parse_micro_usd("1.0000005"), Some(1_000_001));
        assert_eq!(parse_micro_usd("0.123456"), Some(123_456));
        assert_eq!(parse_micro_usd("bad"), None);
    }

    #[test]
    fn rial_to_toman_rounds_half_up() {
        assert_eq!(parse_rial_str_to_toman("2976580"), Some(297_658));
        assert_eq!(parse_rial_str_to_toman("2,985,400"), Some(298_540));
        assert_eq!(parse_rial_str_to_toman("2976585"), Some(297_659));
        assert_eq!(
            parse_whole_int_str("299066.0000000000000000"),
            Some(299_066)
        );
    }

    #[test]
    fn tgju_domain_freshness_degrades_independently_of_usdt() {
        let now = 1_796_760_000i64;
        let mut snap = MarketSnapshot::empty(now);
        snap.usdt = Some(Arc::new(UsdtSnapshot {
            fetched_at_unix: now - 5,
            fetched_at_utc: crate::jalali::format_rfc3339_utc(now - 5),
            fetched_at_jalali: crate::jalali::format_jalali_tehran(now - 5),
            stats: UsdtStats {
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
                median_toman: 298_000,
                median_rial: 2_980_000,
                avg_toman: 298_000,
                min_ask_toman: 297_500,
                max_ask_toman: 298_500,
                best_buy_toman: 297_500,
                best_buy_exchange: "Nobitex".to_owned(),
                best_sell_toman: Some(297_000),
                best_sell_exchange: Some("Wallex".to_owned()),
                spread_toman: Some(500),
                spread_pct: Some(0.17),
                mad_pct: 0.1,
                band_pct: 2.5,
                log_dispersion_bps: 10.0,
                quorum_drift: false,
            },
            trusted: Vec::new(),
            excluded: Vec::new(),
            bad_bids: Vec::new(),
            validators: Vec::new(),
            arbitrage: Vec::new(),
        }));

        // Before TGJU has ever succeeded, USDT is fresh while TGJU is degraded/unavailable.
        assert_eq!(snap.freshness(now, 180), DataFreshness::Fresh);
        assert_eq!(
            snap.domain_freshness(SnapshotDomain::Tgju, now, 180),
            DataFreshness::Degraded
        );
        assert_eq!(
            snap.domain_source_status(SnapshotDomain::Tgju),
            "unavailable"
        );

        // Populate fiat with a fresh TGJU timestamp.
        snap.fiat = Arc::from([TgjuAsset {
            key: "price_dollar_rl".to_owned(),
            symbol: "USD".to_owned(),
            name_en: "US Dollar".to_owned(),
            name_fa: "دلار آمریکا".to_owned(),
            category: AssetCategory::Fiat,
            price_toman: Some(291_000),
            price_micro_toman: Some(291_000_000_000),
            price_rial: Some(2_910_000),
            price_usd: None,
            unit_multiplier: 1,
            change_val: 0,
            change_pct: 0.0,
            updated_time: "19:00".to_owned(),
        }]);
        snap.tgju_fetched_at_unix = Some(now - 60);
        assert_eq!(
            snap.domain_freshness(SnapshotDomain::Tgju, now, 180),
            DataFreshness::Fresh
        );
        assert_eq!(
            snap.domain_freshness(SnapshotDomain::All, now, 180),
            DataFreshness::Fresh
        );
        assert_eq!(
            snap.domain_fetched_at_unix(SnapshotDomain::Tgju),
            Some(now - 60)
        );

        // When TGJU stops updating (>180s old), TGJU & All degrade to Stale while USDT stays Fresh.
        snap.tgju_fetched_at_unix = Some(now - 420);
        assert_eq!(
            snap.domain_freshness(SnapshotDomain::Usdt, now, 180),
            DataFreshness::Fresh
        );
        assert_eq!(
            snap.domain_freshness(SnapshotDomain::Tgju, now, 180),
            DataFreshness::Stale
        );
        assert_eq!(
            snap.domain_freshness(SnapshotDomain::All, now, 180),
            DataFreshness::Stale
        );
        assert_eq!(
            snap.domain_fetched_at_unix(SnapshotDomain::All),
            Some(now - 420)
        );
    }
}
