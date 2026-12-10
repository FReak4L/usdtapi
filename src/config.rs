//! Bootstrap environment configuration and hyper-flexible Runtime Configuration
//! with compile-time hard `min..=max` security bounds.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
#[cfg(feature = "server")]
use std::net::SocketAddr;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::domain::SourceId;
use crate::jalali::normalize_exchange_slug;
#[cfg(feature = "server")]
use crate::poller::PollerSettings;
use crate::quality::QualityParams;

/// Per-source polling parameters controlled at runtime.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SourceSchedule {
    pub enabled: bool,
    pub poll_interval_sec: u64,
    pub timeout_ms: u64,
}

impl Default for SourceSchedule {
    fn default() -> Self {
        Self {
            enabled: true,
            poll_interval_sec: 60,
            timeout_ms: 6_000,
        }
    }
}

impl SourceSchedule {
    /// Build the default schedule for a built-in [`SourceId`] from `SOURCE_SPECS`.
    pub const fn default_for(id: SourceId) -> Self {
        Self {
            enabled: true,
            poll_interval_sec: id.default_poll_sec(),
            timeout_ms: id.default_timeout_ms(),
        }
    }
}

/// Minimum required length (in bytes) for `USDTAPI_ADMIN_API_KEY` and `USDTAPI_METRICS_TOKEN`.
pub const MIN_ADMIN_KEY_LEN: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IpNetInner {
    V4 {
        network: u32,
        mask: u32,
        prefix_len: u8,
    },
    V6 {
        network: u128,
        mask: u128,
        prefix_len: u8,
    },
}

/// Pure-std IP address or CIDR network prefix (e.g. `127.0.0.1`, `10.0.0.0/8`, `::1`, `2001:db8::/32`).
///
/// Matches exact hosts, CIDR subnets, and IPv4-mapped IPv6 addresses (`::ffff:a.b.c.d`) cleanly
/// with zero external dependencies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IpNet {
    inner: IpNetInner,
}

impl IpNet {
    /// Parse an exact IP literal (`127.0.0.1`, `::1`) or CIDR prefix (`10.0.0.0/8`, `2001:db8::/32`).
    pub fn parse(raw: &str) -> Option<Self> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return None;
        }
        if let Some((addr_part, prefix_part)) = trimmed.split_once('/') {
            if prefix_part.is_empty() || !prefix_part.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            let prefix_len: u8 = prefix_part.parse().ok()?;
            let ip: IpAddr = addr_part.parse().ok()?;
            Self::new(ip, prefix_len)
        } else {
            let ip: IpAddr = trimmed.parse().ok()?;
            Some(Self::from(ip))
        }
    }

    /// Construct a normalized CIDR prefix from `ip` and `prefix_len`.
    pub const fn new(ip: IpAddr, prefix_len: u8) -> Option<Self> {
        match ip {
            IpAddr::V4(v4) => {
                if prefix_len > 32 {
                    return None;
                }
                let mask = if prefix_len == 0 {
                    0
                } else {
                    u32::MAX << (32 - prefix_len)
                };
                let network = u32::from_be_bytes(v4.octets()) & mask;
                Some(Self {
                    inner: IpNetInner::V4 {
                        network,
                        mask,
                        prefix_len,
                    },
                })
            }
            IpAddr::V6(v6) => {
                if prefix_len > 128 {
                    return None;
                }
                let mask = if prefix_len == 0 {
                    0
                } else {
                    u128::MAX << (128 - prefix_len)
                };
                let network = u128::from_be_bytes(v6.octets()) & mask;
                Some(Self {
                    inner: IpNetInner::V6 {
                        network,
                        mask,
                        prefix_len,
                    },
                })
            }
        }
    }

    /// Return `true` if `ip` belongs to this network, handling IPv4-mapped IPv6 (`::ffff:a.b.c.d`).
    pub const fn contains(&self, ip: IpAddr) -> bool {
        match (self.inner, ip) {
            (IpNetInner::V4 { network, mask, .. }, IpAddr::V4(v4)) => {
                (u32::from_be_bytes(v4.octets()) & mask) == network
            }
            (IpNetInner::V4 { network, mask, .. }, IpAddr::V6(v6)) => {
                if let Some(v4) = v6.to_ipv4_mapped() {
                    (u32::from_be_bytes(v4.octets()) & mask) == network
                } else {
                    false
                }
            }
            (IpNetInner::V6 { network, mask, .. }, IpAddr::V6(v6)) => {
                (u128::from_be_bytes(v6.octets()) & mask) == network
            }
            (
                IpNetInner::V6 {
                    network,
                    mask,
                    prefix_len,
                },
                IpAddr::V4(v4),
            ) => {
                prefix_len >= 96
                    && (u128::from_be_bytes(v4.to_ipv6_mapped().octets()) & mask) == network
            }
        }
    }
}

impl From<IpAddr> for IpNet {
    fn from(ip: IpAddr) -> Self {
        match ip {
            IpAddr::V4(v4) => Self {
                inner: IpNetInner::V4 {
                    network: u32::from_be_bytes(v4.octets()),
                    mask: u32::MAX,
                    prefix_len: 32,
                },
            },
            IpAddr::V6(v6) => Self {
                inner: IpNetInner::V6 {
                    network: u128::from_be_bytes(v6.octets()),
                    mask: u128::MAX,
                    prefix_len: 128,
                },
            },
        }
    }
}

impl FromStr for IpNet {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s).ok_or_else(|| format!("invalid IP address or CIDR prefix '{s}'"))
    }
}

impl fmt::Display for IpNet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.inner {
            IpNetInner::V4 {
                network,
                prefix_len,
                ..
            } => write!(f, "{}/{prefix_len}", Ipv4Addr::from(network)),
            IpNetInner::V6 {
                network,
                prefix_len,
                ..
            } => write!(f, "{}/{prefix_len}", Ipv6Addr::from(network)),
        }
    }
}

/// Return `true` if `ip` matches any configured trusted reverse-proxy host or CIDR prefix.
pub fn is_trusted_proxy(ip: IpAddr, trusted: &[IpNet]) -> bool {
    trusted.iter().any(|net| net.contains(ip))
}

/// Resolve the HTTP listen socket address from optional `USDTAPI_BIND_ADDR` and `PaaS` `PORT` values.
///
/// Precedence:
/// 1. Explicit `USDTAPI_BIND_ADDR` (strictly parsed as `SocketAddr`).
/// 2. Cloud Run / `PaaS` `PORT` when set to a valid `u16` in `1..=65535` (`0.0.0.0:<PORT>`).
/// 3. Safe loopback default (`127.0.0.1:8080`).
#[cfg(feature = "server")]
pub fn resolve_bind_addr(
    bind_env: Option<&str>,
    port_env: Option<&str>,
) -> Result<SocketAddr, String> {
    if let Some(raw) = bind_env.map(str::trim).filter(|s| !s.is_empty()) {
        return raw
            .parse::<SocketAddr>()
            .map_err(|e| format!("invalid USDTAPI_BIND_ADDR '{raw}': {e}"));
    }

    if let Some(port_raw) = port_env.map(str::trim).filter(|s| !s.is_empty())
        && let Ok(port) = port_raw.parse::<u16>()
        && port > 0
    {
        return Ok(SocketAddr::from(([0, 0, 0, 0], port)));
    }

    Ok(SocketAddr::from(([127, 0, 0, 1], 8080)))
}

/// Static process-level configuration read exclusively from environment variables at startup.
///
/// Security-sensitive transport settings (`bind_addr`, `admin_api_key`, `upstream_proxy_url`)
/// are intentionally immutable at runtime and redacted in [`fmt::Debug`].
#[cfg(feature = "server")]
#[derive(Clone)]
pub struct EnvConfig {
    pub bind_addr: SocketAddr,
    pub db_path: String,
    pub admin_api_key: Option<String>,
    pub metrics_token: Option<String>,
    pub webhook_secret: Option<String>,
    pub upstream_proxy_url: Option<String>,
    pub trusted_proxies: Vec<IpNet>,
    pub log_format: String,
    pub cors_origins: String,
}

#[cfg(feature = "server")]
impl fmt::Debug for EnvConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EnvConfig")
            .field("bind_addr", &self.bind_addr)
            .field("db_path", &self.db_path)
            .field(
                "admin_api_key",
                &self.admin_api_key.as_ref().map(|_| "[REDACTED]"),
            )
            .field(
                "metrics_token",
                &self.metrics_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field(
                "webhook_secret",
                &self.webhook_secret.as_ref().map(|_| "[REDACTED]"),
            )
            .field(
                "upstream_proxy_url",
                &self.upstream_proxy_url.as_ref().map(|_| "[REDACTED]"),
            )
            .field("trusted_proxies", &self.trusted_proxies)
            .field("log_format", &self.log_format)
            .field("cors_origins", &self.cors_origins)
            .finish()
    }
}

#[cfg(feature = "server")]
impl EnvConfig {
    /// Load startup configuration from process environment variables with fail-closed defaults.
    ///
    /// Fails fast if `USDTAPI_ADMIN_API_KEY` or `USDTAPI_METRICS_TOKEN` is set non-empty
    /// but shorter than 32 bytes.
    pub fn from_env() -> Result<Self, String> {
        let bind_env = std::env::var("USDTAPI_BIND_ADDR").ok();
        let port_env = std::env::var("PORT").ok();
        let bind_addr = resolve_bind_addr(bind_env.as_deref(), port_env.as_deref())?;

        let db_path =
            std::env::var("USDTAPI_DB_PATH").unwrap_or_else(|_| "./data/usdtapi.db".to_owned());

        let admin_api_key = match std::env::var("USDTAPI_ADMIN_API_KEY") {
            Ok(raw) => {
                let s = raw.trim().to_owned();
                if s.is_empty() {
                    None
                } else if s.len() < MIN_ADMIN_KEY_LEN {
                    return Err(format!(
                        "USDTAPI_ADMIN_API_KEY must be at least {MIN_ADMIN_KEY_LEN} bytes (got {})",
                        s.len()
                    ));
                } else {
                    Some(s)
                }
            }
            Err(_) => None,
        };

        let metrics_token = match std::env::var("USDTAPI_METRICS_TOKEN") {
            Ok(raw) => {
                let s = raw.trim().to_owned();
                if s.is_empty() {
                    None
                } else if s.len() < MIN_ADMIN_KEY_LEN {
                    return Err(format!(
                        "USDTAPI_METRICS_TOKEN must be at least {MIN_ADMIN_KEY_LEN} bytes (got {})",
                        s.len()
                    ));
                } else {
                    Some(s)
                }
            }
            Err(_) => None,
        };

        let webhook_secret = match std::env::var("USDTAPI_WEBHOOK_SECRET") {
            Ok(raw) => {
                let s = raw.trim().to_owned();
                if s.is_empty() {
                    None
                } else if s.len() < 16 {
                    return Err(format!(
                        "USDTAPI_WEBHOOK_SECRET must be at least 16 bytes (got {})",
                        s.len()
                    ));
                } else {
                    Some(s)
                }
            }
            Err(_) => None,
        };

        let upstream_proxy_url = std::env::var("UPSTREAM_PROXY_URL")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());

        let trusted_proxies = match std::env::var("USDTAPI_TRUSTED_PROXIES") {
            Ok(raw) => {
                let mut out = Vec::new();
                for part in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    let net = IpNet::parse(part).ok_or_else(|| {
                        format!("invalid IP or CIDR in USDTAPI_TRUSTED_PROXIES '{part}'")
                    })?;
                    out.push(net);
                }
                out
            }
            Err(_) => Vec::new(),
        };

        let log_format = std::env::var("USDTAPI_LOG_FORMAT").unwrap_or_else(|_| "text".to_owned());
        let cors_origins = std::env::var("USDTAPI_CORS_ORIGINS").unwrap_or_else(|_| "*".to_owned());

        Ok(Self {
            bind_addr,
            db_path,
            admin_api_key,
            metrics_token,
            webhook_secret,
            upstream_proxy_url,
            trusted_proxies,
            log_format,
            cors_origins,
        })
    }
}

/// Machine-readable field validation violation mapped directly to RFC 9457 `invalid_params`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidationViolation {
    pub field: String,
    pub reason: String,
}

/// Storage and retention knobs tunable at runtime.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct StorageRuntimeConfig {
    pub snapshot_interval_min: u64,
    pub retention_days: u64,
}

impl Default for StorageRuntimeConfig {
    fn default() -> Self {
        Self {
            snapshot_interval_min: 20,
            retention_days: 90,
        }
    }
}

/// HTTP caching, rate-limiting, SSE, and presentation knobs tunable at runtime.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct HttpRuntimeConfig {
    pub cache_max_age_sec: u64,
    pub stale_while_revalidate_sec: u64,
    pub max_fresh_age_sec: i64,
    pub rate_limit_rpm: u32,
    pub rate_limit_burst: u32,
    pub max_sse_clients: usize,
    pub manual_poll_cooldown_sec: u64,
    pub default_currency_unit: String,
    pub digest_hour: u8,
}

impl Default for HttpRuntimeConfig {
    fn default() -> Self {
        Self {
            cache_max_age_sec: 15,
            stale_while_revalidate_sec: 60,
            max_fresh_age_sec: 180,
            rate_limit_rpm: 120,
            rate_limit_burst: 30,
            max_sse_clients: 500,
            manual_poll_cooldown_sec: 10,
            default_currency_unit: "IRT".to_owned(),
            digest_hour: 21,
        }
    }
}

/// Custom Binance Vision crypto asset added via runtime watchlist (zero SSRF: symbol only).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CustomCryptoAsset {
    pub symbol: String,
    pub name_en: String,
    #[serde(default)]
    pub name_fa: String,
}

/// Custom TGJU `ajax.json` asset extracted from the already-fetched TGJU feed (zero SSRF).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CustomTgjuAsset {
    pub key: String,
    pub symbol: String,
    pub name_en: String,
    #[serde(default)]
    pub name_fa: String,
    /// `"gold" | "coin" | "fiat"`
    #[serde(default = "default_custom_tgju_category")]
    pub category: String,
    /// Rial-to-Toman divisor (`10` for 1-unit, `1000` for 100-unit, `0` for USD-quoted).
    #[serde(default = "default_custom_tgju_divisor")]
    pub unit_divisor: i64,
}

fn default_custom_tgju_category() -> String {
    "fiat".to_owned()
}

const fn default_custom_tgju_divisor() -> i64 {
    10
}

/// Runtime asset enable/disable and custom watchlist controls.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AssetsRuntimeConfig {
    pub disabled: Vec<String>,
    pub custom_crypto: Vec<CustomCryptoAsset>,
    pub custom_tgju: Vec<CustomTgjuAsset>,
}

/// Current persisted [`RuntimeConfig`] schema version (incremented on additive evolutions).
pub const CURRENT_CONFIG_SCHEMA_VERSION: u32 = 4;

const fn default_config_schema_version() -> u32 {
    CURRENT_CONFIG_SCHEMA_VERSION
}

/// Complete hot-reloadable Runtime Configuration persisted in SQLite and broadcast via `watch`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct RuntimeConfig {
    #[serde(default = "default_config_schema_version")]
    pub schema_version: u32,
    pub version: u64,
    pub quality: QualityParams,
    pub sources: BTreeMap<String, SourceSchedule>,
    pub storage: StorageRuntimeConfig,
    pub http: HttpRuntimeConfig,
    #[serde(default)]
    pub assets: AssetsRuntimeConfig,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        let mut sources = BTreeMap::new();
        for id in SourceId::ALL {
            sources.insert(id.as_str().to_owned(), SourceSchedule::default_for(id));
        }
        Self {
            schema_version: CURRENT_CONFIG_SCHEMA_VERSION,
            version: 1,
            quality: QualityParams::default(),
            sources,
            storage: StorageRuntimeConfig::default(),
            http: HttpRuntimeConfig::default(),
            assets: AssetsRuntimeConfig::default(),
        }
    }
}

impl RuntimeConfig {
    /// Migrate a persisted SQLite [`RuntimeConfig`] forward safely:
    /// - Strips removed/unknown legacy source keys (with warning) instead of discarding operator config.
    /// - Backfills newly introduced built-in [`SourceId`] entries with safe defaults.
    /// - Enforces per-source minimum poll floors (`min_poll_sec`).
    #[must_use]
    pub fn migrate_from_persisted(mut self) -> Self {
        let unknown_keys: Vec<String> = self
            .sources
            .keys()
            .filter(|k| SourceId::parse(k).is_none())
            .cloned()
            .collect();
        for key in unknown_keys {
            #[cfg(feature = "server")]
            tracing::warn!(
                source = %key,
                "stripping unknown legacy source key from persisted runtime_config"
            );
            self.sources.remove(&key);
        }

        let pre_v4 = self.schema_version < 4;
        for id in SourceId::ALL {
            let entry = self
                .sources
                .entry(id.as_str().to_owned())
                .or_insert_with(|| SourceSchedule::default_for(id));
            let min_floor = id.min_poll_sec();
            if entry.poll_interval_sec < min_floor {
                entry.poll_interval_sec = min_floor;
            }
            if pre_v4
                && matches!(id, SourceId::TgjuMarket | SourceId::TgjuUsdt)
                && entry.timeout_ms == 6_000
            {
                entry.timeout_ms = id.default_timeout_ms();
            }
        }

        self.schema_version = CURRENT_CONFIG_SCHEMA_VERSION;
        self
    }

    /// Convert into [`PollerSettings`] consumed by the background poller tasks.
    #[cfg(feature = "server")]
    pub fn to_poller_settings(&self) -> PollerSettings {
        let mut map = std::collections::HashMap::with_capacity(SourceId::ALL.len());
        for id in SourceId::ALL {
            let sched = self
                .sources
                .get(id.as_str())
                .cloned()
                .unwrap_or_else(|| SourceSchedule::default_for(id));
            map.insert(id, sched);
        }
        PollerSettings {
            quality: self.quality.clone(),
            sources: map,
            manual_poll_cooldown_sec: self.http.manual_poll_cooldown_sec,
            assets: self.assets.clone(),
        }
    }

    /// Validate all fields against compile-time hard safety bounds.
    ///
    /// Rejects self-DDoS (`poll_interval_sec < 15`), zero-quote collapse (`mad_multiplier < 1.5`),
    /// unbounded blocklist CPU `DoS` (`> 200` items), and unknown source IDs.
    pub fn validate(&self) -> Result<(), Vec<ValidationViolation>> {
        let mut errs = Vec::new();

        // Quality bounds
        check_f64(
            &mut errs,
            "quality.dev_tolerance_pct",
            self.quality.dev_tolerance_pct,
            0.5,
            15.0,
        );
        check_f64(
            &mut errs,
            "quality.mad_multiplier",
            self.quality.mad_multiplier,
            1.5,
            10.0,
        );
        check_f64(
            &mut errs,
            "quality.max_band_pct",
            self.quality.max_band_pct,
            3.0,
            25.0,
        );
        if self.quality.max_band_pct < self.quality.dev_tolerance_pct {
            errs.push(ValidationViolation {
                field: "quality.max_band_pct".to_owned(),
                reason: "must be >= quality.dev_tolerance_pct".to_owned(),
            });
        }
        check_i64(
            &mut errs,
            "quality.max_stale_minutes",
            self.quality.max_stale_minutes,
            5,
            4320,
        );
        check_i64(
            &mut errs,
            "quality.stale_warn_minutes",
            self.quality.stale_warn_minutes,
            1,
            1440,
        );
        if self.quality.stale_warn_minutes > self.quality.max_stale_minutes {
            errs.push(ValidationViolation {
                field: "quality.stale_warn_minutes".to_owned(),
                reason: "must be <= quality.max_stale_minutes".to_owned(),
            });
        }
        check_i64(
            &mut errs,
            "quality.max_future_skew_minutes",
            self.quality.max_future_skew_minutes,
            1,
            120,
        );
        check_f64(
            &mut errs,
            "quality.max_spread_pct",
            self.quality.max_spread_pct,
            0.5,
            25.0,
        );
        if !(1..=30).contains(&self.quality.min_trusted) {
            errs.push(ValidationViolation {
                field: "quality.min_trusted".to_owned(),
                reason: "must be in range 1..=30".to_owned(),
            });
        }
        validate_list(&mut errs, "quality.blocklist", &self.quality.blocklist);
        validate_list(&mut errs, "quality.allowlist", &self.quality.allowlist);
        if !(3..=100).contains(&self.quality.max_frozen_polls) {
            errs.push(ValidationViolation {
                field: "quality.max_frozen_polls".to_owned(),
                reason: "must be in range 3..=100".to_owned(),
            });
        }
        check_f64(
            &mut errs,
            "quality.max_velocity_bps",
            self.quality.max_velocity_bps,
            50.0,
            5000.0,
        );
        check_f64(
            &mut errs,
            "quality.default_arb_fee_bps",
            self.quality.default_arb_fee_bps,
            0.0,
            500.0,
        );

        // Sources bounds (strict allowlist of built-in SourceIds -> zero SSRF)
        for (key, sched) in &self.sources {
            let Some(source_id) = SourceId::parse(key) else {
                errs.push(ValidationViolation {
                    field: format!("sources.{key}"),
                    reason: "unknown source id; arbitrary external sources are forbidden"
                        .to_owned(),
                });
                continue;
            };
            check_u64(
                &mut errs,
                &format!("sources.{key}.poll_interval_sec"),
                sched.poll_interval_sec,
                source_id.min_poll_sec(),
                3600,
            );
            check_u64(
                &mut errs,
                &format!("sources.{key}.timeout_ms"),
                sched.timeout_ms,
                1500,
                30_000,
            );
        }

        // Storage bounds
        check_u64(
            &mut errs,
            "storage.snapshot_interval_min",
            self.storage.snapshot_interval_min,
            1,
            1440,
        );
        check_u64(
            &mut errs,
            "storage.retention_days",
            self.storage.retention_days,
            7,
            730,
        );

        // HTTP bounds
        check_u64(
            &mut errs,
            "http.cache_max_age_sec",
            self.http.cache_max_age_sec,
            0,
            600,
        );
        check_u64(
            &mut errs,
            "http.stale_while_revalidate_sec",
            self.http.stale_while_revalidate_sec,
            0,
            3600,
        );
        check_i64(
            &mut errs,
            "http.max_fresh_age_sec",
            self.http.max_fresh_age_sec,
            15,
            7200,
        );
        check_u64(
            &mut errs,
            "http.rate_limit_rpm",
            u64::from(self.http.rate_limit_rpm),
            10,
            10_000,
        );
        check_u64(
            &mut errs,
            "http.rate_limit_burst",
            u64::from(self.http.rate_limit_burst),
            5,
            500,
        );
        check_u64(
            &mut errs,
            "http.max_sse_clients",
            self.http.max_sse_clients as u64,
            1,
            2000,
        );
        check_u64(
            &mut errs,
            "http.manual_poll_cooldown_sec",
            self.http.manual_poll_cooldown_sec,
            5,
            600,
        );
        if !matches!(self.http.default_currency_unit.as_str(), "IRT" | "IRR") {
            errs.push(ValidationViolation {
                field: "http.default_currency_unit".to_owned(),
                reason: "must be \"IRT\" or \"IRR\"".to_owned(),
            });
        }
        if self.http.digest_hour > 23 {
            errs.push(ValidationViolation {
                field: "http.digest_hour".to_owned(),
                reason: "must be in range 0..=23".to_owned(),
            });
        }

        // Assets runtime watchlist bounds (strict ASCII, capped counts -> zero SSRF / DoS)
        if self.assets.disabled.len() > 200 {
            errs.push(ValidationViolation {
                field: "assets.disabled".to_owned(),
                reason: "at most 200 disabled asset symbols allowed".to_owned(),
            });
        }
        if self.assets.custom_crypto.len() > 50 {
            errs.push(ValidationViolation {
                field: "assets.custom_crypto".to_owned(),
                reason: "at most 50 custom crypto assets allowed".to_owned(),
            });
        }
        for (idx, item) in self.assets.custom_crypto.iter().enumerate() {
            let sym = item.symbol.trim();
            if !(2..=12).contains(&sym.len())
                || !sym
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            {
                errs.push(ValidationViolation {
                    field: format!("assets.custom_crypto[{idx}].symbol"),
                    reason: "must match ^[A-Z0-9]{2,12}$".to_owned(),
                });
            }
        }
        if self.assets.custom_tgju.len() > 50 {
            errs.push(ValidationViolation {
                field: "assets.custom_tgju".to_owned(),
                reason: "at most 50 custom TGJU assets allowed".to_owned(),
            });
        }
        let mut seen_tgju_symbols = BTreeSet::new();
        for (idx, item) in self.assets.custom_tgju.iter().enumerate() {
            let key = item.key.trim();
            if !(2..=40).contains(&key.len())
                || !key
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
            {
                errs.push(ValidationViolation {
                    field: format!("assets.custom_tgju[{idx}].key"),
                    reason: "must match ^[a-z0-9_-]{2,40}$".to_owned(),
                });
            }
            let sym = item.symbol.trim();
            let sym_bytes = sym.as_bytes();
            let sym_valid = (2..=16).contains(&sym_bytes.len())
                && sym_bytes
                    .first()
                    .is_some_and(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
                && sym_bytes
                    .iter()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || *b == b'_');
            if !sym_valid {
                errs.push(ValidationViolation {
                    field: format!("assets.custom_tgju[{idx}].symbol"),
                    reason: "must match ^[A-Z0-9][A-Z0-9_]{1,15}$".to_owned(),
                });
            } else if matches!(sym, "USDT" | "IRT" | "IRR") {
                errs.push(ValidationViolation {
                    field: format!("assets.custom_tgju[{idx}].symbol"),
                    reason: format!(
                        "reserved symbol '{sym}' cannot be used as a custom TGJU asset"
                    ),
                });
            } else if !seen_tgju_symbols.insert(sym.to_owned()) {
                errs.push(ValidationViolation {
                    field: format!("assets.custom_tgju[{idx}].symbol"),
                    reason: format!("duplicate custom TGJU symbol '{sym}'"),
                });
            }
            if !matches!(item.unit_divisor, 0 | 10 | 100 | 1000) {
                errs.push(ValidationViolation {
                    field: format!("assets.custom_tgju[{idx}].unit_divisor"),
                    reason: "must be one of 0 (USD), 10, 100, or 1000".to_owned(),
                });
            }
            if !matches!(
                item.category.to_ascii_lowercase().as_str(),
                "gold" | "coin" | "fiat"
            ) {
                errs.push(ValidationViolation {
                    field: format!("assets.custom_tgju[{idx}].category"),
                    reason: "must be one of gold, coin, or fiat".to_owned(),
                });
            }
        }

        if errs.is_empty() { Ok(()) } else { Err(errs) }
    }

    /// Apply a partial patch, increment version, and validate the resulting config atomically.
    pub fn apply_patch(
        &self,
        patch: &RuntimeConfigPatch,
    ) -> Result<Self, Vec<ValidationViolation>> {
        let mut next = self.clone();

        if let Some(ref q) = patch.quality {
            if let Some(v) = q.dev_tolerance_pct {
                next.quality.dev_tolerance_pct = v;
            }
            if let Some(v) = q.mad_multiplier {
                next.quality.mad_multiplier = v;
            }
            if let Some(v) = q.max_band_pct {
                next.quality.max_band_pct = v;
            }
            if let Some(v) = q.max_stale_minutes {
                next.quality.max_stale_minutes = v;
            }
            if let Some(v) = q.stale_warn_minutes {
                next.quality.stale_warn_minutes = v;
            }
            if let Some(v) = q.max_future_skew_minutes {
                next.quality.max_future_skew_minutes = v;
            }
            if let Some(v) = q.max_spread_pct {
                next.quality.max_spread_pct = v;
            }
            if let Some(v) = q.min_trusted {
                next.quality.min_trusted = v;
            }
            if let Some(ref v) = q.blocklist {
                next.quality.blocklist.clone_from(v);
            }
            if let Some(ref v) = q.allowlist {
                next.quality.allowlist.clone_from(v);
            }
            if let Some(v) = q.max_frozen_polls {
                next.quality.max_frozen_polls = v;
            }
            if let Some(v) = q.max_velocity_bps {
                next.quality.max_velocity_bps = v;
            }
            if let Some(v) = q.default_arb_fee_bps {
                next.quality.default_arb_fee_bps = v;
            }
        }

        if let Some(ref srcs) = patch.sources {
            for (k, sp) in srcs {
                let entry = next
                    .sources
                    .entry(k.clone())
                    .or_insert_with(|| SourceSchedule {
                        enabled: true,
                        poll_interval_sec: 60,
                        timeout_ms: 6_000,
                    });
                if let Some(v) = sp.enabled {
                    entry.enabled = v;
                }
                if let Some(v) = sp.poll_interval_sec {
                    entry.poll_interval_sec = v;
                }
                if let Some(v) = sp.timeout_ms {
                    entry.timeout_ms = v;
                }
            }
        }

        if let Some(ref st) = patch.storage {
            if let Some(v) = st.snapshot_interval_min {
                next.storage.snapshot_interval_min = v;
            }
            if let Some(v) = st.retention_days {
                next.storage.retention_days = v;
            }
        }

        if let Some(ref h) = patch.http {
            if let Some(v) = h.cache_max_age_sec {
                next.http.cache_max_age_sec = v;
            }
            if let Some(v) = h.stale_while_revalidate_sec {
                next.http.stale_while_revalidate_sec = v;
            }
            if let Some(v) = h.max_fresh_age_sec {
                next.http.max_fresh_age_sec = v;
            }
            if let Some(v) = h.rate_limit_rpm {
                next.http.rate_limit_rpm = v;
            }
            if let Some(v) = h.rate_limit_burst {
                next.http.rate_limit_burst = v;
            }
            if let Some(v) = h.max_sse_clients {
                next.http.max_sse_clients = v;
            }
            if let Some(v) = h.manual_poll_cooldown_sec {
                next.http.manual_poll_cooldown_sec = v;
            }
            if let Some(ref v) = h.default_currency_unit {
                next.http.default_currency_unit = v.to_ascii_uppercase();
            }
            if let Some(v) = h.digest_hour {
                next.http.digest_hour = v;
            }
        }

        if let Some(ref a) = patch.assets {
            if let Some(ref disabled) = a.disabled {
                next.assets.disabled = disabled
                    .iter()
                    .map(|s| s.trim().to_ascii_uppercase())
                    .filter(|s| !s.is_empty())
                    .collect();
            }
            if let Some(ref custom_crypto) = a.custom_crypto {
                next.assets.custom_crypto = custom_crypto
                    .iter()
                    .map(|c| CustomCryptoAsset {
                        symbol: c.symbol.trim().to_ascii_uppercase(),
                        name_en: c.name_en.trim().to_owned(),
                        name_fa: c.name_fa.trim().to_owned(),
                    })
                    .collect();
            }
            if let Some(ref custom_tgju) = a.custom_tgju {
                next.assets.custom_tgju = custom_tgju
                    .iter()
                    .map(|c| CustomTgjuAsset {
                        key: c.key.trim().to_ascii_lowercase(),
                        symbol: c.symbol.trim().to_ascii_uppercase(),
                        name_en: c.name_en.trim().to_owned(),
                        name_fa: c.name_fa.trim().to_owned(),
                        category: c.category.trim().to_ascii_lowercase(),
                        unit_divisor: c.unit_divisor,
                    })
                    .collect();
            }
        }

        next.validate()?;
        next.version = self.version.saturating_add(1);
        Ok(next)
    }

    /// Apply a single-source patch (`PATCH /api/v1/admin/sources/{id}`).
    pub fn apply_source_patch(
        &self,
        source_id: SourceId,
        patch: &SourcePatch,
    ) -> Result<Self, Vec<ValidationViolation>> {
        let mut map = BTreeMap::new();
        map.insert(source_id.as_str().to_owned(), patch.clone());
        self.apply_patch(&RuntimeConfigPatch {
            quality: None,
            sources: Some(map),
            storage: None,
            http: None,
            assets: None,
        })
    }
}

/// Partial JSON merge patch accepted by `PATCH /api/v1/admin/config`.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct RuntimeConfigPatch {
    pub quality: Option<QualityPatch>,
    pub sources: Option<BTreeMap<String, SourcePatch>>,
    pub storage: Option<StoragePatch>,
    pub http: Option<HttpPatch>,
    pub assets: Option<AssetsPatch>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct AssetsPatch {
    pub disabled: Option<Vec<String>>,
    pub custom_crypto: Option<Vec<CustomCryptoAsset>>,
    pub custom_tgju: Option<Vec<CustomTgjuAsset>>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct QualityPatch {
    pub dev_tolerance_pct: Option<f64>,
    pub mad_multiplier: Option<f64>,
    pub max_band_pct: Option<f64>,
    pub max_stale_minutes: Option<i64>,
    pub stale_warn_minutes: Option<i64>,
    pub max_future_skew_minutes: Option<i64>,
    pub max_spread_pct: Option<f64>,
    pub min_trusted: Option<usize>,
    pub blocklist: Option<Vec<String>>,
    pub allowlist: Option<Vec<String>>,
    pub max_frozen_polls: Option<u32>,
    pub max_velocity_bps: Option<f64>,
    pub default_arb_fee_bps: Option<f64>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct SourcePatch {
    pub enabled: Option<bool>,
    pub poll_interval_sec: Option<u64>,
    pub timeout_ms: Option<u64>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct StoragePatch {
    pub snapshot_interval_min: Option<u64>,
    pub retention_days: Option<u64>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct HttpPatch {
    pub cache_max_age_sec: Option<u64>,
    pub stale_while_revalidate_sec: Option<u64>,
    pub max_fresh_age_sec: Option<i64>,
    pub rate_limit_rpm: Option<u32>,
    pub rate_limit_burst: Option<u32>,
    pub max_sse_clients: Option<usize>,
    pub manual_poll_cooldown_sec: Option<u64>,
    pub default_currency_unit: Option<String>,
    pub digest_hour: Option<u8>,
}

/// Immutable audit log entry persisted on every config change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigAuditEntry {
    pub id: i64,
    pub version: u64,
    pub changed_at_unix: i64,
    pub changed_at_utc: String,
    pub action: String,
    pub actor_fingerprint: String,
    pub patch_json: String,
}

fn check_f64(errs: &mut Vec<ValidationViolation>, field: &str, val: f64, min: f64, max: f64) {
    if !val.is_finite() || val < min || val > max {
        errs.push(ValidationViolation {
            field: field.to_owned(),
            reason: format!("must be finite and in range {min}..={max}"),
        });
    }
}

fn check_i64(errs: &mut Vec<ValidationViolation>, field: &str, val: i64, min: i64, max: i64) {
    if !(min..=max).contains(&val) {
        errs.push(ValidationViolation {
            field: field.to_owned(),
            reason: format!("must be in range {min}..={max}"),
        });
    }
}

fn check_u64(errs: &mut Vec<ValidationViolation>, field: &str, val: u64, min: u64, max: u64) {
    if !(min..=max).contains(&val) {
        errs.push(ValidationViolation {
            field: field.to_owned(),
            reason: format!("must be in range {min}..={max}"),
        });
    }
}

fn validate_list(errs: &mut Vec<ValidationViolation>, field: &str, list: &[String]) {
    if list.len() > 200 {
        errs.push(ValidationViolation {
            field: field.to_owned(),
            reason: "cannot exceed 200 entries".to_owned(),
        });
    }
    if list
        .iter()
        .any(|s| s.trim().is_empty() || s.len() > 64 || normalize_exchange_slug(s).is_empty())
    {
        errs.push(ValidationViolation {
            field: field.to_owned(),
            reason: "each entry must be 1..=64 bytes and contain a valid exchange identifier"
                .to_owned(),
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_passes_validation() {
        assert!(RuntimeConfig::default().validate().is_ok());
    }

    #[test]
    fn rejects_self_ddos_and_out_of_bounds_knobs() {
        let cfg = RuntimeConfig::default();
        let bad = cfg.apply_source_patch(
            SourceId::Nobitex,
            &SourcePatch {
                enabled: Some(true),
                poll_interval_sec: Some(1), // Below hard min 15s!
                timeout_ms: Some(100),      // Below hard min 1500ms!
            },
        );
        assert!(bad.is_err());
        if let Err(violations) = bad {
            assert_eq!(violations.len(), 2);
        }
    }

    #[test]
    fn rejects_arbitrary_unknown_source_id() {
        let cfg = RuntimeConfig::default();
        let mut sources = BTreeMap::new();
        sources.insert(
            "http://169.254.169.254".to_owned(),
            SourcePatch {
                enabled: Some(true),
                poll_interval_sec: Some(30),
                timeout_ms: Some(5000),
            },
        );
        let res = cfg.apply_patch(&RuntimeConfigPatch {
            sources: Some(sources),
            ..Default::default()
        });
        assert!(res.is_err());
    }

    #[cfg(feature = "server")]
    #[test]
    fn resolve_bind_addr_honors_explicit_bind_port_fallback_and_loopback_default() {
        assert_eq!(
            resolve_bind_addr(None, Some("9090")),
            Ok(SocketAddr::from(([0, 0, 0, 0], 9090)))
        );
        assert_eq!(
            resolve_bind_addr(None, None),
            Ok(SocketAddr::from(([127, 0, 0, 1], 8080)))
        );
        assert_eq!(
            resolve_bind_addr(Some("127.0.0.1:3000"), Some("9090")),
            Ok(SocketAddr::from(([127, 0, 0, 1], 3000)))
        );
        assert_eq!(
            resolve_bind_addr(None, Some("0")),
            Ok(SocketAddr::from(([127, 0, 0, 1], 8080)))
        );
        assert_eq!(
            resolve_bind_addr(None, Some("not-a-port")),
            Ok(SocketAddr::from(([127, 0, 0, 1], 8080)))
        );
        assert!(resolve_bind_addr(Some("not-an-addr"), Some("9090")).is_err());
    }

    #[test]
    fn ipnet_parses_exact_and_cidr_ipv4_ipv6_and_ipv4_mapped_v6() {
        let v4_exact = IpNet::parse("127.0.0.1")
            .unwrap_or_else(|| IpNet::from(IpAddr::V4(Ipv4Addr::UNSPECIFIED)));
        assert!(v4_exact.contains(IpAddr::V4(Ipv4Addr::LOCALHOST)));
        assert!(!v4_exact.contains(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2))));
        // IPv4-mapped IPv6 ::ffff:127.0.0.1 matches 127.0.0.1/32
        assert!(v4_exact.contains(IpAddr::V6(Ipv4Addr::LOCALHOST.to_ipv6_mapped())));

        let v4_cidr = IpNet::parse("10.0.0.1/8").unwrap_or(v4_exact);
        assert!(v4_cidr.contains(IpAddr::V4(Ipv4Addr::new(10, 255, 1, 2))));
        assert!(v4_cidr.contains(IpAddr::V6(Ipv4Addr::new(10, 42, 0, 1).to_ipv6_mapped())));
        assert!(!v4_cidr.contains(IpAddr::V4(Ipv4Addr::new(11, 0, 0, 1))));

        let v6_cidr = IpNet::parse("2001:db8::/32").unwrap_or(v4_exact);
        assert!(v6_cidr.contains(IpAddr::V6(Ipv6Addr::new(
            0x2001, 0x0db8, 0xabcd, 0, 0, 0, 0, 1
        ))));
        assert!(!v6_cidr.contains(IpAddr::V6(Ipv6Addr::new(0x2001, 0x0db9, 0, 0, 0, 0, 0, 1))));

        let v6_any = IpNet::parse("::/0").unwrap_or(v4_exact);
        assert!(v6_any.contains(IpAddr::V6(Ipv6Addr::LOCALHOST)));
        // ::/0 must NOT accidentally match plain IPv4 addresses.
        assert!(!v6_any.contains(IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1))));

        let v6_mapped_cidr = IpNet::parse("::ffff:10.0.0.0/104").unwrap_or(v4_exact);
        assert!(v6_mapped_cidr.contains(IpAddr::V4(Ipv4Addr::new(10, 5, 6, 7))));
        assert!(!v6_mapped_cidr.contains(IpAddr::V4(Ipv4Addr::new(11, 5, 6, 7))));

        // Invalid prefix lengths & malformed strings rejected.
        assert!(IpNet::parse("").is_none());
        assert!(IpNet::parse("10.0.0.0/33").is_none());
        assert!(IpNet::parse("2001:db8::/129").is_none());
        assert!(IpNet::parse("10.0.0.0/-1").is_none());
        assert!(IpNet::parse("10.0.0.0/+8").is_none());
        assert!(IpNet::parse("not-an-ip/8").is_none());
    }

    #[test]
    fn custom_tgju_symbol_validation_enforces_format_reserved_and_uniqueness() {
        let make = |key: &str, symbol: &str| CustomTgjuAsset {
            key: key.to_owned(),
            symbol: symbol.to_owned(),
            name_en: "Custom Gold".to_owned(),
            name_fa: String::new(),
            category: "gold".to_owned(),
            unit_divisor: 10,
        };

        // Valid symbol with digits & underscore -> accepted
        let mut ok_cfg = RuntimeConfig::default();
        ok_cfg.assets.custom_tgju = vec![make("gold_custom_1", "GOLD_CUSTOM1")];
        assert!(ok_cfg.validate().is_ok());

        // Invalid formats: too short, leading underscore, hyphen/special chars, > 16 chars
        for bad_sym in [
            "",
            "A",
            "_GOLD",
            "GOLD-1",
            "GOLD!",
            "gold_lower",
            "ABCDEFGHIJKLMNOPQ",
        ] {
            let mut cfg = RuntimeConfig::default();
            cfg.assets.custom_tgju = vec![make("valid_key", bad_sym)];
            assert!(
                cfg.validate().is_err(),
                "expected invalid custom_tgju symbol '{bad_sym}' to be rejected"
            );
        }

        // Reserved symbols -> rejected
        for reserved in ["USDT", "IRT", "IRR"] {
            let mut cfg = RuntimeConfig::default();
            cfg.assets.custom_tgju = vec![make("valid_key", reserved)];
            assert!(
                cfg.validate().is_err(),
                "expected reserved custom_tgju symbol '{reserved}' to be rejected"
            );
        }

        // Duplicate symbols -> rejected
        let mut dup_cfg = RuntimeConfig::default();
        dup_cfg.assets.custom_tgju = vec![
            make("custom_key_1", "MY_GOLD"),
            make("custom_key_2", "MY_GOLD"),
        ];
        assert!(dup_cfg.validate().is_err());
    }

    #[test]
    fn v3_to_v4_migration_upgrades_legacy_tgju_6s_timeout_but_preserves_custom() {
        let mut legacy = RuntimeConfig {
            schema_version: 3,
            ..RuntimeConfig::default()
        };
        if let Some(m) = legacy.sources.get_mut("tgju_market") {
            m.timeout_ms = 6_000;
        }
        if let Some(u) = legacy.sources.get_mut("tgju_usdt") {
            u.timeout_ms = 20_000;
        }

        let migrated = legacy.migrate_from_persisted();
        assert_eq!(migrated.schema_version, CURRENT_CONFIG_SCHEMA_VERSION);
        assert_eq!(
            migrated.sources.get("tgju_market").map(|s| s.timeout_ms),
            Some(15_000)
        );
        assert_eq!(
            migrated.sources.get("tgju_usdt").map(|s| s.timeout_ms),
            Some(20_000)
        );
    }
}
