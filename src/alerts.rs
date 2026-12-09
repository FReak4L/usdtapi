//! Atomic price-crossing alert rules and strict anti-SSRF webhook validator.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use serde::{Deserialize, Serialize};

use crate::domain::UsdtStats;

/// USDT metric monitored by an alert rule.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AlertMetric {
    #[default]
    Median,
    BestBuy,
    BestSell,
    Avg,
}

impl AlertMetric {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Median => "median",
            Self::BestBuy => "best_buy",
            Self::BestSell => "best_sell",
            Self::Avg => "avg",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "median" => Some(Self::Median),
            "best_buy" => Some(Self::BestBuy),
            "best_sell" => Some(Self::BestSell),
            "avg" => Some(Self::Avg),
            _ => None,
        }
    }

    pub fn extract(self, stats: &UsdtStats) -> Option<i64> {
        match self {
            Self::Median => Some(stats.median_toman),
            Self::BestBuy => Some(stats.best_buy_toman),
            Self::BestSell => stats.best_sell_toman,
            Self::Avg => Some(stats.avg_toman),
        }
        .filter(|&v| v > 0)
    }
}

/// Direction of threshold crossing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AlertDirection {
    Above,
    Below,
}

impl AlertDirection {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Above => "above",
            Self::Below => "below",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "above" => Some(Self::Above),
            "below" => Some(Self::Below),
            _ => None,
        }
    }

    pub const fn matches(self, observed: i64, threshold: i64) -> bool {
        match self {
            Self::Above => observed >= threshold,
            Self::Below => observed <= threshold,
        }
    }
}

/// Persisted price alert rule.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AlertRule {
    pub id: i64,
    pub label: String,
    pub metric: AlertMetric,
    pub direction: AlertDirection,
    pub target_toman: i64,
    pub one_shot: bool,
    pub cooldown_sec: i64,
    pub active: bool,
    pub webhook_url: Option<String>,
    pub created_at_unix: i64,
    pub created_at_utc: String,
    pub last_fired_unix: Option<i64>,
}

/// Request payload for `POST /api/v1/alerts`.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct CreateAlertRequest {
    pub label: Option<String>,
    #[serde(default)]
    pub metric: AlertMetric,
    pub direction: AlertDirection,
    pub target_toman: i64,
    #[serde(default = "default_true")]
    pub one_shot: bool,
    #[serde(default = "default_cooldown")]
    pub cooldown_sec: i64,
    pub webhook_url: Option<String>,
}

const fn default_true() -> bool {
    true
}

const fn default_cooldown() -> i64 {
    300
}

/// Record emitted when an alert fires atomically inside SQLite.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TriggeredAlert {
    pub alert_id: i64,
    pub label: String,
    pub metric: AlertMetric,
    pub direction: AlertDirection,
    pub target_toman: i64,
    pub observed_toman: i64,
    pub fired_at_unix: i64,
    pub webhook_url: Option<String>,
}

/// Strictly validate an optional outbound webhook URL against SSRF vectors.
///
/// Enforces:
/// - `https://` scheme only (no `http://`, `file://`, `gopher://`)
/// - Max length 512 bytes, no control characters, no embedded userinfo (`user@host`)
/// - Rejects `localhost`, `*.local`, `*.internal`, `*.localhost`, `metadata.google.internal`
/// - If host is an IP literal (IPv4, IPv6, or IPv4-mapped IPv6), rejects all non-globally-routable ranges
pub fn validate_webhook_url(raw: &str) -> Result<String, String> {
    let url = raw.trim();
    if url.is_empty() || url.len() > 512 {
        return Err("webhook_url must be 1..=512 bytes".to_owned());
    }
    if url.bytes().any(|b| b < 0x21 || b == 0x7F) {
        return Err("webhook_url must not contain whitespace or control bytes".to_owned());
    }

    let rest = url
        .strip_prefix("https://")
        .ok_or_else(|| "webhook_url must use https:// scheme".to_owned())?;

    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    if authority.is_empty() {
        return Err("webhook_url missing host".to_owned());
    }
    if authority.contains('@') {
        return Err("webhook_url must not contain embedded credentials".to_owned());
    }

    // Extract host (handling bracketed IPv6 `[::1]:443`)
    let host_raw = if let Some(after_open) = authority.strip_prefix('[') {
        let end = after_open
            .find(']')
            .ok_or_else(|| "malformed IPv6 literal in webhook_url".to_owned())?;
        &after_open[..end]
    } else {
        authority.split(':').next().unwrap_or("")
    };

    let host_lower = host_raw.to_ascii_lowercase();
    if host_lower.is_empty() {
        return Err("webhook_url missing host".to_owned());
    }

    // Block forbidden internal hostnames
    let suffix_blocked = host_lower
        .rsplit('.')
        .next()
        .is_some_and(|tld| matches!(tld, "local" | "internal" | "localhost"));
    if host_lower == "localhost"
        || suffix_blocked
        || host_lower.ends_with(".home.arpa")
        || host_lower == "metadata.google.internal"
    {
        return Err("webhook_url targets a forbidden internal hostname".to_owned());
    }

    // Block numeric IP literals that are non-public (including decimal/hex obfuscations & IPv6-mapped)
    if let Ok(ip) = host_lower.parse::<IpAddr>() {
        if !is_globally_routable_ip(ip) {
            return Err("webhook_url IP address is not globally routable".to_owned());
        }
    } else if host_lower.bytes().all(|b| b.is_ascii_digit())
        || host_lower.starts_with("0x")
        || !host_lower.contains('.')
    {
        return Err("webhook_url must use a valid public FQDN or public IP".to_owned());
    }

    Ok(url.to_owned())
}

/// Returns `true` ONLY if `ip` is globally routable (blocks loopback, RFC1918, CGNAT,
/// link-local/cloud metadata, ULA, multicast, broadcast, unspecified, and IPv4-mapped non-public).
pub fn is_globally_routable_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_public_ipv4(v4),
        IpAddr::V6(v6) => is_public_ipv6(v6),
    }
}

const fn is_public_ipv4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _d] = ip.octets();
    // Unspecified 0.0.0.0/8, Loopback 127/8, RFC1918 10/8, 172.16/12, 192.168/16,
    // CGNAT 100.64/10, Link-local/IMDS 169.254/16, Multicast/Reserved >= 224,
    // Benchmark 198.18/15, Documentation 192.0.2/24, 198.51.100/24, 203.0.113/24
    if a == 0 || a == 10 || a == 127 || a >= 224 {
        return false;
    }
    if a == 100 && matches!(b, 64..=127) {
        return false;
    }
    if a == 169 && b == 254 {
        return false;
    }
    if a == 172 && matches!(b, 16..=31) {
        return false;
    }
    if a == 192 && b == 168 {
        return false;
    }
    if a == 198 && (b == 18 || b == 19) {
        return false;
    }
    if (a == 192 && b == 0 && c == 2)
        || (a == 198 && b == 51 && c == 100)
        || (a == 203 && b == 0 && c == 113)
    {
        return false;
    }
    true
}

fn is_public_ipv6(ip: Ipv6Addr) -> bool {
    if ip.is_loopback() || ip.is_unspecified() || ip.is_multicast() {
        return false;
    }
    if let Some(v4) = ip.to_ipv4_mapped() {
        return is_public_ipv4(v4);
    }
    let seg0 = ip.segments()[0];
    // Unique local fc00::/7
    if (seg0 & 0xFE00) == 0xFC00 {
        return false;
    }
    // Link-local fe80::/10
    if (seg0 & 0xFFC0) == 0xFE80 {
        return false;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ssrf_validator_blocks_all_private_and_metadata_targets() {
        let blocked = [
            "http://example.com/hook",
            "https://127.0.0.1/hook",
            "https://169.254.169.254/latest/meta-data/",
            "https://10.0.0.5/internal",
            "https://172.16.0.1/admin",
            "https://192.168.1.1/router",
            "https://100.64.0.1/cgnat",
            "https://[::1]/loopback",
            "https://[::ffff:127.0.0.1]/mapped",
            "https://[fe80::1]/linklocal",
            "https://[fc00::1]/ula",
            "https://localhost/api",
            "https://metadata.google.internal/computeMetadata",
            "https://user:pass@hooks.example.com/x",
            "https://2130706433/decimal-loopback",
        ];
        for url in blocked {
            assert!(
                validate_webhook_url(url).is_err(),
                "expected SSRF block for {url}"
            );
        }

        assert!(validate_webhook_url("https://hooks.example.com/usdt").is_ok());
        assert!(validate_webhook_url("https://1.1.1.1/webhook").is_ok());
    }
}
