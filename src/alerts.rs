//! Atomic price-crossing alert rules, WHATWG-aligned anti-SSRF webhook validation,
//! and connect-time DNS-validated webhook delivery (defeating DNS rebinding).

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use reqwest::Client;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use serde::{Deserialize, Serialize};
use tracing::warn;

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

/// Strictly validate an optional outbound webhook URL using WHATWG `reqwest::Url::parse`.
///
/// Defeats parser-differential SSRF (`localhost.`, backslashes `\`, octal/shorthand IPv4
/// `0177.0.0.1`/`127.1`, IPv4-compatible/NAT64/6to4/Teredo/site-local IPv6, credentials,
/// and non-443 ports). Connect-time DNS rebinding is separately defeated by [`SsrfSafeDnsResolver`].
pub fn validate_webhook_url(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 512 {
        return Err("webhook_url must be 1..=512 bytes".to_owned());
    }
    if trimmed.bytes().any(|b| b < 0x21 || b == 0x7F) {
        return Err("webhook_url must not contain whitespace or control bytes".to_owned());
    }
    if trimmed.contains('\\') {
        return Err("webhook_url must not contain backslashes".to_owned());
    }

    let parsed = reqwest::Url::parse(trimmed).map_err(|_| "malformed webhook_url".to_owned())?;
    if parsed.scheme() != "https" {
        return Err("webhook_url must use https:// scheme".to_owned());
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err("webhook_url must not contain embedded credentials".to_owned());
    }
    if let Some(port) = parsed.port()
        && port != 443
    {
        return Err("webhook_url may only target standard HTTPS port 443".to_owned());
    }

    let host_str = parsed
        .host_str()
        .ok_or_else(|| "webhook_url missing host".to_owned())?;
    let host_clean = host_str
        .trim_start_matches('[')
        .trim_end_matches(']')
        .trim_end_matches('.')
        .to_ascii_lowercase();

    if host_clean.is_empty() {
        return Err("webhook_url missing host".to_owned());
    }

    // WHATWG Url::parse canonicalizes octal/hex/decimal/shorthand IPv4 and IPv6 literals!
    if let Ok(ip) = host_clean.parse::<IpAddr>() {
        if !is_globally_routable_ip(ip) {
            return Err("webhook_url IP address is not globally routable".to_owned());
        }
        return Ok(parsed.to_string());
    }

    // Block forbidden internal hostnames (after stripping trailing DNS root dot)
    let tld_blocked = host_clean.rsplit('.').next().is_some_and(|tld| {
        matches!(
            tld,
            "local" | "internal" | "localhost" | "arpa" | "lan" | "home" | "corp"
        )
    });
    if host_clean == "localhost"
        || tld_blocked
        || !host_clean.contains('.')
        || host_clean == "metadata.google.internal"
    {
        return Err("webhook_url targets a forbidden internal hostname".to_owned());
    }

    Ok(parsed.to_string())
}

/// Custom `reqwest::dns::Resolve` validating EVERY resolved IP at connect time to defeat DNS rebinding.
#[derive(Debug, Default)]
pub struct SsrfSafeDnsResolver;

impl Resolve for SsrfSafeDnsResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str().to_owned();
        Box::pin(async move {
            let addrs = tokio::net::lookup_host((host.as_str(), 443))
                .await
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)?;

            let mut safe: Vec<SocketAddr> = Vec::new();
            for addr in addrs {
                if !is_globally_routable_ip(addr.ip()) {
                    return Err(Box::new(std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        format!("SSRF blocked non-public resolved IP for {host}"),
                    ))
                        as Box<dyn std::error::Error + Send + Sync>);
                }
                safe.push(addr);
            }

            if safe.is_empty() {
                return Err(Box::new(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    format!("no public IP resolved for {host}"),
                ))
                    as Box<dyn std::error::Error + Send + Sync>);
            }

            let iter: Addrs = Box::new(safe.into_iter());
            Ok(iter)
        })
    }
}

/// Build a dedicated SSRF-hardened `reqwest::Client` for outbound alert webhook delivery:
/// - `redirect::Policy::none()` (no redirect-to-internal SSRF)
/// - `https_only(true)`
/// - Connect-time [`SsrfSafeDnsResolver`] (defeats DNS rebinding)
/// - Short `3s` connect / `5s` total timeout, zero proxy leakage (`no_proxy`).
pub fn build_webhook_client() -> Result<Client, String> {
    Client::builder()
        .user_agent(concat!("usdtapi-webhook/", env!("CARGO_PKG_VERSION")))
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(5))
        .https_only(true)
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .dns_resolver(Arc::new(SsrfSafeDnsResolver))
        .build()
        .map_err(|e| format!("failed to build webhook HTTP client: {e}"))
}

/// Deliver a triggered alert payload via HTTPS POST using the SSRF-hardened webhook client.
#[derive(Serialize)]
struct WebhookBody<'a> {
    event: &'static str,
    alert_id: i64,
    label: &'a str,
    metric: AlertMetric,
    direction: AlertDirection,
    target_toman: i64,
    observed_toman: i64,
    fired_at_unix: i64,
}

/// Returns `true` on `2xx` delivery, `false` otherwise.
pub async fn deliver_webhook(client: &Client, alert: &TriggeredAlert) -> bool {
    let Some(ref url) = alert.webhook_url else {
        return false;
    };
    let Ok(validated) = validate_webhook_url(url) else {
        warn!(
            alert_id = alert.alert_id,
            "refusing to deliver alert to invalid webhook_url"
        );
        return false;
    };

    let body = WebhookBody {
        event: "usdtapi.alert.triggered",
        alert_id: alert.alert_id,
        label: &alert.label,
        metric: alert.metric,
        direction: alert.direction,
        target_toman: alert.target_toman,
        observed_toman: alert.observed_toman,
        fired_at_unix: alert.fired_at_unix,
    };

    match client.post(&validated).json(&body).send().await {
        Ok(res) if res.status().is_success() => true,
        Ok(res) => {
            warn!(
                alert_id = alert.alert_id,
                status = res.status().as_u16(),
                "alert webhook delivery rejected by remote endpoint"
            );
            false
        }
        Err(err) => {
            warn!(alert_id = alert.alert_id, error = %err, "alert webhook delivery failed");
            false
        }
    }
}

/// Returns `true` ONLY if `ip` is globally routable (strict allowlist for IPv6 global unicast
/// `2000::/3` minus all special-purpose/transition/NAT64/6to4/Teredo/doc prefixes).
pub fn is_globally_routable_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_public_ipv4(v4),
        IpAddr::V6(v6) => is_public_ipv6(v6),
    }
}

const fn is_public_ipv4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _d] = ip.octets();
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

const fn is_public_ipv6(ip: Ipv6Addr) -> bool {
    let [s0, s1, _s2, _s3, _s4, _s5, _s6, _s7] = ip.segments();
    // Allowlist ONLY IANA Global Unicast `2000::/3` (automatically rejects ::, ::1,
    // IPv4-compatible ::/96, IPv4-mapped ::ffff:0:0/96, NAT64 64:ff9b::/96 & 64:ff9b:1::/48,
    // discard 100::/64, ULA fc00::/7, link-local fe80::/10, site-local fec0::/10, multicast ff00::/8).
    if (s0 & 0xE000) != 0x2000 {
        return false;
    }
    // Reject Teredo (2001:0000::/32), Benchmarking (2001:0002::/48), ORCHID (2001:0010::/28),
    // Documentation (2001:0db8::/32), and 6to4 (2002::/16).
    if s0 == 0x2001 && (s1 == 0x0000 || s1 == 0x0002 || s1 == 0x0db8 || (s1 & 0xFFF0) == 0x0010) {
        return false;
    }
    if s0 == 0x2002 {
        return false;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ssrf_validator_blocks_all_private_parser_differential_and_ipv6_vectors() {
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
            "https://[::127.0.0.1]/compat",
            "https://[64:ff9b::127.0.0.1]/nat64",
            "https://[2002:7f00:1::]/6to4",
            "https://[2001:db8::1]/doc",
            "https://[fe80::1]/linklocal",
            "https://[fec0::1]/sitelocal",
            "https://[fc00::1]/ula",
            "https://localhost/api",
            "https://localhost./api",
            "https://metadata.google.internal./computeMetadata",
            "https://svc.local./hook",
            "https://x.home.arpa./hook",
            "https://169.254.169.254\\x.com/latest/meta-data/",
            "https://0177.0.0.1/octal",
            "https://127.1/shorthand",
            "https://127.0x0.0.1/hex",
            "https://user:pass@hooks.example.com/x",
            "https://2130706433/decimal-loopback",
            "https://hooks.example.com:8443/non-standard-port",
        ];
        for url in blocked {
            assert!(
                validate_webhook_url(url).is_err(),
                "expected SSRF block for {url}"
            );
        }

        assert!(validate_webhook_url("https://hooks.example.com/usdt").is_ok());
        assert!(validate_webhook_url("https://1.1.1.1/webhook").is_ok());
        assert!(validate_webhook_url("https://[2606:4700:4700::1111]/hook").is_ok());
    }
}
