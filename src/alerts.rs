//! Atomic price-crossing alert rules, WHATWG-aligned anti-SSRF webhook validation,
//! and connect-time DNS-validated webhook delivery (defeating DNS rebinding).

use std::collections::HashMap;
use std::fmt::Write as _;
#[cfg(feature = "server")]
use std::net::SocketAddr;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
#[cfg(feature = "server")]
use std::sync::Arc;
#[cfg(feature = "server")]
use std::time::Duration;

#[cfg(feature = "server")]
use reqwest::Client;
#[cfg(feature = "server")]
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;
#[cfg(feature = "server")]
use tracing::warn;

use crate::domain::{MarketSnapshot, UsdtStats};

fn default_alert_asset() -> String {
    "USDT".to_owned()
}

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

/// Persisted price alert rule (supports `USDT` and any asset in `MarketSnapshot`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AlertRule {
    pub id: i64,
    pub label: String,
    #[serde(default = "default_alert_asset")]
    pub asset: String,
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
    #[serde(default = "default_alert_asset")]
    pub asset: String,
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
    #[serde(default = "default_alert_asset")]
    pub asset: String,
    pub metric: AlertMetric,
    pub direction: AlertDirection,
    pub target_toman: i64,
    pub observed_toman: i64,
    pub fired_at_unix: i64,
    pub webhook_url: Option<String>,
}

/// Extract a symbol -> integer Toman map for all non-USDT assets in `snap` (for multi-asset alerts).
pub fn snapshot_asset_prices(snap: &MarketSnapshot) -> HashMap<String, i64> {
    let mut map = HashMap::with_capacity(snap.crypto.len() + snap.gold.len() + snap.fiat.len());
    for c in snap.crypto.iter() {
        if c.price_toman > 0 {
            map.insert(c.symbol.to_ascii_uppercase(), c.price_toman);
        }
    }
    for a in snap.gold.iter().chain(snap.fiat.iter()) {
        if let Some(p) = a.price_toman.filter(|&v| v > 0) {
            map.insert(a.symbol.to_ascii_uppercase(), p);
        }
    }
    map
}

/// Strictly validate an optional outbound webhook URL using WHATWG `reqwest::Url::parse`.
///
/// Defeats parser-differential SSRF (`localhost.`, backslashes `\`, octal/shorthand IPv4
/// `0177.0.0.1`/`127.1`, IPv4-compatible/NAT64/6to4/Teredo/site-local IPv6, credentials,
/// and non-443 ports). Connect-time DNS rebinding is separately defeated by [`SsrfSafeDnsResolver`].
#[cfg(feature = "server")]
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
#[cfg(feature = "server")]
#[derive(Debug, Default)]
pub struct SsrfSafeDnsResolver;

#[cfg(feature = "server")]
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
#[cfg(feature = "server")]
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
#[cfg(feature = "server")]
#[derive(Serialize)]
struct WebhookBody<'a> {
    event: &'a str,
    alert_id: i64,
    label: &'a str,
    asset: &'a str,
    metric: AlertMetric,
    direction: AlertDirection,
    target_toman: i64,
    observed_toman: i64,
    fired_at_unix: i64,
}

/// Backwards-compatible single-attempt webhook delivery wrapper.
#[cfg(feature = "server")]
pub async fn deliver_webhook(client: &Client, alert: &TriggeredAlert) -> bool {
    deliver_webhook_with_retry(client, alert, None, "usdtapi.alert.triggered", 1).await
}

/// Classify whether a non-2xx HTTP status from a webhook receiver is transient and safe to retry.
///
/// Retries ONLY `408 Request Timeout`, `429 Too Many Requests`, and `5xx` server errors.
/// Never retries `3xx` redirects (permanent because `redirect::Policy::none()`) or other `4xx` errors.
pub const fn is_retryable_webhook_status(status: u16) -> bool {
    matches!(status, 408 | 429 | 500..=599)
}

/// Deterministic delivery identifier stable across retries of the same fired alert,
/// enabling receiver-side idempotency via `X-UsdtApi-Delivery-Id`.
pub fn webhook_delivery_id(alert: &TriggeredAlert) -> String {
    format!("dlv_{}_{}", alert.alert_id, alert.fired_at_unix)
}

/// Construct outbound webhook metadata and optional HMAC-SHA256 headers for a specific delivery attempt.
pub fn build_webhook_delivery_headers(
    delivery_id: &str,
    timestamp: &str,
    attempt: u8,
    payload_json: &str,
    secret: Option<&str>,
) -> Vec<(&'static str, String)> {
    let mut headers = Vec::with_capacity(4);
    headers.push(("X-UsdtApi-Timestamp", timestamp.to_owned()));
    headers.push(("X-UsdtApi-Delivery-Id", delivery_id.to_owned()));
    headers.push(("X-UsdtApi-Attempt", attempt.to_string()));
    if let Some(sec) = secret
        && !sec.is_empty()
    {
        let signing_input = format!("{timestamp}.{payload_json}");
        let sig = hmac_sha256_hex(sec.as_bytes(), signing_input.as_bytes());
        headers.push(("X-UsdtApi-Signature-256", format!("sha256={sig}")));
    }
    headers
}

/// Production webhook delivery with:
/// - Pure-Rust RFC 2104 **HMAC-SHA256** signature (`X-UsdtApi-Signature-256: sha256=...`) when `secret` is set
/// - Stable idempotency & replay headers (`X-UsdtApi-Timestamp`, `X-UsdtApi-Delivery-Id`, `X-UsdtApi-Attempt`)
/// - Up to `max_attempts` (capped `1..=3`) exponential retries (`500ms`, `1500ms`) on `408`/`429`/`5xx`/network errors
/// - Re-validation of `webhook_url` & connect-time [`SsrfSafeDnsResolver`] on every attempt.
#[cfg(feature = "server")]
pub async fn deliver_webhook_with_retry(
    client: &Client,
    alert: &TriggeredAlert,
    secret: Option<&str>,
    event_name: &str,
    max_attempts: u8,
) -> bool {
    let Some(ref url) = alert.webhook_url else {
        return false;
    };
    let attempts = max_attempts.clamp(1, 3);

    let body = WebhookBody {
        event: event_name,
        alert_id: alert.alert_id,
        label: &alert.label,
        asset: &alert.asset,
        metric: alert.metric,
        direction: alert.direction,
        target_toman: alert.target_toman,
        observed_toman: alert.observed_toman,
        fired_at_unix: alert.fired_at_unix,
    };
    let Ok(payload_json) = serde_json::to_string(&body) else {
        return false;
    };

    // Compute timestamp & delivery_id ONCE before retrying so receivers can deduplicate retries.
    let ts_str = alert.fired_at_unix.to_string();
    let delivery_id = webhook_delivery_id(alert);

    for attempt in 1..=attempts {
        let Ok(validated) = validate_webhook_url(url) else {
            warn!(
                alert_id = alert.alert_id,
                "refusing to deliver alert to invalid webhook_url"
            );
            return false;
        };

        let mut req = client
            .post(&validated)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(payload_json.clone());

        for (name, val) in
            build_webhook_delivery_headers(&delivery_id, &ts_str, attempt, &payload_json, secret)
        {
            req = req.header(name, val);
        }

        match req.send().await {
            Ok(res) if res.status().is_success() => return true,
            Ok(res) => {
                let status = res.status().as_u16();
                warn!(
                    alert_id = alert.alert_id,
                    attempt, status, "alert webhook delivery rejected by remote endpoint"
                );
                if !is_retryable_webhook_status(status) {
                    return false;
                }
            }
            Err(err) => {
                warn!(
                    alert_id = alert.alert_id,
                    attempt,
                    error = %err,
                    "alert webhook delivery failed"
                );
            }
        }

        if attempt < attempts {
            let backoff_ms = if attempt == 1 { 500 } else { 1500 };
            tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
        }
    }

    false
}

// ---------------------------------------------------------------------------
// Pure-Rust FIPS 180-4 SHA-256 & RFC 2104 HMAC-SHA256 (0 external crates)
// ---------------------------------------------------------------------------

const SHA256_K: [u32; 64] = [
    0x428a_2f98,
    0x7137_4491,
    0xb5c0_fbcf,
    0xe9b5_dba5,
    0x3956_c25b,
    0x59f1_11f1,
    0x923f_82a4,
    0xab1c_5ed5,
    0xd807_aa98,
    0x1283_5b01,
    0x2431_85be,
    0x550c_7dc3,
    0x72be_5d74,
    0x80de_b1fe,
    0x9bdc_06a7,
    0xc19b_f174,
    0xe49b_69c1,
    0xefbe_4786,
    0x0fc1_9dc6,
    0x240c_a1cc,
    0x2de9_2c6f,
    0x4a74_84aa,
    0x5cb0_a9dc,
    0x76f9_88da,
    0x983e_5152,
    0xa831_c66d,
    0xb003_27c8,
    0xbf59_7fc7,
    0xc6e0_0bf3,
    0xd5a7_9147,
    0x06ca_6351,
    0x1429_2967,
    0x27b7_0a85,
    0x2e1b_2138,
    0x4d2c_6dfc,
    0x5338_0d13,
    0x650a_7354,
    0x766a_0abb,
    0x81c2_c92e,
    0x9272_2c85,
    0xa2bf_e8a1,
    0xa81a_664b,
    0xc24b_8b70,
    0xc76c_51a3,
    0xd192_e819,
    0xd699_0624,
    0xf40e_3585,
    0x106a_a070,
    0x19a4_c116,
    0x1e37_6c08,
    0x2748_774c,
    0x34b0_bcb5,
    0x391c_0cb3,
    0x4ed8_aa4a,
    0x5b9c_ca4f,
    0x682e_6ff3,
    0x748f_82ee,
    0x78a5_636f,
    0x84c8_7814,
    0x8cc7_0208,
    0x90be_fffa,
    0xa450_6ceb,
    0xbef9_a3f7,
    0xc671_78f2,
];

/// Pure-Rust FIPS 180-4 SHA-256 digest (zero unsafe, zero external crates).
#[allow(clippy::many_single_char_names)]
pub fn sha256(data: &[u8]) -> [u8; 32] {
    let mut h: [u32; 8] = [
        0x6a09_e667,
        0xbb67_ae85,
        0x3c6e_f372,
        0xa54f_f53a,
        0x510e_527f,
        0x9b05_688c,
        0x1f83_d9ab,
        0x5be0_cd19,
    ];

    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(data.len() + 72);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for block in padded.as_chunks::<64>().0 {
        let mut w = [0u32; 64];
        for (i, chunk) in block.as_chunks::<4>().0.iter().enumerate() {
            w[i] = u32::from_be_bytes(*chunk);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }

        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(SHA256_K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }

        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }

    let mut out = [0u8; 32];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..(i + 1) * 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

/// Pure-Rust RFC 2104 HMAC-SHA256 returning lowercase 64-char hex digest.
pub fn hmac_sha256_hex(key: &[u8], message: &[u8]) -> String {
    let mut key_block = [0u8; 64];
    if key.len() > 64 {
        let hashed = sha256(key);
        key_block[..32].copy_from_slice(&hashed);
    } else {
        key_block[..key.len()].copy_from_slice(key);
    }

    let mut ipad = [0x36u8; 64];
    let mut opad = [0x5cu8; 64];
    for i in 0..64 {
        ipad[i] ^= key_block[i];
        opad[i] ^= key_block[i];
    }

    let mut inner = Vec::with_capacity(64 + message.len());
    inner.extend_from_slice(&ipad);
    inner.extend_from_slice(message);
    let inner_hash = sha256(&inner);

    let mut outer = [0u8; 96];
    outer[..64].copy_from_slice(&opad);
    outer[64..].copy_from_slice(&inner_hash);
    let mac = sha256(&outer);

    let mut hex = String::with_capacity(64);
    for b in mac {
        let _ = write!(hex, "{b:02x}");
    }
    hex
}

/// Constant-time verification of an RFC 2104 HMAC-SHA256 hex signature using `subtle::ConstantTimeEq`.
///
/// Accepts either a raw 64-char hex digest or a `sha256=<hex>` header value.
pub fn verify_hmac_sha256_hex(key: &[u8], message: &[u8], signature: &str) -> bool {
    let trimmed = signature.trim();
    let hex_part = trimmed.strip_prefix("sha256=").unwrap_or(trimmed);
    if hex_part.len() != 64 {
        return false;
    }
    let normalized = hex_part.to_ascii_lowercase();
    let expected = hmac_sha256_hex(key, message);
    bool::from(expected.as_bytes().ct_eq(normalized.as_bytes()))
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
    if (a == 192 && b == 0 && (c == 0 || c == 2))
        || (a == 192 && b == 88 && c == 99)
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
    // Reject Teredo (2001:0000::/32), Benchmarking (2001:0002::/48), AMT (2001:0003::/32),
    // ORCHID (2001:0010::/28), ORCHIDv2 (2001:0020::/28), Documentation (2001:0db8::/32),
    // and 6to4 (2002::/16).
    if s0 == 0x2001
        && (s1 == 0x0000
            || s1 == 0x0002
            || s1 == 0x0003
            || s1 == 0x0db8
            || (s1 & 0xFFF0) == 0x0010
            || (s1 & 0xFFF0) == 0x0020)
    {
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

    #[cfg(feature = "server")]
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

    #[test]
    fn pure_rust_hmac_sha256_matches_rfc_4231_official_test_vectors() {
        // RFC 4231 Test Case 1: Key = 20 bytes of 0x0b, Data = "Hi There"
        let key1 = [0x0bu8; 20];
        assert_eq!(
            hmac_sha256_hex(&key1, b"Hi There"),
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
        );

        // RFC 4231 Test Case 2: Key = "Jefe", Data = "what do ya want for nothing?"
        assert_eq!(
            hmac_sha256_hex(b"Jefe", b"what do ya want for nothing?"),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );

        // RFC 4231 Test Case 6 (long key > 64 bytes): Key = 131 bytes of 0xaa
        let key6 = [0xaau8; 131];
        assert_eq!(
            hmac_sha256_hex(
                &key6,
                b"Test Using Larger Than Block-Size Key - Hash Key First"
            ),
            "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54"
        );

        assert!(verify_hmac_sha256_hex(
            b"Jefe",
            b"what do ya want for nothing?",
            "sha256=5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        ));
        assert!(!verify_hmac_sha256_hex(
            b"Jefe",
            b"what do ya want for nothing?",
            "sha256=0000000000000000000000000000000000000000000000000000000000000000"
        ));
    }

    #[test]
    fn webhook_retry_status_classification_skips_3xx_and_permanent_4xx() {
        assert!(!is_retryable_webhook_status(301));
        assert!(!is_retryable_webhook_status(302));
        assert!(!is_retryable_webhook_status(307));
        assert!(!is_retryable_webhook_status(400));
        assert!(!is_retryable_webhook_status(401));
        assert!(!is_retryable_webhook_status(403));
        assert!(!is_retryable_webhook_status(404));
        assert!(!is_retryable_webhook_status(422));

        assert!(is_retryable_webhook_status(408));
        assert!(is_retryable_webhook_status(429));
        assert!(is_retryable_webhook_status(500));
        assert!(is_retryable_webhook_status(502));
        assert!(is_retryable_webhook_status(503));
        assert!(is_retryable_webhook_status(504));
    }

    #[test]
    fn webhook_delivery_headers_preserve_stable_delivery_id_and_increment_attempt() {
        let alert = TriggeredAlert {
            alert_id: 42,
            label: "tether".to_owned(),
            asset: "USDT".to_owned(),
            metric: AlertMetric::Median,
            direction: AlertDirection::Above,
            target_toman: 300_000,
            observed_toman: 301_000,
            fired_at_unix: 1_770_000_000,
            webhook_url: Some("https://hooks.example.com/alert".to_owned()),
        };
        let dlv_id = webhook_delivery_id(&alert);
        let ts = alert.fired_at_unix.to_string();
        let payload = r#"{"alert_id":42}"#;

        let h1 =
            build_webhook_delivery_headers(&dlv_id, &ts, 1, payload, Some("secret_key_16_bytes"));
        let h2 =
            build_webhook_delivery_headers(&dlv_id, &ts, 2, payload, Some("secret_key_16_bytes"));
        let h3 =
            build_webhook_delivery_headers(&dlv_id, &ts, 3, payload, Some("secret_key_16_bytes"));

        let get = |headers: &[(&str, String)], key: &str| -> String {
            headers
                .iter()
                .find(|(k, _)| *k == key)
                .map(|(_, v)| v.clone())
                .unwrap_or_default()
        };

        assert_eq!(get(&h1, "X-UsdtApi-Delivery-Id"), "dlv_42_1770000000");
        assert_eq!(
            get(&h2, "X-UsdtApi-Delivery-Id"),
            get(&h1, "X-UsdtApi-Delivery-Id")
        );
        assert_eq!(
            get(&h3, "X-UsdtApi-Delivery-Id"),
            get(&h1, "X-UsdtApi-Delivery-Id")
        );

        assert_eq!(get(&h1, "X-UsdtApi-Attempt"), "1");
        assert_eq!(get(&h2, "X-UsdtApi-Attempt"), "2");
        assert_eq!(get(&h3, "X-UsdtApi-Attempt"), "3");

        assert_eq!(
            get(&h1, "X-UsdtApi-Signature-256"),
            get(&h2, "X-UsdtApi-Signature-256")
        );
    }

    #[test]
    fn iana_special_purpose_prefixes_are_blocked_by_anti_ssrf() {
        // IETF protocol assignments 192.0.0.0/24
        assert!(!is_globally_routable_ip(IpAddr::V4(Ipv4Addr::new(
            192, 0, 0, 1
        ))));
        assert!(!is_globally_routable_ip(IpAddr::V4(Ipv4Addr::new(
            192, 0, 0, 254
        ))));
        // 6to4 relay anycast 192.88.99.0/24
        assert!(!is_globally_routable_ip(IpAddr::V4(Ipv4Addr::new(
            192, 88, 99, 1
        ))));
        // ORCHIDv2 2001:20::/28
        assert!(!is_globally_routable_ip(IpAddr::V6(Ipv6Addr::new(
            0x2001, 0x0020, 0, 0, 0, 0, 0, 1
        ))));
        assert!(!is_globally_routable_ip(IpAddr::V6(Ipv6Addr::new(
            0x2001, 0x002f, 0xffff, 0, 0, 0, 0, 1
        ))));
        // AMT 2001:3::/32
        assert!(!is_globally_routable_ip(IpAddr::V6(Ipv6Addr::new(
            0x2001, 0x0003, 0, 0, 0, 0, 0, 1
        ))));

        // Adjacent globally routable addresses remain allowed.
        assert!(is_globally_routable_ip(IpAddr::V4(Ipv4Addr::new(
            192, 0, 1, 1
        ))));
        assert!(is_globally_routable_ip(IpAddr::V4(Ipv4Addr::new(
            192, 88, 98, 1
        ))));
        assert!(is_globally_routable_ip(IpAddr::V6(Ipv6Addr::new(
            0x2001, 0x0030, 0, 0, 0, 0, 0, 1
        ))));
        assert!(is_globally_routable_ip(IpAddr::V6(Ipv6Addr::new(
            0x2001, 0x0004, 0, 0, 0, 0, 0, 1
        ))));
    }
}
