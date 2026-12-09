# Mathematical Algorithms, Logarithmic Models & Complexity Analysis (`v0.3.1`)

Every statistical, temporal, cryptographic, parsing, and resilience algorithm in `usdtapi` is implemented in pure, zero-`unsafe` Rust (`#![forbid(unsafe_code)]`) with explicit time/space bounds.

---

## 1. Ten-Stage Composable Quality & Validator Pipeline (`src/quality.rs`)

### 1.1 Why Standard Mean/StdDev (and Unweighted/Unfiltered Median) Fail
- Arithmetic mean and standard deviation have a **0% breakdown point**: a single 10x Rial/Toman typo (`2,985,400` vs `298,540`) destroys the mean.
- Computing `median`/`MAD` *before* removing stale quotes lets a frozen aggregator majority hijack the median and falsely evict live exchanges.
- Treating thin OTC brokers equally to deep L2 orderbooks lets slower broker quotes outvote live orderbook price discovery.

### 1.2 Pre-Stage Deduplication & Pipeline Stages (`V1`–`V10`)

Let $\mathcal{Q} = \{q_1, \dots, q_N\}$ be the merged raw quotes from 11 Tier-1 direct exchanges (7 Orderbooks + 4 OTC/Brokers) and Tier-2 TGJU enrichment. Before `V1`, raw quotes undergo future-skew timestamp clamping (`ts > now + max_future_skew_minutes * 60 => now`) and canonical slug deduplication preferring: (1) valid positive ask (`ask_toman > 0`), (2) fresh over stale, (3) **`Tier1Direct` over `Tier2Aggregator` whenever both candidates are fresh**, (4) newer clamped timestamp, (5) higher tier, and (6) higher bid. Every stage emits structured counts exposed live via `GET /api/v1/usdt/validators` and Prometheus `usdtapi_validator_decisions{validator,outcome}`.

1. **`v1_blocklist` ($O(N)$, `pre_filter`):**
   Applies manual `allowlist` / `blocklist` policy overrides (rejecting blocked non-allowlisted slugs as `BLOCKED`, tagging `allowlisted` and `otc_weighted` flags).
2. **`v2_quote_sanity` ($O(N)$, `pre_filter`):**
   Rejects non-positive asks (`ask_toman <= 0`) immediately as `NO_QUOTE`, and enforces the post-rescale sanity corridor `[10_000 ..= 50_000_000]` IRT (rejecting out-of-corridor values as `NO_QUOTE` unless allowlisted).
3. **`v3_freshness_clock` ($O(N)$, `pre_filter`):**
   Flags quotes whose pre-dedup timestamp was clamped (`future_skew_clamped`), rejects missing Tier-2 timestamps and stale quotes ($\text{age}_i > \text{max\_stale\_minutes}$) as `STALE` **before** statistical estimation, and flags quotes with $\text{age}_i \ge \text{stale\_warn\_minutes}$ as `delayed`.
4. **`v4_unit_rescale_10x` ($O(N)$, `normalize`):**
   Against the fresh rough median $M_0$ (or `previous_median_toman` when $\le 2$ fresh candidates exist), independently checks `ask` and `bid` for 10x / 0.1x Rial-Toman unit errors **before** flash-volatility detection, attaching `unit_rescaled_ask` / `unit_rescaled_bid`:
   $$P'_i = \begin{cases} \lfloor (P_i + 5)/10 \rfloor, & \text{if } \frac{P_i}{M_0} \in [5.0,\ 20.0] \\ 10 \cdot P_i, & \text{if } \frac{P_i}{M_0} \in [0.05,\ 0.20] \\ P_i, & \text{otherwise} \end{cases}$$
5. **`v5_frozen_quote` ($O(N)$, `temporal`):**
   Maintains a bounded inline 12-tick `QualityMemory` ring per exchange slug. `unchanged_streak` advances **only on fresh polls** (`source_updated = true`) so slower-cadence cached sources are never penalized by faster peer ticks. When `(ask, bid, high, low)` remains identical for $\ge \text{max\_frozen\_polls}$ (default `10`, bounds `3..=100`) consecutive fresh polls while the Orderbook peer median moved $\ge 50\text{ bps}$, the quote is excluded as `FROZEN_QUOTE`; half-threshold (`>= max(max_frozen_polls / 2, 2)` and peer drift `>= 25 bps`) attaches `frozen_warning`.
6. **`v6_tick_velocity` ($O(N)$, `temporal`):**
   Evaluates single-exchange log jumps $|10\,000 \cdot \ln(\text{ask}_t / \text{ask}_{t-1})| > \text{max\_velocity\_bps}$ (default `300.0`, bounds `50.0..=5000.0`) within $\Delta t \in [0, 60]\text{s}$. If fewer than `50%` of eligible Orderbook peers (minimum `2`) moved beyond threshold in the same direction, the quote is excluded as `VELOCITY_SPIKE` and quarantined across un-polled cached ticks until re-polled or the 60s window expires.
7. **`v7_weighted_mad_z` ($O(N \log N)$, `cross_sectional`):**
   Applies source-kind weights $w_i \in \{100\text{ (Orderbook)},\ 40\text{ (OtcBroker)},\ 25\text{ (Aggregator)}\}$ and computes the liquidity-weighted median $M_w$, symmetric logarithmic return in basis points, Iglewicz–Hoaglin Modified Z-Score, bounded adaptive MAD band, and Orderbook-only flash-volatility majority override:
   $$\text{log\_dev\_bps}_i = 10\,000 \cdot \ln\!\left(\frac{P'_i}{M_w}\right), \qquad Z^{\text{mod}}_i = \frac{0.67448975 \cdot (P'_i - M_w)}{\text{MAD}}$$
   $$\text{Band}_{\%} = \min\!\Big(\text{Band}_{\max},\ \max\!\big(\tau_{\text{floor}},\ k_{\text{MAD}} \cdot \text{MAD}_{\%}\big)\Big)$$
   $$\sigma_{\log,\text{bps}} = \sqrt{\frac{1}{|\mathcal{T}|} \sum_{i \in \mathcal{T}} \left(10^4 \cdot \ln\!\frac{P'_i}{M_{\mathcal{T}}}\right)^2}$$
   When Orderbook flash-volatility triggers, both $M$ and $\text{MAD}$ anchor strictly to fresh Orderbook Tier-1 quotes so lagging Tier-2/OTC quotes cannot drag the median or inflate $\text{MAD}$. Exceeding $\pm \text{Band}_{\%}$ excludes the quote as `OUTLIER`.
8. **`v8_book_integrity` ($O(N)$, `cross_sectional`):**
   Validates `bid` independently from `ask` ($\text{spread}_{\%,i} = (\text{ask}_i - \text{bid}_i)/\text{ask}_i \times 100$): drops inverted bids (`bid > ask`) and excessive spreads (`spread_pct > max_spread_pct`) with `bad_bid_dropped`, drops phantom bids deviating $> 2.5\%$ from the peer median valid bid with `phantom_bid_dropped`, flags zero-spread Orderbooks (`bid == ask`) with `zero_spread`, and checks 24h `high`/`low` corridor consistency (`±2%` tolerance) with `out_of_24h_range`.
9. **`v9_quorum_drift` ($O(N)$, `post_score`):**
   Verifies trusted exchange count against `min_trusted`, classifies `quorum_tier` (`full | tier1_only | tier2_only | degraded`), and sets `stats.quorum_drift = true` when the final median jumps $> 100\text{ bps}$ vs the previous median while surviving exchanges moved $< 20\text{ bps}$ (pure exchange set-membership churn).
10. **`v10_trust_and_arb` ($O(T^2)$ with $T \le 50$, `post_score`):**
    Updates per-exchange EWMA `trust_score` ($\alpha = 0.25$, clamped to $[0, 100]$, updated on fresh polls or first observation) and scans net-of-fee cross-exchange arbitrage opportunities across non-delayed, non-frozen trusted books using `default_arb_fee_bps` (default `35.0`):
    $$\text{gross\_bps} = 10\,000 \cdot \frac{\text{bid}_{\text{sell}} - \text{ask}_{\text{buy}}}{\text{ask}_{\text{buy}}}, \qquad \text{net\_bps} = \text{gross\_bps} - \text{fee\_bps}$$

---

## 2. Circuit Breaker: Exponential Backoff with Full Jitter (`src/poller.rs`)

Each of the 14 `SourceId`s owns an independent 3-state circuit breaker (`Closed -> Open -> HalfOpen`) seeded with a unique per-source 64-bit Xorshift PRNG state:

$$\text{cap}(k) = \min\!\left(T_{\max},\ T_{\text{base}} \cdot 2^{\min(k - 1,\, 10)}\right), \qquad \text{delay}(k) = \max\!\Big(5,\ \text{Uniform}\!\big(0,\ \text{cap}(k)\big)\Big)$$

with $T_{\text{base}} = 15\text{s}$ and $T_{\max} = 600\text{s}$.

---

## 3. Pure-Rust Cryptographic Signing & Logarithmic Latency Histograms

- **FIPS 180-4 SHA-256 + RFC 2104 HMAC-SHA256 (`src/alerts.rs`):** Implemented in zero-`unsafe` pure Rust without external crypto crates, verified against official **RFC 4231 Test Cases 1, 2, and 6**. Webhook payloads emit `X-UsdtApi-Timestamp`, stable retry-idempotent `X-UsdtApi-Delivery-Id` (`dlv_{alert_id}_{fired_at_unix}`), `X-UsdtApi-Attempt` (`1..=3`), and (when `USDTAPI_WEBHOOK_SECRET` is configured) `X-UsdtApi-Signature-256: sha256=<hex>` over `"{timestamp}.{json_body}"`.
- **Logarithmic Prometheus Latency Buckets (`src/api/metrics.rs`):** 11 log-spaced bounds $\{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, +\infty\}\text{s}$ spanning $3.3$ orders of magnitude.

---

## 4. Exact Integer Money Math & Zero-Crate Calendar / HTML Algorithms

- **Exact Scaled Arithmetic (`src/domain.rs`, `src/catalog.rs`, `src/convert.rs`):**
  - Toman/Rial stored as exact `i64`; Rial-to-Toman rounds half-up: $\lfloor (\text{rial} + 5)/10 \rfloor$.
  - Crypto USD parsed directly from ASCII decimals into micro-USD (`i64`, $10^{-6}$ USD), falling back to full-precision `price_usd` for sub-cent tokens.
  - Sub-10-Toman fiats (e.g., `JPY` quoted per 100 JPY in TGJU -> `divisor = 1000`, `unit_multiplier = 100`; `IQD`, `AMD`, `KRW`) store exact `price_micro_toman` (`i64`, $10^{-6}$ IRT) so cross-pair conversions preserve full precision with zero IEEE-754 drift.
- **$O(1)$ Gregorian & Jalali Calendar (`src/jalali.rs`):** Howard Hinnant 400-year Gregorian era + Kazimierz Borkowski 33-year Solar Hijri cycle at fixed `UTC+03:30`, plus zero-crate RFC 3339 UTC timestamp parser.
- **Zero-Regex $O(N)$ Streaming HTML Scanner (`src/sources/tgju_html.rs`):** Single-pass byte state machine immune to `ReDoS`.

---

## 5. Time & Space Complexity Matrix

| Component | Algorithm | Time Complexity | Space Complexity | Notes |
|---|---|---|---|---|
| **10-Stage Quality Pipeline** | Pre-filtered Weighted Median + MAD + Ring Memory | $O(N \log N + T^2)$ | $O(N)$ | $N \le 100$, $T \le 50$; $< 100\ \mu\text{s}$ |
| **Snapshot Read (HTTP)** | `tokio::sync::watch::Receiver::borrow()` | **$O(1)$** | **$O(1)$** | Lock-free `Arc::clone()`, zero upstream I/O |
| **Alert Idle-Tick Pre-Filter** | In-Memory `RwLock<Vec<AlertWatermark>>` | $O(A)$ RAM | $O(A)$ | **Zero SQLite writes/locks** on idle ticks |
| **HMAC-SHA256 Signing** | Pure-Rust FIPS 180-4 + RFC 2104 | $O(B)$ bytes | $O(B)$ | Verified vs RFC 4231 vectors; 0 crates |
| **Rate Limiter & Auth Lockout** | Bounded Token Bucket + Failure Map (`HashMap`) | **$O(1)$** amortized | $O(\min(K, 50\,000) + \min(F, 10\,000))$ | Bounded eviction defeats IP-spoof OOM |
| **Prometheus Metrics** | Atomic Counters + 11 Log Buckets | **$O(1)$** | **$O(1)$** | Lock-free `AtomicU64` (`Relaxed`) |
| **Bearer Auth** | Fixed-size Mixing Digest + `ConstantTimeEq` | $O(L)$ constant-time | $O(1)$ | Immune to length & byte timing leaks |
| **TGJU HTML Parser** | Single-Pass Streaming State Machine | $O(N)$ bytes | $O(N)$ | Zero regex, immune to `ReDoS` |
| **Jalali / RFC 3339** | Hinnant + Borkowski Integer Cycles | **$O(1)$** | **$O(1)$** | Zero `chrono`/`tzdata` crates |
| **SQLite Write Queue** | Single-Writer WAL Actor (`mpsc(256)`) | $O(\log R)$ indexed | Bounded `256` cmds | Zero `SQLITE_BUSY` write contention |
