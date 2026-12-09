# Mathematical Algorithms, Logarithmic Models & Complexity Analysis (`v0.3.0`)

Every statistical, temporal, cryptographic, parsing, and resilience algorithm in `usdtapi` is implemented in pure, zero-`unsafe` Rust (`#![forbid(unsafe_code)]`) with explicit time/space bounds.

---

## 1. Ten-Stage Composable Quality & Validator Pipeline (`src/quality.rs`)

### 1.1 Why Standard Mean/StdDev (and Unweighted/Unfiltered Median) Fail
- Arithmetic mean and standard deviation have a **0% breakdown point**: a single 10x Rial/Toman typo (`2,985,400` vs `298,540`) destroys the mean.
- Computing `median`/`MAD` *before* removing stale quotes lets a frozen aggregator majority hijack the median and falsely evict live exchanges.
- Treating thin OTC brokers equally to deep L2 orderbooks lets slower broker quotes outvote live orderbook price discovery.

### 1.2 Pipeline Stages (`V1`–`V10`)

Let $\mathcal{Q} = \{q_1, \dots, q_N\}$ be the merged raw quotes from 11 Tier-1 direct exchanges and Tier-2 TGJU enrichment. Every stage emits structured counts exposed live via `GET /api/v1/usdt/validators` and Prometheus `usdtapi_validator_decisions{validator,outcome}`.

1. **`v1_blocklist` ($O(N \log N)$, `pre_filter`):**
   Canonical slug deduplication (preferring fresher quote when $|t_a - t_b| > 60\text{s}$, else `Tier1Direct < Tier2Aggregator`), followed by manual `allowlist` / `blocklist` policy overrides.
2. **`v2_quote_sanity` ($O(N)$, `pre_filter`):**
   Drops non-positive prices (`NO_QUOTE`), missing Tier-2 timestamps, and stale quotes ($\text{age}_i > \text{max\_stale\_minutes}$) **before** statistical estimation so frozen aggregators cannot poison the median or MAD.
3. **`v3_freshness_clock` ($O(N)$, `pre_filter`):**
   Clamps future-skewed upstream clocks ($t_i > t_{\text{now}} + \Delta_{\text{skew}} \Rightarrow t^{\text{eff}}_i = t_{\text{now}}$) and flags delayed quotes ($\text{age}_i > \text{stale\_warn\_minutes}$).
4. **`v4_unit_rescale_10x` ($O(N)$, `normalize`):**
   Against the fresh rough median $M_0$, independently checks `ask` and `bid` for 10x / 0.1x Rial-Toman unit errors:
   $$P'_i = \begin{cases} \lfloor (P_i + 5)/10 \rfloor, & \text{if } \frac{P_i}{M_0} \in [5.0,\ 20.0] \\ 10 \cdot P_i, & \text{if } \frac{P_i}{M_0} \in [0.05,\ 0.20] \\ P_i, & \text{otherwise} \end{cases}$$
5. **`v5_frozen_quote` ($O(N)$, `temporal`):**
   Maintains a bounded inline 12-tick `QualityMemory` ring per exchange slug. If a connector repeats the exact same `ask_toman` for $\ge \text{max\_frozen\_ticks}$ consecutive ticks while at least 2 peers have moved by $> 0.3\%$, it is excluded as `FROZEN_QUOTE`.
6. **`v6_tick_velocity` ($O(N)$, `temporal`):**
   Compares each connector's single-tick percentage jump against `max_tick_jump_pct`. If an exchange spikes unilaterally ($> 8\%$ by default) while peers do not corroborate the move, it is excluded as `TICK_VELOCITY_SPIKE`.
7. **`v7_weighted_mad_z` ($O(N \log N)$, `cross_sectional`):**
   Applies source-tier weights $w_i \in \{100\text{ (Orderbook)},\ 40\text{ (OtcBroker)},\ 25\text{ (Aggregator)}\}$ and computes the liquidity-weighted median $M_w$, symmetric logarithmic return in basis points, Iglewicz–Hoaglin Modified Z-Score, bounded adaptive MAD band, and Orderbook-anchored flash-volatility guard:
   $$\text{log\_dev\_bps}_i = 10\,000 \cdot \ln\!\left(\frac{P'_i}{M_w}\right), \qquad Z^{\text{mod}}_i = \frac{0.67448975 \cdot (P'_i - M_w)}{\text{MAD}}$$
   $$\text{Band}_{\%} = \min\!\Big(\text{Band}_{\max},\ \max\!\big(\tau_{\text{floor}},\ k_{\text{MAD}} \cdot \text{MAD}_{\%}\big)\Big)$$
   $$\sigma_{\log,\text{bps}} = \sqrt{\frac{1}{|\mathcal{T}|} \sum_{i \in \mathcal{T}} \left(10^4 \cdot \ln\!\frac{P'_i}{M_{\mathcal{T}}}\right)^2}$$
   When $\ge 2$ fresh Orderbook Tier-1 exchanges jump $> 3\%$ vs $M_{\text{prev}}$ and diverge $> 2.5\%$ from the unweighted median, `volatile = true` anchors both $M$ and $\text{MAD}$ strictly to Orderbook Tier-1 quotes so lagging Tier-2/OTC quotes cannot drag the median or inflate $\text{MAD}$.
8. **`v8_book_integrity` ($O(N)$, `cross_sectional`):**
   Validates `bid` independently from `ask` ($\text{spread}_{\%,i} = (\text{ask}_i - \text{bid}_i)/\text{ask}_i \times 100$): drops inverted bids (`bid > ask`), phantom wide bids (`spread > max_spread_pct`), flags zero-spread quotes (`ZERO_SPREAD`), and checks 24h `high`/`low` corridor consistency (`CORRIDOR_BREACH`).
9. **`v9_quorum_drift` ($O(N)$, `post_score`):**
   Verifies trusted exchange count against `min_trusted`, computes `quorum_tier` (`full | tier1_only | degraded`), and detects sudden trusted-set membership churn (`QUORUM_CHURN`).
10. **`v10_trust_and_arb` ($O(T^2)$ with $T \le 50$, `post_score`):**
    Updates per-exchange EWMA `trust_score` ($\in [0, 100]$) across ticks and computes net-of-fee cross-exchange arbitrage opportunities:
    $$\text{gross\_bps} = 10\,000 \cdot \frac{\text{bid}_{\text{sell}} - \text{ask}_{\text{buy}}}{\text{ask}_{\text{buy}}}, \qquad \text{net\_bps} = \text{gross\_bps} - \text{fee\_bps}$$

---

## 2. Circuit Breaker: Exponential Backoff with Full Jitter (`src/poller.rs`)

Each of the 14 `SourceId`s owns an independent 3-state circuit breaker (`Closed -> Open -> HalfOpen`) seeded with a unique per-source 64-bit Xorshift PRNG state:

$$\text{cap}(k) = \min\!\left(T_{\max},\ T_{\text{base}} \cdot 2^{\min(k - 1,\, 10)}\right), \qquad \text{delay}(k) = \max\!\Big(5,\ \text{Uniform}\!\big(0,\ \text{cap}(k)\big)\Big)$$

with $T_{\text{base}} = 15\text{s}$ and $T_{\max} = 600\text{s}$.

---

## 3. Pure-Rust Cryptographic Signing & Logarithmic Latency Histograms

- **FIPS 180-4 SHA-256 + RFC 2104 HMAC-SHA256 (`src/alerts.rs`):** Implemented in zero-`unsafe` pure Rust without external crypto crates, verified against official **RFC 4231 Test Cases 1, 2, and 6**. Webhook payloads sign `"{timestamp}.{json_body}"` into `X-UsdtApi-Signature-256: sha256=<hex>`.
- **Logarithmic Prometheus Latency Buckets (`src/api/metrics.rs`):** 11 log-spaced bounds $\{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, +\infty\}\text{s}$ spanning $3.3$ orders of magnitude.

---

## 4. Exact Integer Money Math & Zero-Crate Calendar / HTML Algorithms

- **Exact Scaled Arithmetic (`src/domain.rs`, `src/catalog.rs`, `src/convert.rs`):**
  - Toman/Rial stored as exact `i64`; Rial-to-Toman rounds half-up: $\lfloor (\text{rial} + 5)/10 \rfloor$.
  - Crypto USD parsed directly from ASCII decimals into micro-USD (`i64`, $10^{-6}$ USD).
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
| **Rate Limiter** | Bounded Token Bucket (`HashMap`) | **$O(1)$** amortized | $O(\min(K, 50\,000))$ | Bounded eviction defeats IP-spoof OOM |
| **Prometheus Metrics** | Atomic Counters + 11 Log Buckets | **$O(1)$** | **$O(1)$** | Lock-free `AtomicU64` (`Relaxed`) |
| **Bearer Auth** | Fixed-size Mixing Digest + `ConstantTimeEq` | $O(L)$ constant-time | $O(1)$ | Immune to length & byte timing leaks |
| **TGJU HTML Parser** | Single-Pass Streaming State Machine | $O(N)$ bytes | $O(N)$ | Zero regex, immune to `ReDoS` |
| **Jalali / RFC 3339** | Hinnant + Borkowski Integer Cycles | **$O(1)$** | **$O(1)$** | Zero `chrono`/`tzdata` crates |
| **SQLite Write Queue** | Single-Writer WAL Actor (`mpsc(256)`) | $O(\log R)$ indexed | Bounded `256` cmds | Zero `SQLITE_BUSY` write contention |
