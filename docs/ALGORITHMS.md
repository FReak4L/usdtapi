# Mathematical Algorithms, Logarithmic Models & Complexity Analysis

Every statistical, temporal, parsing, and resilience algorithm in `usdtapi` is implemented in pure, zero-`unsafe` Rust with explicit complexity bounds.

---

## 1. Pre-Filtered Robust Median, MAD & Logarithmic Price Dispersion

### 1.1 Why Standard Mean/StdDev (and Unfiltered Median) Fail in Iranian Crypto Markets
- Arithmetic mean and standard deviation have a **0% breakdown point**: a single 10x Rial/Toman typo (e.g., `2,985,400` instead of `298,540`) destroys the mean.
- Even worse, computing `median` and `MAD` *before* removing stale quotes (a live bug audited in `tetherify/lib/quality.js`) fails when an upstream aggregator freezes: if 53/55 quotes are 8 days stale, the stale majority hijacks the median and flags the 2 live exchanges as outliers.

### 1.2 Seven-Stage Deterministic Quality Pipeline (`src/quality.rs`)

Let $\mathcal{Q} = \{q_1, \dots, q_N\}$ be the merged raw quotes from Tier-1 direct exchanges and Tier-2 aggregators.

1. **Canonical Deduplication ($O(N \log N)$):**
   Group by normalized slug $s = \text{slug}(q_i)$. When two sources report the same exchange, retain the fresher quote if $|t_a - t_b| > 60\text{s}$; otherwise prefer `Tier1Direct < Tier2Aggregator`.
2. **Manual Policy Override ($O(N)$):**
   Apply `allowlist` and `blocklist` before any statistical calculation.
3. **Future-Skew Timestamp Clamping ($O(N)$):**
   Prevent a single misconfigured upstream clock from poisoning staleness across the market:
   $$t^{\text{eff}}_i = \begin{cases} t_{\text{now}}, & \text{if } t_i > t_{\text{now}} + \Delta_{\text{skew}} \\ t_i, & \text{otherwise} \end{cases}, \qquad \text{age}_i = \left\lfloor \frac{\max(0,\ t_{\text{now}} - t^{\text{eff}}_i)}{60} \right\rfloor$$
   Drop every quote with $P_i \le 0$ (`NO_QUOTE`) or $\text{age}_i > \text{max\_stale\_minutes}$ (`STALE`) **before** computing $M$ or $\text{MAD}$.
4. **Independent 10x / 0.1x Unit-Error Rescaling ($O(N)$):**
   Against the fresh rough median $M_0$, independently check both `ask` and `bid`:
   $$P'_i = \begin{cases} \lfloor (P_i + 5)/10 \rfloor, & \text{if } \frac{P_i}{M_0} \in [5.0,\ 20.0] \\ 10 \cdot P_i, & \text{if } \frac{P_i}{M_0} \in [0.05,\ 0.20] \\ P_i, & \text{otherwise} \end{cases}$$
5. **Logarithmic Return, Modified Z-Score & Bounded Adaptive MAD Band ($O(N \log N)$):**
   Let $M = \text{median}(P')$ be the refined reference median. For each fresh candidate $P'_i$:

   - **Symmetric Logarithmic Deviation (in basis points, $\text{bps}$):**
     Unlike linear percentage change (which is asymmetric: $+100\%$ vs $-50\%$), log-return is exact, time-additive, and antisymmetric ($\ln(a/b) = -\ln(b/a)$):
     $$r_i = \ln\!\left(\frac{P'_i}{M}\right), \qquad \text{log\_dev\_bps}_i = 10\,000 \cdot \ln\!\left(\frac{P'_i}{M}\right)$$

   - **Median Absolute Deviation ($\text{MAD}$, 50% breakdown point):**
     $$\text{MAD} = \text{median}_i\!\left(|P'_i - M|\right), \qquad \text{MAD}_{\%} = \frac{\text{MAD}}{M} \times 100$$

   - **Iglewicz–Hoaglin Modified Z-Score:**
     Using the normal consistency factor $\Phi^{-1}(0.75) = 0.6744897501960817$:
     $$Z^{\text{mod}}_i = \frac{0.67448975 \cdot (P'_i - M)}{\text{MAD}}$$

   - **Clamped Adaptive Outlier Band (with both Floor and Ceiling):**
     $$\text{Band}_{\%} = \min\!\Big(\text{Band}_{\max},\ \max\!\big(\tau_{\text{floor}},\ k_{\text{MAD}} \cdot \text{MAD}_{\%}\big)\Big)$$
     Default: $\tau_{\text{floor}} = 2.5\%$, $k_{\text{MAD}} = 3.5$, $\text{Band}_{\max} = 12.0\%$.

   - **Root-Mean-Square Logarithmic Market Dispersion ($\text{bps}$):**
     $$\sigma_{\log,\text{bps}} = \sqrt{\frac{1}{|\mathcal{T}|} \sum_{i \in \mathcal{T}} \left(10^4 \cdot \ln\!\frac{P'_i}{M_{\mathcal{T}}}\right)^2}$$

6. **Flash-Volatility Quorum Guard (`fix #11`):**
   If $|\mathcal{T}_1| \ge 2$ fresh Tier-1 direct exchanges jump $> 3\%$ vs the previous snapshot ($M_{\text{prev}}$) with $\ge 40\%$ Tier-1 consensus and diverge $> 2.5\%$ from the combined median, `usdtapi` enters `volatile = true`, anchors $M = M_{\mathcal{T}_1}$, and computes $\text{MAD}$ **strictly over $\mathcal{T}_1$** so lagging Tier-2 aggregators cannot inflate $\text{MAD}$ and drag the final median backward.

7. **Independent Bid Validation:**
   Validates `bid` separately from `ask`:
   $$\text{spread}_{\%,i} = \frac{\text{ask}_i - \text{bid}_i}{\text{ask}_i} \times 100$$
   Drops `bid` (`BAD_BID_DROPPED`) if $\text{bid}_i > \text{ask}_i$ or $\text{spread}_{\%,i} > \text{max\_spread\_pct}$, while preserving the healthy `ask`.

---

## 2. Circuit Breaker: Exponential Backoff with Full Jitter (`src/poller.rs`)

To prevent synchronized retry storms (thundering herd) against rate-limited upstream exchanges, each `SourceId` owns an independent 3-state machine (`Closed -> Open -> HalfOpen`).

On consecutive failure $k \ge 1$ ($T_{\text{base}} = 15\text{s}$, $T_{\max} = 600\text{s}$):

$$\text{cap}(k) = \min\!\left(T_{\max},\ T_{\text{base}} \cdot 2^{\min(k - 1,\, 10)}\right)$$

$$\text{delay}(k) = \max\!\Big(5,\ \text{Uniform}\!\big(0,\ \text{cap}(k)\big)\Big)$$

The logarithmic recovery growth $\log_2(\text{cap}(k)/T_{\text{base}}) = k - 1$ bounds probe frequency smoothly from $15\text{s} \to 30\text{s} \to 60\text{s} \to 120\text{s} \to 240\text{s} \to 480\text{s} \to 600\text{s}$ using a zero-dependency 64-bit Xorshift PRNG.

| Consecutive Failures $k$ | Exponential Cap $\text{cap}(k)$ | Full-Jitter Interval $[\text{min}, \text{max}]$ | Circuit State |
|---:|---:|---|---|
| `1` | `15 s` | `[5 s, 15 s]` | `Closed` |
| `2` | `30 s` | `[5 s, 30 s]` | `Closed` |
| `3` | `60 s` | `[5 s, 60 s]` | **`Open`** |
| `4` | `120 s` | `[5 s, 120 s]` | `Open` |
| `5` | `240 s` | `[5 s, 240 s]` | `Open` |
| `6` | `480 s` | `[5 s, 480 s]` | `Open` |
| `>= 7` | `600 s` | `[5 s, 600 s]` | `Open` (capped) |

---

## 3. Logarithmic Latency Histograms (`src/api/metrics.rs`)

HTTP request latencies follow a heavy-tailed log-normal distribution. Linear histogram buckets waste precision at low latencies (`< 50 ms`) or overflow on tail spikes (`> 1 s`). `usdtapi` uses **11 logarithmic-spaced Prometheus bounds** spanning $3.3$ orders of magnitude ($\log_{10}(10 / 0.005) \approx 3.30$):

$$B = \{0.005,\ 0.01,\ 0.025,\ 0.05,\ 0.1,\ 0.25,\ 0.5,\ 1.0,\ 2.5,\ 5.0,\ 10.0,\ +\infty\}\ \text{seconds}$$

Quantile estimation in PromQL uses piecewise-linear interpolation across cumulative buckets:
$$\text{histogram\_quantile}\!\left(0.99,\ \text{sum by (le) (rate(usdtapi\_http\_request\_duration\_seconds\_bucket[5m]))}\right)$$

---

## 4. Exact Integer Money Math & Zero-Crate Calendar Algorithms

### 4.1 Exact Scaled Integer Arithmetic (`src/domain.rs`, `src/convert.rs`)
- **Toman / Rial:** Stored as exact `i64` (`ask_rial = ask_toman * 10`; Rial-to-Toman conversion uses half-up integer division $\lfloor (\text{rial} + 5) / 10 \rfloor$).
- **Crypto USD:** Parsed directly from decimal ASCII strings into **micro-USD** (`i64`, $10^{-6}$ USD scale) with half-up 7th-digit rounding, avoiding IEEE-754 binary drift.
- **Cross-Market Toman Valuation:** Computed in widened `i128`:
  $$\text{Price}_{\text{IRT}} = \left\lfloor \frac{\text{Price}_{\mu\text{USD}} \times M_{\text{USDT}} + 500\,000}{1\,000\,000} \right\rfloor$$

### 4.2 O(1) Gregorian & Jalali Calendar (`src/jalali.rs`)
- **Gregorian Civil $\leftrightarrow$ Epoch Days:** Howard Hinnant's 400-year era algorithm (146,097 days per era), exact across all leap years in $O(1)$ integer arithmetic.
- **Gregorian $\leftrightarrow$ Jalali (Solar Hijri):** Kazimierz Borkowski's 33-year astronomical cycle algorithm ($12\,053$ days per 33-year cycle, 8 leap years) at fixed Iran Standard Time `UTC+03:30` (`+12,600 s`, no DST since 2022).

### 4.3 Zero-Regex $O(N)$ Streaming HTML Table Scanner (`src/sources/tgju_html.rs`)
Instead of regex backtracking (vulnerable to `ReDoS` with $O(2^N)$ worst case) or pulling `html5ever`/`scraper` (~45 crates), `parse_tgju_usdt_html` performs a single forward byte scan:
1. Locate `id="assets1"` $\to$ nearest enclosing `<table ...> ... </table>`.
2. Advance a monotonic byte cursor across `<tr>...</tr>` blocks and `<td>...</td>` slices.
3. Strip tags with a 1-bit boolean state machine (`in_tag`) and decode HTML entities in linear time.

---

## 5. Complete Time & Space Complexity Matrix

| Component | Algorithm | Time Complexity | Space Complexity | Notes |
|---|---|---|---|---|
| **Quality Filter** | Pre-filtered Median + MAD + Log-Return | $O(N \log N)$ | $O(N)$ | $N \le 100$ exchanges; $< 50\ \mu\text{s}$ |
| **Snapshot Read (HTTP)** | `tokio::sync::watch::Receiver::borrow()` | **$O(1)$** | **$O(1)$** | Lock-free `Arc::clone()`, zero upstream I/O |
| **Rate Limiter** | Bounded Token Bucket (`HashMap`) | **$O(1)$** amortized | $O(\min(K, 50\,000))$ | Bounded eviction defeats IP-spoof OOM |
| **Prometheus Metrics** | Atomic Counters + 11 Log Buckets | **$O(1)$** | **$O(1)$** | Lock-free `AtomicU64` (`Relaxed`) |
| **Bearer Auth** | Fixed-size Mixing Digest + `ConstantTimeEq` | $O(L)$ constant-time | $O(1)$ | Immune to length & byte timing leaks |
| **TGJU HTML Parser** | Single-Pass Streaming State Machine | $O(N)$ bytes | $O(N)$ | Zero regex, immune to `ReDoS` |
| **Jalali / RFC 3339** | Hinnant + Borkowski Integer Cycles | **$O(1)$** | **$O(1)$** | Zero `chrono`/`tzdata` crates |
| **SQLite Write Queue** | Single-Writer WAL Actor (`SyncSender`) | $O(\log R)$ indexed | Bounded `256` cmds | Zero `SQLITE_BUSY` write contention |
| **Alert Evaluation** | Single SQLite Transaction | $O(A)$ active rules | $O(A)$ | Atomic deactivate prevents double-fire |
