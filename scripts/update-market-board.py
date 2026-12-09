#!/usr/bin/env python3
"""Fetch 5 Fiats, 10 Major Cryptocurrencies, and 5 Global Equities and render
a clean, minimal GitHub-Flavored Markdown market board into README.md.

Zero third-party dependencies (pure Python 3 stdlib) so the scheduled GitHub
Action finishes in seconds with minimal supply-chain surface.
"""

from __future__ import annotations

import http.client
import json
import os
import ssl
import sys
import time
import urllib.parse
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

USER_AGENT = "Mozilla/5.0 (X11; Linux x86_64) usdtapi-market-board/1.0"
HTTP_TIMEOUT_SEC = 10
START_MARKER = "<!-- market-board:start -->"
END_MARKER = "<!-- market-board:end -->"
MAX_CRYPTO_STALE_SEC = 3600

FIAT_SPECS: tuple[tuple[str, str, str, str], ...] = (
    ("USD", "US Dollar", "price_dollar_rl", "$"),
    ("EUR", "Euro", "price_eur", "€"),
    ("GBP", "British Pound", "price_gbp", "£"),
    ("AED", "UAE Dirham", "price_aed", "د.إ"),
    ("TRY", "Turkish Lira", "price_try", "₺"),
)

CRYPTO_SPECS: tuple[tuple[str, str, str], ...] = (
    ("BTC", "Bitcoin", "BTCUSDT"),
    ("ETH", "Ethereum", "ETHUSDT"),
    ("SOL", "Solana", "SOLUSDT"),
    ("BNB", "BNB", "BNBUSDT"),
    ("XRP", "XRP", "XRPUSDT"),
    ("DOGE", "Dogecoin", "DOGEUSDT"),
    ("ADA", "Cardano", "ADAUSDT"),
    ("TRX", "TRON", "TRXUSDT"),
    ("LINK", "Chainlink", "LINKUSDT"),
    ("AVAX", "Avalanche", "AVAXUSDT"),
)

EQUITY_SPECS: tuple[tuple[str, str], ...] = (
    ("AAPL", "Apple"),
    ("NVDA", "NVIDIA"),
    ("MSFT", "Microsoft"),
    ("GOOGL", "Alphabet"),
    ("AMZN", "Amazon"),
)


@dataclass(frozen=True)
class FiatRow:
    symbol: str
    name: str
    toman: int | None
    per_usd: float | None


@dataclass(frozen=True)
class CryptoRow:
    symbol: str
    name: str
    price_usd: float
    change_pct: float
    low_usd: float
    high_usd: float
    volume_usd: float


@dataclass(frozen=True)
class EquityRow:
    ticker: str
    company: str
    price_usd: float
    change_pct: float
    low_usd: float | None
    high_usd: float | None


ALLOWED_HOSTS: frozenset[str] = frozenset(
    {
        "call.tgju.org",
        "open.er-api.com",
        "data-api.binance.vision",
        "query1.finance.yahoo.com",
        "query2.finance.yahoo.com",
    }
)


def fetch_json(url: str, attempts: int = 2) -> Any:
    """GET JSON strictly over TLS (HTTPSConnection) against ALLOWED_HOSTS only."""
    parsed = urllib.parse.urlsplit(url)
    host = parsed.hostname or ""
    if parsed.scheme != "https" or host not in ALLOWED_HOSTS:
        raise RuntimeError(f"blocked non-allowlisted URL: {url}")

    path = parsed.path or "/"
    if parsed.query:
        path = f"{path}?{parsed.query}"

    ssl_ctx = ssl.create_default_context()
    last_err: Exception | None = None
    for attempt in range(1, attempts + 1):
        conn = http.client.HTTPSConnection(host, timeout=HTTP_TIMEOUT_SEC, context=ssl_ctx)
        try:
            conn.request(
                "GET",
                path,
                headers={
                    "User-Agent": USER_AGENT,
                    "Accept": "application/json",
                },
            )
            resp = conn.getresponse()
            raw = resp.read()
            if resp.status < 200 or resp.status >= 300:
                raise RuntimeError(f"HTTP {resp.status}")
            return json.loads(raw.decode("utf-8"))
        except (http.client.HTTPException, TimeoutError, json.JSONDecodeError, OSError, RuntimeError) as err:
            last_err = err
            if attempt < attempts:
                time.sleep(1.5)
        finally:
            conn.close()
    raise RuntimeError(f"failed fetching {url}: {last_err}")


def parse_tgju_rial_to_toman(raw: Any) -> int | None:
    if not isinstance(raw, str):
        return None
    digits = raw.replace(",", "").strip()
    if not digits.isdigit():
        return None
    rial = int(digits)
    if rial <= 0:
        return None
    return (rial + 5) // 10


def fetch_fiats() -> tuple[list[FiatRow], list[str]]:
    sources: list[str] = []
    tgju_map: dict[str, int] = {}
    er_rates: dict[str, float] = {}

    try:
        payload = fetch_json("https://call.tgju.org/ajax.json")
        current = payload.get("current", {}) if isinstance(payload, dict) else {}
        for sym, _name, key, _sign in FIAT_SPECS:
            entry = current.get(key)
            if isinstance(entry, dict):
                toman = parse_tgju_rial_to_toman(entry.get("p"))
                if toman is not None:
                    tgju_map[sym] = toman
        if tgju_map:
            sources.append("TGJU")
    except RuntimeError as err:
        print(f"[warn] TGJU fiat feed unavailable: {err}", file=sys.stderr)

    try:
        payload = fetch_json("https://open.er-api.com/v6/latest/USD")
        rates = payload.get("rates", {}) if isinstance(payload, dict) else {}
        if isinstance(rates, dict):
            for sym, _name, _key, _sign in FIAT_SPECS:
                val = rates.get(sym)
                if isinstance(val, (int, float)) and val > 0:
                    er_rates[sym] = float(val)
        if er_rates:
            sources.append("Open ER-API")
    except RuntimeError as err:
        print(f"[warn] Open ER-API feed unavailable: {err}", file=sys.stderr)

    if not tgju_map and not er_rates:
        return [], []

    rows: list[FiatRow] = []
    for sym, name, _key, _sign in FIAT_SPECS:
        rows.append(
            FiatRow(
                symbol=sym,
                name=name,
                toman=tgju_map.get(sym),
                per_usd=1.0 if sym == "USD" else er_rates.get(sym),
            )
        )
    return rows, sources


def fetch_cryptos() -> tuple[list[CryptoRow], bool]:
    symbols_param = urllib.parse.quote(
        json.dumps([pair for _s, _n, pair in CRYPTO_SPECS], separators=(",", ":"))
    )
    url = f"https://data-api.binance.vision/api/v3/ticker/24hr?symbols={symbols_param}"
    try:
        raw_list = fetch_json(url)
    except RuntimeError as err:
        print(f"[warn] Binance Vision feed unavailable: {err}", file=sys.stderr)
        return [], False

    if not isinstance(raw_list, list):
        return [], False

    now_sec = time.time()
    by_pair: dict[str, dict[str, Any]] = {}
    for item in raw_list:
        if isinstance(item, dict) and isinstance(item.get("symbol"), str):
            by_pair[item["symbol"]] = item

    rows: list[CryptoRow] = []
    for sym, name, pair in CRYPTO_SPECS:
        item = by_pair.get(pair)
        if not item:
            continue
        try:
            price = float(item["lastPrice"])
            chg = float(item["priceChangePercent"])
            low = float(item["lowPrice"])
            high = float(item["highPrice"])
            vol = float(item["quoteVolume"])
            close_sec = float(item["closeTime"]) / 1000.0
        except (KeyError, TypeError, ValueError):
            continue
        if price <= 0 or vol <= 0 or (now_sec - close_sec) > MAX_CRYPTO_STALE_SEC:
            continue
        rows.append(
            CryptoRow(
                symbol=sym,
                name=name,
                price_usd=price,
                change_pct=chg,
                low_usd=low,
                high_usd=high,
                volume_usd=vol,
            )
        )
    return rows, bool(rows)


def fetch_single_equity(ticker: str, company: str) -> EquityRow | None:
    hosts = ("query1.finance.yahoo.com", "query2.finance.yahoo.com")
    for host in hosts:
        url = f"https://{host}/v8/finance/chart/{ticker}?interval=1d&range=5d"
        try:
            payload = fetch_json(url, attempts=1)
            result = payload["chart"]["result"][0]
            meta = result["meta"]
            price = float(meta["regularMarketPrice"])

            # Use the penultimate daily close from the 5d series for true 1-day change
            # (meta.chartPreviousClose spans the entire 5d window, not 1 trading day).
            closes_raw = result.get("indicators", {}).get("quote", [{}])[0].get("close", [])
            valid_closes = [float(v) for v in closes_raw if isinstance(v, (int, float)) and v > 0]
            if len(valid_closes) >= 2:
                prev = valid_closes[-2]
            else:
                prev = float(meta.get("previousClose") or meta.get("chartPreviousClose") or price)

            chg_pct = ((price - prev) / prev * 100.0) if prev > 0 else 0.0
            day_low = meta.get("regularMarketDayLow")
            day_high = meta.get("regularMarketDayHigh")
            return EquityRow(
                ticker=ticker,
                company=company,
                price_usd=price,
                change_pct=chg_pct,
                low_usd=float(day_low) if isinstance(day_low, (int, float)) else None,
                high_usd=float(day_high) if isinstance(day_high, (int, float)) else None,
            )
        except (RuntimeError, KeyError, IndexError, TypeError, ValueError):
            continue
    return None


def fetch_equities() -> tuple[list[EquityRow], bool]:
    rows: list[EquityRow] = []
    for ticker, company in EQUITY_SPECS:
        row = fetch_single_equity(ticker, company)
        if row is not None:
            rows.append(row)
    return rows, bool(rows)


def fmt_usd(val: float) -> str:
    if val >= 1000:
        return f"${val:,.2f}"
    if val >= 1:
        return f"${val:,.2f}"
    if val >= 0.1:
        return f"${val:.4f}"
    return f"${val:.5f}"


def fmt_compact_usd(val: float) -> str:
    if val >= 1_000_000_000:
        return f"${val / 1_000_000_000:.2f}B"
    if val >= 1_000_000:
        return f"${val / 1_000_000:.1f}M"
    if val >= 1_000:
        return f"${val / 1_000:.1f}K"
    return f"${val:.0f}"


def fmt_delta(pct: float) -> str:
    if pct > 0.005:
        return f"`▲ +{pct:.2f}%`"
    if pct < -0.005:
        return f"`▼ {pct:.2f}%`"
    return "`• 0.00%`"


def fmt_fx(sym: str, per_usd: float | None) -> str:
    if per_usd is None:
        return "—"
    if sym == "USD":
        return "`1.0000` (Base)"
    return f"`{per_usd:,.4f}` {sym}"


def render_board(
    fiats: list[FiatRow],
    fiat_sources: list[str],
    cryptos: list[CryptoRow],
    equities: list[EquityRow],
    now_utc: datetime,
) -> str:
    stamp_human = now_utc.strftime("%Y-%m-%d %H:%M UTC")
    # Escape single hyphens as `--` per Shields.io static badge syntax
    stamp_badge = urllib.parse.quote(stamp_human.replace("-", "--"), safe="")
    feeds_ok = sum([bool(fiats), bool(cryptos), bool(equities)])
    badge_color = "10B981" if feeds_ok == 3 else "F59E0B"

    lines: list[str] = [
        START_MARKER,
        "",
        "## Live Market Board",
        "",
        (
            f"![Updated](https://img.shields.io/badge/updated-{stamp_badge}-0F172A?style=flat-square) "
            f"![Cadence](https://img.shields.io/badge/refresh-every%204h-10B981?style=flat-square) "
            f"![Coverage](https://img.shields.io/badge/coverage-5%20fiats%20%C2%B7%2010%20cryptos%20%C2%B7%205%20equities-334155?style=flat-square) "
            f"![Feeds](https://img.shields.io/badge/feeds-{feeds_ok}%2F3%20live-{badge_color}?style=flat-square)"
        ),
        "",
    ]

    if fiats:
        lines.extend(
            [
                "### Fiat Currencies (5)",
                "",
                "| Currency | Code | Iran Free Market (IRT) | Global FX (per 1 USD) |",
                "|---|---:|---:|---:|",
            ]
        )
        for f in fiats:
            irt_str = f"**`{f.toman:,}`**" if f.toman is not None else "—"
            lines.append(f"| **{f.name}** | `{f.symbol}` | {irt_str} | {fmt_fx(f.symbol, f.per_usd)} |")
        lines.append("")

    if cryptos:
        lines.extend(
            [
                "### Top Cryptocurrencies (10)",
                "",
                "| Asset | Price (USD) | 24h Change | 24h Range | 24h Volume |",
                "|---|---:|---:|---:|---:|",
            ]
        )
        for c in cryptos:
            rng = f"`{fmt_usd(c.low_usd)}` – `{fmt_usd(c.high_usd)}`"
            lines.append(
                f"| **{c.name}** `{c.symbol}` | **`{fmt_usd(c.price_usd)}`** | {fmt_delta(c.change_pct)} | {rng} | `{fmt_compact_usd(c.volume_usd)}` |"
            )
        lines.append("")

    if equities:
        lines.extend(
            [
                "### Global Equities (5)",
                "",
                "| Company | Ticker | Price (USD) | Day Change | Day Range |",
                "|---|---:|---:|---:|---:|",
            ]
        )
        for eq in equities:
            if eq.low_usd is not None and eq.high_usd is not None and eq.low_usd > 0:
                rng = f"`{fmt_usd(eq.low_usd)}` – `{fmt_usd(eq.high_usd)}`"
            else:
                rng = "—"
            lines.append(
                f"| **{eq.company}** | `{eq.ticker}` | **`{fmt_usd(eq.price_usd)}`** | {fmt_delta(eq.change_pct)} | {rng} |"
            )
        lines.append("")

    src_parts: list[str] = []
    if fiat_sources:
        src_parts.append(f"Fiat ({' + '.join(fiat_sources)})")
    if cryptos:
        src_parts.append("Crypto (Binance Vision)")
    if equities:
        src_parts.append("Equities (Yahoo Finance)")
    sources_line = " · ".join(src_parts) if src_parts else "Unavailable"

    lines.extend(
        [
            "> [!NOTE]",
            f"> Auto-refreshed every **4 hours** via GitHub Actions (`{stamp_human}`). Sources: {sources_line}. Informational snapshot only; not financial advice.",
            "",
            END_MARKER,
        ]
    )
    return "\n".join(lines)


def update_readme(readme_path: Path, rendered_block: str) -> bool:
    original = readme_path.read_text(encoding="utf-8")
    start_idx = original.find(START_MARKER)
    end_idx = original.find(END_MARKER)
    if start_idx == -1 or end_idx == -1 or end_idx < start_idx:
        raise RuntimeError(
            f"README markers {START_MARKER} / {END_MARKER} not found in {readme_path}"
        )

    end_pos = end_idx + len(END_MARKER)
    updated = original[:start_idx] + rendered_block + original[end_pos:]
    if updated == original:
        return False

    tmp_path = readme_path.with_suffix(".md.tmp")
    tmp_path.write_text(updated, encoding="utf-8")
    tmp_path.replace(readme_path)
    return True


def write_step_summary(rendered_block: str) -> None:
    summary_file = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary_file:
        return
    clean = rendered_block.replace(START_MARKER, "").replace(END_MARKER, "").strip()
    with Path(summary_file).open("a", encoding="utf-8") as fh:
        fh.write(clean + "\n")


def main() -> int:
    repo_root = Path(__file__).resolve().parent.parent
    readme_path = repo_root / "README.md"

    fiats, fiat_sources = fetch_fiats()
    cryptos, crypto_ok = fetch_cryptos()
    equities, equities_ok = fetch_equities()

    if not fiats and not crypto_ok and not equities_ok:
        print(
            "[warn] all upstream feeds failed; preserving existing README market board",
            file=sys.stderr,
        )
        return 0

    now_utc = datetime.now(UTC)
    block = render_board(fiats, fiat_sources, cryptos, equities, now_utc)
    changed = update_readme(readme_path, block)
    write_step_summary(block)

    print(
        f"market-board updated={changed} fiats={len(fiats)} cryptos={len(cryptos)} equities={len(equities)}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
