#!/usr/bin/env python3
"""Fetch 5 Fiats, 10 Major Cryptocurrencies, and 5 Global Equities and render
a clean, minimal GitHub-Flavored Markdown market board into README.md.

Zero third-party dependencies (pure Python 3 stdlib) so the scheduled GitHub
Action finishes in seconds with minimal supply-chain surface.
"""

from __future__ import annotations

import argparse
import http.client
import json
import math
import os
import re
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
MAX_RESPONSE_BYTES = 2 * 1024 * 1024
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


def _reject_non_finite(constant: str) -> Any:
    raise ValueError(f"non-finite JSON constant rejected: {constant}")


def _parse_finite_number(raw: Any, *, allow_str: bool = False) -> float | None:
    if isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        num = float(raw)
    elif allow_str and isinstance(raw, str):
        try:
            num = float(raw)
        except ValueError:
            return None
    else:
        return None
    return num if math.isfinite(num) else None


def _parse_positive_finite(raw: Any, *, allow_str: bool = False) -> float | None:
    num = _parse_finite_number(raw, allow_str=allow_str)
    if num is None or num <= 0:
        return None
    return num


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
                    "Accept-Encoding": "identity",
                },
            )
            resp = conn.getresponse()
            if resp.status < 200 or resp.status >= 300:
                raise RuntimeError(f"HTTP {resp.status}")
            raw = resp.read(MAX_RESPONSE_BYTES + 1)
            if len(raw) > MAX_RESPONSE_BYTES:
                raise RuntimeError("response exceeds byte limit")
            return json.loads(raw.decode("utf-8"), parse_constant=_reject_non_finite)
        except (
            http.client.HTTPException,
            TimeoutError,
            UnicodeDecodeError,
            json.JSONDecodeError,
            ValueError,
            OSError,
            RuntimeError,
        ) as err:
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
        if isinstance(current, dict):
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
                rate = _parse_positive_finite(rates.get(sym))
                if rate is not None:
                    er_rates[sym] = rate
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
        price = _parse_positive_finite(item.get("lastPrice"), allow_str=True)
        chg = _parse_finite_number(item.get("priceChangePercent"), allow_str=True)
        low = _parse_positive_finite(item.get("lowPrice"), allow_str=True)
        high = _parse_positive_finite(item.get("highPrice"), allow_str=True)
        vol = _parse_positive_finite(item.get("quoteVolume"), allow_str=True)
        close_ms = _parse_positive_finite(item.get("closeTime"), allow_str=True)
        if (
            price is None
            or chg is None
            or low is None
            or high is None
            or vol is None
            or close_ms is None
        ):
            continue
        if low > high or (now_sec - close_ms / 1000.0) > MAX_CRYPTO_STALE_SEC:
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
            payload = fetch_json(url, attempts=2)
            result = payload["chart"]["result"][0]
            meta = result["meta"]
            price = _parse_positive_finite(meta.get("regularMarketPrice"))
            if price is None:
                continue

            # Use the penultimate daily close from the 5d series for true 1-day change
            # (meta.chartPreviousClose spans the entire 5d window, not 1 trading day).
            closes_raw = result.get("indicators", {}).get("quote", [{}])[0].get("close", [])
            valid_closes = [
                num
                for v in closes_raw
                if (num := _parse_positive_finite(v)) is not None
            ]
            if len(valid_closes) >= 2:
                prev = valid_closes[-2]
            else:
                prev = (
                    _parse_positive_finite(meta.get("previousClose"))
                    or _parse_positive_finite(meta.get("chartPreviousClose"))
                    or price
                )

            chg_pct = (price - prev) / prev * 100.0
            if not math.isfinite(chg_pct):
                continue

            day_low = _parse_positive_finite(meta.get("regularMarketDayLow"))
            day_high = _parse_positive_finite(meta.get("regularMarketDayHigh"))
            if day_low is not None and day_high is not None and day_low > day_high:
                day_low = None
                day_high = None

            return EquityRow(
                ticker=ticker,
                company=company,
                price_usd=price,
                change_pct=chg_pct,
                low_usd=day_low,
                high_usd=day_high,
            )
        except (RuntimeError, KeyError, IndexError, TypeError, ValueError, AttributeError):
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


def _classify_section_heading(line: str) -> str | None:
    if line.startswith("### Fiat Currencies"):
        return "fiat"
    if line.startswith(("### Top Cryptocurrencies", "### Major Cryptocurrencies")):
        return "crypto"
    if line.startswith("### Global Equities"):
        return "equities"
    return None


def extract_existing_sections(readme_text: str) -> dict[str, str]:
    """Parse existing market board sections between START_MARKER and END_MARKER."""
    start_idx = readme_text.find(START_MARKER)
    end_idx = readme_text.find(END_MARKER)
    if start_idx == -1 or end_idx == -1 or end_idx < start_idx:
        return {}

    block = readme_text[start_idx + len(START_MARKER) : end_idx]
    sections: dict[str, str] = {}
    current_key: str | None = None
    current_lines: list[str] = []

    for line in block.splitlines():
        if line.startswith("### "):
            if current_key is not None:
                sections[current_key] = "\n".join(current_lines).strip()
            current_key = _classify_section_heading(line)
            current_lines = [line] if current_key is not None else []
            continue
        if line.startswith("> [!NOTE]"):
            if current_key is not None:
                sections[current_key] = "\n".join(current_lines).strip()
                current_key = None
                current_lines = []
            continue
        if current_key is not None:
            current_lines.append(line)

    if current_key is not None:
        sections[current_key] = "\n".join(current_lines).strip()

    return {k: v for k, v in sections.items() if v}


def _table_data_rows(section_text: str) -> list[list[str]]:
    table_lines = [line.strip() for line in section_text.splitlines() if line.strip().startswith("|")]
    if len(table_lines) <= 2:
        return []
    rows: list[list[str]] = []
    for line in table_lines[2:]:
        cells = [cell.strip() for cell in line.strip("|").split("|")]
        if cells:
            rows.append(cells)
    return rows


def count_section_rows(section_text: str) -> int:
    return len(_table_data_rows(section_text))


def _count_existing_fiat_columns(section_text: str) -> tuple[int, int]:
    irt_count = 0
    fx_count = 0
    for cells in _table_data_rows(section_text):
        if len(cells) >= 4:
            if cells[2] and cells[2] != "—":
                irt_count += 1
            if cells[3] and cells[3] != "—":
                fx_count += 1
    return irt_count, fx_count


def _render_fiat_section(fiats: list[FiatRow]) -> str:
    lines = [
        f"### Fiat Currencies ({len(fiats)})",
        "",
        "| Currency | Code | Iran Free Market (IRT) | Global FX (per 1 USD) |",
        "|---|---:|---:|---:|",
    ]
    for f in fiats:
        irt_str = f"**`{f.toman:,}`**" if f.toman is not None else "—"
        lines.append(f"| **{f.name}** | `{f.symbol}` | {irt_str} | {fmt_fx(f.symbol, f.per_usd)} |")
    return "\n".join(lines)


def _render_crypto_section(cryptos: list[CryptoRow]) -> str:
    lines = [
        f"### Top Cryptocurrencies ({len(cryptos)})",
        "",
        "| Asset | Price (USD) | 24h Change | 24h Range | 24h Volume |",
        "|---|---:|---:|---:|---:|",
    ]
    for c in cryptos:
        rng = f"`{fmt_usd(c.low_usd)}` – `{fmt_usd(c.high_usd)}`"
        lines.append(
            f"| **{c.name}** `{c.symbol}` | **`{fmt_usd(c.price_usd)}`** | {fmt_delta(c.change_pct)} | {rng} | `{fmt_compact_usd(c.volume_usd)}` |"
        )
    return "\n".join(lines)


def _render_equities_section(equities: list[EquityRow]) -> str:
    lines = [
        f"### Global Equities ({len(equities)})",
        "",
        "| Company | Ticker | Price (USD) | Day Change | Day Range |",
        "|---|---:|---:|---:|---:|",
    ]
    for eq in equities:
        if eq.low_usd is not None and eq.high_usd is not None and eq.low_usd > 0:
            rng = f"`{fmt_usd(eq.low_usd)}` – `{fmt_usd(eq.high_usd)}`"
        else:
            rng = "—"
        lines.append(
            f"| **{eq.company}** | `{eq.ticker}` | **`{fmt_usd(eq.price_usd)}`** | {fmt_delta(eq.change_pct)} | {rng} |"
        )
    return "\n".join(lines)


_BADGE_TS_RE = re.compile(
    r"updated-(\d{4})--(\d{2})--(\d{2})%20(\d{2})%3A(\d{2})%20UTC"
)
_NOTE_TS_RE = re.compile(r"\(`(\d{4}-\d{2}-\d{2} \d{2}:\d{2}) UTC`\)")


def extract_last_updated_utc(readme_text: str) -> datetime | None:
    """Extract the last refresh UTC timestamp from the README market board block."""
    start_idx = readme_text.find(START_MARKER)
    end_idx = readme_text.find(END_MARKER)
    if start_idx == -1 or end_idx == -1 or end_idx < start_idx:
        return None
    block = readme_text[start_idx + len(START_MARKER) : end_idx]

    m_badge = _BADGE_TS_RE.search(block)
    if m_badge:
        y, mo, d, h, mi = (int(part) for part in m_badge.groups())
        try:
            return datetime(y, mo, d, h, mi, tzinfo=UTC)
        except ValueError:
            return None

    m_note = _NOTE_TS_RE.search(block)
    if m_note:
        try:
            return datetime.strptime(m_note.group(1), "%Y-%m-%d %H:%M").replace(tzinfo=UTC)
        except ValueError:
            return None

    return None


def should_skip_recent_refresh(
    last_updated: datetime | None,
    now_utc: datetime,
    *,
    min_interval_minutes: int,
    force: bool = False,
) -> bool:
    """Return True when an automated run fires too soon after a prior refresh."""
    if force or min_interval_minutes <= 0 or last_updated is None:
        return False
    age_seconds = (now_utc - last_updated).total_seconds()
    return 0 <= age_seconds < (min_interval_minutes * 60)


def render_board_with_stats(
    fiats: list[FiatRow],
    fiat_sources: list[str],
    cryptos: list[CryptoRow],
    equities: list[EquityRow],
    now_utc: datetime,
    existing_sections: dict[str, str] | None = None,
) -> tuple[str, int]:
    preserved = existing_sections or {}
    stamp_human = now_utc.strftime("%Y-%m-%d %H:%M UTC")
    # Escape single hyphens as `--` per Shields.io static badge syntax
    stamp_badge = urllib.parse.quote(stamp_human.replace("-", "--"), safe="")

    # Decide per section whether to render fresh rows or preserve the prior healthy README block.
    existing_fiat = preserved.get("fiat")
    existing_fiat_rows = count_section_rows(existing_fiat) if existing_fiat else 0
    existing_irt, existing_fx = (
        _count_existing_fiat_columns(existing_fiat) if existing_fiat else (0, 0)
    )
    fresh_irt = sum(1 for f in fiats if f.toman is not None)
    fresh_fx = sum(1 for f in fiats if f.per_usd is not None)
    use_preserved_fiat = bool(existing_fiat) and (
        len(fiats) < existing_fiat_rows
        or fresh_irt < existing_irt
        or fresh_fx < existing_fx
    )
    if use_preserved_fiat and existing_fiat is not None:
        fiat_section: str | None = existing_fiat
        fiat_count = existing_fiat_rows
        fiat_live = False
    elif fiats:
        fiat_section = _render_fiat_section(fiats)
        fiat_count = len(fiats)
        fiat_live = True
    else:
        fiat_section = None
        fiat_count = 0
        fiat_live = False

    existing_crypto = preserved.get("crypto")
    existing_crypto_rows = count_section_rows(existing_crypto) if existing_crypto else 0
    use_preserved_crypto = bool(existing_crypto) and (
        len(cryptos) < len(CRYPTO_SPECS) and len(cryptos) < existing_crypto_rows
    )
    if use_preserved_crypto and existing_crypto is not None:
        crypto_section: str | None = existing_crypto
        crypto_count = existing_crypto_rows
        crypto_live = False
    elif cryptos:
        crypto_section = _render_crypto_section(cryptos)
        crypto_count = len(cryptos)
        crypto_live = True
    else:
        crypto_section = None
        crypto_count = 0
        crypto_live = False

    existing_equities = preserved.get("equities")
    existing_equities_rows = count_section_rows(existing_equities) if existing_equities else 0
    use_preserved_equities = bool(existing_equities) and (
        len(equities) < len(EQUITY_SPECS) and len(equities) < existing_equities_rows
    )
    if use_preserved_equities and existing_equities is not None:
        equities_section: str | None = existing_equities
        equities_count = existing_equities_rows
        equities_live = False
    elif equities:
        equities_section = _render_equities_section(equities)
        equities_count = len(equities)
        equities_live = True
    else:
        equities_section = None
        equities_count = 0
        equities_live = False

    feeds_ok = sum([fiat_live, crypto_live, equities_live])
    badge_color = "10B981" if feeds_ok == 3 else "F59E0B"
    coverage_badge = urllib.parse.quote(
        f"{fiat_count} fiats · {crypto_count} cryptos · {equities_count} equities",
        safe="",
    )

    lines: list[str] = [
        START_MARKER,
        "",
        "## Live Market Board",
        "",
        (
            f"![Updated](https://img.shields.io/badge/updated-{stamp_badge}-0F172A?style=flat-square) "
            f"![Cadence](https://img.shields.io/badge/refresh-every%204h-10B981?style=flat-square) "
            f"![Coverage](https://img.shields.io/badge/coverage-{coverage_badge}-334155?style=flat-square) "
            f"![Feeds](https://img.shields.io/badge/feeds-{feeds_ok}%2F3%20live-{badge_color}?style=flat-square)"
        ),
        "",
    ]

    for section in (fiat_section, crypto_section, equities_section):
        if section:
            lines.append(section)
            lines.append("")

    src_parts: list[str] = []
    if fiat_live and fiat_sources:
        src_parts.append(f"Fiat ({' + '.join(fiat_sources)})")
    elif fiat_section:
        src_parts.append("Fiat (cached)")
    if crypto_live:
        src_parts.append("Crypto (Binance Vision)")
    elif crypto_section:
        src_parts.append("Crypto (cached)")
    if equities_live:
        src_parts.append("Equities (Yahoo Finance)")
    elif equities_section:
        src_parts.append("Equities (cached)")
    sources_line = " · ".join(src_parts) if src_parts else "Unavailable"

    lines.extend(
        [
            "> [!NOTE]",
            f"> Auto-refreshed every **4 hours** via GitHub Actions (`{stamp_human}`). Sources: {sources_line}. Informational snapshot only; not financial advice.",
            "",
            END_MARKER,
        ]
    )
    return "\n".join(lines), feeds_ok


def render_board(
    fiats: list[FiatRow],
    fiat_sources: list[str],
    cryptos: list[CryptoRow],
    equities: list[EquityRow],
    now_utc: datetime,
    existing_sections: dict[str, str] | None = None,
) -> str:
    rendered, _feeds_ok = render_board_with_stats(
        fiats,
        fiat_sources,
        cryptos,
        equities,
        now_utc,
        existing_sections=existing_sections,
    )
    return rendered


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


def _non_negative_int(raw: str) -> int:
    try:
        value = int(raw)
    except ValueError as err:
        raise argparse.ArgumentTypeError(f"invalid integer value: {raw!r}") from err
    if value < 0:
        raise argparse.ArgumentTypeError("min-interval-minutes must be >= 0")
    return value


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Refresh the Live Market Board block in README.md."
    )
    parser.add_argument(
        "--min-interval-minutes",
        type=_non_negative_int,
        default=0,
        help="Skip fetching/updating if README.md was refreshed less than N minutes ago (0 disables).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Bypass --min-interval-minutes deduplication and refresh immediately.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    repo_root = Path(__file__).resolve().parent.parent
    readme_path = repo_root / "README.md"
    readme_text = readme_path.read_text(encoding="utf-8") if readme_path.exists() else ""

    now_utc = datetime.now(UTC)
    last_updated = extract_last_updated_utc(readme_text) if readme_text else None
    if should_skip_recent_refresh(
        last_updated,
        now_utc,
        min_interval_minutes=args.min_interval_minutes,
        force=args.force,
    ):
        age_min = int((now_utc - last_updated).total_seconds() // 60) if last_updated else 0
        msg = (
            f"market-board skipped=True reason=recent_refresh "
            f"age_min={age_min} min_interval_min={args.min_interval_minutes}"
        )
        print(msg)
        write_step_summary(
            f"### Live Market Board — Skipped (Deduplicated)\n\n"
            f"- Last updated **{age_min} min ago** (threshold `{args.min_interval_minutes} min`).\n"
            f"- No duplicate commit created.\n"
        )
        return 0

    existing_sections = extract_existing_sections(readme_text) if readme_text else {}

    fiats, fiat_sources = fetch_fiats()
    cryptos, crypto_ok = fetch_cryptos()
    equities, equities_ok = fetch_equities()

    if not fiats and not crypto_ok and not equities_ok:
        print(
            "[warn] all upstream feeds failed; preserving existing README market board",
            file=sys.stderr,
        )
        return 0

    block, feeds_ok = render_board_with_stats(
        fiats,
        fiat_sources,
        cryptos,
        equities,
        now_utc,
        existing_sections=existing_sections,
    )
    if feeds_ok == 0:
        print(
            "[warn] 0/3 feeds produced live upgrades over cached README; preserving existing board & timestamp",
            file=sys.stderr,
        )
        return 0

    changed = update_readme(readme_path, block)
    write_step_summary(block)

    print(
        f"market-board updated={changed} feeds_live={feeds_ok}/3 "
        f"fiats={len(fiats)} cryptos={len(cryptos)} equities={len(equities)}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
