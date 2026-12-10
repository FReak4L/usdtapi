"""Pure-stdlib unit tests for scripts/update-market-board.py."""

from __future__ import annotations

import importlib.util
import sys
import time
import unittest
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest import mock

_SCRIPT_PATH = Path(__file__).resolve().parent / "update-market-board.py"
_SPEC = importlib.util.spec_from_file_location("update_market_board", _SCRIPT_PATH)
assert _SPEC is not None and _SPEC.loader is not None
mb = importlib.util.module_from_spec(_SPEC)
sys.modules["update_market_board"] = mb
_SPEC.loader.exec_module(mb)


class _FakeResponse:
    def __init__(self, status: int, body: bytes) -> None:
        self.status = status
        self._body = body
        self.read_called = False
        self.read_amt: int | None = None

    def read(self, amt: int | None = None) -> bytes:
        self.read_called = True
        self.read_amt = amt
        if amt is None:
            return self._body
        return self._body[:amt]


class _FakeHTTPSConnection:
    def __init__(self, response: _FakeResponse) -> None:
        self._response = response
        self.captured_headers: dict[str, str] = {}
        self.closed = False

    def request(self, method: str, path: str, headers: dict[str, str] | None = None) -> None:
        self.method = method
        self.path = path
        self.captured_headers = dict(headers or {})

    def getresponse(self) -> _FakeResponse:
        return self._response

    def close(self) -> None:
        self.closed = True


class FetchJsonSafetyTests(unittest.TestCase):
    def test_rejects_non_allowlisted_host_and_http_scheme(self) -> None:
        with self.assertRaisesRegex(RuntimeError, "blocked non-allowlisted URL"):
            mb.fetch_json("http://call.tgju.org/ajax.json", attempts=1)
        with self.assertRaisesRegex(RuntimeError, "blocked non-allowlisted URL"):
            mb.fetch_json("https://evil.example.com/data.json", attempts=1)

    def test_sends_identity_encoding_and_parses_valid_json(self) -> None:
        resp = _FakeResponse(200, b'{"ok": 42}')
        conn = _FakeHTTPSConnection(resp)
        with mock.patch("http.client.HTTPSConnection", return_value=conn):
            data = mb.fetch_json("https://open.er-api.com/v6/latest/USD", attempts=1)

        self.assertEqual(data, {"ok": 42})
        self.assertEqual(conn.captured_headers.get("Accept-Encoding"), "identity")
        self.assertEqual(resp.read_amt, mb.MAX_RESPONSE_BYTES + 1)
        self.assertTrue(conn.closed)

    def test_checks_status_before_reading_body(self) -> None:
        resp = _FakeResponse(503, b"x" * (mb.MAX_RESPONSE_BYTES + 100))
        conn = _FakeHTTPSConnection(resp)
        with (
            mock.patch("http.client.HTTPSConnection", return_value=conn),
            self.assertRaisesRegex(RuntimeError, "HTTP 503"),
        ):
            mb.fetch_json("https://open.er-api.com/v6/latest/USD", attempts=1)

        self.assertFalse(resp.read_called)
        self.assertTrue(conn.closed)

    def test_rejects_oversized_response_body(self) -> None:
        oversized = b"{" + b" " * (mb.MAX_RESPONSE_BYTES + 10) + b"}"
        resp = _FakeResponse(200, oversized)
        conn = _FakeHTTPSConnection(resp)
        with (
            mock.patch("http.client.HTTPSConnection", return_value=conn),
            self.assertRaisesRegex(RuntimeError, "response exceeds byte limit"),
        ):
            mb.fetch_json("https://open.er-api.com/v6/latest/USD", attempts=1)

        self.assertTrue(conn.closed)

    def test_handles_invalid_utf8_unicode_decode_error(self) -> None:
        resp = _FakeResponse(200, b"\xff\xfe\xfd")
        conn = _FakeHTTPSConnection(resp)
        with (
            mock.patch("http.client.HTTPSConnection", return_value=conn),
            self.assertRaisesRegex(RuntimeError, "failed fetching"),
        ):
            mb.fetch_json("https://open.er-api.com/v6/latest/USD", attempts=1)

        self.assertTrue(conn.closed)

    def test_rejects_nan_and_infinity_json_constants(self) -> None:
        for bad_payload in (b'{"v": NaN}', b'{"v": Infinity}', b'{"v": -Infinity}'):
            resp = _FakeResponse(200, bad_payload)
            conn = _FakeHTTPSConnection(resp)
            with (
                mock.patch("http.client.HTTPSConnection", return_value=conn),
                self.assertRaisesRegex(RuntimeError, "non-finite JSON constant"),
            ):
                mb.fetch_json("https://open.er-api.com/v6/latest/USD", attempts=1)


class NumericValidationTests(unittest.TestCase):
    def test_fiat_feed_rejects_bool_and_non_finite_rates(self) -> None:
        def fake_fetch(url: str, attempts: int = 2) -> Any:
            if "tgju" in url:
                return {"current": {"price_dollar_rl": {"p": "2,900,000"}}}
            return {
                "rates": {
                    "USD": 1,
                    "EUR": True,
                    "GBP": False,
                    "AED": float("nan"),
                    "TRY": float("inf"),
                }
            }

        with mock.patch.object(mb, "fetch_json", side_effect=fake_fetch):
            rows, sources = mb.fetch_fiats()

        by_sym = {row.symbol: row for row in rows}
        self.assertEqual(sources, ["TGJU", "Open ER-API"])
        self.assertEqual(by_sym["USD"].toman, 290_000)
        self.assertEqual(by_sym["USD"].per_usd, 1.0)
        self.assertIsNone(by_sym["EUR"].per_usd)
        self.assertIsNone(by_sym["GBP"].per_usd)
        self.assertIsNone(by_sym["AED"].per_usd)
        self.assertIsNone(by_sym["TRY"].per_usd)

    def test_crypto_feed_rejects_bool_nan_inf_and_inverted_range(self) -> None:
        now_ms = int(time.time() * 1000)
        payload = [
            {
                "symbol": "BTCUSDT",
                "lastPrice": "50000.0",
                "priceChangePercent": "1.25",
                "lowPrice": "49000.0",
                "highPrice": "51000.0",
                "quoteVolume": "1000000.0",
                "closeTime": now_ms,
            },
            {
                "symbol": "ETHUSDT",
                "lastPrice": "NaN",
                "priceChangePercent": "1.0",
                "lowPrice": "1000.0",
                "highPrice": "2000.0",
                "quoteVolume": "1000.0",
                "closeTime": now_ms,
            },
            {
                "symbol": "SOLUSDT",
                "lastPrice": True,
                "priceChangePercent": "1.0",
                "lowPrice": "10.0",
                "highPrice": "20.0",
                "quoteVolume": "1000.0",
                "closeTime": now_ms,
            },
            {
                "symbol": "BNBUSDT",
                "lastPrice": "400.0",
                "priceChangePercent": "Infinity",
                "lowPrice": "390.0",
                "highPrice": "410.0",
                "quoteVolume": "1000.0",
                "closeTime": now_ms,
            },
            {
                "symbol": "XRPUSDT",
                "lastPrice": "0.80",
                "priceChangePercent": "0.5",
                "lowPrice": "0.90",
                "highPrice": "0.70",
                "quoteVolume": "1000.0",
                "closeTime": now_ms,
            },
        ]
        with mock.patch.object(mb, "fetch_json", return_value=payload):
            rows, ok = mb.fetch_cryptos()

        self.assertTrue(ok)
        self.assertEqual([r.symbol for r in rows], ["BTC"])

    def test_equity_feed_rejects_bool_nan_and_non_positive_values(self) -> None:
        bad_payload = {
            "chart": {
                "result": [
                    {
                        "meta": {
                            "regularMarketPrice": True,
                            "regularMarketDayLow": False,
                            "regularMarketDayHigh": float("inf"),
                        },
                        "indicators": {"quote": [{"close": [True, -5.0, float("nan")]}]},
                    }
                ]
            }
        }
        with mock.patch.object(mb, "fetch_json", return_value=bad_payload):
            self.assertIsNone(mb.fetch_single_equity("AAPL", "Apple"))

        good_payload = {
            "chart": {
                "result": [
                    {
                        "meta": {
                            "regularMarketPrice": 200.0,
                            "regularMarketDayLow": True,
                            "regularMarketDayHigh": 205.0,
                        },
                        "indicators": {"quote": [{"close": [True, 190.0, 200.0]}]},
                    }
                ]
            }
        }
        with mock.patch.object(mb, "fetch_json", return_value=good_payload):
            eq = mb.fetch_single_equity("AAPL", "Apple")

        self.assertIsNotNone(eq)
        assert eq is not None
        self.assertAlmostEqual(eq.price_usd, 200.0)
        self.assertAlmostEqual(eq.change_pct, (200.0 - 190.0) / 190.0 * 100.0)
        # bool regularMarketDayLow must be rejected to None instead of coerced to 1.0
        self.assertIsNone(eq.low_usd)
        self.assertEqual(eq.high_usd, 205.0)


class PartialPreservationAndDynamicBadgeTests(unittest.TestCase):
    SAMPLE_README = f"""# Header

{mb.START_MARKER}

## Live Market Board

![Updated](https://img.shields.io/badge/updated-2026--12--09%2010%3A33%20UTC-0F172A?style=flat-square)

### Fiat Currencies (5)

| Currency | Code | Iran Free Market (IRT) | Global FX (per 1 USD) |
|---|---:|---:|---:|
| **US Dollar** | `USD` | **`290,720`** | `1.0000` (Base) |
| **Euro** | `EUR` | **`319,010`** | `0.9207` EUR |
| **British Pound** | `GBP` | **`381,600`** | `0.7689` GBP |
| **UAE Dirham** | `AED` | **`79,919`** | `3.6725` AED |
| **Turkish Lira** | `TRY` | **`5,740`** | `51.0787` TRY |

### Major Cryptocurrencies (2)

| Asset | Price (USD) | 24h Change | 24h Range | 24h Volume |
|---|---:|---:|---:|---:|
| **Bitcoin** `BTC` | **`$48,690.56`** | `▲ +2.43%` | `$46,191.05` – `$49,242.00` | `$1.23B` |
| **Ethereum** `ETH` | **`$1,445.71`** | `▲ +0.05%` | `$1,402.65` – `$1,467.20` | `$553.8M` |

### Global Equities (5)

| Company | Ticker | Price (USD) | Day Change | Day Range |
|---|---:|---:|---:|---:|
| **Apple** | `AAPL` | **`$354.05`** | `▲ +1.31%` | `$348.16` – `$354.70` |
| **NVIDIA** | `NVDA` | **`$129.86`** | `▼ -0.77%` | `$128.75` – `$132.93` |
| **Microsoft** | `MSFT` | **`$476.88`** | `▲ +3.99%` | `$460.69` – `$477.83` |
| **Alphabet** | `GOOGL` | **`$284.55`** | `▼ -1.11%` | `$283.87` – `$290.39` |
| **Amazon** | `AMZN` | **`$259.43`** | `▲ +1.63%` | `$255.66` – `$261.55` |

> [!NOTE]
> Old note.

{mb.END_MARKER}
"""

    def test_equities_failure_preserves_existing_equities_section_verbatim(self) -> None:
        existing = mb.extract_existing_sections(self.SAMPLE_README)
        self.assertEqual(set(existing.keys()), {"fiat", "crypto", "equities"})

        fresh_fiats = [
            mb.FiatRow("USD", "US Dollar", 300_000, 1.0),
            mb.FiatRow("EUR", "Euro", 325_000, 0.92),
            mb.FiatRow("GBP", "British Pound", 385_000, 0.77),
            mb.FiatRow("AED", "UAE Dirham", 81_000, 3.67),
            mb.FiatRow("TRY", "Turkish Lira", 6_000, 51.0),
        ]
        fresh_cryptos = [
            mb.CryptoRow(sym, name, 100.0 + i, 1.0, 95.0, 105.0, 1_000_000.0)
            for i, (sym, name, _pair) in enumerate(mb.CRYPTO_SPECS)
        ]

        rendered = mb.render_board(
            fresh_fiats,
            ["TGJU", "Open ER-API"],
            fresh_cryptos,
            [],  # equities feed failed
            datetime(2026, 12, 9, 12, 0, tzinfo=UTC),
            existing_sections=existing,
        )

        self.assertIn(existing["equities"], rendered)
        self.assertIn("coverage-5%20fiats%20%C2%B7%2010%20cryptos%20%C2%B7%205%20equities", rendered)
        self.assertIn("feeds-2%2F3%20live-F59E0B", rendered)
        self.assertIn("Equities (cached)", rendered)

    def test_tgju_failure_preserves_existing_fiat_section_without_wiping_irt(self) -> None:
        existing = mb.extract_existing_sections(self.SAMPLE_README)
        # TGJU failed so all toman values are None; only Open ER-API succeeded.
        degraded_fiats = [
            mb.FiatRow("USD", "US Dollar", None, 1.0),
            mb.FiatRow("EUR", "Euro", None, 0.92),
            mb.FiatRow("GBP", "British Pound", None, 0.77),
            mb.FiatRow("AED", "UAE Dirham", None, 3.67),
            mb.FiatRow("TRY", "Turkish Lira", None, 51.0),
        ]
        rendered = mb.render_board(
            degraded_fiats,
            ["Open ER-API"],
            [],
            [],
            datetime(2026, 12, 9, 12, 0, tzinfo=UTC),
            existing_sections=existing,
        )

        self.assertIn(existing["fiat"], rendered)
        self.assertIn("**`290,720`**", rendered)
        self.assertIn(existing["crypto"], rendered)
        self.assertIn(existing["equities"], rendered)
        self.assertIn("coverage-5%20fiats%20%C2%B7%202%20cryptos%20%C2%B7%205%20equities", rendered)

    def test_dynamic_headers_and_coverage_badge_reflect_actual_row_counts(self) -> None:
        fiats = [
            mb.FiatRow("USD", "US Dollar", 290_000, 1.0),
            mb.FiatRow("EUR", "Euro", 315_000, 0.92),
            mb.FiatRow("GBP", "British Pound", 380_000, 0.77),
        ]
        cryptos = [
            mb.CryptoRow("BTC", "Bitcoin", 50_000.0, 2.0, 49_000.0, 51_000.0, 1_500_000_000.0),
            mb.CryptoRow("ETH", "Ethereum", 2_000.0, -1.0, 1_950.0, 2_050.0, 500_000_000.0),
        ]
        equities = [
            mb.EquityRow("AAPL", "Apple", 250.0, 0.5, 248.0, 252.0),
        ]

        rendered = mb.render_board(
            fiats,
            ["TGJU", "Open ER-API"],
            cryptos,
            equities,
            datetime(2026, 12, 9, 12, 0, tzinfo=UTC),
        )

        self.assertIn("### Fiat Currencies (3)", rendered)
        self.assertIn("### Top Cryptocurrencies (2)", rendered)
        self.assertIn("### Global Equities (1)", rendered)
        self.assertIn("coverage-3%20fiats%20%C2%B7%202%20cryptos%20%C2%B7%201%20equities", rendered)
        self.assertIn("feeds-3%2F3%20live-10B981", rendered)


class ScheduleDeduplicationAndZeroLiveGuardTests(unittest.TestCase):
    def test_extract_last_updated_utc_parses_badge_and_handles_missing(self) -> None:
        ts = mb.extract_last_updated_utc(PartialPreservationAndDynamicBadgeTests.SAMPLE_README)
        self.assertEqual(ts, datetime(2026, 12, 9, 10, 33, tzinfo=UTC))

        note_only = (
            f"{mb.START_MARKER}\n"
            "> Auto-refreshed every **4 hours** via GitHub Actions (`2026-12-10 08:51 UTC`).\n"
            f"{mb.END_MARKER}\n"
        )
        self.assertEqual(mb.extract_last_updated_utc(note_only), datetime(2026, 12, 10, 8, 51, tzinfo=UTC))
        self.assertIsNone(mb.extract_last_updated_utc("no markers here"))

    def test_should_skip_recent_refresh_respects_min_interval_and_force(self) -> None:
        last = datetime(2026, 12, 10, 8, 15, tzinfo=UTC)
        recent_now = datetime(2026, 12, 10, 8, 37, tzinfo=UTC)  # 22 min later
        due_now = datetime(2026, 12, 10, 12, 15, tzinfo=UTC)  # 240 min later

        self.assertTrue(mb.should_skip_recent_refresh(last, recent_now, min_interval_minutes=210, force=False))
        self.assertFalse(mb.should_skip_recent_refresh(last, due_now, min_interval_minutes=210, force=False))
        self.assertFalse(mb.should_skip_recent_refresh(last, recent_now, min_interval_minutes=210, force=True))
        self.assertFalse(mb.should_skip_recent_refresh(None, recent_now, min_interval_minutes=210, force=False))
        self.assertFalse(mb.should_skip_recent_refresh(last, recent_now, min_interval_minutes=0, force=False))

    def test_render_board_with_stats_reports_zero_live_feeds_when_all_cached(self) -> None:
        existing = mb.extract_existing_sections(PartialPreservationAndDynamicBadgeTests.SAMPLE_README)
        degraded_fiats = [
            mb.FiatRow("USD", "US Dollar", None, 1.0),
            mb.FiatRow("EUR", "Euro", None, 0.92),
            mb.FiatRow("GBP", "British Pound", None, 0.77),
            mb.FiatRow("AED", "UAE Dirham", None, 3.67),
            mb.FiatRow("TRY", "Turkish Lira", None, 51.0),
        ]
        _rendered, feeds_ok = mb.render_board_with_stats(
            degraded_fiats,
            ["Open ER-API"],
            [],
            [],
            datetime(2026, 12, 10, 12, 0, tzinfo=UTC),
            existing_sections=existing,
        )
        self.assertEqual(feeds_ok, 0)

    def test_parse_args_handles_min_interval_and_force(self) -> None:
        args = mb.parse_args(["--min-interval-minutes", "210"])
        self.assertEqual(args.min_interval_minutes, 210)
        self.assertFalse(args.force)

        args_force = mb.parse_args(["--min-interval-minutes", "210", "--force"])
        self.assertTrue(args_force.force)

        with self.assertRaises(SystemExit):
            mb.parse_args(["--min-interval-minutes", "-5"])


if __name__ == "__main__":
    unittest.main()
