#!/usr/bin/env python3
"""4.0.2 fixes that live only in the Python server (mcp-python-audit-2026-12-13).

The fixes that land in both runtimes are pinned in scripts/parity/cases_audit_402.py. These are the Python-only ones:

PY-1  pandas 3 keeps NaN after df.where(pd.notnull(df), None), and json.dumps wrote it as NaN, which is not JSON.
PY-2  an exception a handler raised escaped the tool (yfinance's YFRateLimitError from the option tools).
PY-4  SEC filing documents were read only 5 MB deep at five call sites.
PY-5  companyfacts were cached for 24 hours.
PY-6  a body that was not valid UTF-8 was decoded as Latin-1 in full.
PY-9  a partial analyst result was cached for 4 hours.
Low 2 the two size-bounded caches were changed by several threads at once without a lock.
Low 9 three exposure tools wrote integral floats as 1.0 where the Worker writes 1.
"""

from __future__ import annotations

import asyncio
import io
import json
import sys
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import pandas as pd  # noqa: E402

import server  # noqa: E402,F401  (registers every tool)
from yfmcp import cache as _cache_mod  # noqa: E402
from yfmcp.clients import edgar  # noqa: E402
from yfmcp.envelope import _dumps, _envelope_tool_result, _thrown_error_failure  # noqa: E402
from yfmcp.tools import exposure, fundamentals  # noqa: E402


def _strict_loads(text: str):
    """json.loads that refuses NaN and Infinity, as a strict JSON client does."""
    def refuse(token):
        raise ValueError(f"not JSON: {token}")
    return json.loads(text, parse_constant=refuse)


class _FastInfo:
    currency = "USD"
    last_price = 100.0


class _Ticker:
    """A yfinance Ticker with canned frames; a frame given as an exception raises when read."""

    def __init__(self, **frames):
        self._frames = frames
        self.fast_info = _FastInfo()

    def __getattr__(self, name):
        frames = self.__dict__.get("_frames", {})
        if name not in frames:
            raise AttributeError(name)
        value = frames[name]
        if isinstance(value, Exception):
            raise value
        return value


def _frame_with_nan() -> pd.DataFrame:
    return pd.DataFrame({"avg": [1.5, float("nan")], "numberOfAnalysts": [10.0, float("nan")]}, index=["0q", "+1q"])


class NanIsNull(unittest.TestCase):
    """PY-1."""

    def test_dumps_writes_non_finite_floats_as_null(self):
        text = _dumps({"a": float("nan"), "b": [float("inf"), -float("inf"), 1.5], "c": (float("nan"),)})
        self.assertEqual(_strict_loads(text), {"a": None, "b": [None, None, 1.5], "c": [None]})

    def test_envelope_of_a_payload_with_nan_is_strict_json(self):
        raw = json.dumps({"ticker": "AAPL", "value": float("nan")})  # what the tools wrote before 4.0.2
        out = _strict_loads(_envelope_tool_result("get_financial_statement", raw))
        self.assertTrue(out["ok"])
        self.assertIsNone(out["data"]["value"])

    def test_earnings_analysis_frame_nan_is_none(self):
        ticker = _Ticker(earnings_estimate=_frame_with_nan(), revenue_estimate=None, eps_trend=None, eps_revisions=None,
                         earnings_history=None, growth_estimates=None)
        with patch.object(fundamentals.yf, "Ticker", return_value=ticker), \
                patch.dict(fundamentals._tool_cache._store, {}, clear=True):
            raw = asyncio.run(fundamentals.get_earnings_analysis("NANQ"))
        payload = _strict_loads(raw)
        self.assertIsNone(payload["earningsEstimate"][1]["avg"])
        self.assertEqual(payload["earningsEstimate"][0]["avg"], 1.5)


class ThrownErrorsAreCodedFailures(unittest.TestCase):
    """PY-2: the Worker's callToolResultInScope mapping."""

    def _view(self, exc):
        out = json.loads(_thrown_error_failure("get_option_chain", exc))
        return out["ok"], out["error"]["code"], out["meta"].get("retryable"), out["error"]["message"]

    def test_yfinance_rate_limit_is_rate_limit(self):
        from yfinance.exceptions import YFRateLimitError
        ok, code, retryable, _ = self._view(YFRateLimitError())
        self.assertEqual((ok, code, retryable), (False, "RATE_LIMIT", True))

    def test_timeout_is_provider_timeout(self):
        self.assertEqual(self._view(TimeoutError("read timed out"))[:3], (False, "PROVIDER_TIMEOUT", True))

    def test_404_is_ticker_not_found(self):
        self.assertEqual(self._view(RuntimeError("Yahoo Finance API error 404 for: ZZZZ"))[:3], (False, "TICKER_NOT_FOUND", False))

    def test_other_errors_do_not_leak_their_text(self):
        ok, code, retryable, message = self._view(KeyError("https://query1.finance.yahoo.com/secret?crumb=abc"))
        self.assertEqual((ok, code, retryable), (False, "PROVIDER_ERROR", False))
        self.assertEqual(message, "The upstream data provider request failed.")

    def test_the_tool_wrapper_turns_a_raise_into_a_failure(self):
        from yfinance.exceptions import YFRateLimitError
        from yfmcp.app import _offload_to_thread

        async def get_option_expiration_dates(ticker: str) -> str:
            raise YFRateLimitError()

        out = asyncio.run(_offload_to_thread(get_option_expiration_dates, "get_option_expiration_dates")(ticker="AAPL"))
        out = json.loads(out) if isinstance(out, str) else out
        self.assertFalse(out["ok"])
        self.assertEqual(out["error"]["code"], "RATE_LIMIT")
        self.assertTrue(out["meta"]["retryable"])

    def test_grouped_routing_turns_a_raise_into_a_failure(self):
        from yfinance.exceptions import YFRateLimitError
        from tool_groups import TOOL_GROUPS, _route_grouped_call
        from yfmcp.app import build_handler_registry

        group, action = next((g, a) for g, spec in TOOL_GROUPS.items() for a, h in spec["actions"].items()
                             if h == "get_option_expiration_dates")
        registry = build_handler_registry(server.yfinance_server)
        with patch.object(server.yf, "Ticker", side_effect=YFRateLimitError()):
            out = json.loads(asyncio.run(_route_grouped_call(group, action, {"ticker": "AAPL"}, registry)))
        self.assertFalse(out["ok"])
        self.assertEqual(out["error"]["code"], "RATE_LIMIT")


class SecDocumentReads(unittest.TestCase):
    """PY-4, PY-5, PY-6."""

    _DOC = "https://www.sec.gov/Archives/edgar/data/320193/000032019326000001/aapl-20260926.htm"

    def _captured_max_bytes(self, url: str, max_bytes: int) -> int | None:
        seen = {}

        async def fake_read(key, fetch, *args):
            seen["max_bytes"] = key[1]
            return "<html></html>"

        with patch.object(edgar, "_cached_archive_read", fake_read):
            asyncio.run(edgar._edgar_get_html(url, max_bytes=max_bytes))
        return seen.get("max_bytes")

    def test_a_5mb_filing_read_reads_to_the_document_cap(self):
        self.assertEqual(self._captured_max_bytes(self._DOC, 5_000_000), edgar._SEC_DOCUMENT_READ_MAX_CHARS + 1)

    def test_a_full_read_keeps_its_size_and_shares_the_cache_key(self):
        self.assertEqual(self._captured_max_bytes(self._DOC, edgar._SEC_DOCUMENT_READ_MAX_CHARS + 1),
                         edgar._SEC_DOCUMENT_READ_MAX_CHARS + 1)

    def test_a_small_index_read_is_unchanged(self):
        self.assertEqual(self._captured_max_bytes(self._DOC.replace("aapl-20260926.htm", "index.htm"), 500_000), 500_000)

    def test_companyfacts_expire_after_15_minutes(self):
        self.assertEqual(edgar._EDGAR_FACTS_TTL, 15 * 60)
        calls = []

        async def fake_get(url):
            calls.append(url)
            return {"facts": {"fresh": True}}

        stale = ({"facts": {"fresh": False}}, time.monotonic() - 16 * 60)
        with patch.object(edgar, "_edgar_get", fake_get), \
                patch.dict(edgar._EDGAR_FACTS_CACHE, {"0000320193": stale}, clear=True):
            data = asyncio.run(edgar._edgar_get_company_facts("0000320193"))
        self.assertEqual(data, {"facts": {"fresh": True}})
        self.assertEqual(len(calls), 1)

    def test_a_cut_multibyte_character_does_not_turn_the_document_into_latin_1(self):
        body = "Revenue grew “strongly” — up 5%".encode("utf-8")[:-1] + "’".encode("utf-8")[:2]

        class _Resp(io.BytesIO):
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

        with patch.object(edgar._url_policy, "urlopen", return_value=_Resp(body)):
            text, status = edgar._fetch_edgar_html_status(self._DOC, 10_000)
        self.assertIsNone(status)
        self.assertIn("“strongly” —", text)
        self.assertNotIn("â€", text)  # the Latin-1 mojibake of a curly quote
        self.assertIn("�", text)


class PartialResultsAreNotCached(unittest.TestCase):
    """PY-9."""

    def test_earnings_analysis_with_a_failed_part_is_not_cached(self):
        ticker = _Ticker(earnings_estimate=RuntimeError("Yahoo 500"), revenue_estimate=None, eps_trend=None,
                         eps_revisions=None, earnings_history=None, growth_estimates=None)
        with patch.object(fundamentals.yf, "Ticker", return_value=ticker), \
                patch.dict(fundamentals._tool_cache._store, {}, clear=True):
            asyncio.run(fundamentals.get_earnings_analysis("PARTQ"))
            self.assertIsNone(fundamentals._tool_cache.get_value("earnings_analysis:PARTQ"))

    def test_earnings_analysis_with_every_part_read_is_cached(self):
        ticker = _Ticker(earnings_estimate=None, revenue_estimate=None, eps_trend=None, eps_revisions=None,
                         earnings_history=None, growth_estimates=None)
        with patch.object(fundamentals.yf, "Ticker", return_value=ticker), \
                patch.dict(fundamentals._tool_cache._store, {}, clear=True):
            asyncio.run(fundamentals.get_earnings_analysis("FULLQ"))
            self.assertIsNotNone(fundamentals._tool_cache.get_value("earnings_analysis:FULLQ"))


class CachesUnderThreads(unittest.TestCase):
    """Low 2: many threads setting at once never raise."""

    def _hammer(self, set_one) -> list[BaseException]:
        errors: list[BaseException] = []

        def worker(n: int) -> None:
            try:
                for i in range(3000):
                    set_one(f"{n}:{i}")
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(n,)) for n in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        return errors

    def test_tool_cache(self):
        cache = _cache_mod.ToolCache(max_entries=16)
        self.assertEqual(self._hammer(lambda k: cache.set(k, "v", 0.0)), [])
        self.assertLessEqual(len(cache._store), 16)

    def test_bounded_set(self):
        store: dict = {}
        self.assertEqual(self._hammer(lambda k: edgar._bounded_set(store, k, 1, 16)), [])
        self.assertLessEqual(len(store), 16)


class ExposureNumbers(unittest.TestCase):
    """Low 9: integral floats are written as integers, as JSON.stringify writes them."""

    def test_share_count_scenarios(self):
        bridge = json.dumps({"basis": "MECHANICAL_COMPANY_DISCLOSED"})

        async def fake_bridge(**_kw):
            return bridge

        with patch.object(exposure, "extract_dilution_bridge", fake_bridge), \
                patch.object(exposure._ss, "parse_share_scenarios", return_value={"scenarios": [{"price": 10.0}]}), \
                patch.object(exposure._ss, "share_count_scenarios", return_value={"shares": 2023994000.0, "ratio": 0.5}):
            raw = asyncio.run(exposure.get_share_count_scenarios("AAPL", [{"price": 10}]))
        self.assertIn('"shares": 2023994000,', raw)
        self.assertEqual(json.loads(raw), {"shares": 2023994000, "ratio": 0.5})


if __name__ == "__main__":
    unittest.main()
