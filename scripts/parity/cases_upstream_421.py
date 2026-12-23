"""Parity cases: the 4.2.1 upstream reconciliation (docs/upstream-sync.md).

- Class-share tickers: "BRK.B" and "BRK/B" take Yahoo's hyphen form ("BRK-B") before the tool-call gate, in the
  ticker arguments of every public action (upstream b9c1765). Worker: `normalizeTickerArgs` (worker/src/tools.ts),
  called by the dispatcher. Python: `normalize_ticker_args` (yfmcp/validation.py), called by the expanded-mode
  wrapper and the grouped router.
- get_calendar upcoming: `earningsDateConfirmed` is true only when Yahoo's `isEarningsDateEstimate` is false and
  there is a date (yfinance 1.9.0 #3074 reads the same flag).
"""

from __future__ import annotations

import copy
import json

from scripts.parity.cases_major_300 import _CAL_COMMON, _CAL_FULL, _calendar_case, _summary
from scripts.parity.harness import Case
from yfmcp.validation import normalize_ticker_args

CASES: list[Case] = []

# ── Class-share tickers ─────────────────────────────────────────────────────────────────────────────────────────
NORMALIZE_ROWS: list[tuple[str, str, dict]] = [
    ("dot", "get_market_quote", {"ticker": "BRK.B"}),
    ("slash_lower_spaced", "get_market_quote", {"ticker": " brk/b "}),
    ("class_a", "get_company_profile", {"ticker": "MOG.A"}),
    ("hyphen_unchanged", "get_market_quote", {"ticker": "BRK-B"}),
    ("exchange_suffixes_unchanged", "get_market_snapshot", {"ticker": ["SHOP.TO", "RIO.L", "7203.T", "0700.HK", "^GSPC"]}),
    ("other_class_letter_unchanged", "get_market_quote", {"ticker": "BRK.C"}),
    ("list_items", "get_market_snapshot", {"ticker": ["BRK.B", "AAPL", "BF/B"], "mode": "compact"}),
    ("tickers_and_subject", "compare_peer_valuations", {"subject": "BRK.B", "tickers": ["BRK.A", "MSFT"]}),
    ("non_ticker_args_unchanged", "get_market_quote", {"ticker": "AAPL", "note": "BRK.B"}),
    ("unknown_tool_unchanged", "not_a_tool", {"ticker": "BRK.B"}),
]


def _py_normalize(rows):
    return {label: normalize_ticker_args(action, copy.deepcopy(args)) for label, action, args in rows}


CASES += [Case(
    name="upstream421.class_share_tickers_take_the_hyphen_form",
    ids=["U421-1"],
    py=lambda: _py_normalize(NORMALIZE_ROWS),
    ts={"js": ("const out = {};\n"
               f"for (const [label, action, a] of {json.dumps([list(r) for r in NORMALIZE_ROWS])}) "
               "out[label] = m.tools.normalizeTickerArgs(action, a);\n"
               "return out;")},
    expect={
        "dot": {"ticker": "BRK-B"},
        "slash_lower_spaced": {"ticker": "BRK-B"},
        "class_a": {"ticker": "MOG-A"},
        "hyphen_unchanged": {"ticker": "BRK-B"},
        "exchange_suffixes_unchanged": {"ticker": ["SHOP.TO", "RIO.L", "7203.T", "0700.HK", "^GSPC"]},
        "other_class_letter_unchanged": {"ticker": "BRK.C"},
        "list_items": {"ticker": ["BRK-B", "AAPL", "BF-B"], "mode": "compact"},
        "tickers_and_subject": {"subject": "BRK-B", "tickers": ["BRK-A", "MSFT"]},
        "non_ticker_args_unchanged": {"ticker": "AAPL", "note": "BRK.B"},
        "unknown_tool_unchanged": {"ticker": "BRK.B"},
    },
)]

# ── get_calendar: Yahoo's isEarningsDateEstimate ────────────────────────────────────────────────────────────────
_CAL_ANNOUNCED = copy.deepcopy(_CAL_FULL)
_CAL_ANNOUNCED["earnings"]["isEarningsDateEstimate"] = False
_CAL_ANNOUNCED_WRAPPED = copy.deepcopy(_CAL_FULL)
_CAL_ANNOUNCED_WRAPPED["earnings"]["isEarningsDateEstimate"] = {"raw": False}
_CAL_NO_FLAG = copy.deepcopy(_CAL_FULL)
del _CAL_NO_FLAG["earnings"]["isEarningsDateEstimate"]

_FULL_CALENDAR = {
    "earnings": {"earningsDate": ["2026-11-05T23:20:00.000Z", "2026-11-09T23:20:00.000Z"], "earningsAverage": 1.94,
                 "earningsLow": 1.8, "earningsHigh": 2.1, "revenueAverage": 95000000000, "revenueLow": 91000000000,
                 "revenueHigh": None},
    "exDividendDate": "2026-11-04T00:00:00.000Z", "dividendDate": "2026-11-11T00:00:00.000Z"}
_DATED = {"earningsDateSource": "YAHOO_CALENDAR", "recommendedNextAction": "CHECK_OFFICIAL_RELEASES",
          "calendar": _FULL_CALENDAR}


def _expect(ticker: str, confirmed: bool) -> dict:
    return {"ticker": ticker, **_CAL_COMMON, "earningsDateConfirmed": confirmed, **_DATED}


CASES += [
    _calendar_case("u421_an_announced_date_is_confirmed", "U421CAL1",
                   _summary("calendarEvents", _CAL_ANNOUNCED), _expect("U421CAL1", True)),
    _calendar_case("u421_a_wrapped_announced_flag_is_confirmed", "U421CAL2",
                   _summary("calendarEvents", _CAL_ANNOUNCED_WRAPPED), _expect("U421CAL2", True)),
    _calendar_case("u421_no_estimate_flag_stays_unconfirmed", "U421CAL3",
                   _summary("calendarEvents", _CAL_NO_FLAG), _expect("U421CAL3", False)),
    _calendar_case("u421_an_announced_flag_without_dates_stays_unconfirmed", "U421CAL4", _summary("calendarEvents", {
        "maxAge": 1, "earnings": {"earningsDate": [], "isEarningsDateEstimate": False}}), {
        "ticker": "U421CAL4", **_CAL_COMMON, "earningsDateSource": "UNKNOWN", "recommendedNextAction": "NONE",
        "calendar": {"earnings": {"earningsDate": [], "earningsAverage": None, "earningsLow": None, "earningsHigh": None,
                                  "revenueAverage": None, "revenueLow": None, "revenueHigh": None},
                     "exDividendDate": None, "dividendDate": None}}),
]
