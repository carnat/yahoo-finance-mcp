"""Parity cases: one row per period, the currency a fact is tagged in, and whose shares a sentence is about (4.2.6).

Live 4.2.1 answers of 2026-12-29 that these cases reproduce:

- `get_historical_prices` MSFT 3mo/1mo ended with two December rows (closes 466.63 and 461.84) and 1mo/1wk with two rows for the
  week of 28 December. Python reads through yfinance, which merges them.
- `extract_total_revenue` ASML said SEC has no revenue facts for its 20-F; it tags revenue under us-gaap in EUR.
- `extract_dilution_bridge` TSM listed a SAFE as a claim on TSMC's shares, from a sentence on how it values its investments.
"""

from __future__ import annotations

import asyncio
import json

from scripts.parity.cases_sec_earnings import _python_env
from scripts.parity.harness import Case
from yfmcp import capital_structure as cs

CASES: list[Case] = []

# ── The live row (Worker only: yfinance merges it for Python, and is not installed as a provider here) ───────


def _chart(rows: list[tuple[int, float | None, float | None, float | None, float | None, int | None]]) -> dict:
    ts, o, h, low, c, v = (list(x) for x in zip(*rows, strict=True))
    return {"json": {"chart": {"error": None, "result": [{
        "meta": {"currency": "USD", "symbol": "ZLIV", "exchangeTimezoneName": "America/New_York", "gmtoffset": -18000}, "timestamp": ts,
        "indicators": {"quote": [{"open": o, "high": h, "low": low, "close": c, "volume": v}], "adjclose": [{"adjclose": [x and x - 1 for x in c]}]}}]}}}


def _history(name: str, interval: str, rows: list, expect: list) -> None:
    CASES.append(Case(
        name=f"prices426.{name}", ids=["PR426-1"], py=lambda: expect, expect=expect,
        ts={"js": "const out = JSON.parse(await m.yahooFinance.getHistoricalPrices('ZLIV', '3mo', args[0])); "
                  "return out.map((r) => [r.tradingDate, r.open, r.high, r.low, r.close, r.volume, r.adjClose]);", "args": [interval], "isolate": True},
        routes={"https://query1.finance.yahoo.com/v8/finance/chart/ZLIV*": _chart(rows), "https://query2.finance.yahoo.com/v8/finance/chart/ZLIV*": _chart(rows)}))


# 2026-11-01, 2026-12-01 and 2026-12-28 at midnight in New York; the live row is the close of 2026-12-29.
_NOV, _DEC, _W52, _W51, _LIVE = 1793505600, 1796101200, 1798434000, 1797829200, 1798578001
_N = (_NOV, 100.0, 110.0, 90.0, 105.0, 1000)
_history("monthly_live_row_is_part_of_its_month", "1mo", [_N, (_DEC, 105.0, 112.0, 101.0, 108.0, 900), (_LIVE, 109.0, 113.5, 107.0, 111.0, 50)],
         [["2026-11-01", 100, 110, 90, 105, 1000, 104], ["2026-12-01", 105, 113.5, 101, 111, 950, 110]])
_history("weekly_live_row_is_part_of_its_week", "1wk", [(_W51, 100.0, 110.0, 90.0, 105.0, 1000), (_W52, 105.0, 112.0, 101.0, 108.0, 900), (_LIVE, 109.0, 111.0, 99.0, 100.0, 50)],
         [["2026-12-21", 100, 110, 90, 105, 1000, 104], ["2026-12-28", 105, 112, 99, 100, 950, 99]])
_history("a_live_row_without_a_close_keeps_the_bar_close", "1mo", [_N, (_DEC, None, 112.0, 101.0, 108.0, 900), (_LIVE, 109.0, None, None, None, None)],
         [["2026-11-01", 100, 110, 90, 105, 1000, 104], ["2026-12-01", 109, 112, 101, 108, 900, 107]])
_history("two_months_stay_two_rows", "1mo", [_N, (_DEC, 105.0, 112.0, 101.0, 108.0, 900)],
         [["2026-11-01", 100, 110, 90, 105, 1000, 104], ["2026-12-01", 105, 112, 101, 108, 900, 107]])
_history("two_weeks_stay_two_rows", "1wk", [(_W51, 100.0, 110.0, 90.0, 105.0, 1000), (_W52, 105.0, 112.0, 101.0, 108.0, 900)],
         [["2026-12-21", 100, 110, 90, 105, 1000, 104], ["2026-12-28", 105, 112, 101, 108, 900, 107]])
_history("daily_rows_are_not_merged", "1d", [(_W52 + 34200, 100.0, 110.0, 90.0, 105.0, 1000), (_LIVE, 109.0, 111.0, 99.0, 100.0, 50)],
         [["2026-12-28", 100, 110, 90, 105, 1000, 104], ["2026-12-29", 109, 111, 99, 100, 50, 99]])

# ── The currency a fact is tagged in ──────────────────────────────────────────────────────────

_CIK = 9990426
_REVENUE = "RevenueFromContractWithCustomerExcludingAssessedTax"


def _facts(unit: str | None) -> dict:
    row = {"start": "2025-01-01", "end": "2025-12-31", "val": 32667300000, "accn": f"{_CIK:010d}-26-000001", "fy": 2025, "fp": "FY", "form": "20-F", "filed": "2026-02-20"}
    concept = {_REVENUE: {"units": {unit: [row]}}} if unit else {"Assets": {"units": {"EUR": [row]}}}
    recent = {"form": ["20-F"], "accessionNumber": [f"{_CIK:010d}-26-000001"], "filingDate": ["2026-02-20"], "reportDate": ["2025-12-31"],
              "primaryDocument": ["doc.htm"], "acceptanceDateTime": ["2026-02-20T21:05:00.000Z"], "items": [""], "isInlineXBRL": [1]}
    routes: dict = {
        "https://www.sec.gov/files/company_tickers.json": {"json": {"0": {"cik_str": _CIK, "ticker": "ZEU", "title": "ZEU NV"}}},
        f"https://data.sec.gov/submissions/CIK{_CIK:010d}.json": {"json": {"cik": str(_CIK), "filings": {"recent": recent}}},
        f"https://data.sec.gov/api/xbrl/companyfacts/CIK{_CIK:010d}.json": {"json": {"cik": _CIK, "facts": {"us-gaap": concept}}},
        "https://data.sec.gov/api/xbrl/companyconcept/*": {"status": 404}}
    if unit:
        routes[f"https://data.sec.gov/api/xbrl/companyconcept/CIK{_CIK:010d}/us-gaap/{_REVENUE}.json"] = {"json": {"units": {unit: [row]}}}
    return routes


def _total(name: str, unit: str | None, expect: list, accession: str | None = None) -> None:
    args = {"ticker": "ZEU", "filing_type": "20-F", **({"accession_number": accession} if accession else {})}

    def py() -> dict:
        import server
        with _python_env():
            return json.loads(asyncio.run(server.extract_sec_filing_fact(fact_type="total_revenue", **args)))

    def view(v: dict) -> list:
        d = v["data"] if isinstance(v.get("data"), dict) else v
        return [d.get("value"), d.get("code"), next((w["message"] for w in d.get("warnings") or []), None)]

    CASES.append(Case(name=f"prices426.{name}", ids=["PR426-2"], py=py, routes=_facts(unit), select=view, expect=expect,
                      ts={"js": "m.response.setWorkerEnv({}); return JSON.parse(await m.tools.callTool('extract_sec_filing_fact', args[0]));",
                          "args": [{**args, "fact_type": "total_revenue"}], "isolate": True}))


_NOTE = " in USD, the only currency this action reads; it is tagged in EUR, which reconcile_metric_sources reads"
_total("revenue_tagged_in_euros_is_named", "EUR", [None, "NO_COMPANYCONCEPT_FACT_FOR_FORM", f"SEC companyconcept has no {_REVENUE} facts for filing type 20-F{_NOTE}."])
_total("revenue_that_is_not_tagged_says_only_that", None, [None, "NO_COMPANYCONCEPT_FACT_FOR_FORM", f"SEC companyconcept has no {_REVENUE} facts for filing type 20-F."])

# ── Whose shares a sentence is about ──────────────────────────────────────────────────────────

_VALUATION = ("The fair values of convertible preferred stocks, convertible bonds, simple agreement for future equity, mutual funds and non-publicly traded "
              "equity investments are mainly determined by using the asset approach, income approach or market approach.")
_ISSUED = "In October 2025, the Company issued a Simple Agreement for Future Equity (\u201cSAFE\u201d) to an investor in exchange for cash consideration of $100.0."
_PREFERRED = "Each share of our convertible preferred stock is convertible at any time into shares of common stock."


def _claims(name: str, sentences: list[str], kinds: list[str]) -> None:
    text = " ".join(["The Company reports the following.", *sentences, "The next note follows."])
    match = {"contextText": text, "sectionHeading": None, "documentUrl": None, "filingDate": None, "accessionNumber": None}
    CASES.append(Case(name=f"prices426.{name}", ids=["PR426-3"], expect=kinds, select=lambda v: sorted(c["kind"] for c in v),
                      py=lambda: cs.share_claim_signals([cs.TextMatch(context_text=text, section_heading=None, document_url=None, filing_date=None, accession_number=None)]),
                      ts={"module": "capitalStructure", "fn": "shareClaimSignals", "args": [[match]]}))


_claims("how_investments_are_valued_is_not_a_share_claim", [_VALUATION], [])
_claims("an_issued_safe_is_still_a_share_claim", [_ISSUED], ["SAFE"])
_claims("both_sentences_quote_only_the_issued_safe", [_VALUATION, _ISSUED, _PREFERRED], ["CONVERTIBLE_PREFERRED", "SAFE"])
