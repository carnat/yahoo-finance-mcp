"""Parity cases: an official source that was read is not empty, and a match must be the same company and measure (4.2.5).

Live 4.2.1 answers of 2026-12-29 that these cases reproduce:

- `get_public_event_timeline` NVDA, 15 to 20 November, limit 8, answered SEC EMPTY_RESULT, while `sources: ["sec"]` returned
  the 17 November 8-K: newer news rows had filled the capped list. `search_company_news` MU did the same.
- `get_uk_company_filings` AAPL answered OK with USE_OFFICIAL_EVIDENCE for "APPLE INC LTD", a dissolved UK company.
- `reconcile_metric_sources` MSFT eps_diluted compared 4.92 with "$207 million", read from a sentence about both.
"""

from __future__ import annotations

import contextlib
import json
import urllib.parse
from unittest.mock import patch

import server
from scripts.parity.cases_news_a import YAHOO_AUTH_ROUTES, YAHOO_QUOTE_SUMMARY, coverage_view, sec_filing, sec_scn, tool_case, yahoo_row
from scripts.parity.cases_providers import CH, CH_KEY, _python_env, _worker_js
from scripts.parity.harness import Case
from yfmcp import metric_reconciliation as mr

CASES: list[Case] = []

# ── The news cap ──────────────────────────────────────────────────────────────────────────────

_INFO = {"shortName": "Zcap Corp", "longName": "Zcap Corp", "exchange": "NMS"}
_CIK = 9990425
_8K = [sec_filing("8-K", f"000{_CIK}-26-00000{n}", f"a{n}.htm", filed=day) for n, day in ((1, "2026-10-05"), (2, "2026-10-06"))]
# Newer than both filings, so a newest-first cap of three keeps only these.
_NEWS = [yahoo_row(f"Zcap Corp headline number {n}", f"2026-10-1{n}T12:00:00+00:00") for n in range(4)]
_MIXED = ["sec", "yahoo_finance_news"]


def _scn(filings=_8K, news=_NEWS, **extra) -> dict:
    return sec_scn(_CIK, filings, info=dict(_INFO), news=news, **extra)


def _sec_view(v: dict) -> dict:
    rows = v.get("timeline") or v.get("items") or []
    return {"sec": v["sourceStatus"].get("sec"), "types": sorted({r["sourceType"] for r in rows}), "count": len(rows), "truncated": coverage_view(v)["truncated"]}


def _cut(returned: int, cut: int) -> dict:
    total = returned + cut
    row = {"status": "OK", "rawCount": total, "filteredCount": total}
    return {**row, "acceptedCount": total, "returnedCount": returned, "truncatedCount": cut, "hasMoreAccepted": True} if cut else row


_WINDOW = ("2026-10-01", "2026-10-15")
CASES += [
    tool_case("events425.timeline_filings_cut_by_newer_news_are_not_an_empty_source", ["EV425-1"], "timeline",
              ["ZCAP", *_WINDOW, _MIXED, 3, True], _scn(), select=_sec_view,
              expect={"sec": _cut(0, 2), "types": ["yahoo_finance_news"], "count": 3, "truncated": [["sec", 2, 0, 2]]}),
    tool_case("events425.search_filings_cut_by_newer_news_are_not_an_empty_source", ["EV425-1"], "search",
              ["ZCAP", "c", *_WINDOW, _MIXED, 3], _scn(), select=_sec_view,
              expect={"sec": _cut(0, 2), "types": ["yahoo_finance_news"], "count": 3, "truncated": [["sec", 2, 0, 2]]}),
    tool_case("events425.news_filings_cut_are_counted", ["EV425-1"], "news",
              ["ZCAP", 3, 14, _MIXED], _scn(), select=lambda v: {k: v["sourceStatus"]["sec"].get(k) for k in ("status", "rawCount")},
              expect={"status": "OK", "rawCount": 2}),
    # One filing kept, one cut.
    tool_case("events425.timeline_a_partly_returned_source_says_how_many_were_left_out", ["EV425-1"], "timeline",
              ["ZCAP", *_WINDOW, _MIXED, 5, True], _scn(), select=lambda v: v["sourceStatus"]["sec"], expect=_cut(1, 1)),
    # Nothing cut: the row keeps the shape it had.
    tool_case("events425.timeline_with_room_keeps_its_plain_row", ["EV425-1"], "timeline",
              ["ZCAP", *_WINDOW, _MIXED, 50, True], _scn(), select=lambda v: [v["sourceStatus"]["sec"], v["coverage"].get("truncatedSources") or []],
              expect=[_cut(2, 0), []]),
    # A source that really held nothing in the window is still empty.
    tool_case("events425.timeline_a_source_with_nothing_in_the_window_is_still_empty", ["EV425-1"], "timeline",
              ["ZCAP", *_WINDOW, _MIXED, 3, True], _scn(filings=[sec_filing("8-K", f"000{_CIK}-26-000009", "z.htm", filed="2026-08-01")]),
              select=lambda v: v["sourceStatus"]["sec"], expect={"status": "EMPTY_RESULT", "rawCount": 0, "filteredCount": 0}),
    # Filings the query did not match were not cut.
    tool_case("events425.search_filings_the_query_did_not_match_are_not_counted", ["EV425-1"], "search",
              ["ZCAP", "headline", *_WINDOW, _MIXED, 10], _scn(), select=lambda v: v["sourceStatus"]["sec"],
              expect={"status": "EMPTY_RESULT", "rawCount": 0, "filteredCount": 0}),
]

# ── The UK register ───────────────────────────────────────────────────────────────────────────

_CH_ENV = {"COMPANIES_HOUSE_API_KEY": CH_KEY}


def _uk(name: str, ticker: str, issuer: str, items: list[tuple[str, str, str]], expect, company_name: str | None = None) -> None:
    async def py():
        with contextlib.ExitStack() as stack:
            stack.enter_context(_python_env(_CH_ENV))
            stack.enter_context(patch.object(server.yf, "Ticker", lambda _s: type("T", (), {"info": {"longName": issuer, "shortName": issuer}})()))
            return json.loads(await server.get_uk_company_filings(ticker, None, company_name))

    rows = [{"company_number": n, "title": t, "company_status": s} for n, t, s in items]
    routes = {**YAHOO_AUTH_ROUTES,
              YAHOO_QUOTE_SUMMARY: {"json": {"quoteSummary": {"result": [{"price": {"longName": issuer, "shortName": issuer}}], "error": None}}},
              f"{CH}/search/companies?q={urllib.parse.quote(company_name or issuer, safe='')}&items_per_page=20": {"json": {"items": rows}},
              **{f"{CH}/company/{n}/filing-history?items_per_page=25": {"json": {"items": [], "total_count": 1}} for n, _t, _s in items}}
    CASES.append(Case(name=f"events425.uk_{name}", ids=["EV425-2"], py=py, routes=routes, expect=expect,
                      ts=_worker_js(_CH_ENV, f"return JSON.parse(await m.yahooFinance.getUkCompanyFilings({json.dumps(ticker)}, null, {json.dumps(company_name)}));"),
                      select=lambda v: [v["status"], (v.get("company") or {}).get("companyNumber"), [c["companyNumber"] for c in v.get("candidates") or []]]))


_uk("us_issuer_is_not_a_small_uk_company_of_the_same_name", "AAPL", "Apple Inc.", [("10000001", "APPLE INC LTD", "dissolved")],
    ["COMPANY_NOT_MATCHED", None, ["10000001"]])
_uk("us_issuer_is_not_an_active_uk_company_with_another_legal_form", "ZUS", "Zus Group Holdings", [("10000002", "ZUS LIMITED", "active")],
    ["COMPANY_NOT_MATCHED", None, ["10000002"]])
_uk("uk_issuer_listed_in_new_york_still_matches", "ARMX", "Armx Holdings plc", [("10000003", "ARMX LIMITED", "active"), ("10000004", "ARMX HOLDINGS PUBLIC LIMITED COMPANY", "active")],
    ["OK", "10000004", []])
_uk("london_listing_keeps_the_looser_match", "IQEX.L", "IQEX Group", [("10000005", "IQEX PLC", "active")], ["OK", "10000005", []])
_uk("a_name_the_caller_gives_keeps_the_looser_match", "ZUS", "Zus Group Holdings", [("10000002", "ZUS LIMITED", "active")],
    ["OK", "10000002", []], company_name="Zus")

# ── A per-share figure in a release sentence ──────────────────────────────────────────────────

_QUARTER = {"periodType": "QUARTER", "periodEnd": "2026-09-30", "periodStart": "2026-07-01", "fiscalQuarter": 1, "fiscalYears": [2027]}
_BOTH = "Investment gains in the quarter increased net income and diluted earnings per share by $207 million and $0.03, respectively."
_EPS = "Diluted earnings per share for the quarter was $4.92."


def _release(name: str, metric: str, text: str, expect) -> None:
    release = {"status": "READ", "text": text, "url": None, "filingDate": None, "accessionNumber": None}
    CASES.append(Case(name=f"events425.release_{name}", ids=["EV425-3"], py=lambda: mr.release_observation(release, metric, _QUARTER, "USD"),
                      ts={"module": "metricReconciliation", "fn": "releaseObservation", "args": [release, metric, _QUARTER, "USD"]},
                      select=lambda v: [v["status"], v["value"], v.get("rejectedCandidates")], expect=expect))


_release("an_amount_in_millions_is_not_earnings_per_share", "eps_diluted", _BOTH, ["NOT_FOUND_IN_TEXT", None, 1])
_release("the_per_share_figure_after_it_is_read", "eps_diluted", f"{_BOTH} {_EPS}", ["FOUND", 4.92, None])
_release("net_income_in_millions_is_still_read", "net_income", "Net income for the quarter was $36.6 billion.", ["FOUND", 36600000000, None])
