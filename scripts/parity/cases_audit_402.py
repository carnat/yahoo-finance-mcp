"""Parity cases for release 4.0.2: the no-new-field fixes from the 4.0.1 audit (mcp-audit-2026-12-11, F64-F93).

Each case runs in both runtimes and pins the repaired behaviour with `expect`.
"""

from __future__ import annotations

from scripts.parity.cases_accession import GEOX_NEW_10K, GEOX_ROUTES
from scripts.parity.cases_audit_2265 import _AAPL_LIKE, _ladder_filing
from scripts.parity.cases_capital_structure import _capital
from scripts.parity.cases_neutrality import _tool_case
from scripts.parity.harness import Case

import server  # noqa: E402
from yfmcp.tools import sec as _sec

CASES: list[Case] = []


# ── F64: a region narrows "revenue" to that region ─────────────────────────────────────────────────────────────
def _fact_view(v: dict) -> dict:
    data = v.get("data") if isinstance(v.get("data"), dict) else {}
    ev = data.get("evidence")
    ev = ev[0] if isinstance(ev, list) and ev else ev if isinstance(ev, dict) else {}
    return {"ok": v.get("ok"), "region": data.get("region"), "value": data.get("value"),
            "evidenceAccession": (ev or {}).get("accessionNumber")}


CASES += [
    # Before 4.0.2 the Worker returned total revenue (500M) for fact "revenue" with a region, echoing the region.
    _tool_case("audit402.extract_sec_filing_fact.revenue_with_region_is_geographic", "extract_sec_filing_fact",
               {"ticker": "GEOX", "fact": "revenue", "region": "China"},
               lambda: server.extract_sec_filing_fact("GEOX", fact="revenue", region="China"), _fact_view,
               routes=GEOX_ROUTES, ids=("F64",),
               expect={"ok": True, "region": "China", "value": 200_000_000,
                       "evidenceAccession": GEOX_NEW_10K}),
    _tool_case("audit402.extract_sec_filing_fact.revenue_without_region_stays_total", "extract_sec_filing_fact",
               {"ticker": "GEOX", "fact": "revenue"},
               lambda: server.extract_sec_filing_fact("GEOX", fact="revenue"), _fact_view,
               routes=GEOX_ROUTES, ids=("F64",),
               expect={"ok": True, "region": None, "value": 500_000_000,
                       "evidenceAccession": GEOX_NEW_10K}),
]


# ── F71: a discrete quarter is labelled with its quarter ───────────────────────────────────────────────────────
for _key, _fp, _start, _end, _suffix in [
    ("q3_ninety_days", "Q3", "2026-03-29", "2026-06-27", " Q3"),
    ("q2_lowercase", "q2", "2026-04-01", "2026-06-30", " Q2"),
    ("q3_year_to_date_is_not_a_quarter", "Q3", "2025-09-28", "2026-06-27", ""),
    ("annual_fact", "FY", "2025-09-28", "2026-09-26", ""),
    ("no_start", "Q1", None, "2026-03-31", ""),
]:
    CASES.append(Case(name=f"audit402.discrete_quarter_suffix.{_key}", ids=["F71"],
                      py=(lambda a=(_fp, _start, _end): _sec._discrete_quarter_suffix(*a)),
                      ts={"module": "sec", "fn": "discreteQuarterSuffix", "args": [_fp, _start, _end]}, expect=_suffix))


# ── F72: when the tagged ladder places the debt, notLaddered and the gap agree with it ─────────────────────────
_NO_MATURITY = ("tst:SeniorNotesMember", dict(face=91_281_000_000, carrying=91_281_000_000))


def _gap_view(v: dict) -> dict:
    cov = v.get("ladderCoverage") or {}
    return {"ladderedAmount": cov.get("ladderedAmount"), "ladderedAmountBasis": cov.get("ladderedAmountBasis"),
            "notLaddered": cov.get("notLaddered"), "gap": cov.get("gap")}


CASES += [
    # AAPL's 10-K: before 4.0.2 notLaddered listed the note as NO_MATURITY_DATE and the gap was all of total debt.
    _capital("audit402.capital_structure.tagged_ladder_gap_and_not_laddered_agree", ["F72"],
             _ladder_filing(_AAPL_LIKE, 91_281_000_000, rows=[_NO_MATURITY]), filing="10-K", select=_gap_view,
             expect={"ladderedAmount": 91_281_000_000, "ladderedAmountBasis": "TAGGED", "notLaddered": [],
                     "gap": {"amount": 0, "inNotLaddered": 0, "inReconciliationDifference": None}}),
]


# ── F66: a reported gross margin is not guidance ───────────────────────────────────────────────────────────────
from yfmcp import extraction_rules as _er  # noqa: E402


def _gm(v: dict) -> dict | None:
    gm = v.get("grossMargin")
    return None if gm is None else {"low": gm["low"], "high": gm["high"]}


for _key, _text, _want in [
    ("nvda_reported_margins_are_not_guidance",
     "GAAP and non-GAAP gross margins were 74.8% and 74.9%, respectively. Revenue was $57.0 billion.", None),
    ("margin_that_increased_is_not_guidance", "Gross margin increased to 45% to 46% on product mix.", None),
    ("expects_gross_margin_range_is_kept", "For the first quarter of 2026, the company expects gross margin of 41% to 43%.",
     {"low": "41", "high": "43"}),
    ("outlook_colon_range_is_kept", "Outlook: gross margin 52.5% - 54.5% for the second quarter.", {"low": "52.5", "high": "54.5"}),
]:
    CASES.append(Case(name=f"audit402.guidance_ranges.{_key}", ids=["F66"], py=(lambda t=_text: _er.guidance_ranges(t)),
                      ts={"module": "extractionRules", "fn": "guidanceRanges", "args": [_text]}, select=_gm, expect=_want))


# ── F70: an unknown ticker in analyze_position_signals ────────────────────────────────────────────────────────
import asyncio  # noqa: E402
import json  # noqa: E402
from unittest.mock import patch  # noqa: E402

from scripts.parity.cases_audit_2265 import _NF, _NOT_FOUND_ROUTES, _UnknownTicker, _snapshot_view  # noqa: E402
from yfmcp.envelope import _envelope_tool_result  # noqa: E402
from yfmcp.tools import fundamentals as _fundamentals  # noqa: E402
from yfmcp.tools import pricing as _pricing  # noqa: E402


def _py_position(ticker: str):
    def run():
        with patch.object(_pricing.yf, "Ticker", _UnknownTicker), patch.dict(_pricing._tool_cache._store, {}, clear=True):
            raw = asyncio.run(_fundamentals.get_position_score_inputs(ticker))
        return _envelope_tool_result("analyze_position_signals", raw)
    return run


# Before 4.0.2: ok true, PARTIAL, all six components FAILED, RETRY. Now TICKER_NOT_FOUND, retryable false, as get_market_snapshot.
CASES.append(Case(
    name="audit402.position_signals.unknown_ticker_is_ticker_not_found", ids=["F70"], py=_py_position("ZZZZQQ"),
    ts={"js": 'm.response.setWorkerEnv({}); return (await m.tools.callToolResult("analyze_position_signals", {ticker: "ZZZZQQ"})).value;',
        "isolate": True},
    routes=_NOT_FOUND_ROUTES, select=_snapshot_view,
    expect={"ok": False, "code": "TICKER_NOT_FOUND", "message": "No provider data was found for the requested ticker.", "retryable": False}))


# ── F74: an up-front buyback payment already made is reported, not committed ──────────────────────────────────
from yfmcp import funding_schedule as _fs  # noqa: E402

for _key, _sentence, _want in [
    ("aapl_asr_up_front_payments_are_reported",
     "Under the terms of the ASRs, financial institutions committed to deliver shares of the Company's common stock during the "
     "purchase periods in exchange for up-front payments totaling $10.0 billion.", {"classification": "REPORTED_ACTUAL", "category": "commitment"}),
    ("made_an_up_front_payment_is_reported", "The Company made an up-front payment of $2.0 billion under the supply commitment.",
     {"classification": "REPORTED_ACTUAL", "category": "commitment"}),
    ("purchase_obligation_stays_committed",
     "As of September 26, 2026, the Company had manufacturing purchase obligations of $89.7 billion, with $82.7 billion payable within 12 months.",
     {"classification": "COMPANY_DISCLOSED_COMMITTED", "category": "commitment"}),
]:
    CASES.append(Case(name=f"audit402.funding_classify_sentence.{_key}", ids=["F74"], py=(lambda t=_sentence: _fs.classify_sentence(t)),
                      ts={"module": "fundingSchedule", "fn": "classifySentence", "args": [_sentence]}, expect=_want))


# ── F77: get_option_chain checks moneyness and sort_by before any fetch ────────────────────────────────────────
for _key, _moneyness, _sort_by, _want in [
    ("bad_moneyness", "deep", "strike",
     {"error": True, "code": "INPUT_VALIDATION_ERROR", "message": "moneyness must be one of all, itm, otm, near_money."}),
    ("bad_sort_by", "all", "price",
     {"error": True, "code": "INPUT_VALIDATION_ERROR", "message": "sort_by must be one of strike, volume, openInterest, relevance."}),
    ("valid_pair", "near_money", "openInterest", None),
]:
    CASES.append(Case(name=f"audit402.option_chain_enum_failure.{_key}", ids=["F77"],
                      py=(lambda a=_moneyness, b=_sort_by: _pricing._option_chain_enum_failure(a, b)),
                      ts={"js": "return m.pricing.optionChainEnumFailure(args[0], args[1]) ?? null;", "args": [_moneyness, _sort_by]},
                      expect=_want))

# Through the tool: a bad sort_by is refused before any fetch, in both runtimes (no routes, so a fetch would fail the case).
CASES.append(Case(
    name="audit402.option_chain.bad_sort_by_is_refused_before_fetch", ids=["F77"],
    py=lambda: json.loads(asyncio.run(_pricing.get_option_chain("AAPL", "2026-12-18", "calls", moneyness="all", sort_by="price"))),
    ts={"js": 'return JSON.parse(await m.pricing.getOptionChain("AAPL", "2026-12-18", "calls", undefined, undefined, undefined, '
              'undefined, undefined, "all", "price"));', "isolate": True},
    routes={}, select=lambda v: {"error": v.get("error"), "code": v.get("code")},
    expect={"error": True, "code": "INPUT_VALIDATION_ERROR"}))


# ── F75 (clean-message half): provider URLs never reach an error message ──────────────────────────────────────
from yfmcp import envelope as _envelope  # noqa: E402

for _key, _msg, _want in [
    ("yahoo_429_url_is_dropped", "Yahoo API error 429 for https://query1.finance.yahoo.com/v7/finance/options/AAPL?crumb=abc",
     "Yahoo API error 429 for"),
    ("prefixed_404_url_is_dropped",
     "Error fetching option expiration dates for AAPL: Yahoo API error 404 for https://query2.finance.yahoo.com/v7/finance/options/AAPL",
     "Error fetching option expiration dates for AAPL: Yahoo API error 404 for"),
    ("alpha_vantage_url_is_dropped", "Alpha Vantage request https://www.alphavantage.co/query?function=PCR&apikey=demo failed; rate limit",
     "Alpha Vantage request failed; rate limit"),
    ("url_only_falls_back", "https://query1.finance.yahoo.com/v10/finance/quoteSummary/ZZZZQQ", "The upstream data provider request failed."),
    ("message_without_url_is_kept", "Yahoo API error 500", "Yahoo API error 500"),
    # A bare host names where something must point (the transcript source_url guidance); only request URLs with a path go.
    ("bare_host_guidance_is_kept", "source_url must be an https://finance.yahoo.com earnings-call URL",
     "source_url must be an https://finance.yahoo.com earnings-call URL"),
    ("other_hosts_are_kept", "See https://www.sec.gov/cgi-bin/browse-edgar for filings", "See https://www.sec.gov/cgi-bin/browse-edgar for filings"),
]:
    CASES.append(Case(name=f"audit402.clean_provider_message.{_key}", ids=["F75"],
                      py=(lambda t=_msg: _envelope._clean_provider_message(t)),
                      ts={"js": "return m.response.cleanProviderMessage(args[0]);", "args": [_msg]}, expect=_want))


# The all-failed peer valuation message names each ticker with its code, not the providers' raw messages and URLs (F75).
async def _py_peer_404(ticker: str):
    raise RuntimeError(f"Yahoo Finance API error 404 for: https://query1.finance.yahoo.com/v10/finance/quoteSummary/{ticker}?modules=price")


def _py_peers_all_failed():
    with patch.object(_fundamentals, "_valuation_market_inputs", _py_peer_404):
        return json.loads(asyncio.run(_fundamentals.compare_peer_valuations(["ZZZZQQ", "QQQQZZ"])))


CASES.append(Case(
    name="audit402.peer_valuations.all_failed_names_each_ticker_and_code", ids=["F75"], py=_py_peers_all_failed,
    ts={"js": 'return JSON.parse(await m.fundamentals.comparePeerValuations(["ZZZZQQ", "QQQQZZ"]));', "isolate": True},
    routes=_NOT_FOUND_ROUTES,
    expect={"error": True, "message": "Yahoo quote summary failed for every ticker: ZZZZQQ: TICKER_NOT_FOUND "
                                      f"({_NF}); QQQQZZ: TICKER_NOT_FOUND ({_NF})"}))


# ── F83: a decimal broken by a space is one multiple ──────────────────────────────────────────────────────────
from yfmcp import capital_structure as _cs  # noqa: E402


def _multiples(v: dict) -> list:
    return sorted([e.get("multiple"), e.get("metric")] for ev in v.get("evidence", []) for e in ev.get("methods", [])
                  if e.get("method") == "multiple")


for _key, _title, _want in [
    ("broken_decimal_is_one_multiple", "Morgan Stanley says Apple trades at 37. 1x forward earnings.", [[37.1, "earnings"]]),
    ("whole_decimal_is_unchanged", "Morgan Stanley says Apple trades at 37.1x forward earnings.", [[37.1, "earnings"]]),
]:
    _items = [{"title": _title, "summary": "", "url": f"https://example.com/{_key}"}]
    CASES.append(Case(name=f"audit402.analyst_valuation_methods.{_key}", ids=["F83"],
                      py=(lambda i=_items: _cs.analyst_valuation_methods("AAPL", i, [], None)),
                      ts={"js": "return m.capitalStructure.analystValuationMethods(args[0], args[1], args[2], args[3]);",
                          "args": ["AAPL", _items, [], None]},
                      select=_multiples, expect=_want))


# ── F86: a Thai swap price of 0 is "not offered", so null ─────────────────────────────────────────────────────
from yfmcp.tools import thai_funds as _thai  # noqa: E402

for _key, _value, _want in [("zero_is_null", 0, None), ("zero_float_is_null", 0.0, None), ("price_is_kept", 10.5123, 10.5123),
                            ("missing_is_null", None, None)]:
    CASES.append(Case(name=f"audit402.offered_swap_price.{_key}", ids=["F86"], py=(lambda v=_value: _thai._offered_swap_price(v)),
                      ts={"js": "return m.secThailand.offeredSwapPrice(args[0]);", "args": [_value]}, expect=_want))

# Through get_thai_fund_nav: K-EQD-A(D) on 2026-12-11 read sellSwapPrice 0 and buySwapPrice 0.
from scripts.parity import cases_audit_2264 as _a2264  # noqa: E402

_swap_row = {**_a2264._nav_row("ACMEDV", "2026-10-21", 8.3603, 6_711_444_550.0), "sell_price": 8.3603, "buy_price": 8.4022,
             "sell_swap_price": 0, "buy_swap_price": 0}
_swap_case = _a2264._nav_case("audit402.thai_nav.zero_swap_prices_are_null", [_swap_row], {})
_swap_case.ids = ["F86"]
_swap_case.select = lambda v: {k: (json.loads(v) if isinstance(v, str) else v)["data"]["nav"][k]
                               for k in ("sellPrice", "buyPrice", "sellSwapPrice", "buySwapPrice")}
_swap_case.expect = {"sellPrice": 8.3603, "buyPrice": 8.4022, "sellSwapPrice": None, "buySwapPrice": None}
CASES.append(_swap_case)


# ── F88: an 8-K exhibit index that could not be read is not "no EX-99.1" ──────────────────────────────────────
from scripts.parity import cases_sec_earnings as _se  # noqa: E402


def _index_failed_routes(tkr: str, cik: int) -> tuple[dict, str]:
    accn = f"0000{cik:06d}-26-000001"
    wrapper = _se._doc_url(cik, accn, "r8k.htm")
    routes = _se._sec_routes(tkr, cik, [{"accession": accn, "date": "2026-07-14", "primary": "r8k.htm"}],
                             # The 8-K cover page reads, and names no guidance: before 4.0.2 it was read as the release.
                             {wrapper: "<html><body><p>Item 2.02 Results of Operations. See Exhibit 99.1.</p></body></html>"})
    routes[f"https://www.sec.gov/Archives/edgar/data/{cik}/{accn.replace('-', '')}/{accn}-index.htm"] = {"status": 503, "body": ""}
    return routes, wrapper


_r, _wrapper = _index_failed_routes("ZGF", 810006)
CASES.append(Case(
    name="audit402.extract_guidance.unread_exhibit_index_is_not_read_and_retryable", ids=["F88"],
    py=_se._run(lambda: _se._srv().extract_guidance("ZGF")),
    ts={"js": "m.response.setWorkerEnv({}); return m.yahooFinance.extractGuidance(args[0]);", "args": ["ZGF"], "isolate": True},
    routes=_r, select=_se._guidance_view,
    # Before 4.0.2: NOT_DISCLOSED from the cover page, no warning, not retryable.
    expect={"status": "RELEASE_TEXT_NOT_AVAILABLE", "confidence": "NOT_DECISION_GRADE", "retryable": True, "code": "RELEASE_TEXT_NOT_AVAILABLE",
            "sourceUrl": _wrapper, "warningCodes": ["RELEASE_TEXT_NOT_AVAILABLE"], "revenue": _se._NR, "grossMargin": _se._NR, "eps": _se._NR}))


# ── F89: two 8-Ks filed the same day are two events ───────────────────────────────────────────────────────────
from yfmcp.news.providers import sec as _sec_news  # noqa: E402

_MS_FILINGS = [{"accession": "0000950170-26-000101", "date": "2026-10-29", "primary": "earnings8k.htm", "items": "2.02,9.01"},
               {"accession": "0000950170-26-000102", "date": "2026-10-29", "primary": "governance8k.htm", "items": "5.07"}]


def _sec_events_view(v) -> dict:
    events = v[0] if isinstance(v, list) else v.get("items", [])
    return {"accessions": sorted(e.get("accessionNumber") for e in events),
            "distinctGroupIds": len({e.get("duplicateGroupId") for e in events})}


CASES.append(Case(
    name="audit402.sec_events.same_day_8ks_keep_their_own_group_ids", ids=["F89"],
    py=_se._run(lambda: _sec_news._collect_sec_events("ZZMS", filing_types=["8-K"], retrieved_at="2026-11-01T00:00:00Z", max_results=10,
                                                     start_date="2026-10-01", end_date="2026-10-31")),
    ts={"js": 'm.response.setWorkerEnv({}); return await m.newsProvidersSec.collectSecEvents("ZZMS", ["8-K"], 10, '
              '"2026-11-01T00:00:00Z", "2026-10-01", "2026-10-31");', "isolate": True},
    routes=_se._sec_routes("ZZMS", 810007, _MS_FILINGS), select=_sec_events_view,
    # Before 4.0.2 both shared one group id (form + day + issuer), so the timeline kept only one of them.
    expect={"accessions": ["0000950170-26-000101", "0000950170-26-000102"], "distinctGroupIds": 2}))


# ── F90: a ticker SEC has no CIK for is NOT_ELIGIBLE in get_sec_recent_events ─────────────────────────────────
from yfmcp.tools import news as _news_tools  # noqa: E402

_NO_CIK_ROUTES = {"https://www.sec.gov/files/company_tickers.json": {"json": {"0": {"cik_str": 320193, "ticker": "AAPL", "title": "Apple Inc."}}}}


def _sec_recent_view(v) -> dict:
    v = json.loads(v) if isinstance(v, str) else v
    d = v.get("data") if isinstance(v.get("data"), dict) else v
    return {"status": d.get("status"), "sec": (d.get("sourceStatus") or {}).get("sec", {}).get("status"),
            "warningCodes": [w.get("code") for w in d.get("warnings") or []]}


CASES.append(Case(
    name="audit402.sec_recent_events.no_cik_is_not_eligible", ids=["F90"],
    py=_se._run(lambda: _news_tools.get_sec_recent_events("7203.T")),
    ts={"js": 'm.response.setWorkerEnv({}); return await m.news.getSecRecentEvents("7203.T");', "isolate": True},
    routes=_NO_CIK_ROUTES, select=_sec_recent_view,
    # Before 4.0.2: sourceStatus.sec PROVIDER_ERROR with SOURCE_UNAVAILABLE on every call.
    expect={"status": "SOURCE_LIMITED_NOT_FOUND", "sec": "NOT_ELIGIBLE", "warningCodes": ["SOURCE_NOT_ELIGIBLE"]}))


# ═══════════════════════════════════════════════════════════════════════════════════════════════════════════════
# Python-side audit (mcp-python-audit-2026-12-13): fixes that land in both runtimes
# ═══════════════════════════════════════════════════════════════════════════════════════════════════════════════
from scripts.parity.cases_neutrality import _worker  # noqa: E402
from yfmcp.envelope import _mcp_failure  # noqa: E402


def _as_dict(v):
    return json.loads(v) if isinstance(v, str) else v


# ── PY-13: a handler's own retryable lands in meta as well as error, in both runtimes ──────────────────────────
def _retry_view(v) -> dict:
    v = _as_dict(v)
    err = v.get("error") or {}
    return {"ok": v.get("ok"), "code": err.get("code"), "errorRetryable": err.get("retryable"),
            "metaRetryable": (v.get("meta") or {}).get("retryable")}


for _key, _retryable in [("false", False), ("true", True)]:
    _legacy = json.dumps({"error": True, "code": "TICKER_NOT_FOUND", "message": "No provider data was found for the requested ticker.",
                          "retryable": _retryable})
    CASES.append(Case(
        name=f"audit402py.legacy_error_retryable_{_key}_is_in_meta_and_error", ids=["PY-13"],
        py=(lambda t=_legacy: _envelope_tool_result("analyze_position_signals", t)),
        ts={"js": _worker("return JSON.parse(m.response.mcpSuccess(args[0], args[1]));"), "args": ["analyze_position_signals", _legacy],
            "isolate": True},
        select=_retry_view,
        # Before 4.0.2: Python put it in error only, the Worker in neither.
        expect={"ok": False, "code": "TICKER_NOT_FOUND", "errorRetryable": _retryable, "metaRetryable": _retryable}))


# ── PY-8: a failure built with a provider's raw message never carries its URL ──────────────────────────────────
_RAW_429 = "429 Client Error: Too Many Requests for url: https://query2.finance.yahoo.com/v7/finance/options/AAPL?date=1766016000"
CASES.append(Case(
    name="audit402py.mcp_failure_cleans_a_provider_url_from_the_message", ids=["PY-8"],
    py=lambda: json.loads(_mcp_failure("get_option_chain", "PROVIDER_ERROR", _RAW_429)),
    ts={"js": _worker("return JSON.parse(m.response.mcpFailure(args[0], args[1], args[2]));"),
        "args": ["get_option_chain", "PROVIDER_ERROR", _RAW_429], "isolate": True},
    select=lambda v: {"hasUrl": "https://" in v["error"]["message"], "hasFinanceHost": "finance.yahoo.com" in v["error"]["message"],
                      "code": v["error"]["code"]},
    expect={"hasUrl": False, "hasFinanceHost": False, "code": "PROVIDER_ERROR"}))


# ── PY-7: explicit dates are the window; the lookback counts back from the end date, not from today ────────────
from yfmcp.news import shared as _news_shared  # noqa: E402

for _key, _args, _want in [
    # A start date is the lower bound: a window in the past is not emptied by "today minus 14 days".
    ("start_and_end_in_the_past", ["2026-01-15T10:00:00Z", "2026-01-01", "2026-01-31", 14], True),
    # Only an end date: the lookback counts back from it (cutoff 2026-01-18).
    ("end_only_inside_lookback_from_end", ["2026-01-20T10:00:00Z", "", "2026-02-01", 14], True),
    ("end_only_outside_lookback_from_end", ["2026-01-10T10:00:00Z", "", "2026-02-01", 14], False),
    ("after_end_is_out", ["2026-02-02T10:00:00Z", "2026-01-01", "2026-02-01", 14], False),
    ("before_start_is_out", ["2025-12-31T10:00:00Z", "2026-01-01", "2026-02-01", 14], False),
]:
    CASES.append(Case(name=f"audit402py.within_date_window.{_key}", ids=["PY-7", "F93"],
                      py=(lambda a=_args: _news_shared._within_date_window(*a)),
                      ts={"module": "newsShared", "fn": "withinDateWindow", "args": _args}, expect=_want))


# ── PY-3: extract_sec_filing_fact routes as the Worker does ────────────────────────────────────────────────────
def _unsupported_view(v: dict) -> dict:
    err = v.get("error") or {}
    return {"ok": v.get("ok"), "code": err.get("code"),
            "aliases": (v.get("meta") or {}).get("supportedXbrlConceptAliases"),
            "factTypes": (v.get("meta") or {}).get("supportedFactTypes")}


_UNSUPPORTED_EXPECT = {
    "ok": False, "code": "UNSUPPORTED_XBRL_CONCEPT",
    "aliases": ["CashAndCashEquivalentsAtCarryingValue", "RevenueFromContractWithCustomerExcludingAssessedTax",
                "RevenueFromContractWithCustomerIncludingAssessedTax", "Revenues", "SalesRevenueNet"],
    "factTypes": ["cash", "total_revenue", "geographic_revenue", "segment_revenue"]}

CASES += [
    # Before 4.0.2 Python sent NetIncomeLoss to a geographic revenue lookup; the Worker refused it.
    _tool_case("audit402py.extract_sec_filing_fact.unsupported_concept_is_refused", "extract_sec_filing_fact",
               {"ticker": "AAPL", "fact": "NetIncomeLoss"},
               lambda: server.extract_sec_filing_fact("AAPL", fact="NetIncomeLoss"), _unsupported_view,
               ids=("PY-3",), expect=_UNSUPPORTED_EXPECT),
    _tool_case("audit402py.extract_sec_filing_fact.unsupported_concept_as_fact_name_is_refused", "extract_sec_filing_fact",
               {"ticker": "AAPL", "fact_name": "us-gaap:NetIncomeLoss"},
               lambda: server.extract_sec_filing_fact("AAPL", fact_name="us-gaap:NetIncomeLoss"), _unsupported_view,
               ids=("PY-3",), expect=_UNSUPPORTED_EXPECT),
    # No fact and no region: total revenue (Python used to read geographic revenue with no region).
    _tool_case("audit402py.extract_sec_filing_fact.no_fact_is_total_revenue", "extract_sec_filing_fact",
               {"ticker": "GEOX"},
               lambda: server.extract_sec_filing_fact("GEOX"), _fact_view,
               routes=GEOX_ROUTES, ids=("PY-3",),
               expect={"ok": True, "region": None, "value": 500_000_000, "evidenceAccession": GEOX_NEW_10K}),
    # fact_name "Revenues" maps to total revenue, as the Worker's mappedSecFactType (Python sent it to extract_filing_fact).
    _tool_case("audit402py.extract_sec_filing_fact.fact_name_revenues_is_total_revenue", "extract_sec_filing_fact",
               {"ticker": "GEOX", "fact_name": "Revenues"},
               lambda: server.extract_sec_filing_fact("GEOX", fact_name="Revenues"), _fact_view,
               routes=GEOX_ROUTES, ids=("PY-3",),
               expect={"ok": True, "region": None, "value": 500_000_000, "evidenceAccession": GEOX_NEW_10K}),
]
