"""Parity cases: a filing that was not read is not a finding (4.2.4).

Live 4.2.1 answers of 2026-12-29 that these cases reproduce:

- `extract_customer_concentration` ANET answered NOT_FOUND while SEC was failing, and 16% and 26% customers minutes later.
- `extract_customer_concentration`, `extract_risk_factor_mentions` and `extract_exposure` answered NOT_FOUND for ZZZZQQ, a
  ticker that does not exist; `extract_china_exposure` LITE did so for text it could not read.
- `get_sec_filing_section` answered "Invalid SEC URL" when no URL was passed: for a failed lookup, for an unknown ticker,
  and always for a company that files a 20-F (TSM); `get_sec_filing_table` ZZZZQQ answered "try another filing type".
"""

from __future__ import annotations

import asyncio
import json

from scripts.parity.cases_sec_earnings import _python_env
from scripts.parity.harness import Case

CASES: list[Case] = []

_CIK = 9990424
_URL = f"https://www.sec.gov/Archives/edgar/data/{_CIK}/{_CIK:010d}26000001/doc.htm"
_TICKERS = {"https://www.sec.gov/files/company_tickers.json": {"json": {"0": {"cik_str": _CIK, "ticker": "ZFR", "title": "ZFR Corp"}}}}
_FACTS = {f"https://data.sec.gov/api/xbrl/companyfacts/CIK{_CIK:010d}.json": {"json": {"cik": _CIK, "facts": {"us-gaap": {}}}},
          "https://data.sec.gov/api/xbrl/companyconcept/*": {"status": 404}}
_TEXT = ("<html><body><h2>Item 1. Business</h2><p>We make optical parts and sell them to many buyers.</p>"
         "<h2>Item 1A. Risk Factors</h2><p>Our results may vary because demand for our parts changes from quarter to quarter.</p>"
         "<h2>Item 2. Properties</h2><p>We lease one building.</p><table><tr><td>Building</td><td>2026</td></tr><tr><td>Leased</td><td>1,200</td></tr>"
         "<tr><td>Owned</td><td>300</td></tr></table></body></html>")


def _submissions(form: str, document: str = "doc.htm") -> dict:
    recent = {"form": [form], "accessionNumber": [f"{_CIK:010d}-26-000001"], "filingDate": ["2026-02-20"], "reportDate": ["2025-12-31"],
              "primaryDocument": [document], "acceptanceDateTime": ["2026-02-20T21:05:00.000Z"], "items": [""], "isInlineXBRL": [1]}
    return {f"https://data.sec.gov/submissions/CIK{_CIK:010d}.json": {"json": {"cik": str(_CIK), "filings": {"recent": recent}}}}


# SEC answers for the ticker index but not for the company's filing list; an unknown ticker; a filing whose text is not served.
_SEC_DOWN = {**_TICKERS, **_FACTS, f"https://data.sec.gov/submissions/CIK{_CIK:010d}.json": {"status": 503}}
_READ = {**_TICKERS, **_FACTS, **_submissions("10-K"), _URL: {"body": _TEXT}}
_NO_TEXT = {**_TICKERS, **_FACTS, **_submissions("10-K", "unserved.htm"), _URL.replace("doc.htm", "unserved.htm"): {"status": 503}}
_FOREIGN = {**_TICKERS, **_FACTS, **_submissions("20-F"), _URL: {"body": _TEXT}}
_QUARTERLY_ONLY = {**_TICKERS, **_FACTS, **_submissions("10-Q"), _URL: {"body": _TEXT}}


def _case(name: str, tool: str, args: dict, routes: dict, view, expect: dict, ids: tuple[str, ...] = ("FR424-1",)) -> Case:
    def py() -> dict:
        import server
        with _python_env():
            return json.loads(asyncio.run(getattr(server, tool)(**args)))

    return Case(name=f"failed424.{name}", ids=list(ids), py=py, routes=routes, select=view, expect=expect,
                ts={"js": "m.response.setWorkerEnv({}); return JSON.parse(await m.tools.callTool(args[0], args[1]));", "args": [tool, args], "isolate": True})


def _data(v: dict) -> dict:
    return v["data"] if isinstance(v.get("data"), dict) and "ok" in v else v


def _status(v: dict) -> dict:
    d = _data(v)
    return {"status": d.get("status"), "code": d.get("code"), "retryable": d.get("retryable")}


def _china(v: dict) -> dict:
    d = _data(v)
    return {"overall": d.get("overallStatus"), "code": d.get("code"),
            **{k: d[f"{k}Exposure"]["status"] for k in ("manufacturing", "entity", "bank", "riskFactor")}}


def _exposure(v: dict) -> dict:
    d = _data(v)
    return {"overall": d.get("overallStatus"), "code": d.get("code"), **{k: d[f"{k}Exposure"]["status"] for k in ("operational", "entity", "riskFactor")}}


def _error(v: dict) -> dict:
    e = v.get("error") if isinstance(v.get("error"), dict) else {}
    return {"ok": v.get("ok"), "code": e.get("code"), "retryable": e.get("retryable") is True, "message": e.get("message")}


def _found(v: dict) -> dict:
    d = _data(v)
    warnings = [*(d.get("warnings") or []), *((v.get("meta") or {}).get("warnings") or [])]
    return {"ok": v.get("ok") is not False, "status": d.get("status"), "warnings": sorted({w["code"] for w in warnings if isinstance(w, dict)})}


_DOWN = {"status": "PROVIDER_ERROR", "code": "SEC_LOOKUP_UNAVAILABLE", "retryable": True}
_UNKNOWN = {"status": "TICKER_NOT_FOUND", "code": "TICKER_NOT_FOUND", "retryable": None}
_UNREAD = {"status": "FILING_TEXT_NOT_AVAILABLE", "code": "FILING_TEXT_NOT_AVAILABLE", "retryable": None}
_NONE = {"status": "NOT_FOUND", "code": None, "retryable": None}

for _tool, _short, _extra in (("extract_customer_concentration", "customers", {}), ("extract_risk_factor_mentions", "risk_mentions", {"terms": ["tariffs"]})):
    CASES += [
        _case(f"{_short}.sec_not_reachable", _tool, {"ticker": "ZFR", **_extra}, _SEC_DOWN, _status, _DOWN),
        _case(f"{_short}.unknown_ticker", _tool, {"ticker": "ZZZZQQ", **_extra}, _READ, _status, _UNKNOWN),
        _case(f"{_short}.text_not_served", _tool, {"ticker": "ZFR", **_extra}, _NO_TEXT, _status, _UNREAD),
        _case(f"{_short}.read_and_not_there_is_still_not_found", _tool, {"ticker": "ZFR", **_extra}, _READ, _status, _NONE),
    ]

_ALL_DOWN = {"manufacturing": "PROVIDER_ERROR", "entity": "PROVIDER_ERROR", "bank": "PROVIDER_ERROR", "riskFactor": "PROVIDER_ERROR"}
_ALL_UNKNOWN = dict.fromkeys(_ALL_DOWN, "TICKER_NOT_FOUND")
CASES += [
    _case("china.sec_not_reachable", "extract_china_exposure", {"ticker": "ZFR"}, _SEC_DOWN, _china, {"overall": "PROVIDER_ERROR", "code": "SEC_LOOKUP_UNAVAILABLE", **_ALL_DOWN}),
    _case("china.unknown_ticker", "extract_china_exposure", {"ticker": "ZZZZQQ"}, _READ, _china, {"overall": "TICKER_NOT_FOUND", "code": "TICKER_NOT_FOUND", **_ALL_UNKNOWN}),
    _case("exposure.sec_not_reachable", "extract_exposure", {"ticker": "ZFR", "topic": "china"}, _SEC_DOWN, _exposure,
          {"overall": "PROVIDER_ERROR", "code": "SEC_LOOKUP_UNAVAILABLE", "operational": "PROVIDER_ERROR", "entity": "PROVIDER_ERROR", "riskFactor": "PROVIDER_ERROR"}),
    _case("exposure.unknown_ticker", "extract_exposure", {"ticker": "ZZZZQQ", "topic": "china"}, _READ, _exposure,
          {"overall": "TICKER_NOT_FOUND", "code": "TICKER_NOT_FOUND", "operational": "TICKER_NOT_FOUND", "entity": "TICKER_NOT_FOUND", "riskFactor": "TICKER_NOT_FOUND"}),
    _case("query_index.customers_unknown_ticker", "query_sec_filing_index", {"ticker": "ZZZZQQ", "query_type": "customer_concentration"}, _READ,
          lambda v: {"status": _data(v).get("status")}, {"status": "TICKER_NOT_FOUND"}),
]

_SECTION = {"section_name": "Item 1A"}
_TABLE = {"table_index": 0}
for _tool, _short, _extra in (("get_sec_filing_section", "section", _SECTION), ("get_sec_filing_table", "table", _TABLE)):
    CASES += [
        _case(f"{_short}.sec_not_reachable", _tool, {"ticker": "ZFR", **_extra}, _SEC_DOWN, _error,
              {"ok": False, "code": "PROVIDER_ERROR", "retryable": True, "message": "SEC submissions could not be read; retry."}, ("FR424-2",)),
        _case(f"{_short}.unknown_ticker", _tool, {"ticker": "ZZZZQQ", **_extra}, _READ, _error,
              {"ok": False, "code": "TICKER_NOT_FOUND", "retryable": False, "message": "Could not find EDGAR submissions for ticker 'ZZZZQQ'"}, ("FR424-2",)),
        _case(f"{_short}.no_such_filing", _tool, {"ticker": "ZFR", **_extra}, _QUARTERLY_ONLY, _error,
              {"ok": False, "code": "FILING_NOT_FOUND_TRY_OTHER_TYPE", "retryable": False, "message": "No 10-K filing document found for 'ZFR'"}, ("FR424-2",)),
        _case(f"{_short}.annual_report_of_a_foreign_filer", _tool, {"ticker": "ZFR", **_extra}, _FOREIGN, _found,
              {"ok": True, "status": "OK", "warnings": ["AUTO_20F_FALLBACK"]}, ("FR424-2",)),
        _case(f"{_short}.the_latest_10k", _tool, {"ticker": "ZFR", **_extra}, _READ, _found, {"ok": True, "status": "OK", "warnings": []}, ("FR424-2",)),
    ]

# SEC lists the filing without a primary document: its text is not available, and an older filing is not read instead.
def _listed(*filings: tuple[str, str]) -> dict:
    n = len(filings)
    recent = {"form": ["10-K"] * n, "accessionNumber": [f"{_CIK:010d}-2{6 - i}-000001" for i in range(n)], "filingDate": [d for d, _doc in filings],
              "reportDate": [f"202{5 - i}-12-31" for i in range(n)], "primaryDocument": [doc for _d, doc in filings],
              "acceptanceDateTime": [f"{d}T21:05:00.000Z" for d, _doc in filings], "items": [""] * n, "isInlineXBRL": [1] * n}
    return {f"https://data.sec.gov/submissions/CIK{_CIK:010d}.json": {"json": {"cik": str(_CIK), "filings": {"recent": recent}}}}


def _unlisted_document_view(v: dict) -> dict:
    d = _data(v)
    return {"status": d["status"], "code": d["code"], "accessionNumber": d["accessionNumber"], "matchCount": d["matchCount"], "warnings": [w["code"] for w in d["warnings"]]}


for _name, _filings in (("only_filing", (("2026-02-20", ""),)), ("latest_filing", (("2026-02-20", ""), ("2025-02-20", "doc.htm")))):
    CASES.append(_case(f"text_search_{_name}_without_a_document", "search_sec_filing_text", {"ticker": "ZFR", "search_terms": ["demand"]},
                       {**_TICKERS, **_FACTS, **_listed(*_filings), _URL: {"body": _TEXT}}, _unlisted_document_view,
                       {"status": "FILING_TEXT_NOT_AVAILABLE", "code": "FILING_TEXT_NOT_AVAILABLE", "accessionNumber": f"{_CIK:010d}-26-000001",
                        "matchCount": 0, "warnings": ["PRIMARY_DOCUMENT_MISSING"]}))
