"""Parity cases: which filing table is segment revenue, and how it is read (4.2.3).

Live 4.2.1 answers that these tables reproduce (10-K and 10-Q tables read on 2026-12-29, values as filed):

- MSFT 10-K FY2026 answered its unearned revenue by segment (57,936 / 14,942 / 2,834) as segment revenue
  (139,996 / 137,791 / 54,052): the block layout, a segment heading over its own "Revenue" row, was not read.
- AMD 10-K FY2025 answered sales by billing location (United States, China, ...) as segments: its segment table heads its
  columns with dates and has a subtotal ("Total Client and Gaming").
- MU 10-K (segments as columns) and AMZN 10-K (block layout) answered EXTRACTION_FAILED, ORCL 10-K NOT_DISCLOSED.
- GOOGL 10-Q labelled the quarter's figures "FY2026".
"""

from __future__ import annotations

import asyncio
import json

from scripts.parity.cases_sec_earnings import _python_env
from scripts.parity.harness import Case
from yfmcp.parsing.extractors import extract_segment_table_from_html

CASES: list[Case] = []


def _table(lead: str, rows: list[list[str]]) -> str:
    body = "".join("<tr>" + "".join(f"<td>{c}</td>" for c in r) + "</tr>" for r in rows)
    return f"<p>{lead}</p><table>{body}</table>"


_FOCUS = '<ix:nonNumeric name="dei:DocumentFiscalYearFocus" id="f1">{}</ix:nonNumeric>'

MSFT_UNEARNED = _table(
    "NOTE 12 — UNEARNED REVENUE. Revenue allocated to remaining performance obligations by segment is below. Unearned revenue by segment was as follows:",
    [["(In millions)"], ["June 30,", "2026", "2025"], ["Productivity and Business Processes", "$57,936", "$50,567"],
     ["Intelligent Cloud", "14,942", "14,022"], ["More Personal Computing", "2,834", "2,676"], ["Total", "$75,712", "$67,265"]])
MSFT_BLOCKS = _table(
    "Segment revenue, cost of revenue, operating expenses, and operating income were as follows during the periods presented:",
    [["(In millions)"], ["Year Ended June 30,", "2026", "2025", "2024"],
     ["Productivity and Business Processes"], ["Revenue", "$139,996", "$120,810", "$106,820"], ["Cost of revenue", "25,017", "22,422", "19,611"],
     ["Operating expenses", "31,100", "28,615", "27,548"], ["Operating income", "$83,879", "$69,773", "$59,661"],
     ["Intelligent Cloud"], ["Revenue", "$137,791", "$106,265", "$87,464"], ["Cost of revenue", "57,876", "40,171", "29,611"],
     ["Operating income", "$56,972", "$44,589", "$37,813"],
     ["More Personal Computing"], ["Revenue", "$54,052", "$54,649", "$50,838"], ["Cost of revenue", "23,481", "25,238", "24,892"],
     ["Operating income", "$14,386", "$14,166", "$11,959"],
     ["Total"], ["Revenue", "$331,839", "$281,724", "$245,122"], ["Cost of revenue", "106,374", "87,831", "74,114"],
     ["Operating income", "$155,237", "$128,528", "$109,433"]])
AMD_SEGMENTS = _table(
    "The following table provides a summary of net revenue, cost of sales and operating expenses, and operating income (loss) by segment for 2025, 2024 and 2023:",
    [["Year Ended"], ["December 27, 2025", "December 28, 2024", "December 30, 2023"], ["(In millions)"], ["Net revenue:"],
     ["Data Center", "$16,635", "$12,579", "$6,496"], ["Client and Gaming"], ["Client", "10,640", "7,054", "4,651"],
     ["Gaming", "3,910", "2,595", "6,212"], ["Total Client and Gaming", "14,550", "9,649", "10,863"], ["Embedded", "3,454", "3,557", "5,321"],
     ["Total net revenue", "$34,639", "$25,785", "$22,680"], ["Cost of sales and operating expenses:"], ["Data Center", "$13,032", "$9,097", "$5,229"],
     ["Client and Gaming", "11,695", "8,462", "9,938"], ["Embedded", "2,211", "2,136", "2,693"], ["All Other", "4,007", "4,190", "4,419"],
     ["Total cost of sales and operating expenses", "$30,945", "$23,885", "$22,279"]])
AMD_GEOGRAPHY = _table(
    "The Company allocates revenue to its reportable segments. The following table summarizes sales to external customers by geographic regions based on "
    "billing location of the customer:",
    [["Year Ended"], ["December 27, 2025", "December 28, 2024", "December 30, 2023"], ["(In millions)"], ["United States", "$11,363", "$8,683", "$10,460"],
     ["China (including Hong Kong)", "7,751", "6,231", "3,420"], ["Taiwan", "5,186", "4,000", "3,000"], ["Singapore", "4,284", "3,500", "2,800"],
     ["Other", "6,055", "3,371", "3,000"], ["Total sales to external customers", "$34,639", "$25,785", "$22,680"]])


def _mu(year: str, revenue: list[str]) -> str:
    return _table("" if year != "2026" else "Segment revenue and operating income were as follows (in millions):",
                  [[f"For the year ended {year}", "CMBU", "CDBU", "MCBU", "AEBU", "All Other", "Unallocated", "Total"], ["Revenue", *revenue],
                   ["Cost of goods sold", "8,802", "6,031", "6,413", "3,891", "19", "528", "25,684"]])


MU = (_mu("2026", ["$43,085", "$37,592", "$36,601", "$15,886", "$24", "$—", "$133,188"])
      + _mu("2025", ["$13,524", "$7,229", "$11,859", "$4,753", "$13", "$—", "$37,378"])
      + "<p>Depreciation and amortization expense included in operating income was as follows:</p>")
ORCL = _table(
    "The following table presents summary results for each of our three businesses for each of fiscal 2026, 2025 and 2024:",
    [["", "Year Ended May 31,"], ["(in millions)", "2026", "2025", "2024"], ["Cloud and software:"], ["Revenues", "$58,530", "$49,230", "$44,464"],
     ["Cloud and software expenses", "16,850", "10,827", "8,783"], ["Margin(1)", "$34,468", "$30,930", "$28,514"], ["Hardware:"],
     ["Revenues", "$3,084", "$2,936", "$3,066"], ["Margin(1)", "$2,017", "$1,918", "$1,915"], ["Services:"], ["Revenues", "$5,743", "$5,233", "$5,431"],
     ["Margin(1)", "$1,533", "$993", "$916"], ["Totals:"], ["Revenues", "$67,357", "$57,399", "$52,961"], ["Margin(1)", "$38,018", "$33,841", "$31,345"]])


def _view(v: dict) -> dict | None:
    r = v.get("result")
    if r is None:
        return None
    return {"column": r["column"], "segments": {s["label"]: s["value"] for s in r["segments"]}, "total": r["total"]["value"]}


def _case(name: str, html: str, year: int | None, expect: dict | None, ids: tuple[str, ...] = ("SEG423-1",)) -> Case:
    return Case(name=f"segments423.{name}", ids=list(ids), py=lambda: extract_segment_table_from_html(html, year),
                ts={"module": "yahooFinance", "fn": "extractSegmentTableFromHtml", "args": [html, year]}, select=_view, expect=expect)


_MSFT = {"Productivity and Business Processes": 139996, "Intelligent Cloud": 137791, "More Personal Computing": 54052}
_AMD = {"Data Center": 16635, "Client and Gaming": 14550, "Embedded": 3454}
_LEAD = "Segment information. Net revenue and results of our segments (in millions):"

CASES += [
    _case("unearned_revenue_by_segment_is_not_revenue", MSFT_UNEARNED, None, None),
    _case("segment_blocks_after_an_unearned_table", MSFT_UNEARNED + MSFT_BLOCKS, None, {"column": "2026", "segments": _MSFT, "total": 331839}),
    _case("segment_blocks_named_year", MSFT_UNEARNED + MSFT_BLOCKS, 2025,
          {"column": "2025", "segments": {"Productivity and Business Processes": 120810, "Intelligent Cloud": 106265, "More Personal Computing": 54649}, "total": 281724}),
    _case("billing_location_is_not_a_segment", AMD_GEOGRAPHY, None, None),
    _case("date_columns_and_a_subtotal", AMD_SEGMENTS + AMD_GEOGRAPHY, None, {"column": "December 27, 2025", "segments": _AMD, "total": 34639}),
    _case("date_columns_named_year", AMD_SEGMENTS + AMD_GEOGRAPHY, 2024,
          {"column": "December 28, 2024", "segments": {"Data Center": 12579, "Client and Gaming": 9649, "Embedded": 3557}, "total": 25785}),
    _case("first_segment_with_a_subtotal", _table(_LEAD, [["", "2026", "2025"], ["Client and Gaming"], ["Client", "10", "9"], ["Gaming", "4", "3"],
          ["Total Client and Gaming", "14", "12"], ["Embedded", "6", "5"], ["Total net revenue", "20", "17"]]), None,
          {"column": "2026", "segments": {"Client and Gaming": 14, "Embedded": 6}, "total": 20}),
    _case("segments_as_columns", MU, None, {"column": "For the year ended 2026",
          "segments": {"CMBU": 43085, "CDBU": 37592, "MCBU": 36601, "AEBU": 15886, "All Other": 24}, "total": 133188}),
    _case("businesses_with_their_own_revenue_rows", ORCL, None, {"column": "2026", "segments": {"Cloud and software": 58530, "Hardware": 3084, "Services": 5743}, "total": 67357}),
    _case("operating_income_section_is_not_revenue", _table(_LEAD, [["", "2026", "2025"], ["Operating income:"], ["Google Services", "39", "33"],
          ["Google Cloud", "11", "3"], ["Total income from operations", "50", "36"]]), None, None),
    _case("operating_income_total_is_not_revenue", _table(_LEAD, [["", "2026", "2025"], ["Google Services", "39", "33"], ["Google Cloud", "11", "3"],
          ["Total segment operating income", "50", "36"]]), None, None),
    _case("revenue_section_after_an_income_section", _table(_LEAD, [["", "2026", "2025"], ["Operating income:"], ["A", "39", "33"], ["B", "11", "3"],
          ["Total operating income", "50", "36"], ["Net revenue:"], ["A", "390", "330"], ["B", "110", "30"], ["Total net revenue", "500", "360"]]), None,
          {"column": "2026", "segments": {"A": 390, "B": 110}, "total": 500}),
    # GE FY2025: three years over three column groups. No single column is the year's, so it is not read (4.2.1 could read 2023's).
    _case("year_over_a_column_group_is_not_read", _table(_LEAD, [["2025", "2024"], ["Years ended December 31", "Equipment", "Services", "Total", "Equipment", "Services", "Total"],
          ["Commercial Engines", "8,304", "25,010", "33,314", "7,106", "19,775", "26,881"], ["Defense", "5,128", "5,426", "10,554", "4,208", "5,270", "9,478"],
          ["Total segment revenue", "13,433", "30,436", "43,868", "11,315", "25,045", "36,360"]]), None, None),
    _case("a_percentage_beside_each_year_is_passed_over", _table(_LEAD, [["2026", "2025"], ["A", "60", "60%", "50", "62%"], ["B", "40", "40%", "30", "38%"], ["Total", "100", "100%", "80", "100%"]]),
          2025, {"column": "2025", "segments": {"A": 50, "B": 30}, "total": 80}),
    _case("blocks_after_an_introduction_about_income", _table("Segment net sales. Information on reportable segments and reconciliation to consolidated net income is as follows (in millions):",
          [["", "Year Ended December 31,"], ["", "2023", "2024", "2025"], ["North America"], ["Net sales", "$352,828", "$387,497", "$426,305"], ["Operating income", "$14,877", "$24,967", "$29,619"],
           ["International"], ["Net sales", "$131,200", "$142,906", "$161,894"], ["Operating income (loss)", "$(2,656)", "$3,792", "$4,750"],
           ["AWS"], ["Net sales", "$90,757", "$107,556", "$128,725"], ["Operating income", "$24,631", "$39,834", "$45,606"],
           ["Consolidated"], ["Net sales", "$574,785", "$637,959", "$716,924"], ["Operating income", "36,852", "68,593", "79,975"], ["Net income", "$30,425", "$59,248", "$77,670"]]), None,
          {"column": "2025", "segments": {"North America": 426305, "International": 161894, "AWS": 128725}, "total": 716924}),
    _case("a_segment_named_like_a_measure", _table(_LEAD, [["", "2026", "2025"], ["Investment Banking", "60", "50"], ["Asset Management"], ["Fees", "30", "20"], ["Funds", "10", "10"],
          ["Total Asset Management", "40", "30"], ["Total net revenue", "100", "80"]]), None, {"column": "2026", "segments": {"Investment Banking": 60, "Asset Management": 40}, "total": 100}),
    # Kept: a reportable segment that is a region, and a table introduced in general words.
    _case("regions_that_are_segments", _table("Net sales by geographic segment were as follows (in millions):", [["", "2026", "2025"], ["Americas", "60", "50"], ["Europe", "40", "30"],
          ["Total net sales", "100", "80"]]), None, {"column": "2026", "segments": {"Americas": 60, "Europe": 40}, "total": 100}),
]

# Tables as filed that 4.2.1 read correctly (NVDA, AVGO, COHR), and two it did not (COST not parsed, TSLA's geography).
CASES += [
    _case("nvda_10k", _table("Reportable Segments Revenue by Reportable Segments", [["Year Ended"], ["Jan 25, 2026", "Jan 26, 2025", "$ Change", "% Change"], ["($ in millions)"],
          ["Compute &amp; Networking", "$193,479", "$116,193", "$77,286", "67%"], ["Graphics", "22,459", "14,304", "8,155", "57%"], ["Total", "$215,938", "$130,497", "$85,441", "65%"]]),
          None, {"column": "Jan 25, 2026", "segments": {"Compute & Networking": 193479, "Graphics": 22459}, "total": 215938}),
    _case("nvda_10q_quarter_before_year_to_date", _table("Revenue by Reportable Segments", [["Three Months Ended", "Nine Months Ended"],
          ["Oct 25, 2026", "Oct 26, 2025", "$ Change", "% Change", "Oct 25, 2026", "Oct 26, 2025", "$ Change", "% Change"], ["($ in millions)"],
          ["Compute &amp; Networking", "$105,970", "$50,908", "$55,062", "108%", "$268,820", "$131,828", "$136,992", "104%"],
          ["Graphics", "9,874", "6,098", "3,776", "62%", "24,861", "15,983", "8,878", "56%"], ["Total", "$115,844", "$57,006", "$58,838", "103%", "$293,681", "$147,811", "$145,870", "99%"]]),
          None, {"column": "Oct 25, 2026", "segments": {"Compute & Networking": 105970, "Graphics": 9874}, "total": 115844}),
    _case("avgo_10k", _table("The following tables set forth revenue by segment for the periods presented:", [["Fiscal Year Ended"],
          ["Revenue by Segment", "November 1, 2026", "November 2, 2025", "$ Change", "% Change"], ["(In millions, except percentages)"],
          ["Semiconductor solutions", "$74,897", "$36,858", "$38,039", "103%"], ["Infrastructure software", "31,634", "27,029", "4,605", "17%"], ["Total revenue", "$106,531", "$63,887", "$42,644", "67%"]]),
          None, {"column": "November 1, 2026", "segments": {"Semiconductor solutions": 74897, "Infrastructure software": 31634}, "total": 106531}),
    _case("cohr_10k", _table("The Company has two reportable segments. The following tables summarize disaggregated revenue by market ($000):", [["Year Ended June 30,"], ["Markets", "2026", "2025", "2024"],
          ["Datacenter &amp; Communications", "$5,274,629", "$3,755,164", "$2,631,369"], ["Industrial", "1,843,552", "2,054,951", "2,076,319"], ["Total Revenues", "$7,118,181", "$5,810,115", "$4,707,688"]]),
          None, {"column": "2026", "segments": {"Datacenter & Communications": 5274629, "Industrial": 1843552}, "total": 7118181}),
    _case("cost_10k", _table("The following table provides the revenue, significant expenses, and operating income for the Company's reportable segments:", [["2026", "2025", "2024"],
          ["United States"], ["Total revenue", "$219,823", "$200,046", "$184,143"], ["Merchandise costs", "191,440", "174,021", "160,573"], ["Operating income", "$7,647", "$6,878", "$6,217"],
          ["Canada"], ["Total revenue", "$40,561", "$36,923", "$34,874"], ["Operating income", "$2,107", "$1,849", "$1,648"],
          ["Other International"], ["Total revenue", "$42,770", "$38,266", "$35,436"], ["Operating income", "$1,931", "$1,656", "$1,420"],
          ["Total"], ["Total revenue", "$303,154", "$275,235", "$254,453"], ["Operating income", "11,685", "10,383", "9,285"]]),
          None, {"column": "2026", "segments": {"United States": 219823, "Canada": 40561, "Other International": 42770}, "total": 303154}),
    _case("tsla_10k_sales_location", _table("We have two reportable segments. The following table presents revenues by geographic area based on the sales location of our products (in millions):",
          [["", "2025", "2024"], ["United States", "$47,627", "$47,725"], ["China", "20,962", "20,944"], ["Other international", "26,238", "29,021"], ["Total", "$94,827", "$97,690"]]), None, None),
]

# ── The tool's period label ───────────────────────────────────────────────────────────────────────
_NVDA_DATES = _FOCUS.format(2026) + _table("Revenue by reportable segments was (in millions):", [["", "Jan 25, 2026", "Jan 26, 2025"], ["Compute", "190", "116"],
                                           ["Graphics", "22", "14"], ["Total", "212", "130"]])
_DG_DATES = _FOCUS.format(2025) + _table("Net sales of our segments were (in millions):", [["", "January 30, 2026", "January 31, 2025"], ["A", "30", "28"], ["B", "12", "11"], ["Total", "42", "39"]])
_VRT = _table("The following table disaggregates revenue by business segment (in millions):", [["Year Ended December 31, 2025", "Americas", "EMEA", "Total"],
              ["Products", "5,270", "1,426", "6,696"], ["Services", "1,116", "398", "1,514"], ["Total", "6,386", "1,824", "8,210"]])
_GOOGL_Q = _table("The following table presents revenue, profitability, and expense information about our segments (in millions):",
                  [["Three Months Ended", "Nine Months Ended"], ["September 30,", "September 30,"], ["2025", "2026", "2025", "2026"], ["Revenues:"],
                   ["Google Services", "$87,052", "$96,302", "$246,859", "$280,479"], ["Google Cloud", "15,157", "30,709", "41,041", "75,505"],
                   ["Other Bets", "344", "372", "1,167", "1,165"], ["Hedging gains (losses)", "(207)", "194", "(60)", "120"],
                   ["Total revenues", "$102,346", "$127,577", "$289,007", "$357,269"]])


def _routes(html: str, form: str, report_date: str, cik: int) -> dict:
    recent = {"form": [form], "accessionNumber": [f"{cik:010d}-26-000001"], "filingDate": ["2026-11-02"], "reportDate": [report_date],
              "primaryDocument": ["doc.htm"], "acceptanceDateTime": ["2026-11-02T21:05:00.000Z"], "items": [""], "isInlineXBRL": [1]}
    return {
        "https://www.sec.gov/files/company_tickers.json": {"json": {"0": {"cik_str": cik, "ticker": "ZSG", "title": "ZSG Corp"}}},
        f"https://data.sec.gov/submissions/CIK{cik:010d}.json": {"json": {"cik": str(cik), "filings": {"recent": recent}}},
        f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik:010d}.json": {"json": {"cik": cik, "facts": {"us-gaap": {}}}},
        f"https://www.sec.gov/Archives/edgar/data/{cik}/{cik:010d}26000001/doc.htm": {"body": f"<html><body>{html}</body></html>"},
    }


def _tool_view(v: dict) -> dict:
    return {"status": v.get("status"), "periods": sorted({str(s["period"]) for s in v["segments"]}), "values": [s["value"] for s in v["segments"]]}


def _tool_case(name: str, html: str, form: str, report_date: str, period: str, expect: dict) -> Case:
    routes = _routes(html, form, report_date, 9990423)

    def py() -> dict:
        async def go() -> str:
            from yfmcp.tools import exposure
            return await exposure._extract_segment_revenue("ZSG", form, period)
        with _python_env():
            return json.loads(asyncio.run(go()))

    return Case(name=f"segments423.tool.{name}", ids=["SEG423-2"], py=py, routes=routes, select=_tool_view, expect=expect,
                ts={"js": "m.response.setWorkerEnv({}); return JSON.parse(await m.yahooFinance.extractSegmentRevenue(...args));", "args": ["ZSG", form, period], "isolate": True})


CASES += [
    _tool_case("a_quarterly_filing_has_no_fiscal_year_label", _GOOGL_Q, "10-Q", "2026-09-30", "latest",
               {"status": "FOUND", "periods": ["2026"], "values": [96302e6, 30709e6, 372e6, 194e6]}),
    _tool_case("an_annual_year_column", MSFT_UNEARNED + MSFT_BLOCKS, "10-K", "2026-06-30", "latest",
               {"status": "FOUND", "periods": ["FY2026"], "values": [139996e6, 137791e6, 54052e6]}),
    _tool_case("a_date_column_is_its_fiscal_year", AMD_SEGMENTS, "10-K", "2025-12-27", "latest",
               {"status": "FOUND", "periods": ["FY2025"], "values": [16635e6, 14550e6, 3454e6]}),
    _tool_case("a_january_year_end_named_for_its_end", _NVDA_DATES, "10-K", "2026-01-25", "latest", {"status": "FOUND", "periods": ["FY2026"], "values": [190e6, 22e6]}),
    _tool_case("a_january_year_end_named_for_its_start", _DG_DATES, "10-K", "2026-01-30", "FY2024", {"status": "FOUND", "periods": ["FY2024"], "values": [28e6, 11e6]}),
    _tool_case("a_total_column_takes_the_year_of_its_table", _VRT, "10-K", "2025-12-31", "latest", {"status": "FOUND", "periods": ["FY2025"], "values": [6696e6, 1514e6]}),
    _tool_case("segments_as_columns_named_year", MU, "10-K", "2026-09-03", "FY2025",
               {"status": "FOUND", "periods": ["FY2025"], "values": [13524e6, 7229e6, 11859e6, 4753e6, 13e6]}),
    _tool_case("only_an_unearned_revenue_table", MSFT_UNEARNED, "10-K", "2026-06-30", "latest", {"status": "NOT_DISCLOSED", "periods": [], "values": []}),
]
