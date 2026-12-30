"""Parity cases: guidance wording and target periods (4.2.2).

Live 4.2.1 answers that these texts reproduce (earnings releases read on 2026-12-29):

- AMD, META, INTC and AVGO state revenue guidance in prose and were answered NOT_DISCLOSED: "AMD expects revenue to be
  approximately $17 billion, plus or minus 3%", "We expect fourth quarter 2026 total revenue to be in the range of
  $73-76 billion", "Forecasting fourth-quarter 2026 revenue of $15.0 billion to $16.0 billion", "First quarter revenue
  guidance of approximately $38.7 billion".
- NVDA's "GAAP and non-GAAP gross margins are expected to be 74.9% and 75.0%, respectively, plus or minus 50 basis
  points" was read as one range of 74.9% to 75.0%; it is one midpoint per basis.
- CRM's fourth quarter FY27 and QCOM's Q1 FY27 guidance were labelled FY2027: a two-digit fiscal year after a quarter
  was not part of the quarter, so the year won as the nearest period.
"""

from __future__ import annotations

from scripts.parity.harness import Case
from yfmcp import extraction_rules as er
from yfmcp import guidance_history as gh

CASES: list[Case] = []


def _view(v, metric):
    r = (v or {}).get(metric)
    if r is None:
        return None
    keys = ("low", "high", "basis", "statedAs")
    return {**{k: r.get(k) for k in keys}, "alternates": [{k: a.get(k) for k in keys} for a in r.get("alternates") or []]}


def _ranges(name: str, text: str, metric: str, expect) -> Case:
    return Case(name=f"guidance422.{name}", ids=["BR-EXT-010", "G422-1"], py=lambda: er.guidance_ranges(text),
                ts={"module": "extractionRules", "fn": "guidanceRanges", "args": [text]},
                select=lambda v: _view(v, metric), expect=expect)


def _one(low, high, basis, stated_as, alternates=()):
    return {"low": low, "high": high, "basis": basis, "statedAs": stated_as, "alternates": list(alternates)}


AMD = ("Current Outlook AMD's outlook statements are based on current expectations. For the fourth quarter of 2026, AMD expects "
       "revenue to be approximately $17 billion, plus or minus 3%. The mid-point of the revenue range represents year-over-year "
       "growth of approximately 66% and a sequential increase of approximately 27%. Non-GAAP gross margin is expected to be "
       "approximately 55%. Reconciliation of GAAP to Non-GAAP Gross Margin")
META = ("CFO Outlook Commentary\nWe expect fourth quarter 2026 total revenue to be in the range of $73-76 billion. Our guidance assumes "
        "foreign currency is an approximately 1% headwind to year-over-year total revenue growth, based on current exchange rates. "
        "We now expect full year 2026 total expenses to be in the range of $175-179 billion.")
INTC = ("News Summary ▪ Forecasting fourth-quarter 2026 revenue of $15.0 billion to $16.0 billion; forecasting fourth-quarter EPS "
        "attributable to Intel of $0.10 and non-GAAP EPS attributable to Intel of $0.25.")
AVGO = ("First Quarter Fiscal Year 2027 Business Outlook Based on current business trends and conditions, the outlook for the first "
        "quarter of fiscal year 2027, ending January 31, 2027, is expected to be as follows: • First quarter revenue guidance of "
        "approximately $38.7 billion; and • First quarter non-GAAP operating income guidance of approximately 66 percent of projected "
        "revenue.")
NVDA_PAIR = ("Outlook NVIDIA's outlook for the second quarter of fiscal 2027 is as follows: • Revenue is expected to be $91.0 billion, plus or "
             "minus 2%. • GAAP and non-GAAP gross margins are expected to be 74.9% and 75.0%, respectively, plus or minus 50 basis points. "
             "• GAAP and non-GAAP operating expenses are expected to be approximately $8.5 billion.")

CASES += [
    _ranges("expects_revenue_plus_minus", AMD, "revenue", _one("16.49 billion", "17.51 billion", "NOT_STATED", "MIDPOINT_PLUS_MINUS")),
    _ranges("expected_margin_point", AMD, "grossMargin", _one("55", "55", "NON_GAAP", "POINT_ESTIMATE")),
    _ranges("we_expect_quarter_revenue_range", META, "revenue", _one("73", "76 billion", "NOT_STATED", "RANGE")),
    _ranges("forecasting_hyphenated_quarter", INTC, "revenue", _one("15.0 billion", "16.0 billion", "NOT_STATED", "RANGE")),
    _ranges("revenue_guidance_point", AVGO, "revenue", _one("38.7 billion", "38.7 billion", "NOT_STATED", "POINT_ESTIMATE")),
    _ranges("respective_values_are_one_per_basis", NVDA_PAIR, "grossMargin", _one("74.4", "75.4", "GAAP", "MIDPOINT_PLUS_MINUS", [
        {"low": "74.5", "high": "75.5", "basis": "NON_GAAP", "statedAs": "MIDPOINT_PLUS_MINUS"}])),
    _ranges("respective_values_without_a_tolerance", "GAAP and non-GAAP gross margins are expected to be 71.0% and 72.0%, respectively.",
            "grossMargin", _one("71.0", "71.0", "GAAP", "POINT_ESTIMATE", [
                {"low": "72.0", "high": "72.0", "basis": "NON_GAAP", "statedAs": "POINT_ESTIMATE"}])),
    _ranges("respective_values_in_the_other_order", "Non-GAAP and GAAP diluted EPS is expected to be $1.50 and $1.20, respectively, plus or minus $0.05.",
            "eps", _one("1.45", "1.55", "NON_GAAP", "MIDPOINT_PLUS_MINUS", [
                {"low": "1.15", "high": "1.25", "basis": "GAAP", "statedAs": "MIDPOINT_PLUS_MINUS"}])),
    # Two values for two periods or two products are no range and name no basis: not read.
    _ranges("respective_values_for_two_periods_are_not_a_range", "Revenue for the third and fourth quarters is expected to be $4.0 billion and $5.0 billion, respectively.",
            "revenue", None),
    _ranges("between_x_and_y_stays_a_range", "GAAP and non-GAAP gross margins are expected to be between 71.0% and 72.0%.",
            "grossMargin", _one("71.0", "72.0", "GAAP_AND_NON_GAAP", "RANGE")),
    # Still not guidance.
    _ranges("cost_of_revenue_is_not_revenue", "We expect cost of revenue of $4 billion to $5 billion.", "revenue", None),
    _ranges("a_segment_is_not_the_company", "We expect Data Center revenue of $4 billion to $5 billion.", "revenue", None),
    _ranges("revenue_growth_is_not_revenue", "We expect fourth quarter revenue growth of $4 billion to $5 billion.", "revenue", None),
    _ranges("a_reported_quarter_is_not_guidance", "Third quarter revenue was approximately $13.4 billion and gross margin was approximately 54%.", "revenue", None),
    _ranges("a_range_is_not_a_point", "Fourth quarter revenue guidance of approximately $12.14 billion to $12.29 billion.",
            "revenue", _one("12.14 billion", "12.29 billion", "NOT_STATED", "RANGE")),
    _ranges("a_comparison_with_guidance_is_not_guidance", "Third quarter revenue was $10.4 billion, above our revenue guidance of approximately $10 billion.", "revenue", None),
    _ranges("a_segment_guidance_point_is_not_the_company", "U.S. commercial revenue guidance of approximately $3.559 billion.", "revenue", None),
]


def _label(text, excerpt):
    p = gh.period_for_excerpt(text, text.index(excerpt), len(excerpt))
    return {k: p.get(k) for k in ("label", "fiscalYear", "quarter")}


def _period(name: str, text: str, excerpt: str, label: str, year, quarter) -> Case:
    return Case(name=f"guidance422.period.{name}", ids=["BR-ERN-GUIDE", "G422-2"], py=lambda: _label(text, excerpt),
                ts={"js": ("const [t, x] = args; const p = m.guidanceHistory.periodForExcerpt(t, t.indexOf(x), x.length); "
                           "return { label: p.label, fiscalYear: p.fiscalYear, quarter: p.quarter };"), "args": [text, excerpt]},
                expect={"label": label, "fiscalYear": year, "quarter": quarter})


CRM = ("Guidance • Initiates fourth quarter FY27 revenue guidance of $12.14 billion to $12.29 billion, up 8% - 10% Y/Y • Raises midpoint of "
       "full year FY27 revenue guidance by $75M, now expects full year FY27 revenue of $46.25 billion to $46.40 billion, up 11% - 12% Y/Y")
QCOM = ("Business Outlook The following table summarizes GAAP and Non-GAAP guidance based on the current outlook. Current Guidance Q1 FY27 "
        "Estimates1 Revenues $10.4B - $11.2B Supplemental Revenue Information QCT revenues2 $9.0B - $9.6B GAAP diluted EPS $1.03 - $1.23")

CASES += [
    _period("quarter_with_a_two_digit_fiscal_year", CRM, "revenue guidance of $12.14 billion to $12.29 billion", "Q4 2027", 2027, 4),
    _period("full_year_in_the_same_text", CRM, "revenue of $46.25 billion to $46.40 billion", "FY2027", 2027, None),
    _period("q1_fy27_table_heading", QCOM, "Revenues $10.4B - $11.2B", "Q1 2027", 2027, 1),
    _period("q1_fy27_table_eps", QCOM, "GAAP diluted EPS $1.03 - $1.23", "Q1 2027", 2027, 1),
    _period("hyphenated_quarter", INTC, "revenue of $15.0 billion to $16.0 billion", "Q4 2026", 2026, 4),
    _period("fiscal_two_digit_year", "For the first quarter of fiscal 27 we expect revenue of $1 billion to $2 billion.", "revenue of $1 billion to $2 billion", "Q1 2027", 2027, 1),
    _period("apostrophe_year", "Q3'27 outlook: revenue of $1 billion to $2 billion.", "revenue of $1 billion to $2 billion", "Q3 2027", 2027, 3),
    _period("fy_four_digits", "Q2 FY2027 outlook: revenue of $1 billion to $2 billion.", "revenue of $1 billion to $2 billion", "Q2 2027", 2027, 2),
    # A quarter with no year of its own keeps none: a plain two-digit number is not a year.
    _period("a_plain_number_is_not_a_year", "Q3 27 stores opened and revenue of $1 billion to $2 billion.", "revenue of $1 billion to $2 billion", "Q3", None, 3),
]


def _history(v):
    return {"found": [r["guidanceFound"] for r in v["releases"]],
            "guidance": [{**{k: g[k] for k in ("metric", "low", "high", "basis")}, "period": g["targetPeriod"]["label"]} for g in v["guidance"]]}


_RELEASE = {"filingDate": "2026-05-20", "accessionNumber": "0001045810-26-000051", "url": "https://www.sec.gov/x.htm", "status": "READ", "text": NVDA_PAIR}
_AMD_RELEASE = {**_RELEASE, "text": AMD}

CASES += [
    Case(name="guidance422.history.a_basis_pair_is_the_gaap_entry", ids=["BR-ERN-GUIDE", "G422-1"],
         py=lambda: gh.guidance_history("NVDA", [_RELEASE], None),
         ts={"module": "guidanceHistory", "fn": "guidanceHistory", "args": ["NVDA", [_RELEASE], None]}, select=_history,
         expect={"found": [2], "guidance": [
             {"metric": "revenue", "low": 89180000000, "high": 92820000000, "basis": "NOT_STATED", "period": "Q2 2027"},
             {"metric": "grossMargin", "low": 74.4, "high": 75.4, "basis": "GAAP", "period": "Q2 2027"}]}),
    Case(name="guidance422.history.amd_release_has_guidance", ids=["BR-ERN-GUIDE", "G422-1"],
         py=lambda: gh.guidance_history("AMD", [_AMD_RELEASE], None),
         ts={"module": "guidanceHistory", "fn": "guidanceHistory", "args": ["AMD", [_AMD_RELEASE], None]}, select=_history,
         expect={"found": [2], "guidance": [
             {"metric": "revenue", "low": 16490000000, "high": 17510000000, "basis": "NOT_STATED", "period": "Q4 2026"},
             {"metric": "grossMargin", "low": 55, "high": 55, "basis": "NON_GAAP", "period": "Q4 2026"}]}),
]
