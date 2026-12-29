"""Metric source reconciliation (2.5.4), mirroring worker/src/metric-reconciliation.ts.

Parity is tested in scripts/test_valuation_history_and_reconcile.py. Pure.

One metric for one period, as each source states it:
- SEC XBRL as first filed and as most recently filed for that period (a
  difference is a restatement, reported as such);
- the issuer's earnings release, read only from sentences that name the
  metric, a dollar amount and the period's scope (quarter or full year);
- Yahoo's quarterly or annual statement row for the same period end.
Each found value is compared with the latest SEC value (the baseline) with
its difference and percentage; a release figure's stated precision widens
the tolerance ("$31.5 million" is +/- $50,000). Nothing is averaged or
chosen: the comparison is the output.
"""

from __future__ import annotations

import datetime as _dt
import math
import re
from typing import Any

from yfmcp.capital_structure import _collapse
from yfmcp.capital_structure import round_half_up as _round
from yfmcp.evidence import AUTHORITY_BOUNDARY
from yfmcp.fiscal_calendar import nominal_period_end
from yfmcp.sec_facts import REVENUE_CONCEPTS

METRICS: dict[str, dict] = {
    "revenue": {"kind": "duration", "unit": "money", "gaap": list(REVENUE_CONCEPTS), "ifrs": ["Revenue", "RevenueFromContractsWithCustomers"],
                "yahoo": ["totalRevenue"], "releaseLabel": r"\b(?:net sales|revenues?)\b"},
    "net_income": {"kind": "duration", "unit": "money", "gaap": ["NetIncomeLoss", "ProfitLoss"], "ifrs": ["ProfitLossAttributableToOwnersOfParent", "ProfitLoss"],
                   "yahoo": ["netIncome", "netIncomeCommonStockholders"], "releaseLabel": r"\bnet (?:income|loss)\b"},
    "operating_income": {"kind": "duration", "unit": "money", "gaap": ["OperatingIncomeLoss"], "ifrs": ["ProfitLossFromOperatingActivities"],
                         "yahoo": ["operatingIncome"], "releaseLabel": r"\b(?:operating (?:income|loss)|(?:income|loss) from operations)\b"},
    "eps_diluted": {"kind": "duration", "unit": "per_share", "gaap": ["EarningsPerShareDiluted"], "ifrs": ["DilutedEarningsLossPerShare"],
                    "yahoo": ["dilutedEPS"],
                    "releaseLabel": r"\b(?:diluted (?:earnings|loss|net loss|net income) per share|diluted eps|(?:earnings|loss|net loss|net income) per diluted share)\b"},
    "cash_and_equivalents": {"kind": "instant", "unit": "money", "gaap": ["CashAndCashEquivalentsAtCarryingValue"], "ifrs": ["CashAndCashEquivalents"],
                             "yahoo": ["cashAndCashEquivalents"],
                             # "cash, cash equivalents, and restricted cash" (ASTS) is a different total.
                             "releaseLabel": r"\bcash,? (?:and )?cash equivalents\b(?!,? (?:and )?(?:restricted cash|short-term investments|marketable securities|investments))"},
}

DEFAULT_TOLERANCE_PCT = 0.5
_PERIODIC_FORM_RE = re.compile(r"(?:10-K|10-Q|20-F|40-F)")
_F = re.I | re.A


def _days(start: str, end: str) -> int:
    return (_dt.date.fromisoformat(end[:10]) - _dt.date.fromisoformat(start[:10])).days


def _num(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def metric_facts(companyfacts: Any, metric: str) -> tuple[str | None, str | None, list[dict]]:
    """The taxonomy, reporting unit and facts for a metric (all periodic filings, every filing kept)."""
    spec = METRICS[metric]
    facts = companyfacts.get("facts") if isinstance(companyfacts, dict) else None
    for taxonomy, concepts in (("us-gaap", spec["gaap"]), ("ifrs-full", spec["ifrs"])):
        tax = (facts or {}).get(taxonomy)
        if not tax:
            continue
        by_unit: dict[str, list[dict]] = {}
        for concept in concepts:
            for unit, rows in ((tax.get(concept) or {}).get("units") or {}).items():
                ok = re.fullmatch(r"[A-Z]{3}/shares", unit) if spec["unit"] == "per_share" else re.fullmatch(r"[A-Z]{3}", unit)
                if not ok:
                    continue
                for f in rows:
                    if (not isinstance(f.get("end"), str) or not _num(f.get("val")) or not isinstance(f.get("filed"), str)
                            or not _PERIODIC_FORM_RE.match(str(f.get("form") or ""))):
                        continue
                    start = f.get("start") if isinstance(f.get("start"), str) else None
                    if (spec["kind"] == "instant") != (start is None):
                        continue
                    by_unit.setdefault(unit, []).append({"concept": concept, "start": start, "end": f["end"], "val": f["val"], "filed": f["filed"],
                                                         "form": str(f["form"]), "accn": f.get("accn") if isinstance(f.get("accn"), str) else None,
                                                         "fy": f.get("fy") if isinstance(f.get("fy"), int) and not isinstance(f.get("fy"), bool) else None,
                                                         "fp": f.get("fp") if isinstance(f.get("fp"), str) else None})
        if not by_unit:
            continue
        # The unit the issuer reports in now: the one filed most recently (NBIS reported in RUB as Yandex to
        # FY2023 and in USD from FY2024; the longer RUB history is not its reporting unit), then the most facts (2.5.15).
        # Stable sorts from the least to the most significant key: name ascending, rows descending, newest filing descending.
        ranked = sorted(by_unit.items(), key=lambda kv: kv[0])
        ranked.sort(key=lambda kv: len(kv[1]), reverse=True)
        ranked.sort(key=lambda kv: max(r["filed"] for r in kv[1]), reverse=True)
        unit, rows = ranked[0]
        return taxonomy, unit, rows
    return None, None, []


def _is_quarter(r: dict) -> bool:
    return r["start"] is not None and 80 <= _days(r["start"], r["end"]) <= 100


def _is_annual(r: dict) -> bool:
    return r["start"] is not None and 350 <= _days(r["start"], r["end"]) <= 380


def _first_reported(rows: list[dict], r: dict) -> dict:
    """The row that first reported a period: its fy/fp are the issuer's names for that period."""
    same = sorted((x for x in rows if x["end"] == r["end"] and x["start"] == r["start"]), key=lambda x: (x["filed"], x["accn"] or ""))
    return same[0] if same else r


def _annual_fiscal_year(rows: list[dict], r: dict) -> tuple[int, str, dict]:
    """An annual period's fiscal year: the issuer's, else the year it ends in.

    The issuer's is companyfacts fy with fp FY, from the filing that first reported it, within a year of the
    end. Dollar General's year ended 2026-01-30 is fiscal 2025; NVDA's ended 2026-01-25 is fiscal 2026.
    """
    first = _first_reported(rows, r)
    end_year = int(r["end"][:4])
    if first.get("fy") is not None and first.get("fp") == "FY" and first["fy"] in (end_year, end_year - 1):
        return first["fy"], "SEC_FY_FP", first
    return end_year, "PERIOD_END_YEAR", first


LABEL_BASIS = ("FY<yyyy> is the issuer's fiscal year (SEC fy/fp) when companyfacts gives it, else the fiscal year ending in that year; "
               "FY<yyyy> Q<n> is the issuer's fiscal quarter (SEC fy/fp of the filing that first reported it, else counted from the prior fiscal year end)")


RECONCILE_PERIOD_HELP = "period must be latest, FY<yyyy> or FY<yyyy> Q<n>."

RECONCILE_PERIOD_DESCRIPTION = ("latest (the latest quarter), FY<yyyy> (the issuer's fiscal year from SEC fy/fp, else the fiscal year ending in that year) "
                                "or FY<yyyy> Q<n> (the issuer's fiscal quarter)")


def is_reconcile_period(spec: Any) -> bool:
    """The Worker's isReconcilePeriod (3.0.0, F60): a period reconcile_metric_sources can read."""
    return re.fullmatch(r"(?:latest|FY\s?\d{4}(?:\s+Q[1-4])?)", str(spec if spec is not None else "").strip(), re.I) is not None


def _quarter_fiscal_identity(rows: list[dict], best: dict) -> dict:
    """The Worker's quarterFiscalIdentity: the fiscal quarter and year(s) the issuer gives a quarter row, from companyfacts."""
    first = _first_reported(rows, best)
    fy = first["fy"] if first else None
    fp = first["fp"] if first else None
    end_year = int(best["end"][:4])
    prior_ends = sorted(r["end"] for r in rows if _is_annual(r) and r["end"] < best["end"])
    prior = prior_ends[-1] if prior_ends else None
    prior_year = int(prior[:4]) if prior else None
    counted = min(4, max(1, math.floor(_days(prior, best["end"]) / 91.25 + 0.5))) if prior else None
    fp_quarter = int(fp[1]) if fp and re.fullmatch(r"Q[1-3]", fp) else 4 if fp == "FY" else None
    fy_fits = fy is not None and (fy in (end_year, end_year + 1, end_year - 1) if prior_year is None else fy in (prior_year, prior_year + 1))
    if fy is not None and fp_quarter is not None and fy_fits and (counted is None or counted == fp_quarter):
        return {"fiscalQuarter": fp_quarter, "fiscalYears": [fy], "fiscalYearSource": "SEC_FY_FP",
                "fiscalBasis": f"companyfacts fy {fy} fp {fp} of the filing that first reported the period ({first['accn']})"}
    if prior and counted is not None and prior_year is not None:
        fiscal_years = [prior_year + 1, prior_year] if int(prior[5:7]) <= 3 else [prior_year + 1]
        fiscal = {"fiscalQuarter": counted, "fiscalYears": fiscal_years, "fiscalYearSource": "DERIVED_FROM_PRIOR_YEAR_END",
                  "fiscalBasis": f"counted from the prior fiscal year end {prior}"}
        if len(fiscal_years) > 1:
            fiscal["fiscalYearAmbiguous"] = True
        if fy is not None or fp is not None:
            fiscal["fiscalMetadataNotUsed"] = {"fy": fy, "fp": fp}
        return fiscal
    return {}


def resolve_period(companyfacts: Any, metric: str, spec: str) -> dict:
    """The period a spec names (3.0.0, F60: one vocabulary across tools).

    latest (the latest quarter), FY<year> (the issuer's fiscal year, else the
    fiscal year ending in that year) or FY<year> Q<n> (the issuer's fiscal
    quarter). Instants take the end of the matching revenue period.
    """
    # The company's reporting periods come from its revenue (ASTS stopped tagging undimensioned EPS in 2022,
    # so its own latest EPS quarter is not the latest quarter); without revenue, the metric's own or net income's.
    _, _, rows = metric_facts(companyfacts, "revenue")
    if not rows:
        _, _, rows = metric_facts(companyfacts, metric if METRICS[metric]["kind"] == "duration" else "net_income")
    text = spec.strip()
    if re.fullmatch(r"latest", text, re.I):
        period_type = "QUARTER"
        candidates = [r for r in rows if _is_quarter(r)]
    elif (m := re.fullmatch(r"FY\s?(\d{4})", text, re.I)):
        period_type = "ANNUAL"
        # By the issuer's fiscal year where companyfacts names it; a period the issuer names is never chosen
        # for a different year because of the calendar year it ends in.
        year = int(m.group(1))
        named = [(r, _annual_fiscal_year(rows, r)) for r in rows if _is_annual(r)]
        named = [(r, fid) for r, fid in named if fid[0] == year]
        by_sec = [(r, fid) for r, fid in named if fid[1] == "SEC_FY_FP"]
        candidates = [r for r, _ in (by_sec or named)]
    elif (m := re.fullmatch(r"FY\s?(\d{4})\s+Q([1-4])", text, re.I)):
        period_type = "QUARTER"
        # By the issuer's fiscal quarter: SEC fy/fp where companyfacts names it, else counted from the prior
        # fiscal year end, as fiscalQuarter/fiscalYears report it.
        year = int(m.group(1))
        q = int(m.group(2))
        named = [(r, _quarter_fiscal_identity(rows, r)) for r in rows if _is_quarter(r)]
        named = [(r, fid) for r, fid in named if fid.get("fiscalQuarter") == q and year in (fid.get("fiscalYears") or [])]
        by_sec = [(r, fid) for r, fid in named if fid.get("fiscalYearSource") == "SEC_FY_FP"]
        candidates = [r for r, _ in (by_sec or named)]
    else:
        return {"status": "INVALID_PERIOD", "message": RECONCILE_PERIOD_HELP}
    if not candidates:
        if period_type == "ANNUAL":
            fy_years = sorted({_annual_fiscal_year(rows, r)[0] for r in rows if _is_annual(r)})
            asked = re.sub(r"^FY\s?", "", text, flags=re.I)
            return {"status": "PERIOD_NOT_FOUND", "spec": text, "periodType": period_type,
                    "message": f"No annual period in companyfacts is fiscal year {asked} (the issuer's SEC fy, else the year the period ends).",
                    "fiscalYearsAvailable": fy_years[-5:], "labelBasis": LABEL_BASIS}
        return {"status": "PERIOD_NOT_FOUND", "spec": text, "periodType": period_type,
                "message": f"No {period_type.lower()} period in companyfacts matches {text} (20-F and 40-F filers tag annual periods only)."}
    best = sorted(candidates, key=lambda r: (r["end"], r["start"] or ""))[-1]
    kind = METRICS[metric]["kind"]
    # The fiscal year and quarter the issuer gives the period: companyfacts' fy/fp of the filing that first
    # reported it (NVDA's quarter ended 2026-07-26 is fy 2027 Q2; Dollar General's ended 2026-07-31 is fy 2026 Q2).
    # Without usable metadata the quarter is counted from the prior fiscal year end and, for a year ending in
    # January to March, either naming convention is accepted and flagged as ambiguous.
    first = _first_reported(rows, best)
    fy = first["fy"] if first else None
    fp = first["fp"] if first else None
    fiscal: dict = {}
    if period_type == "QUARTER":
        fiscal = _quarter_fiscal_identity(rows, best)
    else:
        year_id, source, _ = _annual_fiscal_year(rows, best)
        if source == "SEC_FY_FP":
            fiscal = {"fiscalYears": [year_id], "fiscalYearSource": "SEC_FY_FP",
                      "fiscalBasis": f"companyfacts fy {fy} fp {fp} of the filing that first reported the period ({first['accn']})"}
        else:
            fiscal = {"fiscalYears": [year_id], "fiscalYearSource": "PERIOD_END_YEAR", "fiscalBasis": "the calendar year the fiscal year ends in"}
    return {
        "status": "OK",
        "spec": text,
        "periodType": period_type,
        "periodStart": None if kind == "instant" else best["start"],
        "periodEnd": best["end"],
        **fiscal,
        "labelBasis": LABEL_BASIS,
    }


def _row_ref(r: dict) -> dict:
    return {"concept": r["concept"], "value": r["val"], "form": r["form"], "filed": r["filed"], "accessionNumber": r["accn"]}


# The noncontrolling-interest concept taken off ProfitLoss, by taxonomy (3.7.0: IFRS filers, C1).
_NCI_CONCEPT = {
    "us-gaap": "NetIncomeLossAttributableToNoncontrollingInterest",
    "ifrs-full": "ProfitLossAttributableToNonControllingInterests",
}


def _nci_share(companyfacts: Any, taxonomy: str, unit: str | None, r: dict) -> float | int | None:
    """The taxonomy's NCI concept for a ProfitLoss row's period, in the same filing; None when not tagged."""
    facts = companyfacts.get("facts") if isinstance(companyfacts, dict) else None
    tax_facts = facts.get(taxonomy) if isinstance(facts, dict) else None
    entry = tax_facts.get(_NCI_CONCEPT[taxonomy]) if isinstance(tax_facts, dict) else None
    units = entry.get("units") if isinstance(entry, dict) else None
    rows = units.get(unit or "") if isinstance(units, dict) else None
    if not isinstance(rows, list):
        return None
    for f in rows:
        if isinstance(f, dict) and "accn" in f and f["accn"] == r["accn"] and f.get("end") == r["end"] and f.get("start") == r["start"] and _num(f.get("val")):
            return f["val"]
    return None


def sec_observations(companyfacts: Any, metric: str, period: dict) -> list[dict]:
    """SEC values for the period: as first filed and as most recently filed, with every distinct value filed."""
    taxonomy, unit, rows = metric_facts(companyfacts, metric)
    spec = METRICS[metric]
    all_rows = [r for r in rows if r["end"] == period.get("periodEnd") and (spec["kind"] == "instant" or r["start"] == period.get("periodStart"))]
    if not all_rows:
        return [{"source": "SEC_XBRL_LATEST", "provider": "SEC", "status": "NOT_FOUND", "value": None, "taxonomy": taxonomy, "unit": unit}]
    # One concept: the one filed most recently for the period (the earlier-listed on a tie), so NetIncomeLoss
    # is not compared with ProfitLoss (which includes noncontrolling interests) from the same filing.
    concepts = spec["ifrs"] if taxonomy == "ifrs-full" else spec["gaap"]

    def newest_filed(c: str) -> str:
        filed = ""
        for r in all_rows:
            if r["concept"] == c and r["filed"] > filed:
                filed = r["filed"]
        return filed

    # Revenue tagged under two concepts in the same filing is its total under the larger: contract revenue is a
    # part of Revenues (BE FY2025: 2,001,614,000 of 2,023,994,000) (2.5.15).
    def newest_magnitude(c: str) -> float:
        newest = newest_filed(c)
        return max(abs(r["val"]) for r in all_rows if r["concept"] == c and r["filed"] == newest)

    present = [c for c in concepts if newest_filed(c) != ""]
    concept = present[0]
    for c in present[1:]:
        if newest_filed(c) > newest_filed(concept) or (metric == "revenue" and newest_filed(c) == newest_filed(concept) and newest_magnitude(c) > newest_magnitude(concept)):
            concept = c

    def ordered(c: str) -> list[dict]:
        return sorted([r for r in all_rows if r["concept"] == c], key=lambda r: (r["filed"], r["accn"] or ""))

    matching = ordered(concept)
    first, last = matching[0], matching[-1]
    # Net income is the parent's: a filer that tags only ProfitLoss (BE) includes noncontrolling interests, so
    # the NCI share tagged for the same period in the same filing is taken off and the derivation shown (2.5.15).
    if metric == "net_income" and taxonomy in _NCI_CONCEPT and concept == "ProfitLoss":
        last_nci = _nci_share(companyfacts, taxonomy, unit, last)
        first_nci = _nci_share(companyfacts, taxonomy, unit, first)
        if last_nci is not None and first_nci is not None:
            def derived(r: dict, share: float | int) -> dict:
                return {**_row_ref(r), "value": r["val"] - share, "profitLoss": r["val"], "noncontrollingInterest": share,
                        "derivation": f"ProfitLoss - {_NCI_CONCEPT[taxonomy]}"}
            return [
                {"source": "SEC_XBRL_LATEST", "provider": "SEC", "status": "FOUND", "value": last["val"] - last_nci, "unit": unit, "taxonomy": taxonomy, "precision": 0,
                 "basis": "PARENT_DERIVED_FROM_PROFITLOSS", "evidence": derived(last, last_nci), "filedValues": list(dict.fromkeys(r["val"] for r in matching)), "otherConcepts": []},
                {"source": "SEC_XBRL_AS_FIRST_FILED", "provider": "SEC", "status": "FOUND", "value": first["val"] - first_nci, "unit": unit, "taxonomy": taxonomy, "precision": 0,
                 "basis": "PARENT_DERIVED_FROM_PROFITLOSS", "evidence": derived(first, first_nci)},
            ]
        # Without the NCI share for both rows, ProfitLoss includes the minority holders' share, so the parent's net
        # income is not resolved; the ProfitLoss row stays as evidence (3.4.0, BR-VAL-025, owner 2026-10-30).
        return [
            {"source": "SEC_XBRL_LATEST", "provider": "SEC", "status": "NOT_RESOLVED", "value": None, "unit": unit, "taxonomy": taxonomy,
             "evidence": _row_ref(last), "filedValues": list(dict.fromkeys(r["val"] for r in matching)), "otherConcepts": []},
            {"source": "SEC_XBRL_AS_FIRST_FILED", "provider": "SEC", "status": "NOT_RESOLVED", "value": None, "unit": unit, "taxonomy": taxonomy,
             "evidence": _row_ref(first)},
        ]
    distinct = list(dict.fromkeys(r["val"] for r in matching))
    other_concepts = [_row_ref(ordered(c)[-1]) for c in present if c != concept]
    return [
        {"source": "SEC_XBRL_LATEST", "provider": "SEC", "status": "FOUND", "value": last["val"], "unit": unit, "taxonomy": taxonomy, "precision": 0,
         "evidence": _row_ref(last), "filedValues": distinct, "otherConcepts": other_concepts},
        {"source": "SEC_XBRL_AS_FIRST_FILED", "provider": "SEC", "status": "FOUND", "value": first["val"], "unit": unit, "taxonomy": taxonomy, "precision": 0,
         "evidence": _row_ref(first)},
    ]


# Sentences and bullets, including the " o " bullets SEC-rendered releases carry.
_PIECE_SPLIT_RE = re.compile(r"(?<=[.!?])\s+|\s+[•●▪◦·]\s+|\s+o\s+(?=[A-Z])")
_GUIDANCE_RE = re.compile(r"\b(?:guidance|outlook|expect(?:s|ed|ation|ations)?|forecast|project(?:s|ed|ion|ions)?|target|range)\b", _F)
_NON_RESULT_RE = re.compile(r"\b(?:awards?|awarded|contract value|aggregate value|backlog|bookings|orders?|pipeline|contracted)\b", _F)
_QUARTER_SCOPE_RE = re.compile(r"\b(?:quarter(?:ly)?|three months|Q[1-4])\b", _F)
_ANNUAL_SCOPE_RE = re.compile(r"\b(?:full[- ]year|fiscal (?:year )?20\d\d|years? ended|twelve months|for (?:the )?(?:fiscal )?year|annual)\b", _F)
_INSTANT_SCOPE_RE = re.compile(r"\b(?:as of|ended (?:the )?(?:quarter|year|period)|at (?:the )?(?:end|close) of|balance)\b", _F)
# Scale words and their abbreviations ("$1.81B", "$808.4M", "$2.5 bn") (2.5.15: COHR's "$1.81B" read as 1.81).
_MONEY = r"(\(?)\s?(-?)\s?\$\s?(\(?)(-?)([0-9][0-9,]*)(\.[0-9]+)?\)?(?:\s?(billion|million|thousand|bn|mn|mm|[bmk])\b)?"
_QUARTER_ORDINAL = ("first", "second", "third", "fourth")
# "quarter of fiscal 2027", "Q2 fiscal 2027", "fiscal 2027 second quarter", "fiscal year 2027 Q2": a fiscal year
# naming the quarter it qualifies (the quarter word is kept, the year dropped), not a full-year scope.
_FISCAL_YEAR_OF_QUARTER_RE = re.compile(
    r"\b(?:(quarter(?:ly)?|Q[1-4])(?: of)?(?: the)? fiscal (?:year )?20\d\d"
    r"|fiscal (?:year )?20\d\d(?=,? (?:(?:first|second|third|fourth)[- ](?:fiscal[- ])?quarter|Q[1-4])\b))\b", _F)


_QUARTER_MENTION = r"\b(?:Q([1-4])|(first|second|third|fourth)[- ](?:fiscal[- ])?quarter)\b"


def normalize_fiscal_tokens(text: str) -> str:
    """Fiscal shorthand spelled out so one set of patterns reads it.

    "FY27" and "FY2027" -> "fiscal 2027", "Q2FY27" -> "Q2 fiscal 2027", "Q2'27" -> "Q2 2027", "2Q26" -> "Q2 2026".
    Dollar amounts are untouched.
    """
    text = re.sub(r"\b(Q[1-4])\s?FY\s?'?(\d{2})\b", r"\1 fiscal 20\2", text, flags=_F)
    text = re.sub(r"\b(Q[1-4])\s?FY\s?(20\d{2})\b", r"\1 fiscal \2", text, flags=_F)
    text = re.sub(r"\bFY\s?'?(\d{2})\b", r"fiscal 20\1", text, flags=_F)
    text = re.sub(r"\bFY\s?(20\d{2})\b", r"fiscal \1", text, flags=_F)
    text = re.sub(r"\b(Q[1-4])\s?'(\d{2})\b", r"\1 20\2", text, flags=_F)
    text = re.sub(r"\b([1-4])Q'?(\d{2})\b", r"Q\1 20\2", text, flags=_F)
    return re.sub(r"\b([1-4])Q\b", r"Q\1", text, flags=_F)
_MONTH_NAMES = ("January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December")
_COMPARATOR_RE = re.compile(r"\b(?:compared (?:with|to)|versus|vs\.?|from)\b", re.I)


def _period_end_phrase(end: str) -> str:
    """"2026-07-26" -> "July 26, 2026"."""
    return f"{_MONTH_NAMES[int(end[5:7]) - 1]} {int(end[8:10])}, {end[:4]}"


def _explicit_period_matches(sentence: str, amount_start: int, period: dict) -> bool:
    """Whether the quarters and years a sentence names match the period.

    A quarter may be named by its calendar or its fiscal number ("second
    quarter of fiscal 2027" is NVDA's quarter ended July 26, 2026, calendar
    Q3); a sentence naming the period's exact end date is scoped to it.
    """
    end = str(period.get("periodEnd") or "")
    if len(end) == 10 and _period_end_phrase(end) in sentence:
        return True
    before_amount = sentence[:amount_start]
    if period.get("periodType") == "QUARTER":
        # A quarter and year name the period as a pair: its calendar quarter in the calendar year, or its fiscal
        # quarter in its fiscal year. NVDA's quarter ended 2026-07-26 is Q3 2026 or Q2 fiscal 2027, never
        # "second quarter fiscal 2026" (the prior year's quarter).
        # The calendar quarter is read a week before the end, so a 52/53-week quarter ending January 1-7 is Q4 of the year
        # before (fiscal_calendar.py's drift rule; BR-VAL-068, 3.2.1).
        nominal = nominal_period_end(end) or end
        pairs = [(math.ceil(int(nominal[5:7]) / 3), nominal[:4])]
        if isinstance(period.get("fiscalQuarter"), int):
            pairs += [(period["fiscalQuarter"], str(y)) for y in period.get("fiscalYears") or []]

        def quarter_of(m: re.Match) -> int:
            return int(m.group(1)) if m.group(1) else _QUARTER_ORDINAL.index(m.group(2).lower()) + 1

        # The year written just before the quarter ("fiscal 2026 second quarter") or after it ("Q2 fiscal 2026").
        def matches(text: str, m: re.Match) -> bool:
            q = quarter_of(m)
            before = re.search(r"\b(20\d{2}),?\s+$", text[max(0, m.start() - 24):m.start()])
            after = re.search(r"\b(20\d{2})\b", text[m.start():m.start() + 60])
            named = [y.group(1) for y in (before, after) if y]
            return any(pq == q and all(y == py for y in named) for pq, py in pairs)

        mentions = list(re.finditer(_QUARTER_MENTION, before_amount, re.I))
        for m in mentions:
            if not matches(before_amount, m):
                return False
        # If the only explicit period is after the amount in a comparison clause,
        # it describes the comparator rather than the current-period amount.
        if not mentions:
            after = sentence[amount_start:]
            first_period = re.search(_QUARTER_MENTION, after, re.I)
            if first_period and not _COMPARATOR_RE.search(after[:first_period.start()]) and not matches(after, first_period):
                return False
        return True
    if period.get("periodType") == "ANNUAL":
        # The issuer's name for the year (Dollar General's year ended 2026-01-30 is fiscal 2025), else the end year.
        years = {str(y) for y in (period.get("fiscalYears") or [end[:4]])}
        before_years = re.findall(r"\b(20\d{2})\b", before_amount)
        if any(y not in years for y in before_years):
            return False
        after = sentence[amount_start:]
        later_year = re.search(r"\b(20\d{2})\b", after)
        if not before_years and later_year:
            prefix = after[:later_year.start()]
            if not _COMPARATOR_RE.search(prefix) and later_year.group(1) not in years:
                return False
        return True
    return True


_SCALE = {"billion": 1e9, "million": 1e6, "thousand": 1e3, "bn": 1e9, "b": 1e9, "mn": 1e6, "mm": 1e6, "m": 1e6, "k": 1e3}
# A figure that is a per-share amount, or a non-GAAP/adjusted one, is never a GAAP total (2.5.15: "GAAP net
# income of $0.97 per diluted share" read as COHR's net income; SNDK's "Non-GAAP diluted net income per share").
_PER_SHARE_RE = re.compile(r"\bper\s+(?:diluted\s+|basic\s+)?(?:common\s+)?(?:share|ADS|ADR)\b|\bEPS\b", _F)
_PER_SHARE_TAIL_RE = re.compile(r"^\s*(?:per|a)\s+(?:diluted\s+|basic\s+)?(?:common\s+)?(?:share|ADS|ADR)\b", _F)
_NON_GAAP_RE = re.compile(r"\bnon-?\s?GAAP\b|\badjusted\b", _F)
# "(in thousands, except per share data)": the scale of a release's statement tables.
_TABLE_SCALE_RE = re.compile(r"\(\s*(?:\$|US\$|dollars|amounts)?\s*in\s+(thousands|millions|billions)\b", _F)


def release_observation(release: dict | None, metric: str, period: dict, reporting_unit: str | None) -> dict:
    """A release sentence's figure for the metric and period, or why none was read."""
    base = {"source": "ISSUER_RELEASE", "provider": "ISSUER_RELEASE", "url": (release or {}).get("url"), "filingDate": (release or {}).get("filingDate"),
            "accessionNumber": (release or {}).get("accessionNumber")}
    if not release or release.get("status") == "NOT_RESOLVED":
        return {**base, "status": "NOT_RESOLVED", "value": None}
    if release.get("status") != "READ" or not isinstance(release.get("text"), str):
        return {**base, "status": "NOT_READ", "value": None}
    if reporting_unit and not reporting_unit.startswith("USD"):
        return {**base, "status": "NOT_COMPARED_CURRENCY", "value": None, "reportingUnit": reporting_unit}
    spec = METRICS[metric]
    label = re.compile(spec["releaseLabel"], _F)
    anchored = re.compile(f"({spec['releaseLabel']})[^$]{{0,80}}?{_MONEY}", _F)
    # An unscaled table figure takes the release's table scale only when the release declares exactly one;
    # with none it is read as written, with several it is not read (2.5.15: FN's "$ 1,214,293" in thousands).
    table_scales = list(dict.fromkeys(x.group(1).lower().removesuffix("s") for x in _TABLE_SCALE_RE.finditer(_collapse(release["text"]))))
    unscoped = 0
    rejected = 0
    for raw in _PIECE_SPLIT_RE.split(_collapse(release["text"])):
        sentence = raw.strip()
        if not sentence or len(sentence) > 600 or not label.search(sentence):
            continue
        if _GUIDANCE_RE.search(sentence) or _NON_RESULT_RE.search(sentence):
            continue
        # Scope is read on the sentence with fiscal shorthand spelled out; the evidence is the sentence as written.
        text = normalize_fiscal_tokens(sentence)
        # Every label-and-amount pair in the sentence, not only the first: "Non-GAAP net income was $X; GAAP net
        # income was $Y" holds a GAAP figure after a rejected one.
        m = None
        scale = 1
        scale_basis = None
        for c in anchored.finditer(text):
            amount_end = c.end()
            lead = text[max(0, c.start() - 40):c.start() + c.group(0).find("$")]
            tail = text[amount_end:amount_end + 30]
            if _NON_GAAP_RE.search(lead):
                rejected += 1
                continue
            if spec["unit"] == "money" and (_PER_SHARE_RE.search(c.group(0)[len(c.group(1)):]) or _PER_SHARE_TAIL_RE.search(tail)):
                rejected += 1
                continue
            word = c.group(8)
            # An amount in millions is never a per-share figure: "increased net income and diluted earnings per share by
            # $207 million and $0.03" (4.2.5).
            if word and spec["unit"] == "per_share":
                rejected += 1
                continue
            if word:
                scale = _SCALE[word.lower()]
                scale_basis = "AS_WRITTEN"
            elif spec["unit"] == "money" and len(table_scales) > 1:
                rejected += 1
                continue
            elif spec["unit"] == "money" and len(table_scales) == 1:
                scale = _SCALE[table_scales[0]]
                scale_basis = f"RELEASE_TABLE_IN_{table_scales[0].upper()}S"
            else:
                scale = 1
                scale_basis = None
            m = c
            break
        if not m:
            continue
        quarter = _QUARTER_SCOPE_RE.search(text) is not None
        # "second quarter of fiscal 2027" and "fiscal 2026 third quarter" name a quarter, not a year.
        annual = _ANNUAL_SCOPE_RE.search(_FISCAL_YEAR_OF_QUARTER_RE.sub(r"\1", text)) is not None
        amount_start = m.start() + m.group(0).find("$")
        if spec["kind"] == "instant":
            scoped = _INSTANT_SCOPE_RE.search(text) is not None
        elif period.get("periodType") == "QUARTER":
            scoped = quarter and not annual and _explicit_period_matches(text, amount_start, period)
        else:
            scoped = annual and not quarter and _explicit_period_matches(text, amount_start, period)
        if not scoped:
            unscoped += 1
            continue
        label_text, open_paren, minus, inner_paren, inner_minus, int_part, frac, _scale_word = m.groups()
        magnitude = float(int_part.replace(",", "") + (frac or "")) * scale
        negative = open_paren == "(" or inner_paren == "(" or minus == "-" or inner_minus == "-" or re.search(r"\bloss\b", label_text, _F) is not None
        decimals = len(frac) - 1 if frac else 0
        precision = 0.5 * 10 ** -decimals * scale
        as_written = re.sub(r"^[^$(-]*", "", m.group(0)[len(label_text):]).strip()
        return {**base, "status": "FOUND", "value": -magnitude if negative else magnitude, "precision": precision, "asWritten": as_written,
                **({"scaleBasis": scale_basis} if scale_basis and scale_basis != "AS_WRITTEN" else {}), "sentence": sentence[:400]}
    return {**base, "status": "NOT_FOUND_IN_TEXT", "value": None, "unscopedCandidates": unscoped, **({"rejectedCandidates": rejected} if rejected else {})}


def pick_release_observation(observations: list[dict]) -> dict:
    """Of the releases read for the period (oldest first), the first with a scoped figure; else the first read.

    Every release considered is listed.
    """
    considered = [{"filingDate": o.get("filingDate"), "accessionNumber": o.get("accessionNumber"), "status": o.get("status")} for o in observations]
    found = [o for o in observations if o.get("status") == "FOUND"]
    chosen = found[-1] if found else (observations[0] if observations else
                  {"source": "ISSUER_RELEASE", "provider": "ISSUER_RELEASE", "status": "NOT_RESOLVED", "value": None})
    return {**chosen, "releasesConsidered": considered}


def yahoo_observation(rows: list[dict] | None, metric: str, period: dict, frequency: str) -> dict:
    """Yahoo's statement row for the period end (within 7 days)."""
    base = {"source": "YAHOO", "provider": "YAHOO", "frequency": frequency}
    if rows is None:
        return {**base, "status": "NOT_READ", "value": None}
    end = str(period.get("periodEnd"))
    row = next((r for r in rows if isinstance(r.get("date"), str) and abs(_days(r["date"], end)) <= 7), None)
    if row is None:
        return {**base, "status": "NOT_FOUND", "value": None, "datesAvailable": [r.get("date") for r in rows][:8]}
    for field in METRICS[metric]["yahoo"]:
        v = row.get(field)
        if _num(v) and math.isfinite(v):
            return {**base, "status": "FOUND", "value": v, "precision": 0, "field": field, "periodEnd": row["date"]}
    return {**base, "status": "FIELD_EMPTY", "value": None, "periodEnd": row["date"], "fields": METRICS[metric]["yahoo"]}


def reconcile_observations(observations: list[dict], tolerance_pct: float) -> tuple[list[dict], str, bool]:
    """Each found value against the baseline, and the overall agreement."""
    found = [o for o in observations if o.get("status") == "FOUND" and _num(o.get("value"))]
    baseline = next((o for o in found if o["source"] == "SEC_XBRL_LATEST"), None)
    # Without SEC, the other sources are still compared with each other so a disagreement is visible;
    # they can never be AGREED.
    reference = baseline if baseline is not None else (found[0] if found else None)
    comparisons: list[dict] = []
    conflict = False
    restated = False
    if reference is not None:
        b = reference["value"]
        for o in found:
            if o is reference:
                continue
            v = o["value"]
            difference = v - b
            tolerance = max(abs(b) * tolerance_pct / 100, float(o.get("precision") or 0), float(reference.get("precision") or 0))
            match = abs(difference) <= tolerance + 1e-9 * max(1, abs(b))
            row = {
                "source": o["source"],
                "against": reference["source"],
                "value": v,
                "baselineValue": b,
                "difference": _round(difference, 6),
                "differencePct": _round(difference / abs(b) * 100, 4) if b != 0 else None,
                "tolerance": _round(tolerance, 6),
                "result": "MATCH" if match else "MISMATCH",
            }
            if o["source"] == "SEC_XBRL_AS_FIRST_FILED":
                row["result"] = "MATCH" if match else "RESTATED"
                restated = not match
            elif not match:
                conflict = True
            comparisons.append(row)
    providers = {o["provider"] for o in found}
    status = "NOT_FOUND" if not found else "CONFLICT" if conflict else "PARTIAL" if baseline is None else "AGREED" if len(providers) >= 2 else "PARTIAL"
    return comparisons, status, restated


def metric_reconciliation(*, ticker: str, metric: str, period: dict, companyfacts: Any, releases: list[dict], yahoo_rows: list[dict] | None,
                          tolerance_pct: float) -> dict:
    """releases: the releases read for the period, oldest first; empty when none was filed in the window."""
    taxonomy, unit, _ = metric_facts(companyfacts, metric)
    frequency = "annual" if period.get("periodType") == "ANNUAL" else "quarterly"
    observations = [
        *sec_observations(companyfacts, metric, period),
        pick_release_observation([release_observation(r, metric, period, unit) for r in releases]),
        yahoo_observation(yahoo_rows, metric, period, frequency),
    ]
    comparisons, status, restated = reconcile_observations(observations, tolerance_pct)
    found = {o["provider"] for o in observations if o.get("status") == "FOUND"}
    # What AGREED rests on (2.5.22, F-004): the providers whose value matched the latest SEC value. Alpha Vantage
    # is never read here, so AGREED is SEC plus one or two of the issuer release and Yahoo, no more.
    provider_of = {str(o.get("source")): str(o.get("provider")) for o in observations}
    agreeing = list(dict.fromkeys(
        provider_of.get(str(c.get("source")))
        for c in comparisons
        if c.get("result") == "MATCH" and c.get("against") == "SEC_XBRL_LATEST" and provider_of.get(str(c.get("source"))) != "SEC"
    ))
    return {
        "ticker": ticker.upper(),
        "metric": metric,
        "period": period,
        "taxonomy": taxonomy,
        "unit": unit,
        "status": status,
        "agreementBasis": {
            "providersRead": ["SEC", "ISSUER_RELEASE", "YAHOO"],
            "providersFound": [p for p in ("SEC", "ISSUER_RELEASE", "YAHOO") if p in found],
            "providersAgreeingWithSec": agreeing,
            "independentChecks": len(agreeing),
            "notRead": ["ALPHA_VANTAGE"],
        },
        "restated": restated,
        "tolerancePct": tolerance_pct,
        "observations": observations,
        "comparisons": comparisons,
        "missingProviders": [p for p in ("SEC", "ISSUER_RELEASE", "YAHOO") if p not in found],
        "sourcesNotCompared": [
            {"source": "SEC_FILING_TABLES", "reason": "The filing's statement tables are the inline XBRL values companyfacts carries per filing; both as-first-filed and latest are compared."},
            {"source": "ALPHA_VANTAGE", "reason": "Not read: its free-tier quota is reserved for consensus estimates."},
            {"source": "COMPANIES_HOUSE", "reason": "UK statutory filings; not applicable to SEC registrants and not tagged for these metrics."},
        ],
        "notes": [
            "AGREED: latest SEC plus at least one independent provider found the value and all agree within tolerance; agreementBasis names the providers that matched SEC (independentChecks is one or two, never Alpha Vantage, which is not read). PARTIAL: SEC is absent or only one provider found it. CONFLICT: a provider differs from the latest SEC value (or, without SEC, from another provider) beyond tolerance. NOT_FOUND: none found it.",
            "A release quarter may be named by its calendar or fiscal number; a sentence naming the period's exact end date is scoped to it.",
            "A difference between the SEC value as first filed and as latest filed is a restatement (restated: true), not a conflict.",
            "The tolerance is the larger of tolerancePct of the SEC value and half the last stated digit of a release figure.",
            "Release figures are read only from sentences scoped to the period (quarter or full year); unscopedCandidates counts sentences skipped for scope.",
        ],
        **AUTHORITY_BOUNDARY,
    }
