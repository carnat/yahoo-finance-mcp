"""Geographic revenue and XBRL extraction helpers.

Extracted from server.py in Phase 1 of the refactoring plan.
"""

import math
import re as _re

from yfmcp.fiscal_calendar import TEXT_DATE_SOURCE, document_fiscal_year_focus, fiscal_year_of_period_end, text_date
from yfmcp.parsing.html import _detect_unit_scale, _lazy_document_scale


# ---------------------------------------------------------------------------
# Segment / region label helpers
# ---------------------------------------------------------------------------

def _normalize_segment_label(segment: object) -> str:
    if isinstance(segment, dict):
        return " ".join(str(v) for v in segment.values() if v is not None)
    if isinstance(segment, list):
        return " ".join(_normalize_segment_label(s) for s in segment)
    return str(segment or "")


def _region_matches(label: str, region: str, include_asia_fallback: bool = False) -> bool:
    label_low = label.lower()
    region_low = region.lower()
    if region_low in label_low:
        return True
    # Also try compact (no-space) region for XBRL member names like "GreaterChinaMember"
    region_compact = region_low.replace(" ", "")
    if region_compact and region_compact in label_low:
        return True
    if region_low == "china":
        base_tokens = ("country:cn", "greater china", "srt:chinamember", "greaterchina")
        if any(token in label_low for token in base_tokens):
            return True
        return include_asia_fallback and "asiapacificmember" in label_low
    if region_low == "greater china":
        if "greaterchina" in label_low or "greater china" in label_low:
            return True
    return False


# ---------------------------------------------------------------------------
# HTML geographic revenue extractor
# ---------------------------------------------------------------------------
# A port of the Worker's extractGeoRevenueFromHtml and the helpers it calls (stripHtmlTags, parseFinancialTableRows,
# parseNumericCell, alignedGeoAmounts, geoColumnHeader), so both runtimes read a filing's tables the same way (2.5.18).
# The shared helpers of yfmcp.parsing.html (_strip_html_tags, _parse_numeric_cell) differ from the Worker's in small
# ways (entities, footnote suffixes), so the geographic reader has its own.

_HTML_ENTITY_MAP = {
    "&nbsp;": " ", "&amp;": "&", "&lt;": "<", "&gt;": ">", "&quot;": '"', "&apos;": "'",
    "&bull;": "•", "&middot;": "·", "&rsquo;": "’", "&lsquo;": "‘", "&ldquo;": "“", "&rdquo;": "”",
    "&ndash;": "–", "&mdash;": "—", "&hellip;": "…",
}
_ENTITY_RE = _re.compile(r"&(?:nbsp|amp|lt|gt|quot|apos|#\d+|#x[0-9a-f]+|[a-z]+);", _re.IGNORECASE)
_INLINE_TAG_RE = _re.compile(r"</?(?:span|font|b|i|u|em|strong|a|sup|sub|small|ix:[a-z]+)\b[^>]*>", _re.IGNORECASE)


def _decode_entity(match: "_re.Match[str]") -> str:
    entity = match.group(0)
    if entity in _HTML_ENTITY_MAP:
        return _HTML_ENTITY_MAP[entity]
    if entity[:3].lower() == "&#x":
        code = int(entity[3:-1], 16)
        return chr(code) if 0 < code <= 0x10FFFF else " "
    if entity.startswith("&#"):
        return chr(int(entity[2:-1], 10) % 65536)  # String.fromCharCode
    return " "


def _geo_strip_html_tags(html: str) -> str:
    """The Worker's stripHtmlTags."""
    text = _re.sub(r"<!--[\s\S]*?-->", " ", html)
    text = _re.sub(r"<script\b[^>]*>[\s\S]*?</script[^>]*>", " ", text, flags=_re.IGNORECASE)
    text = _re.sub(r"<style\b[^>]*>[\s\S]*?</style[^>]*>", " ", text, flags=_re.IGNORECASE)
    text = _re.sub(r"""\s+on[a-z]+\s*=\s*("[^"]*"|'[^']*'|[^\s>]+)""", " ", text, flags=_re.IGNORECASE)
    text = _INLINE_TAG_RE.sub("", text)
    text = _re.sub(r"<[^>]+>", " ", text)
    text = _ENTITY_RE.sub(_decode_entity, text)
    return _re.sub(r"\s+", " ", _re.sub(r"<[^>]+>", " ", text)).strip()


_JS_FLOAT_RE = _re.compile(r"[+-]?(?:Infinity|\d+\.?\d*(?:[eE][+-]?\d+)?|\.\d+(?:[eE][+-]?\d+)?)")


def _geo_parse_numeric_cell(text: str) -> float | None:
    """The Worker's parseNumericCell: commas, parentheses, currency signs, %, b/m/k suffixes and JavaScript's lenient parseFloat."""
    s = _re.sub(r"[$€£¥]", "", _re.sub(r"\s", "", text.replace(",", ""))).replace("%", "")
    if s.startswith("(") and s.endswith(")"):
        s = "-" + s[1:-1]
    mult = 1.0
    if s[-1:] in ("b", "B"):
        mult, s = 1e9, s[:-1]
    elif s[-1:] in ("m", "M"):
        mult, s = 1e6, s[:-1]
    elif s[-1:] in ("k", "K"):
        mult, s = 1e3, s[:-1]
    m = _JS_FLOAT_RE.match(s)
    if m is None:
        return None
    value = float(m.group(0).replace("Infinity", "inf"))
    return value * mult


def _merge_financial_cells(cells: list[str]) -> list[str]:
    """The Worker's mergeFinancialCells: "$", "%" and ")" cells join the adjacent value; empty cells go."""
    out: list[str] = []
    prefix = ""
    for index, raw in enumerate(cells):
        cell = _re.sub(r"\s+", " ", raw).strip()
        if not cell:
            if index == 0:
                out.append("")
            continue
        if _re.fullmatch(r"[$€£¥]", cell):
            prefix += cell
            continue
        if _re.fullmatch(r"%|\)|\)%|%\)", cell) and out:
            out[-1] += cell
            continue
        cell = _re.sub(r"\s+\)$", ")", _re.sub(r"^\(\s+", "(", cell))
        out.append(prefix + cell)
        prefix = ""
    if prefix:
        out.append(prefix)
    return out


def _financial_table_rows(table_html: str) -> list[list[str]]:
    """The Worker's parseFinancialTableRows."""
    rows: list[list[str]] = []
    for tr in _re.finditer(r"<tr[^>]*>([\s\S]*?)</tr>", table_html, _re.IGNORECASE):
        cells = [_geo_strip_html_tags(td.group(1)) for td in _re.finditer(r"<t[dh][^>]*>([\s\S]*?)</t[dh]>", tr.group(1), _re.IGNORECASE)]
        if cells:
            merged = _merge_financial_cells(cells)
            if any(c != "" for c in merged):
                rows.append(merged)
    return rows


# Amount cells of a table row: numbers and dash placeholders, never percent cells (MRVL, 2.5.9).
_DASH_CELL_RE = _re.compile(r"[\s$]*[-–—]+\s*")
# A computed share more than this many points from the table's own percentage is a misread column.
_STATED_PCT_TOLERANCE = 1.0
# A percent beside a value is a share only under a "% of total" header; a "Change" column is not.
_SHARE_HEADER_RE = _re.compile(r"%\s*of\b|\bpercent(?:age)?\s+of\b", _re.IGNORECASE)
_TOTAL_LABELS = frozenset({
    "total", "consolidated", "total revenues", "total net revenues", "net revenues", "revenues", "total revenue",
    "total net sales", "net sales", "total net revenue",
})


def _is_pct_cell(row: list[str], col: int) -> bool:
    """A percent cell, or a number whose "%" sign sits in the next cell."""
    return "%" in row[col] or (col + 1 < len(row) and row[col + 1].strip() == "%")


def _amount_cells(row: list[str]) -> list[tuple[int, float]]:
    out: list[tuple[int, float]] = []
    for col, cell in enumerate(row):
        if _is_pct_cell(row, col):
            continue
        if _DASH_CELL_RE.fullmatch(cell):
            out.append((col, 0.0))
            continue
        v = _geo_parse_numeric_cell(cell)
        if v is not None:
            out.append((col, v))
    return out


def _aligned_geo_amounts(region_row: list[str], total_row: list[str]) -> tuple[float, float, int, int, float | None] | None:
    """The Worker's alignedGeoAmounts: (regionVal, totalVal, valueCol, totalCol, statedPct), paired by position among amount cells."""
    region = _amount_cells(region_row)
    k = next((i for i, (_, v) in enumerate(region) if v > 0), None)
    if k is None:
        return None
    totals = _amount_cells(total_row)
    if k >= len(totals):
        return None
    next_col = region[k][0] + 1
    stated = (
        _geo_parse_numeric_cell(region_row[next_col])
        if next_col < len(region_row) and _is_pct_cell(region_row, next_col) and region_row[next_col].strip() != "%" else None
    )
    return region[k][1], totals[k][1], region[k][0], totals[k][0], stated


def _geo_column_header(rows: list[list[str]], region_row_idx: int, k: int) -> str:
    """The Worker's geoColumnHeader: the header of the k-th amount column, prefixed by a period group when a row above spans them evenly."""
    n = len(_amount_cells(rows[region_row_idx]))
    label = ""
    group = ""
    for i in range(region_row_idx):
        cells = [c.strip() for c in rows[i] if c.strip() and not _SHARE_HEADER_RE.search(c.strip())]
        if not cells or any(_geo_parse_numeric_cell(c) is not None and not _re.search(r"\d{4}", c) for c in cells):
            continue
        if len(cells) == n and not label:
            label = cells[k]
        elif 0 < len(cells) < n and n % len(cells) == 0 and not group and not label:
            group = cells[k // (n // len(cells))]
    return " ".join(x for x in (group, label) if x)


def _geo_region_aliases(region: str) -> list[str]:
    """The Worker's geoRegionAliases: the spellings of a region a filing may use."""
    lower = str(region).lower().strip()
    compact = _re.sub(r"\s+", "", lower)
    aliases = [lower]
    if lower in ("china", "prc", "mainland china"):
        aliases += ["china", "mainland china", "people's republic of china", "peoples republic of china", "prc",
                    "country:cn", "srt:chinamember", "chinamember", "mainlandchinamember"]
    elif lower == "greater china" or compact == "greaterchina":
        aliases += ["greater china", "greaterchinamember"]
    elif lower == "hong kong" or compact == "hongkong":
        aliases += ["hong kong", "hongkong", "country:hk", "srt:hongkongmember", "hongkongmember"]
    elif lower == "taiwan":
        aliases += ["taiwan", "country:tw", "srt:taiwanmember", "taiwanmember"]
    return [a for a in dict.fromkeys(aliases) if a]


def _text_contains_geo_region(text: str, region: str) -> bool:
    lower = text.lower()
    for term in _geo_region_aliases(region):
        if _re.fullmatch(r"[a-z0-9 ]+", term):
            pattern = r"\b" + r"\s+".join(_re.escape(part) for part in _re.split(r"\s+", term)) + r"\b"
            if _re.search(pattern, lower, _re.IGNORECASE | _re.ASCII):
                return True
        elif term in lower:
            return True
    return False


def _js_round(value: float) -> int:
    """JavaScript's Math.round: halves round up."""
    return math.floor(value + 0.5)


def extract_geo_revenue_from_html(html: str, region: str) -> dict | None:
    """The Worker's extractGeoRevenueFromHtml: a geographic revenue table that names the region, or None.

    Every table that names the region and is about revenue is a candidate; tables introduced as a geographic breakdown
    come first, and a table without revenue or sales in it or its lead-in (a properties list) never counts.
    """
    document_scale = _lazy_document_scale(html)
    candidates: list[tuple[int, int, str, list[list[str]]]] = []
    for scanned, m in enumerate(_re.finditer(r"<table[^>]*>[\s\S]*?</table>", html, _re.IGNORECASE), start=1):
        if scanned > 800:
            break
        table_html = m.group(0)
        if not _text_contains_geo_region(table_html, region):
            continue
        pos = m.start()
        # The lead-in stops at the previous table.
        before = html[max(0, pos - 1_500): pos]
        lead = _geo_strip_html_tags(before[before.lower().rfind("</table>") + 1:])[-800:]
        table_text = _geo_strip_html_tags(table_html)[:600]
        context = f"{lead} {table_text}".lower()
        if not _re.search(r"revenue|net sales|\bsales\b", context, _re.ASCII) or _re.search(r"square f(?:oo|ee)t", table_text, _re.IGNORECASE):
            continue
        # An asset table after a revenue paragraph is not revenue: COHR's long-lived assets by country (2.5.20).
        if _re.search(r"long-lived assets|property,? plant,? and equipment|\btotal assets\b|identifiable assets", table_text, _re.IGNORECASE) and not _re.search(r"revenue|net sales|\bsales\b", table_text, _re.IGNORECASE):
            continue
        rows = _financial_table_rows(table_html)
        if len(rows) < 2:
            continue
        score = 2 if _re.search(r"geograph|by region|by country|by location|region of|country of|location of (?:the )?customer", context) else 1
        candidates.append((-score, pos, table_html, rows, lead))
    candidates.sort(key=lambda c: (c[0], c[1]))

    for neg_score, pos, table_html, rows, lead in candidates:
        region_row = next((i for i, row in enumerate(rows) if any(_text_contains_geo_region(cell, region) for cell in row)), None)
        if region_row is None:
            continue
        # A total row carries amounts: COHR's "Revenues" header row is a caption, not the total (2.5.20).
        total_row = next((i for i, row in enumerate(rows)
                          if any(c.strip().lower() in _TOTAL_LABELS for c in row) and any(_geo_parse_numeric_cell(c) is not None for c in row)), None)
        if total_row is None:
            total_row = next((i for i in range(len(rows) - 1, -1, -1) if any(_geo_parse_numeric_cell(c) is not None for c in rows[i])), None)
        if total_row is None or total_row == region_row:
            continue
        aligned = _aligned_geo_amounts(rows[region_row], rows[total_row])
        if aligned is None:
            continue
        region_val, total_val, value_col, total_col, stated_pct = aligned
        # A region cannot exceed the total it is part of.
        if total_val <= 0 or region_val <= 0 or region_val > total_val * 1.001:
            continue
        pct = _js_round(region_val / total_val * 10000) / 10000
        # The table's own share for the region must agree with the computed one, under a "% of total" header only.
        share_header = any(_SHARE_HEADER_RE.search(c) for r in rows[:region_row] for c in r)
        stated_share = stated_pct if share_header else None
        if stated_share is not None and abs(pct * 100 - stated_share) > _STATED_PCT_TOLERANCE:
            continue
        unit_mult, unit_scale_source = _detect_unit_scale(table_html, html[max(0, pos - 3_000): pos], document_scale)
        unit_scale = "thousands" if unit_mult == 1e3 else "millions" if unit_mult == 1e6 else "billions" if unit_mult == 1e9 else "actual"
        headings = _re.findall(r"<h[1-6][^>]*>([\s\S]*?)</h[1-6]>", html[max(0, pos - 6_000): pos], _re.IGNORECASE)
        section_heading = _geo_strip_html_tags(headings[-1]) if headings else ""
        header_row = rows[0]
        # A header row without a label cell is one cell shorter than the data rows.
        header_col = value_col - max(0, len(rows[region_row]) - len(header_row))
        ordinal = next((k for k, (col, _) in enumerate(_amount_cells(rows[region_row])) if col == value_col), -1)
        source_column = _geo_column_header(rows, region_row, ordinal) or (
            str(header_row[header_col]).strip() if 0 <= header_col < len(header_row) else "")
        raw_value = str(rows[region_row][value_col]) if value_col < len(rows[region_row]) else None
        raw_denominator = str(rows[total_row][total_col])
        total_label = str(rows[total_row][0]) if rows[total_row] else ""
        return {
            "pct": pct,
            "usd": region_val * unit_mult,
            "denominator": total_val * unit_mult,
            "sectionHeading": section_heading,
            "unitScale": unit_scale,
            "unitScaleSource": unit_scale_source,
            "rawValue": raw_value,
            "rawDenominator": raw_denominator,
            "sourceRows": [
                [str(rows[region_row][0]) if rows[region_row] else region, raw_value if raw_value is not None else ""],
                [total_label if _re.search(r"[A-Za-z]", total_label) else "Total (unlabeled row)", raw_denominator],
            ],
            "sourceColumns": [source_column] if source_column else [],
            "statedPct": stated_share,
            # The chosen table's lead-in (in memory only, for extract_revenue_exposure's exposureType).
            "tableLead": lead,
        }
    return None


# A table lead-in that introduces a product or category breakdown ("net sales by category", "disaggregated net sales"),
# not a geographic one (2.25.4 audit, F40).
PRODUCT_BREAKDOWN_LEAD_RE = _re.compile(r"\bby (?:product|products|category|categories|product (?:line|category))\b|\bdisaggregat\w*", _re.IGNORECASE)


_YEAR_CELL_RE = _re.compile(r"(?:fy\s*)?(?:19|20)\d{2}", _re.IGNORECASE | _re.ASCII)
# A column headed with a whole date is that fiscal year's (AMD's "December 27, 2025") (4.2.3).
_DATE_CELL_RE = _re.compile(TEXT_DATE_SOURCE, _re.IGNORECASE | _re.ASCII)
_ANY_YEAR_RE = _re.compile(r"\b(?:19|20)\d{2}\b", _re.ASCII)
# What a segment table, a section of it or its total is about when it is not revenue (4.2.3). "Unearned revenue by segment"
# (MSFT) and "cost of revenue" name revenue without being it, so those phrases are taken out before revenue is looked for.
_IA = _re.IGNORECASE | _re.ASCII
_NOT_REVENUE_PHRASE_RE = _re.compile(
    r"\b(?:unearned|deferred) (?:net )?(?:revenues?|sales)\b|\bcosts? of (?:goods sold|products? sold|(?:net )?revenues?|(?:net )?sales)\b"
    r"|\bsales and marketing\b|\b(?:%|percent(?:age)?) of (?:total |net |consolidated )*(?:revenues?|sales)\b", _IA)
_REVENUE_WORD_RE = _re.compile(r"\b(?:revenues?|sales)\b", _IA)
_OTHER_MEASURE_RE = _re.compile(
    r"\b(?:unearned|deferred|contract liabilit(?:y|ies)|performance obligations?|backlog|goodwill|intangibles?|assets?|inventor(?:y|ies)|depreciation|amortization"
    r"|capital expenditures?|property|(?:operating|segment|net) (?:income|loss|profits?|expenses?|earnings|margins?|results?)|income|profits?|ebitda|gross margins?"
    r"|costs?|expenses?|compensation|restructuring|employees|headcount)\b", _IA)
# The same for a heading or a total row, which names its measure first, so a segment called "Asset Management" is not one.
_OTHER_MEASURE_LABEL_RE = _re.compile(
    r"(?:(?:total|segment|net|consolidated|adjusted|identifiable) )*(?:unearned|deferred|goodwill|intangibles?|assets|depreciation|amortization|capital expenditures?"
    r"|operating (?:income|loss|profits?|expenses?|earnings|margins?|results?)|income|loss|profits?|earnings|ebitda|gross (?:margins?|profits?)|margins?|costs?|expenses?)\b", _IA)
_GEOGRAPHY_INTRO_RE = _re.compile(r"\bgeograph|\bbilling location|\bship-?to\b|\bby (?:country|region)\b|\bcountry of\b", _IA)
# A segment's own revenue line in a table of segment results ("Revenue", "Net sales", "Revenues(1)").
_REVENUE_ROW_RE = _re.compile(r"(?:total )?(?:segment )?(?:net )?(?:revenues?|sales)(?: from external customers)?", _IA)
_SEGMENT_TOTAL_HEADING_RE = _re.compile(r"totals?|consolidated|total (?:segments?|company|consolidated)", _IA)
_PERIOD_HEADING_RE = _re.compile(r"\b(?:quarter|months?|years?|(?:19|20)\d{2})\b", _IA)
_SCALE_CAPTION_RE = _re.compile(r"\(?\s*(?:dollars |amounts |\$ )?in (?:thousands|millions|billions)\b", _IA)
_TOTAL_ROW_RE = _re.compile(r"(?:consolidated|net sales|total net sales|total revenues?)", _re.IGNORECASE)


def _is_other_measure(text: str) -> bool:
    return bool(_OTHER_MEASURE_RE.search(text)) and not _REVENUE_WORD_RE.search(_NOT_REVENUE_PHRASE_RE.sub(" ", text))


def _segment_label(text: str) -> str:
    text = _re.sub(r"\s*\(\s*(?:\d{1,2}|[a-z])\s*\)\s*$", "", text, flags=_re.IGNORECASE)
    return _re.sub(r"\s+", " ", _re.sub(r"\s*:\s*$", "", text)).strip()


def _sums_to(parts: list[dict], total: float) -> bool:
    return abs(sum(r["value"] for r in parts) - total) <= abs(total) * 0.01


def _segment_row(label: str, cell: tuple[str, float]) -> dict:
    return {"label": label, "rawValue": cell[0], "value": cell[1]}


def _table_intro(html: str, pos: int) -> str:
    """The sentence that introduces a table: the last one of three words or more between the table before it and this one."""
    before = html[max(0, pos - 2_000): pos]
    text = _re.sub(r"\s+", " ", _geo_strip_html_tags(before[before.lower().rfind("</table>") + 1:])).strip()[-600:]
    sentences = [s for s in _re.split(r"(?<=[.:;])\s+", text)
                 if not _SCALE_CAPTION_RE.match(s) and len(_re.findall(r"[a-z]{2,}", s, _re.IGNORECASE)) >= 3]
    return sentences[-1] if sentences else ""


def _segment_blocks(rows: list[list[str]], value_of) -> dict | None:
    """Each segment as a heading over its own rows, with a revenue row in each and a total block (MSFT, AMZN, ORCL) (4.2.3)."""
    blocks: list[dict] = []
    for row in rows:
        label = _segment_label(row[0] if row else "")
        cell = value_of(row) if len(row) > 1 else None
        if not cell:
            if label and len(row) == 1:
                blocks.append({"label": label, "revenue": None, "rows": 0})
            continue
        if not blocks:
            continue
        block = blocks[-1]
        block["rows"] += 1
        if not block["revenue"] and _REVENUE_ROW_RE.fullmatch(label):
            block["revenue"] = cell
    read = [b for b in blocks if b["revenue"] and b["rows"] >= 2]
    total = next((b for b in read if _SEGMENT_TOTAL_HEADING_RE.fullmatch(b["label"])), None)
    segments = [_segment_row(b["label"], b["revenue"]) for b in read if b is not total]
    if (total is None or len(segments) < 2 or any(_PERIOD_HEADING_RE.search(s["label"]) for s in segments)
            or total["revenue"][1] <= 0 or not _sums_to(segments, total["revenue"][1])):
        return None
    return {"segments": segments, "total": _segment_row(total["label"], total["revenue"])}


def _segment_columns(rows: list[list[str]], fiscal_year: int | None, years_seen: set[int]) -> dict | None:
    """Segments as columns ending in a total, over a revenue row (MU: "For the year ended 2026 | CMBU | ... | Total") (4.2.3)."""
    for h, header in enumerate(rows):
        if (len(header) < 4 or not _SEGMENT_TOTAL_HEADING_RE.fullmatch(_segment_label(header[-1]))
                or any(_geo_parse_numeric_cell(cell) is not None for cell in header[1:])):
            continue
        years = [int(y) for y in _ANY_YEAR_RE.findall(header[0])]
        year = years[0] if len(years) == 1 else None
        if year is not None:
            years_seen.add(year)
        if fiscal_year is not None and year != fiscal_year:
            continue
        row = next((r for r in rows[h + 1:] if _REVENUE_ROW_RE.fullmatch(_segment_label(r[0] if r else ""))), None)
        if row is None or len(row) != len(header):
            continue
        cells = [{"label": _segment_label(header[i + 1]), "rawValue": raw, "value": _geo_parse_numeric_cell(raw)} for i, raw in enumerate(row[1:])]
        total = cells[-1]
        segments = [c for c in cells[:-1] if c["value"]]
        if total["value"] is None or total["value"] <= 0 or len(segments) < 2 or not _sums_to(segments, total["value"]):
            continue
        return {"segments": segments, "total": total, "column": header[0] if year is not None else None, "year": year}
    return None


def _segment_rows(rows: list[list[str]], value_of) -> dict | None:
    """One row per segment down to the total row.

    A subtotal replaces its parts (AMD's "Total Client and Gaming") and rows of another measure are passed over (4.2.3).
    """
    def totalled(total: dict) -> dict | None:
        return {"segments": segments, "total": total} if len(segments) >= 2 and total["value"] > 0 and _sums_to(segments, total["value"]) else None

    segments: list[dict] = []
    group: tuple[str, int] | None = None
    other_measure = False
    for row in rows:
        label = (row[0] if row else "").strip()
        cell = value_of(row) if len(row) > 1 else None
        if not label:
            # An unlabeled numeric row after the segment rows is their total.
            if cell and len(segments) >= 2:
                return totalled(_segment_row("Total", cell))
            continue
        if not cell:
            # A label-only row is a heading: of a measure ("Net revenue:", "Operating income:") or of a segment's own parts.
            heading = _segment_label(label)
            if _OTHER_MEASURE_LABEL_RE.match(heading):
                if len(segments) >= 2:
                    return None
                other_measure, segments, group = True, [], None
            else:
                other_measure = False
                group = None if _REVENUE_WORD_RE.search(heading) else (heading, len(segments))
            continue
        if other_measure:
            continue
        is_total = bool(_re.match(r"total\b", label, _IA) or _TOTAL_ROW_RE.fullmatch(label))
        if (is_total and group and _segment_label(label).lower() == f"total {group[0].lower()}" and len(segments) > group[1]
                and _sums_to(segments[group[1]:], cell[1])):
            segments = [*segments[:group[1]], _segment_row(group[0], cell)]
            group = None
            continue
        if is_total and _OTHER_MEASURE_LABEL_RE.match(label):
            segments, group = [], None
            continue
        if is_total:
            return totalled(_segment_row(label, cell))
        segments.append(_segment_row(label, cell))
    return None


def extract_segment_table_from_html(html: str, fiscal_year: int | None = None) -> dict:
    """The Worker's extractSegmentTableFromHtml: a reportable-segment revenue table whose segments sum to its total (1%).

    Returns {result, segmentTablesSeen, tablesScanned, yearsSeen}. Without a fiscal year the latest year column is read;
    with one, only the column headed with that year, and a table without it is skipped (2.25.1, F26). The introduction of
    a plain list of rows must not be about another measure or about geography (4.2.3: MSFT's unearned revenue and AMD's
    sales by billing location were returned as segment revenue). A table that states each segment's own revenue row and a
    total block needs only segments or businesses in the text before it (ORCL).
    """
    document_scale = _lazy_document_scale(html)
    focus = document_fiscal_year_focus(html)
    table_index = -1
    segment_tables_seen = 0
    years_seen: set[int] = set()

    def finish(result: dict | None) -> dict:
        return {"result": result, "segmentTablesSeen": segment_tables_seen, "tablesScanned": table_index + 1,
                "yearsSeen": sorted(years_seen, reverse=True)}

    for m in _re.finditer(r"<table[^>]*>([\s\S]*?)</table>", html, _re.IGNORECASE):
        table_index += 1
        if table_index > 800:
            break
        pos = m.start()
        before = _re.sub(r"\s+", " ", _geo_strip_html_tags(html[max(0, pos - 2_000): pos])).strip()
        lead = before[-400:].lower()
        introduced = "segment" in lead and _re.search(r"revenue|net sales|sales", lead) is not None
        if not introduced and not _re.search(r"segment|\bbusinesses\b", lead, _re.ASCII):
            continue
        # A plain list of rows is what its introduction says it is; a table with a revenue row of its own says so itself.
        intro = _table_intro(html, pos)
        lists_revenue = introduced and not _is_other_measure(intro) and not (_GEOGRAPHY_INTRO_RE.search(intro) and "segment" not in intro.lower())
        if lists_revenue:
            segment_tables_seen += 1
        rows = _financial_table_rows(m.group(0))
        header_idx = next((i for i, row in enumerate(rows) if any(_YEAR_CELL_RE.fullmatch(c) or _DATE_CELL_RE.fullmatch(c) for c in row)), -1)
        header = rows[header_idx] if header_idx >= 0 else None
        year_col: int | None = None
        column_year: int | None = None
        year_ordinal = 0
        table_years: list[int] = []
        if header is not None:
            years = [int(_re.sub(r"\D", "", c, flags=_re.ASCII)) if _YEAR_CELL_RE.fullmatch(c) else None for c in header]
            dates = []
            for c in header:
                d = _DATE_CELL_RE.fullmatch(c)
                dates.append(fiscal_year_of_period_end(text_date(d.group(1), d.group(2), d.group(3))) if d else None)
            # A date names its fiscal year by the period-end rule, moved by the year the filing states for its latest one
            # (DG's year ended January 30, 2026 is its fiscal 2025).
            latest_date = max((y for y in dates if y is not None), default=-1)
            offset_years = focus - latest_date if focus is not None and latest_date > 0 and abs(focus - latest_date) <= 1 else 0
            for i in range(len(header)):
                year = years[i] if years[i] is not None else (dates[i] + offset_years if dates[i] is not None else None)
                if year is None:
                    continue
                table_years.append(year)
                if (year == fiscal_year and year_col is None) if fiscal_year is not None else (column_year is None or year > column_year):
                    column_year = year
                    year_col = i
                    year_ordinal = len(table_years) - 1
        if lists_revenue:
            years_seen.update(table_years)
        # Without a year column, a "Total" column is the company figure (2.5.20).
        total_header_idx = -1
        if header_idx < 0:
            total_header_idx = next((i for i, row in enumerate(rows)
                                     if any(_re.fullmatch(r"total", cell.strip(), _re.IGNORECASE) for cell in row[1:])
                                     and not any(_geo_parse_numeric_cell(cell) is not None for cell in row)), -1)
        column_header = header if header is not None else (rows[total_header_idx] if total_header_idx >= 0 else None)
        if header is not None:
            value_col: int | None = year_col
        elif total_header_idx >= 0:
            value_col = next((i for i, cell in enumerate(rows[total_header_idx]) if i > 0 and _re.fullmatch(r"total", cell.strip(), _re.IGNORECASE)), -1)
        else:
            value_col = None

        def value_of(row: list[str]) -> tuple[str, float] | None:
            if column_header is not None and value_col is not None:
                offset = max(0, len(row) - len(column_header))
                if offset > 1:
                    # Only the label cell may be missing from the header. A row with more cells than that is read when it has
                    # one amount per year beside its percentages; a year over a group of columns (GE) names no amount (4.2.3).
                    amounts = [c for c in row[1:] if "%" not in c and (_DASH_CELL_RE.fullmatch(c) or _geo_parse_numeric_cell(c) is not None)]
                    raw = amounts[year_ordinal] if header is not None and len(amounts) == len(table_years) else None
                else:
                    idx = value_col + offset
                    raw = row[idx] if 0 <= idx < len(row) else None
                value = _geo_parse_numeric_cell(raw) if raw is not None else None
                return (raw, value) if raw is not None and value is not None else None
            for raw in row[1:]:
                value = _geo_parse_numeric_cell(raw)
                if value is not None:
                    return raw, value
            return None

        body = rows[max(header_idx, total_header_idx) + 1:]
        # A named year needs a column headed with it; a table without year columns cannot show which year it is.
        readable = fiscal_year is None or (header is not None and year_col is not None)
        total_header_years = [int(y) for y in _ANY_YEAR_RE.findall(rows[total_header_idx][0])] if total_header_idx >= 0 else []
        own = {"column": column_header[value_col] if column_header is not None and value_col is not None else None,
               "year": column_year if header is not None else total_header_years[0] if len(total_header_years) == 1 else None}
        found = _segment_blocks(body, value_of) if readable else None
        read = {**found, **own} if found else None
        if read is None and introduced:
            read = _segment_columns(rows, fiscal_year, years_seen)
        if read is None and lists_revenue and readable:
            found = _segment_rows(body, value_of)
            read = {**found, **own} if found else None
        if read is None:
            continue
        if not lists_revenue:
            segment_tables_seen += 1
            years_seen.update(table_years)
        multiplier, source = _detect_unit_scale(m.group(0), html[max(0, pos - 3_000): pos], document_scale)
        parts = _re.split(r"(?<=[.:])\s+", before[-300:])
        return finish({
            "segments": read["segments"],
            "total": read["total"],
            "tableIndex": table_index,
            "title": parts[-1],
            "column": read["column"],
            # The fiscal year of the column read (internal: it labels the rows of an annual filing).
            "columnFiscalYear": read["year"],
            "unitScale": "billions" if multiplier == 1e9 else "millions" if multiplier == 1e6 else "thousands" if multiplier == 1e3 else "actual",
            "unitMultiplier": multiplier,
            "unitScaleSource": source,
        })
    return finish(None)


def _extract_geo_revenue_from_html(
    html_text: str,
    region: str,
) -> tuple[float | None, float | None, float | None, str, dict | None]:
    """Search an SEC filing HTML document for a geographic revenue table.

    Returns (regionRevenueRatio, regionRevenueUSD, totalRevenueUSD, sectionHeading, evidence), as the Worker's
    extractGeoRevenueFromHtml reads it (extract_geo_revenue_from_html); all None (heading "") when there is no table.
    """
    geo = extract_geo_revenue_from_html(html_text, region)
    if geo is None:
        return None, None, None, "", None
    evidence = {
        "sectionHeading": geo["sectionHeading"] or None,
        "tableTitle": None,
        "sourceTableId": 1,
        "sourceRows": geo["sourceRows"],
        "sourceColumns": geo["sourceColumns"],
        "unitScale": geo["unitScale"],
        "unitScaleSource": geo["unitScaleSource"],
        "rawValue": geo["rawValue"],
        "rawDenominator": geo["rawDenominator"],
    }
    return geo["pct"], geo["usd"], geo["denominator"], geo["sectionHeading"], evidence


# ---------------------------------------------------------------------------
# XBRL annual fact extractor (used by get_sec_filing_intelligence).
# ---------------------------------------------------------------------------
def _extract_xbrl_latest_annual(
    facts_data: dict,
    concept_names: list[str],
    accession_number: str | None = None,
    document_url: str | None = None,
) -> dict | None:
    """Extract the most recent annual (10-K/20-F) value for a set of XBRL concept names.

    Tries each concept name in order, returning the first match found.
    Returns a dict with keys: value, unit, period, form, filed, confidence.
    Returns None if no matching XBRL concept has annual data.
    """
    us_gaap: dict = facts_data.get("facts", {}).get("us-gaap", {})
    if accession_number:
        # The selected filing's own value, any form (yfmcp/sec_facts.py, 2.4.5):
        # a 10-Q gives its quarter, not nothing.
        from yfmcp.sec_facts import filing_fact_in_accession
        candidates = [{"concept": c, "facts": ((us_gaap.get(c) or {}).get("units") or {}).get("USD") or []} for c in concept_names]
        hit = filing_fact_in_accession(candidates, accession_number)
        if hit is None:
            return None
        latest = hit["fact"]
        source_evidence = {
            "sourceType": "sec_xbrl_companyfacts",
            "concept": hit["concept"],
            "taxonomy": "us-gaap",
            "unit": "USD",
            "accessionNumber": latest.get("accn"),
            "filingType": latest.get("form"),
            "filingDate": latest.get("filed"),
            "periodStart": latest.get("start"),
            "periodEnd": latest.get("end"),
            "documentUrl": document_url,
        }
        decision_grade = bool(latest.get("accn") == accession_number and latest.get("end") and document_url)
        return {
            "value": latest.get("val"),
            "unit": "USD",
            "period": latest.get("end"),
            "periodStart": latest.get("start"),
            "form": latest.get("form"),
            "filed": latest.get("filed"),
            "confidence": "HIGH",
            "decisionGrade": decision_grade,
            "evidence": source_evidence if decision_grade else None,
            "sourceEvidence": source_evidence,
        }
    for concept in concept_names:
        concept_data = us_gaap.get(concept)
        if not concept_data:
            continue
        usd_units: list[dict] = concept_data.get("units", {}).get("USD", [])
        if not usd_units:
            continue
        # Bind the snapshot to the selected filing when an accession is known.
        annual_facts = [
            f for f in usd_units
            if f.get("form") in ("10-K", "10-K405", "10-KSB", "20-F")
            and f.get("end")
            and f.get("val") is not None
            and (accession_number is None or f.get("accn") == accession_number)
        ]
        if not annual_facts:
            continue
        latest = max(annual_facts, key=lambda f: f.get("end", ""))
        source_evidence = {
            "sourceType": "sec_xbrl_companyfacts",
            "concept": concept,
            "taxonomy": "us-gaap",
            "unit": "USD",
            "accessionNumber": latest.get("accn"),
            "filingType": latest.get("form"),
            "filingDate": latest.get("filed"),
            "periodEnd": latest.get("end"),
            "documentUrl": document_url,
        }
        decision_grade = bool(
            accession_number
            and latest.get("accn") == accession_number
            and source_evidence["periodEnd"]
            and document_url
        )
        return {
            "value": latest.get("val"),
            "unit": "USD",
            "period": latest.get("end"),
            "form": latest.get("form"),
            "filed": latest.get("filed"),
            "confidence": "HIGH",
            "decisionGrade": decision_grade,
            "evidence": source_evidence if decision_grade else None,
            "sourceEvidence": source_evidence,
        }
    return None
