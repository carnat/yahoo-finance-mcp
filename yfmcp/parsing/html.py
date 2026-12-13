"""HTML table parsing helpers used by the SEC filing fallback layer.

Extracted from server.py in Phase 1 of the refactoring plan.
"""

import html as _html_module
import re as _re


# ---------------------------------------------------------------------------
# HTML table parsing helpers
# ---------------------------------------------------------------------------

# Inline tags render without a break: "FINANC</span><span>IAL" is one word
# (ASTS 10-Q headings, 2.4.5). Whitespace written in the HTML still separates.
_INLINE_TAG_RE = _re.compile(r"</?(?:span|font|b|i|u|em|strong|a|sup|sub|small|ix:[a-z]+)\b[^>]*>", _re.IGNORECASE)


_ANY_TAG_RE = _re.compile(r"<[^>]+>")


# Linear-time tag and element removal (4.0.3, SEC-002), mirroring worker/src/clients/html.ts. Each helper gives
# exactly what the regex substitution it replaces gives, without the quadratic rescans that a long run of "<",
# "<!--", "<script" or whitespace caused (seconds of CPU on 40 KB of such text, from a page or a caller's raw_text).

def _sub_tags(pattern: "_re.Pattern[str]", repl: str, text: str) -> str:
    """pattern.sub(repl, text) for a tag pattern that ends in ">" and has no other ">": a "<" after the last ">"
    can never match, so that tail is left as it is instead of being rescanned from every "<" in it."""
    end = text.rfind(">") + 1
    return pattern.sub(repl, text) if end == len(text) else pattern.sub(repl, text[:end]) + text[end:]


def _remove_delimited(text: str, open_re: "_re.Pattern[str]", open_needs_gt: bool,
                      close_re: "_re.Pattern[str]", close_needs_gt: bool, repl: str) -> str:
    """Remove each open-marker ... close-marker element (lazily, as ``[\\s\\S]*?`` does), where a marker that
    needs ">" extends to the first ">" after it. A start that finds no close ends the scan: every later start
    would fail the same way."""
    parts: list[str] = []
    copied = start = 0
    while True:
        o = open_re.search(text, start)
        if o is None:
            break
        body = text.find(">", o.end()) + 1 if open_needs_gt else o.end()
        if body == 0:
            break
        c = close_re.search(text, body)
        if c is None:
            break
        end = text.find(">", c.end()) + 1 if close_needs_gt else c.end()
        if end == 0:
            break
        parts.append(text[copied:o.start()])
        parts.append(repl)
        copied = start = end
    if copied == 0:
        return text
    parts.append(text[copied:])
    return "".join(parts)


_COMMENT_OPEN_RE = _re.compile(r"<!--")
_COMMENT_CLOSE_RE = _re.compile(r"-->")
_ELEMENT_MARKERS = {
    tag: (_re.compile(rf"<{tag}\b", _re.IGNORECASE), _re.compile(rf"</{tag}", _re.IGNORECASE))
    for tag in ("script", "style")
}


def _remove_html_comments(text: str, repl: str) -> str:
    """As re.sub(r"<!--[\\s\\S]*?-->", repl, text)."""
    return _remove_delimited(text, _COMMENT_OPEN_RE, False, _COMMENT_CLOSE_RE, False, repl)


def _remove_html_elements(text: str, tag: str, repl: str, open_re: "_re.Pattern[str] | None" = None) -> str:
    """As re.sub(rf"<{tag}\\b[^>]*>[\\s\\S]*?</{tag}[^>]*>", repl, text, flags=re.I); open_re replaces the
    opening marker (validation's sanitizer has no \\b)."""
    default_open, close_re = _ELEMENT_MARKERS[tag]
    return _remove_delimited(text, open_re or default_open, True, close_re, True, repl)


def _strip_html_tags(html_str: str) -> str:
    """Remove HTML tags and decode entities to produce plain text."""
    text = _sub_tags(_INLINE_TAG_RE, "", html_str)
    text = _sub_tags(_ANY_TAG_RE, " ", text)
    text = _html_module.unescape(text)
    return _re.sub(r"\s+", " ", text).strip()


# The (?<!\s) is the 4.0.3 fix: a match can only start where a whitespace run starts, so a long run is tried once.
_HANDLER_ATTR_RE = _re.compile(r"(?<!\s)\s+on[a-z]+\s*=\s*(\"[^\"]*\"|'[^']*'|[^\s>]+)", _re.IGNORECASE)
_BLOCK_CLOSE_RE = _re.compile(r"<(?:br|/p|/div|/li|/tr|/h[1-6]|/section)\b[^>]*>", _re.IGNORECASE)
_BLOCK_OPEN_RE = _re.compile(r"<(?:p|div|li|tr|h[1-6]|section)\b[^>]*>", _re.IGNORECASE)


def _remove_comments_scripts_styles(html_str: str) -> str:
    text = _remove_html_comments(html_str, " ")
    text = _remove_html_elements(text, "script", " ")
    return _remove_html_elements(text, "style", " ")


def _strip_html_blocks(html_str: str) -> str:
    """Plain text with one line per block element, as the Worker's _stripHtmlTagsIdx reads a release (2.5.20).

    Release readers need the line breaks: a table row or a bullet is its own line, so "Non-GAAP(1)" in an
    outlook table's header and the "Revenue" row under it are read the same way in both runtimes.
    """
    text = _HANDLER_ATTR_RE.sub(" ", _remove_comments_scripts_styles(html_str))
    text = _sub_tags(_BLOCK_OPEN_RE, "\n", _sub_tags(_BLOCK_CLOSE_RE, "\n", text))
    text = _sub_tags(_ANY_TAG_RE, " ", _sub_tags(_INLINE_TAG_RE, "", text))
    text = _html_module.unescape(_re.sub(r"&nbsp;", " ", text, flags=_re.IGNORECASE))
    lines = [_re.sub(r"[ \t\xa0]+", " ", line).strip() for line in text.split("\n")]
    return "\n".join(line for line in lines if line)


_DISPLAY_ATTR_RE = _re.compile(r"\b(?:contextRef|unitRef|decimals|id|name|class|style|href)=(\"[^\"]*\"|'[^']*'|[^\s]+)", _re.IGNORECASE)
_DISPLAY_XBRL_NAME_RE = _re.compile(r"\b(?:xbrli|ix|dei|us-gaap|srt|country):[A-Za-z0-9_.:-]+\b")
_DISPLAY_URL_RE = _re.compile(r"https?://\S+", _re.IGNORECASE)
_MARKUP_TEXT_RE = _re.compile(
    r"[<>]=?|(?:^|\s)(?:contextRef|unitRef|decimals|style|class|id|name)=|(?:xbrli|ix|dei|us-gaap|srt|country):|https?://",
    _re.IGNORECASE,
)


def _clean_filing_display_text(text: str) -> str:
    """Filing text without leftover tags, XBRL attributes and names, or URLs (the Worker's cleanFilingDisplayText)."""
    text = _re.sub(r"<[^>]+>", " ", text)
    text = _DISPLAY_ATTR_RE.sub(" ", text)
    text = _DISPLAY_XBRL_NAME_RE.sub(" ", text)
    text = _DISPLAY_URL_RE.sub(" ", text)
    return _re.sub(r"\s+", " ", text).strip()


def _looks_like_filing_markup_text(text: str) -> bool:
    """Text that still reads as markup (the Worker's looksLikeFilingMarkupText)."""
    return _MARKUP_TEXT_RE.search(text) is not None


def _parse_html_table(table_html: str) -> list[list[str]]:
    """Parse an HTML table into a list of rows, each a list of plain-text cell strings."""
    rows: list[list[str]] = []
    tr_pat = _re.compile(r"<tr[^>]*>(.*?)</tr>", _re.IGNORECASE | _re.DOTALL)
    td_pat = _re.compile(r"<t[dh][^>]*>(.*?)</t[dh]>", _re.IGNORECASE | _re.DOTALL)
    for tr_m in tr_pat.finditer(table_html):
        row = [_strip_html_tags(td_m.group(1)) for td_m in td_pat.finditer(tr_m.group(1))]
        if row:
            rows.append(row)
    return rows


def _parse_numeric_cell(text: str) -> float | None:
    """Parse a table cell's text as a number. Returns None when not parseable."""
    s = text.strip().replace(",", "").replace(" ", "").replace("$", "").replace("%", "")
    # Parentheses → negative value: (123) → -123
    if s.startswith("(") and s.endswith(")"):
        s = "-" + s[1:-1]
    multiplier = 1.0
    if s.upper().endswith("B"):
        multiplier, s = 1_000_000_000.0, s[:-1]
    elif s.upper().endswith("M"):
        multiplier, s = 1_000_000.0, s[:-1]
    elif s.upper().endswith("K"):
        multiplier, s = 1_000.0, s[:-1]
    try:
        return float(s) * multiplier
    except ValueError:
        return None


# A table's stated scale: "(in thousands)", "$ millions", "thousands of dollars", "($000)", "(000s)" (2.5.20:
# COHR's "by market ($000):" was read as millions, 1000x too large). Mirrors worker/src/yahoo-finance.ts.
_UNIT_SCALE_RE = _re.compile(
    r"\bin\s+(billions|millions|thousands)\b|\$\s*(billions|millions|thousands)\b|\b(billions|millions|thousands)\s+of\s+(?:u\.?s\.?\s+)?dollars\b"
    r"|\(\s*(?:in\s+)?\$?\s*(000)'?s?\s*\)|\$\s*(000)'?s\b",
    _re.I | _re.A,
)
_UNIT_SCALE_WORD = {"billions": 1e9, "millions": 1e6, "thousands": 1e3, "000": 1e3}


def _is_share_scale_statement(text: str, index: int) -> bool:
    """A scale statement about share counts, not amounts ("shares in thousands", or a scale after "except" in the
    same parenthetical); mirrors the Worker's isShareScaleStatement (2.25.1, F25)."""
    lead = text[max(0, index - 80):index]
    clause = lead[max(lead.rfind("("), lead.rfind(")"), lead.rfind(";")) + 1:]
    return bool(_re.search(r"\b(?:except|shares?)\b", clause, _re.I | _re.A))


def _stated_unit_scales(html: str) -> list[float]:
    text = _re.sub(r"<[^>]+>", " ", html)
    text = _re.sub(r"&nbsp;|&#160;|&#xa0;", " ", text, flags=_re.I)
    text = _re.sub(r"&#36;|&dollar;", "$", text, flags=_re.I)
    text = _re.sub(r"[\t\n\x0b\x0c\r \xa0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000\ufeff]+", " ", text)
    return [_UNIT_SCALE_WORD[next(g for g in m.groups() if g).lower()] for m in _UNIT_SCALE_RE.finditer(text) if not _is_share_scale_statement(text, m.start())]


# Where a table's scale came from (2.5.21). ASSUMED_MILLIONS: neither the table nor its lead-in states one, so amounts
# are read in millions and carry UNIT_SCALE_ASSUMED; a share is unaffected. STATED_IN_DOCUMENT (2.5.22): the table and
# its lead-in state none, but every scale statement in the filing agrees.
_UNIT_SCALE_ASSUMED_WARNING = {
    "code": "UNIT_SCALE_ASSUMED",
    "message": "Neither the table nor the text before it states a scale; amounts are read in millions. Check the filing before using the amounts (a percentage share is not affected).",
    "severity": "warning",
}


def _document_unit_scale(html: str) -> float | None:
    """The one scale every statement in a filing names, or None when it states none or several (2.5.22)."""
    scales = set(_stated_unit_scales(html))
    return next(iter(scales)) if len(scales) == 1 else None


def _lazy_document_scale(html: str):
    """A filing's single stated scale, computed once per document on first use (the Worker's lazyDocumentScale)."""
    state: dict = {}

    def scale() -> float | None:
        if "value" not in state:
            state["value"] = _document_unit_scale(html)
        return state["value"]

    return scale


def _detect_unit_scale(table_html: str, context_html: str, document_scale=lambda: None) -> tuple[float, str]:
    """The monetary unit multiplier for a table, and where it came from (2.5.21, 2.5.22).

    The scale the table itself states (STATED_IN_TABLE), else the statement in its lead-in nearest the table
    (STATED_BEFORE_TABLE), else the filing's single stated scale (STATED_IN_DOCUMENT), else millions, the most
    common 10-K scale, marked ASSUMED_MILLIONS.
    """
    own = _stated_unit_scales(table_html)
    if own:
        return own[0], "STATED_IN_TABLE"
    lead = _stated_unit_scales(context_html)
    if lead:
        return lead[-1], "STATED_BEFORE_TABLE"
    doc = document_scale()
    return (doc, "STATED_IN_DOCUMENT") if doc is not None else (1_000_000.0, "ASSUMED_MILLIONS")


def _detect_unit_multiplier(table_html: str, context_html: str) -> float:
    """The monetary unit multiplier for a table (the multiplier of _detect_unit_scale)."""
    return _detect_unit_scale(table_html, context_html)[0]


# ---------------------------------------------------------------------------
# Markdown conversion helpers (used by get_sec_filing_section_markdown)
# ---------------------------------------------------------------------------

_MD_MAX_CELL_CHARS = 60


def _html_table_to_markdown(table_html: str) -> str:
    """Convert an HTML table to a pipe-delimited Markdown table."""
    rows = _parse_html_table(table_html)
    if not rows:
        return ""
    # Build pipe-separated rows
    md_lines: list[str] = []
    for i, row in enumerate(rows[:50]):  # Limit to 50 rows
        line = "| " + " | ".join(cell[:_MD_MAX_CELL_CHARS] for cell in row) + " |"
        md_lines.append(line)
        if i == 0:
            # Add separator after header
            md_lines.append("| " + " | ".join("---" for _ in row) + " |")
    return "\n".join(md_lines)


def _html_to_markdown_fallback(html: str, section_start: int, section_end: int) -> str:
    """Convert a section of HTML to basic Markdown using built-in parser."""
    section_html = html[section_start:section_end]

    # Remove scripts/styles iteratively to prevent nested/malformed pattern bypass
    _script_re = _re.compile(r'<script\b[^>]*>[\s\S]*?</\s*script[^>]*>', _re.IGNORECASE)
    _style_re = _re.compile(r'<style\b[^>]*>[\s\S]*?</\s*style[^>]*>', _re.IGNORECASE)
    while True:
        next_s = _script_re.sub('', section_html)
        next_s = _style_re.sub('', next_s)
        if next_s == section_html:
            break
        section_html = next_s

    # Convert headers
    for level in range(1, 7):
        prefix = "#" * level
        section_html = _re.sub(
            rf'<h{level}[^>]*>(.*?)</h{level}>',
            lambda m, p=prefix: f"\n{p} {_strip_html_tags(m.group(1))}\n",
            section_html,
            flags=_re.IGNORECASE | _re.DOTALL,
        )

    # Convert tables to markdown
    table_re = _re.compile(r'<table[^>]*>[\s\S]*?</table>', _re.IGNORECASE)
    for t_match in table_re.finditer(section_html):
        md_table = _html_table_to_markdown(t_match.group(0))
        if md_table:
            section_html = section_html.replace(t_match.group(0), f"\n{md_table}\n")

    # Convert list items
    section_html = _re.sub(r'<li[^>]*>(.*?)</li>', r'- \1', section_html, flags=_re.IGNORECASE | _re.DOTALL)

    # Convert paragraphs/divs to newlines
    section_html = _re.sub(r'<(?:p|div|br)[^>]*/?\s*>', '\n', section_html, flags=_re.IGNORECASE)
    section_html = _re.sub(r'</(?:p|div)>', '\n', section_html, flags=_re.IGNORECASE)

    # Strip remaining HTML tags
    text = _strip_html_tags(section_html)

    # Clean up whitespace
    text = _re.sub(r'\n{3,}', '\n\n', text)
    return text.strip()


_TABLE_UNIT_RE = _re.compile(
    r"\bin\s+(thousands|millions|billions)\b|\$\s*(thousands|millions|billions)\b|\b(thousands|millions|billions)\s+of\s+(?:u\.s\.\s+)?dollars\b",
    _re.I | _re.A,
)


def _worker_strip_html_tags(html_str: str) -> str:
    """The Worker's stripHtmlTags: comments, scripts, styles and handler attributes go first, then tags and entities."""
    text = _HANDLER_ATTR_RE.sub(" ", _remove_comments_scripts_styles(html_str))
    return _strip_html_tags(text)


def _table_unit_scale(table_html: str, before_html: str) -> str:
    """Port of the Worker's tableUnitScale: the unit a table states in its first 1,500 chars, else the last statement
    in the 800 chars before it; share-count scales are skipped (2.25.1, F25). "unknown" when none is stated."""
    table_text = _worker_strip_html_tags(table_html)[:1500]
    in_table = [m for m in _TABLE_UNIT_RE.finditer(table_text) if not _is_share_scale_statement(table_text, m.start())]
    if in_table:
        return next(g for g in in_table[0].groups() if g).lower()
    before_text = _worker_strip_html_tags(before_html)[-800:]
    before = [m for m in _TABLE_UNIT_RE.finditer(before_text) if not _is_share_scale_statement(before_text, m.start())]
    if before:
        return next(g for g in before[-1].groups() if g).lower()
    return "unknown"
