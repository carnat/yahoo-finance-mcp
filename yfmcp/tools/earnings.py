"""Earnings and transcript MCP tools.

Extracted from server.py as a focused domain module. Cross-domain handlers are
reached through the module that defines them, bound late so a patch on that
module reaches this code.
"""

import asyncio
import functools
import datetime
import hashlib
import http.client
import json
import math
import os
import re as _re
import urllib.error as _urlerror
import urllib.parse as _urlparse
import urllib.request as _urlrequest
from typing import Annotated

from yfmcp.earnings_period import extract_earnings_period_from_text as _extract_release_period

import pandas as pd
from pydantic import Field

from yfmcp import url_policy as _url_policy
from yfmcp.app import yfinance_server
import yfmcp.clients.edgar as _edgar_client
import yfmcp.tools.fundamentals as _fundamentals
import yfmcp.tools.sec as _sec
from yfmcp.schemas import _TOOL_OUTPUT_SCHEMAS
from yfmcp.envelope import ErrorCode, _mcp_failure, _wrap_envelope_v2
from yfmcp.validation import _validate_ticker, _sanitize_sec_html
from yfmcp.cache import TTL_EDGAR, _tool_cache
from yfmcp.util import (
    _utc_now_iso,
    _to_iso_utc_ms,
    yahoo_iso,
    _filter_paragraphs_by_topics,
    _safe_json_loads,
    _compact_excerpt,
    _round_half_away_from_zero,
    _clamp_int,
)
from yfmcp.clients.edgar import (
    _edgar_fetch_page_detail,
    _edgar_build_filing_urls,
    _edgar_cik_from_accession,
    _edgar_company_facts_read_failed,
    _edgar_get_html,
    _edgar_html_read_failed,
    _edgar_list_exhibits_from_index,
    _edgar_read_exhibit_index,
    _get_submissions_for_ticker,
    _resolve_ex991_url,
    _load_edgar_tickers,
    _edgar_get_company_facts,
)
from yfmcp.clients.market_providers import fetch_alpha_vantage_json
from yfmcp import extraction_rules as _er
from yfmcp import guidance_history as _gh
from yfmcp.tools.exposure import _earnings_release_picks, _read_release_text
from yfmcp.clients.yahoo_transcripts import (
    assess_yahoo_transcript_payload_completeness,
    fetch_yahoo_quartr_transcript,
    parse_yahoo_transcript_source_url,
    validate_yahoo_transcript_payload_identity,
)
from yfmcp.parsing.html import _strip_html_blocks, _strip_html_tags
from yfmcp.clients.endpoints import SEC_ARCHIVES_PREFIX, sec_archive_document_url, sec_company_concept_url


_GUIDANCE_CONTEXT_RE = _re.compile(
    r"\b(?:guidance|outlook|expects?|expected|forecast|projects?|target|range)\b",
    flags=_re.IGNORECASE,
)
_REPORTED_CONTEXT_RE = _re.compile(
    r"\b(?:reported|was|were|total(?:ed|led)|generated|delivered|achieved)\b",
    flags=_re.IGNORECASE,
)


def _extract_earnings_period_from_text(text: str) -> dict[str, str | None]:
    """Return an issuer fiscal period explicitly stated in earnings-release text (yfmcp.earnings_period, 2.5.19).

    Never infer a fiscal quarter from an SEC filing date.  This deliberately
    returns an unresolved period when a release does not state one.
    """
    return _extract_release_period(text)


def _release_text_unread_warning(url: str | None, source: str = "SEC") -> dict:
    """The warning for an earnings release whose text could not be read (the message exposure.py gives for the same case).
    ``source`` is "SEC" for an SEC document and "public" for a company page (3.9.0)."""
    where = " from SEC" if source == "SEC" else ""
    return {"code": "RELEASE_TEXT_NOT_AVAILABLE", "message": f"The earnings release {url} could not be read{where}; retry.", "severity": "warning"}


async def _resolve_earnings_period_from_source(source: dict, resolved: dict | None = None) -> dict[str, str | None]:
    """The period an earnings source's text states; ``resolved`` is its content source when the caller has it."""
    source_url = str((resolved if resolved is not None else source).get("url") or "")
    if not source_url:
        return _extract_earnings_period_from_text("")
    if source_url.startswith(SEC_ARCHIVES_PREFIX):
        html = await _edgar_get_html(source_url, max_bytes=500_000)
    else:
        html = _fetch_public_html(source_url, max_bytes=500_000)
    return _extract_earnings_period_from_text(_strip_html_blocks(_sanitize_sec_html(html or "")))


def _extract_release_text_metric(text: str, metric: str) -> dict:
    """A reported release figure under the 2.5.20 rules (yfmcp/extraction_rules.py), in units, with its excerpt.

    Free-text release prose cannot be decision-grade without a structured
    period-matched table or XBRL context; guidance, award and backlog wording
    always excludes a sentence.
    """
    hit = _er.release_text_metric(text or "", metric)
    if hit is None:
        return {"value": None, "rawValue": None, "scaleBasis": None, "excerpt": None}
    return {"value": hit["value"], "rawValue": hit["rawValue"], "scaleBasis": hit["scaleBasis"], "excerpt": _compact_excerpt(hit["sentence"], max_len=220)}


def _is_paywalled_url(url: str) -> bool:
    host = (_urlparse.urlparse(url).hostname or "").lower()
    blocked = {
        "seekingalpha.com",
        "www.seekingalpha.com",
        "wsj.com",
        "www.wsj.com",
        "bloomberg.com",
        "www.bloomberg.com",
    }
    return host in blocked


def _classify_earnings_source_url(url: str) -> tuple[str | None, str | None]:
    if not isinstance(url, str) or not url.strip():
        return None, "source_url must be a non-empty string"
    parsed = _urlparse.urlparse(url.strip())
    # Text with no scheme is not a URL; the Worker's URL parser refuses it with this message (3.3.0).
    if not parsed.scheme:
        return None, "source_url must be a valid URL"
    if parsed.scheme != "https":
        return None, "source_url must use https"
    if _is_paywalled_url(url):
        return None, "source_url appears paywalled and is not allowed"
    candidate = url.strip()
    ok, reason = _url_policy.check_fetch_url(candidate)
    if not ok:
        return None, f"source_url is not on the fetch allow-list ({reason})"
    kind = _url_policy.allowed_host_kind(candidate)
    if kind == "sec" and _url_policy.sec_archives_url(candidate):
        return "sec_8k", None
    if kind == "registry" and _url_policy.approved_registry_url_allowed(candidate):
        return "company_ir", None
    return None, "source_url is not on the fetch allow-list (URL path not allowed)"


def _fetch_public_html(url: str, max_bytes: int = 3_000_000) -> str | None:
    req = _urlrequest.Request(
        url,
        headers={"User-Agent": "Mozilla/5.0 (compatible; yahoo-finance-mcp-earnings/1.0)"},
        method="GET",
    )
    try:
        with _url_policy.urlopen(req, timeout=60) as resp:
            data = resp.read(max_bytes)
            return data.decode("utf-8", errors="ignore")
    except (_urlerror.URLError, ValueError, OSError, http.client.HTTPException):
        # A timeout or socket error is a failed fetch, as in the Worker's fetchPublicHtml (3.8.0).
        return None


def _scale_number_from_text(raw: str) -> float | None:
    if raw is None:
        return None
    s = str(raw).strip().replace(",", "")
    if not s:
        return None
    m = _re.search(r"[-+]?\d+(?:\.\d+)?", s)
    if not m:
        return None
    n = float(m.group(0))
    low = s.lower()
    # Whole units once scaled: 2.05 billion is 2050000000, not 2049999999.9999998.
    if "billion" in low or low.endswith("b") or " bn" in low:
        n = float(math.floor(n * 1_000_000_000 + 0.5))
    elif "million" in low or low.endswith("m"):
        n = float(math.floor(n * 1_000_000 + 0.5))
    elif "thousand" in low or low.endswith("k"):
        n = float(math.floor(n * 1_000 + 0.5))
    return n


_MANAGEMENT_COMMENTARY_TOPIC_ALIASES: dict[str, list[str]] = {
    "guidance": ["guidance", "outlook", "expects", "expect", "forecast", "sees", "project", "projects", "reaffirm", "full year", "next quarter"],
    "capacity": ["capacity", "production", "manufacturing", "facility", "facilities", "utilization", "ramp", "expansion", "supply"],
    "revenue": ["revenue", "sales", "net sales", "top line", "revenue growth", "sales growth", "net sales growth"],
    "margin": ["margin", "gross margin", "operating margin", "profitability"],
    "ai": ["ai", "artificial intelligence"],
}
_COMMENTARY_BOILERPLATE_RE = _re.compile(
    r"emerging growth company|smaller reporting company|accelerated filer|shell company|check mark|exchange act|securities act", _re.I)


def _management_commentary_terms(topic: str) -> list[str]:
    """The Worker's managementCommentaryTerms: the topic and its aliases, lower-cased, without duplicates."""
    topic_l = topic.lower().strip()
    out: list[str] = []
    for term in [topic_l, *_MANAGEMENT_COMMENTARY_TOPIC_ALIASES.get(topic_l, [])]:
        if term and term not in out:
            out.append(term)
    return out


def _commentary_singular(word: str) -> str:
    """The Worker's commentarySingular (2.26.5, F55): "tariffs" -> "tariff", "supplies" -> "supply", "taxes" -> "tax";
    short words and words ending in -ss, -is or -us are kept."""
    w = word.lower()
    if not _re.fullmatch(r"[a-z]+", w) or len(w) < 5:
        return w
    if w.endswith("ies"):
        return w[:-3] + "y"
    if _re.search(r"(?:ss|sh|ch|x|z)es$", w):
        return w[:-2]
    if w.endswith("s") and not _re.search(r"[siu]s$", w):
        return w[:-1]
    return w


def _commentary_term_pattern(term: str) -> str:
    """The Worker's commentaryTermPattern: the term's last word in singular or plural form (2.26.5, F55)."""
    words = [w for w in term.strip().split() if w]
    last = words.pop() if words else ""
    singular = _commentary_singular(last)
    if not _re.fullmatch(r"[A-Za-z]+", last) or len(last) < 3:
        last_pattern = _re.escape(last)
    elif _re.search(r"[^aeiou]y$", singular):
        last_pattern = _re.escape(singular[:-1]) + "(?:y|ies)"
    else:
        last_pattern = _re.escape(singular) + "(?:e?s)?"
    return r"\s+".join([*(_re.escape(w) for w in words), last_pattern])


def _commentary_term_matches(text: str, term: str) -> bool:
    return _re.search(rf"\b{_commentary_term_pattern(term)}\b", text, _re.I | _re.ASCII) is not None


def _sentence_for_topic(text: str, topic: str) -> dict | None:
    """The Worker's sentenceForTopic (2.26.5, F55): the best-scoring sentence for the topic or its aliases, with the
    terms it matched; the excerpt (its first 240 characters) must show a matched term (2.25.4 audit, F36)."""
    terms = _management_commentary_terms(topic)
    sentences = [s.strip() for s in _re.split(r"(?<=[.!?])\s+", _re.sub(r"\s+", " ", text or "")) if s.strip()]
    best: dict | None = None
    for i, sentence in enumerate(sentences):
        if _COMMENTARY_BOILERPLATE_RE.search(sentence):
            continue
        matched = [t for t in terms if _commentary_term_matches(sentence, t)]
        if not matched:
            continue
        exact = _commentary_term_matches(sentence, topic)
        score = (100 if exact else 0) + len(matched) * 10 - min(len(sentence) / 200, 3)
        context = f"{sentence} {sentences[i + 1]}" if len(sentence) < 90 and i + 1 < len(sentences) else sentence
        excerpt = _compact_excerpt(context, max_len=320)
        if not any(_commentary_term_matches(excerpt[:240], t) for t in matched):
            continue
        if best is None or score > best["score"]:
            best = {"score": score, "excerpt": excerpt, "matchedTerms": matched}
    return {"excerpt": best["excerpt"], "matchedTerms": best["matchedTerms"]} if best else None


def _first_sentence_for_topic(text: str, topic: str) -> str | None:
    """The excerpt of _sentence_for_topic, or None."""
    hit = _sentence_for_topic(text, topic)
    return hit["excerpt"] if hit else None


async def _resolve_latest_earnings_sec_source(ticker: str) -> dict | None:
    """The Worker's resolveLatestEarningsSecSource: the newest 8-K reporting results of operations (Item 2.02), else
    the newest 8-K, as one sec_8k source whose url is the 8-K's primary document (3.0.0, F59)."""
    cik_padded, submissions = await _get_submissions_for_ticker(ticker)
    if not cik_padded or not submissions:
        return None
    cik_int = int(cik_padded)
    filings = submissions.get("filings") if isinstance(submissions.get("filings"), dict) else {}
    recent = filings.get("recent") if isinstance(filings.get("recent"), dict) else {}

    def column(name: str) -> list:
        value = recent.get(name)
        return value if isinstance(value, list) else []

    forms = column("form")
    dates = column("filingDate")
    accessions = column("accessionNumber")
    primary_docs = column("primaryDocument")
    accepted_dts = column("acceptanceDateTime")
    items = column("items")
    is_inline_xbrl = column("isInlineXBRL")

    def at(values: list, i: int):
        return values[i] if i < len(values) else None

    # Two passes: prefer item-2.02 (earnings) 8-Ks; fall back to any 8-K
    for require_item_202 in (True, False):
        checked = 0
        for i in range(len(forms)):
            if checked >= 20:
                break
            if str(forms[i] or "").upper() != "8-K":
                continue
            checked += 1
            item_str = "" if at(items, i) is None else str(items[i])
            if require_item_202 and "2.02" not in item_str:
                continue
            acc = at(accessions, i) or ""
            primary_doc = at(primary_docs, i) or ""
            if not acc or not primary_doc:
                continue
            acc_clean = str(acc).replace("-", "")
            document_url = sec_archive_document_url(cik_int, acc_clean, primary_doc)
            filing_date = at(dates, i)
            accepted_at = at(accepted_dts, i)
            return {
                "sourceType": "sec_8k",
                "url": document_url,
                "filingDate": filing_date if filing_date is not None else None,
                "acceptedAt": accepted_at if accepted_at is not None else None,
                "accessionNumber": acc,
                "cikPadded": cik_padded,
                "items": item_str,
                "isInlineXBRL": bool(at(is_inline_xbrl, i)),
                "confidence": "HIGH",
            }
    return None


async def _resolve_earnings_content_source(src: dict) -> dict:
    """The Worker's resolveEarningsContentSource: the document whose text is read for an earnings source, the EX-99.1
    exhibit (sourceType sec_8k_ex991) when an SEC 8-K has one, else the source's own url."""
    src_url = str(src.get("url") or "")
    source_type = str(src.get("sourceType") if src.get("sourceType") is not None else "company_ir")
    if not src_url.startswith(SEC_ARCHIVES_PREFIX):
        return {"url": src_url, "sourceType": source_type}
    accession_number = str(src.get("accessionNumber") or "")
    try:
        cik_int = int(str(src.get("cikPadded") or "0"))
    except ValueError:
        cik_int = 0
    if not accession_number or not cik_int:
        return {"url": src_url, "sourceType": source_type}
    try:
        ex991 = await _resolve_ex991_url(accession_number, cik_int)
    except Exception:  # noqa: BLE001 - as the Worker's catch: the 8-K's own document
        return {"url": src_url, "sourceType": source_type}
    if ex991:
        return {"url": ex991, "sourceType": "sec_8k_ex991"}
    # An exhibit index that could not be read does not say the 8-K has no EX-99.1: the wrapper is not the release (4.0.2, F88).
    if _edgar_html_read_failed(_edgar_build_filing_urls(cik_int, accession_number, None)[0]):
        return {"url": src_url, "sourceType": source_type, "indexFailed": True}
    return {"url": src_url, "sourceType": source_type}


def _latest_past_earnings_date(dates: list, now: datetime.datetime | None = None) -> str | None:
    """The latest calendar earningsDate string at or before now (the Worker's resolveLatestEarningsRelease filter)."""
    now_ts = (now or datetime.datetime.now(datetime.timezone.utc)).timestamp()
    dated: list[tuple[float, str]] = []
    for d in dates:
        if not isinstance(d, str):
            continue
        iso = _to_iso_utc_ms(d)
        if iso is None:
            continue
        try:
            ts = datetime.datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()
        except ValueError:
            continue
        if ts <= now_ts:
            dated.append((ts, d))
    dated.sort(key=lambda item: -item[0])
    return dated[0][1] if dated else None


async def _resolve_latest_earnings_release(ticker: str) -> dict:
    sec = await _resolve_latest_earnings_sec_source(ticker)
    # A submissions or ticker-index read that failed is not "no 8-K": the fallbacks below stay, and the payload says so (3.8.0).
    unavailable = None if sec else _sec._lookup_unavailable_message(ticker)
    lookup_warnings = [{"code": "SEC_LOOKUP_UNAVAILABLE", "message": unavailable, "severity": "warning"}] if unavailable else []
    if sec:
        reporting_ts = _to_iso_utc_ms(sec.get("acceptedAt")) or _to_iso_utc_ms(sec.get("filingDate"))
        return {
            "ticker": ticker.upper(),
            "eventType": "earnings_release",
            "period": "latest",
            "periodStatus": "UNRESOLVED",
            "periodEvidence": None,
            "reportedAt": reporting_ts,
            "sources": [sec],
            "confidence": "HIGH",
            "warnings": [],
        }

    yahoo_url = f"https://finance.yahoo.com/quote/{ticker.upper()}/analysis"
    cal_raw = await _fundamentals.get_calendar(ticker=ticker.upper())
    cal = _safe_json_loads(cal_raw)
    earnings_dates = (((cal.get("calendar") or {}).get("earnings") or {}).get("earningsDate") or [])
    # Yahoo's calendar lists the next (estimated) report date: a date still ahead is not the latest release
    # (2.25.1, F27).
    published = _latest_past_earnings_date(earnings_dates if isinstance(earnings_dates, list) else [])
    if published:
        return {
            "ticker": ticker.upper(),
            "eventType": "earnings_release",
            "period": "latest",
            "periodStatus": "UNRESOLVED",
            "periodEvidence": None,
            "reportedAt": _to_iso_utc_ms(published),
            "sources": [
                {
                    "sourceType": "yahoo_estimate",
                    "url": yahoo_url,
                    "publishedAt": _to_iso_utc_ms(published),
                    "retrievedAt": _utc_now_iso(),
                    "confidence": "MEDIUM",
                }
            ],
            "confidence": "MEDIUM",
            "warnings": [{"code": "SEC_8K_NOT_FOUND", "message": "SEC 8-K earnings release source not found"}, *lookup_warnings],
        }

    return {
        "ticker": ticker.upper(),
        "eventType": "earnings_release",
        "period": "latest",
        "periodStatus": "UNRESOLVED",
        "periodEvidence": None,
        "reportedAt": None,
        "sources": [],
        "confidence": "NOT_FOUND",
        "warnings": lookup_warnings,
    }


@yfinance_server.tool(
    name="get_latest_earnings_release",
    description="Find the latest public earnings release evidence. Fiscal period is returned only when explicit release text resolves it; otherwise it remains unresolved.",
)
async def get_latest_earnings_release(ticker: str, period: str = "latest") -> str:
    _ = period  # reserved for future explicit periods
    err = _validate_ticker(ticker)
    if err:
        return _mcp_failure("get_latest_earnings_release", ErrorCode.INPUT_VALIDATION_ERROR, err)
    data = await _resolve_latest_earnings_release(ticker)
    sources = data.get("sources") if isinstance(data.get("sources"), list) else []
    source = sources[0] if sources and isinstance(sources[0], dict) else None
    content = None
    if source and str(source.get("sourceType") or "") == "sec_8k":
        # F59 (3.0.0): the document whose text is read, the EX-99.1 exhibit when the 8-K has one; placed after url.
        content = await _resolve_earnings_content_source(source)
        with_content: dict = {}
        for key, value in source.items():
            with_content[key] = value
            if key == "url":
                with_content["contentUrl"] = content["url"] or None
        sources[0] = with_content
    if source and str(source.get("sourceType") or "") != "yahoo_estimate":
        index_failed = bool(content and content.get("indexFailed"))
        period_info = (_extract_earnings_period_from_text("") if index_failed
                       else await _resolve_earnings_period_from_source(source, content))
        # The document the period came from could not be read (a failed read, not a 404) (3.8.0), or the 8-K's exhibit
        # index was not read, so the release was not either (4.0.2, F88).
        period_url = str((content or source).get("url") or "")
        if period_url.startswith(SEC_ARCHIVES_PREFIX) and (index_failed or _edgar_html_read_failed(period_url)):
            data["warnings"] = [*(data.get("warnings") or []), _release_text_unread_warning(period_url)]
        prior_period = data.get("period")
        data.update(period_info)
        data["period"] = period_info.get("period") if period_info.get("period") is not None else (prior_period if prior_period is not None else "latest")
    # The payload as the Worker returns it; the tool boundary wraps it (no errorCode, no meta.generatedAt).
    return json.dumps(data)


@yfinance_server.tool(
    name="index_earnings_release",
    description="Build a compact section/table index for the latest public earnings release to support deterministic extraction.",
)
async def index_earnings_release(ticker: str, period: str = "latest", source_url: str | None = None) -> str:
    err = _validate_ticker(ticker)
    if err:
        return _wrap_envelope_v2("index_earnings_release", None, error=err, error_code=ErrorCode.INPUT_VALIDATION_ERROR)
    source_type = None
    source_meta: dict = {}
    if source_url:
        source_type, source_err = _classify_earnings_source_url(source_url)
        if source_err:
            return _wrap_envelope_v2("index_earnings_release", None, error=source_err, error_code=ErrorCode.INPUT_VALIDATION_ERROR)
        source_meta = {"sourceType": source_type, "url": source_url}
    else:
        latest = await _resolve_latest_earnings_release(ticker)
        sources = latest.get("sources") if isinstance(latest.get("sources"), list) else []
        src = sources[0] if sources and isinstance(sources[0], dict) else {}
        content = await _resolve_earnings_content_source(src)
        source_type = content["sourceType"]
        source_url = content["url"]
        source_meta = {**src, "sourceType": source_type}

    if not source_url:
        data = {
            "ticker": ticker.upper(),
            "period": period,
            "source": {"sourceType": source_type or "unknown", "url": None},
            "index": {"sections": [], "tables": [], "keywordMap": {}},
        }
        return _wrap_envelope_v2("index_earnings_release", data, warnings=[{"code": "SOURCE_NOT_FOUND", "message": "No public earnings release source found"}])

    cache_id = str(source_meta.get("accessionNumber") or source_url)
    cache_key = f"earnidx:{ticker.upper()}:{cache_id}"
    cached = _tool_cache.get(cache_key)
    if cached is not None:
        return cached[0]

    html = await _edgar_get_html(source_url, max_bytes=5_000_000) if source_url.startswith(SEC_ARCHIVES_PREFIX) else _fetch_public_html(source_url)
    if not html:
        return _wrap_envelope_v2("index_earnings_release", None, error=f"Failed to fetch source: {source_url}", error_code=ErrorCode.PROVIDER_ERROR)

    idx = _sec._build_filing_index_from_html(_sanitize_sec_html(html))
    period_info = _extract_earnings_period_from_text(_strip_html_blocks(_sanitize_sec_html(html)))
    out_data = {
        "ticker": ticker.upper(),
        "period": period_info["period"] or period,
        "periodStatus": period_info["periodStatus"],
        "periodEvidence": period_info["periodEvidence"],
        "source": {
            "sourceType": source_type or source_meta.get("sourceType") or "company_ir",
            "url": source_url,
            "publishedAt": source_meta.get("publishedAt"),
            "retrievedAt": _utc_now_iso(),
            "filingDate": source_meta.get("filingDate"),
            "acceptedAt": source_meta.get("acceptedAt"),
            "accessionNumber": source_meta.get("accessionNumber"),
        },
        "index": idx,
    }
    result = _wrap_envelope_v2("index_earnings_release", out_data, meta_extra={"cacheKey": cache_key, "cacheTtlHours": 24})
    _tool_cache.set(cache_key, result, TTL_EDGAR)
    return result

_DAY_S = 86_400


def _select_quarter_fact(facts: list, min_filed: str | None, derive: bool) -> dict | None:
    """The Worker's selectQuarterFact: the latest fiscal quarter's value among SEC companyconcept facts (2.25.5, F29).

    The latest period end comes from 10-Q/10-K facts filed on or after min_filed. A three-month fact for that end is
    used as is. Otherwise, with derive, the longest fact for that end less the fact with the same start that ends one
    quarter earlier gives the quarter. A longer period is never returned as a quarter.
    """
    def _is_quarter(days: int) -> bool:
        return 80 <= days <= 100

    usable = []
    for f in facts if isinstance(facts, list) else []:
        if not isinstance(f, dict):
            continue
        form = str(f.get("form") or "").upper()
        if not _re.match(r"^10-[QK]", form) or f.get("segment"):
            continue
        val = f.get("val")
        if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val):
            continue
        start, end = str(f.get("start") or ""), str(f.get("end") or "")
        try:
            start_d, end_d = datetime.date.fromisoformat(start), datetime.date.fromisoformat(end)
        except ValueError:
            continue
        if end_d <= start_d:
            continue
        usable.append({"value": val, "start": start, "end": end, "filed": str(f.get("filed") or ""), "form": form,
                       "days": (end_d - start_d).days})
    recent = [f for f in usable if not min_filed or f["filed"] >= min_filed]
    if not recent:
        return None
    target_end = max(f["end"] for f in recent)

    def _newest_first(rows: list) -> list:
        return sorted(rows, key=lambda f: f["filed"], reverse=True)

    direct = _newest_first([f for f in recent if f["end"] == target_end and _is_quarter(f["days"])])
    if direct:
        d = direct[0]
        return {"value": d["value"], "start": d["start"], "end": d["end"], "filed": d["filed"], "form": d["form"], "method": "DIRECT_QUARTER"}
    if not derive:
        return None
    cumulative = sorted(_newest_first([f for f in recent if f["end"] == target_end and f["days"] > 100]), key=lambda f: f["days"], reverse=True)
    if not cumulative:
        return None
    cum = cumulative[0]
    prior = sorted(_newest_first([f for f in usable if f["start"] == cum["start"] and f["end"] < target_end and _is_quarter(cum["days"] - f["days"])]),
                   key=lambda f: f["end"], reverse=True)
    if not prior:
        return None
    quarter_start = datetime.date.fromisoformat(prior[0]["end"]) + datetime.timedelta(days=1)
    return {"value": cum["value"] - prior[0]["value"], "start": quarter_start.isoformat(), "end": cum["end"], "filed": cum["filed"],
            "form": cum["form"], "method": "YTD_DIFFERENCE"}


def _xbrl_quarter_in_window(period_end: str | None, release_filing_date: str | None, max_age_s: float, now: datetime.datetime | None = None) -> bool:
    """The Worker's xbrlQuarterInWindow (2.26.4, F51): the quarter ended on or before the release filing date and less
    than max_age_s before it; with no release date, less than max_age_s before now."""
    if not period_end:
        return False
    try:
        end_dt = datetime.datetime.fromisoformat(str(period_end)[:10]).replace(tzinfo=datetime.timezone.utc)
    except ValueError:
        return False
    release_dt = None
    if release_filing_date:
        try:
            release_dt = datetime.datetime.fromisoformat(str(release_filing_date)[:10]).replace(tzinfo=datetime.timezone.utc)
        except ValueError:
            release_dt = None
    if release_dt is not None:
        lag = (release_dt - end_dt).total_seconds()
        return 0 <= lag < max_age_s
    now = now or datetime.datetime.now(datetime.timezone.utc)
    return (now - end_dt).total_seconds() < max_age_s


async def _xbrl_quarter_metrics(ticker: str, cik_padded: str, release_filing_date: str, retrieved_at: str) -> list[tuple[str, dict]]:
    """The Worker's tier 1: confirmed 10-Q/10-K XBRL quarter facts at HIGH, in the Worker's metric order (2.25.5, F29)."""
    from yfmcp.sec_facts import REVENUE_CONCEPTS
    read_json = _edgar_client._edgar_read_json

    async def _quarterly(primary, fallback: str | None = None, unit: str = "USD") -> dict | None:
        concepts = list(primary) if isinstance(primary, list) else [primary, *([fallback] if fallback else [])]
        best = None
        for concept in concepts:
            read = await read_json(sec_company_concept_url(cik_padded, concept))
            data = read.get("json") if read.get("ok") else None
            units = data.get("units") if isinstance(data, dict) else None
            facts = units.get(unit) if isinstance(units, dict) else None
            # A filing that predates the release cannot be its metric; per-share amounts are never derived.
            quarter = _select_quarter_fact(facts if isinstance(facts, list) else [], release_filing_date or None, unit == "USD")
            if quarter and not isinstance(primary, list):
                return {**quarter, "concept": concept}
            if quarter and (best is None or quarter["end"] > best["end"]):
                best = {**quarter, "concept": concept}
        return best

    x_rev, x_eps, x_gp, x_oi, x_capex, x_ocf = await asyncio.gather(
        _quarterly(list(REVENUE_CONCEPTS)),
        _quarterly("EarningsPerShareDiluted", None, "USD/shares"),
        _quarterly("GrossProfit"),
        _quarterly("OperatingIncomeLoss"),
        _quarterly("PaymentsToAcquirePropertyPlantAndEquipment", "CapitalExpenditures"),
        _quarterly("NetCashProvidedByUsedInOperatingActivities"),
    )
    # Every metric must describe the same quarter as revenue (or EPS).
    quarter_end = (x_rev or {}).get("end") or (x_eps or {}).get("end")

    def _same(fact):
        return fact if fact and (quarter_end is None or fact["end"] == quarter_end) else None

    x_eps, x_gp, x_oi, x_capex, x_ocf = _same(x_eps), _same(x_gp), _same(x_oi), _same(x_capex), _same(x_ocf)
    # Only the quarter the release reports applies: a period that ended within 120 days (the 10-Q lag window) before
    # the release was filed; from today only when the release date is unknown (2.26.4, F51).
    period_end = (x_rev or {}).get("end") or (x_eps or {}).get("end")
    if not _xbrl_quarter_in_window(period_end, release_filing_date, 120 * _DAY_S):
        return []

    def _ev(fact: dict) -> dict:
        derived = fact["method"] == "YTD_DIFFERENCE"
        return {
            "url": sec_company_concept_url(cik_padded, fact['concept']),
            "sourceType": "sec_xbrl_10k" if fact["form"].startswith("10-K") else "sec_xbrl_10q",
            "publishedAt": None,
            "retrievedAt": retrieved_at,
            "excerpt": (f"XBRL {fact['concept']} quarter {fact['start']} to {fact['end']}, derived as the {fact['form']} year-to-date value less the prior year-to-date value"
                        if derived else f"XBRL {fact['concept']} quarter {fact['start']} to {fact['end']}"),
        }

    def _q(fact: dict) -> dict:
        return {"periodStart": fact["start"], "periodEnd": fact["end"], "derivation": fact["method"]}

    out: list[tuple[str, dict]] = []
    if x_rev:
        out.append(("revenue", {"value": x_rev["value"], "unit": "USD", "rawValue": None, "confidence": "HIGH", **_q(x_rev), "evidence": _ev(x_rev)}))
    if x_eps:
        out.append(("epsDiluted", {"value": x_eps["value"], "unit": "USD/share", "rawValue": None, "confidence": "HIGH", **_q(x_eps), "evidence": _ev(x_eps)}))
    if x_gp and x_rev and x_rev["value"] != 0:
        ratio = x_gp["value"] / x_rev["value"]
        out.append(("grossMargin", {"valueRatio": float(f"{ratio:.6f}"), "valuePct": float(f"{ratio * 100:.2f}"), "rawValue": None, "confidence": "HIGH", **_q(x_gp), "evidence": _ev(x_gp)}))
    if x_oi:
        out.append(("operatingIncome", {"value": x_oi["value"], "unit": "USD", "rawValue": None, "confidence": "HIGH", **_q(x_oi), "evidence": _ev(x_oi)}))
    if x_capex:
        out.append(("capex", {"value": abs(x_capex["value"]), "unit": "USD", "rawValue": None, "confidence": "HIGH", **_q(x_capex), "evidence": _ev(x_capex)}))
    if x_ocf and x_capex:
        out.append(("freeCashFlow", {"value": x_ocf["value"] - abs(x_capex["value"]), "unit": "USD", "rawValue": None, "confidence": "HIGH", **_q(x_ocf), "evidence": _ev(x_ocf)}))
    return out


@yfinance_server.tool(
    name="extract_earnings_metrics",
    description="Extract reported earnings metrics from public earnings sources. EX-99 prose or unscoped iXBRL values remain non-decision-grade until their period is structurally matched.",
)
async def extract_earnings_metrics(
    ticker: str,
    period: str = "latest",
    source_preference: list[str] | None = None,
) -> str:
    _ = source_preference or ["sec_8k", "company_ir", "10-q", "yahoo"]
    release = await _resolve_latest_earnings_release(ticker)
    default_metric = lambda unit: {  # noqa: E731
        "value": None,
        "unit": unit,
        "confidence": "NOT_DISCLOSED",
        "evidence": None,
    }
    metrics: dict = {
        "revenue": default_metric("USD"),
        "epsDiluted": default_metric("USD/share"),
        "grossMargin": {
            "valueRatio": None,
            "valuePct": None,
            "rawValue": None,
            "confidence": "NOT_DISCLOSED",
            "evidence": None,
        },
        "operatingIncome": default_metric("USD"),
        "freeCashFlow": default_metric("USD"),
        "capex": default_metric("USD"),
    }
    evidence_items: list[dict] = []
    warnings: list[dict] = []
    sources = release.get("sources") if isinstance(release.get("sources"), list) else []
    src = sources[0] if sources and isinstance(sources[0], dict) else {}
    # The document whose text is read: the EX-99.1 exhibit when the 8-K has one (F59, the Worker's content resolution).
    content = await _resolve_earnings_content_source(src)
    src_url = content["url"]
    src_type = content["sourceType"] if src.get("sourceType") else "yahoo"
    # The top-level source names the release's own source (sec_8k), as the Worker's does; the evidence names the
    # document read (sec_8k_ex991 for the exhibit). 3.10.0.
    release_source_type = str(src.get("sourceType") or "") or "yahoo"
    src_published = _to_iso_utc_ms(src.get("filingDate") or src.get("publishedAt"))
    retrieved_at = _utc_now_iso()
    period_info = _extract_earnings_period_from_text("")

    # Tier 1, as in the Worker: confirmed 10-Q/10-K XBRL quarter facts (2.25.5, F29). The release text below is read
    # only when no XBRL quarter applies.
    cik_padded = str(src.get("cikPadded") or "") or (await _edgar_client._resolve_cik_for_ticker(ticker)) or ""
    xbrl_metrics = await _xbrl_quarter_metrics(ticker, cik_padded, str(src.get("filingDate") or ""), retrieved_at) if cik_padded else []
    for key, value in xbrl_metrics:
        metrics[key] = value
        evidence_items.append(value["evidence"])

    if src_url and src_url.startswith(SEC_ARCHIVES_PREFIX):
        # An exhibit index that was not read leaves the release unread, not the 8-K wrapper read in its place (4.0.2, F88).
        index_failed = bool(content.get("indexFailed"))
        html = None if index_failed else await _edgar_get_html(src_url, max_bytes=5_000_000)
        text = _strip_html_blocks(_sanitize_sec_html(html or ""))
        period_info = _extract_earnings_period_from_text(text)
        if not html and not xbrl_metrics and (index_failed or _edgar_html_read_failed(src_url)):
            warnings.append(_release_text_unread_warning(src_url))
    if not xbrl_metrics and src_url.startswith(SEC_ARCHIVES_PREFIX):
        hits = {key: _extract_release_text_metric(text, key) for key in ("revenue", "epsDiluted", "grossMargin", "operatingIncome", "freeCashFlow", "capex")}

        def _ev(excerpt: str | None) -> dict | None:
            if not excerpt:
                return None
            return {
                "url": src_url,
                "sourceType": src_type,
                "publishedAt": src_published,
                "retrievedAt": retrieved_at,
                "excerpt": excerpt,
            }

        def _text_metric(value: dict, excerpt: str | None) -> dict:
            return {
                **value,
                "evidence": _ev(excerpt),
                "confidence": "LOW",
                "extractionMethod": "EX99_TEXT_CONTEXT",
                "periodMatch": bool(period_info["period"]),
            }

        for key in ("revenue", "operatingIncome", "freeCashFlow", "capex"):
            hit = hits[key]
            if hit["value"] is not None:
                metrics[key] = _text_metric({"value": hit["value"], "unit": "USD", "rawValue": hit["rawValue"], "scaleBasis": hit["scaleBasis"]}, hit["excerpt"])
        eps = hits["epsDiluted"]
        if eps["value"] is not None:
            metrics["epsDiluted"] = _text_metric({"value": eps["value"], "unit": "USD/share", "rawValue": eps["rawValue"]}, eps["excerpt"])
        gm = hits["grossMargin"]
        if gm["value"] is not None:
            gm_pct = gm["value"]
            metrics["grossMargin"] = _text_metric({"valueRatio": float(f"{gm_pct / 100:.6f}"), "valuePct": gm_pct, "rawValue": gm["rawValue"]}, gm["excerpt"])
        for key in ("revenue", "epsDiluted", "grossMargin", "operatingIncome", "freeCashFlow", "capex"):
            ev = metrics[key].get("evidence") if isinstance(metrics[key], dict) else None
            conf = str(metrics[key].get("confidence") or "")
            if conf in {"HIGH", "LOW"} and isinstance(ev, dict):
                evidence_items.append(ev)
        if any(str((metrics[k] or {}).get("confidence")) == "LOW" for k in metrics):
            warnings.append({
                "code": "TEXT_METRIC_VERIFY_REQUIRED",
                "message": "EX-99 prose extraction is contextual but not decision-grade without a structured period-matched table or XBRL fact.",
            })
    elif not xbrl_metrics:
        warnings.append({"code": "PUBLIC_RELEASE_NOT_FOUND", "message": "No SEC 8-K earnings release source available"})

    overall_conf = "NOT_DISCLOSED"
    if any(str((metrics[k] or {}).get("confidence")) == "HIGH" for k in ("revenue", "epsDiluted", "grossMargin", "operatingIncome", "freeCashFlow", "capex")):
        overall_conf = "HIGH"
    elif any(str((metrics[k] or {}).get("confidence")) == "LOW" for k in ("revenue", "epsDiluted", "grossMargin", "operatingIncome", "freeCashFlow", "capex")):
        overall_conf = "LOW"
    elif release.get("confidence") in {"MEDIUM", "LOW"}:
        overall_conf = str(release.get("confidence"))

    return _wrap_envelope_v2("extract_earnings_metrics", {
        "ticker": ticker.upper(),
        "eventType": "earnings_release",
        "period": period_info["period"] or release.get("period") or period,
        "periodStatus": period_info["periodStatus"],
        "periodEvidence": period_info["periodEvidence"],
        "reportedAt": release.get("reportedAt"),
        "source": release_source_type,
        "metrics": metrics,
        "evidence": evidence_items,
        "confidence": overall_conf,
    }, warnings=warnings)
@yfinance_server.tool(
    name="extract_guidance",
    description="Extract company-provided guidance ranges from the resolved official SEC earnings exhibit, including 'between X and Y' wording.",
)
async def extract_guidance(ticker: str, period: str = "latest") -> str:
    release = await _resolve_latest_earnings_release(ticker)
    base = {
        "revenue": {"status": "NOT_DISCLOSED", "low": None, "high": None, "midpoint": None, "unit": "USD", "evidence": []},
        "grossMargin": {"status": "NOT_DISCLOSED", "lowPct": None, "highPct": None, "midpointPct": None, "evidence": []},
        "eps": {"status": "NOT_DISCLOSED", "low": None, "high": None, "midpoint": None, "unit": "USD/share", "evidence": []},
    }
    sources = release.get("sources") if isinstance(release.get("sources"), list) else []
    src = sources[0] if sources and isinstance(sources[0], dict) else {}
    content = await _resolve_earnings_content_source(src)
    src_url = content["url"]

    # A release that was not found or not read is not a company that gave no guidance (2.5.2).
    def not_read(code: str, message: str, retryable: bool) -> str:
        for key in ("revenue", "grossMargin", "eps"):
            base[key]["status"] = "NOT_READ"
        return _wrap_envelope_v2("extract_guidance", {
            "ticker": ticker.upper(), "period": release.get("period") or period, "status": code, "code": code, "retryable": retryable,
            "sourceUrl": src_url or None, "guidance": base, "confidence": "NOT_DECISION_GRADE",
            "warnings": [{"code": code, "message": message, "severity": "warning"}],
        })

    if not src_url.startswith(SEC_ARCHIVES_PREFIX):
        return not_read("RELEASE_NOT_RESOLVED", "No SEC earnings release was resolved, so guidance was not read.", False)
    try:
        html = None if content.get("indexFailed") else await _edgar_get_html(src_url, max_bytes=5_000_000)
    except Exception:  # noqa: BLE001 - reported as unread, never as undisclosed
        html = None
    if not html:
        return not_read("RELEASE_TEXT_NOT_AVAILABLE", f"The earnings release {src_url} could not be read from SEC; retry.", True)
    text = _strip_html_blocks(_sanitize_sec_html(html))
    # "revenue guidance of $X to $Y" and "expects revenue between $X and $Y" (yfmcp/extraction_rules.py).
    from yfmcp.guidance_history import parse_amount as _parse_amount
    from yfmcp.guidance_history import period_for_excerpt as _period_for_excerpt
    from yfmcp.guidance_history import unit_of as _unit_of

    def _period_label(at: int, n: int) -> str | None:
        return None if at < 0 else _period_for_excerpt(text, at, n).get("label")

    patterns = _er.guidance_ranges(text, _period_label)

    def _target(excerpt: str) -> str | None:
        # The period each range targets, from its own sentence or the heading above it (2.5.10).
        return _period_label(text.find(excerpt), len(excerpt))

    def _plain(t: str) -> float | None:
        try:
            return float(t)
        except (TypeError, ValueError):
            return None

    def _alternates(r: dict, parse, low_key: str, high_key: str) -> list[dict]:
        # The same metric on another basis ("GAAP ...; non-GAAP ..."), each with its own excerpt (2.5.9).
        return [{"basis": a["basis"], "statedAs": a["statedAs"], "targetPeriod": _target(a["excerpt"]), low_key: parse(a["low"]), high_key: parse(a["high"]),
                 "excerpt": _compact_excerpt(a["excerpt"])}
                for a in r.get("alternates") or []]

    def _amounts(r: dict) -> dict:
        # An end without a unit takes the other end's ("$2.0 to $2.4 billion"), as get_guidance_history reads it (2.5.20).
        fallback = _unit_of(r["high"]) or _unit_of(r["low"])
        return {"low": _parse_amount(r["low"], fallback)["value"], "high": _parse_amount(r["high"], fallback)["value"]}

    if patterns["revenue"]:
        lo, hi = _amounts(patterns["revenue"]).values()
        if lo is not None and hi is not None:
            base["revenue"] = {
                "status": "FOUND",
                "basis": patterns["revenue"]["basis"],
                "statedAs": patterns["revenue"]["statedAs"],
                "targetPeriod": _target(patterns["revenue"]["excerpt"]),
                "alternates": [{"basis": a["basis"], "statedAs": a["statedAs"], "targetPeriod": _target(a["excerpt"]), **_amounts(a),
                                "excerpt": _compact_excerpt(a["excerpt"])} for a in patterns["revenue"].get("alternates") or []],
                "low": lo,
                "high": hi,
                "midpoint": (lo + hi) / 2.0,
                "unit": "USD",
                "evidence": [{"url": src_url, "sourceType": content["sourceType"], "publishedAt": _to_iso_utc_ms(src.get("filingDate")), "retrievedAt": _utc_now_iso(), "excerpt": _compact_excerpt(patterns["revenue"]["excerpt"])}],
            }
    if patterns["grossMargin"]:
        lo = float(patterns["grossMargin"]["low"])
        hi = float(patterns["grossMargin"]["high"])
        base["grossMargin"] = {
            "status": "FOUND",
            "basis": patterns["grossMargin"]["basis"],
            "statedAs": patterns["grossMargin"]["statedAs"],
            "targetPeriod": _target(patterns["grossMargin"]["excerpt"]),
            "alternates": _alternates(patterns["grossMargin"], _plain, "lowPct", "highPct"),
            "lowPct": lo,
            "highPct": hi,
            "midpointPct": (lo + hi) / 2.0,
            "evidence": [{"url": src_url, "sourceType": content["sourceType"], "publishedAt": _to_iso_utc_ms(src.get("filingDate")), "retrievedAt": _utc_now_iso(), "excerpt": _compact_excerpt(patterns["grossMargin"]["excerpt"])}],
        }
    if patterns["eps"]:
        lo = float(patterns["eps"]["low"])
        hi = float(patterns["eps"]["high"])
        base["eps"] = {
            "status": "FOUND",
            "basis": patterns["eps"]["basis"],
            "statedAs": patterns["eps"]["statedAs"],
            "targetPeriod": _target(patterns["eps"]["excerpt"]),
            "alternates": _alternates(patterns["eps"], _plain, "low", "high"),
            "low": lo,
            "high": hi,
            "midpoint": (lo + hi) / 2.0,
            "unit": "USD/share",
            "evidence": [{"url": src_url, "sourceType": content["sourceType"], "publishedAt": _to_iso_utc_ms(src.get("filingDate")), "retrievedAt": _utc_now_iso(), "excerpt": _compact_excerpt(patterns["eps"]["excerpt"])}],
        }
    found = any(base[k]["status"] == "FOUND" for k in ("revenue", "grossMargin", "eps"))
    return _wrap_envelope_v2("extract_guidance", {
        "ticker": ticker.upper(),
        "period": release.get("period") or period,
        "status": "FOUND" if found else "NOT_DISCLOSED",
        "sourceUrl": src_url,
        "guidance": base,
        "confidence": "HIGH" if found else "NOT_DISCLOSED",
    })


@yfinance_server.tool(
    name="extract_management_commentary",
    description="Extract neutral, topic-specific management commentary snippets from public earnings release sources.",
)
async def extract_management_commentary(ticker: str, period: str = "latest", topics: list[str] | None = None) -> str:
    topic_list = [str(t).strip() for t in (topics or []) if str(t).strip()]
    release = await _resolve_latest_earnings_release(ticker)
    sources = release.get("sources") if isinstance(release.get("sources"), list) else []
    src = sources[0] if sources and isinstance(sources[0], dict) else {}
    content = await _resolve_earnings_content_source(src)
    src_url = content["url"]
    text = ""
    warnings: list[dict] = []
    if src_url.startswith(SEC_ARCHIVES_PREFIX) and content.get("indexFailed"):
        # The exhibit index was not read: the 8-K wrapper is not the release (4.0.2, F88).
        warnings.append(_release_text_unread_warning(src_url))
    elif src_url.startswith(SEC_ARCHIVES_PREFIX):
        html = await _edgar_get_html(src_url, max_bytes=5_000_000)
        text = _strip_html_blocks(_sanitize_sec_html(html or ""))
        # A failed read is not a 404 or an empty page: only the failure is reported (3.9.0).
        if not html and _edgar_html_read_failed(src_url):
            warnings.append(_release_text_unread_warning(src_url))
    elif src_url:
        public_html = _fetch_public_html(src_url)
        text = _strip_html_blocks(_sanitize_sec_html(public_html or ""))
        if public_html is None:
            warnings.append(_release_text_unread_warning(src_url, "public"))
    out_topics: list[dict] = []
    for topic in topic_list:
        hit = _sentence_for_topic(text, topic) if text else None
        if hit:
            excerpt = hit["excerpt"]
            source_type = content["sourceType"]
            out_topics.append({
                "topic": topic,
                "status": "FOUND",
                "summary": excerpt,
                "matchedTerms": hit["matchedTerms"],
                "evidence": [{
                    "sourceType": source_type,
                    "url": src_url,
                    "publishedAt": _to_iso_utc_ms(src.get("filingDate") or src.get("publishedAt")),
                    "retrievedAt": _utc_now_iso(),
                    "excerpt": excerpt[:240],
                    "matchedTerms": hit["matchedTerms"],
                }],
                # An SEC 8-K source, the filing or its EX-99.1 exhibit, is HIGH, as in the Worker (2.26.5, F55).
                "confidence": "HIGH" if source_type.startswith("sec_8k") else "MEDIUM",
            })
        else:
            out_topics.append({
                "topic": topic,
                "status": "NOT_FOUND",
                "summary": "",
                "evidence": [],
                "confidence": "LOW",
            })
    return _wrap_envelope_v2("extract_management_commentary", {"ticker": ticker.upper(), "period": release.get("period") or period, "topics": out_topics, "warnings": warnings})


@yfinance_server.tool(
    name="compare_earnings_actual_vs_estimate",
    description="Compare official-release actuals with Yahoo's historical estimate row. The official fiscal label remains period/reportedPeriod; estimatePeriod and reportedDate identify the Yahoo row; releaseDate is the earnings release date. Read periodAlignmentStatus before using cross-source revenue comparisons. Returns epsDelta and omits percentage surprise for near-zero estimates.",
)
async def compare_earnings_actual_vs_estimate(ticker: str, period: str = "latest") -> str:
    raw_metrics = _safe_json_loads(await extract_earnings_metrics(ticker=ticker, period=period))
    # extract_earnings_metrics now returns Envelope V2; unwrap data
    metrics = raw_metrics.get("data") if isinstance(raw_metrics.get("data"), dict) else raw_metrics
    ea = _safe_json_loads(await _fundamentals.get_earnings_analysis(ticker=ticker))

    def _num(v: object) -> float | None:
        if v is None:
            return None
        try:
            if pd.isna(v):
                return None
        except Exception:
            pass
        try:
            return float(v)
        except Exception:
            return None

    def _row_period(row: dict | None) -> str | None:
        if not row:
            return None
        for key in ("reportedPeriod", "period", "quarter", "index"):
            val = row.get(key)
            if val is not None and str(val).strip():
                return str(val)
        return None

    def _row_date(row: dict | None) -> str | None:
        if not row:
            return None
        for key in ("reportedDate", "quarter", "date", "earningsDate", "index"):
            val = row.get(key)
            if val is None:
                continue
            if isinstance(val, (int, float)):
                ts = float(val)
                if ts > 1_000_000_000_000:
                    ts /= 1000.0
                try:
                    return datetime.datetime.fromtimestamp(ts, tz=datetime.UTC).date().isoformat()
                except Exception:
                    continue
            parsed = pd.to_datetime(val, utc=True, errors="coerce")
            if not pd.isna(parsed):
                return parsed.date().isoformat()
            text = str(val).strip()
            if text:
                return text
        return None

    hist = ea.get("earningsHistory") if isinstance(ea.get("earningsHistory"), list) else []
    reported_rows = [row for row in hist if isinstance(row, dict) and _num(row.get("epsActual")) is not None]

    def _sort_key(row: dict) -> tuple[int, str]:
        date_text = _row_date(row)
        parsed = pd.to_datetime(date_text, utc=True, errors="coerce") if date_text else pd.NaT
        if pd.isna(parsed):
            return (0, "")
        return (1, parsed.isoformat())

    selected = sorted(reported_rows, key=_sort_key, reverse=True)[0] if reported_rows else None
    source_period = str(metrics.get("period") or "").strip()
    if not source_period or source_period.lower() == "latest":
        source_period = None
    # A Yahoo row named by a date is named by that date alone, YYYY-MM-DD, in both runtimes (3.3.0, Q3i call 5).
    row_label = _row_period(selected)
    estimate_period = row_label[:10] if row_label and _re.match(r"\d{4}-\d{2}-\d{2}", row_label) else row_label
    reported_date = _row_date(selected)
    metric_map = metrics.get("metrics") if isinstance(metrics.get("metrics"), dict) else {}
    revenue_metric = metric_map.get("revenue") if isinstance(metric_map.get("revenue"), dict) else {}
    eps_metric = metric_map.get("epsDiluted") if isinstance(metric_map.get("epsDiluted"), dict) else {}
    metric_period_end = revenue_metric.get("periodEnd") if isinstance(revenue_metric.get("periodEnd"), str) else None
    # A structured quarter matches Yahoo's quarter when their period ends are within a week of each other
    # (52/53-week fiscal calendars end on a weekday), as in the Worker.
    period_ends_match = False
    if metric_period_end and reported_date:
        try:
            gap = abs((datetime.date.fromisoformat(metric_period_end[:10]) - datetime.date.fromisoformat(reported_date[:10])).days)
            period_ends_match = gap <= 7
        except ValueError:
            period_ends_match = False
    if source_period and estimate_period:
        if source_period == estimate_period or period_ends_match:
            period_alignment_status = "MATCHED"
        elif _re.match(r"\d{4}-\d{2}-\d{2}", estimate_period):
            period_alignment_status = "UNVERIFIED"
        else:
            period_alignment_status = "MISMATCH"
    else:
        period_alignment_status = "MATCHED" if period_ends_match else "INCOMPLETE"

    actual_rev = revenue_metric.get("value") if revenue_metric else None
    # Surprise actuals follow source policy R3 (3.3.0): the official release figure first, as revenue already does;
    # Yahoo's epsActual only when the release has none, labelled yahoo and LOW.
    eps_value = eps_metric.get("value")
    release_eps = float(eps_value) if isinstance(eps_value, (int, float)) and not isinstance(eps_value, bool) and math.isfinite(eps_value) else None
    eps_from_release = release_eps is not None
    actual_eps = release_eps if eps_from_release else (_num(selected.get("epsActual")) if selected else None)
    eps_est = _num(selected.get("epsEstimate")) if selected else None

    revenue_est = None
    rev_est_arr = ea.get("revenueEstimate") if isinstance(ea.get("revenueEstimate"), list) else []
    for row in rev_est_arr:
        if not isinstance(row, dict):
            continue
        row_period = str(row.get("period") or row.get("reportedPeriod") or "")
        row_date = _row_date(row)
        if (
            (estimate_period and row_period == estimate_period)
            or (reported_date and row_date == reported_date)
        ):
            revenue_est = _num(row.get("avg"))
            break
    # While the Yahoo row is identified only by its date, its revenue estimate is withheld, as the revenue surprise is (3.3.0, call 5).
    if period_alignment_status == "UNVERIFIED":
        revenue_est = None

    warnings: list[dict] = []
    result = {
        "ticker": ticker.upper(),
        "period": source_period or estimate_period or period,
        "reportedPeriod": source_period or estimate_period,
        "reportedDate": reported_date,
        "releaseDate": str(metrics.get("reportedAt"))[:10] if metrics.get("reportedAt") else None,
        "quarterEnd": metric_period_end or reported_date,
        "releasePublishedAt": metrics.get("reportedAt"),
        "estimatePeriod": estimate_period,
        "periodAlignmentStatus": period_alignment_status,
        "actual": {
            "revenue": {
                **revenue_metric,
                "value": actual_rev,
                "unit": "USD",
                "period": source_period or metric_period_end,
                "decisionGrade": revenue_metric.get("decisionGrade") is True,
            },
            # The release figure keeps its own source and confidence; a Yahoo fallback is rated by its source, LOW (2.26.4, F22).
            "eps": (
                {**eps_metric, "value": release_eps, "unit": "USD/share", "period": source_period or metric_period_end,
                 "decisionGrade": eps_metric.get("decisionGrade") is True}
                if eps_from_release
                else {"value": actual_eps, "unit": "USD/share", "source": "yahoo", "period": estimate_period or reported_date, "decisionGrade": False, "confidence": "LOW"}
            ),
        },
        "estimate": {
            "revenue": {"value": revenue_est, "unit": "USD", "source": "yahoo", "period": estimate_period or reported_date, "decisionGrade": False, "confidence": "LOW"},
            "eps": {"value": eps_est, "unit": "USD/share", "source": "yahoo", "period": estimate_period or reported_date, "decisionGrade": False, "confidence": "LOW"},
        },
        "surprise": {
            "revenueSurprisePct": None,
            "epsSurprisePct": None,
        },
        "confidence": "NOT_DISCLOSED",
    }

    if selected is None:
        warnings.append({
            "code": "NO_REPORTED_QUARTER",
            "message": "Yahoo earningsHistory did not include a quarter with non-null actual EPS.",
        })
        return _wrap_envelope_v2("compare_earnings_actual_vs_estimate", result, warnings=warnings)

    # A release EPS is compared only with the estimate of the same quarter; Yahoo's own actual and estimate share a row.
    eps_comparable = not eps_from_release or period_alignment_status == "MATCHED"
    if (source_period or eps_from_release) and period_alignment_status != "MATCHED":
        omitted = "cross-source revenue and EPS surprise are omitted" if eps_from_release else "cross-source revenue surprise is omitted"
        if period_alignment_status == "MISMATCH":
            message = f"The official-release period differs from the selected Yahoo estimate period; {omitted}."
        elif period_alignment_status == "UNVERIFIED":
            message = f"Yahoo identifies the selected estimate row by date rather than the official fiscal-period label; {omitted} unless the periods can be matched."
        else:
            message = f"The official-release period could not be matched to the selected Yahoo estimate row; {omitted}."
        warnings.append({
            "code": "PERIOD_ALIGNMENT_MISMATCH" if period_alignment_status == "MISMATCH" else "PERIOD_ALIGNMENT_UNVERIFIED",
            "message": message,
        })

    if period_alignment_status == "MATCHED" and actual_rev is not None and revenue_est not in (None, 0):
        try:
            result["surprise"]["revenueSurprisePct"] = _round_half_away_from_zero(((float(actual_rev) - float(revenue_est)) / abs(float(revenue_est))) * 100, 2)
        except Exception:
            result["surprise"]["revenueSurprisePct"] = None
    elif actual_rev is not None and period_alignment_status == "MATCHED":
        warnings.append({
            "code": "REVENUE_ESTIMATE_UNAVAILABLE",
            "message": "No Yahoo revenue estimate was available for the selected reported quarter.",
        })

    if not eps_comparable:
        return _wrap_envelope_v2("compare_earnings_actual_vs_estimate", result, warnings=warnings)
    # An estimate of exactly 0 takes the near-zero rule below and still gives epsDelta (3.3.0, BR-ERN-031).
    if actual_eps is None or eps_est is None:
        warnings.append({
            "code": "EPS_ESTIMATE_UNAVAILABLE",
            "message": "No Yahoo EPS estimate was available for the selected reported quarter.",
        })
        return _wrap_envelope_v2("compare_earnings_actual_vs_estimate", result, warnings=warnings)

    eps_delta = float(actual_eps) - float(eps_est)
    result["surprise"]["epsDelta"] = _round_half_away_from_zero(eps_delta, 4)
    if abs(float(eps_est)) < 0.02:
        warnings.append({
            "code": "EPS_NEAR_ZERO_ESTIMATE_BASE",
            "message": "EPS percentage surprise is omitted because the absolute estimate is below $0.02 per share; use epsDelta instead.",
        })
        result["confidence"] = "MEDIUM"
        return _wrap_envelope_v2("compare_earnings_actual_vs_estimate", result, warnings=warnings)

    try:
        result["surprise"]["epsSurprisePct"] = _round_half_away_from_zero((eps_delta / abs(float(eps_est))) * 100, 2)
    except Exception:
        return _wrap_envelope_v2("compare_earnings_actual_vs_estimate", result, warnings=warnings)
    result["confidence"] = "HIGH" if result["surprise"]["revenueSurprisePct"] is not None else "MEDIUM"
    return _wrap_envelope_v2("compare_earnings_actual_vs_estimate", result, warnings=warnings)


# ---------------------------------------------------------------------------
# Phase 5B: Earnings Call Transcript & SEC Exhibit Tools
# ---------------------------------------------------------------------------


def _exhibit_accession_not_found(tool: str, ticker: str, accession_number: str) -> str:
    """The Worker's accessionNotFoundEnvelope(accessionNotFoundError(..., recentOnly=false)): the filing index is 404."""
    return json.dumps({"ok": False, "error": {
        "code": ErrorCode.ACCESSION_NOT_FOUND,
        "message": f"Accession {accession_number} was not found in {ticker.upper()}'s SEC filings.",
        "requestedAccession": accession_number,
        "retryable": False,
    }})


@yfinance_server.tool(
    name="list_sec_filing_exhibits",
    description="List all exhibits/documents attached to a specific SEC filing by accession number.",
)
async def list_sec_filing_exhibits(ticker: str, accessionNumber: str) -> str:
    err = _validate_ticker(ticker)
    if err:
        return _wrap_envelope_v2("list_sec_filing_exhibits", None, error=err, error_code=ErrorCode.INPUT_VALIDATION_ERROR)
    if not accessionNumber or not accessionNumber.strip():
        return _wrap_envelope_v2("list_sec_filing_exhibits", None, error="accessionNumber is required.", error_code=ErrorCode.INPUT_VALIDATION_ERROR)

    # The issuer's CIK comes from the ticker; an accession prefix names the filer
    # agent (0001193125 is Donnelley), so it is only a fallback.
    cik_padded, _ = await _get_submissions_for_ticker(ticker)
    cik = int(cik_padded) if cik_padded else None
    if not cik:
        cik = _edgar_cik_from_accession(accessionNumber)
    if not cik:
        unavailable = _sec._lookup_unavailable_message(ticker)
        if unavailable:
            return _wrap_envelope_v2("list_sec_filing_exhibits", None, error=unavailable, error_code=ErrorCode.PROVIDER_ERROR,
                                     meta_extra={"error_extra": {"retryable": True}})
        return _wrap_envelope_v2("list_sec_filing_exhibits", None, error=f"Could not resolve CIK for ticker '{ticker}'.", error_code=ErrorCode.TICKER_NOT_FOUND)

    index_url, _ = _edgar_build_filing_urls(cik, accessionNumber, None)
    exhibits, not_found = await _edgar_read_exhibit_index(index_url)
    if not exhibits and not not_found and _edgar_html_read_failed(index_url):
        return _wrap_envelope_v2("list_sec_filing_exhibits", None, error="SEC filing index could not be read; retry.", error_code=ErrorCode.PROVIDER_ERROR,
                                 meta_extra={"error_extra": {"retryable": True}})
    # SEC has no filing index for (CIK, accession): the accession is not that company's filing, never an empty
    # exhibit list. Older accessions outside the recent-filings list still read (2.15.0, R4-ACC-EXHIBITS).
    if not_found:
        return _exhibit_accession_not_found("list_sec_filing_exhibits", ticker, accessionNumber)
    return _wrap_envelope_v2("list_sec_filing_exhibits", {
        "ticker": ticker.upper(),
        "accessionNumber": accessionNumber,
        "indexUrl": index_url,
        "exhibits": exhibits,
    })


@yfinance_server.tool(
    name="get_sec_filing_exhibit_content",
    description="Fetch and return the text content of a specific exhibit from an SEC filing. Supports topic-based paragraph filtering to reduce token usage.",
)
async def get_sec_filing_exhibit_content(ticker: str, accessionNumber: str, fileName: str, topics: list[str] | None = None) -> str:
    err = _validate_ticker(ticker)
    if err:
        return _wrap_envelope_v2("get_sec_filing_exhibit_content", None, error=err, error_code=ErrorCode.INPUT_VALIDATION_ERROR)
    if not accessionNumber or not accessionNumber.strip():
        return _wrap_envelope_v2("get_sec_filing_exhibit_content", None, error="accessionNumber is required.", error_code=ErrorCode.INPUT_VALIDATION_ERROR)
    if not fileName or not fileName.strip():
        return _wrap_envelope_v2("get_sec_filing_exhibit_content", None, error="fileName is required.", error_code=ErrorCode.INPUT_VALIDATION_ERROR)

    cik_padded, _ = await _get_submissions_for_ticker(ticker)
    cik = int(cik_padded) if cik_padded else None
    if not cik:
        cik = _edgar_cik_from_accession(accessionNumber)
    if not cik:
        unavailable = _sec._lookup_unavailable_message(ticker)
        if unavailable:
            return _wrap_envelope_v2("get_sec_filing_exhibit_content", None, error=unavailable, error_code=ErrorCode.PROVIDER_ERROR,
                                     meta_extra={"error_extra": {"retryable": True}})
        return _wrap_envelope_v2("get_sec_filing_exhibit_content", None, error=f"Could not resolve CIK for ticker '{ticker}'.", error_code=ErrorCode.TICKER_NOT_FOUND)

    accession_nodash = accessionNumber.replace("-", "")
    doc_url = sec_archive_document_url(cik, accession_nodash, fileName)
    html = await _edgar_get_html(doc_url, max_bytes=5_000_000)
    if not html:
        # No filing index for (CIK, accession): the accession is not that company's filing (2.15.0, R4-ACC-EXHIBITS).
        _, index_not_found = await _edgar_read_exhibit_index(_edgar_build_filing_urls(cik, accessionNumber, None)[0])
        if index_not_found:
            return _exhibit_accession_not_found("get_sec_filing_exhibit_content", ticker, accessionNumber)
        return _wrap_envelope_v2("get_sec_filing_exhibit_content", None, error=f"Could not fetch exhibit '{fileName}'.", error_code="FETCH_ERROR")

    clean_text = _strip_html_tags(_sanitize_sec_html(html))

    warnings: list[dict] = []
    if topics:
        filtered = _filter_paragraphs_by_topics(clean_text, topics)
        if not filtered:
            warnings.append({"code": "NO_TOPIC_MATCHES", "message": f"No paragraphs matched the provided topics: {topics}"})
        return _wrap_envelope_v2("get_sec_filing_exhibit_content", {
            "ticker": ticker.upper(),
            "accessionNumber": accessionNumber,
            "fileName": fileName,
            "documentUrl": doc_url,
            "filteredByTopics": topics,
            "matchedParagraphs": filtered,
            "totalTextLength": len(clean_text),
        }, warnings=warnings)

    # No topics: return full text truncated at safe threshold
    max_chars = 50_000
    truncated = len(clean_text) > max_chars
    if truncated:
        warnings.append({"code": "TEXT_TRUNCATED", "message": f"Text truncated from {len(clean_text)} to {max_chars} characters."})
    return _wrap_envelope_v2("get_sec_filing_exhibit_content", {
        "ticker": ticker.upper(),
        "accessionNumber": accessionNumber,
        "fileName": fileName,
        "documentUrl": doc_url,
        "filteredByTopics": None,
        "text": clean_text[:max_chars],
        "totalTextLength": len(clean_text),
        "truncated": truncated,
    }, warnings=warnings)


def _public_transcript_payload(url: str, clean_text: str, topics: list[str] | None, warnings: list[dict]) -> str:
    if topics:
        filtered = _filter_paragraphs_by_topics(clean_text, topics)
        if not filtered:
            warnings.append({"code": "NO_TOPIC_MATCHES", "message": f"No paragraphs matched the provided topics: {topics}"})
        return _wrap_envelope_v2("parse_public_transcript", {
            "url": url,
            "source": "public_url",
            "filteredByTopics": topics,
            "matchedParagraphs": filtered,
            "totalTextLength": len(clean_text),
        }, warnings=warnings)

    max_chars = 50_000
    truncated = len(clean_text) > max_chars
    if truncated:
        warnings.append({"code": "TEXT_TRUNCATED", "message": f"Text truncated from {len(clean_text)} to {max_chars} characters."})
    return _wrap_envelope_v2("parse_public_transcript", {
        "url": url,
        "source": "public_url",
        "filteredByTopics": None,
        "text": clean_text[:max_chars],
        "totalTextLength": len(clean_text),
        "truncated": truncated,
    }, warnings=warnings)


_YAHOO_TRANSCRIPT_URL_RE = _re.compile(r"^https://finance\.yahoo\.com/quote/([^/?#]+)/earnings/[^?#]*-earnings_call-\d+\.html", _re.IGNORECASE)


_YAHOO_TRANSCRIPT_PAGE_PREFIX_RE = _re.compile(r"^https://finance\.yahoo\.com/quote/([^/?#]+)/earnings/", _re.IGNORECASE)


def _yahoo_transcript_url_ticker(url: str) -> str | None:
    """The ticker of a Yahoo earnings-call transcript URL that the transcript parser accepts, else None."""
    match = _YAHOO_TRANSCRIPT_PAGE_PREFIX_RE.match(url or "")
    if not match:
        return None
    try:
        ticker = _urlparse.unquote(match.group(1), errors="strict").upper()
    except UnicodeDecodeError:
        return None
    identity, _ = parse_yahoo_transcript_source_url(ticker, url)
    return ticker if identity else None


def _caller_url_refusal(url: str) -> str | None:
    """Allow-list check for a caller-supplied URL (2.10.0): check_fetch_url plus the caller path rule.

    SEC URLs must be under /Archives/, Yahoo URLs must be transcript pages the parser accepts, and registry
    hosts must sit inside an approved entry's path prefixes. Other allow-listed hosts are never fetched
    for a caller URL.
    """
    ok, reason = _url_policy.check_fetch_url(url)
    if not ok:
        return reason
    kind = _url_policy.allowed_host_kind(url)
    if kind == "sec" and url.startswith(SEC_ARCHIVES_PREFIX):
        return None
    if kind == "yahoo" and _yahoo_transcript_url_ticker(url) is not None:
        return None
    if kind == "registry" and _url_policy.approved_registry_url_allowed(url):
        return None
    return "URL path not allowed"


async def _yahoo_transcript_text_for_url(url: str) -> str | None:
    """Full text of a finance.yahoo.com transcript URL from the structured Yahoo/Quartr transcript.

    Yahoo transcript pages do not render for scripted requests; the Worker
    reads them the same way. None for other URLs or when unavailable.
    """
    match = _YAHOO_TRANSCRIPT_URL_RE.match(url or "")
    if not match:
        return None
    ticker = match.group(1).upper()
    paragraphs: list[str] = []
    cursor: str | None = None
    for _ in range(20):
        raw = json.loads(await get_earnings_call_transcript(ticker, source_url=url, paragraph_limit=50, paragraph_cursor=cursor))
        data = raw.get("data") if isinstance(raw, dict) and "ok" in raw else raw
        if not isinstance(data, dict):
            break
        for row in data.get("paragraphs") or []:
            text = str((row or {}).get("text") or "").strip()
            if text:
                speaker = (row or {}).get("speaker")
                paragraphs.append(f"{speaker}: {text}" if speaker else text)
        pagination = data.get("pagination") if isinstance(data.get("pagination"), dict) else {}
        next_cursor = pagination.get("nextCursor")
        if pagination.get("hasMore") is not True or not next_cursor or next_cursor == cursor:
            break
        cursor = str(next_cursor)
    return "\n\n".join(paragraphs) if paragraphs else None


# raw_text gets the same 5,000,000-character limit as a fetched page (4.0.3, SEC-002); worker/src/earnings.ts mirrors it.
_RAW_TEXT_MAX_CHARS = 5_000_000
_RAW_TEXT_TOO_LONG_MESSAGE = ("raw_text is longer than 5,000,000 characters, the limit for a fetched page. "
                              "Paste the transcript text, or a shorter part of the page.")


@yfinance_server.tool(
    name="parse_public_transcript",
    description="Parse a public transcript from an https URL or caller-supplied raw_text, with optional topic filtering.",
)
async def parse_public_transcript(url: str = "", topics: list[str] | None = None, raw_text: str | None = None) -> str:
    # If raw_text is provided, parse it directly (bypass URL fetching)
    if raw_text and str(raw_text).strip():
        if len(str(raw_text)) > _RAW_TEXT_MAX_CHARS:
            return _wrap_envelope_v2("parse_public_transcript", None, error=_RAW_TEXT_TOO_LONG_MESSAGE,
                                     error_code=ErrorCode.INPUT_VALIDATION_ERROR)
        clean_text = _strip_html_tags(_sanitize_sec_html(str(raw_text)))
        warnings: list[dict] = []
        if topics:
            filtered = _filter_paragraphs_by_topics(clean_text, topics)
            if not filtered:
                warnings.append({"code": "NO_TOPIC_MATCHES", "message": f"No paragraphs matched the provided topics: {topics}"})
            return _wrap_envelope_v2("parse_public_transcript", {
                "url": None,
                "source": "raw_text",
                "filteredByTopics": topics,
                "matchedParagraphs": filtered,
                "totalTextLength": len(clean_text),
            }, warnings=warnings)
        max_chars = 50_000
        truncated = len(clean_text) > max_chars
        if truncated:
            warnings.append({"code": "TEXT_TRUNCATED", "message": f"Text truncated from {len(clean_text)} to {max_chars} characters."})
        return _wrap_envelope_v2("parse_public_transcript", {
            "url": None,
            "source": "raw_text",
            "filteredByTopics": None,
            "text": clean_text[:max_chars],
            "totalTextLength": len(clean_text),
            "truncated": truncated,
        }, warnings=warnings)

    if not url or not url.startswith("https://"):
        return _wrap_envelope_v2("parse_public_transcript", None, error="A valid https:// URL or raw_text is required.", error_code=ErrorCode.INPUT_VALIDATION_ERROR)

    refusal = _caller_url_refusal(url)
    if refusal is not None:
        return _wrap_envelope_v2(
            "parse_public_transcript", None,
            error=(f"url is not on the fetch allow-list ({refusal}). Allowed: SEC Archives, finance.yahoo.com transcript pages, "
                   "and approved company IR pages. Paste the text as raw_text instead."),
            error_code=ErrorCode.INPUT_VALIDATION_ERROR,
        )

    yahoo_text = await _yahoo_transcript_text_for_url(url)
    if yahoo_text is not None:
        return _public_transcript_payload(url, yahoo_text, topics, [])

    loop = asyncio.get_running_loop()

    def _fetch_page() -> tuple[str | None, str | None, int | None]:
        """Fetch page and return (html, error_detail, http_status)."""
        req = _urlrequest.Request(
            url,
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36"},
        )
        try:
            with _url_policy.urlopen(req, timeout=30) as resp:  # noqa: S310
                status_code = resp.getcode()
                raw = resp.read(5_000_000)
            try:
                html = raw.decode("utf-8")
            except UnicodeDecodeError:
                html = raw.decode("latin-1", errors="replace")
            return html, None, status_code
        except _urlerror.HTTPError as e:
            return None, f"HTTP {e.code}: {e.reason}", e.code
        except _urlerror.URLError as e:
            return None, f"URL error: {e.reason}", None
        except TimeoutError:
            return None, "Connection timed out after 30s", None
        except Exception as exc:
            return None, f"Fetch error: {type(exc).__name__}: {exc}", None

    # An SEC page goes through the EDGAR client, with SEC's required User-Agent and the same read (2.26.0, D9).
    fetch = (functools.partial(_edgar_fetch_page_detail, url, 5_000_000, 30)
             if _url_policy.allowed_host_kind(url) == "sec" else _fetch_page)
    html, error_detail, http_status = await loop.run_in_executor(None, _url_policy.in_context(fetch))
    if not html:
        diagnostics: dict = {"url": url}
        if http_status is not None:
            diagnostics["httpStatus"] = http_status
        if error_detail:
            diagnostics["detail"] = error_detail
        # Classify the failure
        error_code = "FETCH_ERROR"
        if http_status == 403:
            error_code = "FETCH_FORBIDDEN"
            diagnostics["hint"] = "Site may block automated requests. Try raw_text parameter instead."
        elif http_status == 429:
            error_code = "FETCH_RATE_LIMITED"
            diagnostics["hint"] = "Rate limited by host. Wait and retry, or use raw_text parameter."
        elif http_status and http_status >= 500:
            error_code = "FETCH_SERVER_ERROR"
        return _wrap_envelope_v2("parse_public_transcript", None,
            error=error_detail or f"Could not fetch URL: {url}",
            error_code=error_code,
            meta_extra={"diagnostics": diagnostics})

    # Detect paywall/robots block
    clean_text = _strip_html_tags(_sanitize_sec_html(html))
    warnings: list[dict] = []
    lower_text = clean_text[:2000].lower()
    if any(kw in lower_text for kw in ("access denied", "robot", "captcha", "subscribe to read", "paywall")):
        warnings.append({
            "code": "POSSIBLE_PAYWALL_OR_BLOCK",
            "message": "Page content suggests a paywall, CAPTCHA, or robot block. Parsed content may be incomplete.",
            "severity": "warning",
        })

    return _public_transcript_payload(url, clean_text, topics, warnings)


def _transcript_attempt(source_type: str, status: str, **extra: object) -> dict:
    attempt = {"sourceType": source_type, "status": status}
    attempt.update({k: v for k, v in extra.items() if v is not None})
    return attempt


# Attempts that read content, or never fetched, keep their status when the budget ran out.
_TRANSCRIPT_BUDGET_UNAFFECTED = {"SUCCESS", "SKIPPED", "INCOMPLETE_TRANSCRIPT"}


def _budget_checked_attempt(attempt: dict, mark: int) -> dict:
    """A transcript source attempt during which the subrequest budget refused a fetch (refusals counted since
    ``mark``, from budget_refusal_count()) reports PROVIDER_BUDGET_EXHAUSTED unless it read content (2.11.0).
    The waterfall runs its sources one after another, so the count since the mark is this source's alone.
    Only ``status`` changes."""
    if _url_policy.budget_refusal_count() <= mark or str(attempt.get("status")) in _TRANSCRIPT_BUDGET_UNAFFECTED:
        return attempt
    return {**attempt, "status": "PROVIDER_BUDGET_EXHAUSTED"}


_SEC_TRANSCRIPT_MARKER_RE = _re.compile(
    r"\b(?:earnings|conference)\s+call\b|\bprepared\s+remarks\b|"
    r"\bquestion(?:s)?[- ]and[- ]answer(?:s)?\b|\bopen\s+the\s+call\s+(?:for|to)\s+questions\b",
    flags=_re.IGNORECASE,
)
_SEC_TRANSCRIPT_SPEAKER_RE = _re.compile(
    r"\b(Operator|[A-Z][A-Za-z.'-]+(?:\s+[A-Z][A-Za-z.'-]+){1,3})"
    r"(?:\s*[-–—]\s*(?:CEO|CFO|COO|President|Analyst|Investor Relations))?\s*:",
)
_SEC_PRESENTATION_RE = _re.compile(
    r"\b(?:investor presentation|presentation slides?|slide\s+\d+)\b",
    flags=_re.IGNORECASE,
)


def _validate_sec_transcript_text(text: str) -> tuple[bool, dict[str, object]]:
    """Require call markers and repeated speaker turns before certifying an exhibit."""
    normalized = _re.sub(r"\s+", " ", text or "").strip()
    speaker_turns = [match.group(1) for match in _SEC_TRANSCRIPT_SPEAKER_RE.finditer(normalized)]
    unique_speakers = {speaker.casefold() for speaker in speaker_turns}
    has_call_marker = bool(_SEC_TRANSCRIPT_MARKER_RE.search(normalized))
    looks_like_presentation = bool(_SEC_PRESENTATION_RE.search(normalized))
    valid = (
        len(normalized) >= 300
        and has_call_marker
        and len(speaker_turns) >= 3
        and len(unique_speakers) >= 2
        and not (looks_like_presentation and len(speaker_turns) < 5)
    )
    return valid, {
        "textLength": len(normalized),
        "callMarkerFound": has_call_marker,
        "speakerTurnCount": len(speaker_turns),
        "distinctSpeakerCount": len(unique_speakers),
        "presentationMarkersFound": looks_like_presentation,
    }


def _is_sec_transcript_candidate(exhibit: dict) -> bool:
    exhibit_type = _re.sub(r"\s+", "", str(exhibit.get("type") or "").upper())
    description = str(exhibit.get("description") or "").upper()
    return bool(
        _re.match(r"^EX-99\.0?[23]\b", exhibit_type)
        or any(keyword in description for keyword in ("TRANSCRIPT", "CONFERENCE CALL", "PROCEEDINGS", "EARNINGS CALL"))
    )


def _metadata_epoch_iso(value: object) -> str | None:
    """The Worker's metadataEpochIso: ``new Date(seconds * 1000).toISOString()``."""
    try:
        numeric = float(value)  # type: ignore[arg-type]
        return yahoo_iso(numeric) if math.isfinite(numeric) else None
    except (TypeError, ValueError, OSError, OverflowError):
        return None


def _yahoo_transcript_content_sha256(
    ticker: str,
    event_id: str | None,
    fiscal_period: str | None,
    fiscal_year: int | None,
    speakers: list[dict[str, object]],
    paragraphs: list[dict[str, object]],
) -> str:
    """Hash a cross-runtime canonical projection of transcript identity and text."""

    def text_or_none(value: object) -> str | None:
        if value in (None, ""):
            return None
        return str(value)

    document = {
        "contract": "CANONICAL_TRANSCRIPT_TEXT_V1",
        "ticker": ticker.upper(),
        "eventId": text_or_none(event_id),
        "fiscalPeriod": text_or_none(fiscal_period),
        "fiscalYear": text_or_none(fiscal_year),
        "speakers": [
            {
                "speakerId": text_or_none(speaker.get("speakerId")),
                "name": text_or_none(speaker.get("name")),
                "role": text_or_none(speaker.get("role")),
                "company": text_or_none(speaker.get("company")),
            }
            for speaker in speakers
        ],
        "paragraphs": [
            {
                "speaker": text_or_none(paragraph.get("speaker")),
                "role": text_or_none(paragraph.get("role")),
                "company": text_or_none(paragraph.get("company")),
                "text": str(paragraph.get("text") or ""),
            }
            for paragraph in paragraphs
        ],
    }
    canonical_json = json.dumps(document, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical_json.encode("utf-8")).hexdigest()


def _normalize_yahoo_quartr_payload(
    ticker: str,
    payload: dict,
    *,
    source_url: str | None,
    event_id: str | None,
    topics: list[str] | None,
    paragraph_limit: int,
    paragraph_cursor: int,
    cache_status: str,
    fetched_at: str | None,
) -> dict | None:
    content = payload.get("transcriptContent")
    metadata = payload.get("transcriptMetadata")
    if not isinstance(content, dict):
        return None
    metadata = metadata if isinstance(metadata, dict) else {}
    transcript = content.get("transcript")
    if not isinstance(transcript, dict):
        return None

    speaker_rows = content.get("speaker_mapping") or content.get("speakerMapping") or []
    speaker_map: dict[str, dict[str, object]] = {}
    speakers: list[dict[str, object]] = []
    if isinstance(speaker_rows, list):
        for row in speaker_rows:
            if not isinstance(row, dict):
                continue
            speaker_id = str(row.get("speaker"))
            speaker_data = row.get("speaker_data") or row.get("speakerData") or {}
            speaker_data = speaker_data if isinstance(speaker_data, dict) else {}
            compact = {
                "speakerId": row.get("speaker"),
                "name": speaker_data.get("name"),
                "role": speaker_data.get("role"),
                "company": speaker_data.get("company"),
            }
            speaker_map[speaker_id] = compact
            speakers.append(compact)

    paragraph_rows = transcript.get("paragraphs")
    normalized_paragraphs: list[dict[str, object]] = []
    if isinstance(paragraph_rows, list):
        for index, row in enumerate(paragraph_rows):
            if not isinstance(row, dict):
                continue
            text = str(row.get("text") or "").strip()
            if not text and isinstance(row.get("sentences"), list):
                text = " ".join(
                    str(sentence.get("text") or "").strip()
                    for sentence in row["sentences"]
                    if isinstance(sentence, dict) and str(sentence.get("text") or "").strip()
                )
            if not text:
                continue
            speaker = speaker_map.get(str(row.get("speaker")), {})
            normalized_paragraphs.append({
                "index": index,
                "speaker": speaker.get("name") or ("Operator" if str(row.get("speaker")).lower() == "operator" else None),
                "role": speaker.get("role"),
                "company": speaker.get("company"),
                "start": row.get("start"),
                "end": row.get("end"),
                "text": text,
            })
    if not normalized_paragraphs:
        full_text = str(transcript.get("text") or "").strip()
        normalized_paragraphs = [
            {"index": index, "speaker": None, "role": None, "company": None, "start": None, "end": None, "text": para.strip()}
            for index, para in enumerate(_re.split(r"\n\s*\n", full_text))
            if para.strip()
        ]
    if not normalized_paragraphs:
        return None

    topic_list = [str(topic).strip() for topic in (topics or []) if str(topic).strip()]
    selected: list[dict[str, object]] = []
    for paragraph in normalized_paragraphs:
        if not topic_list:
            selected.append(paragraph)
            continue
        searchable = f"{paragraph.get('speaker') or ''} {paragraph['text']}"
        matched = [topic for topic in topic_list if _re.search(_re.escape(topic), searchable, flags=_re.IGNORECASE)]
        if matched:
            selected.append({**paragraph, "matchedTopics": matched})

    offset = min(paragraph_cursor, len(selected))
    page = selected[offset:offset + paragraph_limit]
    next_cursor = str(offset + len(page)) if offset + len(page) < len(selected) else None
    resolved_event_id = str(metadata.get("eventId") or content.get("event_id") or content.get("eventId") or event_id or "") or None
    fiscal_period = str(metadata.get("fiscalPeriod") or "") or None
    try:
        fiscal_year = int(metadata.get("fiscalYear")) if metadata.get("fiscalYear") is not None else None
    except (TypeError, ValueError):
        fiscal_year = None
    resolved_source_url = source_url
    if not resolved_source_url and resolved_event_id and fiscal_period and fiscal_year and _re.fullmatch(r"Q[1-4]", fiscal_period, flags=_re.IGNORECASE):
        ticker_u = ticker.upper()
        resolved_source_url = (
            f"https://finance.yahoo.com/quote/{_urlparse.quote(ticker_u, safe='.^=-')}/earnings/"
            f"{_urlparse.quote(ticker_u, safe='.^=-')}-{fiscal_period.upper()}-{fiscal_year}"
            f"-earnings_call-{resolved_event_id}.html"
        )
    content_sha256 = _yahoo_transcript_content_sha256(
        ticker,
        resolved_event_id,
        fiscal_period,
        fiscal_year,
        speakers,
        normalized_paragraphs,
    )
    warnings: list[dict] = []
    if topic_list and not selected:
        warnings.append({"code": "NO_TOPIC_MATCHES", "message": f"No transcript paragraphs matched: {topic_list}"})
    return {
        "ticker": ticker.upper(),
        "status": "OK",
        "sourceType": "yahoo_quartr",
        "provider": "yahoo_finance_quartr",
        "evidenceClass": "CONTEXTUAL_TRANSCRIPT",
        "decisionGrade": False,
        "contentCompleteness": "FULL",
        "completenessBasis": "YAHOO_STRUCTURED_TRANSCRIPT_VALIDATED",
        "sourceUrl": resolved_source_url,
        "eventId": resolved_event_id,
        "title": metadata.get("title"),
        "fiscalPeriod": fiscal_period,
        "fiscalYear": fiscal_year,
        "eventDate": _metadata_epoch_iso(metadata.get("date")),
        "updatedAt": _metadata_epoch_iso(metadata.get("updated")),
        "retrievedAt": fetched_at,
        "cacheStatus": cache_status,
        "contentSha256": content_sha256,
        "contentHashBasis": "CANONICAL_TRANSCRIPT_TEXT_V1",
        "speakerCount": transcript.get("number_of_speakers") or transcript.get("numberOfSpeakers") or len(speakers),
        "speakers": speakers,
        "filteredByTopics": topic_list or None,
        "paragraphs": None if topic_list else page,
        "matchedParagraphs": page if topic_list else [],
        "content": None,
        "pagination": {
            "cursor": str(offset),
            "nextCursor": next_cursor,
            "limit": paragraph_limit,
            "returned": len(page),
            "matchingParagraphs": len(selected),
            "totalParagraphs": len(normalized_paragraphs),
            "hasMore": next_cursor is not None,
            "pageExhausted": next_cursor is None,
        },
        "warnings": warnings,
    }


async def _attempt_yahoo_quartr_transcript(
    ticker: str,
    *,
    fiscal_quarter: str | None,
    topics: list[str] | None,
    event_id: str | None,
    source_url: str | None,
    paragraph_limit: int,
    paragraph_cursor: int,
) -> tuple[dict | None, dict]:
    result = await fetch_yahoo_quartr_transcript(
        ticker,
        event_id=event_id,
        source_url=source_url,
        fiscal_quarter=fiscal_quarter,
    )
    attempt_extras: dict[str, object] = {
        "url": result.source_url,
        "eventId": result.event_id,
        "fiscalQuarter": fiscal_quarter,
        "cacheStatus": result.cache_status,
        "attempted": result.provider_attempted,
    }
    if result.http_status is not None:
        attempt_extras["httpStatus"] = result.http_status
    if result.message:
        attempt_extras["message"] = result.message
    if result.retry_after:
        attempt_extras["retryAfter"] = result.retry_after
    if result.content_diagnostics:
        attempt_extras["contentCompleteness"] = result.content_diagnostics.get("contentCompleteness")
        attempt_extras["contentDiagnostics"] = result.content_diagnostics
        if result.content_diagnostics.get("contentCompleteness") == "PARTIAL":
            attempt_extras.update({
                "reasonCode": str(result.content_diagnostics.get("reasonCode") or "YAHOO_PREVIEW_ONLY"),
                "reason": result.message or "Yahoo returned an incomplete transcript preview.",
                "recommendedNextAction": "TRY_ALTERNATE_SOURCE",
            })
    if result.status != "OK" or not result.payload:
        return None, _transcript_attempt("yahoo_quartr", result.status, **attempt_extras)
    expected_quarter = fiscal_quarter
    if not expected_quarter and result.source_url:
        source_identity, _ = parse_yahoo_transcript_source_url(ticker, result.source_url)
        if source_identity:
            expected_quarter = str(source_identity.get("fiscalQuarter") or "") or None
    identity_error = validate_yahoo_transcript_payload_identity(
        result.payload,
        str(result.event_id or event_id or ""),
        expected_quarter,
    )
    if identity_error:
        return None, _transcript_attempt(
            "yahoo_quartr",
            "YAHOO_METADATA_MISMATCH",
            **attempt_extras,
            reasonCode="YAHOO_METADATA_MISMATCH",
            reason=identity_error,
        )
    completeness = assess_yahoo_transcript_payload_completeness(result.payload)
    if completeness["contentCompleteness"] != "FULL":
        completeness_extras = {
            **attempt_extras,
            "contentCompleteness": completeness["contentCompleteness"],
            "contentDiagnostics": completeness,
            "reasonCode": str(completeness.get("reasonCode") or "TRANSCRIPT_SHAPE_INVALID"),
            "reason": (
                "Yahoo returned only a preview of the earnings-call transcript."
                if completeness["contentCompleteness"] == "PARTIAL"
                else "Yahoo returned transcript data without usable content."
            ),
            "recommendedNextAction": "TRY_ALTERNATE_SOURCE",
        }
        return None, _transcript_attempt(
            "yahoo_quartr",
            "INCOMPLETE_TRANSCRIPT" if completeness["contentCompleteness"] == "PARTIAL" else "PROVIDER_ERROR",
            **completeness_extras,
        )
    normalized = _normalize_yahoo_quartr_payload(
        ticker,
        result.payload,
        source_url=result.source_url,
        event_id=result.event_id,
        topics=topics,
        paragraph_limit=paragraph_limit,
        paragraph_cursor=paragraph_cursor,
        cache_status=result.cache_status,
        fetched_at=result.fetched_at,
    )
    if not normalized:
        return None, _transcript_attempt(
            "yahoo_quartr", "PROVIDER_ERROR", **attempt_extras,
            reasonCode="TRANSCRIPT_SHAPE_INVALID",
            reason="Yahoo returned transcript data without usable paragraphs.",
        )
    return normalized, _transcript_attempt("yahoo_quartr", "SUCCESS", **attempt_extras)


def _next_transcript_fallback(attempted_sources: list[dict]) -> dict | None:
    statuses = {str(a.get("sourceType")): str(a.get("status")) for a in attempted_sources}
    reasons = {str(a.get("sourceType")): str(a.get("reasonCode") or "") for a in attempted_sources}
    # A source the tool tried that failed for a reason the caller can fix comes first (3.4.0, BR-ERN-009):
    # Yahoo matched another event, or Alpha Vantage was not queried only because the fiscal quarter was unknown.
    if statuses.get("yahoo_quartr") == "YAHOO_METADATA_MISMATCH":
        return {
            "sourceType": "yahoo_quartr",
            "action": "Retry with a validated Yahoo earnings-call source_url or event_id.",
        }
    alpha_configured = bool(os.environ.get("ALPHA_VANTAGE_API_KEY") or os.environ.get("ALPHAVANTAGE_API_KEY"))
    if statuses.get("alpha_vantage") == "NOT_ELIGIBLE" and reasons.get("alpha_vantage") == "FISCAL_QUARTER_UNRESOLVED" and alpha_configured:
        return {
            "sourceType": "alpha_vantage",
            "action": "Retry with fiscal_quarter as YYYYQn so Alpha Vantage can be queried for that quarter.",
        }
    if statuses.get("company_ir") in {None, "SKIPPED"}:
        return {
            "sourceType": "company_ir",
            "action": "Provide or discover a company IR earnings-call/transcript URL, then call parse_public_transcript.",
        }
    if statuses.get("public_transcript_url") in {None, "SKIPPED"}:
        return {
            "sourceType": "public_transcript_url",
            "action": "Call parse_public_transcript with a verified public transcript URL.",
        }
    if statuses.get("yahoo_quartr") in {None, "SKIPPED"}:
        return {
            "sourceType": "yahoo_quartr",
            "action": "Retry with a validated Yahoo earnings-call source_url or event_id.",
        }
    if statuses.get("alpha_vantage") in {None, "SKIPPED"}:
        return {
            "sourceType": "alpha_vantage",
            "action": "Configure ALPHA_VANTAGE_API_KEY and retry when a fiscal quarter is known.",
        }
    return None


def _alpha_vantage_quarter(period: str) -> str | None:
    text = str(period or "").strip()
    m = _re.search(r"(\d{4})\s*Q([1-4])", text, flags=_re.IGNORECASE)
    if m:
        return f"{m.group(1)}Q{m.group(2)}"
    return None


async def _resolve_transcript_fiscal_quarter(
    fiscal_quarter: str | None,
    official_release_source: dict | None,
) -> dict[str, str | None]:
    explicit = _alpha_vantage_quarter(fiscal_quarter or "")
    if explicit:
        return {
            "fiscalQuarter": explicit,
            "fiscalQuarterStatus": "EXPLICIT",
            "periodEvidence": None,
        }
    if official_release_source:
        period_info = await _resolve_earnings_period_from_source(official_release_source)
        resolved = _alpha_vantage_quarter(str(period_info.get("period") or ""))
        if resolved:
            return {
                "fiscalQuarter": resolved,
                "fiscalQuarterStatus": "OFFICIAL_RELEASE_RESOLVED",
                "periodEvidence": period_info.get("periodEvidence"),
            }
    return {
        "fiscalQuarter": None,
        "fiscalQuarterStatus": "UNRESOLVED",
        "periodEvidence": None,
    }


async def _attempt_alpha_vantage_transcript(
    ticker: str,
    fiscal_quarter: str | None,
    official_release_source: dict | None,
    topics: list[str] | None,
) -> tuple[dict | None, dict, dict[str, str | None]]:
    resolution = await _resolve_transcript_fiscal_quarter(fiscal_quarter, official_release_source)
    quarter = resolution.get("fiscalQuarter")
    if not quarter:
        return None, _transcript_attempt(
            "alpha_vantage",
            "NOT_ELIGIBLE",
            reasonCode="FISCAL_QUARTER_UNRESOLVED",
            reason=(
                "Alpha Vantage requires an issuer fiscal quarter. Provide fiscal_quarter "
                "as YYYYQn or retry after an official earnings release is available."
            ),
        ), resolution
    payload, attempt = await _fetch_alpha_vantage_transcript(ticker, quarter, topics)
    return payload, attempt, resolution


async def _fetch_alpha_vantage_transcript(ticker: str, quarter: str, topics: list[str] | None = None) -> tuple[dict | None, dict]:
    result = await fetch_alpha_vantage_json(
        "EARNINGS_CALL_TRANSCRIPT",
        {"symbol": ticker.upper(), "quarter": quarter},
        ttl_seconds=30 * 24 * 60 * 60,
    )
    public_url = result.public_url
    rate_limit = {
        "provider": "alpha_vantage",
        "used": result.provider_attempted,
        "note": "Alpha Vantage free-tier rate limits may apply.",
    }
    if result.status != "OK" or not isinstance(result.payload, dict):
        extras: dict[str, object] = {
            "url": public_url,
            "quarter": quarter,
            "rateLimit": rate_limit,
            "cacheStatus": result.cache_status,
        }
        if result.http_status is not None:
            extras["httpStatus"] = result.http_status
        if result.message:
            extras["message"] = result.message
        if result.retry_after:
            extras["retryAfter"] = result.retry_after
        if result.status == "SOURCE_UNCONFIGURED":
            extras.update({
                "reasonCode": "ALPHA_VANTAGE_API_KEY_MISSING",
                "reason": "ALPHA_VANTAGE_API_KEY not configured.",
            })
        return None, _transcript_attempt(
            "alpha_vantage",
            result.status,
            **extras,
        )
    payload = result.payload
    rows = payload.get("transcript") if isinstance(payload.get("transcript"), list) else []
    paragraphs: list[str] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        speaker = str(row.get("speaker") or row.get("speaker_name") or "").strip()
        content = str(row.get("content") or row.get("text") or "").strip()
        if content:
            paragraphs.append(f"{speaker}: {content}" if speaker else content)
    if not paragraphs:
        return None, _transcript_attempt(
            "alpha_vantage", "NOT_FOUND", url=public_url, quarter=quarter,
            rateLimit=rate_limit, cacheStatus=result.cache_status,
        )

    clean_text = "\n\n".join(paragraphs)
    max_chars = 50_000
    warnings: list[dict] = []
    if topics:
        matched = _filter_paragraphs_by_topics(clean_text, topics)
        return {
            "sourceType": "alpha_vantage",
            "status": "OK",
            "evidenceClass": "CONTEXTUAL_TRANSCRIPT",
            "decisionGrade": False,
            "contentCompleteness": "FULL",
            "completenessBasis": "ALPHA_TRANSCRIPT_ROWS_PRESENT",
            "filteredByTopics": topics,
            "matchedParagraphs": matched,
            "content": None,
            "totalTextLength": len(clean_text),
            "truncated": False,
            "warnings": warnings if matched else [{"code": "NO_TOPIC_MATCHES", "message": f"No paragraphs matched the provided topics: {topics}"}],
        }, _transcript_attempt("alpha_vantage", "SUCCESS", url=public_url, quarter=quarter, rateLimit=rate_limit, cacheStatus=result.cache_status)
    truncated = len(clean_text) > max_chars
    if truncated:
        warnings.append({"code": "TEXT_TRUNCATED", "message": f"Text truncated from {len(clean_text)} to {max_chars} characters."})
    return {
        "sourceType": "alpha_vantage",
        "status": "OK",
        "evidenceClass": "CONTEXTUAL_TRANSCRIPT",
        "decisionGrade": False,
        "contentCompleteness": "FULL",
        "completenessBasis": "ALPHA_TRANSCRIPT_ROWS_PRESENT",
        "filteredByTopics": None,
        "content": clean_text[:max_chars],
        "totalTextLength": len(clean_text),
        "truncated": truncated,
        "warnings": warnings,
    }, _transcript_attempt("alpha_vantage", "SUCCESS", url=public_url, quarter=quarter, rateLimit=rate_limit, cacheStatus=result.cache_status)


@yfinance_server.tool(
    name="get_earnings_call_transcript",
    description="Retrieve an earnings-call transcript from a content-validated SEC exhibit, then Yahoo/Quartr, then optional Alpha Vantage. Yahoo results are structured and paragraph-paginated for LLM use and include the human-readable sourceUrl. Preview-only Yahoo payloads are reported as INCOMPLETE_TRANSCRIPT and continue to the alternate-source fallback. Inspect contentCompleteness rather than treating cursor exhaustion as proof of a full call. Yahoo contentSha256 identifies the canonical transcript text and speaker projection declared by contentHashBasis, so it remains stable across pages and runtimes. Provide source_url or event_id to target a known Yahoo call. Yahoo and Alpha transcripts are contextual and never decision-grade; filing dates are never treated as fiscal periods.",
)
async def get_earnings_call_transcript(
    ticker: str,
    period: str = "latest",
    topics: list[str] | None = None,
    fiscal_quarter: Annotated[
        str | None,
        Field(
            pattern=r"^\d{4}Q[1-4]$",
            description=(
                "Optional issuer fiscal quarter for Alpha Vantage fallback, e.g. 2026Q4. "
                "Do not derive this from the filing or publication date."
            ),
        ),
    ] = None,
    event_id: Annotated[
        str | None,
        Field(pattern=r"^\d+$", description="Optional Yahoo earnings-call event ID from a validated Yahoo transcript URL."),
    ] = None,
    source_url: Annotated[
        str | None,
        Field(description="Optional https://finance.yahoo.com/quote/{ticker}/earnings/...-earnings_call-{eventId}.html URL."),
    ] = None,
    paragraph_limit: Annotated[
        int,
        Field(ge=1, le=50, description="Maximum Yahoo transcript paragraphs to return per call."),
    ] = 20,
    paragraph_cursor: Annotated[
        str | None,
        Field(pattern=r"^\d+$", description="Opaque nextCursor from a previous Yahoo transcript response."),
    ] = None,
) -> str:
    normalized_fiscal_quarter = str(fiscal_quarter or "").strip().upper() or None
    if normalized_fiscal_quarter and not _re.fullmatch(r"\d{4}Q[1-4]", normalized_fiscal_quarter):
        return _wrap_envelope_v2(
            "get_earnings_call_transcript",
            None,
            error="fiscal_quarter must use issuer fiscal-quarter format YYYYQ1 through YYYYQ4.",
            error_code=ErrorCode.INPUT_VALIDATION_ERROR,
        )
    normalized_event_id = str(event_id or "").strip() or None
    if normalized_event_id and not normalized_event_id.isdigit():
        return _wrap_envelope_v2(
            "get_earnings_call_transcript", None,
            error="event_id must contain digits only.",
            error_code=ErrorCode.INPUT_VALIDATION_ERROR,
        )
    normalized_source_url = str(source_url or "").strip() or None
    source_identity: dict | None = None
    if normalized_source_url:
        source_identity, source_error = parse_yahoo_transcript_source_url(ticker, normalized_source_url)
        if source_error:
            return _wrap_envelope_v2(
                "get_earnings_call_transcript", None,
                error=source_error,
                error_code=ErrorCode.INPUT_VALIDATION_ERROR,
            )
        if normalized_event_id and normalized_event_id != source_identity.get("eventId"):
            return _wrap_envelope_v2(
                "get_earnings_call_transcript", None,
                error="event_id does not match source_url.",
                error_code=ErrorCode.INPUT_VALIDATION_ERROR,
            )
        source_quarter = str(source_identity.get("fiscalQuarter") or "") or None
        if normalized_fiscal_quarter and source_quarter != normalized_fiscal_quarter:
            return _wrap_envelope_v2(
                "get_earnings_call_transcript", None,
                error="fiscal_quarter does not match source_url.",
                error_code=ErrorCode.INPUT_VALIDATION_ERROR,
            )
        normalized_event_id = normalized_event_id or str(source_identity.get("eventId") or "") or None
        normalized_fiscal_quarter = normalized_fiscal_quarter or source_quarter
        normalized_source_url = str(source_identity.get("sourceUrl") or normalized_source_url)
    try:
        cursor_offset = int(str(paragraph_cursor or "0"))
    except ValueError:
        return _wrap_envelope_v2(
            "get_earnings_call_transcript", None,
            error="paragraph_cursor must be a non-negative integer cursor.",
            error_code=ErrorCode.INPUT_VALIDATION_ERROR,
        )
    if cursor_offset < 0 or not 1 <= int(paragraph_limit) <= 50:
        return _wrap_envelope_v2(
            "get_earnings_call_transcript", None,
            error="paragraph_limit must be between 1 and 50 and paragraph_cursor must be non-negative.",
            error_code=ErrorCode.INPUT_VALIDATION_ERROR,
        )
    err = _validate_ticker(ticker)
    if err:
        return _wrap_envelope_v2("get_earnings_call_transcript", None, error=err, error_code=ErrorCode.INPUT_VALIDATION_ERROR)

    attempted_sources: list[dict] = []
    explicit_yahoo = bool(normalized_event_id or normalized_source_url)
    if explicit_yahoo:
        yahoo_mark = _url_policy.budget_refusal_count()
        yahoo_payload, yahoo_attempt = await _attempt_yahoo_quartr_transcript(
            ticker,
            fiscal_quarter=normalized_fiscal_quarter,
            topics=topics,
            event_id=normalized_event_id,
            source_url=normalized_source_url,
            paragraph_limit=int(paragraph_limit),
            paragraph_cursor=cursor_offset,
        )
        attempted_sources.append(_budget_checked_attempt(yahoo_attempt, yahoo_mark))
        if yahoo_payload:
            yahoo_payload.update({
                "period": period,
                "fiscalQuarter": normalized_fiscal_quarter,
                "fiscalQuarterStatus": "EXPLICIT_SOURCE",
                "attemptedSources": attempted_sources,
                "nextRecommendedFallback": None,
            })
            warnings = yahoo_payload.pop("warnings", [])
            return _wrap_envelope_v2("get_earnings_call_transcript", yahoo_payload, warnings=warnings)

    sec_fallback: dict[str, object]
    official_release_source: dict | None = None
    sec_mark = _url_policy.budget_refusal_count()
    sec_source = await _resolve_latest_earnings_sec_source(ticker)
    if not sec_source:
        attempted_sources.append(_budget_checked_attempt(_transcript_attempt("sec_8k_exhibit", "NOT_FOUND"), sec_mark))
        sec_fallback = {
            "ticker": ticker.upper(),
            "period": period,
            "status": "SEC_8K_NOT_FOUND",
            "message": "No recent SEC 8-K filing found for this ticker.",
            "content": None,
        }
    else:
        accession = str(sec_source.get("accessionNumber") or "")
        # The EX-99.1 exhibit as an official release source for the period it states; an 8-K without one has none.
        sec_content = await _resolve_earnings_content_source(sec_source)
        official_release_source = {**sec_source, **sec_content} if sec_content["sourceType"] == "sec_8k_ex991" else None
        # The issuer's CIK comes from the ticker; the accession prefix is only a fallback.
        cik_padded, _ = await _get_submissions_for_ticker(ticker)
        cik = int(cik_padded) if cik_padded else None
        if not cik:
            cik = _edgar_cik_from_accession(accession)
        if not cik:
            attempted_sources.append(_budget_checked_attempt(_transcript_attempt(
                "sec_8k_exhibit", "FAILED", accessionNumber=accession, reason="CIK resolution failed."
            ), sec_mark))
            sec_fallback = {
                "ticker": ticker.upper(), "period": period, "status": "CIK_RESOLUTION_FAILED",
                "message": "Could not resolve CIK for ticker.", "content": None,
            }
        else:
            index_url, _ = _edgar_build_filing_urls(cik, accession, None)
            exhibits = await _edgar_list_exhibits_from_index(index_url)
            candidates = [exhibit for exhibit in exhibits if _is_sec_transcript_candidate(exhibit)]
            candidate_diagnostics: list[dict[str, object]] = []
            validated: tuple[dict, str, str, dict[str, object]] | None = None
            for exhibit in candidates[:4]:
                file_name = str(exhibit.get("document") or "")
                if not file_name:
                    candidate_diagnostics.append({
                        "type": exhibit.get("type"), "document": None, "status": "REJECTED",
                        "reasonCode": "MISSING_DOCUMENT_NAME",
                    })
                    continue
                doc_url = (
                    sec_archive_document_url(cik, accession.replace('-', ''), file_name)
                )
                html = await _edgar_get_html(doc_url, max_bytes=5_000_000)
                if not html:
                    candidate_diagnostics.append({
                        "type": exhibit.get("type"), "document": file_name, "url": doc_url,
                        "status": "FETCH_ERROR",
                    })
                    continue
                clean_text = _strip_html_tags(_sanitize_sec_html(html))
                is_valid, validation = _validate_sec_transcript_text(clean_text)
                candidate_diagnostics.append({
                    "type": exhibit.get("type"), "document": file_name, "url": doc_url,
                    "status": "VALIDATED" if is_valid else "REJECTED",
                    "validation": validation,
                })
                if is_valid:
                    validated = (exhibit, doc_url, clean_text, validation)
                    break

            if validated:
                transcript_exhibit, doc_url, clean_text, validation = validated
                attempted_sources.append(_transcript_attempt(
                    "sec_8k_exhibit", "SUCCESS", url=doc_url, accessionNumber=accession,
                    filingDate=sec_source.get("filingDate"), validation=validation,
                ))
                warnings: list[dict] = []
                common = {
                    "ticker": ticker.upper(), "period": period, "status": "OK",
                    "sourceType": "sec_8k_exhibit", "evidenceClass": "SEC_FILING", "decisionGrade": True,
                    "contentCompleteness": "FULL", "completenessBasis": "CONTENT_VALIDATED_SEC_EXHIBIT",
                    "sourceUrl": doc_url, "accessionNumber": accession,
                    "filingDate": sec_source.get("filingDate"), "exhibitType": transcript_exhibit.get("type"),
                    "documentUrl": doc_url, "totalTextLength": len(clean_text),
                    "attemptedSources": attempted_sources, "nextRecommendedFallback": None,
                }
                if topics:
                    filtered = _filter_paragraphs_by_topics(clean_text, topics)
                    if not filtered:
                        warnings.append({"code": "NO_TOPIC_MATCHES", "message": f"No paragraphs matched the provided topics: {topics}"})
                    return _wrap_envelope_v2("get_earnings_call_transcript", {
                        **common, "filteredByTopics": topics, "matchedParagraphs": filtered, "content": None,
                    }, warnings=warnings)
                max_chars = 50_000
                truncated = len(clean_text) > max_chars
                if truncated:
                    warnings.append({"code": "TEXT_TRUNCATED", "message": f"Text truncated from {len(clean_text)} to {max_chars} characters."})
                return _wrap_envelope_v2("get_earnings_call_transcript", {
                    **common, "filteredByTopics": None, "content": clean_text[:max_chars], "truncated": truncated,
                }, warnings=warnings)

            if not exhibits and _edgar_html_read_failed(index_url):
                # An index that could not be read is a failed attempt, not an exhibit that is not there (3.8.0).
                attempted_sources.append(_budget_checked_attempt(_transcript_attempt(
                    "sec_8k_exhibit", "FAILED", url=index_url, accessionNumber=accession,
                    filingDate=sec_source.get("filingDate"), reason="SEC filing index could not be read; retry.",
                ), sec_mark))
            else:
                attempted_sources.append(_budget_checked_attempt(_transcript_attempt(
                    "sec_8k_exhibit", "NOT_FOUND", url=index_url, accessionNumber=accession,
                    filingDate=sec_source.get("filingDate"), exhibitsSearched=len(exhibits),
                    candidatesChecked=len(candidate_diagnostics), candidateDiagnostics=candidate_diagnostics,
                ), sec_mark))
            sec_fallback = {
                "ticker": ticker.upper(), "period": period, "status": "SEC_EXHIBIT_NOT_FOUND",
                "accessionNumber": accession, "filingDate": sec_source.get("filingDate"),
                "availableExhibits": [
                    {"type": ex.get("type"), "description": ex.get("description"), "document": ex.get("document")}
                    for ex in exhibits
                ],
                "candidateDiagnostics": candidate_diagnostics,
                "message": "8-K filing found but no content-validated transcript exhibit was detected.",
                "content": None,
            }

    attempted_sources.append(_transcript_attempt(
        "company_ir", "SKIPPED", reason="No approved company IR transcript source was configured."
    ))
    if not explicit_yahoo:
        yahoo_mark = _url_policy.budget_refusal_count()
        yahoo_payload, yahoo_attempt = await _attempt_yahoo_quartr_transcript(
            ticker,
            fiscal_quarter=normalized_fiscal_quarter,
            topics=topics,
            event_id=None,
            source_url=None,
            paragraph_limit=int(paragraph_limit),
            paragraph_cursor=cursor_offset,
        )
        attempted_sources.append(_budget_checked_attempt(yahoo_attempt, yahoo_mark))
        if yahoo_payload:
            metadata_quarter = None
            if yahoo_payload.get("fiscalYear") and yahoo_payload.get("fiscalPeriod"):
                metadata_quarter = f"{yahoo_payload['fiscalYear']}{str(yahoo_payload['fiscalPeriod']).upper()}"
            yahoo_payload.update({
                "period": period,
                "fiscalQuarter": normalized_fiscal_quarter or metadata_quarter,
                "fiscalQuarterStatus": "EXPLICIT" if normalized_fiscal_quarter else "YAHOO_METADATA_RESOLVED",
                "attemptedSources": attempted_sources,
                "nextRecommendedFallback": None,
            })
            warnings = yahoo_payload.pop("warnings", [])
            return _wrap_envelope_v2("get_earnings_call_transcript", yahoo_payload, warnings=warnings)

    attempted_sources.append(_transcript_attempt(
        "public_transcript_url", "SKIPPED", reason="No non-Yahoo public transcript URL was provided to parse_public_transcript."
    ))
    alpha_mark = _url_policy.budget_refusal_count()
    alpha_payload, alpha_attempt, quarter_resolution = await _attempt_alpha_vantage_transcript(
        ticker, normalized_fiscal_quarter, official_release_source, topics
    )
    attempted_sources.append(_budget_checked_attempt(alpha_attempt, alpha_mark))
    if alpha_payload:
        alpha_payload.update({
            "ticker": ticker.upper(), "period": period, **quarter_resolution,
            "attemptedSources": attempted_sources, "nextRecommendedFallback": None,
        })
        warnings = alpha_payload.pop("warnings", [])
        return _wrap_envelope_v2("get_earnings_call_transcript", alpha_payload, warnings=warnings)

    incomplete_yahoo = next(
        (
            attempt for attempt in reversed(attempted_sources)
            if attempt.get("sourceType") == "yahoo_quartr"
            and attempt.get("status") == "INCOMPLETE_TRANSCRIPT"
        ),
        None,
    )
    if incomplete_yahoo:
        sec_fallback.update({
            "status": "INCOMPLETE_TRANSCRIPT",
            "sourceType": "yahoo_quartr",
            "provider": "yahoo_finance_quartr",
            "evidenceClass": "CONTEXTUAL_TRANSCRIPT",
            "decisionGrade": False,
            "sourceUrl": incomplete_yahoo.get("url"),
            "eventId": incomplete_yahoo.get("eventId"),
            "contentCompleteness": "PARTIAL",
            "recommendedNextAction": "TRY_ALTERNATE_SOURCE",
            "message": incomplete_yahoo.get("reason") or incomplete_yahoo.get("message"),
        })
    sec_fallback.update({
        **quarter_resolution,
        "attemptedSources": attempted_sources,
        "nextRecommendedFallback": (
            {
                "sourceType": "alternate_transcript_source",
                "action": "Provide a verified public transcript URL or retry later; do not treat the preview as a full call.",
            }
            if incomplete_yahoo
            else _next_transcript_fallback(attempted_sources)
        ),
    })
    return _wrap_envelope_v2("get_earnings_call_transcript", sec_fallback)


@yfinance_server.tool(
    name="get_guidance_history",
    description="Company guidance across recent earnings releases (SEC 8-K Item 2.02, EX-99.1): each revenue, gross-margin and EPS range with its stated target period and source; revisions between consecutive releases for the same metric and period (INITIATED, RAISED, LOWERED, NARROWED, WIDENED, REAFFIRMED, WITHDRAWN); and outcomes comparing the later reported SEC XBRL actual with the first and last range (BELOW, WITHIN, ABOVE). Ranges without a stated period are listed but not compared; unread releases are reported, never treated as withdrawn. Evidence only.",
    after="extract_operating_driver_ledger",
)
async def get_guidance_history(ticker: str, max_releases: int = 8) -> str:
    limit = _clamp_int(max_releases, 8, 1, 12)
    upper = ticker.upper()
    cik_padded, subs = await _get_submissions_for_ticker(ticker)
    if not cik_padded:
        ticker_index = await _load_edgar_tickers()
        code = "NO_SEC_REGISTRANT" if ticker_index else "SEC_LOOKUP_UNAVAILABLE"
        message = (f"SEC has no registrant CIK for ticker {upper}." if ticker_index
                   else f"SEC's ticker index could not be read, so {upper} was not resolved to a CIK; retry.")
        return json.dumps({"ticker": upper, "status": code, "code": code, "retryable": not ticker_index, "message": message})
    if not subs:
        return json.dumps({"ticker": upper, "status": "SEC_LOOKUP_UNAVAILABLE", "code": "SEC_LOOKUP_UNAVAILABLE", "retryable": True,
                           "message": "SEC submissions could not be read; retry."})
    cik_int = int(cik_padded)
    picks = _earnings_release_picks(subs, cik_int, limit)
    releases = []
    # Four at a time keeps within SEC's request-rate guidance.
    for i in range(0, len(picks), 4):
        batch = picks[i:i + 4]
        reads = await asyncio.gather(*(_read_release_text(cik_int, p["accessionNumber"], p["primaryUrl"]) for p in batch))
        releases += [{"filingDate": p["filingDate"], "accessionNumber": p["accessionNumber"], **r} for p, r in zip(batch, reads)]
    facts = await _edgar_get_company_facts(cik_padded)
    out = _gh.guidance_history(ticker, releases, facts)
    unread = len([r for r in releases if r["status"] != "READ"])
    warnings = []
    if not picks:
        warnings.append({"code": "NO_EARNINGS_RELEASES_FOUND", "message": "No 8-K reporting results of operations (Item 2.02) is in SEC's recent submissions.", "severity": "warning"})
    if unread:
        warnings.append({"code": "RELEASE_TEXT_NOT_AVAILABLE", "message": f"{unread} of {len(releases)} earnings releases could not be read from SEC; their guidance is missing, not withdrawn. Retry.", "severity": "warning"})
    if not facts:
        warnings.append({"code": "ACTUALS_NOT_READ", "message": "SEC companyfacts could not be read, so outcomes were not evaluated; retry.", "severity": "warning"})
        if _edgar_company_facts_read_failed(cik_padded):
            warnings.append(_sec._companyfacts_read_failed_warning())
    out["status"] = ("NO_EARNINGS_RELEASES_FOUND" if not picks else "RELEASE_TEXT_NOT_AVAILABLE" if unread == len(releases)
                     else "PARTIAL" if unread or not facts else "OK")
    out["retryable"] = bool(unread) or not facts
    out["warnings"] = warnings
    return json.dumps(out)
