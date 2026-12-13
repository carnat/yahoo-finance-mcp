"""EDGAR HTTP client: CIK resolution, submissions, facts, filing URL builders, exhibit listing.

Extracted from server.py in Phase 1 of the refactoring plan.
"""

import asyncio
import concurrent.futures
import html as _html_module
import json
import os
import re as _re
import threading
import time
import urllib.error as _urlerr
import urllib.parse as _urlparse
import urllib.request as _urlreq

import yfinance as yf

from yfmcp import url_policy as _url_policy
from yfmcp.parsing.html import _strip_html_tags
from yfmcp.clients.endpoints import SEC_ARCHIVES_PREFIX, SEC_TICKER_INDEX_URL, SEC_WWW, sec_archive_document_url, sec_browse_edgar_atom_url, sec_company_facts_url, sec_filing_index_url, sec_submissions_url

# ---------------------------------------------------------------------------
# SEC request constants and in-process caches
# ---------------------------------------------------------------------------
_EDGAR_FALLBACK_CONTACT = "contact@example.com"


def _sec_user_agent() -> str:
    """SEC fair access requires a reachable contact in the User-Agent.

    Set EDGAR_CONTACT_EMAIL to an operator-owned address (the Worker reads the
    same variable); the placeholder is used only when it is unset. Send this
    header to SEC hosts only.
    """
    contact = os.environ.get("EDGAR_CONTACT_EMAIL", "").strip() or _EDGAR_FALLBACK_CONTACT
    return f"yahoo-finance-mcp {contact}"


_SEC_REQUIRED_UA = _sec_user_agent()
_FILING_CIK_CACHE: dict[str, str] = {}

# Size limits for the in-process EDGAR caches. The server is long-lived and
# keys include every ticker queried; parsed companyfacts can be tens of MB.
_FILING_CIK_CACHE_MAX = 4096
_EDGAR_FACTS_CACHE_MAX = 16
_EDGAR_SUBS_CACHE_MAX = 256


# Tool calls run in their own threads; two evictions at once could both take the same oldest key (KeyError) (4.0.2, Low 2).
_BOUNDED_SET_LOCK = threading.Lock()


def _bounded_set(cache: dict, key, value, max_entries: int) -> None:
    """Set key last in insertion order and drop the oldest entries past max_entries."""
    with _BOUNDED_SET_LOCK:
        cache.pop(key, None)
        cache[key] = value
        while len(cache) > max_entries:
            del cache[next(iter(cache))]

# Ticker -> CIK fixtures, read after SEC's ticker index and before the EDGAR atom lookup. Empty in production:
# only tests fill it (patch.dict), 2.13.0 R4 Q4. The smoke table it replaces was a production fallback.
_TEST_TICKER_CIK_FIXTURES: dict[str, str] = {}

# ---------------------------------------------------------------------------
# EDGAR API helpers
# ---------------------------------------------------------------------------
_EDGAR_TICKERS: dict[str, int] | None = None
_EDGAR_TICKERS_LOADED_AT: float = 0.0
_EDGAR_TTL = 24 * 3600  # 24h
# companyfacts expire after 15 minutes, as submissions do, so a new 10-Q or 10-K shows up in "latest" the same day
# (4.0.2, PY-5); the Worker reads companyfacts fresh.
_EDGAR_FACTS_TTL = 15 * 60
# The longest SEC filing document read, in characters (the Worker's SEC_DOCUMENT_READ_MAX_CHARS). Moved here from
# tools/sec.py in 4.0.2 so every archive read of 1 MB or more is read this far, as the Worker's edgarReadHtml does.
_SEC_DOCUMENT_READ_MAX_CHARS = 12_000_000

# In-process cache for EDGAR company facts (keyed by zero-padded CIK).
_EDGAR_FACTS_CACHE: dict[str, tuple[dict, float]] = {}

# In-process cache for EDGAR submissions JSON (keyed by zero-padded CIK). Submissions list recent filings, so they
# expire after 15 minutes, as the Worker's FILING_SUBMISSIONS_TTL_MS, for new filings to show up (2.26.0).
_EDGAR_SUBS_CACHE: dict[str, tuple[dict, float]] = {}
_EDGAR_SUBS_TTL = 15 * 60


async def _load_edgar_tickers() -> dict[str, int]:
    """Return ticker→CIK mapping from SEC EDGAR, refreshed every 24 h.

    Mirrors the Worker's getEdgarTickerCikMap: only a successful load is cached. A failed load returns an empty map
    and the next call retries; it is never served from cache for the rest of the day (2.26.0, F7).
    """
    global _EDGAR_TICKERS, _EDGAR_TICKERS_LOADED_AT
    now = time.monotonic()
    if _EDGAR_TICKERS and _EDGAR_TICKERS_LOADED_AT > 0.0 and (now - _EDGAR_TICKERS_LOADED_AT) < _EDGAR_TTL:
        return _EDGAR_TICKERS
    loop = asyncio.get_running_loop()

    def _fetch() -> dict[str, int]:
        req = _urlreq.Request(
            SEC_TICKER_INDEX_URL,
            headers={"User-Agent": _SEC_REQUIRED_UA},
        )
        with _url_policy.urlopen(req, timeout=15) as resp:  # noqa: S310
            data = json.loads(resp.read())
        return {v["ticker"].upper(): int(v["cik_str"]) for v in data.values()}

    try:
        loaded = await loop.run_in_executor(None, _url_policy.in_context(_fetch))
    except Exception:
        return {}
    _EDGAR_TICKERS = loaded
    _EDGAR_TICKERS_LOADED_AT = now
    return loaded


def _edgar_ticker_map_loaded() -> bool:
    """True when SEC's company_tickers.json index was read and is current (no fetch); mirrors Worker edgarTickerMapLoaded.

    After a CIK lookup came back empty, this tells "SEC has no CIK for the ticker" (the index was read) from
    "the index could not be read" (2.16.0). A failed load leaves an empty map with no load time.
    """
    return bool(_EDGAR_TICKERS) and _EDGAR_TICKERS_LOADED_AT > 0.0 and (time.monotonic() - _EDGAR_TICKERS_LOADED_AT) < _EDGAR_TTL


class EdgarError(Exception):
    def __init__(self, message: str, status_code: int | None = None):
        super().__init__(message)
        self.status_code = status_code


async def _edgar_get(url: str) -> dict:
    """Fetch a JSON document from the SEC EDGAR API (runs in a thread executor)."""
    loop = asyncio.get_running_loop()

    def _fetch() -> dict:
        req = _urlreq.Request(
            url,
            headers={"User-Agent": _SEC_REQUIRED_UA},
        )
        try:
            with _url_policy.urlopen(req, timeout=10) as resp:  # noqa: S310
                return json.loads(resp.read())
        except _urlreq.HTTPError as e:
            raise EdgarError(f"SEC API returned HTTP {e.code}: {e.reason}", status_code=e.code) from e
        except Exception as e:
            raise EdgarError(f"SEC API connection failed: {e}") from e

    return await loop.run_in_executor(None, _url_policy.in_context(_fetch))


async def _edgar_get_company_facts(cik_padded: str) -> dict | None:
    """Fetch the EDGAR XBRL company-facts JSON for a CIK, with 15-minute in-process caching (24 h before 4.0.2)."""
    now = time.monotonic()
    cached_entry = _EDGAR_FACTS_CACHE.get(cik_padded)
    if cached_entry is not None and (now - cached_entry[1]) < _EDGAR_FACTS_TTL:
        return cached_entry[0]
    try:
        data = await _edgar_get(sec_company_facts_url(cik_padded))
    except EdgarError as e:
        _record_read_failure(_EDGAR_FACTS_READ_FAILED, cik_padded, e.status_code != 404)
        return None
    _record_read_failure(_EDGAR_FACTS_READ_FAILED, cik_padded, False)
    if data is not None:
        _bounded_set(_EDGAR_FACTS_CACHE, cik_padded, (data, now), _EDGAR_FACTS_CACHE_MAX)
    return data


# What the last read of a resource said, for callers that tell a failed read from an absent record (3.8.0): True when
# the read failed (429, 5xx, timeout, network, unreadable body), False when it succeeded or SEC answered 404. The
# helpers keep returning None for both, so a caller that does not ask behaves as before.
_EDGAR_FACTS_READ_FAILED: dict[str, bool] = {}
_EDGAR_SUBS_READ_FAILED: dict[str, bool] = {}
_EDGAR_HTML_READ_FAILED: dict[str, bool] = {}
_EDGAR_LOOKUP_FAILURE: dict[str, str | None] = {}
_READ_STATE_MAX = 500


def _record_read_failure(state: dict[str, bool], key: str, failed: bool) -> None:
    _bounded_set(state, key, failed, _READ_STATE_MAX)


def _edgar_company_facts_read_failed(cik_padded: str | None) -> bool:
    """True when the last companyfacts read for the CIK failed (a 404 is absence, not failure)."""
    return bool(cik_padded) and _EDGAR_FACTS_READ_FAILED.get(cik_padded, False)


def _edgar_html_read_failed(url: str | None) -> bool:
    """True when the last read of the document failed (a 404 is absence, not failure)."""
    return bool(url) and _EDGAR_HTML_READ_FAILED.get(url, False)


def _sec_lookup_failure(ticker: str) -> str | None:
    """Why the last `_get_submissions_for_ticker(ticker)` came back empty when SEC could not be read: "TICKER_INDEX" (no
    CIK and the ticker index was not read), "SUBMISSIONS" (a CIK and a failed submissions read), else None (SEC answered:
    the ticker or its submissions are absent)."""
    return _EDGAR_LOOKUP_FAILURE.get(ticker.upper())


def _sec_lookup_unavailable_message(failure: str, ticker: str) -> str:
    if failure == "TICKER_INDEX":
        return f"SEC's ticker index could not be read, so {ticker.upper()} was not resolved to a CIK; retry."
    return "SEC submissions could not be read; retry."


async def _edgar_read_submissions(cik_padded: str) -> dict:
    """The EDGAR submissions JSON for a CIK, cached for 15 minutes; a failed read raises EdgarError.

    The urllib error that caused it is the EdgarError's __cause__, so a caller can keep its own message text.
    """
    now = time.monotonic()
    cached_entry = _EDGAR_SUBS_CACHE.get(cik_padded)
    if cached_entry is not None and (now - cached_entry[1]) < _EDGAR_SUBS_TTL:
        return cached_entry[0]
    data = await _edgar_get(sec_submissions_url(cik_padded))
    if data is not None:
        _bounded_set(_EDGAR_SUBS_CACHE, cik_padded, (data, now), _EDGAR_SUBS_CACHE_MAX)
    return data


async def _edgar_get_submissions(cik_padded: str) -> dict | None:
    """Fetch the EDGAR submissions JSON for a CIK, with 15-minute in-process caching; None when the read fails."""
    try:
        data = await _edgar_read_submissions(cik_padded)
    except EdgarError as e:
        _record_read_failure(_EDGAR_SUBS_READ_FAILED, cik_padded, e.status_code != 404)
        return None
    _record_read_failure(_EDGAR_SUBS_READ_FAILED, cik_padded, False)
    return data


def _edgar_build_filing_urls(cik: int, accession_number: str, primary_doc: str | None) -> tuple[str, str | None]:
    """Build the EDGAR index URL and primary document URL for a filing."""
    accession_nodash = accession_number.replace("-", "")
    index_url = (
        sec_filing_index_url(cik, accession_nodash, accession_number)
    )
    primary_url: str | None = None
    if primary_doc:
        primary_url = (
            sec_archive_document_url(cik, accession_nodash, primary_doc)
        )
    return index_url, primary_url


def _edgar_cik_from_accession(accession_number: str) -> int | None:
    """Derive CIK from the accession number prefix (e.g. '0000024741-26-000124' → 24741).

    The first 10 digits of an EDGAR accession number are the zero-padded filer CIK.
    Returns None for any non-positive result (EDGAR CIKs start at 1).
    """
    try:
        prefix = accession_number.split("-")[0].lstrip("0")
        # Empty string means all zeros (CIK 0 is invalid in EDGAR).
        return int(prefix) if prefix else None
    except Exception:
        return None


async def _edgar_list_exhibits_from_index(index_url: str) -> list[dict]:
    """Fetch the EDGAR filing index HTM and return a list of all document/exhibit entries.

    Each entry dict contains: sequence, description, document (filename), type, size.
    Returns an empty list if the page cannot be fetched or parsed.
    """
    html = await _edgar_get_html(index_url, max_bytes=500_000)
    if not html:
        return []
    return _parse_exhibit_index_html(html)


async def _edgar_read_exhibit_index(index_url: str) -> tuple[list[dict], bool]:
    """The Worker's edgarReadExhibitIndex: (exhibits, not_found).

    not_found is True only when SEC answered the filing index with HTTP 404 (the accession is not a filing of that
    CIK); a timeout, 5xx or any other failed read is not_found False with no exhibits (2.15.0, R4-ACC-EXHIBITS).
    `_edgar_html_read_failed(index_url)` tells that failed read from an index that lists nothing (3.8.0).
    """
    text, http_status = await asyncio.get_running_loop().run_in_executor(
        None, _url_policy.in_context(_fetch_edgar_html_status, index_url, 500_000))
    _record_read_failure(_EDGAR_HTML_READ_FAILED, index_url, text is None and http_status != 404)
    return (_parse_exhibit_index_html(text) if text else []), http_status == 404


def _parse_exhibit_index_html(html: str) -> list[dict]:
    exhibits: list[dict] = []
    for row_m in _re.finditer(r"<tr[^>]*>([\s\S]*?)</tr>", html, _re.IGNORECASE):
        row_html = row_m.group(1)
        cells = _re.findall(r"<t[dh][^>]*>([\s\S]*?)</t[dh]>", row_html, _re.IGNORECASE)
        if len(cells) < 3:
            continue
        seq = _strip_html_tags(cells[0]).strip()
        if not seq or not seq[0].isdigit():
            continue
        desc = _strip_html_tags(cells[1]).strip() if len(cells) > 1 else ""
        # Extract filename from <a> href if present, else raw text
        href_m = _re.search(r'href=["\']([^"\']+)["\']', cells[2], _re.IGNORECASE)
        if href_m:
            raw_href = _html_module.unescape(href_m.group(1)).strip()
            doc_name = raw_href.rsplit("/", 1)[-1].split("?", 1)[0].split("#", 1)[0]
        else:
            doc_name = _strip_html_tags(cells[2]).strip()
        doc_type = _strip_html_tags(cells[3]).strip() if len(cells) > 3 else ""
        size = _strip_html_tags(cells[4]).strip() if len(cells) > 4 else ""
        exhibits.append({
            "sequence": seq,
            "description": desc,
            "document": doc_name,
            "type": doc_type,
            "size": size,
        })
    return exhibits


def _fetch_edgar_html_status(url: str, max_bytes: int) -> tuple[str | None, int | None]:
    """(text, None), or (None, the HTTP status of a failed response; None when no response came back)."""
    req = _urlreq.Request(
        url,
        headers={"User-Agent": _SEC_REQUIRED_UA},
    )
    try:
        with _url_policy.urlopen(req, timeout=30) as resp:  # noqa: S310
            raw = resp.read(max_bytes)
        # Bad bytes are replaced, as the Worker's TextDecoder does; a Latin-1 decode of the whole body turned every
        # curly quote and dash into mojibake when the byte cap cut a multibyte character (4.0.2, PY-6).
        return raw.decode("utf-8", errors="replace"), None
    except _urlerr.HTTPError as e:
        return None, e.code
    except Exception:
        return None, None


def _fetch_edgar_html(url: str, max_bytes: int) -> str | None:
    text, status = _fetch_edgar_html_status(url, max_bytes)
    if text is None:
        _record_read_failure(_EDGAR_HTML_READ_FAILED, url, status != 404)
    return text


# EDGAR archive documents never change once filed, and composite tools read
# the same filing several times (index, tables, text search, risk factors).
# Archive fetches share one in-flight request and a size-limited body cache.
# Each MCP call runs its own event loop on its own thread, so sharing uses
# thread-safe futures rather than loop-bound tasks.
_EDGAR_ARCHIVE_PREFIX = SEC_ARCHIVES_PREFIX
_EDGAR_HTML_TTL = 30 * 60
_EDGAR_HTML_CACHE_MAX_CHARS = 64 * 1024 * 1024
_EDGAR_HTML_CACHE: dict[tuple[str, int], tuple[str, float]] = {}
_EDGAR_HTML_CACHE_CHARS = 0
_EDGAR_HTML_INFLIGHT: dict[tuple[str, int], concurrent.futures.Future] = {}
# Re-entrant: a fetch that finishes before add_done_callback runs its
# callback immediately on the thread that holds the lock.
_EDGAR_HTML_LOCK = threading.RLock()
_EDGAR_HTML_EXECUTOR = concurrent.futures.ThreadPoolExecutor(max_workers=8, thread_name_prefix="edgar-html")


def _store_edgar_html(key: tuple[str, int], future: concurrent.futures.Future) -> None:
    global _EDGAR_HTML_CACHE_CHARS
    with _EDGAR_HTML_LOCK:
        _EDGAR_HTML_INFLIGHT.pop(key, None)
        if future.cancelled() or future.exception() is not None:
            return
        text = future.result()
        if text is None or len(text) > _EDGAR_HTML_CACHE_MAX_CHARS:
            return  # failures are retried on the next call
        previous = _EDGAR_HTML_CACHE.pop(key, None)
        if previous is not None:
            _EDGAR_HTML_CACHE_CHARS -= len(previous[0])
        _EDGAR_HTML_CACHE[key] = (text, time.monotonic())
        _EDGAR_HTML_CACHE_CHARS += len(text)
        while _EDGAR_HTML_CACHE_CHARS > _EDGAR_HTML_CACHE_MAX_CHARS and _EDGAR_HTML_CACHE:
            oldest = next(iter(_EDGAR_HTML_CACHE))
            _EDGAR_HTML_CACHE_CHARS -= len(_EDGAR_HTML_CACHE.pop(oldest)[0])


async def _cached_archive_read(key: tuple[str, int], fetch, *args):
    """One archive read per key: a cached body, a shared in-flight request, or a new fetch whose result is cached.

    A fetch that raises propagates its exception to every caller sharing it, and nothing is cached.
    """
    with _EDGAR_HTML_LOCK:
        hit = _EDGAR_HTML_CACHE.get(key)
        if hit is not None and time.monotonic() - hit[1] < _EDGAR_HTML_TTL:
            return hit[0]
        future = _EDGAR_HTML_INFLIGHT.get(key)
        if future is None:
            future = _EDGAR_HTML_EXECUTOR.submit(_url_policy.in_context(fetch, *args))
            _EDGAR_HTML_INFLIGHT[key] = future
            future.add_done_callback(lambda done, key=key: _store_edgar_html(key, done))
    return await asyncio.wrap_future(future)


async def _edgar_get_html(url: str, max_bytes: int = 5_000_000) -> str | None:
    """Fetch an HTML document from EDGAR, reading at most max_bytes uncompressed bytes.

    None for a 404 and for a failed read alike; `_edgar_html_read_failed(url)` tells them apart (3.8.0).
    """
    if not url.startswith(_EDGAR_ARCHIVE_PREFIX):
        text = await asyncio.get_running_loop().run_in_executor(None, _url_policy.in_context(_fetch_edgar_html, url, max_bytes))
    else:
        # A filing-document read (1 MB or more) reads up to the document cap, as the Worker's edgarReadHtml does; a
        # 5 MB read lost the later tables of large inline-XBRL 10-Ks and missed the cached full read (4.0.2, PY-4).
        if max_bytes >= 1_000_000:
            max_bytes = max(max_bytes, _SEC_DOCUMENT_READ_MAX_CHARS + 1)
        text = await _cached_archive_read((url, max_bytes), _fetch_edgar_html, url, max_bytes)
    if text is not None:
        _record_read_failure(_EDGAR_HTML_READ_FAILED, url, False)
    return text


# Whole-document reads for the filing tools (outline, section, tables, table), as the Worker's fetchSecDocument:
# the whole body (no size cap), the HTTP status kept, a 15 s timeout and invalid UTF-8 replaced, which is how those
# tools read documents before they went through this client (2.26.0, PHASE4_SPEC §3.6 D2c). Cached under max_bytes 0,
# a key no capped read uses, because the body and its decoding differ from _edgar_get_html's.
_EDGAR_DOCUMENT_TIMEOUT_S = 15
_EDGAR_DOCUMENT_KEY = 0


def _fetch_edgar_document(url: str) -> str:
    req = _urlreq.Request(url, headers={"User-Agent": _SEC_REQUIRED_UA})
    with _url_policy.urlopen(req, timeout=_EDGAR_DOCUMENT_TIMEOUT_S) as resp:  # noqa: S310
        return resp.read().decode("utf-8", errors="replace")


async def _edgar_get_document(url: str) -> str:
    """Read a whole SEC filing document; a failed read raises the urllib error (an HTTPError carries its status)."""
    if not url.startswith(_EDGAR_ARCHIVE_PREFIX):
        return await asyncio.get_running_loop().run_in_executor(None, _url_policy.in_context(_fetch_edgar_document, url))
    return await _cached_archive_read((url, _EDGAR_DOCUMENT_KEY), _fetch_edgar_document, url)


def _edgar_fetch_page_detail(url: str, max_bytes: int = 5_000_000, timeout: int = 30) -> tuple[str | None, str | None, int | None]:
    """A caller-supplied SEC page (parse_public_transcript): (html, error_detail, http_status) with the SEC User-Agent.

    The read, decoding and failure details are those of the tool's generic page fetch; only the User-Agent differs, so
    SEC pages are never requested with a browser User-Agent (2.26.0, D9). Not cached: the caller may name any page.
    """
    req = _urlreq.Request(url, headers={"User-Agent": _SEC_REQUIRED_UA})
    try:
        with _url_policy.urlopen(req, timeout=timeout) as resp:  # noqa: S310
            status_code = resp.getcode()
            raw = resp.read(max_bytes)
        try:
            html = raw.decode("utf-8")
        except UnicodeDecodeError:
            html = raw.decode("latin-1", errors="replace")
        return html, None, status_code
    except _urlerr.HTTPError as e:
        return None, f"HTTP {e.code}: {e.reason}", e.code
    except _urlerr.URLError as e:
        return None, f"URL error: {e.reason}", None
    except TimeoutError:
        return None, f"Connection timed out after {timeout}s", None
    except Exception as exc:
        return None, f"Fetch error: {type(exc).__name__}: {exc}", None


# ---------------------------------------------------------------------------
# CIK resolution helpers
# ---------------------------------------------------------------------------

async def _resolve_cik_for_ticker(ticker: str) -> str | None:
    t_upper = ticker.upper()
    cached = _FILING_CIK_CACHE.get(t_upper)
    if cached:
        return cached
    cik_raw = None
    try:
        cik_raw = yf.Ticker(ticker).info.get("cik")
    except Exception:
        cik_raw = None
    if cik_raw:
        cik_padded = str(cik_raw).strip().zfill(10)
        _bounded_set(_FILING_CIK_CACHE, t_upper, cik_padded, _FILING_CIK_CACHE_MAX)
        return cik_padded

    # Fallback: look up from SEC EDGAR company_tickers.json
    try:
        tickers_map = await _load_edgar_tickers()
        cik_int = tickers_map.get(t_upper)
        if cik_int:
            cik_padded = str(cik_int).zfill(10)
            _bounded_set(_FILING_CIK_CACHE, t_upper, cik_padded, _FILING_CIK_CACHE_MAX)
            return cik_padded
    except Exception:
        pass

    # Test fixtures (empty in production); keys are upper-cased.
    fixture_cik = {k.upper(): v for k, v in _TEST_TICKER_CIK_FIXTURES.items()}.get(t_upper)
    if fixture_cik:
        _bounded_set(_FILING_CIK_CACHE, t_upper, fixture_cik, _FILING_CIK_CACHE_MAX)
        return fixture_cik

    def _extract_cik_from_edgar_atom(text: str) -> str | None:
        for pattern in (
            r"CIK=(\d{1,10})",
            r"/CIK0*([1-9]\d{0,9})\.json",
            r"/edgar/data/0*([1-9]\d{0,9})/",
        ):
            m = _re.search(pattern, text, flags=_re.IGNORECASE)
            if m:
                return m.group(1).zfill(10)
        return None

    # Final fallback: EDGAR CIK lookup by ticker symbol only. Its company-name search is not a ticker lookup:
    # "BE" matched "BE 2023 Irrevocable Trust" (CIK 0001986183) ahead of Bloom Energy and was cached as BE's CIK
    # when Yahoo and SEC's ticker index were both unreadable (2.5.31, F-027).
    atom_urls = [
        (
            sec_browse_edgar_atom_url(_urlparse.quote(ticker))
        ),
    ]
    loop = asyncio.get_running_loop()

    def _fetch_atom() -> str | None:
        for atom_url in atom_urls:
            req = _urlreq.Request(atom_url, headers={"User-Agent": _SEC_REQUIRED_UA})
            try:
                with _url_policy.urlopen(req, timeout=15) as resp:  # noqa: S310
                    text = resp.read().decode("utf-8", errors="replace")
                cik = _extract_cik_from_edgar_atom(text)
                if cik:
                    return cik
            except Exception:
                continue
        return None

    cik_padded = await loop.run_in_executor(None, _url_policy.in_context(_fetch_atom))
    if cik_padded:
        _bounded_set(_FILING_CIK_CACHE, t_upper, cik_padded, _FILING_CIK_CACHE_MAX)
    return cik_padded


async def _get_submissions_for_ticker(ticker: str) -> tuple[str | None, dict | None]:
    # Both lookups are cached: CIKs indefinitely (they do not change) and
    # submissions for 15 minutes, so newly filed documents appear quickly.
    key = ticker.upper()
    cik_padded = await _resolve_cik_for_ticker(ticker)
    if not cik_padded:
        _bounded_set(_EDGAR_LOOKUP_FAILURE, key, None if _edgar_ticker_map_loaded() else "TICKER_INDEX", _READ_STATE_MAX)
        return None, None
    subs = await _edgar_get_submissions(cik_padded)
    _bounded_set(_EDGAR_LOOKUP_FAILURE, key, "SUBMISSIONS" if subs is None and _EDGAR_SUBS_READ_FAILED.get(cik_padded, False) else None, _READ_STATE_MAX)
    return cik_padded, subs


async def _edgar_read_json(url: str) -> dict:
    """The Worker's edgarReadJson (2.5.17): an EDGAR JSON read that tells absence from failure.

    A 404 is SEC saying the resource does not exist ({"ok": True, "json": None}); any other non-OK status is
    {"ok": False, "httpStatus": <code>}; a network error or an unreadable body is {"ok": False, "httpStatus": None}.
    """
    try:
        return {"ok": True, "json": await _edgar_get(url)}
    except EdgarError as e:
        if e.status_code == 404:
            return {"ok": True, "json": None}
        return {"ok": False, "httpStatus": e.status_code}
    except Exception:
        return {"ok": False, "httpStatus": None}


async def _warm_sec_submissions(ticker: str) -> None:
    """Load the cached SEC submissions once before concurrent filing reads.

    Composite extractors fan out to several tools that each look up the
    same submissions document; warming it first keeps a cold call from
    sending one duplicate SEC request per branch. Failures are left to the
    individual tools, which report them in their own responses.
    """
    try:
        await _get_submissions_for_ticker(ticker)
    except Exception:
        pass


async def _resolve_ex991_url(accession_number: str, cik: int | None) -> str | None:
    """Resolve the EX-99.1 exhibit URL from an 8-K filing index.

    Returns the full SEC URL for the EX-99.1 document, or None if not found.
    """
    if not accession_number or cik is None:
        return None
    index_url, _ = _edgar_build_filing_urls(cik, accession_number, None)
    exhibits = await _edgar_list_exhibits_from_index(index_url)
    for ex in exhibits:
        # One rule in both runtimes (2.14.0): the type names exhibit 99.1
        # (EX-99.1, EX-99.01 or the bare 99.1 alias), or an EX-99 type carries
        # release wording. A file name alone is not accepted.
        doc_type = _re.sub(r"\s+", "", str(ex.get("type") or "").upper())
        description = str(ex.get("description") or "").upper()
        matched = bool(_re.match(r"^EX-99\.0?1$", doc_type) or _re.match(r"^99\.0?1$", doc_type)) or (
            doc_type.startswith("EX-99")
            and bool(_re.search(r"PRESS RELEASE|EARNINGS RELEASE|RESULTS RELEASE", description))
        )
        if matched:
            doc_name = ex.get("document")
            if doc_name:
                accession_nodash = accession_number.replace("-", "")
                return sec_archive_document_url(cik, accession_nodash, doc_name)
    html = await _edgar_get_html(index_url, 100_000)
    if not html:
        return None
    m = _re.search(r'EX-99\.0?1\b[^<]{0,300}<[^>]+href="(/Archives/edgar/data/[^"]+\.(?:htm|html))"', html, _re.IGNORECASE)
    if m:
        return f"{SEC_WWW}{m.group(1)}"
    return None
