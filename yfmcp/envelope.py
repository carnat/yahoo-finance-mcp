"""MCP response envelope helpers.

Extracted from server.py in Phase 1 of the refactoring plan.
server.py re-imports all public names from this module so that
``server._mcp_success``, ``server.ErrorCode``, etc. keep working.
"""

import copy
import datetime
import json
import math
import os
import re
from typing import NotRequired, TypedDict

from yfmcp.build_info import BUILD_DATE, SERVER_VERSION
from yfmcp.deprecations import TOOL_RELIABILITY_STATUS
from yfmcp.pricing_notices import lift_payload_warnings
from yfmcp.url_policy import SUBREQUEST_BUDGET, SUBREQUEST_BUDGET_WARNING, SUBREQUEST_LIMIT

# ---------------------------------------------------------------------------
# Server version and envelope feature flag
# ---------------------------------------------------------------------------
class _DynamicEnvelopeV2Flag:
    def __bool__(self) -> bool:
        # V2 is the default since 2.0.0; set MCP_ENVELOPE_V2 to any other
        # value (e.g. "false") for the legacy 1.x response shape.
        return os.environ.get("MCP_ENVELOPE_V2", "true").lower() == "true"
    def __repr__(self) -> str:
        return str(bool(self))
    def __eq__(self, other: object) -> bool:
        return bool(self) == other


_ENVELOPE_V2 = _DynamicEnvelopeV2Flag()



# ---------------------------------------------------------------------------
# Typed domain error codes
# ---------------------------------------------------------------------------
class ErrorCode:
    TICKER_NOT_FOUND = "TICKER_NOT_FOUND"
    NO_OPTIONS_DATA = "NO_OPTIONS_DATA"
    NO_FILING_DATA = "NO_FILING_DATA"
    PROVIDER_ERROR = "PROVIDER_ERROR"
    PROVIDER_TIMEOUT = "PROVIDER_TIMEOUT"
    RATE_LIMIT = "RATE_LIMIT"
    INPUT_VALIDATION_ERROR = "INPUT_VALIDATION_ERROR"
    DEPRECATED_TOOL = "DEPRECATED_TOOL"
    AMBIGUOUS_CONTEXT = "AMBIGUOUS_CONTEXT"
    # The per-request subrequest budget was spent before this work could run (2.11.0).
    PROVIDER_BUDGET_EXHAUSTED = "PROVIDER_BUDGET_EXHAUSTED"
    # A batch array longer than the action's tool_catalog.json tickerCaps entry, rejected before any fetch (2.12.0).
    BATCH_LIMIT_EXCEEDED = "BATCH_LIMIT_EXCEEDED"
    # An explicit accession_number that is not among the company's recent SEC filings; never falls back (2.13.0).
    ACCESSION_NOT_FOUND = "ACCESSION_NOT_FOUND"


# ---------------------------------------------------------------------------
# McpResponse TypedDicts
# ---------------------------------------------------------------------------
class ToolMeta(TypedDict):
    tool: str
    canonicalTool: str | None
    deprecatedTool: bool
    useInstead: str
    source: str
    dataDate: str | None
    serverVersion: str
    cacheHit: bool
    cacheSource: str | None
    warnings: list[object]
    reliabilityClass: NotRequired[str]


class ErrorDetail(TypedDict):
    code: str
    message: str


class McpResponse(TypedDict):
    ok: bool
    data: object
    meta: ToolMeta
    error: ErrorDetail | None


def _json_safe(value: object) -> object:
    """NaN and infinities as None, recursively (4.0.2, PY-1): JSON has no NaN, and the Worker's JSON.stringify writes null."""
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {k: _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    return value


def _dumps(value: object) -> str:
    """json.dumps for a tool response: never writes NaN or Infinity (4.0.2, PY-1)."""
    return json.dumps(_json_safe(value), allow_nan=False)


# ---------------------------------------------------------------------------
# McpResponse helpers
# ---------------------------------------------------------------------------
def _mcp_success(
    tool: str,
    data: object,
    *,
    canonical_tool: str | None = None,
    deprecated_tool: bool | None = None,
    use_instead: str | None = None,
    source: str = "yahoo_finance",
    data_date: str | None = None,
    cache_hit: bool = False,
    warnings: list[object] | None = None,
) -> str:
    if not _ENVELOPE_V2:
        return data if isinstance(data, str) else _dumps(data)
    return _dumps({
        "ok": True,
        "data": data if not isinstance(data, str) else json.loads(data),
        "meta": _base_meta(
            tool,
            canonical_tool=canonical_tool,
            deprecated_tool=deprecated_tool,
            use_instead=use_instead,
            source=source,
            data_date=data_date,
            cache_hit=cache_hit,
            warnings=warnings,
        ),
        "error": None,
    })


_DATA_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}")


def _payload_data_date(data: object) -> str | None:
    """meta.dataDate from the payload's own dataDate (YYYY-MM-DD), as the Worker sets it."""
    if not isinstance(data, dict):
        return None
    value = data.get("dataDate")
    return value[:10] if isinstance(value, str) and _DATA_DATE_RE.match(value) else None


def _base_meta(
    tool: str,
    *,
    canonical_tool: str | None = None,
    deprecated_tool: bool | None = None,
    use_instead: str | None = None,
    source: str = "yahoo_finance",
    data_date: str | None = None,
    cache_hit: bool = False,
    warnings: list[object] | None = None,
) -> dict:
    return {
        "tool": tool,
        **({"canonicalTool": canonical_tool} if canonical_tool is not None else {}),
        **({"deprecatedTool": deprecated_tool} if deprecated_tool is not None else {}),
        **({"useInstead": use_instead} if use_instead is not None else {}),
        "source": source,
        "dataDate": data_date,
        "serverVersion": SERVER_VERSION,
        "cacheHit": cache_hit,
        # The local server reports only its own tool-result cache hits.
        "cacheSource": "memory" if cache_hit else None,
        "warnings": warnings or [],
    }


def _mcp_failure(
    tool: str,
    code: str,
    message: str,
    *,
    source: str = "yahoo_finance",
    data_date: str | None = None,
    meta_extra: dict | None = None,
) -> str:
    # Provider request URLs never reach callers, whichever path built the failure (4.0.2, PY-8).
    message = _clean_provider_message(message) if isinstance(message, str) else message
    error_payload = {
        "code": code,
        "message": message,
    }
    diagnostics = None
    if meta_extra:
        if "error_extra" in meta_extra:
            error_payload.update(meta_extra["error_extra"])
            meta_extra = {k: v for k, v in meta_extra.items() if k != "error_extra"}
        if "diagnostics" in meta_extra:
            diagnostics = meta_extra["diagnostics"]
            meta_extra = {k: v for k, v in meta_extra.items() if k != "diagnostics"}

    payload = {
        "ok": False,
        "data": None,
        "meta": {
            "tool": tool,
            "source": source,
            "dataDate": data_date,
            "serverVersion": SERVER_VERSION,
            "cacheHit": False,
            "cacheSource": None,
            "warnings": [],
        },
        "error": error_payload,
    }
    if meta_extra:
        payload["meta"].update(meta_extra)
    if diagnostics is not None:
        payload["diagnostics"] = diagnostics

    if not _ENVELOPE_V2:
        ret = {"error": True, "code": code, "message": message}
        if "fallbackSuggested" in error_payload:
            ret["fallbackSuggested"] = error_payload["fallbackSuggested"]
        if "retryable" in error_payload:
            ret["retryable"] = error_payload["retryable"]
        return _dumps(ret)
    return _dumps(payload)


import re

# ---------------------------------------------------------------------------
# Envelope V2 standardization helper
# ---------------------------------------------------------------------------
def _is_price_bar(val: dict) -> bool:
    return "open" in val and "high" in val and "low" in val and "close" in val


def _source_rows_as_cells(source_rows: object) -> list[list[str]]:
    """Table evidence rows as cell strings (the Worker's sourceRowsAsCells): a flat list of strings is one row, a list of lists is several rows, other shapes give none."""
    if not isinstance(source_rows, list) or not source_rows:
        return []

    def cell(c: object) -> str:
        return "" if c is None else str(c)

    if all(isinstance(r, str) for r in source_rows):
        return [[cell(c) for c in source_rows]]
    if all(isinstance(r, list) for r in source_rows):
        return [[cell(c) for c in r] for r in source_rows]
    return []


# ---------------------------------------------------------------------------
# Confidence levels (3.0.0, F20). Mirrors worker/src/response.ts.
# ---------------------------------------------------------------------------
# confidence holds only HIGH, MEDIUM or LOW, or None when there is no value to be confident in. A status string
# that producers used to carry in confidence (EXTRACTION_FAILED, NOT_DISCLOSED, ...) moves to the object's status
# when it has none.
CONFIDENCE_LEVELS = frozenset({"HIGH", "MEDIUM", "LOW"})

# Tools whose payload is a stored evidence cut, returned verbatim so its SHA-256 still verifies.
VERBATIM_CONFIDENCE_TOOLS = frozenset({"get_evidence_cut"})


def normalize_status_confidence(value, depth: int = 0):
    """Rewrites, in place, every ``confidence`` string that is not a level: it becomes None, and the string moves to
    ``status`` (appended) when the object has no ``status`` key. Returns the value it was given."""
    if depth > 64 or value is None or not isinstance(value, (dict, list)):
        return value
    if isinstance(value, list):
        for item in value:
            normalize_status_confidence(item, depth + 1)
        return value
    conf = value.get("confidence")
    if isinstance(conf, str) and conf not in CONFIDENCE_LEVELS:
        if "status" not in value and conf != "":
            value["status"] = conf
        value["confidence"] = None
    for inner in list(value.values()):
        if isinstance(inner, (dict, list)):
            normalize_status_confidence(inner, depth + 1)
    return value


def _confidence_levels(tool: str, data):
    """The F20 rule over a whole payload, except a stored evidence cut (returned verbatim)."""
    return data if tool in VERBATIM_CONFIDENCE_TOOLS else normalize_status_confidence(data)


def _legacy_confidence_text(tool: str, raw: str) -> str:
    """The legacy envelope's payload text with the F20 rule applied; unchanged when there is nothing to rewrite."""
    if tool in VERBATIM_CONFIDENCE_TOOLS or '"confidence"' not in raw:
        return raw
    try:
        parsed = json.loads(raw)
    except ValueError:
        return raw
    before = json.dumps(parsed)
    after = json.dumps(normalize_status_confidence(parsed))
    return raw if after == before else after


def _enrich_facts(val, parent_source_type=None, parent_confidence=None, is_metric=False):
    if isinstance(val, dict):
        # OHLC price bars carry high/low keys but are raw exchange prices, not
        # extracted facts that need evidence tagging.
        if _is_price_bar(val):
            return val
        # Evidence payloads (2.5.0) are returned verbatim: an evidence cut's hash
        # covers exactly these fields, and provider figures carry their own states.
        if val.get("decisionUse") == "EVIDENCE_ONLY" or str(val.get("schema") or "").startswith("yfmcp.evidence"):
            return val
        is_fact = "value" in val or "low" in val or "high" in val or "valueRatio" in val or "valuePct" in val or is_metric
        
        if is_fact:
            has_explicit_decision_grade = "decisionGrade" in val
            own_conf = val.get("confidence")
            conf = own_conf or parent_confidence
            if not conf:
                # An untagged fact with a value is LOW (2.21.0). Without a value there is no confidence to
                # state (3.0.0, F20).
                has_value = val.get("value") is not None or val.get("low") is not None or val.get("valueRatio") is not None
                conf = "LOW" if has_value else None
            if conf is not None:
                conf = str(conf).upper()
                if conf not in CONFIDENCE_LEVELS:
                    # A status string in confidence (F20): it moves to status, and confidence is None.
                    if isinstance(own_conf, str) and own_conf != "" and "status" not in val:
                        val["status"] = own_conf
                    conf = None

            val["confidence"] = conf
            
            urls = []
            source_evidence = val.get("sourceEvidence")
            preserve_decision_grade_xbrl_evidence = (
                val.get("decisionGrade") is True
                and isinstance(source_evidence, dict)
                and "XBRL" in str(val.get("extractionMethod") or "").upper()
            )
            if preserve_decision_grade_xbrl_evidence:
                val["evidence"] = dict(source_evidence)
                url = source_evidence.get("url") or source_evidence.get("documentUrl")
                if url:
                    urls.append(str(url))
            else:
                orig_ev = val.get("evidence")
                ev_list = []
                if isinstance(orig_ev, list):
                    ev_list = orig_ev
                elif orig_ev:
                    ev_list = [orig_ev]

                standardised_ev = []
                for ev in ev_list:
                    if isinstance(ev, dict):
                        url = ev.get("url") or ev.get("documentUrl") or None
                        if url:
                            urls.append(str(url))
                        # sourceRows is one flat row of cells or a list of rows; rowLabel is the first
                        # cell of the first row and rawRow joins cells with " | " and rows with "; ".
                        table_rows = _source_rows_as_cells(ev.get("sourceRows"))
                        first_source_row = table_rows[0][0] if table_rows and table_rows[0] and table_rows[0][0] else None
                        joined_source_rows = "; ".join(" | ".join(row) for row in table_rows) if table_rows else None
                        standardised_ev.append({
                            "url": url,
                            "sourceType": ev.get("sourceType") or None,
                            "filingType": ev.get("filingType") or None,
                            "accessionNumber": ev.get("accessionNumber") or None,
                            "filingDate": ev.get("filingDate") or None,
                            "publishedAt": ev.get("publishedAt") or None,
                            "retrievedAt": ev.get("retrievedAt") or None,
                            "excerpt": ev.get("excerpt") or None,
                            "concept": ev.get("concept") or None,
                            "periodEnd": ev.get("periodEnd") or None,
                            "tableIndex": ev.get("tableIndex") or ev.get("sourceTableId") or None,
                            "rowLabel": ev.get("rowLabel") or first_source_row or None,
                            "columnLabel": ev.get("columnLabel") or None,
                            "rawRow": ev.get("rawRow") or joined_source_rows or None,
                        })
                    elif isinstance(ev, str):
                        if ev.startswith("http"):
                            urls.append(ev)
                        standardised_ev.append({
                            "url": ev if ev.startswith("http") else None,
                            "sourceType": None,
                            "filingType": None,
                            "accessionNumber": None,
                            "filingDate": None,
                            "publishedAt": None,
                            "retrievedAt": None,
                            "excerpt": None,
                            "concept": None,
                            "periodEnd": None,
                            "tableIndex": None,
                            "rowLabel": None,
                            "columnLabel": None,
                            "rawRow": ev,
                        })
                # A row with no populated field is not evidence (fail-closed results).
                standardised_ev = [row for row in standardised_ev if any(v is not None for v in row.values())]
                val["evidence"] = standardised_ev if standardised_ev else None

            inferred_source_type = None
            for url in urls:
                url_lower = url.lower()
                if "sec.gov" in url_lower:
                    if "companyfacts" in url_lower or "submissions" in url_lower or ".xml" in url_lower:
                        inferred_source_type = "sec_xbrl"
                        break
                    elif "ix?doc=" in url_lower or "index" in url_lower:
                        inferred_source_type = "sec_table"
                        break
                    else:
                        inferred_source_type = "sec_filing"
                        break
                elif "yahoo.com" in url_lower:
                    inferred_source_type = "yahoo"
                    break
                elif "ir." in url_lower or "investor" in url_lower:
                    inferred_source_type = "company_ir"
                    break
                elif url_lower.startswith("http"):
                    inferred_source_type = "unknown"
                    break

            if not inferred_source_type:
                inferred_source_type = parent_source_type

            if not inferred_source_type:
                ext_method = str(val.get("extractionMethod") or "").upper()
                if "XBRL" in ext_method or "COMPANYFACTS" in ext_method:
                    inferred_source_type = "sec_xbrl"
                elif "HTML" in ext_method or "TABLE" in ext_method:
                    inferred_source_type = "sec_table"
                elif "TEXT" in ext_method:
                    inferred_source_type = "sec_filing"

            if not inferred_source_type:
                inferred_source_type = "unknown"

            val["sourceType"] = val.get("sourceType") or inferred_source_type
            val["evidenceRequired"] = True
            if not has_explicit_decision_grade:
                val["decisionGrade"] = False
            
        source_type = val.get("source") or val.get("sourceType") or parent_source_type
        # A fact passes its own resolved confidence (None included) to its children.
        confidence = val.get("confidence") if is_fact else (val.get("confidence") or parent_confidence)

        for k, v in list(val.items()):
            if k in {"confidence", "sourceType", "evidenceRequired", "decisionGrade", "evidence", "sourceEvidence", "xbrlContext", "calculation"}:
                continue
            child_is_metric = is_fact or k in {"metrics", "actual", "estimate", "revenue", "epsDiluted", "grossMargin", "operatingIncome", "freeCashFlow", "capex", "eps"}
            val[k] = _enrich_facts(v, parent_source_type=source_type, parent_confidence=confidence, is_metric=child_is_metric)
            
    elif isinstance(val, list):
        return [_enrich_facts(item, parent_source_type, parent_confidence, is_metric) for item in val]
        
    return val


def _wrap_envelope_v2(
    tool_name: str,
    data: dict | list | None,
    *,
    warnings: list[dict] | None = None,
    error: str | None = None,
    error_code: str | None = None,
    meta_extra: dict | None = None,
) -> str:
    """
    Returns a JSON-encoded MCP Envelope V2 string.

    Shape:
    {
      "ok": true | false,
      "data": <payload>,          # present when ok=true
      "error": "<message>",       # present when ok=false
      "errorCode": "<CODE>",      # present when ok=false
      "meta": {
        "tool": "<tool_name>",
        "generatedAt": "<ISO-UTC>",
        "warnings": [ { "code": str, "message": str } ]
      }
    }
    """
    generated_at = datetime.datetime.now(tz=datetime.timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    meta: dict = {
        "tool": tool_name,
        "generatedAt": generated_at,
        "warnings": warnings or [],
    }
    if meta_extra:
        meta.update(meta_extra)

    if error is not None:
        error_payload = {
            "code": error_code or "UNKNOWN_ERROR",
            "message": error,
        }
        diagnostics = None
        if meta_extra:
            if "error_extra" in meta_extra:
                error_payload.update(meta_extra["error_extra"])
                # Clean up to avoid duplicate keys in meta
                meta_extra = {k: v for k, v in meta_extra.items() if k != "error_extra"}
            if "diagnostics" in meta_extra:
                diagnostics = meta_extra["diagnostics"]
                meta_extra = {k: v for k, v in meta_extra.items() if k != "diagnostics"}
            meta.update(meta_extra)

        resp = {
            "ok": False,
            "error": error_payload,
            "errorCode": error_code or "UNKNOWN_ERROR",
            "data": None,
            "meta": meta,
        }
        if diagnostics is not None:
            resp["diagnostics"] = diagnostics

        return _dumps(resp)

    enriched_data = _enrich_facts(data)
    return _dumps({
        "ok": True,
        "data": enriched_data,
        "error": None,
        "errorCode": None,
        "meta": meta,
    })


# ---------------------------------------------------------------------------
# Tool-boundary envelope (parity with the Worker's callTool/mcpSuccess)
# ---------------------------------------------------------------------------
# Matches an HTTP 429 status ("error 429", "HTTP 429", "status: 429"). A bare
# "429" substring test also matched tickers and timestamps inside URLs quoted
# in provider exception text, reporting ordinary failures as rate limits.
_HTTP_429_PATTERN = re.compile(r"\b(?:error|http|status)[:\s]*429\b")

# Legacy {"error": true, ...} fields carried into the V2 error object.
_LEGACY_ERROR_FIELDS = (
    "retryable",
    "fallbackSuggested",
    "recommendedNextAction",
    "missingParams",
    "invalidParams",
    "unexpectedParams",
    "expectedParams",
)


# A data provider's request URL (Yahoo, Alpha Vantage, Finnhub) is not for callers: it can carry an API key, and it
# buries the error text (4.0.2, F75 messages). SEC document URLs are public and stay.
_PROVIDER_URL_RE = re.compile(r"https?://(?:[a-z0-9-]+\.)*(?:yahoo\.com|alphavantage\.co|finnhub\.io)(?::\d+)?[/?#]\S+", re.I)


def _clean_provider_message(message: str) -> str:
    """The Worker's cleanProviderMessage (4.0.2, F75): the message without provider request URLs."""
    if not _PROVIDER_URL_RE.search(message):
        return message
    cleaned = re.sub(r"\s+([;,.])", r"\1", re.sub(r"\s+", " ", _PROVIDER_URL_RE.sub(" ", message))).strip()
    cleaned = re.sub(r"[\s:]+$", "", cleaned)
    return cleaned or "The upstream data provider request failed."


def _classify_error_message(message: str) -> tuple[str, bool] | None:
    """(code, retryable) for an error payload that carries only a message: a provider
    429 is a retryable RATE_LIMIT and a timeout a retryable PROVIDER_TIMEOUT, as the
    Worker's classifyErrorMessage decides. None when the message names neither."""
    lower = message.lower()
    if "rate limit" in lower or _HTTP_429_PATTERN.search(lower):
        return ErrorCode.RATE_LIMIT, True
    if "timeout" in lower or "timed out" in lower:
        return ErrorCode.PROVIDER_TIMEOUT, True
    return None


def _thrown_error_failure(tool: str, exc: BaseException) -> str:
    """Failure envelope for an exception a handler raised (4.0.2, PY-2), as the Worker's callToolResultInScope maps it."""
    raw_message = str(exc)
    lower = f"{type(exc).__name__} {raw_message}".lower()
    status = getattr(exc, "status", None)
    if status is None:
        status = getattr(exc, "code", None)
    if "unknown tool" in lower or "unknown grouped tool" in lower:
        return _mcp_failure(tool, ErrorCode.INPUT_VALIDATION_ERROR, "Unknown tool name.")
    if "ticker_not_found" in lower or "api error 404" in lower or "no data found for ticker" in lower:
        return _mcp_failure(tool, ErrorCode.TICKER_NOT_FOUND, "No provider data was found for the requested ticker.",
                            meta_extra={"retryable": False})
    if status == 429 or "rate limit" in lower or "rate_limit" in lower or _HTTP_429_PATTERN.search(lower):
        return _mcp_failure(tool, ErrorCode.RATE_LIMIT, "The upstream data provider rate limit was reached. Retry later.",
                            meta_extra={"retryable": True})
    if "timeout" in lower or "timed out" in lower or "abort" in lower:
        return _mcp_failure(tool, ErrorCode.PROVIDER_TIMEOUT, "The upstream data provider timed out. Retry this request.",
                            meta_extra={"retryable": True})
    return _mcp_failure(tool, ErrorCode.PROVIDER_ERROR, "The upstream data provider request failed.",
                        meta_extra={"retryable": False})


def _legacy_text_failure(tool: str, text: str) -> str | None:
    """Failure envelope for a plain-text legacy error, or None if text is not one."""
    text = text.strip()
    lower = text.lower()
    if not (
        lower.startswith("error")
        or (lower.startswith("company ticker") and "not found" in lower)
    ):
        return None
    if lower.startswith("error: invalid") or " is required" in lower:
        code = ErrorCode.INPUT_VALIDATION_ERROR
    elif "no option" in lower:
        code = ErrorCode.NO_OPTIONS_DATA
    elif "not found" in lower:
        code = ErrorCode.TICKER_NOT_FOUND
    elif "rate limit" in lower or _HTTP_429_PATTERN.search(lower):
        code = ErrorCode.RATE_LIMIT
    elif "timeout" in lower or "timed out" in lower:
        code = ErrorCode.PROVIDER_TIMEOUT
    else:
        code = ErrorCode.PROVIDER_ERROR
    return _mcp_failure(tool, code, _clean_provider_message(text))


def _success_meta(tool: str, **kwargs) -> dict:
    """Base meta for a success envelope, with the status-table entry for the tools that carry one (3.7.0)."""
    meta = _base_meta(tool, **kwargs)
    meta.update(copy.deepcopy(TOOL_RELIABILITY_STATUS.get(tool, {})))
    return meta


def _envelope_tool_result(tool: str, result: object) -> object:
    """Return a tool's raw result in the V2 envelope, as the Worker does.

    Applied once per MCP tool call so local responses share the hosted shape:
    existing envelopes gain any missing base meta, legacy ``{"error": true}``
    payloads and plain-text errors become failure envelopes, and everything
    else becomes ``{"ok": true, "data": ...}`` with fact enrichment. With
    MCP_ENVELOPE_V2 disabled the raw result is returned unchanged.
    """
    from yfmcp.evidence import with_authority_boundary

    result = with_authority_boundary(tool, result)
    if not isinstance(result, str):
        return result
    if not _ENVELOPE_V2:
        return _legacy_confidence_text(tool, result)
    text = result.strip()
    try:
        parsed = json.loads(text)
    except ValueError:
        parsed = text
    if isinstance(parsed, str):
        failure = _legacy_text_failure(tool, parsed)
        if failure is not None:
            return failure
        return _dumps({"ok": True, "data": parsed, "meta": _success_meta(tool), "error": None})
    if isinstance(parsed, dict):
        if isinstance(parsed.get("ok"), bool) and ("data" in parsed or "error" in parsed):
            inner_meta = parsed.get("meta") if isinstance(parsed.get("meta"), dict) else {}
            # The Worker's status-table entry lands after the base keys and wins over the inner meta, ok or not.
            status = copy.deepcopy(TOOL_RELIABILITY_STATUS.get(tool, {}))
            parsed["meta"] = {**_base_meta(tool), **status, **inner_meta, **status}
            if "cacheSource" not in inner_meta:
                parsed["meta"]["cacheSource"] = "memory" if parsed["meta"].get("cacheHit") is True else None
            if parsed["meta"].get("dataDate") is None:
                parsed["meta"]["dataDate"] = _payload_data_date(parsed.get("data"))
            if parsed["ok"] is True:
                # Payload notices (``_warnings``, 3.1.0) move to meta.warnings and never stay in data.
                payload_warnings = lift_payload_warnings(parsed.get("data"))
                if payload_warnings:
                    existing = parsed["meta"].get("warnings")
                    parsed["meta"]["warnings"] = [*(existing if isinstance(existing, list) else []), *payload_warnings]
                parsed["data"] = _confidence_levels(tool, _enrich_facts(parsed.get("data")))
            return _dumps(parsed)
        if parsed.get("error") is True:
            meta_extra: dict = {}
            error_extra = {k: parsed[k] for k in _LEGACY_ERROR_FIELDS if k in parsed}
            if error_extra:
                meta_extra["error_extra"] = error_extra
            if "diagnostics" in parsed:
                meta_extra["diagnostics"] = parsed["diagnostics"]
            message = _clean_provider_message(str(parsed.get("message") or "Tool returned a legacy error without details."))
            classified = None if parsed.get("code") else _classify_error_message(message)
            if classified is not None:
                meta_extra["retryable"] = classified[1]
            elif isinstance(parsed.get("retryable"), bool):
                # A handler's own retryable lands in meta as well as error, as the Worker's mcpFailureResult puts
                # metaExtra in both (4.0.2, PY-13: F70's TICKER_NOT_FOUND carried error.retryable only).
                meta_extra["retryable"] = parsed["retryable"]
            return _mcp_failure(
                tool,
                str(parsed.get("code") or (classified[0] if classified else ErrorCode.PROVIDER_ERROR)),
                message,
                meta_extra=meta_extra or None,
            )
    payload_warnings = lift_payload_warnings(parsed)
    data = _confidence_levels(tool, _enrich_facts(parsed))
    meta = _success_meta(tool, data_date=_payload_data_date(parsed))
    if payload_warnings:
        meta["warnings"] = [*meta.get("warnings", []), *payload_warnings]
    return _dumps({"ok": True, "data": data, "meta": meta, "error": None})


def _budget_guarded_result(tool: str, result: object, *, refusals: int, exhausted: bool) -> object:
    """Report a spent subrequest budget on an enveloped tool result (2.11.0), as the Worker does.

    A failed call whose invocation had a budget refusal fails with PROVIDER_BUDGET_EXHAUSTED, retryable,
    RETRY_LATER, whatever its own error path called it. A response in an invocation where the guard refused a
    fetch carries one PROVIDER_BUDGET_EXHAUSTED row in meta.warnings. Anything else is returned untouched.
    """
    if (refusals <= 0 and not exhausted) or not isinstance(result, str):
        return result
    try:
        value = json.loads(result)
    except ValueError:
        return result
    if not isinstance(value, dict):
        return result
    if refusals > 0 and (value.get("ok") is False or value.get("error") is True):
        value = json.loads(_mcp_failure(
            tool,
            ErrorCode.PROVIDER_BUDGET_EXHAUSTED,
            f"The per-request subrequest budget ({SUBREQUEST_BUDGET} of {SUBREQUEST_LIMIT}) was spent before this request could complete. Retry later.",
            meta_extra={"retryable": True, "recoveryAction": "RETRY_LATER"},
        ))
        if not isinstance(value, dict):
            return _dumps(value)
    if not exhausted:
        return _dumps(value)
    meta = value.get("meta")
    warnings = meta.get("warnings") if isinstance(meta, dict) else None
    if not isinstance(warnings, list):
        return _dumps(value) if refusals > 0 else result
    if not any(isinstance(w, dict) and w.get("code") == SUBREQUEST_BUDGET_WARNING["code"] for w in warnings):
        meta["warnings"] = [*warnings, dict(SUBREQUEST_BUDGET_WARNING)]
    return _dumps(value)
