# Modernization Assessment — yahoo-finance-mcp

Assessed 2026-12-23 at `f3b5a62` (release 4.1.0, after the PR 373 refactor and the PR 372 sign-in merge), with code-modernization plugin 1.2.0. This replaces the first assessment of 2026-10-14 (`f122d0e`, release 2.5.33; see this file's git history). The scope, constraints and off-limits list in `PREFLIGHT.md` still apply. A fresh business-rule extraction was skipped by the owner's choice, since behaviour has not changed in a way that needs it.

## Executive Summary

yahoo-finance-mcp is an MCP server with 97 tools in 12 groups for market and SEC data, still implemented twice with strict output parity: a Python stdio server (`server.py` + `yfmcp/`) and a TypeScript Cloudflare Worker (`worker/src/`). It is about **64 KSLOC of production code** (Python 32.6k, TS 31.5k), up 8% from October, mostly because the two god files were split into matching domain modules. **The structural debt the October assessment led with is gone**: `server.py` is 460 lines and `yahoo-finance.ts` 348, no function in either runtime has CCN ≥ 100, news and events have their own modules, a behaviour parity harness exists, and both October High security findings are closed. What remains is second-order: oversized domain modules (`sec.*`, `capital_structure.*`, over 3k lines each), swallowed errors with no logging in Python, one parity break in the Python SEC section and table tools, and a few Medium security items around the new sign-in (the token is still accepted in the URL path, the OAuth endpoints have no rate limit, and preview URLs run with production secrets). **Recommendation: keep refactoring in place on the same stack.** No platform move is due; Python 3.11 loses security support on 31 Oct 2027, so a Python uplift belongs in 2027.

## What changed since the October assessment

| Area | October 2026 (2.5.33) | Now (4.1.0) |
|---|---|---|
| God files | `server.py` 12.5k lines, `yahoo-finance.ts` 17.8k | 460 and 348 lines (entry wiring and a re-export file) |
| Function complexity | 46 functions CCN ≥ 50, top CCN 179 (lizard) | 44 functions CCN ≥ 50 (22 per runtime), top CCN 99 (Python) / 91 (TS), none ≥ 100 |
| Tool dispatch | 104-case `_dispatchTool` switch | `TOOL_HANDLERS` map of 97 entries |
| News/events | no module in either runtime | `yfmcp/tools/news.py` + `yfmcp/news/`, `worker/src/news.ts` + `worker/src/news/` |
| Cross-runtime coupling | Python read `worker/src/*.json` at run time; lazy `import server` cycle | shared JSON in `yfmcp/data/`, imported by the Worker at build time; no module imports `server` |
| Parity tests | mostly source-text regexes | behaviour harness `scripts/test_parity_harness.py` with 50 case files; 26 test files still read source text |
| Security | 2 High (open fetch proxy, no auth on `/mcp`), 13 Medium/Low | 10 of 15 October items fixed, 3 partly, 2 open; the new sign-in adds 4 Medium items |
| Dependencies | 38 known vulnerabilities in 9 Python packages; CI ignored the lockfile | lockfile upgraded, hashed installs, `pip-audit` and `npm audit` gate CI |
| MCP SDK use | private internals, `mcp[cli]>=1.6,<3` | public `MCPServer` subclass, `mcp[cli]>=2.2,<3` |
| Auth | none | owner token, personal keys (KV + Durable Object limits) and Cloudflare Access sign-in; the last two are dormant until bindings are added |

## System Inventory

Tool: own counters, because `scc`, `cloc` and `lizard` are not installed here (installing `lizard`, which the repo lists, waits on the owner's yes). Code lines are physical lines minus blanks and full-line comments. Complexity is McCabe cyclomatic complexity from an AST walk (Python `ast`, TypeScript compiler API), close to but not identical with lizard, so October's lizard figures compare only roughly. Excludes `node_modules`, `__pycache__`, `analysis/`.

**Whole repository**

| Language | Files | Lines | Blanks | Code (approx.) |
|---|---:|---:|---:|---:|
| Python | 219 | 100,621 | 13,248 | 82,827 |
| TypeScript | 66 | 37,209 | 2,354 | 31,479 |
| JavaScript | 5 | 28,521 | 75 | 28,286 |
| Markdown | 15 | 5,760 | 524 | 5,236 |
| JSON | 29 | 3,437 | 28 | 3,409 |
| YAML / TOML | 9 | 993 | 187 | 806 |
| **Total** | **343** | **176,541** | **16,416** | **152,043** |

28,322 of the JavaScript lines are one stray committed bundle, `worker/.edge-cache-test-plaiee43/index.js` (Debt #3). Without it the repository is about 124 KSLOC.

**Production code only** (excludes `scripts/` tests, `docs/`, `fixtures/`, `worker/scripts/`, test shims): Python 65 files / 32,611 SLOC; TypeScript 66 files / 31,479 SLOC. **64.1 KSLOC.**

**Largest production files**

| File | Code lines |
|---|---:|
| `yfmcp/tools/sec.py` | 3,109 |
| `worker/src/sec.ts` | 3,025 |
| `yfmcp/capital_structure.py` | 2,923 |
| `yfmcp/tools/pricing.py` | 2,653 |
| `worker/src/capital-structure.ts` | 2,639 |
| `worker/src/pricing.ts` | 2,576 |
| `worker/src/earnings.ts` | 2,292 |
| `yfmcp/tools/earnings.py` | 2,228 |

**Highest-complexity functions** (Python 1,376 functions, mean CCN 8.8; TS 2,803 functions, mean 4.7)

| CCN | Lines | Function | File |
|---:|---:|---|---|
| 99 | 128 | `evidence_quality` | `yfmcp/evidence.py:967` |
| 94 | 158 | `_enrich_facts` | `yfmcp/envelope.py:303` |
| 91 | 313 | `searchFilingText` | `worker/src/sec.ts:1456` |
| 90 | 229 | `dilutionBridge` | `worker/src/capital-structure.ts:1885` |
| 87 | 123 | `_convertibles_component` | `yfmcp/capital_structure.py:1428` |
| 87 | 240 | `computeSourceStatus` | `worker/src/news.ts:336` |
| 82 | 250 | `extract_exposure` | `yfmcp/tools/exposure.py:1472` |
| 78 | 183 | `extractChinaExposure` | `worker/src/exposure.ts:1512` |
| 74 | 215 | `compare_earnings_actual_vs_estimate` | `yfmcp/tools/earnings.py:1017` |
| 73 | 223 | `get_market_snapshot` | `yfmcp/tools/pricing.py:1854` |

0 functions have CCN ≥ 100; 44 have CCN ≥ 50; 286 have CCN ≥ 20.

### Technology fingerprint

| Area | Evidence |
|---|---|
| Languages / runtimes | Python ≥3.11 (`pyproject.toml`, `.python-version` 3.11; CI 3.11, `reconciliation.yml` 3.12). TypeScript 7.0.2 (lockfile) on Cloudflare Workers, `compatibility_date = 2026-09-21`, `nodejs_als`; CI Node 24 |
| Frameworks | Python: `mcp[cli]>=2.2,<3` (lock 2.3.0) as a public `MCPServer` subclass, `yfinance>=1.4.1` (lock 1.7.0). TS: hand-rolled JSON-RPC handler (`mcp.ts`), `@cloudflare/workers-oauth-provider` 1.4.2 for sign-in |
| Build / deps | `uv.lock` with hashed `uv export --frozen` installs; `worker/package-lock.json`, `npm ci --ignore-scripts`; wrangler 4.173.1; deploy = version upload, candidate smoke, promote (`deploy-worker.yml`) |
| Data stores | No database. R2 `yfmcp-evidence` (Worker) / `YFMCP_EVIDENCE_DIR` (Python) evidence store. Sign-in adds KV `OAUTH_KV`, `ACCESS_KEYS` and a `KeyUsage` Durable Object, none bound in `wrangler.toml` yet. Shared JSON registries in `yfmcp/data/` and `tool_catalog.json` |
| Integration points | Upstream: SEC (`www.sec.gov`, `data.sec.gov`, `efts.sec.gov`), Yahoo, GlobeNewswire/Cision, company IR pages (registry allow-list), Finnhub, Alpha Vantage, Marketaux, Companies House, Thai SEC, Cloudflare Access OIDC. Downstream: stdio (Python); HTTP `/mcp` with Bearer, path token, personal key or OAuth (Worker) |
| Config / secrets | `EDGAR_CONTACT_EMAIL`, provider keys, `MCP_TOKEN`, `AUDIT_TOKEN`, `MCP_AUTH_MODE` (`enforce`), `OAUTH_*`, `TOOL_MODE`, `MCP_ENVELOPE_V2` |
| Tests | 111 files in `scripts/`; behaviour parity harness with 50 case files; acceptance suite 85 suites / 3,551 tests in CI (PR 373 run). No line-coverage tooling |

## Architecture at a Glance

Diagram: `ARCHITECTURE.mmd` (12 domains, 5 clusters). The contract is identical in `tool_catalog.json`, the Python registry and the Worker `TOOL_HANDLERS`: **97 tools in 12 groups**.

| # | Domain | Python | TypeScript | LOC Py / TS |
|---|---|---|---|---|
| 1 | Entry, protocol and tool contract | `server.py`, `tool_groups.py`, `yfmcp/app.py`, `schemas.py`, `envelope.py`, `validation.py`, `deprecations.py`, `labels.py`, `tools/system.py` | `index.ts`, `mcp.ts`, `tools.ts`, `schemas.ts`, `response.ts`, `validate.ts`, `tool-catalog.ts`, `deprecations.ts`, `labels.ts` | 3,351 / 4,133 |
| 2 | Access control and sign-in | none (stdio) | `auth.ts`, `oauth.ts`, `oauth-upstreams.ts`, `access-keys.ts` | 0 / 926 |
| 3 | Runtime platform (cache, budget, outbound allow-list, telemetry) | `cache.py`, `url_policy.py`, `util.py`, `data/` | `cache.ts`, `request-context.ts`, `url-policy.ts`, `telemetry.ts`, `batch.ts`, `util.ts` | 1,128 / 1,068 |
| 4 | Provider clients and parsing | `clients/*`, `parsing/*` | `clients/*` | 2,492 / 1,695 |
| 5 | Market data (pricing, options, screening) | `tools/pricing.py`, `pricing_notices.py`, `exchange_calendars.py` | `pricing.ts`, `pricing-notices.ts`, `exchange-calendars.ts`, `yahoo-finance.ts` (re-exports) | 3,268 / 3,386 |
| 6 | Fundamentals and analyst | `tools/fundamentals.py` | `fundamentals.ts` | 2,483 / 1,751 |
| 7 | SEC filings (retrieval, search, XBRL facts) | `tools/sec.py`, `filing_search.py`, `sec_facts.py`, `companyfacts_coverage.py`, `fiscal_calendar.py` | matching `.ts` modules | 5,220 / 4,746 |
| 8 | SEC extractors, exposure, capital structure | `tools/exposure.py`, `extraction_rules.py`, `exposure_presets.py`, `capital_structure.py`, `share_scenarios.py`, `funding_schedule.py`, `driver_ledger.py` | matching `.ts` modules | 7,433 / 6,934 |
| 9 | Earnings, guidance, transcripts | `tools/earnings.py`, `guidance_history.py`, `earnings_period.py` | `earnings.ts`, `guidance-history.ts`, `earnings-period.ts`, `transcript-contract.ts` | 3,073 / 3,133 |
| 10 | News and public events | `tools/news.py`, `news/` (7 providers) | `news.ts`, `news/` (7 providers) | 4,370 / 3,667 |
| 11 | Valuation and evidence | `tools/valuation.py`, `valuation.py`, `valuation_history.py`, `metric_reconciliation.py`, `tools/evidence_pack.py`, `evidence.py`, `evidence_store.py` | matching `.ts` modules | 4,100 / 4,189 |
| 12 | Optional providers (Thai SEC; Alpha Vantage, Finnhub, Companies House) | `tools/thai_funds.py`, `tools/provider_gaps.py` | `sec-thailand.ts`, `providers.ts` | 1,798 / 1,514 |

LOC here are physical lines including comments and blanks.

**Structural observations**
- The domain modules now map 1:1 across runtimes. One leftover mismatch: the exhibit tools live in `yfmcp/tools/earnings.py:1253,1294` but in `worker/src/sec.ts:2931`; the catalog files them under SEC.
- **Import cycles:** Python has a lazy cycle among `yfmcp.tools.{earnings, sec, news, exposure}`, because `exposure.py:1154` and `news.py:1527` import `_resolve_ex991_url` from `tools/earnings.py`, which only re-exports it from `clients/edgar.py:579`. The Worker imports it from `clients/edgar.ts`. In TS, seven modules import constants back from the `yahoo-finance.ts` re-export file, and `news.ts` and `news/identity.ts` import each other.
- **Sign-in is dormant as configured:** `wrangler.toml` sets `OAUTH_UPSTREAM="access"` and `MCP_AUTH_MODE="enforce"` but binds no `OAUTH_KV`, `ACCESS_KEYS` or `USAGE`, so only the owner token works until those are added.
- **Dangling items:** `README.md:86` says "11 domain tools" and `tool_groups.py:351` says "113 … 11 grouped tools" (actual 97 in 12 groups); the instructions text at `server.py:414-424` lists 10 domains; `tool_groups.py` has a UTF-8 BOM and mis-decoded characters near line 346; the `auth.ts:4-7` header and the `index.ts:8-10` route list predate personal keys and OAuth; `server.py` carries about 359 unused imports, kept alive because tests import names from it.

## Production Runtime Profile

**No telemetry available here.** No APM or observability connector is connected, and Workers logs are not reachable from this environment (invocation logs were also turned off in 4.0.4). The repo now has `telemetry-export.yml` and `telemetry-compare.yml`; their exported wall time per tool would feed this section in a later run.

## Technical Debt

Ranked by remediation value. **[PLANNER]** marks fixes that change output, a warning code, an evidence threshold or a fallback order, which `CLAUDE.md` reserves for the owner.

1. **Python's SEC section and table tools resolve "latest filing" through a legacy function, which breaks parity for 20-F, 6-K, S-1 and amended filings.** `get_sec_filing_section` and `get_sec_filing_table` call `_resolve_latest_sec_doc_url` (`yfmcp/tools/sec.py:2378,2444`), which calls the unregistered `list_sec_filings` (`:2316`). That accepts only 10-K, 10-Q, 8-K and DEF 14A, exact case (`:90-93,122`). On any other form the failure is swallowed (`:2322`) and the string `"None"` is passed on as the URL (`:2380`), which gives INPUT_VALIDATION_ERROR. The Worker resolves any form through `listSecCompanyFilings` (`worker/src/tools.ts:401-410,951`). Fix: resolve through `list_sec_company_filings` as the Worker does, then remove `list_sec_filings` **[PLANNER: output changes for those forms]**. Traced from code; confirm live with a 20-F filer.
2. **Swallowed errors, and Python logs nothing.** 180 `except Exception` in Python, 75 followed directly by `pass`, `return` or `continue` (e.g. `yfmcp/tools/pricing.py:187,252,502,1075`, `clients/edgar.py:113,487`); no logger anywhere in the package. TS: 7 empty catches and 15 `.catch(() => null)` (e.g. `worker/src/sec.ts:323,849`, `clients/edgar.ts:467,512`, `index.ts:387`). Upstream breakage degrades data with no trace. Fix: one module logger in Python and a telemetry counter in TS, called from these handlers, with no payload change (new warning codes would be **[PLANNER]**).
3. **A stray test bundle is committed:** `worker/.edge-cache-test-plaiee43/`, holding `index.js` (a 28,322-line esbuild bundle of the 3.3.1 Worker), `harness.mjs`, and `entry.ts`, which leaks a local `/tmp/…` path. It is a leftover temp dir of `scripts/test_worker_yahoo_edge_cache.py:112`, committed in dd135b3 (3.3.1). Nothing references it, and it inflates every size metric. Fix: `git rm -r` it and ignore `worker/.edge-cache-test-*/`.
4. **Oversized domain modules and functions.** `yfmcp/tools/sec.py` (3,621 lines), `yfmcp/capital_structure.py` (3,567), `worker/src/sec.ts` (3,386), `worker/src/capital-structure.ts` (3,212), `worker/src/pricing.ts` (2,928). Ten Python functions exceed 200 lines (e.g. `get_earnings_call_transcript`, `earnings.py:2136`, 315 lines; `_collect_company_events`, `news.py:1046`, 312). Fix: split along client and domain seams, one function per PR, guarded by the parity harness.
5. **Duplicated JS-number helpers in Python, with differing behaviour.** `_js_num` (`extraction_rules.py:188`) and `_js_json_numbers` (`util.py:407`) lack the 1e21 guard, and `_js_num` prints 1e-7 as `1e-07`; two functions named `_js_number` disagree (string at `capital_structure.py:245`, float at `sec_facts.py:155`); `_js_round` (`parsing/extractors.py:236`) is another copy; a correct `_es_number` exists at `evidence.py:80`. Fix: one `yfmcp/jsnum.py` built on `_es_number` (**[PLANNER]** only for edge-value output changes).
6. **Same-name helpers with different behaviour inside each runtime.** TS: two exported `decodeHtmlEntities` (`filing-search.ts:95`, `clients/html.ts:106`) differ on unknown entities; `addYears`, `num`, `round` and `compactExcerpt` are repeated. Python: `_num` returns a bool in `metric_reconciliation.py:55` and `valuation_history.py:80` but a float in `valuation.py:56` and `share_scenarios.py:48`; `_add_years` and `_utc_now_iso` have three copies each. Fix: one exported helper per runtime; rename the bool `_num` to `_is_num`.
7. **`server.py` is a re-export facade with about 359 unused imports** (ruff F401; 442 across the package). Tests import `server` 97 times. Fix: point tests at the owning modules, then trim the facade to entry-point code.
8. **China exposure duplicates the generic exposure tool.** About 450 lines are duplicated per runtime (`yfmcp/tools/exposure.py:1266` vs `:1472`; `worker/src/exposure.ts:1512` vs `:1925`). The AXTI subsidiaries in `yfmcp/data/exposure-presets.json:8-9` are searched for every issuer, and only the first 3 named entities are searched (`exposure.py:1520`, `exposure.ts:1963`). Fix: make the China tool a preset over the generic one (**[PLANNER]** for any change to terms or the first-3 slice).
9. **Placeholder SEC contact used silently, and some URLs still scattered.** With `EDGAR_CONTACT_EMAIL` unset, both runtimes send `contact@example.com` (`yfmcp/clients/edgar.py:27`, `worker/src/clients/edgar.ts:30`), against SEC fair-access policy. Transcript and crumb URLs bypass the endpoint modules (`yfmcp/clients/yahoo_transcripts.py:31,32,371,374`; `worker/src/earnings.ts:522,564`; `worker/src/clients/yahoo.ts:54`). Fix: fail the deploy when the variable is unset; move the URLs into `endpoints.*`.
10. **Stale comments and compat code without a removal plan.** Comments still describe Yahoo "tab" fetches (`yfmcp/news/providers/yahoo.py:229,287`; `news.py:1085`) while both feeds read the same `yf.Search`, which is fetched twice per call (`news.py:1121`, `worker/src/news.ts:802,820`); `exposure-presets.json:3` says Python reads `worker/src`; the 1.x envelope can still be enabled with `MCP_ENVELOPE_V2=false` (`envelope.py:26`, `response.ts:47`). Fix: correct the comments, fetch the search once, and date the envelope removal **[PLANNER]**.

Just below the line: six `*ForTests` setters are exported from production modules, including auth (`oauth.ts:85`, `access-keys.ts:285,291,296`); Python's default date uses host-local `date.today()` (`fundamentals.py:890,1052`) while the Worker uses UTC (**[PLANNER]**); per-call `asyncio.run` in a thread remains (`yfmcp/app.py:92`, nested again at `news.py:1121`).

## Security Findings

**Hardcoded credentials: none found** in tracked files or git history; only fake test values (e.g. `scripts/test_provider_gap_routing.py:180` "pro…", `scripts/test_url_policy.py:200` "prov…"). No `SECRETS.local.md` is needed. The full ranked scan, dependency table and remediation log are in `SECURITY_FINDINGS.md`. No finding is Critical or High. Summary:

| ID | CWE | Sev. | file:line | Finding |
|---|---|---|---|---|
| SEC-01 | CWE-598 | Medium | `worker/src/auth.ts:27,82-85`; `oauth.ts:136` | The owner token and personal keys are still accepted as `/mcp/<token>`, even with sign-in on, and the 401 body advertises that form. Stored logs no longer record it, but live tail, preview versions and client configs still carry it |
| SEC-02 | CWE-770 | Medium | `worker/src/oauth.ts:187-214` | When sign-in is active, `/oauth/register` and `/authorize` are anonymous, have no rate limit and write to KV |
| SEC-03 | CWE-668 | Medium | `worker/wrangler.toml:6` | `preview_urls = true` keeps every uploaded version, including older weaker ones, reachable with production secrets |
| SEC-04 | CWE-770 | Medium | `worker/src/auth.ts:112`; `oauth.ts:163-174` | Owner-token and OAuth callers skip the per-person usage meter, so paid provider quota has no per-person cap |
| SEC-05 | CWE-522/250 | Low–Med | `.github/workflows/ir-source-discovery.yml:8-10,25,42` | Write token persisted while fetching arbitrary company sites; force-push |
| SEC-06 | CWE-1188 | Low | `worker/src/index.ts:150-153`; `auth.ts:113` | A missing `MCP_AUTH_MODE` falls back to "grace" with paid providers on |
| SEC-07 | CWE-918 | Low | `worker/src/oauth.ts:28,338` | The OAuth library may fetch caller-chosen client metadata URLs (unconfirmed) |
| SEC-08 | CWE-209 | Low | `worker/src/index.ts:370-376`; `mcp.ts:60-63` | Raw exception messages outside the tool wrapper |
| SEC-09 | CWE-400 | Low | `index.ts:306-309`; `news/providers/company-ir-page.ts:106-112`; `globenewswire.ts:131-137` | Chunked bodies buffered before the size check |
| SEC-10 | CWE-287 | Low | `worker/src/oauth-upstreams.ts:458-468` | A missing `email_verified` is treated as verified |
| SEC-11 | CWE-1188 | Low | `worker/src/clients/edgar.ts:30` | Placeholder EDGAR contact |
| SEC-12 | CWE-185 | Low | `worker/src/news.ts:1488` | Ticker unescaped in `new RegExp` (no ReDoS; `.` acts as a wildcard) |
| SEC-13 | CWE-1333 | Low | `uv.lock` | soupsieve 2.10 (3 advisories) is still locked for Python 3.11.0–3.11.4; CI and newer patch releases get 4.1 |
| SEC-14 | CWE-200 | Info | `worker/src/index.ts:186-198` | Public `/health` shows build SHA and cache stats |
| SEC-15 | CWE-1104 | Info | `pyproject.toml`; `ci.yml:322-326` | Loose upper bounds; `MCP_TOKEN` available to same-repo PR CI |

October findings: S-01, S-03, S-04, S-05, S-06, S-07, S-09, S-10, S-11 and S-13 are **fixed**; S-02, S-12 and S-14 are **partly fixed**; S-08 and S-15 are **still open** (now SEC-05, SEC-03 and SEC-11).

## Documentation Gaps

1. **The Worker's access model.** `README.md` still presents a public endpoint and says nothing about `MCP_AUTH_MODE=enforce`, the owner token, personal keys or sign-in. The only description is a release section in `docs/provider-runtime-guidance.md:2676-2708`, which still tells claude.ai users to put the token in the URL. Nothing says that sign-in and personal keys need KV and Durable Object bindings before they work.
2. **Current behaviour is still spread across an append-only release log.** `docs/provider-runtime-guidance.md` now has 133 release sections. `docs/architecture.md` helps with the module map, but a newcomer still has to replay releases to learn what a tool does today.
3. **How parity is enforced.** The behaviour harness and its 50 case files are not described where a newcomer would look, nor which areas still rely on the 26 source-text test files, nor the JS-number emulation rules (Debt #5).
4. **Sign-in code comments.** The `auth.ts` header, the `index.ts` route list and the `oauth.ts` upstream examples (GitHub, Google) describe an earlier design.
5. **Stale counts and text.** `README.md:86` (11 domain tools), `tool_groups.py:351` (113 / 11), `server.py:414-424` (10 domains), the tab-fetch comments, and the `exposure-presets.json` header.

## Relative Scale

| Input | Value |
|---|---|
| Production KSLOC (Python + TS) | 64.1 (October 59.1) |
| COCOMO-II index, production code: `2.94 × 64.1^1.10` | **≈ 286** (October ≈ 261) |
| All-code KSLOC, excluding the stray bundle | ≈ 123.8 |
| COCOMO-II index, all code: `2.94 × 123.8^1.10` | ≈ 589 |

This is a **relative size and complexity index** for ranking systems against each other. It is not a timeline or a cost: the formula assumes human-team productivity, which agentic work does not follow, so no person-months, schedule, cost or date are given. As in October, about half the KSLOC is the deliberate second implementation. The growth since October is mostly the cost of splitting god files into modules with their own headers and imports, not new logic.

## Target versions

| Component | Version | Support ends | Checked (source, date) | Status |
|---|---|---|---|---|
| Python (runtime and CI) | 3.11 (newest 3.15.3) | 31 Oct 2027 | endoflife.date/python, 2026-12-23 | ends soon |
| Node.js (CI) | 24 LTS (newest LTS 26) | 30 Apr 2028 (active support ended 20 Oct 2026) | endoflife.date/nodejs, 2026-12-23 | supported |
| TypeScript | 7.0.2 locked (registry latest 7.1.2) | none published | npm registry, 2026-12-23 | supported |
| wrangler | 4.173.1 locked (latest 4.177.0) | none published | npm registry, 2026-12-23 | supported |
| Workers compatibility date | 2026-09-21 | none published | `wrangler.toml` | supported |
| `mcp` Python SDK | 2.3.0 locked (latest 2.4.1) | none published | PyPI, 2026-12-23 | supported |
| `yfinance` | 1.7.0 locked (latest 1.9.0) | none published | PyPI, 2026-12-23 | supported |
| `@cloudflare/workers-oauth-provider` | 1.4.2 (latest 1.5.0) | none published | npm registry, 2026-12-23 | supported |

Nothing is out of support. Python 3.11 is the one to plan for: it loses security fixes on 31 Oct 2027, while 3.12 to 3.15 last longer. Moving CI and `.python-version` to a newer Python is a same-stack uplift (`/code-modernization:modernize-uplift`). `reconciliation.yml` already runs 3.12, so two CI Pythons are in use. Node 24 is past active support but keeps security fixes to April 2028; Node 26 is the newest LTS.

## Recommended Modernization Pattern

**Refactor (in place, same stack) → `/code-modernization:modernize-transform`, one domain at a time, same language as source and target.** The October plan has largely been carried out: the god files are gone, the parity harness exists and the High security findings are closed. A rebuild or rearchitecture is not warranted. The remaining work, in order:
1. Close the Medium security items in `SECURITY_FINDINGS.md`: retire the path token once sign-in is live and rotate the token, rate-limit the OAuth endpoints, turn off preview URLs, and meter OAuth and owner callers. Several are **[PLANNER]** behaviour changes.
2. Fix the Python SEC section and table parity break (Debt #1), add logging to swallowed errors (Debt #2), and remove the stray bundle (Debt #3).
3. Continue extraction inside the large domain modules (`sec.*`, `capital_structure.*`, `pricing.*`), one function per PR, and merge duplicated helpers (Debt #5, #6).
4. Plan the Python 3.11 move before October 2027 (`modernize-uplift`).

The open question from October still stands: whether to keep two runtimes at all. With sign-in only in the Worker, the runtimes are drifting apart in scope, which makes it a fair question for `/code-modernization:modernize-brief` and the owner.
