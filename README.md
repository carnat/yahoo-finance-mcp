# Yahoo Finance MCP Server

A [Model Context Protocol](https://modelcontextprotocol.io/) server for public
market data from Yahoo Finance and SEC EDGAR.

It can be used in two ways:

- **Remote MCP:** the Worker implementation in `worker/` is the remote MCP
  server. The public hosted endpoint currently runs on Cloudflare Workers.
- **Local MCP:** `server.py` runs the Python MCP server over stdio for local
  clients such as Claude Desktop.

All tools use public data only. No private brokerage, account, portfolio, or
user data is accessed.

## Public Endpoint

```text
https://yahoo-finance-mcp.artinatw.workers.dev/mcp
```

The live server exposes its current tool manifest through MCP `tools/list`.
For runtime metadata and connector-freshness identity, call `health_check`.

## Runtime Version and Statelessness

The server reports two related version identities:

- `serverVersion` is the semantic compatibility release. Compatible fixes
  increment the patch version; additive public capabilities increment the
  minor version; incompatible public-contract changes require a major version.
- MCP `serverInfo.version` and `health_check.buildVersion` identify the exact
  deployed build as `<serverVersion>+git.<short-sha>`. `health_check` also
  returns the full public `buildSha`, `deployedAt`, and Cloudflare
  `workerVersionId` for deployment verification.

Build metadata identifies an exact deployment but does not change semantic
version precedence. Use `schemaHash` to detect a changed tool contract and
`runtimeHash` to detect a changed deployed runtime. A version change does not
force clients that cache MCP discovery to reload; reconnect or refresh the
connector when its advertised schema is stale.

The remote MCP transport is session-stateless: requests do not depend on a
user session, private portfolio, account state, Durable Object, or application
database. The Worker does use bounded process-local and best-effort Cloudflare
edge caches for public provider responses. Those caches reduce provider load
and preserve freshness/rate-limit headroom, but they are not user state, are
not globally coordinated, and may miss across isolates or data centers.

## Install Locally

Requirements:

- Python 3.11.5+
- `uv`

```bash
git clone https://github.com/carnat/yahoo-finance-mcp.git
cd yahoo-finance-mcp
uv venv
uv pip install -e .
uv run server.py
```

Set `EDGAR_CONTACT_EMAIL` to an address you own before using the SEC tools.
SEC fair-access rules require a reachable contact in the User-Agent of every
SEC request; without it the server sends a placeholder, which SEC may throttle.
The address is sent only to SEC hosts. The deployed Worker reads the same name
from its secrets.

Claude Desktop example:

```json
{
  "mcpServers": {
    "yfinance": {
      "command": "uv",
      "args": ["--directory", "/ABSOLUTE/PATH/TO/yahoo-finance-mcp", "run", "server.py"]
    }
  }
}
```

## Tool Modes

Grouped mode is the default. It exposes 11 domain tools with
`{ "action": "...", "params": {...} }` routing so LLM clients receive a compact,
deterministic tool list. MCP discovery publishes an action-discriminated
`oneOf` schema for each domain, so required action parameters are typed before
execution. All tools are annotated read-only, non-destructive, and idempotent;
they may query external market and regulatory sources.

```bash
uv run server.py
```

Expanded mode remains available for compatibility and debugging. It lists the
same canonical tools individually:

```bash
TOOL_MODE=expanded uv run server.py
```

Both runtimes return the V2 response envelope (`ok`, `data`, `meta`, `error`).
Set `MCP_ENVELOPE_V2=false` on the local server to keep the legacy 1.x shape.

`meta.cacheSource` says where a call's provider data came from: `memory` (the
process cache, or a request already in flight for another call), `edge` (the
Worker's data-center cache), `upstream` (the provider), `mixed`, or `null` when
no cached provider read was involved. `meta.cacheHit` is true only when data was
read from a cache and no provider request was made. The local server reports
only its own tool-result cache (`memory` or `null`).

`meta.dataDate` repeats the payload's own `dataDate` (the date the data
describes) when the payload has one.

Batch calls (a list of tickers) run three tickers at a time in both runtimes.

`search_sec_filing_text` searches the visible text of a filing (no hidden
XBRL data or markup), whole words by default with quotes and dashes folded.
`search_query` accepts `"exact phrase"`, `A NEAR/n B` and `-excluded`; results
merge per passage, rank risk factors and MD&A first, and page with
`max_matches`/`cursor`. `filing_count`/`since` search several filings and
`include_exhibits` adds EX-99 exhibits. See
[provider runtime guidance](docs/provider-runtime-guidance.md#sec-filing-text-search).

`extract_dilution_bridge` builds basic-to-diluted shares at a price you
supply, and `extract_capital_structure` reports cash, debt, instrument terms
and maturities. Both read the filing's inline XBRL and are company-disclosed,
not forecasts. `extract_analyst_valuation_methods` lists the multiples and DCF
inputs analysts name in the news, as context only. `get_uk_company_filings`
reads Companies House and needs `COMPANIES_HOUSE_API_KEY`.
`get_valuation_snapshot` turns the bridge and balances into equity value,
enterprise value and multiples on trailing and consensus figures, and
`compare_peer_valuations` puts a peer set on one basis with peer medians;
both are context, not price targets. See
[provider runtime guidance](docs/provider-runtime-guidance.md#capital-structure-dilution-and-analyst-methods).

`build_valuation_evidence_pack` (group `evidence`) composes the quote,
consensus curve, EPS revisions, capital structure, dilution, guidance and
material filings into one evidence cut, with a receipt hashing each
component. It is evidence only: `decisionUse` is `EVIDENCE_ONLY` and the
method, multiple, scenario weights, price target, G2, opportunity and action
fields are always null. Cuts are content-addressed and stored in the private
R2 bucket bound as `EVIDENCE_BUCKET` (locally, `YFMCP_EVIDENCE_DIR`); without
storage the full payload and receipt still return with
`storageStatus: UNAVAILABLE`. `get_consensus_forecast_curve` reports FY0 to
FY+5 per provider with a coverage state for every cell, and leaves uncovered
years visibly missing. See
[provider runtime guidance](docs/provider-runtime-guidance.md#evidence-cuts-and-consensus-250).
`get_share_count_scenarios` recomputes the share count under price and
per-instrument treatments you choose, instrument by instrument, without
selecting a denominator. `extract_funding_capex_schedule` classifies each
funding and capex amount as contractual, committed, guided,
awarded-but-contingent or unresolved, with its timing and source. See
[provider runtime guidance](docs/provider-runtime-guidance.md#share-scenarios-funding-schedule-and-unread-sources-252).
`get_guidance_history` lists each guidance range across recent earnings
releases with its stated target period, how it changed from release to
release, and where the later reported SEC actual landed.
`extract_operating_driver_ledger` lists operating drivers as disclosed: SEC
XBRL driver series, the filer's own tagged KPIs, and statements with figures,
each marked as a reported actual or a target. See
[provider runtime guidance](docs/provider-runtime-guidance.md#guidance-history-and-operating-drivers-253).
`get_historical_valuation_context` reports market cap, enterprise value and
EV/Revenue, EV/EBITDA, P/E and P/S as they stood at each date, from SEC facts
filed by then, for a ticker and the peers you name. `reconcile_metric_sources`
compares one metric for one period across SEC XBRL, the issuer's release and
Yahoo, and reports AGREED, PARTIAL or CONFLICT with each difference. See
[provider runtime guidance](docs/provider-runtime-guidance.md#historical-valuation-context-and-metric-reconciliation-254).

Grouped domains:

- `stock_pricing`
- `stock_fundamentals`
- `analyst_data`
- `options_analysis`
- `sec_filings`
- `sec_extractors`
- `news_events`
- `earnings_intelligence`
- `screening`
- `system`
- `thai_funds`
- `evidence`

Example grouped call:

```json
{
  "tool": "stock_pricing",
  "arguments": {
    "action": "get_market_quote",
    "params": { "ticker": "AAPL" }
  }
}
```

Clients that cache MCP discovery may need to reconnect or refresh the connector
after switching tool modes or when `health_check.schemaHash` changes.

## Tool Coverage

Main public tool areas:

- price, volume, technicals, short interest, and market snapshots;
- company profile, section-selectable fund data, annual/quarterly/trailing statements, current and historical valuation ratios, share-count trends, credit health, Yahoo holder views, explicit deeper institutional ownership, and corporate actions including fund capital-gain distributions;
- analyst consensus, EPS revision counts, rating changes, ticker earnings history, and market-wide earnings/economic/IPO/split calendars;
- options expirations, chains, current flow summaries, explicit historical put/call ratios, and hedge candidates;
- SEC filing lists, sections, tables, exhibits, text search, and filing indexes;
- SEC structured extractors for revenue, segment, geography, risk, and exposure queries;
- company news, press releases, SEC events, event timelines, and event verification;
- earnings release indexing, metrics, guidance, commentary, actual-vs-estimate, and transcripts;
- Thailand SEC Open Data fund discovery, direct-project NAV refresh, dated factsheet evidence, and project-scoped dividend history;
- ticker search, stock screens, diagnostics, and manifest health.

Price observations are explicitly labeled. `get_market_quote.lastPrice` is a
regular-market quote with `priceTimestamp`; `get_price_slope.endClose` is an
adjusted completed daily-bar value when available and includes `endRawClose`
for the same `dataDate`. `days=N` uses N+1 completed bars; an unfinished
current-session bar is excluded. Check `freshnessStatus` and
`recommendedNextAction` before using the result. Do not treat values from
different dates or observation times as conflicts.

`expectedCompletedDate` is the most recent exchange session that should
already be complete. Outside a regular session it is the session of the last
regular-market trade. During a regular session it is the previous session,
given only when proven: Yahoo's `previousClose` equals the last completed
close, or the last completed bar is from the weekday before today's session.
Otherwise it is `null` with `freshnessStatus` `STALE` (the previous session is
missing) or `UNKNOWN` (not provable, for example after a holiday without
`previousClose`). A completed-session result is current exactly when
`latestAvailableBarDate` equals `expectedCompletedDate`.

Other daily derived tools follow the same boundary. Technical indicators,
volume ratios, liquidity gates, realized-volatility context, and historical
performance use completed sessions only and expose `dataDate`, `barStatus`,
and freshness/retry fields. Raw daily history can still include the active row,
but labels it with `barStatus:"INCOMPLETE"` and `isFinal:false`. Each
`get_historical_prices` row has `date`, the bar's UTC instant, and
`tradingDate`, its calendar date on the exchange. Use `tradingDate` for the
session date: sessions east of UTC (for example ASX, NZX, SET) can start on the
previous UTC day. `period` and `interval` accept only Yahoo's documented values
(`1d, 5d, 1mo, 3mo, 6mo, 1y, 2y, 5y, 10y, ytd, max` and
`1m, 2m, 5m, 15m, 30m, 60m, 90m, 1h, 1d, 5d, 1wk, 1mo, 3mo`); anything else is
an `INPUT_VALIDATION_ERROR`, because Yahoo answers unknown values with a single
live bar instead of an error. Moving-average
and target-distance tools intentionally compare a live quote and therefore
expose `priceTimestamp` separately. In `get_market_snapshot`,
`quoteFreshnessClass` (and the legacy `freshnessClass`) uses that quote
timestamp, while `completedBarFreshnessStatus` remains independent.

Fund valuation characteristics are returned as conventional labeled
multiples. When Yahoo supplies inverse valuation yields, `get_fund_profile`
retains the provider values separately and records the reciprocal
normalization. Yahoo does not expose a reliable holdings/allocation as-of date
in this response; read `sectionDates`, `warnings`, and
`recommendedNextAction` before material use.

Put hedge candidates require a two-sided quote plus open-interest or volume
evidence. Contract cost and budget feasibility use the executable ask price,
not midpoint. `PARTIAL` or `recommendedNextAction:"RETRY"` means the option
chain is not suitable for a hedge conclusion.

Use `search_thai_funds` to map an official project name, abbreviation, AMC, or
known SEC share-class code to compact active-profile candidates. It never
selects one automatically. Thai SEC fund data calls resolve an exact SEC
`fund_class_name`; use `project_info` to narrow the documented profile query.
For NAV, an explicit `proj_id` calls the official NAV endpoint directly: the
returned SEC class is source truth and can be `main` rather than a public
distributor code. `get_thai_fund_nav_batch` refreshes up to 20 explicit
project identities sequentially; it does not calculate portfolio value or
wrapper/tax eligibility. Returned NAV, factsheet, and dividend data retain
their own dates and scopes.

Use `tools/list` or `health_check` for the exact current tool names and
schemas.

## Migrating from 1.x

2.0.0 removed public tool names that were deprecated in 1.x:

- The deprecated aliases (for example `get_fast_info`, `get_stock_info`,
  `list_sec_filings`, `get_filing_section`) are no longer tools. Calls to them
  return `INPUT_VALIDATION_ERROR`. Use the canonical names in
  [docs/tool-naming.md](docs/tool-naming.md).
- `get_overnight_quote` and the `get_yahoo_finance_news` grouped action were
  removed. Use `get_market_quote` for regular, pre- and post-market fields and
  `get_company_news` for news.
- The local server defaults to the V2 response envelope, like the hosted
  Worker. Set `MCP_ENVELOPE_V2=false` for the legacy shape.

## Important Limitations

- `get_sec_filing_section_markdown` is degraded and should be verified against
  the source filing before use; it uses a lossy Worker HTML fallback.
- `get_company_press_releases` is payload-gated: only responses with
  `decisionGrade:true` and `coverageStatus` of `SEC_EX99_RESOLVED` or
  `APPROVED_IR_PAGE_RESOLVED` are decision-grade. SEC responses include
  `secEvidence`; approved IR-page responses include `irPageEvidence`.
- News/event tools can use `company_ir` to attempt safe official company
  website RSS/Atom autodiscovery. `company_ir` remains RSS/Atom-only.
  `company_ir_page` is separate and registry-backed: candidate entries return
  compact review links only, while approved entries fetch a configured HTTPS
  host/path prefix. `get_company_news` uses Yahoo Finance first, eligible
  Finnhub second, and one Marketaux request only when those sources are empty
  or coverage-limited. Marketaux requires `MARKETAUX_API_TOKEN`, is restricted
  to Business Wire, PR Newswire, and GlobeNewswire domains, returns at most
  three contextual items, and never paginates automatically. Direct
  GlobeNewswire `newswire` RSS is an explicit shallow snapshot rather than a
  default. Pass `sources:["company_ir"]` or
  `sources:["company_ir_page"]` when official company-site coverage is needed.
  RSS-only releases, candidate links, newswire, and Yahoo items are
  verification/context evidence unless the payload also resolves SEC EX-99 or
  approved IR-page evidence.
- News/event responses include a compact `coverage` object. Check its `state`,
  `failedSources`, `skippedSources`, `truncatedSources`, and
  `recommendedNextAction` before
  treating an empty result as absence. Yahoo primary items are retained only
  when `tickerMatch:"EXPLICIT"` is supported by `matchBasis` of
  `TICKER_TOKEN`, `ISSUER_NAME`, or `ISSUER_ACRONYM`; source diagnostics expose
  `rawCount`, `acceptedCount`, and rejection reasons. `decisionUse` is
  `CHECK_OFFICIAL_RELEASES` for material Yahoo or Marketaux events that should be escalated
  to `get_company_press_releases` or `verify_company_event`, otherwise
  `CONTEXT_ONLY`. `evidenceClass` and `urlProvenance` remain comparable for LLM
  callers; legacy `confidence` is backward-compatible but not a provider-quality
  rank. `RETRY_TRUNCATED_SOURCE` means accepted evidence was omitted by the
  response cap or cross-source dedupe; it does not mark a completed provider as
  failed or make `sourceCoverage` partial.
- `extract_sec_filing_fact` and SEC exposure tools can return explicit
  limitation statuses such as `EXTRACTION_FAILED`, `TABLE_NOT_PARSED`,
  `PROVIDER_LIMITATION`, or `NO_DIMENSIONAL_REVENUE_FACT`.
- SEC Item-section extraction uses structural headings and fails closed rather
  than returning table-of-contents text. Filing-table lists exclude empty or
  layout-only tables while retaining each original `tableIndex`; check
  `status`, `usableTableCount`, `excludedTableCount`, and
  `recommendedNextAction`. Filing intelligence binds companyfacts evidence to
  the selected accession. `parse_public_transcript` accepts either an HTTPS URL
  or caller-supplied `raw_text`.
- `get_earnings_call_transcript` first checks SEC exhibits and accepts one only
  after transcript-content validation. It then discovers Yahoo Finance's
  structured Quartr transcript and returns compact speaker-labelled paragraphs,
  a canonical `sourceUrl`, and `nextCursor` pagination. Use `topics` for a
  focused extraction or pass a returned `event_id`/`source_url` to continue the
  same event. Inspect `contentCompleteness`; `pagination.pageExhausted` only
  means the received provider document has no more paragraphs. A Yahoo payload
  containing only sparse one-to-three-paragraph content despite multiple
  advertised speakers is
  reported as `INCOMPLETE_TRANSCRIPT`, is not cached as success, and continues
  to the eligible alternate-source fallback. For Yahoo results,
  `contentSha256` hashes the canonical transcript text and speaker projection
  named by `contentHashBasis`, so the identity stays stable across pages and
  the Worker/Python runtimes. Yahoo's transcript interface is
  undocumented and may change; its
  output is `evidenceClass:"CONTEXTUAL_TRANSCRIPT"` and
  `decisionGrade:false`. Optional Alpha Vantage is the scarce-quota last
  fallback and requires `ALPHA_VANTAGE_API_KEY`. The tool never converts a
  filing/publication date into a fiscal quarter. Inspect `fiscalQuarterStatus`,
  `attemptedSources`, and source-specific warnings before use.
- Use `get_ownership_holders` for ordinary Yahoo holder questions. The deeper
  `get_expanded_institutional_ownership` action tries eligible Finnhub coverage
  first and never calls Alpha unless `allow_scarce_fallback:true` is explicit.
  Verify material ownership claims against SEC 13F filings.
- Use `summarize_options_flow` for a current Yahoo options snapshot.
  `get_historical_put_call_ratio` requires one explicit historical date and
  returns contextual Alpha data with `decisionGrade:false`.
- Alpha-backed gap actions expose
  `capacityClass:"SCARCE_SHARED_QUOTA"`. Process and Worker edge caches reduce
  repeat calls, but the edge cache is best effort and data-center local; it is
  not global daily-quota enforcement.
- Provider rate limits, market data availability, filing formats, and SEC EDGAR
  availability can affect individual calls.
- Thai fund tools require `SEC_OPEN_DATA_API_KEY`. They never infer a share
  class: profile search returns candidates only, while an explicit NAV
  `proj_id` may return a one-class source alias such as `main`; multiple
  returned classes remain an explicit ambiguity. Check `status`, `scope`,
  `dataDate`/section `asOfDate`, and `recovery` before using results: NAV is
  share-class scoped, factsheet holdings and dividends are project scoped, and
  factsheet URLs are references only (no PDF fetching/parsing).

## Data Sources

- Yahoo Finance public market data
- SEC EDGAR official public filing data and `data.sec.gov` JSON APIs
- Official company website RSS/Atom feeds when discoverable from public profile
  website metadata
- Git-reviewed official company IR-page registry at
  `yfmcp/data/company-ir-page-registry.json`; daily discovery writes candidates
  for manual review and never promotes sources automatically.
- Thailand SEC Open Data Fund API (`https://api.sec.or.th/v2/fund/...`) with a
  configured subscription key. It returns official regulatory data but does
  not change the existing decision-grade gate.
- Optional Alpha Vantage transcript, explicit historical put/call-ratio, and
  explicit institutional-ownership fallback workflows with a configured API
  key. They supplement rather than replace Yahoo, Finnhub, SEC, or official
  evidence and remain contextual.
- Optional Finnhub company-news and expanded institutional-ownership coverage
  with a configured API key and market/endpoint eligibility checks.

Structured SEC revenue/geography facts use official SEC data plus the Worker
filing/index fallback. No separate Python sidecar or paid hosted parser is
required.

Provider/runtime design notes live in:

- `docs/sec-facts-provider.md`
- `docs/provider-runtime-guidance.md`
- `docs/thai-sec-fund-phase2.md`

## Development

Common checks:

```bash
python -X utf8 scripts/check_tool_sync.py
python -m unittest scripts.test_worker_grouped_mode -v
```

Worker:

```bash
cd worker
npm install
npm run type-check
```

The remote MCP implementation lives in `worker/`. Replit, Smithery, and Python
HTTP deployment wrappers are not maintained in this repo. If a local dashboard
is added later, keep it as a separate app surface rather than another MCP
deployment path.

## License

MIT
