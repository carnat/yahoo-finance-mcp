# Upstream and yfinance sync record

This repository is a GitHub fork of
[Alex2Yang97/yahoo-finance-mcp](https://github.com/Alex2Yang97/yahoo-finance-mcp)
("upstream"). The Python runtime calls Yahoo through
[yfinance](https://github.com/ranaroussi/yfinance); the Worker calls the same
Yahoo endpoints directly and mirrors yfinance's choices (crumb from
`fc.yahoo.com` + `/v1/test/getcrumb` with a query1/query2 fallback, the
timeseries API for fundamentals, the earnings calendar page for earnings
history).

This file records what was checked at each sync, so the next one starts from
the last reviewed point instead of from scratch. Items marked **[PLANNER]**
change tool output, add a provider host, or move a dependency, so they are not
applied without a decision (see `CLAUDE.md`).

## Sync of 2026-12-23 (server 4.2.0; fixes in 4.2.1)

### Upstream

- Merge base: `88ee023` (upstream #4, yfinance bump). Upstream `main` at
  `b9c1765` has four commits after it.

| Upstream commit | What it does | Status here |
| --- | --- | --- |
| `81dcf33` (#11) | `uvx` CLI entry point, hatchling build | Not adopted. This repo packages `yfmcp` with setuptools; `server.py` runs directly. Optional: a `[project.scripts]` entry would allow `uvx --from git+…`. |
| `241e523` (#12) | README links | Not applicable. |
| `3ae8959` (#22) | mcp v2, yfinance 1.6, option-chain strike/field filters, pytest | Already covered: mcp 2.3.0 and yfinance 1.7.0 locked; option chain has `strike_min`/`strike_max`/`moneyness` filters. |
| `b9c1765` (#17) | Normalize US class shares (`BRK.B`, `BRK/B` → `BRK-B`) | Adopted in 4.2.1, both runtimes, for every ticker argument. Live 4.2.0 answered `get_market_quote` for `BRK.B` with `ok: true` and every field null. The wider "unknown ticker reported as success" issue stays open. |

### yfinance

- Locked: 1.9.0 from 4.2.1 (was 1.7.0). Reviewed through: 1.9.0 (PyPI, 2026-12-17).
- `pyproject.toml` caps `yfinance<2` (assessment finding SEC-15).

| yfinance change | Effect on this MCP |
| --- | --- |
| 1.8.0 #2982: earnings dates stay on their rows after an undated row is dropped | Fixed in 4.2.1 by the lock move. Python `get_calendar` history mode uses `get_earnings_dates`; on 1.7.0 dates after a "-" row moved up one row. The Worker returns the raw date strings and was not affected. |
| 1.9.0 #3051: insider roster `Position Indirect Date` parsed as a date | Not affected: both runtimes read the `insiderHolders` quoteSummary module directly. |
| 1.9.0: cookie cache stored as JSON instead of pickle | In with the 4.2.1 lock move (with curl_cffi 0.17.1, which yfinance 1.9.0 requires). |
| 1.8.0 #2977: dividends/splits return an empty Series, not `None`, when the price fetch fails | In with the 4.2.1 lock move. |
| 1.8.0 #3018: `get_news` moved to Yahoo's news GraphQL host (`nexus-finance-prod.media.yahoo.com`); the press-releases tab works again | **[PLANNER]** Both runtimes read the news search feed since `/xhr/ncp` was retired (2.5.33). A true press-releases feed would change `news_events` output and add a provider host to the Worker URL policy. |
| 1.9.0 #3074: calendar reads `isEarningsDateEstimate` from `calendarEvents` | Adopted in 4.2.1: `get_calendar` upcoming sets `earningsDateConfirmed` true when the flag is false and there is a date. |
| 1.8.0 #2999: GAAP or normalized EPS in analysis | **[PLANNER]** New field if adopted. |
| 1.9.0 #3047: `fast_info.market_cap` 100x for GBp/ZAc/ILA | Not affected: market cap comes from Yahoo's `marketCap`; minor units are handled in `pricing.ts`/`valuation.ts`. |
| 1.8.0 #3006: `screen()` count vs size on the offset API | Not affected: `screen_stocks` passes no offset. |
| 1.9.0 #2968: option expirations retry | Not affected: retries only with `YfConfig.network.retries` set; each call builds a new `Ticker`. |
| 1.9.0 calendar timezone fixes (#3038, #3040) | Not affected: the MCP reads `calendarEvents` directly, not `Ticker.calendar`. |
| 1.7.0 #2953: `fc.yahoo.com` failure is non-critical | Python has it. The Worker fails a crumb call when `fc.yahoo.com` errors; the crumb endpoints need a crumb anyway, so the result is the same failure. |

### How to repeat the check

```bash
git remote add upstream https://github.com/Alex2Yang97/yahoo-finance-mcp
git fetch upstream
git log --oneline "$(git merge-base HEAD upstream/main)"..upstream/main
grep -A1 '^name = "yfinance"' uv.lock          # locked version
# then read yfinance's CHANGELOG.rst from the locked version up
```
