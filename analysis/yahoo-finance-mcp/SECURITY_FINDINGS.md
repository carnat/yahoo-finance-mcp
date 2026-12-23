# Security Findings — yahoo-finance-mcp

Scanned 2026-12-23 at `f3b5a62` (release 4.1.0) with code-modernization plugin 1.2.0 (`/modernize-harden`). Read-only: no code under `legacy/yahoo-finance-mcp` was changed.

## Scorecard

| Severity | Count |
|---|---:|
| Critical | 0 |
| High | 0 |
| Medium | 4 |
| Low–Medium | 1 |
| Low | 8 |
| Info | 2 |

Top CWE categories: CWE-770 (allocation without limits, 2), CWE-1188 (insecure default, 2), CWE-598 (credential in URL), CWE-668 (exposure to wrong sphere), CWE-1333 (ReDoS, in one transitive dependency).

**Hardcoded credentials: none.** Tracked files and git history hold only fake test values (e.g. `scripts/test_provider_gap_routing.py:180` "pro…", `scripts/test_transcripts.py:341` "tes…", `scripts/test_url_policy.py:200` "prov…"). No `SECRETS.local.md` was written.

**Instruction-shaped text in the source:** none found.

## Coverage gaps

The plugin's five-finder scan workflow (with refuters and second judges) is not available in this environment, so the documented fallback ran: one **security-auditor** pass over all classes, followed by my own check of every Medium finding against the cited code (SEC-01 to SEC-04 confirmed by reading `auth.ts`, `oauth.ts`, `index.ts`, `wrangler.toml` and `deploy-worker.yml`). There were no Critical or High findings to double-judge. Findings below Medium were not independently re-checked. Not scanned:
- the source of `@cloudflare/workers-oauth-provider` 1.4.2 (`node_modules` is not installed), so its consent CSRF binding, `redirect_uri` matching and client-metadata fetching are unconfirmed (SEC-07);
- the live deployment (no network access to the Worker from here).

Dependency checks: `npm audit --package-lock-only` (worker) and the PyPI vulnerability feed for every package version in `uv.lock` (61 packages). `pip-audit` was not installed here, since the repo lists it and installing it waits on the owner's yes; the PyPI feed is the same OSV data.

## Findings

| ID | CWE | Sev. | file:line | Exploit scenario | Fix |
|---|---|---|---|---|---|
| SEC-01 | CWE-598 | Medium | `worker/src/auth.ts:27,82-85`; `worker/src/oauth.ts:131-140`; `worker/src/index.ts:122-130` | The owner token and personal keys are still accepted as `/mcp/<token>`, also when sign-in is on, and the 401 body points callers to the path form. Since 4.0.4 the URL is not stored in Workers Logs, but it still shows in live `wrangler tail`, in exception records, on preview versions and in connector settings. Anyone who sees such a URL gets unmetered owner access | **[PLANNER]** Once sign-in is live, add a switch that turns the path form off (404), stop advertising it in the 401 body, and rotate `MCP_TOKEN`; logs from before 4.0.4 hold the current value |
| SEC-02 | CWE-770 | Medium | `worker/src/oauth.ts:184-215` | When sign-in is active, `/oauth/register` (dynamic client registration) and `/authorize` are anonymous and have no rate limit; each call writes to `OAUTH_KV`. A script can use up the KV write quota and break sign-in for allowlisted people | Cloudflare rate-limiting rule on `/oauth/register`, `/authorize`, `/oauth/callback` (dashboard, no code); consider pre-registered clients instead of open registration |
| SEC-03 | CWE-668 | Medium | `worker/wrangler.toml:6` | `preview_urls = true` keeps every uploaded version reachable at its preview URL with production secrets, including old versions from before the fetch allow-list and auth. Candidate aliases follow the public run id | **[PLANNER]** The candidate smoke in `deploy-worker.yml:94-112` relies on preview aliases, so either put preview hostnames behind Cloudflare Access or delete superseded versions after promote |
| SEC-04 | CWE-770 | Medium | `worker/src/auth.ts:112`; `worker/src/oauth.ts:163-175` | Owner-token callers and signed-in users skip the per-person usage meter that personal keys go through, so a stolen owner or OAuth token can spend Alpha Vantage, Finnhub, Marketaux and Companies House quota without limit | **[PLANNER]** Count OAuth callers in the `KeyUsage` Durable Object keyed by their short id, with daily and per-minute limits; optional cap for the owner token |
| SEC-05 | CWE-522 / CWE-250 | Low–Med | `.github/workflows/ir-source-discovery.yml:8-10,16-18,25,42` | Top-level `contents: write` and `pull-requests: write`; checkout keeps the token in `.git/config` while the discovery script fetches arbitrary company sites through `urllib` (redirects followed, script line 91); then force-pushes | `persist-credentials: false`; split into a read-only discovery job and a minimal write job; `--force-with-lease` (October S-08, still open) |
| SEC-06 | CWE-1188 | Low | `worker/src/index.ts:148-153`; `worker/src/auth.ts:113` | If `MCP_AUTH_MODE` is removed or emptied (dashboard or var override), the Worker falls back to "grace" and serves anonymous callers with paid providers on. `wrangler.toml` sets `enforce` today | Default to enforce, and give anonymous callers `paidProviders: false` **[PLANNER]** |
| SEC-07 | CWE-918 | Low | `worker/src/oauth.ts:28,338` | The OAuth library appears to support client metadata documents, so `/authorize?client_id=https://…` could make the Worker fetch a caller-chosen URL outside the outbound allow-list (blind GET only). Unconfirmed | Check the 1.4.2 options and turn that feature off if unused |
| SEC-08 | CWE-209 | Low | `worker/src/index.ts:370-376`; `worker/src/mcp.ts:60-63` | Exceptions outside the tool wrapper return raw `e.message`; callers are now authenticated | **[PLANNER]** Fixed "Internal error" plus a correlation id |
| SEC-09 | CWE-400 | Low | `worker/src/index.ts:306-309`; `worker/src/news/providers/company-ir-page.ts:106-112`; `worker/src/news/providers/globenewswire.ts:131-137`; `worker/src/earnings.ts:525` | Size caps rely on Content-Length; chunked bodies are buffered in full first (hosts are allow-listed) | One streaming reader with a byte cap, as `fetchPublicHtml` already does |
| SEC-10 | CWE-287 | Low | `worker/src/oauth-upstreams.ts:458-468` | A missing `email_verified` claim counts as verified; matters only if the Access app ever allows an identity provider that asserts unverified emails | Require `email_verified === true`, or document that the Access app allows one-time codes only |
| SEC-11 | CWE-1188 | Low | `worker/src/clients/edgar.ts:30`; `yfmcp/clients/edgar.py:27` | With `EDGAR_CONTACT_EMAIL` unset, SEC requests carry `contact@example.com` (October S-15, half still open) | Fail the deploy, or warn in `/health`, when it is unset |
| SEC-12 | CWE-185 | Low | `worker/src/news.ts:1488` | Ticker interpolated unescaped into `new RegExp`; the ticker gate blocks ReDoS, but `.` matches any character (BRK.B also matches BRKxB) | **[PLANNER]** Escape it, as `news.ts:199` does; relevance scores may shift |
| SEC-13 | CWE-1333 | Low | `uv.lock` (soupsieve 2.10, only on Python 3.11.0–3.11.4) | Three soupsieve advisories (selector parsing and nesting depth); see the dependency table. CI and Python ≥ 3.11.5 get soupsieve 4.1, which has none | Raise `requires-python` to `>=3.11.5` and re-lock, which drops the 2.10 branch |
| SEC-14 | CWE-200 | Info | `worker/src/index.ts:186-198` | Public `/health` with `Access-Control-Allow-Origin: *` shows build SHA, version id and cache stats | Trim to status and version **[PLANNER]** if monitors read these fields |
| SEC-15 | CWE-1104 | Info | `pyproject.toml` (`yfinance>=1.4.1`); `.github/workflows/ci.yml:322-326` | Loose upper bounds (mitigated by hashed lockfile installs); `MCP_TOKEN` is available to same-repo PR runs of the acceptance suite in expanded mode | Add upper bounds; use a separate low-privilege token for PR CI |

Side note, functional rather than security: the consent page CSP has `form-action 'self'` (`worker/src/oauth.ts:234`), but submitting it answers with a redirect to `*.cloudflareaccess.com`. Chrome applies `form-action` to redirects, so sign-in may be blocked there. Test it in Chrome before turning sign-in on.

## Dependency CVEs

| Package | Installed | Advisory | Fixed in |
|---|---|---|---|
| soupsieve (Python ≤ 3.11.4 only) | 2.10 | GHSA-mmhr-3c5m-f64f (CVE-2026-126190), descendant-combinator matching time grows with nesting depth | 4.0.0 |
| soupsieve (Python ≤ 3.11.4 only) | 2.10 | GHSA-7g44-g9rc-x53w (CVE-2026-126193), unbounded recursion on nested pseudo-classes | 3.0.2 |
| soupsieve (Python ≤ 3.11.4 only) | 2.10 | GHSA-6655-6qjp-jx7x (CVE-2026-126191), exponential backtracking in the escape regex | 3.0.2 |

Worker (`npm audit --package-lock-only`, 2026-12-23): 0 vulnerabilities. All other 60 Python packages in `uv.lock`: none.

## Status of the October 2026 findings

| ID | Status | Evidence |
|---|---|---|
| S-01 SSRF open fetch proxy | Fixed | Exact-host allow-list re-checked on every redirect hop; caller URLs must match registry path prefixes (`worker/src/url-policy.ts:75-96`, `request-context.ts:200-247`, `earnings.ts:1455-1461`) |
| S-02 No auth, paid keys spent | Partly fixed | Auth enforced and personal keys metered; owner and OAuth callers unmetered (SEC-04); the 6-hour denial memo now needs auth to trigger (`providers.ts:34-50`) |
| S-03 Unbounded batches | Fixed | 1 MiB body cap and one tool call per batch (`index.ts:117-120,306-337`); chunked bodies remain (SEC-09) |
| S-04 Python SSRF | Fixed | `CheckedRedirectHandler` re-checks scheme and host each hop (`yfmcp/url_policy.py:499-557`) |
| S-05 Path traversal | Fixed | `assert_list_prefix` plus containment check (`yfmcp/evidence_store.py:20-30,62-66`) |
| S-06 ReDoS in ticker regex | Fixed | Ticker gate before dispatch; escaping still missing (SEC-12) |
| S-07 Deploy permissions, lifecycle scripts | Fixed | Top-level `contents: read`, `npm ci --ignore-scripts` (`deploy-worker.yml:36-37,71`) |
| S-08 IR discovery write token | Still open | SEC-05 |
| S-09 Mutable action tags | Fixed | Every `uses:` pinned to a commit SHA |
| S-10 Python dependency CVEs | Fixed | Lockfile upgraded; hashed installs; `pip-audit` in CI (`ci.yml:78-81,349-352`); only SEC-13 remains |
| S-11 Worker toolchain advisories | Fixed | wrangler 4.173.1; `npm audit --audit-level=high` in CI (`ci.yml:355`) |
| S-12 Raw exception messages | Partly fixed | Tool errors mapped to fixed messages; two paths remain (SEC-08) |
| S-13 CORS `*` on `/mcp` | Fixed | `/mcp` CORS allows only `https://claude.ai` (`index.ts:76-111`) |
| S-14 Chunked IR bodies | Partly fixed | `fetchPublicHtml` streams with a cap; two providers still buffer (SEC-09) |
| S-15 Placeholder contact, preview URLs | Still open | SEC-11, SEC-03 |

## Defences that hold

- One outbound choke point (`providerFetch`) with an exact-host allow-list on every redirect hop, https only, no IP literals, no credentials or odd ports, at most 5 redirects, credential headers stripped across origins. Python mirrors it.
- Constant-time comparison for the owner, audit and OAuth routing tokens; personal keys stored only as SHA-256; malformed records and backend errors fail closed.
- Sign-in stays off unless KV, a non-empty allowlist and a valid upstream are all present; the Access team host must be `*.cloudflareaccess.com`; the allowlist is checked at the callback and on every request; upstream PKCE S256; ID token issuer, audience and expiry checked; no email in KV keys; 1-hour access tokens.
- Consent page escapes its content and sends CSP, `frame-ancestors 'none'`, `X-Frame-Options: DENY` and `no-store`.
- Central ticker and accession validation before any handler; provider keys redacted from error bodies.
- Workers invocation logs off; console lines carry no URL.
- CI: actions pinned to SHAs, `contents: read` by default, `npm ci --ignore-scripts`, hashed installs, `uv lock --check`, `pip-audit`, `npm audit`; the secrets file is removed with `if: always()`.

## Remediation Log

There are no Critical or High findings, so this run produced no `security_remediation.patch` and no `.local.patch`. The Medium items are listed with their fixes above; SEC-01, SEC-03, SEC-04 and SEC-06 change behaviour for callers or the deploy flow, so `CLAUDE.md` leaves them to the owner. SEC-02 is a Cloudflare dashboard rule rather than a code change. SEC-05, SEC-10, SEC-11 (deploy check) and SEC-13 can be fixed without changing tool output.

| ID | Fix | Patch |
|---|---|---|
| SEC-01 – SEC-15 | Not drafted: no finding at Critical or High | none |

## Patch Review

Not applicable: no patch was produced.
