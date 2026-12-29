/**
 * Evidence tools (2.5.0): consensus forecast curve, EPS revision windows,
 * evidence-quality preflight, the valuation evidence pack and its
 * content-addressed evidence cuts. The pack composes the canonical tools
 * (capital structure, dilution bridge, guidance, material filings) and keeps
 * each one's status, warnings and failure visible; it is an evidence
 * composition layer, not a valuation engine. Shared logic lives in evidence.ts.
 */

import {
  alphaVantageConsensusInput,
  buildConsensusCurve,
  buildEpsRevisions,
  buildReceipt,
  canonicalJson,
  compactTimestamp,
  componentFromToolText,
  componentFromValue,
  CONSENSUS_OBSERVATION_SCHEMA,
  consensusObservationKey,
  DEFAULT_CONSENSUS_POLICY,
  evidenceCutDocument,
  evidenceCutId,
  evidenceCutKey,
  evidenceQuality,
  parseEvidenceCutId,
  providerSnapshotBody,
  providerSnapshotKey,
  providerSnapshotCandidateKeys,
  STALE_FALLBACK_STATUSES,
  staleSnapshot,
  yahooConsensusInput,
  type ComponentRecord,
  type ConsensusPolicy,
  type FilingRow,
  type ProviderConsensusInput,
  type SplitHistory,
} from "./evidence.js";
import { getEvidenceStore, putOnce, sha256Hex } from "./evidence-store.js";
import { ErrorCode, getServerVersion, getWorkerVar, mcpFailure, normalizeStatusConfidence } from "./response.js";
import { validateTicker } from "./validate.js";
import { paidProvidersAllowed, withBudgetWatch } from "./request-context.js";
import { majorPrice } from "./valuation.js";
import {
  extractCapitalStructure,
  extractDilutionBridge,
  extractGuidance,
  getSubmissionsForTicker,
  secLookupUnavailable,
  listSecMaterialFilings,
  secFiscalYearNaming,
  curveWithNamingRead,
} from "./yahoo-finance.js";
import { fetchAlphaVantageJson } from "./providers.js";
import { yGet } from "./clients/yahoo.js";
import { yahooChartUrl, yahooQuoteSummaryUrl } from "./clients/endpoints.js";

type Rec = Record<string, unknown>;

// Estimates move slowly and the server's key allows 25 requests a day: one request per ticker per day (2.5.29).
const ALPHA_VANTAGE_ESTIMATES_TTL_MS = 24 * 60 * 60 * 1000;

interface MarketQuote {
  price: number | null;
  currency: string | null;
  priceTime: string | null;
  status: string;
  message: string | null;
}

function rawNum(value: unknown): number | null {
  const v = value && typeof value === "object" ? (value as Rec).raw : value;
  return typeof v === "number" && Number.isFinite(v) ? v : null;
}

function buildSha(): string | null {
  return getWorkerVar("BUILD_SHA")?.trim() || null;
}

/**
 * The ticker's splits over the last two years from Yahoo chart events (2.5.23): enough to tell a provider EPS gap
 * or a revision window that spans a split. A failure is reported, not read as "no splits".
 */
async function splitHistory(symbol: string): Promise<SplitHistory> {
  try {
    const d = (await yGet(yahooChartUrl(encodeURIComponent(symbol), "range=2y&interval=1mo&events=split"), false)) as Rec;
    const result = ((d?.chart as Rec | undefined)?.result as Rec[] | undefined)?.[0];
    if (!result) return { status: "NO_DATA", splits: [], message: "Yahoo returned no chart result." };
    const events = ((result.events as Rec | undefined)?.splits ?? {}) as Record<string, Rec>;
    const splits = Object.values(events)
      .map((v) => ({ date: typeof v.date === "number" ? new Date(v.date * 1000).toISOString().slice(0, 10) : "", ratio: Number(v.numerator) / Number(v.denominator) }))
      .filter((v) => v.date && Number.isFinite(v.ratio) && v.ratio > 0)
      .sort((a, b) => a.date.localeCompare(b.date));
    return { status: "OK", splits };
  } catch (e) {
    return { status: "PROVIDER_ERROR", splits: [], message: e instanceof Error ? e.message : String(e) };
  }
}

/** The newest stored snapshot in the stale-fallback window, or null; a storage failure reads as none. At most eight reads, and only after a refusal. */
async function latestProviderSnapshot(provider: string, operation: string, symbol: string, asOf: string): Promise<{ key: string; text: string } | null> {
  const store = getEvidenceStore();
  if (!store) return null;
  try {
    for (const key of providerSnapshotCandidateKeys(provider, operation, symbol, asOf)) {
      const text = await store.get(key);
      if (text != null) return { key, text };
    }
    return null;
  } catch {
    return null;
  }
}

/**
 * Alpha Vantage EARNINGS_ESTIMATES as a consensus input (2.5.29). A good payload is kept once a day; when a live
 * request is refused for a reason that passes, the newest kept payload within the window stands in, marked stale.
 */
async function alphaVantageEstimates(symbol: string): Promise<ProviderConsensusInput> {
  const r = await fetchAlphaVantageJson("EARNINGS_ESTIMATES", { symbol }, ALPHA_VANTAGE_ESTIMATES_TTL_MS);
  const now = new Date().toISOString();
  const expect = { provider: "alpha_vantage", operation: "EARNINGS_ESTIMATES", ticker: symbol };
  if (r.status === "OK") {
    const fetchedAt = r.fetchedAt ?? now;
    if (Array.isArray(r.payload?.estimates) && (r.payload.estimates as unknown[]).length) {
      await putOnce(providerSnapshotKey(expect.provider, expect.operation, symbol, fetchedAt),
        providerSnapshotBody(expect.provider, expect.operation, symbol, fetchedAt, r.payload), { ticker: symbol, kind: "provider-snapshot" });
    }
    return alphaVantageConsensusInput(r.payload, { retrievedAt: fetchedAt });
  }
  const stored = STALE_FALLBACK_STATUSES.has(r.status) ? await latestProviderSnapshot(expect.provider, expect.operation, symbol, now) : null;
  const stale = staleSnapshot(stored, expect, { status: r.status, message: r.message ?? null }, now);
  if (stale) return alphaVantageConsensusInput(stale.payload, { retrievedAt: stale.fetchedAt, staleFallback: stale.staleFallback });
  return alphaVantageConsensusInput(r.payload, { retrievedAt: r.fetchedAt ?? now, status: r.status, message: r.message ?? null });
}

/** Yahoo earningsTrend + quote and Alpha Vantage EARNINGS_ESTIMATES, fetched together; each provider fails on its own. */
async function consensusProviders(ticker: string): Promise<{ inputs: ProviderConsensusInput[]; quote: MarketQuote; splits: SplitHistory }> {
  const symbol = ticker.toUpperCase();
  // Each provider runs in its own scope, so a fetch the subrequest budget refused is charged to it (2.11.0).
  const [{ result: yahoo, starved: yahooStarved }, { result: alphaRead, starved: alphaStarved }, splits] = await Promise.all([
    withBudgetWatch(() => yGet(yahooQuoteSummaryUrl(encodeURIComponent(symbol), "earningsTrend,financialData,price"))
      .then((d) => ({ ok: true as const, d, at: new Date().toISOString() }), (e) => ({ ok: false as const, e, at: new Date().toISOString() }))),
    withBudgetWatch(() => alphaVantageEstimates(symbol)),
    splitHistory(symbol),
  ]);
  // A provider starved of budget reports PROVIDER_BUDGET_EXHAUSTED, never PROVIDER_ERROR or NO_DATA.
  const alpha: ProviderConsensusInput = alphaStarved && alphaRead.status !== "OK"
    ? { ...alphaRead, status: "PROVIDER_BUDGET_EXHAUSTED" }
    : alphaRead;

  let yahooInput: ProviderConsensusInput;
  let quote: MarketQuote;
  const result = yahoo.ok ? ((yahoo.d as Rec)?.quoteSummary as Rec | undefined)?.result as Rec[] | undefined : undefined;
  const summary = result?.[0];
  if (summary) {
    const fd = (summary.financialData ?? {}) as Rec;
    const price = (summary.price ?? {}) as Rec;
    const trend = (((summary.earningsTrend ?? {}) as Rec).trend ?? []) as unknown[];
    yahooInput = yahooConsensusInput(trend, {
      retrievedAt: yahoo.at,
      financialCurrency: typeof fd.financialCurrency === "string" ? fd.financialCurrency : null,
    });
    const time = rawNum(price.regularMarketTime);
    quote = {
      price: rawNum(price.regularMarketPrice),
      currency: typeof price.currency === "string" ? price.currency : null,
      priceTime: time != null ? new Date(time * 1000).toISOString() : null,
      status: "OK",
      message: null,
    };
  } else {
    const message = yahoo.ok ? "Yahoo returned no quote summary." : (yahoo.e instanceof Error ? yahoo.e.message : String(yahoo.e));
    yahooInput = yahooConsensusInput([], { retrievedAt: yahoo.at, status: yahooStarved ? "PROVIDER_BUDGET_EXHAUSTED" : yahoo.ok ? "NO_DATA" : "PROVIDER_ERROR", message });
    quote = { price: null, currency: null, priceTime: null, status: yahoo.ok ? "NO_DATA" : "PROVIDER_ERROR", message };
  }

  return { inputs: [yahooInput, alpha], quote, splits };
}

function consensusPolicy(horizonYears: number, minAnalystCount: number, conflictTolerancePct: number): ConsensusPolicy | string {
  if (!Number.isInteger(horizonYears) || horizonYears < 1 || horizonYears > 5) return "horizon_years must be an integer from 1 to 5.";
  if (!Number.isInteger(minAnalystCount) || minAnalystCount < 1 || minAnalystCount > 50) return "min_analyst_count must be an integer from 1 to 50.";
  if (!Number.isFinite(conflictTolerancePct) || conflictTolerancePct < 0 || conflictTolerancePct > 100) return "conflict_tolerance_pct must be from 0 to 100.";
  return { ...DEFAULT_CONSENSUS_POLICY, horizonYears, minAnalystCount, conflictTolerancePct };
}

/**
 * The curve kept as the day's observation. It is written once and read by everyone, so it always uses the default
 * settings, whatever this caller asked for; `curve` itself is reused when it was built with them.
 */
function observationCurve(curve: Rec, policy: ConsensusPolicy, withDefaults: () => Rec): Rec {
  const isDefault = policy.horizonYears === DEFAULT_CONSENSUS_POLICY.horizonYears
    && policy.minAnalystCount === DEFAULT_CONSENSUS_POLICY.minAnalystCount
    && policy.conflictTolerancePct === DEFAULT_CONSENSUS_POLICY.conflictTolerancePct;
  return isDefault ? curve : withDefaults();
}

async function writeConsensusObservation(ticker: string, curve: Rec, observedAt: string): Promise<Rec> {
  // A caller without the key-gated providers sees a curve that lacks them, which must not become the day's record.
  if (!paidProvidersAllowed()) return { status: "SKIPPED", key: null };
  const key = consensusObservationKey(ticker, observedAt);
  const body = canonicalJson({
    schema: CONSENSUS_OBSERVATION_SCHEMA,
    ticker: ticker.toUpperCase(),
    observedAt,
    serverVersion: getServerVersion(),
    buildSha: buildSha(),
    curve,
  });
  const written = await putOnce(key, body, { ticker: ticker.toUpperCase(), kind: "consensus-observation" });
  return { status: written.status, key: written.status === "UNAVAILABLE" ? null : key, ...(written.message ? { message: written.message } : {}) };
}

/**
 * A stored daily consensus observation, read back as it was written (2.5.22, F-006: AAOI's 2026-10-04 curve was
 * stored but no tool could read it). Not found lists the dates that are stored.
 */
async function readConsensusObservation(ticker: string, observationDate: string): Promise<string> {
  const tickerErr = validateTicker(ticker);
  if (tickerErr) return mcpFailure("get_consensus_forecast_curve", ErrorCode.INPUT_VALIDATION_ERROR, tickerErr);
  const symbol = ticker.toUpperCase();
  if (!/^\d{4}-\d{2}-\d{2}$/.test(observationDate)) {
    return JSON.stringify({ error: true, code: "INPUT_VALIDATION_ERROR", message: "observation_date must be YYYY-MM-DD." });
  }
  const store = getEvidenceStore();
  if (!store) {
    return JSON.stringify({ ticker: symbol, status: "STORAGE_UNAVAILABLE", observationDate, storage: { source: "STORED_OBSERVATION", storageStatus: "UNAVAILABLE" } });
  }
  const key = consensusObservationKey(symbol, observationDate);
  let text: string | null;
  let dates: string[] = [];
  try {
    text = await store.get(key);
    if (text == null) {
      dates = (await store.list(`consensus-history/${symbol}/`, 400)).map((k) => k.split("/").pop()!.replace(/\.json$/, ""));
    }
  } catch (e) {
    return JSON.stringify({ ticker: symbol, status: "STORAGE_FAILED", observationDate, retryable: true,
      storage: { source: "STORED_OBSERVATION", storageStatus: "FAILED", key, message: e instanceof Error ? e.message : String(e) } });
  }
  if (text == null) {
    return JSON.stringify({ ticker: symbol, status: "OBSERVATION_NOT_FOUND", observationDate,
      storage: { source: "STORED_OBSERVATION", storageStatus: "AVAILABLE", key, observationDates: dates } });
  }
  const stored = JSON.parse(text) as Rec;
  const curve = (stored.curve ?? {}) as Rec;
  return JSON.stringify({
    ...curve,
    storage: {
      source: "STORED_OBSERVATION",
      storageStatus: "AVAILABLE",
      key,
      schema: stored.schema ?? null,
      observedAt: stored.observedAt ?? null,
      serverVersion: stored.serverVersion ?? null,
      buildSha: stored.buildSha ?? null,
    },
  });
}

export async function getConsensusForecastCurve(
  ticker: string,
  horizonYears = 5,
  minAnalystCount = DEFAULT_CONSENSUS_POLICY.minAnalystCount,
  conflictTolerancePct = DEFAULT_CONSENSUS_POLICY.conflictTolerancePct,
  observationDate: string | null = null,
): Promise<string> {
  if (observationDate) return readConsensusObservation(ticker, observationDate);
  const policy = consensusPolicy(horizonYears, minAnalystCount, conflictTolerancePct);
  if (typeof policy === "string") return JSON.stringify({ error: true, code: "INPUT_VALIDATION_ERROR", message: policy });
  const asOf = new Date().toISOString();
  const [{ inputs, splits }, { naming, readFailed }] = await Promise.all([consensusProviders(ticker), secFiscalYearNaming(ticker)]);
  const curve = curveWithNamingRead(buildConsensusCurve(ticker, inputs, asOf, policy, naming, splits), readFailed);
  // The first observation of the day is kept; later calls report ALREADY_STORED.
  const kept = observationCurve(curve, policy, () =>
    curveWithNamingRead(buildConsensusCurve(ticker, inputs, asOf, DEFAULT_CONSENSUS_POLICY, naming, splits), readFailed));
  const observation = await writeConsensusObservation(ticker, kept, asOf);
  return JSON.stringify({ ...curve, storage: { consensusObservation: observation } });
}

export async function getEpsRevisions(ticker: string): Promise<string> {
  const tickerErr = validateTicker(ticker);
  if (tickerErr) return mcpFailure("get_eps_revisions", ErrorCode.INPUT_VALIDATION_ERROR, tickerErr);
  const asOf = new Date().toISOString();
  const { inputs, splits } = await consensusProviders(ticker);
  const revisions = buildEpsRevisions(ticker, inputs, asOf, splits);
  const store = getEvidenceStore();
  let stored: Rec = { storageStatus: "UNAVAILABLE", observationDates: [] };
  if (store) {
    try {
      const keys = await store.list(`consensus-history/${ticker.toUpperCase()}/`, 400);
      stored = { storageStatus: "AVAILABLE", observationDates: keys.map((k) => k.split("/").pop()!.replace(/\.json$/, "")) };
    } catch (e) {
      stored = { storageStatus: "FAILED", observationDates: [], message: e instanceof Error ? e.message : String(e) };
    }
  }
  return JSON.stringify({ ...revisions, storedConsensusObservations: stored });
}

async function secFilingRows(ticker: string): Promise<{ rows: FilingRow[] | null; status: string }> {
  try {
    const lookup = await getSubmissionsForTicker(ticker);
    const { cikPadded, submissions } = lookup;
    if (!cikPadded || !submissions) {
      const unavailable = secLookupUnavailable(lookup, ticker);
      return { rows: null, status: unavailable ? `PROVIDER_ERROR: ${unavailable}` : "TICKER_NOT_FOUND" };
    }
    const recent = ((submissions.filings as Rec)?.recent ?? {}) as Record<string, unknown[]>;
    const forms = (recent.form ?? []) as string[];
    const rows: FilingRow[] = forms.map((form, i) => ({
      form: String(form),
      filingDate: String(recent.filingDate?.[i] ?? ""),
      reportDate: recent.reportDate?.[i] ? String(recent.reportDate[i]) : null,
      items: recent.items?.[i] != null ? String(recent.items[i]) : null,
      isInlineXBRL: recent.isInlineXBRL?.[i] != null ? Number(recent.isInlineXBRL[i]) === 1 : null,
    })).filter((r) => r.filingDate);
    return { rows, status: "OK" };
  } catch (e) {
    return { rows: null, status: e instanceof Error ? `PROVIDER_ERROR: ${e.message}` : "PROVIDER_ERROR" };
  }
}

export async function getEvidenceQuality(ticker: string): Promise<string> {
  const asOf = new Date().toISOString();
  const [{ inputs, quote, splits }, filings, { naming, readFailed }] = await Promise.all([consensusProviders(ticker), secFilingRows(ticker), secFiscalYearNaming(ticker)]);
  const curve = curveWithNamingRead(buildConsensusCurve(ticker, inputs, asOf, DEFAULT_CONSENSUS_POLICY, naming, splits), readFailed);
  return JSON.stringify(evidenceQuality({
    ticker,
    asOf,
    quote,
    filings: filings.rows,
    filingsStatus: filings.status,
    consensus: curve,
    storageAvailable: getEvidenceStore() != null,
  }));
}

async function runComponent(sourceTool: string, run: () => Promise<string>): Promise<ComponentRecord> {
  try {
    const text = await run();
    return componentFromToolText(sourceTool, text, new Date().toISOString());
  } catch (e) {
    return componentFromToolText(sourceTool, null, new Date().toISOString(), e);
  }
}

function notApplicable(sourceTool: string, code: string, message: string, retrievedAt: string): ComponentRecord {
  return { status: "NOT_APPLICABLE", sourceTool, retrievedAt, data: null, warnings: [], error: { code, message } };
}

/**
 * The valuation evidence pack: quote, consensus curve, EPS revisions,
 * evidence quality, current capital structure, dilution at the current
 * price, latest guidance and material filings, as one evidence cut. Its
 * receipt (`provenance`) hashes every component; the cut is stored in R2
 * when available and returned in full either way.
 */
export async function buildValuationEvidencePack(ticker: string, horizonYears = 5, persist = true): Promise<string> {
  const policy = consensusPolicy(horizonYears, DEFAULT_CONSENSUS_POLICY.minAnalystCount, DEFAULT_CONSENSUS_POLICY.conflictTolerancePct);
  if (typeof policy === "string") return JSON.stringify({ error: true, code: "INPUT_VALIDATION_ERROR", message: policy });
  const symbol = ticker.toUpperCase();
  const cutoff = new Date().toISOString();

  const [{ inputs, quote, splits }, filings, { naming, readFailed }] = await Promise.all([consensusProviders(symbol), secFilingRows(symbol), secFiscalYearNaming(symbol)]);
  const curve = curveWithNamingRead(buildConsensusCurve(symbol, inputs, cutoff, policy, naming, splits), readFailed);
  const major = quote.price != null ? majorPrice(quote.price, quote.currency) : null;

  const dilutionRun = (): Promise<ComponentRecord> => {
    if (!major) return Promise.resolve(notApplicable("extract_dilution_bridge", "PRICE_UNAVAILABLE", "No current price to run the dilution bridge at.", cutoff));
    if (major.currency !== "USD") {
      return Promise.resolve(notApplicable("extract_dilution_bridge", "NON_USD_LISTING", `The dilution bridge reads SEC filings for USD listings; ${symbol} is quoted in ${quote.currency}.`, cutoff));
    }
    return runComponent("extract_dilution_bridge", () => extractDilutionBridge(symbol, major.price, null, "USD", "latest", null, true));
  };
  const [capital, dilution, firstGuidance, events] = await Promise.all([
    runComponent("extract_capital_structure", () => extractCapitalStructure(symbol, "latest", null, true)),
    dilutionRun(),
    runComponent("extract_guidance", () => extractGuidance(symbol, "latest")),
    runComponent("list_sec_material_filings", () => listSecMaterialFilings(symbol, null, 10)),
  ]);
  // The release can fail to load while the other SEC reads run; one sequential retry, and the result says which.
  const guidance = firstGuidance.error?.code === "RELEASE_TEXT_NOT_AVAILABLE"
    ? await runComponent("extract_guidance", () => extractGuidance(symbol, "latest"))
    : firstGuidance;

  const components: Record<string, ComponentRecord> = {
    quote: {
      status: quote.price != null ? "OK" : "FAILED",
      sourceTool: "yahoo_quote_summary",
      retrievedAt: inputs[0].retrievedAt,
      data: { ...quote, majorUnitPrice: major?.price ?? null, majorUnitCurrency: major?.currency ?? null },
      warnings: [],
      error: quote.price != null ? null : { code: quote.status, message: quote.message ?? "No price." },
    },
    evidenceQuality: componentFromValue("get_evidence_quality", evidenceQuality({
      ticker: symbol, asOf: cutoff, quote, filings: filings.rows, filingsStatus: filings.status, consensus: curve, storageAvailable: getEvidenceStore() != null,
    }), cutoff),
    consensus: componentFromValue("get_consensus_forecast_curve", curve, cutoff),
    epsRevisions: componentFromValue("get_eps_revisions", buildEpsRevisions(symbol, inputs, cutoff, splits), cutoff),
    currentCapitalStructure: capital,
    currentDilution: dilution,
    latestGuidance: guidance,
    materialEvents: events,
  };
  // A pack whose providers all failed is still evidence of that; its components say FAILED.
  if (inputs.every((i) => i.periods.length === 0)) components.consensus.status = "LIMITED";

  // Components carry confidence levels only (F20), fixed before they are hashed.
  for (const component of Object.values(components)) normalizeStatusConfidence(component);
  const names = Object.keys(components);
  const hashes = Object.fromEntries(await Promise.all(names.map(async (n) => [n, await sha256Hex(canonicalJson(components[n]))] as const)));
  const receipt = buildReceipt({
    ticker: symbol,
    evidenceCutoff: cutoff,
    serverVersion: getServerVersion(),
    buildSha: buildSha(),
    runtime: "cloudflare_worker",
    components,
    componentHashes: hashes,
    componentsSha256: await sha256Hex(canonicalJson(components)),
  });
  const document = evidenceCutDocument({ ticker: symbol, evidenceCutoff: cutoff, components, receipt });
  const bytes = canonicalJson(document);
  const sha = await sha256Hex(bytes);
  const key = evidenceCutKey(symbol, compactTimestamp(cutoff), sha);

  const stored = persist
    ? await putOnce(key, bytes, { ticker: symbol, sha256: sha, serverVersion: getServerVersion() })
    : { status: "SKIPPED" as const };
  const kept = observationCurve(curve, policy, () =>
    curveWithNamingRead(buildConsensusCurve(symbol, inputs, cutoff, DEFAULT_CONSENSUS_POLICY, naming, splits), readFailed));
  const observation = persist ? await writeConsensusObservation(symbol, kept, cutoff) : { status: "SKIPPED", key: null };

  return JSON.stringify({
    ...document,
    evidenceCut: {
      evidenceCutId: evidenceCutId(symbol, cutoff, sha),
      contentSha256: sha,
      storageStatus: stored.status,
      storageKey: stored.status === "STORED" || stored.status === "ALREADY_STORED" ? key : null,
      ...(stored.message ? { storageMessage: stored.message } : {}),
      consensusObservation: observation,
      verification: "contentSha256 is SHA-256 over canonical JSON (sorted keys, no whitespace, ECMAScript numbers) of this payload without the evidenceCut field.",
    },
  });
}

export async function getEvidenceCut(id: string): Promise<string> {
  const parsed = parseEvidenceCutId(id);
  if (!parsed) return JSON.stringify({ error: true, code: "INPUT_VALIDATION_ERROR", message: "evidence_cut_id must look like ec1_<TICKER>_<YYYYMMDDTHHMMSSZ>_<sha256>." });
  const store = getEvidenceStore();
  if (!store) return JSON.stringify({ error: true, code: "STORAGE_UNAVAILABLE", message: "Durable evidence storage is not configured; evidence cuts cannot be retrieved." });
  let text: string | null;
  try {
    text = await store.get(parsed.key);
  } catch (e) {
    return JSON.stringify({ error: true, code: "STORAGE_ERROR", message: e instanceof Error ? e.message : String(e) });
  }
  if (text == null) return JSON.stringify({ error: true, code: "NOT_FOUND", message: `No evidence cut is stored under ${id}.` });
  const actual = await sha256Hex(text);
  let document: unknown = null;
  try {
    document = JSON.parse(text);
  } catch {
    document = null;
  }
  return JSON.stringify({
    evidenceCutId: id,
    storageKey: parsed.key,
    integrity: actual === parsed.sha256 && document != null ? "VERIFIED" : "MISMATCH",
    expectedSha256: parsed.sha256,
    actualSha256: actual,
    document,
  });
}

export async function listEvidenceCuts(ticker: string, limit = 20): Promise<string> {
  const tickerErr = validateTicker(ticker);
  if (tickerErr) return mcpFailure("list_evidence_cuts", ErrorCode.INPUT_VALIDATION_ERROR, tickerErr);
  const store = getEvidenceStore();
  const symbol = ticker.toUpperCase();
  if (!store) return JSON.stringify({ ticker: symbol, storageStatus: "UNAVAILABLE", cuts: [] });
  const cap = Math.max(1, Math.min(100, Math.trunc(limit)));
  try {
    const keys = await store.list(`evidence-cuts/${symbol}/`, 1000);
    const cuts = keys
      .map((key) => /^evidence-cuts\/([^/]+)\/(\d{8}T\d{6}Z)\/([0-9a-f]{64})\.json$/.exec(key))
      .filter((m): m is RegExpExecArray => m !== null)
      .map((m) => ({ evidenceCutId: `ec1_${m[1]}_${m[2]}_${m[3]}`, cutoff: m[2], storageKey: m[0] }))
      .sort((a, b) => b.cutoff.localeCompare(a.cutoff))
      .slice(0, cap);
    return JSON.stringify({ ticker: symbol, storageStatus: "AVAILABLE", cuts });
  } catch (e) {
    return JSON.stringify({ ticker: symbol, storageStatus: "FAILED", cuts: [], message: e instanceof Error ? e.message : String(e) });
  }
}
