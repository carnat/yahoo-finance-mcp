/**
 * Cloudflare Worker entry point for Yahoo Finance MCP server.
 *
 * Exposes a single MCP endpoint using the Streamable HTTP transport
 * (stateless; the only Durable Object is the per-person key usage counter,
 * `KeyUsage`, 2.18.0):
 *
 *   POST /mcp          →  MCP JSON-RPC request / batch
 *   POST /mcp/<token>  →  the same, with the credential in the path
 *   GET  /      →  health check
 *
 * Connect from Claude Desktop (claude_desktop_config.json):
 *   {
 *     "mcpServers": {
 *       "yahoo-finance": {
 *         "url": "https://<your-worker>.workers.dev/mcp"
 *       }
 *     }
 *   }
 *
 * Connect from Claude.ai remote MCP:
 *   Add the URL https://<your-worker>.workers.dev/mcp in Settings → Integrations.
 */

import { identifyCaller, pathTokenEnabled, resolveCredential, timingSafeEqual, type CallerIdentity, type CredentialTransport } from "./auth.js";
import { handleMcp } from "./mcp.js";
import { setEvidenceBucket } from "./evidence-store.js";
import { getBuildVersion, getServerVersion, setCacheSummaryProvider, setPaidProvidersProvider, setWorkerEnv, getWorkerVar } from "./response.js";
import { TOOLS, callTool } from "./tools.js";
import { currentCacheSummary, currentRootScope, formatCacheUsage, paidProvidersAllowed, withCacheScope, withRequestFacts } from "./request-context.js";
import { classifyBody, classifyResult, logDispatchStart, newRequestRecord, writeRequestDataPoint, type RequestRecord, type TelemetryDataset } from "./telemetry.js";
import { markYahooCacheActivity, yahooCacheStats } from "./clients/yahoo.js";
import { secDocumentCacheStats } from "./clients/edgar.js";
import { handleOAuth, routesToOAuth } from "./oauth.js";
import "./oauth-upstreams.js";

/** Durable Object class for per-person key usage (2.18.0); bound as `USAGE` from the activation release on. */
export { KeyUsage } from "./access-keys.js";

export interface Env {
  MCP_ENVELOPE_V2?: string;
  SERVER_VERSION?: string;
  BUILD_VERSION?: string;
  WORKER_VERSION?: string;
  TOOL_MODE?: string;
  AUDIT_TOKEN?: string;
  MCP_TOKEN?: string;
  MCP_AUTH_MODE?: string;
  BUILD_SHA?: string;
  DEPLOYED_AT?: string;
  CF_VERSION_METADATA?: WorkerVersionMetadata;
  /** Workers Analytics Engine dataset (2.11.1); absent in tests and local dev, where telemetry is a no-op. */
  TELEMETRY?: TelemetryDataset;
  /** Per-person access keys (2.18.0): KV `yfmcp_access_keys`. Personal keys need it and USAGE. */
  ACCESS_KEYS?: unknown;
  /** Per-person key usage counter (2.18.0): Durable Object namespace of class KeyUsage. */
  USAGE?: unknown;
  /** Sign-in (4.1.0): KV for the OAuth library's clients, grants and tokens. Sign-in needs it. */
  OAUTH_KV?: unknown;
  /** Sign-in (4.1.0): who may sign in, comma or space separated. */
  OAUTH_ALLOWED_USERS?: string;
  /** Sign-in (4.1.0): signed-in people who also get the paid providers. */
  OAUTH_FULL_ACCESS_USERS?: string;
  /** Sign-in (4.1.0): which outside provider signs people in. */
  OAUTH_UPSTREAM?: string;
  /** Hosts a self-registered app may have access sent to; unset means Claude and ChatGPT. */
  OAUTH_REDIRECT_HOSTS?: string;
  /** "off" refuses new app registrations; registered apps keep working. */
  OAUTH_CLIENT_REGISTRATION?: string;
  ACCESS_TEAM_DOMAIN?: string;
  ACCESS_CLIENT_ID?: string;
  ACCESS_CLIENT_SECRET?: string;
  /** "off" turns the /mcp/<token> path form off (4.2.0); unset keeps it. */
  MCP_PATH_TOKEN?: string;
  /** "on" caps the owner token per minute through MCP_CALLER_LIMITER (4.2.0). */
  OWNER_RATE_LIMIT?: string;
  /** Signed-in callers' limits on the USAGE counter, when bound (4.2.0). */
  OAUTH_PER_MINUTE_LIMIT?: string;
  OAUTH_DAILY_LIMIT?: string;
  /** Hours a preview URL keeps working after upload (4.2.0, default 2). */
  PREVIEW_MAX_AGE_HOURS?: string;
  /** Rate Limiting bindings (4.2.0): sign-in pages by IP, and /mcp per signed-in person. */
  SIGNIN_LIMITER?: unknown;
  MCP_CALLER_LIMITER?: unknown;
  [key: string]: unknown;
}

setCacheSummaryProvider(currentCacheSummary);
// Per-person keys without paidProviders read the key-gated provider credentials as unset (2.18.0).
setPaidProvidersProvider(paidProvidersAllowed);

/** The one browser origin allowed to read /mcp responses. */
const MCP_ALLOWED_ORIGIN = "https://claude.ai";

type CorsRoute = "public" | "mcp" | "none";

/**
 * CORS headers for a response (2.10.0, S-13).
 *
 * - `public` (`/`, `/health`): readable from any origin.
 * - `mcp` (`/mcp`, `/mcp/<token>`): only for `Origin: https://claude.ai`, which
 *   is reflected with `Vary: Origin`; any other origin, or none, gets no CORS
 *   headers. Server-side clients send no Origin and are unaffected.
 * - `none` (`/audit/mcp`, unknown paths): no CORS headers.
 */
function corsHeadersFor(request: Request, route: CorsRoute): Record<string, string> {
  if (route === "public") {
    return {
      "Access-Control-Allow-Origin": "*",
      "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
      "Access-Control-Allow-Headers": "Content-Type, Mcp-Session-Id",
      "Access-Control-Max-Age": "86400",
      "Access-Control-Expose-Headers": "X-Yahoo-Cache, X-Sec-Cache",
    };
  }
  if (route === "mcp" && request.headers.get("Origin") === MCP_ALLOWED_ORIGIN) {
    return {
      "Access-Control-Allow-Origin": MCP_ALLOWED_ORIGIN,
      "Vary": "Origin",
      "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
      "Access-Control-Allow-Headers": "Content-Type, Mcp-Session-Id, Authorization",
      "Access-Control-Max-Age": "86400",
      "Access-Control-Expose-Headers": "X-Yahoo-Cache, X-Sec-Cache",
    };
  }
  return {};
}

function isMcpPath(pathname: string): boolean {
  return pathname === "/mcp" || pathname.startsWith("/mcp/");
}

/** Largest accepted request body: 1 MiB. */
const MAX_BODY_BYTES = 1_048_576;
/** Most tools/call requests accepted in one JSON-RPC batch. */
const MAX_TOOL_CALLS_PER_BATCH = 1;

/** HTTP 401 body; it names the path form only while `/mcp/<token>` is accepted (MCP_PATH_TOKEN, 4.2.0). */
function authRequiredBody(env: Env) {
  return {
    jsonrpc: "2.0",
    id: null,
    error: {
      code: -32001,
      message: pathTokenEnabled(env)
        ? "AUTH_REQUIRED: a valid credential is required (Authorization: Bearer <token> or /mcp/<token>)."
        : "AUTH_REQUIRED: a valid credential is required (Authorization: Bearer <token>).",
      data: { code: "AUTH_REQUIRED" },
    },
  };
}

/** The Worker's name in wrangler.toml; preview hosts are `<alias or version>-<name>.<subdomain>.workers.dev`. */
const WORKER_NAME = "yahoo-finance-mcp";
const PREVIEW_HOST = new RegExp(`^[a-z0-9-]+-${WORKER_NAME}\\.[a-z0-9-]+\\.workers\\.dev$`);
const DEFAULT_PREVIEW_MAX_AGE_HOURS = 2;

/**
 * A preview URL of a version uploaded more than PREVIEW_MAX_AGE_HOURS ago (4.2.0).
 * Preview URLs run with production secrets, so after the deploy's candidate
 * checks they answer 403 for everything but /health. Production hosts and
 * rollbacks are unaffected. Fails closed: no upload time means expired.
 */
export function isExpiredPreview(hostname: string, env: Env, nowMs: number): boolean {
  if (!PREVIEW_HOST.test(hostname.toLowerCase())) return false;
  const uploaded = Date.parse(String(env.CF_VERSION_METADATA?.timestamp ?? ""));
  if (!Number.isFinite(uploaded)) return true;
  const hours = Number(env.PREVIEW_MAX_AGE_HOURS);
  const maxAgeMs = (Number.isFinite(hours) && hours > 0 ? hours : DEFAULT_PREVIEW_MAX_AGE_HOURS) * 3_600_000;
  return nowMs - uploaded > maxAgeMs;
}

/** HTTP 429 body for a personal key over its per-minute or daily limit (2.18.0); the AUTH_REQUIRED shape plus retryAfterSeconds. */
function keyRateLimitedBody(retryAfterSeconds: number) {
  return {
    jsonrpc: "2.0",
    id: null,
    error: {
      code: -32029,
      message: "Key rate limit reached.",
      data: { code: "KEY_RATE_LIMITED", retryAfterSeconds },
    },
  };
}

function rpcError(record: RequestRecord, status: number, code: number, message: string, dataCode: string, cors: Record<string, string>): Response {
  return recordedJson(record, { jsonrpc: "2.0", id: null, error: { code, message, data: { code: dataCode } } }, status, {}, cors);
}

/** `grace` (the default) serves requests without a credential; anything else enforces. */
function authEnforced(env: Env): boolean {
  const mode = typeof env.MCP_AUTH_MODE === "string" ? env.MCP_AUTH_MODE.trim().toLowerCase() : "";
  return mode !== "" && mode !== "grace";
}

function isToolCall(message: unknown): boolean {
  return typeof message === "object" && message !== null && (message as { method?: unknown }).method === "tools/call";
}

function json(data: unknown, status = 200, extraHeaders: Record<string, string> = {}, cors: Record<string, string> = {}): Response {
  return new Response(JSON.stringify(data), {
    status,
    headers: { "Content-Type": "application/json", ...cors, ...extraHeaders },
  });
}

export default {
  async fetch(request: Request, env: Env, ctx?: ExecutionContext): Promise<Response> {
    // Populate module-level env store so response wrappers and tools
    // can read Cloudflare runtime bindings (e.g. MCP_ENVELOPE_V2).
    setWorkerEnv({
      ...env,
      WORKER_VERSION_ID: env.CF_VERSION_METADATA?.id,
    });
    setEvidenceBucket(env.EVIDENCE_BUCKET);
    markYahooCacheActivity();
    const { method } = request;
    const { pathname } = new URL(request.url);

    // CORS preflight
    if (method === "OPTIONS") {
      const route: CorsRoute = pathname === "/" || pathname === "/health" ? "public" : isMcpPath(pathname) ? "mcp" : "none";
      return new Response(null, { status: 204, headers: corsHeadersFor(request, route) });
    }

    // Health check
    if (pathname === "/" || pathname === "/health") {
      return json({
        name: "yahoo-finance-mcp",
        status: "ok",
        transport: "streamable-http",
        serverVersion: getServerVersion(),
        buildVersion: getBuildVersion(),
        buildSha: getWorkerVar("BUILD_SHA")?.trim() || null,
        deployedAt: getWorkerVar("DEPLOYED_AT")?.trim() || null,
        workerVersionId: env.CF_VERSION_METADATA?.id ?? null,
        yahooCache: yahooCacheStats(),
        secDocumentCache: secDocumentCacheStats(),
      }, 200, {}, corsHeadersFor(request, "public"));
    }

    // Old preview versions (4.2.0): nothing but /health once the candidate window has passed.
    if (isExpiredPreview(new URL(request.url).hostname, env, Date.now())) {
      return json({
        error: "PREVIEW_EXPIRED",
        message: "This preview version has expired. Use the production address.",
      }, 403, { "Cache-Control": "no-store" });
    }

    // Audit endpoint
    if (pathname === "/audit/mcp") {
      if (method !== "GET") {
        return new Response("Method Not Allowed", { status: 405 });
      }
      const token = getWorkerVar("AUDIT_TOKEN");
      if (!token) {
        return new Response("Not Found", { status: 404 });
      }
      const authHeader = request.headers.get("Authorization") ?? "";
      if (!timingSafeEqual(authHeader, `Bearer ${token}`)) {
        return new Response("Unauthorized", { status: 401 });
      }
      return json(await runAudit());
    }

    // Sign-in (4.1.0): /authorize, /oauth/*, OAuth metadata, and /mcp without the
    // owner token or a personal key. Off unless OAUTH_KV, the allowlist and an upstream are set.
    if (routesToOAuth(request, pathname, env)) {
      const executionContext = ctx ?? { waitUntil() {}, passThroughOnException() {}, props: {} } as unknown as ExecutionContext;
      return handleOAuth(request, env, executionContext, (req, e, caller) => recordMcp(req, e as Env, "header", async () => caller));
    }

    // MCP endpoint: /mcp, or /mcp/<token> with the credential in the path
    const credential = resolveCredential(request, pathname, env);
    if (credential.route === "mcp") {
      // A failing key store or usage counter throws in identifyCaller: fail closed (500, outcome exception).
      return recordMcp(request, env, credential.transport, () => identifyCaller(request, pathname, env, credential.status));
    }

    return new Response("Not Found", { status: 404 });
  },
};

/** One telemetry data point per /mcp request, rejections included (2.11.1). */
async function recordMcp(
  request: Request,
  env: Env,
  transport: CredentialTransport,
  identify: () => Promise<CallerIdentity>,
): Promise<Response> {
  const startedAt = Date.now();
  const record = newRequestRecord(transport);
  let response: Response;
  try {
    const caller = await identify();
    response = await serveMcp(request, env, caller, record);
  } catch (error) {
    record.outcome = "exception";
    record.httpStatus = 500;
    record.body = null;
    writeRequestDataPoint(env.TELEMETRY, record, startedAt);
    throw error;
  }
  record.httpStatus = response.status;
  writeRequestDataPoint(env.TELEMETRY, record, startedAt);
  return response;
}

/** Like json(), and keeps the body text on the telemetry record (measured only when the binding is present). */
function recordedJson(
  record: RequestRecord,
  data: unknown,
  status: number,
  extraHeaders: Record<string, string>,
  cors: Record<string, string>,
): Response {
  record.body = JSON.stringify(data);
  return new Response(record.body, {
    status,
    headers: { "Content-Type": "application/json", ...cors, ...extraHeaders },
  });
}

function reject(record: RequestRecord, action: string, errorCode: string): RequestRecord {
  record.action = action;
  record.outcome = "rejected";
  record.errorCode = errorCode;
  return record;
}

async function serveMcp(request: Request, env: Env, caller: CallerIdentity, record: RequestRecord): Promise<Response> {
  const { method } = request;
  const cors = corsHeadersFor(request, "mcp");
  // Telemetry key id: `owner`, a personal key's id, or `-` when no key is identified.
  record.keyId = caller.keyId;
  // Auth first, so an unauthenticated client learns nothing about limits or methods.
  if (caller.kind === "rejected" || (caller.kind === "anonymous" && authEnforced(env))) {
    return recordedJson(reject(record, "rejected:auth", "AUTH_REQUIRED"), authRequiredBody(env), 401, { "WWW-Authenticate": 'Bearer realm="yahoo-finance-mcp"' }, cors);
  }
  if (caller.kind === "limited") {
    const retryAfter = caller.retryAfterSeconds;
    return recordedJson(reject(record, "rejected:key_limit", "KEY_RATE_LIMITED"), keyRateLimitedBody(retryAfter), 429, { "Retry-After": String(retryAfter) }, cors);
  }

  if (method !== "POST") {
    reject(record, "rejected:method", "").body = "Method Not Allowed";
    return new Response("Method Not Allowed", { status: 405, headers: cors });
  }

  const tooLarge = () => {
    const code = "PAYLOAD_TOO_LARGE";
    reject(record, "rejected:body_size", code);
    return rpcError(record, 413, -32600, `PAYLOAD_TOO_LARGE: request body exceeds ${MAX_BODY_BYTES} bytes.`, code, cors);
  };
  const declaredLength = Number(request.headers.get("Content-Length"));
  if (Number.isFinite(declaredLength) && declaredLength > MAX_BODY_BYTES) return tooLarge();
  const text = await request.text();
  if (new TextEncoder().encode(text).length > MAX_BODY_BYTES) return tooLarge();

  let body: unknown;
  try {
    body = JSON.parse(text);
  } catch {
    return recordedJson(
      reject(record, "rejected:invalid", "-32700"),
      { jsonrpc: "2.0", id: null, error: { code: -32700, message: "Parse error" } },
      400,
      {},
      cors,
    );
  }

  if (Array.isArray(body)) {
    if (body.length === 0) {
      return recordedJson(reject(record, "rejected:invalid", "-32600"), { jsonrpc: "2.0", id: null, error: { code: -32600, message: "Invalid Request" } }, 400, {}, cors);
    }
    if (body.filter(isToolCall).length > MAX_TOOL_CALLS_PER_BATCH) {
      reject(record, "rejected:batch", "BATCH_LIMIT_EXCEEDED");
      return rpcError(
        record,
        400, -32600,
        `BATCH_LIMIT_EXCEEDED: at most ${MAX_TOOL_CALLS_PER_BATCH} tools/call per request.`,
        "BATCH_LIMIT_EXCEEDED",
        cors,
      );
    }
  }

  const { action, domain } = classifyBody(body);
  record.action = action;
  record.domain = domain;
  logDispatchStart(action, domain);

  try {
    const authorizationHeaderPresent = (request.headers.get("Authorization") ?? "").trim() !== "";
    const { result, scope } = await withRequestFacts(
      { authorizationHeaderPresent, credentialTransport: record.credentialTransport, paidProvidersAllowed: caller.paidProviders },
      () => withCacheScope(() => {
        record.scope = currentRootScope();
        return handleMcp(body);
      }),
    );

    // Null means the request was notification-only — no response body needed
    if (result === null) {
      return new Response(null, { status: 202, headers: cors });
    }

    const { outcome, errorCode } = classifyResult(result);
    record.outcome = outcome;
    record.errorCode = errorCode;
    // Where this request's Yahoo and SEC data came from: process
    // memory, a request already in flight, the edge cache, or the
    // provider itself.
    return recordedJson(record, result, 200, {
      "X-Yahoo-Cache": formatCacheUsage(scope.caches.yahoo),
      "X-Sec-Cache": formatCacheUsage(scope.caches.sec),
    }, cors);
  } catch (e) {
    const message = e instanceof Error ? e.message : "Internal server error";
    record.outcome = "exception";
    record.errorCode = "-32603";
    return recordedJson(
      record,
      { jsonrpc: "2.0", id: null, error: { code: -32603, message } },
      500,
      {},
      cors,
    );
  }
}

async function runAudit(): Promise<Record<string, unknown>> {
  const healthRaw = await callTool("health_check", {});
  let health: Record<string, unknown> = {};
  try { health = JSON.parse(healthRaw) as Record<string, unknown>; } catch { /* ignore */ }
  return {
    auditVersion: "1",
    generatedAt: new Date().toISOString(),
    toolCount: TOOLS.length,
    tools: TOOLS.map(t => ({ name: t.name })),
    health,
  };
}
