/**
 * Sign-in for /mcp (4.1.0). Worker only.
 *
 * MCP clients (Claude, ChatGPT, Claude Code) connect to `https://<host>/mcp` with
 * no secret in the address: an unauthenticated request gets a 401 that points at
 * this Worker's OAuth metadata, the client registers itself (Dynamic Client
 * Registration), and the person signs in with an outside provider (the upstream).
 * Only people on the allowlist get a token. The library
 * `@cloudflare/workers-oauth-provider` is the authorization server; this module
 * owns the consent page, the upstream round trip and the allowlist.
 *
 * Active only when all of these are present, so a deploy without them behaves
 * exactly as 4.0.4:
 *   - KV binding `OAUTH_KV` (the library's grants, clients and tokens, hashed);
 *   - `OAUTH_ALLOWED_USERS`: who may sign in (comma or space separated);
 *   - a configured upstream (`OAUTH_UPSTREAM` and that provider's secrets).
 *
 * While active, the owner token and personal keys keep working as before
 * (`Authorization: Bearer <token>` or `/mcp/<token>`), so an existing connector
 * keeps working until it is replaced.
 *
 * Never logged or returned: tokens, upstream codes, upstream access tokens, or
 * the signed-in person's login or email. Telemetry sees an 8-hex id only.
 */

import {
  AuthorizationError,
  CimdFetchError,
  OAuthProvider,
  authorizationErrorRedirect,
  type AuthRequest,
  type ConsentDescription,
  type OAuthHelpers,
} from "@cloudflare/workers-oauth-provider";
import { timingSafeEqual } from "./auth.js";
import { ACCESS_KEY_SHAPE, usageCounterFor } from "./access-keys.js";
import { RATE_LIMIT_RETRY_AFTER_SECONDS, clientNetwork, overRateLimit } from "./rate-limit.js";
import type { CallerIdentity } from "./auth.js";

// ── Configuration ──────────────────────────────────────────────────────────

export const AUTHORIZE_PATH = "/authorize";
export const CALLBACK_PATH = "/oauth/callback";
export const TOKEN_PATH = "/oauth/token";
export const REGISTER_PATH = "/oauth/register";
export const MCP_SCOPE = "mcp";

/** Access tokens last an hour; a grant lasts while it is used at least every 30 days. */
const ACCESS_TOKEN_TTL_SECONDS = 3600;
const REFRESH_TOKEN_TTL_SECONDS = 30 * 86_400;

/** Who signed in, as the upstream reports it. */
export interface UpstreamIdentity {
  /** Stable, provider-prefixed id (for example `github:123`). The grant's userId. */
  subject: string;
  /** Lower-case names the allowlist may use for this person (for example a login and `id:123`). */
  allowKeys: string[];
}

/** An outside sign-in provider (GitHub, Google, ...). */
export interface UpstreamProvider {
  /** Shown on the consent page: "Continue with <name>". */
  readonly name: string;
  configured(env: Record<string, unknown>): boolean;
  authorizeUrl(env: Record<string, unknown>, p: { state: string; codeChallenge: string; redirectUri: string }): string;
  /** Exchange the upstream code. Throws on any failure; the message carries no code or token. */
  exchange(env: Record<string, unknown>, p: { code: string; verifier: string; redirectUri: string }): Promise<UpstreamIdentity>;
}

const UPSTREAMS: Record<string, UpstreamProvider> = {};

/** A colon-free, stable id for the grant store, so the login never becomes a KV key. */
export async function grantUserId(subject: string): Promise<string> {
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(`grant:${subject}`));
  return Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, "0")).join("");
}

/** Register a provider under its `OAUTH_UPSTREAM` name. */
export function registerUpstream(key: string, provider: UpstreamProvider): void {
  UPSTREAMS[key] = provider;
}

let injectedUpstream: UpstreamProvider | null | undefined;

/** Tests only: replace the upstream (null forces it absent; undefined restores the env choice). */
export function setUpstreamForTests(provider: UpstreamProvider | null | undefined): void {
  injectedUpstream = provider;
  providers.clear();
}

function upstreamFor(env: Record<string, unknown>): UpstreamProvider | null {
  if (injectedUpstream !== undefined) return injectedUpstream;
  const key = typeof env.OAUTH_UPSTREAM === "string" ? env.OAUTH_UPSTREAM.trim().toLowerCase() : "";
  const provider = UPSTREAMS[key];
  return provider && provider.configured(env) ? provider : null;
}

/** Parse a comma- or space-separated list into lower-case entries. */
export function parseUserList(value: unknown): Set<string> {
  if (typeof value !== "string") return new Set();
  return new Set(value.split(/[\s,]+/).map(s => s.trim().toLowerCase()).filter(s => s !== ""));
}

function isKvLike(value: unknown): boolean {
  return !!value && typeof value === "object"
    && typeof (value as { get?: unknown }).get === "function"
    && typeof (value as { put?: unknown }).put === "function";
}

/** Sign-in is on only with the KV store, a non-empty allowlist and a configured upstream. */
export function oauthActive(env: Record<string, unknown>): boolean {
  return isKvLike(env.OAUTH_KV) && parseUserList(env.OAUTH_ALLOWED_USERS).size > 0 && upstreamFor(env) !== null;
}

function matches(list: Set<string>, keys: string[]): boolean {
  return keys.some(k => list.has(k.toLowerCase()));
}

// ── Routing ────────────────────────────────────────────────────────────────

function isOAuthPath(pathname: string): boolean {
  return pathname === AUTHORIZE_PATH
    || pathname === CALLBACK_PATH
    || pathname === TOKEN_PATH
    || pathname === REGISTER_PATH
    || pathname.startsWith("/.well-known/oauth-");
}

/**
 * Whether the request belongs to sign-in. False whenever sign-in is off. For
 * `/mcp`, a Bearer header that is the owner token or has the personal-key shape
 * stays on the existing path, as does every `/mcp/<token>` request.
 */
export function routesToOAuth(request: Request, pathname: string, env: Record<string, unknown>): boolean {
  if (!oauthActive(env)) return false;
  if (isOAuthPath(pathname)) return true;
  if (pathname !== "/mcp") return false;
  const match = /^bearer[ \t]+(\S.*)$/i.exec((request.headers.get("Authorization") ?? "").trim());
  if (!match) return true;
  const presented = match[1].trim();
  const owner = typeof env.MCP_TOKEN === "string" ? env.MCP_TOKEN : "";
  if (owner !== "" && timingSafeEqual(presented, owner)) return false;
  if (ACCESS_KEY_SHAPE.test(presented)) return false;
  return true;
}

// ── Caller identity for a signed-in person ─────────────────────────────────

interface GrantProps {
  subject: string;
  allowKeys: string[];
}

async function shortId(subject: string): Promise<string> {
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(`oauth:${subject}`));
  return [...new Uint8Array(digest).slice(0, 4)].map(b => b.toString(16).padStart(2, "0")).join("");
}

/**
 * The caller for a valid sign-in token. The allowlist is read again on every
 * request, so removing someone takes effect at once. People on
 * `OAUTH_FULL_ACCESS_USERS` also get the paid providers.
 */
const DEFAULT_OAUTH_PER_MINUTE_LIMIT = 60;
const DEFAULT_OAUTH_DAILY_LIMIT = 1000;

/** A positive whole-number setting, or the default when unset or invalid. */
function limitSetting(value: unknown, fallback: number): number {
  const n = typeof value === "string" ? Number(value.trim()) : typeof value === "number" ? value : NaN;
  return Number.isInteger(n) && n > 0 && n <= 1_000_000 ? n : fallback;
}

export async function oauthCaller(props: unknown, env: Record<string, unknown>): Promise<CallerIdentity> {
  const p = props as Partial<GrantProps> | null;
  if (!p || typeof p.subject !== "string" || !Array.isArray(p.allowKeys)) {
    return { kind: "rejected", keyId: "-", paidProviders: false };
  }
  const keys = p.allowKeys.filter((k): k is string => typeof k === "string");
  if (!matches(parseUserList(env.OAUTH_ALLOWED_USERS), keys)) {
    return { kind: "rejected", keyId: "-", paidProviders: false };
  }
  const paid = matches(parseUserList(env.OAUTH_FULL_ACCESS_USERS), keys);
  const keyId = await shortId(p.subject);
  if (await overRateLimit(env, "MCP_CALLER_LIMITER", `caller:${keyId}`)) {
    return { kind: "limited", keyId, paidProviders: false, retryAfterSeconds: RATE_LIMIT_RETRY_AFTER_SECONDS };
  }
  // Daily limit, once the KeyUsage Durable Object is bound as USAGE. Throws (fail closed) if it fails.
  const counter = usageCounterFor(env);
  if (counter) {
    const decision = await counter.checkAndIncrement(
      `oauth-${keyId}`,
      limitSetting(env.OAUTH_PER_MINUTE_LIMIT, DEFAULT_OAUTH_PER_MINUTE_LIMIT),
      limitSetting(env.OAUTH_DAILY_LIMIT, DEFAULT_OAUTH_DAILY_LIMIT),
    );
    if (!decision.allowed) {
      return { kind: "limited", keyId, paidProviders: false, retryAfterSeconds: decision.retryAfterSeconds };
    }
  }
  return { kind: "key", keyId, paidProviders: paid };
}

// ── Provider (one per origin, so the resource URL matches the host) ────────

export type ServeMcp = (request: Request, env: Record<string, unknown>, caller: CallerIdentity) => Promise<Response>;

type Env = Record<string, unknown>;

const providers = new Map<string, OAuthProvider<Env>>();

function providerFor(origin: string, serve: ServeMcp): OAuthProvider<Env> {
  const cached = providers.get(origin);
  if (cached) return cached;
  const provider = new OAuthProvider<Env>({
    apiRoute: "/mcp",
    apiHandler: {
      async fetch(request, env, ctx) {
        const caller = await oauthCaller((ctx as unknown as { props?: unknown }).props, env);
        return serve(request, env, caller);
      },
    },
    defaultHandler: {
      async fetch(request, env) {
        return authorizeRoutes(request as unknown as Request, env);
      },
    },
    // Client ID Metadata Documents would let /authorize fetch a caller-chosen URL; keep them off.
    clientIdMetadataDocumentEnabled: false,
    authorizeEndpoint: AUTHORIZE_PATH,
    tokenEndpoint: TOKEN_PATH,
    clientRegistrationEndpoint: REGISTER_PATH,
    scopesSupported: [MCP_SCOPE, "offline_access"],
    requiredScopes: [MCP_SCOPE],
    accessTokenTTL: ACCESS_TOKEN_TTL_SECONDS,
    refreshTokenTTL: REFRESH_TOKEN_TTL_SECONDS,
    refreshTokenIdleTTL: REFRESH_TOKEN_TTL_SECONDS,
    resourceMetadata: {
      resource: `${origin}/mcp`,
      authorization_servers: [origin],
      bearer_methods_supported: ["header"],
      resource_name: "Yahoo Finance MCP",
    },
  });
  if (providers.size >= 16) providers.clear();
  providers.set(origin, provider);
  return provider;
}

/** Serve a request that `routesToOAuth` claimed. */
export async function handleOAuth(request: Request, env: Env, ctx: ExecutionContext, serve: ServeMcp): Promise<Response> {
  const url = new URL(request.url);
  if (url.pathname === REGISTER_PATH || url.pathname === AUTHORIZE_PATH || url.pathname === CALLBACK_PATH) {
    const network = clientNetwork(request.headers.get("CF-Connecting-IP"));
    if (await overRateLimit(env, "SIGNIN_LIMITER", `signin:${network}`)) return tooManyRequests(url.pathname);
  }
  if (url.pathname === REGISTER_PATH && request.method === "POST") {
    const checked = await checkRegistration(request, env);
    if (checked instanceof Response) return checked;
    request = checked;
  }
  return providerFor(url.origin.toLowerCase(), serve).fetch(request, env, ctx);
}

// ── Client registration ────────────────────────────────────────────────────

/** Where an app that registers itself may have access sent, besides the person's own computer. */
const DEFAULT_REDIRECT_HOSTS = "claude.ai claude.com chatgpt.com";
/** Largest registration accepted. Real ones are under 2 KB, and each accepted one is stored for 90 days. */
const MAX_REGISTRATION_BYTES = 16_384;

function registrationRefused(status: number, error: string, description: string): Response {
  return new Response(JSON.stringify({ error, error_description: description }), {
    status,
    headers: { "Content-Type": "application/json", "Cache-Control": "no-store" },
  });
}

/** The first redirect URI outside the allowed hosts, or null. App schemes pass: the library never sends a code to one. */
export function refusedRedirectUri(redirectUris: unknown, allowedHosts: Set<string>): string | null {
  if (!Array.isArray(redirectUris)) return null;
  for (const uri of redirectUris) {
    let url: URL;
    try {
      url = new URL(String(uri));
    } catch {
      continue; // The library refuses it with its own message.
    }
    if (url.protocol === "https:" && !allowedHosts.has(url.hostname.toLowerCase())) return String(uri);
  }
  return null;
}

/**
 * The checks a registration passes before the library sees it: refuse it when `OAUTH_CLIENT_REGISTRATION` is "off" (for
 * once every app is connected; registered apps keep working), when it is larger
 * than MAX_REGISTRATION_BYTES, or when it would send access to a host outside
 * `OAUTH_REDIRECT_HOSTS`. Returns the request to pass on, its body read once.
 */
async function checkRegistration(request: Request, env: Env): Promise<Request | Response> {
  if (typeof env.OAUTH_CLIENT_REGISTRATION === "string" && env.OAUTH_CLIENT_REGISTRATION.trim().toLowerCase() === "off") {
    return registrationRefused(403, "access_denied", "This server is not accepting new apps.");
  }
  const tooLarge = () => registrationRefused(413, "invalid_client_metadata", `A registration may be at most ${MAX_REGISTRATION_BYTES} bytes.`);
  if (Number(request.headers.get("Content-Length")) > MAX_REGISTRATION_BYTES) return tooLarge();
  const text = await request.text();
  if (new TextEncoder().encode(text).length > MAX_REGISTRATION_BYTES) return tooLarge();
  let redirectUris: unknown;
  try {
    redirectUris = (JSON.parse(text) as { redirect_uris?: unknown } | null)?.redirect_uris;
  } catch {
    redirectUris = undefined; // The library answers malformed JSON.
  }
  const configured = parseUserList(env.OAUTH_REDIRECT_HOSTS);
  const refused = refusedRedirectUri(redirectUris, configured.size > 0 ? configured : parseUserList(DEFAULT_REDIRECT_HOSTS));
  if (refused !== null) {
    return registrationRefused(400, "invalid_redirect_uri", "This server does not send access to that redirect address.");
  }
  return new Request(request.url, { method: "POST", headers: request.headers, body: text });
}

function tooManyRequests(pathname: string): Response {
  const headers = new Headers({ "Retry-After": String(RATE_LIMIT_RETRY_AFTER_SECONDS), "Cache-Control": "no-store" });
  if (pathname === REGISTER_PATH) {
    headers.set("Content-Type", "application/json");
    return new Response(JSON.stringify({
      error: "temporarily_unavailable",
      error_description: "Too many sign-in requests from this address. Try again in a minute.",
    }), { status: 429, headers });
  }
  return page("Too many tries", "<p>There were too many sign-in attempts from your network. Wait a minute, then start connecting again from your app.</p>", 429, headers);
}

// ── /authorize, consent and the upstream round trip ────────────────────────

const escapeHtml = (value: string) => value.replace(/[&<>"']/g, ch => `&#${ch.charCodeAt(0)};`);

function page(title: string, body: string, status: number, headers?: Headers, formTargets: string[] = []): Response {
  const h = headers ?? new Headers();
  h.set("Content-Type", "text/html; charset=utf-8");
  h.set("Cache-Control", "no-store");
  // Browsers apply form-action to the redirects that follow a form post, so the
  // consent form also lists where approving (the sign-in provider) and
  // cancelling (the app's redirect URI) send the browser.
  const formAction = ["'self'", ...formTargets].join(" ");
  h.set("Content-Security-Policy", `default-src 'none'; style-src 'unsafe-inline'; form-action ${formAction}; frame-ancestors 'none'`);
  h.set("X-Frame-Options", "DENY");
  h.set("Referrer-Policy", "no-referrer");
  const html = `<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">`
    + `<title>${escapeHtml(title)}</title>`
    + `<style>body{font:16px/1.5 system-ui,sans-serif;max-width:32rem;margin:3rem auto;padding:0 1rem}`
    + `button{font:inherit;padding:.5rem 1rem;margin-right:.5rem}.warn{color:#a33}</style>`
    + `<body><h1>${escapeHtml(title)}</h1>${body}</body></html>`;
  return new Response(html, { status, headers: h });
}

export function consentPage(details: ConsentDescription, handle: string, upstreamName: string): string {
  const name = escapeHtml(details.clientName);
  const origin = details.clientDomain
    ? `Published by <strong>${escapeHtml(details.clientDomain)}</strong>.`
    : "This app registered itself, so its name is not verified.";
  const loopback = details.redirectIsLoopback
    ? `<p class="warn"><strong>This sends access to an app on your computer.</strong> Continue only if you just started connecting from it.</p>`
    : "";
  return `<p><strong>${name}</strong> wants to use the Yahoo Finance MCP for you. ${origin}</p>`
    + `<p>Access will be sent to <strong>${escapeHtml(details.redirectHost)}</strong>.</p>${loopback}`
    + `<p>You'll sign in with ${escapeHtml(upstreamName)}. Only people the owner has added can connect.</p>`
    + `<form method="post" action="${AUTHORIZE_PATH}">`
    + `<input type="hidden" name="handle" value="${escapeHtml(handle)}">`
    + `<button name="decision" value="approve">Continue with ${escapeHtml(upstreamName)}</button>`
    + `<button name="decision" value="deny">Cancel</button></form>`;
}

/** A CSP source for where a URL points: its origin, or its scheme for an app scheme (`myapp:`). */
export function cspSource(url: string): string | null {
  let parsed: URL;
  try {
    parsed = new URL(url);
  } catch {
    return null;
  }
  if (parsed.origin !== "null" && /^https?:\/\/[a-z0-9.\-\[\]:]+$/i.test(parsed.origin)) return parsed.origin.toLowerCase();
  return /^[a-z][a-z0-9+.\-]*:$/i.test(parsed.protocol) && !/^(javascript|data|blob|file):$/i.test(parsed.protocol)
    ? parsed.protocol.toLowerCase()
    : null;
}

function base64url(bytes: Uint8Array): string {
  let s = "";
  for (const b of bytes) s += String.fromCharCode(b);
  return btoa(s).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

async function s256(verifier: string): Promise<string> {
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(verifier));
  return base64url(new Uint8Array(digest));
}

function newVerifier(): string {
  return base64url(crypto.getRandomValues(new Uint8Array(32)));
}

function redirect(location: string, headers?: Headers): Response {
  const h = headers ?? new Headers();
  h.set("Location", location);
  h.set("Cache-Control", "no-store");
  return new Response(null, { status: 302, headers: h });
}

async function authorizeRoutes(request: Request, env: Env): Promise<Response> {
  const { pathname, origin } = new URL(request.url);
  const oauth = env.OAUTH_PROVIDER as OAuthHelpers;
  const upstream = upstreamFor(env);
  if (!upstream) return new Response("Not Found", { status: 404 });
  try {
    if (pathname === AUTHORIZE_PATH && request.method === "GET") {
      const authRequest: AuthRequest = await oauth.parseAuthRequest(request);
      const details = await oauth.describeConsent(authRequest);
      const consent = await oauth.beginConsent(authRequest);
      const targets = [cspSource(upstream.authorizeUrl(env, { state: "-", codeChallenge: "-", redirectUri: `${origin}${CALLBACK_PATH}` })), cspSource(authRequest.redirectUri)];
      return page("Connect to Yahoo Finance MCP", consentPage(details, consent.handle, upstream.name), 200, consent.headers,
        targets.filter((t): t is string => t !== null));
    }
    if (pathname === AUTHORIZE_PATH && request.method === "POST") {
      const form = await request.formData();
      const handle = String(form.get("handle") ?? "");
      if (form.get("decision") !== "approve") {
        const denied = await oauth.denyConsent(request, handle);
        return new Response(null, { status: 302, headers: denied.headers });
      }
      const approved = await oauth.approveConsent(request, handle, { scope: [MCP_SCOPE] });
      const verifier = newVerifier();
      const { state, headers } = await oauth.beginUpstream(approved.request, { data: { verifier }, headers: approved.headers });
      const location = upstream.authorizeUrl(env, { state, codeChallenge: await s256(verifier), redirectUri: `${origin}${CALLBACK_PATH}` });
      return redirect(location, headers);
    }
    if (pathname === CALLBACK_PATH && request.method === "GET") {
      const { request: original, data, headers } = await oauth.finishUpstream<{ verifier: string }>(request);
      const params = new URL(request.url).searchParams;
      const code = params.get("code");
      if (params.get("error") || !code) {
        return redirect(authorizationErrorRedirect(original, "access_denied"), headers);
      }
      let identity: UpstreamIdentity;
      try {
        identity = await upstream.exchange(env, { code, verifier: data.verifier, redirectUri: `${origin}${CALLBACK_PATH}` });
      } catch {
        return page("Sign-in didn't work", `<p>${escapeHtml(upstream.name)} didn't confirm who you are. Close this page and try connecting again.</p>`, 502, headers);
      }
      if (!matches(parseUserList(env.OAUTH_ALLOWED_USERS), identity.allowKeys)) {
        return page("This account can't connect", `<p>You signed in, but this ${escapeHtml(upstream.name)} account isn't on the list of people who may use this MCP. Ask its owner to add you.</p>`, 403, headers);
      }
      const { redirectTo } = await oauth.completeAuthorization({
        request: original,
        // The library keys grants by userId and forbids ":" in it, so use a hash of the subject.
        userId: await grantUserId(identity.subject),
        metadata: {},
        scope: original.scope,
        props: { subject: identity.subject, allowKeys: identity.allowKeys } satisfies GrantProps,
      });
      return redirect(redirectTo, headers);
    }
    return new Response("Not Found", { status: 404 });
  } catch (error) {
    if (error instanceof AuthorizationError && error.redirectTo) return redirect(error.redirectTo);
    if (error instanceof AuthorizationError || error instanceof CimdFetchError) {
      return page("Couldn't connect", "<p>This connection request expired or couldn't be checked. Close this page and start connecting again from your app.</p>", 400);
    }
    throw error;
  }
}
