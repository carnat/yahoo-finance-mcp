/**
 * Sign-in providers for /mcp sign-in (4.1.0), chosen with `OAUTH_UPSTREAM`. See oauth.ts.
 *
 * "access": Cloudflare Access for SaaS (OIDC). The person types their email and
 * gets a one-time code, or uses any identity provider the Access app allows.
 * The Access app's policy decides who can get a code; `OAUTH_ALLOWED_USERS`
 * (email addresses) is checked again on every request, so removing an address
 * there cuts that person off at once, and an Access policy set too wide can't
 * let strangers in.
 *
 * Secrets: ACCESS_TEAM_DOMAIN (`<team>.cloudflareaccess.com`), ACCESS_CLIENT_ID,
 * ACCESS_CLIENT_SECRET. The Access app needs PKCE on and the redirect URL
 * `https://<host>/oauth/callback`.
 */

import { registerUpstream, type UpstreamIdentity, type UpstreamProvider } from "./oauth.js";

function str(env: Record<string, unknown>, name: string): string {
  const value = env[name];
  return typeof value === "string" ? value.trim() : "";
}

/**
 * `<team>.cloudflareaccess.com` from the setting (a bare team name, the host, or
 * `https://` plus the host), or null. Only Cloudflare Access hosts are accepted,
 * so a mistyped setting can never send the client secret anywhere else.
 */
export function accessTeamHost(value: string): string | null {
  let host = value.trim().toLowerCase().replace(/^https:\/\//, "").replace(/\/+$/, "");
  if (host !== "" && !host.includes(".")) host = `${host}.cloudflareaccess.com`;
  return /^[a-z0-9]([a-z0-9-]*[a-z0-9])?\.cloudflareaccess\.com$/.test(host) ? host : null;
}

function issuer(env: Record<string, unknown>): string {
  const host = accessTeamHost(str(env, "ACCESS_TEAM_DOMAIN"));
  return `https://${host}/cdn-cgi/access/sso/oidc/${encodeURIComponent(str(env, "ACCESS_CLIENT_ID"))}`;
}

function decodeJwtPayload(jwt: string): Record<string, unknown> | null {
  const parts = jwt.split(".");
  if (parts.length !== 3) return null;
  try {
    const b64 = parts[1].replace(/-/g, "+").replace(/_/g, "/");
    const padded = b64 + "=".repeat((4 - (b64.length % 4)) % 4);
    const json = new TextDecoder().decode(Uint8Array.from(atob(padded), c => c.charCodeAt(0)));
    const value: unknown = JSON.parse(json);
    return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : null;
  } catch {
    return null;
  }
}

/**
 * The ID token comes straight from Access's token endpoint over TLS, in answer
 * to this Worker's own client secret, so its signature need not be checked
 * (OIDC Core 3.1.3.7). Issuer, audience and expiry still are.
 */
export function claimsFromIdToken(idToken: unknown, env: Record<string, unknown>, nowSeconds: number): Record<string, unknown> | null {
  if (typeof idToken !== "string") return null;
  const claims = decodeJwtPayload(idToken);
  if (!claims) return null;
  if (claims.iss !== issuer(env)) return null;
  const clientId = str(env, "ACCESS_CLIENT_ID");
  const aud = claims.aud;
  if (!(aud === clientId || (Array.isArray(aud) && aud.includes(clientId)))) return null;
  if (typeof claims.exp !== "number" || claims.exp < nowSeconds - 60) return null;
  return claims;
}

export const cloudflareAccess: UpstreamProvider = {
  name: "Cloudflare Access",

  configured(env) {
    return accessTeamHost(str(env, "ACCESS_TEAM_DOMAIN")) !== null
      && str(env, "ACCESS_CLIENT_ID") !== ""
      && str(env, "ACCESS_CLIENT_SECRET") !== "";
  },

  authorizeUrl(env, { state, codeChallenge, redirectUri }) {
    const url = new URL(`${issuer(env)}/authorization`);
    url.searchParams.set("response_type", "code");
    url.searchParams.set("client_id", str(env, "ACCESS_CLIENT_ID"));
    url.searchParams.set("redirect_uri", redirectUri);
    url.searchParams.set("scope", "openid email");
    url.searchParams.set("state", state);
    url.searchParams.set("code_challenge", codeChallenge);
    url.searchParams.set("code_challenge_method", "S256");
    return url.toString();
  },

  async exchange(env, { code, verifier, redirectUri }): Promise<UpstreamIdentity> {
    const response = await fetch(`${issuer(env)}/token`, {
      method: "POST",
      headers: { "Content-Type": "application/x-www-form-urlencoded", Accept: "application/json" },
      body: new URLSearchParams({
        grant_type: "authorization_code",
        code,
        redirect_uri: redirectUri,
        client_id: str(env, "ACCESS_CLIENT_ID"),
        client_secret: str(env, "ACCESS_CLIENT_SECRET"),
        code_verifier: verifier,
      }),
    });
    if (!response.ok) throw new Error(`Cloudflare Access token endpoint answered ${response.status}`);
    const body = await response.json().catch(() => null) as Record<string, unknown> | null;
    if (!body || typeof body !== "object") throw new Error("Cloudflare Access token endpoint returned no JSON");

    let claims = claimsFromIdToken(body.id_token, env, Math.floor(Date.now() / 1000));
    if ((!claims || typeof claims.email !== "string") && typeof body.access_token === "string") {
      const info = await fetch(`${issuer(env)}/userinfo`, {
        headers: { Authorization: `Bearer ${body.access_token}`, Accept: "application/json" },
      });
      if (!info.ok) throw new Error(`Cloudflare Access userinfo answered ${info.status}`);
      const userinfo = await info.json().catch(() => null) as Record<string, unknown> | null;
      if (userinfo && typeof userinfo === "object" && (!claims || userinfo.sub === claims.sub)) {
        claims = { ...(claims ?? {}), ...userinfo };
      }
    }
    const sub = claims?.sub;
    const email = claims?.email;
    if (typeof sub !== "string" || sub === "" || typeof email !== "string" || !email.includes("@")) {
      throw new Error("Cloudflare Access did not confirm an email address");
    }
    if (claims?.email_verified === false) throw new Error("Cloudflare Access email is not verified");
    return { subject: `access:${sub}`, allowKeys: [email.trim().toLowerCase()] };
  },
};

registerUpstream("access", cloudflareAccess);
