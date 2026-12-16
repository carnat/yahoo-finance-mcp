#!/usr/bin/env python3
"""Worker sign-in for /mcp (4.1.0).

Drives the bundled Worker entry point (worker/src/index.ts) in Node with real
Request objects, an in-memory KV for OAUTH_KV and a fake upstream sign-in
provider, through the whole flow an MCP client follows: the 401 challenge,
protected-resource and authorization-server metadata, dynamic client
registration, the consent page, the upstream round trip, the allowlist, the
code-for-token exchange and an authenticated /mcp call.

Also checked: removing someone from the allowlist cuts off their token at once;
the owner token and personal keys keep the existing path while sign-in is on;
with sign-in off (no OAUTH_KV) the Worker behaves exactly as 4.0.4; the consent
page escapes a client's self-chosen name; no token, upstream code or login
reaches a log line, and no token reaches the telemetry record.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
WORKER = ROOT / "worker"
# Test bundles run in Node, which has no "cloudflare:workers" module.
CF_WORKERS_SHIM = f"--alias:cloudflare:workers={WORKER / 'test-shims' / 'cloudflare-workers.mjs'}"
ESBUILD = WORKER / "node_modules" / ".bin" / "esbuild"

OWNER = "tok-7c1e9a2b5d3f4086-OWNER"

AUTH_REQUIRED_BODY = (
    '{"jsonrpc":"2.0","id":null,"error":{"code":-32001,"message":"AUTH_REQUIRED: a valid credential is required '
    '(Authorization: Bearer <token> or /mcp/<token>).","data":{"code":"AUTH_REQUIRED"}}}'
)
PING_OK = {"jsonrpc": "2.0", "id": 1, "result": {}}

_HARNESS = r"""
const [bundleUrl] = process.argv.slice(-1);
const mod = await import(bundleUrl);
const worker = mod.default;
const oauth = mod.oauth;
const OWNER = process.env.TEST_OWNER;
const ORIGIN = "https://mcp.example.test";
const CLIENT_REDIRECT = "https://claude.ai/api/mcp/auth_callback";
const ctx = { waitUntil() {}, passThroughOnException() {}, props: {} };

const logs = [];
for (const level of ["log", "info", "warn", "error", "debug"]) {
  console[level] = (...args) => { logs.push(args.map((a) => typeof a === "string" ? a : JSON.stringify(a)).join(" ")); };
}
globalThis.fetch = async () => new Response("unavailable", { status: 503 });

function fakeKv() {
  const store = new Map();
  const live = (k) => {
    const e = store.get(k);
    if (!e) return null;
    if (e.expiresAt && e.expiresAt <= Date.now()) { store.delete(k); return null; }
    return e;
  };
  return {
    store,
    async get(key, opt) {
      const e = live(key);
      if (!e) return null;
      const type = typeof opt === "string" ? opt : opt?.type;
      return type === "json" ? JSON.parse(e.value) : e.value;
    },
    async getWithMetadata(key, opt) {
      const e = live(key);
      if (!e) return { value: null, metadata: null };
      const type = typeof opt === "string" ? opt : opt?.type;
      return { value: type === "json" ? JSON.parse(e.value) : e.value, metadata: e.metadata ?? null };
    },
    async put(key, value, opts = {}) {
      let expiresAt = null;
      if (opts.expirationTtl) expiresAt = Date.now() + opts.expirationTtl * 1000;
      if (opts.expiration) expiresAt = opts.expiration * 1000;
      store.set(key, { value: typeof value === "string" ? value : JSON.stringify(value), expiresAt, metadata: opts.metadata });
    },
    async delete(key) { store.delete(key); },
    async list({ prefix = "", limit = 1000, cursor } = {}) {
      const names = [...store.keys()].filter((k) => k.startsWith(prefix) && live(k)).sort();
      const start = cursor ? Number(cursor) : 0;
      const page = names.slice(start, start + limit);
      const done = start + limit >= names.length;
      return { keys: page.map((name) => ({ name, metadata: store.get(name)?.metadata })), list_complete: done, cursor: done ? undefined : String(start + limit) };
    },
  };
}

// Fake upstream: the "code" names who signs in; anything else fails.
const UPSTREAM_CODES = { "code-alice": "alice", "code-mallory": "mallory" };
const exchanges = [];
oauth.setUpstreamForTests({
  name: "Example",
  configured: () => true,
  authorizeUrl: (_env, p) => `https://upstream.example.test/authorize?state=${encodeURIComponent(p.state)}&code_challenge=${p.codeChallenge}&redirect_uri=${encodeURIComponent(p.redirectUri)}`,
  async exchange(_env, p) {
    exchanges.push({ redirectUri: p.redirectUri, verifierLength: p.verifier.length });
    const who = UPSTREAM_CODES[p.code];
    if (!who) throw new Error("upstream exchange failed");
    return { subject: `example:${who}-id`, allowKeys: [who, `id:${who}-id`] };
  },
});

const points = [];
const telemetry = { writeDataPoint(p) { points.push(p); } };
const kv = fakeKv();
const ENV = { TOOL_MODE: "grouped", MCP_TOKEN: OWNER, MCP_AUTH_MODE: "enforce", OAUTH_KV: kv, OAUTH_ALLOWED_USERS: "Alice, bob", TELEMETRY: telemetry };
const OFF = { TOOL_MODE: "grouped", MCP_TOKEN: OWNER, MCP_AUTH_MODE: "enforce" };

const everything = [];
const jar = new Map();
async function send(env, path, { method = "GET", headers = {}, body, cookies = true } = {}) {
  const h = new Headers(headers);
  if (cookies && jar.size) h.set("Cookie", [...jar].map(([k, v]) => `${k}=${v}`).join("; "));
  const response = await worker.fetch(new Request(path.startsWith("http") ? path : ORIGIN + path, { method, headers: h, body, redirect: "manual" }), env, ctx);
  for (const c of response.headers.getSetCookie?.() ?? []) {
    const [pair] = c.split(";");
    const i = pair.indexOf("=");
    const name = pair.slice(0, i), value = pair.slice(i + 1);
    if (/max-age=0/i.test(c) || value === "") jar.delete(name); else jar.set(name, value);
  }
  const text = await response.text();
  const out = { status: response.status, headers: Object.fromEntries(response.headers.entries()), text };
  try { out.json = JSON.parse(text); } catch { out.json = null; }
  everything.push(text, JSON.stringify(out.headers));
  return out;
}
const ping = JSON.stringify({ jsonrpc: "2.0", id: 1, method: "ping" });
const post = (env, path, extra = {}) => send(env, path, { method: "POST", headers: { "Content-Type": "application/json", ...extra }, body: ping });

async function b64url(bytes) { return Buffer.from(bytes).toString("base64url"); }
async function challenge(verifier) { return b64url(new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(verifier)))); }

const r = {};
r.unauth = await post(ENV, "/mcp");
r.prm = await send(ENV, "/.well-known/oauth-protected-resource/mcp");
r.asm = await send(ENV, "/.well-known/oauth-authorization-server");
r.register = await send(ENV, "/oauth/register", { method: "POST", headers: { "Content-Type": "application/json" },
  body: JSON.stringify({ client_name: "<script>alert(1)</script>Claude", redirect_uris: [CLIENT_REDIRECT], token_endpoint_auth_method: "none", grant_types: ["authorization_code", "refresh_token"], response_types: ["code"] }) });
const clientId = r.register.json?.client_id;

async function authorize(who, decision = "approve", env = ENV) {
  jar.clear();
  const verifier = Buffer.from(crypto.getRandomValues(new Uint8Array(32))).toString("base64url");
  const q = new URLSearchParams({ response_type: "code", client_id: clientId, redirect_uri: CLIENT_REDIRECT, code_challenge: await challenge(verifier),
    code_challenge_method: "S256", state: `st-${who}`, scope: "mcp", resource: `${ORIGIN}/mcp` });
  const out = { verifier };
  out.consent = await send(env, `/authorize?${q}`);
  const handle = /name="handle" value="([^"]+)"/.exec(out.consent.text)?.[1];
  out.approve = await send(env, "/authorize", { method: "POST", headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: new URLSearchParams({ handle, decision }).toString() });
  if (decision !== "approve") return out;
  const up = new URL(out.approve.headers.location);
  out.upstreamHost = up.host;
  out.upstreamUrl = { host: up.host, path: up.pathname, params: Object.fromEntries(up.searchParams.entries()) };
  out.callback = await send(env, `/oauth/callback?code=code-${who}&state=${encodeURIComponent(up.searchParams.get("state"))}`);
  const back = out.callback.headers.location ? new URL(out.callback.headers.location) : null;
  out.back = back ? { origin: back.origin + back.pathname, state: back.searchParams.get("state"), hasCode: back.searchParams.has("code"), error: back.searchParams.get("error") } : null;
  if (back?.searchParams.get("code")) {
    out.token = await send(env, "/oauth/token", { method: "POST", headers: { "Content-Type": "application/x-www-form-urlencoded" },
      body: new URLSearchParams({ grant_type: "authorization_code", code: back.searchParams.get("code"), redirect_uri: CLIENT_REDIRECT, client_id: clientId, code_verifier: verifier, resource: `${ORIGIN}/mcp` }).toString() });
  }
  return out;
}

r.alice = await authorize("alice");
const accessToken = r.alice.token?.json?.access_token;
const pointsBefore = points.length;
r.aliceMcp = await post(ENV, "/mcp", { Authorization: `Bearer ${accessToken}` });
r.alicePoint = points.slice(pointsBefore);
r.aliceRemoved = await post({ ...ENV, OAUTH_ALLOWED_USERS: "bob" }, "/mcp", { Authorization: `Bearer ${accessToken}` });
r.garbageToken = await post(ENV, "/mcp", { Authorization: "Bearer not-a-real-token" });
r.mallory = await authorize("mallory");
r.denied = await authorize("alice", "deny");

r.ownerHeader = await post(ENV, "/mcp", { Authorization: `Bearer ${OWNER}` });
r.ownerPath = await post(ENV, `/mcp/${OWNER}`);
r.personalKeyShape = await post(ENV, "/mcp", { Authorization: `Bearer yfk_${"A".repeat(43)}` });
r.health = await send(ENV, "/health");

r.offUnauth = await post(OFF, "/mcp");
r.offAuthorize = await send(OFF, "/authorize");
r.offPrm = await send(OFF, "/.well-known/oauth-protected-resource/mcp");
r.offOwner = await post(OFF, "/mcp", { Authorization: `Bearer ${OWNER}` });

r.callerUnit = {
  full: await oauth.oauthCaller({ subject: "example:alice-id", allowKeys: ["alice"] }, { OAUTH_ALLOWED_USERS: "alice", OAUTH_FULL_ACCESS_USERS: "ALICE" }),
  friend: await oauth.oauthCaller({ subject: "example:bob-id", allowKeys: ["bob"] }, { OAUTH_ALLOWED_USERS: "alice bob", OAUTH_FULL_ACCESS_USERS: "alice" }),
  byId: await oauth.oauthCaller({ subject: "example:bob-id", allowKeys: ["bob", "id:bob-id"] }, { OAUTH_ALLOWED_USERS: "id:bob-id" }),
  malformed: await oauth.oauthCaller({ allowKeys: ["alice"] }, { OAUTH_ALLOWED_USERS: "alice" }),
};
r.activeUnit = {
  noKv: oauth.oauthActive({ OAUTH_ALLOWED_USERS: "alice" }),
  emptyList: oauth.oauthActive({ OAUTH_KV: kv, OAUTH_ALLOWED_USERS: " , " }),
};
oauth.setUpstreamForTests(undefined);
r.activeUnit.noUpstream = oauth.oauthActive({ OAUTH_KV: kv, OAUTH_ALLOWED_USERS: "alice" });

// ── Cloudflare Access upstream, end to end against a fake Access ──────────
const ACCESS_SECRET = "sec-access-9f3b2c";
const ISS = "https://myteam.cloudflareaccess.com/cdn-cgi/access/sso/oidc/cid-123";
const AENV = { ...ENV, OAUTH_UPSTREAM: "access", ACCESS_TEAM_DOMAIN: "myteam", ACCESS_CLIENT_ID: "cid-123",
  ACCESS_CLIENT_SECRET: ACCESS_SECRET, OAUTH_ALLOWED_USERS: "carol@example.com, dave@example.com" };
const jwt = (claims) => `${Buffer.from('{"alg":"RS256"}').toString("base64url")}.${Buffer.from(JSON.stringify(claims)).toString("base64url")}.sig`;
const now = Math.floor(Date.now() / 1000);
const ACCESS_CODES = {
  "code-carol": { id_token: jwt({ iss: ISS, aud: ["cid-123"], exp: now + 300, sub: "carol-sub", email: "Carol@Example.com" }) },
  "code-dave": { id_token: jwt({ iss: ISS, aud: "cid-123", exp: now + 300, sub: "dave-sub" }), access_token: "at-dave" },
  "code-erin": { id_token: jwt({ iss: ISS, aud: "cid-123", exp: now + 300, sub: "erin-sub", email: "erin@example.com" }) },
  "code-forged": { id_token: jwt({ iss: "https://evil.example/oidc", aud: "cid-123", exp: now + 300, sub: "x", email: "carol@example.com" }) },
};
const accessCalls = [];
globalThis.fetch = async (input, init = {}) => {
  const url = new URL(typeof input === "string" ? input : input.url);
  if (url.host !== "myteam.cloudflareaccess.com") return new Response("unavailable", { status: 503 });
  if (url.pathname === "/cdn-cgi/access/sso/oidc/cid-123/token" && init.method === "POST") {
    const form = new URLSearchParams(String(init.body));
    accessCalls.push({ path: "token", grant: form.get("grant_type"), secretOk: form.get("client_secret") === ACCESS_SECRET,
      clientId: form.get("client_id"), redirectUri: form.get("redirect_uri"), hasVerifier: (form.get("code_verifier") ?? "").length >= 43 });
    const answer = ACCESS_CODES[form.get("code")];
    return answer ? Response.json({ token_type: "Bearer", ...answer }) : Response.json({ error: "invalid_grant" }, { status: 400 });
  }
  if (url.pathname === "/cdn-cgi/access/sso/oidc/cid-123/userinfo") {
    const auth = new Headers(init.headers).get("Authorization");
    accessCalls.push({ path: "userinfo", auth });
    return auth === "Bearer at-dave" ? Response.json({ sub: "dave-sub", email: "dave@example.com" }) : new Response("no", { status: 401 });
  }
  return new Response("not found", { status: 404 });
};
r.access = {
  active: oauth.oauthActive(AENV),
  activeWithoutSecret: oauth.oauthActive({ ...AENV, ACCESS_CLIENT_SECRET: "" }),
  activeWithForeignHost: oauth.oauthActive({ ...AENV, ACCESS_TEAM_DOMAIN: "login.evil.example" }),
  hosts: ["myteam", "https://myteam.cloudflareaccess.com/", "MyTeam.CloudflareAccess.com", "evil.example",
    "myteam.cloudflareaccess.com.evil.example", "http://myteam.cloudflareaccess.com", ""].map((v) => mod.upstreams.accessTeamHost(v)),
  carol: await authorize("carol", "approve", AENV),
  dave: await authorize("dave", "approve", AENV),
  erin: await authorize("erin", "approve", AENV),
  forged: await authorize("forged", "approve", AENV),
};
r.access.carolMcp = await post(AENV, "/mcp", { Authorization: `Bearer ${r.access.carol.token?.json?.access_token}` });
r.access.calls = accessCalls;
// Everything the sign-in stored, as text: every KV key and value.
r.kvDump = [...kv.store.entries()].map(([k, e]) => `${k}\n${e.value}\n${JSON.stringify(e.metadata ?? null)}`);


r.exchanges = exchanges;
r.secrets = { accessToken, refreshToken: r.alice.token?.json?.refresh_token ?? null, accessSecret: ACCESS_SECRET };
r.logs = logs;
r.points = points.map((p) => p.blobs);
r.everything = everything;
process.stdout.write(JSON.stringify(r) + "\n");
"""


def _node() -> str | None:
    node = os.environ.get("NODE_BINARY") or shutil.which("node")
    return node if node and ESBUILD.exists() else None


_RESULT: dict = {}


def _run() -> dict:
    if _RESULT:
        return _RESULT
    node = _node()
    with tempfile.TemporaryDirectory(dir=WORKER, prefix=".oauth-test-") as tmp:
        tmp_path = Path(tmp)
        entry = tmp_path / "entry.ts"
        entry.write_text(
            'export { default } from "../src/index.ts";\n'
            'export * as oauth from "../src/oauth.ts";\n'
            'export * as upstreams from "../src/oauth-upstreams.ts";\n',
            encoding="utf-8",
        )
        bundle = tmp_path / "worker.mjs"
        subprocess.run(
            [str(ESBUILD), str(entry), "--bundle", CF_WORKERS_SHIM, "--format=esm", "--platform=node",
             f"--outfile={bundle}", "--log-level=error"],
            cwd=WORKER, check=True, capture_output=True, text=True, timeout=180,
        )
        harness = tmp_path / "harness.mjs"
        harness.write_text(_HARNESS, encoding="utf-8")
        env = {**os.environ, "TEST_OWNER": OWNER}
        proc = subprocess.run([node, str(harness), bundle.as_uri()], cwd=WORKER,
                              capture_output=True, text=True, timeout=300, env=env)
        if proc.returncode != 0:
            raise AssertionError(f"harness failed:\n{proc.stderr[-4000:]}")
        _RESULT.update(json.loads(proc.stdout.strip().splitlines()[-1]))
    return _RESULT


@unittest.skipIf(_node() is None, "node and worker/node_modules (npm ci) are required")
class TestWorkerSignIn(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.r = _run()

    def served(self, name: str) -> None:
        res = self.r[name]
        self.assertEqual(res.get("status"), 200, f"{name}: {res}")
        self.assertEqual(json.loads(res["text"]), PING_OK, name)

    def legacy_unauthorized(self, res: dict, name: str) -> None:
        self.assertEqual(res.get("status"), 401, f"{name}: {res}")
        self.assertEqual(res["text"], AUTH_REQUIRED_BODY, name)

    # ── Discovery ──────────────────────────────────────────────────────────

    def test_unauthenticated_mcp_points_clients_at_the_metadata(self):
        res = self.r["unauth"]
        self.assertEqual(res["status"], 401)
        challenge = res["headers"].get("www-authenticate", "")
        self.assertIn('resource_metadata="https://mcp.example.test/.well-known/oauth-protected-resource/mcp"', challenge)
        self.assertIn('scope="mcp"', challenge)

    def test_protected_resource_metadata(self):
        prm = self.r["prm"]["json"]
        self.assertEqual(prm["resource"], "https://mcp.example.test/mcp")
        self.assertEqual(prm["authorization_servers"], ["https://mcp.example.test"])
        self.assertEqual(prm["bearer_methods_supported"], ["header"])

    def test_authorization_server_metadata(self):
        asm = self.r["asm"]["json"]
        self.assertEqual(asm["issuer"], "https://mcp.example.test")
        self.assertEqual(asm["authorization_endpoint"], "https://mcp.example.test/authorize")
        self.assertEqual(asm["token_endpoint"], "https://mcp.example.test/oauth/token")
        self.assertEqual(asm["registration_endpoint"], "https://mcp.example.test/oauth/register")
        self.assertIn("S256", asm["code_challenge_methods_supported"])

    def test_dynamic_client_registration(self):
        self.assertIn(self.r["register"]["status"], (200, 201))
        self.assertTrue(self.r["register"]["json"]["client_id"])

    # ── The sign-in flow ───────────────────────────────────────────────────

    def test_consent_page_is_safe_and_escapes_the_client_name(self):
        page = self.r["alice"]["consent"]
        self.assertEqual(page["status"], 200)
        self.assertNotIn("<script>alert(1)</script>", page["text"])
        self.assertIn("&#60;script&#62;", page["text"])
        self.assertIn("claude.ai", page["text"])
        self.assertIn("Continue with Example", page["text"])
        self.assertIn("frame-ancestors 'none'", page["headers"].get("content-security-policy", ""))

    def test_allowed_person_gets_a_working_token(self):
        alice = self.r["alice"]
        self.assertEqual(alice["upstreamHost"], "upstream.example.test")
        self.assertEqual(alice["back"]["origin"], "https://claude.ai/api/mcp/auth_callback")
        self.assertEqual(alice["back"]["state"], "st-alice")
        self.assertTrue(alice["back"]["hasCode"])
        self.assertEqual(alice["token"]["status"], 200, alice["token"])
        self.assertTrue(self.r["secrets"]["accessToken"])
        self.served("aliceMcp")
        self.assertEqual(self.r["exchanges"][0]["redirectUri"], "https://mcp.example.test/oauth/callback")

    def test_telemetry_records_an_8_hex_id_and_header_transport(self):
        blobs = self.r["alicePoint"]
        self.assertEqual(len(blobs), 1)
        flat = json.dumps(blobs)
        self.assertRegex(flat, r'"[0-9a-f]{8}"')
        self.assertNotIn("alice", flat)
        self.assertNotIn(self.r["secrets"]["accessToken"], flat)

    def test_removing_someone_from_the_list_cuts_their_token_off_at_once(self):
        self.legacy_unauthorized(self.r["aliceRemoved"], "aliceRemoved")

    def test_unknown_bearer_token_is_rejected(self):
        self.assertEqual(self.r["garbageToken"]["status"], 401)

    def test_person_not_on_the_list_gets_no_code(self):
        mallory = self.r["mallory"]
        self.assertEqual(mallory["callback"]["status"], 403)
        self.assertIn("isn't on the list", mallory["callback"]["text"])
        self.assertIsNone(mallory["back"])
        self.assertNotIn("token", mallory)

    def test_cancel_returns_access_denied_to_the_client(self):
        loc = self.r["denied"]["approve"]["headers"]["location"]
        self.assertTrue(loc.startswith("https://claude.ai/api/mcp/auth_callback?"), loc)
        self.assertIn("error=access_denied", loc)
        self.assertIn("state=st-alice", loc)

    # ── The existing credentials keep working ──────────────────────────────

    def test_owner_token_and_path_still_work_while_sign_in_is_on(self):
        self.served("ownerHeader")
        self.served("ownerPath")

    def test_personal_key_shape_stays_on_the_existing_path(self):
        self.legacy_unauthorized(self.r["personalKeyShape"], "personalKeyShape")

    def test_health_is_unchanged(self):
        self.assertEqual(self.r["health"]["status"], 200)

    # ── Sign-in off ────────────────────────────────────────────────────────

    def test_without_oauth_kv_the_worker_behaves_as_before(self):
        self.legacy_unauthorized(self.r["offUnauth"], "offUnauth")
        self.assertEqual(self.r["offUnauth"]["headers"]["www-authenticate"], 'Bearer realm="yahoo-finance-mcp"')
        self.assertEqual(self.r["offAuthorize"]["status"], 404)
        self.assertEqual(self.r["offPrm"]["status"], 404)
        self.served("offOwner")

    def test_sign_in_needs_kv_a_list_and_an_upstream(self):
        self.assertEqual(self.r["activeUnit"], {"noKv": False, "emptyList": False, "noUpstream": False})

    # ── Caller identity ────────────────────────────────────────────────────

    def test_caller_identity(self):
        unit = self.r["callerUnit"]
        self.assertEqual(unit["full"]["kind"], "key")
        self.assertTrue(unit["full"]["paidProviders"])
        self.assertRegex(unit["full"]["keyId"], r"^[0-9a-f]{8}$")
        self.assertEqual(unit["friend"]["kind"], "key")
        self.assertFalse(unit["friend"]["paidProviders"])
        self.assertEqual(unit["byId"]["kind"], "key")
        self.assertEqual(unit["malformed"]["kind"], "rejected")

    # ── Privacy ────────────────────────────────────────────────────────────

    def test_no_secret_or_login_in_logs(self):
        logs = "\n".join(self.r["logs"])
        for secret in (self.r["secrets"]["accessToken"], self.r["secrets"]["refreshToken"], "code-alice", OWNER):
            if secret:
                self.assertNotIn(secret, logs)
        self.assertNotIn("alice", logs.lower())
        for item in (self.r["secrets"]["accessSecret"], "carol", "at-dave", "code-carol"):
            self.assertNotIn(item, logs.lower() if item == "carol" else logs)

    def test_owner_token_never_in_a_response(self):
        for item in self.r["everything"]:
            self.assertNotIn(OWNER, item)
            self.assertNotIn(self.r["secrets"]["accessSecret"], item)

    def test_no_email_address_in_plain_text_anywhere(self):
        """Addresses live only inside the library's encrypted grant props: never in a KV key or value,
        a log line, a telemetry record or a response body."""
        self.assertTrue(self.r["access"]["carol"]["back"]["hasCode"])
        places = {
            "kv": self.r["kvDump"],
            "logs": self.r["logs"],
            "telemetry": [json.dumps(p) for p in self.r["points"]],
            "responses": self.r["everything"],
        }
        self.assertTrue(places["kv"])
        for where, items in places.items():
            text = "\n".join(items).lower()
            for address in ("carol@example.com", "dave@example.com", "erin@example.com"):
                self.assertNotIn(address, text, f"{address} found in {where}")
                self.assertNotIn(address.split("@")[0] + "%40", text, f"{address} found url-encoded in {where}")
            for login in ("alice", "mallory"):
                if where != "responses":
                    self.assertNotIn(login, text, f"{login} found in {where}")

    # ── Cloudflare Access ──────────────────────────────────────────────────

    def test_access_is_on_only_with_its_secrets_and_a_cloudflare_access_host(self):
        a = self.r["access"]
        self.assertTrue(a["active"])
        self.assertFalse(a["activeWithoutSecret"])
        self.assertFalse(a["activeWithForeignHost"])
        self.assertEqual(a["hosts"], ["myteam.cloudflareaccess.com", "myteam.cloudflareaccess.com",
                                      "myteam.cloudflareaccess.com", None, None, None, None])

    def test_access_sign_in_goes_to_the_team_with_pkce(self):
        up = self.r["access"]["carol"]["upstreamUrl"]
        self.assertEqual(up["host"], "myteam.cloudflareaccess.com")
        self.assertEqual(up["path"], "/cdn-cgi/access/sso/oidc/cid-123/authorization")
        params = up["params"]
        self.assertEqual(params["client_id"], "cid-123")
        self.assertEqual(params["scope"], "openid email")
        self.assertEqual(params["code_challenge_method"], "S256")
        self.assertEqual(params["redirect_uri"], "https://mcp.example.test/oauth/callback")
        self.assertNotIn("client_secret", params)

    def test_access_person_on_the_list_gets_a_working_token(self):
        carol = self.r["access"]["carol"]
        self.assertEqual(carol["callback"]["status"], 302, carol["callback"])
        self.assertTrue(carol["back"]["hasCode"])
        self.assertEqual(carol["token"]["status"], 200)
        res = self.r["access"]["carolMcp"]
        self.assertEqual(res["status"], 200, res)
        self.assertEqual(json.loads(res["text"]), PING_OK)
        token_calls = [c for c in self.r["access"]["calls"] if c["path"] == "token"]
        self.assertTrue(token_calls)
        for call in token_calls:
            self.assertEqual(call["grant"], "authorization_code")
            self.assertTrue(call["secretOk"])
            self.assertTrue(call["hasVerifier"])
            self.assertEqual(call["clientId"], "cid-123")
            self.assertEqual(call["redirectUri"], "https://mcp.example.test/oauth/callback")

    def test_access_email_from_userinfo_when_the_id_token_has_none(self):
        dave = self.r["access"]["dave"]
        self.assertTrue(dave["back"]["hasCode"], dave["callback"])
        self.assertIn({"path": "userinfo", "auth": "Bearer at-dave"}, self.r["access"]["calls"])

    def test_access_email_not_on_the_list_gets_no_code(self):
        erin = self.r["access"]["erin"]
        self.assertEqual(erin["callback"]["status"], 403)
        self.assertNotIn("location", erin["callback"]["headers"])

    def test_access_id_token_from_another_issuer_is_refused(self):
        forged = self.r["access"]["forged"]
        self.assertEqual(forged["callback"]["status"], 502)
        self.assertNotIn("location", forged["callback"]["headers"])


if __name__ == "__main__":
    unittest.main()
