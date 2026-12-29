/**
 * Workers Rate Limiting bindings (4.2.0). Each binding counts requests per key
 * in 60-second windows, separately in each Cloudflare location, so limits are
 * approximate. They are guards: a missing binding or a failing call never
 * blocks a request.
 *
 * - `SIGNIN_LIMITER`: the anonymous sign-in pages (`/oauth/register`,
 *   `/authorize`, `/oauth/callback`), keyed by the caller's network (clientNetwork).
 * - `MCP_CALLER_LIMITER`: `/mcp` calls of each signed-in person (keyed by
 *   their short id), and of the owner token when `OWNER_RATE_LIMIT = "on"`.
 */

export const RATE_LIMIT_RETRY_AFTER_SECONDS = 60;

interface RateLimiterLike {
  limit(options: { key: string }): Promise<{ success: boolean }>;
}

function limiterFrom(value: unknown): RateLimiterLike | null {
  return value && typeof value === "object" && typeof (value as { limit?: unknown }).limit === "function"
    ? value as RateLimiterLike
    : null;
}

/** True only when the named binding exists and says this key is over its limit. */
export async function overRateLimit(env: Record<string, unknown>, binding: string, key: string): Promise<boolean> {
  const limiter = limiterFrom(env[binding]);
  if (!limiter) return false;
  try {
    const { success } = await limiter.limit({ key });
    return success === false;
  } catch {
    return false;
  }
}

/**
 * The network a caller's address belongs to: an IPv4 address as it is, an IPv6
 * address as its /64, because one connection is normally given a whole /64 and
 * can use a new address from it for every request. Anything else is "unknown".
 */
export function clientNetwork(ip: string | null): string {
  const value = (ip ?? "").trim().toLowerCase();
  const mapped = /^::ffff:(\d{1,3}(?:\.\d{1,3}){3})$/.exec(value);
  if (mapped) return mapped[1];
  if (/^\d{1,3}(?:\.\d{1,3}){3}$/.test(value)) return value;
  let host: string;
  try {
    // The URL parser validates the address and writes it in one canonical form.
    host = new URL(`http://[${value}]/`).hostname.slice(1, -1);
  } catch {
    return "unknown";
  }
  const [head, tail] = host.split("::");
  const left = head === "" ? [] : head.split(":");
  const right = tail ? tail.split(":") : [];
  const groups = tail === undefined ? left : [...left, ...Array<string>(8 - left.length - right.length).fill("0"), ...right];
  return `${groups.slice(0, 4).join(":")}::/64`;
}
