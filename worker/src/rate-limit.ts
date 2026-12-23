/**
 * Workers Rate Limiting bindings (4.2.0). Each binding counts requests per key
 * in 60-second windows, separately in each Cloudflare location, so limits are
 * approximate. They are guards: a missing binding or a failing call never
 * blocks a request.
 *
 * - `SIGNIN_LIMITER`: the anonymous sign-in pages (`/oauth/register`,
 *   `/authorize`, `/oauth/callback`), keyed by the caller's IP address.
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
