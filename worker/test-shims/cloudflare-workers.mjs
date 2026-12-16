// Node test stand-in for the Workers runtime module "cloudflare:workers".
// Only test bundles alias to this file; wrangler builds use the real module.
export class WorkerEntrypoint {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
  }
}
export class DurableObject {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
  }
}
