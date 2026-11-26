// Test entrypoint. The bundle contains both revisions and has its own DO namespace.
// See docs/cloudflare-r2.md for the module layout.
import { AppendLog as Baseline } from "./reference-log.mjs";
import handler, { AppendLog as Candidate } from "./worker.mjs";
import { authorized, parseKey } from "./http.mjs";
import { runDrainTrial } from "./drain.mjs";

const prefix = "bench/paired-opt/";

export class AppendLog extends Candidate {
  constructor(ctx, env) {
    const counters = { epoch: crypto.randomUUID(), alarms: 0, puts: 0, heads: 0 };
    const bucket = env.ARCHIVE;
    const scoped = { ...env, ARCHIVE: {
      get: (key, options) => bucket.get(prefix + key, options),
      head: (key) => { counters.heads++; return bucket.head(prefix + key); },
      put: (key, body, options) => { counters.puts++; return bucket.put(prefix + key, body, options); },
    } };
    super(ctx, scoped);
    this.baseline = new Baseline(ctx, scoped);
    this.counters = counters;
    this.version = ctx.storage.kv.get("variant");
  }

  select(version) {
    const state = super.progress();
    if (state.archived_generation !== state.generation || this.ctx.storage.kv.get("draft")) {
      throw new Error("Previous trial still has staged writes");
    }
    this.ctx.storage.kv.put("variant", version);
    this.version = version;
  }

  append(...args) {
    return this.version === "reference" ? this.baseline.append(...args) : super.append(...args);
  }

  alarm() {
    this.counters.alarms++;
    return this.version === "reference" ? this.baseline.alarm() : super.alarm();
  }

  progress() {
    return { ...super.progress(), counters: { ...this.counters } };
  }
}

export default {
  async fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (path === "/healthz") return handler.fetch(request, env);
    if (!authorized(request, env.APPEND_BEARER_TOKEN)) return new Response(null, { status: 401 });
    const route = ["/v1/objects/", "/v1/batches/", "/bench/archive/", "/bench/put/"].find((start) => path.startsWith(start));
    if (route) {
      const key = parseKey(path.slice(route.length));
      if (!key || !/^(pair-[a-z0-9-]{6,80}$|bench-[a-f0-9-]{12}\/)/.test(key)) return new Response(null, { status: 400 });
      if (route !== "/bench/put/") return handler.fetch(request, env);
      const bucket = env.ARCHIVE;
      return handler.fetch(request, { ...env, ARCHIVE: {
        put: (k, bytes) => bucket.put(prefix + k, bytes),
        get: (k) => bucket.get(prefix + k),
      } });
    }
    if (request.method !== "POST" || !["/_test/measure", "/_test/select"].includes(path)) {
      return new Response(null, { status: 404 });
    }
    const options = await request.json();
    const version = request.headers.get("X-Test-Variant");
    if (!/^pair-[a-z0-9-]{6,80}$/.test(options.key) || !["reference", "optimized"].includes(version)) {
      return new Response(null, { status: 400 });
    }
    const log = env.LOGS.getByName(options.key, { locationHint: "wnam" });
    await log.select(version);
    if (path === "/_test/select") return new Response(null, { status: 204 });
    const result = await runDrainTrial((req) => handler.fetch(req, env), {
      ...options, origin: new URL(request.url).origin, token: env.APPEND_BEARER_TOKEN,
    });
    return Response.json({ ...result, colo: request.cf?.colo });
  },
};
