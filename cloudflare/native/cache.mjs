const MAX_BODY = 1024 * 1024;
const MAX_BYTES = 8 * 1024 * 1024;
const MAX_ENTRIES = 256;
const variants = ["range", "if-match", "if-none-match", "if-modified-since", "if-unmodified-since"];

export class ReadCache {
  #entries = new Map();
  #bytes = 0;
  #generation = 0;

  invalidate() {
    this.#entries.clear();
    this.#bytes = 0;
    this.#generation++;
  }

  key(request) {
    if (request.headers.has("cache-control") || request.headers.has("pragma")
      || request.headers.has("cookie") || request.headers.has("origin")) return null;
    const url = new URL(request.url);
    return JSON.stringify([request.method, url.pathname + url.search,
      variants.map((name) => request.headers.get(name))]);
  }

  #remove(key, entry) {
    this.#entries.delete(key);
    this.#bytes -= entry.bytes?.byteLength ?? 0;
  }

  lookup(key) {
    const entry = this.#entries.get(key);
    if (!entry) return null;
    this.#remove(key, entry);
    const age = Date.now() - entry.start;
    if (age >= entry.ttl) return null;
    this.#entries.set(key, entry);
    this.#bytes += entry.bytes?.byteLength ?? 0;
    const headers = new Headers(entry.headers);
    headers.set("x-append-cache", "HIT");
    headers.set("age", String(Math.floor(age / 1000)));
    return new Response(entry.bytes, { status: entry.status, headers, encodeBody: "manual" });
  }

  start() {
    return { generation: this.#generation, start: Date.now() };
  }

  capture(ctx, key, stamp, response, ttl) {
    const { headers, status } = response;
    const control = headers.get("cache-control") ?? "";
    if (![200, 206, 204, 304].includes(status) || headers.has("vary") || headers.has("set-cookie")
      || /(?:^|,)\s*(?:private|no-store|no-cache)(?:\s*[,=]|$)/i.test(control)) return response;
    for (const age of control.matchAll(/(?:^|,)\s*(?:s-maxage|max-age)\s*=\s*"?(\d+)/gi)) {
      ttl = Math.min(ttl, Number(age[1]) * 1000);
    }
    if (headers.has("expires")) {
      const expires = Date.parse(headers.get("expires"));
      if (!Number.isFinite(expires)) return response;
      ttl = Math.min(ttl, expires - stamp.start);
    }
    if (ttl <= Date.now() - stamp.start) return response;
    const length = response.body === null ? 0 : Number(headers.get("content-length") ?? NaN);
    if (!Number.isSafeInteger(length) || length > MAX_BODY || length < 0) return response;
    const capture = response.clone();
    response.headers.set("x-append-cache", "MISS");
    ctx.waitUntil((async () => {
      try {
        const bytes = capture.body === null ? null : await capture.arrayBuffer();
        const received = bytes?.byteLength ?? 0;
        if (received !== length || this.#generation !== stamp.generation || Date.now() - stamp.start >= ttl) return;
        const previous = this.#entries.get(key);
        if (previous?.start > stamp.start) return;
        if (previous) this.#remove(key, previous);
        while (this.#entries.size >= MAX_ENTRIES || this.#bytes + received > MAX_BYTES) {
          const [old, entry] = this.#entries.entries().next().value;
          this.#remove(old, entry);
        }
        this.#entries.set(key, { bytes, headers: capture.headers, status, start: stamp.start, ttl });
        this.#bytes += received;
      } catch {
        // The original response stream owns delivery. Partial captures are discarded.
      }
    })());
    return response;
  }
}
