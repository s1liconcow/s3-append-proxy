import { DurableObject } from "cloudflare:workers";
import { authenticate } from "./sigv4.mjs";
import { ReadCache } from "./cache.mjs";
import {
  checkOperation, condition, digestFor, failure, listBuckets, listObjects,
  metadata, pendingRead, putObject, readObject, slower, target, writebackInput,
} from "./s3.mjs";
import { measure } from "./benchmark.mjs";

const EMPTY_SHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const WRITEBACK = "x-append-writeback";
const MAX_PENDING_BYTES = 32 * 1024 * 1024;
const MAX_PENDING_RECORDS = 1024;
const DRAIN_DELAY = 250;
const RETRY_DELAY = 5000;

export class NativeBucket extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.sql = ctx.storage.sql;
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS pending (
        id INTEGER PRIMARY KEY,
        name TEXT NOT NULL,
        payload BLOB NOT NULL,
        digest TEXT NOT NULL,
        metadata TEXT NOT NULL,
        created INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS pending_name ON pending (name, id DESC);
    `);
    this.cache = new ReadCache();
    this.through = 0;
    this.staging = 0;
    this.draining = false;
  }

  first(query, ...args) {
    return this.sql.exec(query, ...args).toArray()[0];
  }

  hasPending() {
    return this.first("SELECT 1 FROM pending LIMIT 1") !== undefined;
  }

  async serve(request) {
    const operation = target(request, this.env.BUCKET_NAME);
    const { kind, key, url } = operation;
    const bucket = this.env.ARCHIVE;
    if (request.method === "PUT") return this.put(request, key);
    if (request.method === "DELETE") {
      if (Array.from(condition(request)).length) {
        return failure(501, "NotImplemented", "Conditional DeleteObject requires the upstream S3 gateway.");
      }
      return this.writeThrough(async () => {
        await bucket.delete(key);
        return new Response(null, { status: 204 });
      });
    }
    if (kind === "object") {
      const row = this.first("SELECT payload, digest, metadata, created FROM pending WHERE name = ? ORDER BY id DESC LIMIT 1", key);
      if (row) return pendingRead(request, row);
    }
    if (kind === "list" && this.hasPending()) return slower();

    const ttl = Number(this.env.CACHE_TTL_MS);
    const cacheKey = ttl > 0 && !this.through ? this.cache.key(request) : null;
    const stamp = cacheKey === null ? null : this.cache.start();
    const hit = cacheKey === null ? null : this.cache.lookup(cacheKey);
    if (hit) return hit;
    let response;
    if (kind === "list") response = await listObjects(bucket, this.env.BUCKET_NAME, url);
    else if (kind === "bucket") response = new Response(null, { status: 200 });
    else if (kind === "buckets") response = listBuckets(this.env.BUCKET_NAME);
    else response = await readObject(request, bucket, key);
    return stamp ? this.cache.capture(this.ctx, cacheKey, stamp, response, ttl) : response;
  }

  async put(request, key) {
    const digest = digestFor(request.headers);
    const info = metadata(request.headers);
    if (digest === null) return failure(400, "InvalidDigest", "SHA-256 digests differ or are invalid.");
    if (info === null) return failure(400, "InvalidArgument", "Object metadata is too large or invalid.");
    const staged = await writebackInput(request, digest, info);
    if (staged instanceof Response) return staged;
    if (staged) {
      if (this.through) return slower();
      this.staging++;
      try {
        return await this.ctx.storage.transaction(async () => {
          const serialized = JSON.stringify(info);
          const { count, bytes } = this.first("SELECT count(*) AS count, coalesce(sum(length(payload) + length(metadata)), 0) AS bytes FROM pending");
          if (count >= MAX_PENDING_RECORDS || bytes + staged.payload.byteLength + new TextEncoder().encode(serialized).length > MAX_PENDING_BYTES) return slower();
          const scheduled = await this.ctx.storage.getAlarm();
          const deadline = Date.now() + DRAIN_DELAY;
          if (scheduled === null || scheduled > deadline) await this.ctx.storage.setAlarm(deadline);
          this.sql.exec("INSERT INTO pending (name, payload, digest, metadata, created) VALUES (?, ?, ?, ?, ?)",
            key, staged.payload, digest, serialized, Date.now());
          // Older cached responses cannot survive acceptance of a write.
          this.cache.invalidate();
          return new Response(null, { headers: {
            [WRITEBACK]: "pending", etag: '"proxy-sha256-' + digest + '"', "cache-control": "no-store",
          } });
        });
      } finally {
        this.staging--;
      }
    }
    return this.writeThrough(async () => {
      const result = await putObject(this.env.ARCHIVE, key, request.body, digest, info, condition(request));
      if (result === null) return failure(412, "PreconditionFailed", "The upstream object did not match the condition.");
      return new Response(null, { headers: { etag: result.httpEtag } });
    });
  }

  async writeThrough(operation) {
    if (this.staging || this.hasPending()) return slower();
    this.through++;
    this.cache.invalidate();
    try {
      return await operation();
    } finally {
      this.through--;
      this.cache.invalidate();
    }
  }

  async alarm() {
    if (!this.hasPending()) return;
    if (this.draining) {
      await this.ctx.storage.setAlarm(Date.now() + RETRY_DELAY);
      return;
    }
    this.draining = true;
    try {
      await this.ctx.storage.setAlarm(Date.now() + RETRY_DELAY);
      let pending = this.first("SELECT * FROM pending ORDER BY id LIMIT 1");
      for (let n = 0; pending && n < 32; n++) {
        await putObject(this.env.ARCHIVE, pending.name, pending.payload, pending.digest, JSON.parse(pending.metadata));
        this.sql.exec("DELETE FROM pending WHERE id = ?", pending.id);
        this.cache.invalidate();
        pending = this.first("SELECT * FROM pending ORDER BY id LIMIT 1");
      }
      if (pending) await this.ctx.storage.setAlarm(Date.now() + DRAIN_DELAY);
    } catch (error) {
      console.warn(JSON.stringify({ event: "writeback_retry", error: String(error) }));
    } finally {
      this.draining = false;
    }
  }
}

export async function gateway(request, env) {
  const url = new URL(request.url);
  if (request.method === "GET" && url.pathname === "/healthz" && !url.search) {
    return Response.json({ service: "s3-append-proxy-native", colo: request.cf?.colo ?? null });
  }
  if (!await authenticate(request, env.S3_ACCESS_KEY_ID, env.S3_SECRET_ACCESS_KEY)) {
    return failure(403, "SignatureDoesNotMatch", "The gateway could not verify the signature.");
  }
  const operation = target(request, env.BUCKET_NAME);
  if (!operation) return failure(404, "NoSuchBucket", "This gateway serves one bound R2 bucket.");
  if (operation.kind === "unsupported") return failure(501, "NotImplemented", "This operation requires the upstream S3 gateway.");
  if (request.method !== "PUT" && ![EMPTY_SHA256, "UNSIGNED-PAYLOAD"].includes(request.headers.get("x-amz-content-sha256"))) {
    return failure(400, "XAmzContentSHA256Mismatch", "The request must sign an empty payload.");
  }
  const invalid = checkOperation(request, operation);
  if (invalid) return invalid;
  try {
    return await env.PROXY.getByName(env.BUCKET_NAME, { locationHint: "wnam" }).serve(request);
  } catch (error) {
    console.error(JSON.stringify({ event: "gateway_error", error: String(error) }));
    return failure(502, "InternalError", "The R2 gateway could not complete the operation.");
  }
}

export default {
  fetch: gateway,
  async queue(batch, env) {
    const run = env.BENCH_RUN;
    if (run && batch.messages.some(({ body }) => body?.run === run)) {
      await measure(env, (request) => gateway(request, env));
    }
  },
};
