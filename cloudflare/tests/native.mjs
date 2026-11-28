import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { fileURLToPath } from "node:url";
import { convertV4MiniflareOptions, Miniflare } from "miniflare";
import { runTtfb } from "../native/benchmark.mjs";
import { signedRequest } from "../native/sigv4.mjs";

const root = fileURLToPath(new URL("../", import.meta.url));
const secret = randomBytes(32).toString("hex");
const accessKey = "test-native";
const bucket = "native-test";
const origin = "http://local";
const mf = new Miniflare(convertV4MiniflareOptions({
  name: "native-tests", rootPath: root, modulesRoot: root,
  modules: ["native/worker.mjs", "native/s3.mjs", "native/sigv4.mjs", "native/cache.mjs",
    "native/benchmark.mjs", "http.mjs"].map((path) => ({ path, type: "ESModule" })),
  compatibilityDate: "2026-11-28",
  r2Buckets: ["ARCHIVE"], durableObjects: { PROXY: { className: "NativeBucket", useSQLite: true } },
  bindings: { S3_ACCESS_KEY_ID: accessKey, S3_SECRET_ACCESS_KEY: secret, BUCKET_NAME: bucket, CACHE_TTL_MS: "1000" },
}));

async function call(request) {
  return mf.dispatchFetch(request.url, { method: request.method, headers: request.headers,
    body: request.body === null ? undefined : await request.arrayBuffer() });
}

async function send(method, route, headers, body, credentials = secret) {
  return call(await signedRequest(origin + route, method, headers, body, accessKey, credentials));
}

try {
  const prefix = "/" + bucket;
  assert.equal((await send("GET", prefix + "/x", null, undefined, "x".repeat(64))).status, 403);
  assert.equal((await send("GET", "/other-bucket/x")).status, 404);
  assert.equal((await send("GET", prefix + "/x?tagging")).status, 501);
  const bytes = new TextEncoder().encode("durable-first");
  const put = await send("PUT", prefix + "/a%2Fb", { "x-amz-meta-owner": "sample" }, bytes);
  assert.equal(put.status, 200, await put.clone().text());
  assert.equal(put.headers.get("x-append-writeback"), "pending");
  const plain = await send("GET", prefix + "/a/b");
  assert.equal(plain.headers.get("x-append-writeback"), "pending");
  assert.equal(plain.headers.get("etag"), put.headers.get("etag"));
  assert.equal(await plain.text(), "durable-first");
  const range = await send("GET", prefix + "/a/b", { range: "bytes=1-3" });
  assert.equal(range.status, 206);
  assert.equal(await range.text(), "ura");
  assert.equal((await send("GET", prefix + "?list-type=2")).status, 503);
  assert.equal((await send("DELETE", prefix + "/a/b")).status, 503);
  const r2 = await mf.getR2Bucket("ARCHIVE");
  for (let n = 0; ; n++) {
    const object = await r2.get("a/b");
    if (object) { assert.equal(await object.text(), "durable-first"); break; }
    assert.ok(n < 90, "Pending write failed to drain");
    await new Promise((done) => setTimeout(done, 25));
  }
  const conditional = await send("PUT", prefix + "/a/b", { "if-none-match": "*" }, bytes);
  assert.equal(conditional.status, 412, await conditional.clone().text());
  const report = await runTtfb({
    call, origin, bucket, accessKey, secret, run: "local-smoke", samples: 2, sizes: [4096],
    client: { runtime: "Miniflare" },
  });
  assert.equal(report.measurements.length, 16);
  assert.ok(report.groups.every((group) => group.samples === 2));
  console.log("PASS signed object operations, durable pending reads and range, write fencing, R2 drain, and TTFB harness");
} finally {
  await mf.dispose();
}
