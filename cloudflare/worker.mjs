export { AppendLog } from "./append-log.mjs";
import { authorized, limitedBody, MAX_APPEND_BYTES, MAX_PUT_BYTES, parseKey, problem, sha256 } from "./http.mjs";

import { postBatch } from "./batch.mjs";

const BATCH = "/v1/batches/";
const OBJECT = "/v1/objects/";
const BASELINE = "/bench/put/";
const PROGRESS = "/bench/archive/";

export default {
  async fetch(request, env) {
    const { pathname } = new URL(request.url);
    if (request.method === "GET" && pathname === "/healthz") {
      return Response.json({ service: "s3-append-proxy-r2", colo: request.cf?.colo ?? null });
    }
    if (!authorized(request, env.APPEND_BEARER_TOKEN)) {
      return problem(401, "unauthorized", "A valid bearer token is required");
    }
    const route = [OBJECT, BATCH, BASELINE, PROGRESS].find((prefix) => pathname.startsWith(prefix));
    if (!route) return problem(404, "not_found", "Unknown route");
    const key = parseKey(pathname.slice(route.length));
    if (key === null) return problem(400, "invalid_request", "Invalid object key");
    const benchmarks = env.ENABLE_BENCHMARKS === "true";
    if ((route === BASELINE || route === PROGRESS) && !benchmarks) return problem(404, "not_found", "Unknown route");
    try {
      if (route === BASELINE) {
        if (key.length > 128 || !/^[a-zA-Z0-9/_-]+$/.test(key)) {
          return problem(400, "invalid_request", "Invalid benchmark key");
        }
        return await putBaseline(request, env.ARCHIVE, "bench/put/" + key);
      }
      const log = env.LOGS.getByName(key, { locationHint: env.LOCATION ?? "wnam" });
      if (route === BATCH && request.method === "POST") return await postBatch(request, key, log);
      if (route === PROGRESS && request.method === "GET") {
        return Response.json(await log.progress());
      }
      if (route === OBJECT) {
        if (request.method === "HEAD" || request.method === "GET") {
          return await log.read(request.method === "HEAD", request.headers.get("Range"), request.headers.get("If-None-Match"));
        }
        if (request.method === "POST") {
          const id = request.headers.get("Idempotency-Key");
          if (!id || id.length > 128) {
            return problem(400, "invalid_request", "Idempotency-Key must be 1-128 visible ASCII bytes");
          }
          const payload = await limitedBody(request, MAX_APPEND_BYTES);
          if (payload === null) return problem(413, "payload_too_large", "Append exceeds 1 MiB");
          const digest = await sha256(payload);
          const start = performance.now();
          const result = await log.append(key, id, payload, digest, request.headers.get("Append-Offset"));
          return benchmarks ? withTiming(result, "append_do", start) : result;
        }
      }
      return problem(405, "method_not_allowed", "Method is not supported on this route");
    } catch (error) {
      console.error("Append proxy request failed", error);
      return problem(503, "retry_same_request", "Retry an ambiguous append with the original key, body and offset", {
        "Retry-After": "1",
      });
    }
  },
};

function withTiming(response, binding, start) {
  const counted = new Response(response.body, response);
  counted.headers.append("Server-Timing", `${binding};dur=${(performance.now() - start).toFixed(2)}`);
  return counted;
}

async function putBaseline(request, bucket, key) {
  if (request.method === "PUT") {
    const payload = await limitedBody(request, MAX_PUT_BYTES);
    if (payload === null) return problem(413, "payload_too_large", "PUT exceeds 8 MiB");
    const start = performance.now();
    const result = await bucket.put(key, payload);
    return withTiming(new Response(null, { status: 201, headers: { ETag: result.httpEtag } }), "r2_put", start);
  }
  if (request.method === "GET") {
    const object = await bucket.get(key);
    if (!object) return problem(404, "not_found", "Benchmark object does not exist");
    return new Response(object.body, { headers: { ETag: object.httpEtag, "Cache-Control": "no-store" } });
  }
  return problem(405, "method_not_allowed", "Benchmark route accepts GET and PUT");
}
