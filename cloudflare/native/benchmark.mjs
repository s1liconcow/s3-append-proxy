import { sha256 } from "../http.mjs";
import { signedRequest } from "./sigv4.mjs";

const operations = ["GET live", "GET cache hit", "HEAD live", "HEAD cache hit",
  "ListObjectsV2 live", "ListObjectsV2 cache hit", "PUT write-through", "PUT writeback"];

function percentile(values, fraction) {
  const sorted = [...values].sort((a, b) => a - b);
  return Number(sorted[Math.ceil(sorted.length * fraction) - 1].toFixed(3));
}

async function responseBytes(response) {
  return new Uint8Array(await response.arrayBuffer());
}

export async function runTtfb({
  call, origin, bucket, accessKey, secret, run, samples = 12, sizes = [4096, 65536], client,
}) {
  const started = new Date().toISOString();
  const directory = "/" + bucket + "/__ttfb/" + run + "/";
  const measurements = [];
  const cacheMisses = [];
  const signed = (method, path, headers, body) =>
    signedRequest(origin + path, method, headers, body, accessKey, secret);
  const noCache = { "cache-control": "no-cache" };
  const expect = (test, message) => {
    if (!test) throw new Error(message);
  };

  async function request(method, path, headers, body) {
    return call(await signed(method, path, headers, body));
  }

  async function time(operation, bytes, method, path, headers, payload) {
    const req = await signed(method, path, headers, payload);
    const start = performance.now();
    const response = await call(req);
    const headersMs = performance.now() - start;
    const buffer = [];
    let firstBodyMs = null;
    if (response.body) {
      const reader = response.body.getReader();
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        firstBodyMs ??= performance.now() - start;
        buffer.push(value);
      }
    }
    const length = buffer.reduce((total, item) => total + item.byteLength, 0);
    const result = new Uint8Array(length);
    let offset = 0;
    for (const chunk of buffer) {
      result.set(chunk, offset);
      offset += chunk.byteLength;
    }
    expect(response.ok, operation + " returned HTTP " + response.status + " " + new TextDecoder().decode(result).slice(0, 220));
    const sample = {
      operation, bytes, headersMs, firstBodyMs, status: response.status,
      cache: response.headers.get("x-append-cache"),
      writeback: response.headers.get("x-append-writeback"),
      colo: response.headers.get("cf-ray")?.split("-").at(-1) ?? null,
    };
    if (operation.endsWith("cache hit") && sample.cache !== "HIT") {
      cacheMisses.push(sample);
      return null;
    }
    measurements.push(sample);
    return { sample, response, body: result };
  }

  async function warm(method, path) {
    for (let attempt = 0; attempt < 5; attempt++) {
      const response = await request(method, path);
      expect(response.ok, "warmup returned HTTP " + response.status);
      await responseBytes(response);
      if (response.headers.get("x-append-cache") === "HIT") return;
      await new Promise((done) => setTimeout(done, 20));
    }
    throw new Error("warmup did not fill " + method + " " + path);
  }

  async function checkArchived(path, digest) {
    for (let attempt = 0; attempt < 80; attempt++) {
      const response = await request("GET", path, noCache);
      if (response.ok && response.headers.get("x-append-writeback") === null) {
        expect(await sha256(await responseBytes(response)) === digest, "Archived body differs at " + path);
        return;
      }
      expect(response.status === 503 || response.ok && response.headers.get("x-append-writeback") === "pending",
        "writeback polling returned HTTP " + response.status);
      await responseBytes(response);
      await new Promise((done) => setTimeout(done, 75));
    }
    throw new Error("R2 did not acknowledge " + path);
  }

  for (const bytes of sizes) {
    const data = new Uint8Array(bytes).map((_, index) => index % 239);
    const digest = await sha256(data);
    const seed = directory + bytes + "/seed";
    const seeded = await request("PUT", seed, { "x-append-writeback": "through" }, data);
    expect(seeded.ok, "seed returned HTTP " + seeded.status + " " + await seeded.text());
    const list = "/" + bucket + "?list-type=2&prefix=" + encodeURIComponent("__ttfb/" + run + "/" + bytes + "/");
    for (const [name, method, path] of [["GET", "GET", seed], ["HEAD", "HEAD", seed], ["ListObjectsV2", "GET", list]]) {
      for (let sample = 0; sample < samples; sample++) {
        for (const hot of sample % 2 ? [true, false] : [false, true]) {
          let result;
          for (let attempt = 0; attempt < 5 && !result; attempt++) {
            if (hot) await warm(method, path);
            result = await time(name + (hot ? " cache hit" : " live"), bytes, method, path, hot ? undefined : noCache);
          }
          expect(result, name + " did not produce a qualified cache hit");
          if (name === "GET") expect(await sha256(result.body) === digest, "GET lost payload bytes");
          else if (name === "HEAD") expect(Number(result.response.headers.get("content-length")) === bytes, "HEAD lost length");
          else expect(new TextDecoder().decode(result.body).includes("/seed</Key>"), "ListObjectsV2 lost the seed key");
        }
      }
    }
    const ranged = await request("GET", seed, { range: "bytes=1-31" });
    expect(ranged.status === 206 && await sha256(await responseBytes(ranged)) === await sha256(data.slice(1, 32)),
      "range read returned unexpected bytes");

    for (let sample = 0; sample < samples; sample++) {
      for (const stage of sample % 2 ? [true, false] : [false, true]) {
        const path = directory + bytes + "/" + (stage ? "staged-" : "through-") + sample;
        const result = await time(stage ? "PUT writeback" : "PUT write-through", bytes, "PUT", path,
          { "x-append-writeback": stage ? "stage" : "through" }, data);
        expect(stage ? result.sample.writeback === "pending" : result.sample.writeback === null,
          "incorrect upload acknowledgment");
        const ack = performance.now();
        await checkArchived(path, digest);
        if (stage) result.sample.archiveObservedMs = performance.now() - ack;
      }
    }
  }
  const groups = sizes.flatMap((bytes) => operations.map((operation) => {
    const values = measurements.filter((sample) => sample.bytes === bytes && sample.operation === operation);
    const headers = values.map((sample) => sample.headersMs);
    const body = values.map((sample) => sample.firstBodyMs).filter((value) => value !== null);
    const archive = values.map((sample) => sample.archiveObservedMs).filter((value) => value !== undefined);
    return { bytes, operation, samples: values.length, headersP50: percentile(headers, 0.5),
      headersP95: percentile(headers, 0.95), bodyP50: body.length ? percentile(body, 0.5) : null,
      bodyP95: body.length ? percentile(body, 0.95) : null,
      ...(archive.length ? { archiveP50: percentile(archive, 0.5), archiveP95: percentile(archive, 0.95) } : {}) };
  }));
  return { run, client, origin, bucket, started, finished: new Date().toISOString(), groups, measurements, cacheMisses };
}

export async function measure(env, call) {
  const resultKey = "__ttfb/results/" + env.BENCH_RUN + ".json";
  if (await env.ARCHIVE.head(resultKey)) return;
  const claimed = await env.ARCHIVE.put(resultKey + ".claim", "running", {
    onlyIf: new Headers({ "if-none-match": "*" }),
  });
  if (!claimed) return;
  const origin = "https://s3-gateway.internal";
  try {
    const report = await runTtfb({
      call, origin, bucket: env.BUCKET_NAME,
      accessKey: env.S3_ACCESS_KEY_ID, secret: env.S3_SECRET_ACCESS_KEY,
      run: env.BENCH_RUN, client: { runtime: "Cloudflare Workers queue event", ingress: false },
    });
    await env.ARCHIVE.put(resultKey, JSON.stringify(report), { httpMetadata: { contentType: "application/json" } });
  } catch (error) {
    await env.ARCHIVE.put(resultKey, JSON.stringify({ error: String(error) }), { httpMetadata: { contentType: "application/json" } });
  }
}
