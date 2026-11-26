import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { parseArgs } from "node:util";
import { runDrainTrial } from "./drain.mjs";

const { values } = parseArgs({ options: {
  url: { type: "string" },
  size: { type: "string", default: "65536" },
  count: { type: "string", default: "1536" },
  concurrency: { type: "string", default: "32" },
  pairs: { type: "string", default: "4" },
  client: { type: "boolean" },
  "batch-size": { type: "string", default: "1" },
} });
const origin = new URL(values.url).origin;
assert(process.env.APPEND_BEARER_TOKEN, "Set the token for the isolated benchmark Worker");
const token = process.env.APPEND_BEARER_TOKEN;
const config = Object.fromEntries(["size", "count", "concurrency", "pairs"].map((name) => [name, Number(values[name])]));
for (const n of Object.values(config)) assert(Number.isSafeInteger(n) && n > 0);
assert(config.size >= 4 && config.size <= 1048576 && 2 * (1 + config.count) <= 4096 && config.concurrency <= 64);
async function control(path, options) {
  for (let attempt = 0; ; attempt++) {
    const response = await fetch(origin + path, options);
    if (response.status !== 429 || attempt === 5) return response;
    await response.arrayBuffer();
    const seconds = Number(response.headers.get("Retry-After"));
    const delay = Math.max(250 * 2 ** attempt, Number.isFinite(seconds) ? seconds * 1000 : 0);
    await new Promise(resolve => setTimeout(resolve, Math.min(delay, 10000)));
  }
}

const run = randomUUID().slice(0, 12);
for (let pair = 0; pair < config.pairs; pair++) {
  const key = `pair-${run}-${pair}`;
  const order = pair % 2 ? ["optimized", "reference"] : ["reference", "optimized"];
  for (const variant of order) {
    const batchSize = variant === "reference" ? 1 : Number(values["batch-size"]);
    const r = await control(values.client ? "/_test/select" : "/_test/measure", {
      method: "POST", redirect: "error", signal: AbortSignal.timeout(240000),
      headers: { Authorization: "Bearer " + token, "X-Test-Variant": variant, "Content-Type": "application/json" },
      body: JSON.stringify({ ...config, key, batchSize }),
    });
    const body = await r.text();
    assert(r.ok, `HTTP ${r.status}: ${body.slice(0, 600)}`);
    const trial = values.client
      ? await runDrainTrial(fetch, { origin, token, key, ...config, batchSize, verifyWindowBytes: 4 * 1024 * 1024 })
      : JSON.parse(body);
    assert.equal(trial.verified_bytes, config.size * config.count);
    console.log(JSON.stringify({ ...trial, driver: values.client ? "external" : "edge", pair, key, variant, order: order.indexOf(variant), timestamp: new Date().toISOString() }));
    console.error(`${variant} pair ${pair + 1}, ACK ${trial.ack_ms} ms, archived ${trial.archived_ms} ms`);
  }
}
