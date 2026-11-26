import assert from "node:assert/strict";
import { randomBytes, randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { setTimeout as sleep } from "node:timers/promises";
import { parseArgs } from "node:util";

const { values } = parseArgs({ options: {
  url: { type: "string" },
  output: { type: "string" },
  rounds: { type: "string", default: "3" },
  writes: { type: "string", default: "16" },
  streams: { type: "string", default: "8" },
  "smoke-only": { type: "boolean" },
} });
assert(values.url, "--url is required");
const origin = new URL(values.url).origin;
const token = process.env.APPEND_BEARER_TOKEN;
assert(token, "Set APPEND_BEARER_TOKEN in the environment");
const config = {};
for (const name of ["rounds", "writes", "streams"]) {
  const value = Number(values[name]);
  assert(Number.isSafeInteger(value) && value > 0, `--${name} requires a positive integer`);
  config[name] = value;
}
assert(config.writes <= 127, "Each 64 KiB rewrite must fit the 8 MiB PUT limit");

const run = "bench-" + randomUUID().slice(0, 12);
const routes = {
  log: (key) => "/v1/objects/" + encodeURIComponent(key),
  put: (key) => "/bench/put/" + encodeURIComponent(key),
  progress: (key) => "/bench/archive/" + encodeURIComponent(key),
};

async function request(path, { method = "GET", body, headers, auth = true } = {}) {
  const started = performance.now();
  const nextHeaders = new Headers(headers);
  if (auth) nextHeaders.set("Authorization", "Bearer " + token);
  const response = await fetch(origin + path, {
    method, body, headers: nextHeaders, redirect: "error", signal: AbortSignal.timeout(30_000),
  });
  const data = Buffer.from(await response.arrayBuffer());
  return { status: response.status, data, headers: response.headers, ms: performance.now() - started };
}

function expect(response, ...statuses) {
  assert(statuses.includes(response.status), `Expected ${statuses.join(" or ")}, got ${response.status}: ${response.data.toString().slice(0, 300)}`);
  return response;
}

function json(response) {
  return JSON.parse(response.data);
}

function append(key, id, body, offset) {
  const headers = { "Idempotency-Key": id };
  if (offset !== null) headers["Append-Offset"] = String(offset);
  return request(routes.log(key), { method: "POST", body, headers });
}

async function eventuallyArchived(key, generation, length, started = performance.now()) {
  const deadline = started + 30_000;
  do {
    const status = json(expect(await request(routes.progress(key)), 200));
    if (status.archived_generation === generation) {
      assert.equal(status.generation, generation);
      assert.equal(status.archived_length, length);
      return { ...status, observed_ms: performance.now() - started };
    }
    assert(status.archived_generation < generation, "Archive advanced beyond the expected log");
    await sleep(100);
  } while (performance.now() < deadline);
  throw new Error("Timed out waiting for R2 archive for " + key);
}

async function smoke() {
  const key = run + "/smoke";
  const path = routes.log(key);
  const health = json(expect(await request("/healthz", { auth: false }), 200));
  expect(await request(path, { auth: false }), 401);
  expect(await request(path), 404);

  const first = json(expect(await append(key, "first", "abc", 0), 201));
  assert.deepEqual(first.receipt, { request_id: "first", generation: 1, offset: 0, length: 3, total_length: 3 });
  const afterAck = json(expect(await request(routes.progress(key)), 200));
  expect(await append(key, "first", "abc", null), 409);
  expect(await append(key, "first", "xyz", 0), 409);
  expect(await append(key, "oversized-offset", "x", "18446744073709551616"), 400);
  expect(await append(key, "stale-offset", "x", 0), 409);
  const competing = await Promise.all([append(key, "cas-a", "A", 3), append(key, "cas-b", "B", 3)]);
  assert.deepEqual(competing.map((response) => response.status).sort(), [201, 409]);
  const winner = json(competing.find((response) => response.status === 201)).receipt.request_id;
  let result = "abc" + (winner === "cas-a" ? "A" : "B");

  const pieces = await Promise.all(["def", "gh", "ijkl", "m"].map(async (body, index) => ({
    body,
    receipt: json(expect(await append(key, "blind-" + index, body, null), 201)).receipt,
  })));
  for (const { receipt, body } of pieces.sort((a, b) => a.receipt.offset - b.receipt.offset)) {
    assert.equal(receipt.offset, result.length);
    result += body;
  }
  const before = await eventuallyArchived(key, 6, result.length);
  const head = expect(await request(path, { method: "HEAD", headers: { Range: "bytes=0-1" } }), 200);
  assert.equal(Number(head.headers.get("Content-Length")), result.length);
  expect(await request(path, { headers: { "If-None-Match": head.headers.get("ETag") } }), 304);
  const tailStart = result.length;
  expect(await append(key, "tail", "tail", tailStart), 201);
  result += "tail";
  const range = expect(await request(path, { headers: { Range: `bytes=${tailStart - 2}-${tailStart + 1}` } }), 206);
  assert.equal(range.data.toString(), result.slice(tailStart - 2, tailStart + 2));
  assert.equal(range.headers.get("Content-Range"), `bytes ${tailStart - 2}-${tailStart + 1}/${result.length}`);
  const suffix = expect(await request(path, { headers: { Range: "bytes=-4" } }), 206);
  assert.equal(suffix.data.toString(), "tail");
  expect(await request(path, { headers: { Range: "bytes=999-" } }), 416);
  const final = await eventuallyArchived(key, 7, result.length);
  assert.equal(expect(await request(path), 200).data.toString(), result);
  const replay = json(expect(await append(key, "first", "abc", 0), 200));
  assert.deepEqual(replay, { ...first, replayed: true });
  return {
    key, colo: health.colo, observed_staged_after_ack: afterAck.archived_generation === 0,
    verified_archived_records: final.generation, verified_archived_batches: final.batches,
    archived_before_tail: before.archived_generation,
  };
}

async function writeWithRetry(fn, status) {
  const start = performance.now();
  for (let retry = 0; ; retry++) {
    const response = await fn();
    if (status.includes(response.status)) return { response, retries: retry, ms: performance.now() - start };
    if (retry === 3 || ![429, 503].includes(response.status)) expect(response, ...status);
    await sleep((retry + 1) * 250);
  }
}

const MODES = ["append", "put-one-shot", "put-rewrite"];
const toMiB = (bytes) => bytes / 1024 / 1024;
const roundTo2 = (value) => Math.round(value * 100) / 100;
const quantile = (samples, q) => [...samples].sort((a, b) => a - b)[Math.ceil(q * samples.length) - 1];

async function exercise(mode, round, streams, size, fixtures) {
  const n = config.writes;
  const trace = Array.from({ length: streams }, () => []);
  const keys = fixtures.map((_, i) => `${run}/${size}-${streams}/round-${round}/${mode}/log-${i}`);
  async function write(lane, index) {
    const offset = index * size;
    const bytes = fixtures[lane].subarray(mode === "put-rewrite" ? 0 : offset, offset + size);
    const key = keys[lane];
    let result;
    if (mode === "append") {
      result = await writeWithRetry(() => append(key, "record-" + index, bytes, offset), [200, 201]);
      const { receipt } = json(result.response);
      assert.equal(receipt.offset, offset);
      assert.equal(receipt.generation, index + 1);
      assert.equal(receipt.length, size);
    } else {
      const dest = mode === "put-rewrite" ? key : key + "/record-" + index;
      result = await writeWithRetry(() => request(routes.put(dest), { method: "PUT", body: bytes }), [201]);
    }
    if (index > 0) {
      const timing = /(?:append_do|r2_put);dur=([\d.]+)/.exec(result.response.headers.get("Server-Timing") ?? "");
      trace[lane].push({
        ms: roundTo2(result.ms), bytes: bytes.byteLength, retries: result.retries,
        ...(timing ? { binding_ms: Number(timing[1]) } : {}),
      });
    }
  }
  await Promise.all(keys.map((_, lane) => write(lane, 0)));
  const start = performance.now();
  await Promise.all(keys.map(async (_, lane) => {
    for (let i = 1; i <= n; i++) await write(lane, i);
  }));
  const acknowledged = performance.now();
  const archive = mode === "append" ? await Promise.all(
    keys.map((key) => eventuallyArchived(key, n + 1, (n + 1) * size, acknowledged)),
  ) : [];
  await Promise.all(keys.map(async (key, lane) => {
    if (mode === "put-one-shot") {
      for (const i of [1, n]) {
        const object = expect(await request(routes.put(key + "/record-" + i)), 200).data;
        assert(object.equals(fixtures[lane].subarray(i * size, (i + 1) * size)));
      }
      return;
    }
    const path = mode === "append" ? routes.log(key) : routes.put(key);
    assert(expect(await request(path), 200).data.equals(fixtures[lane]), "Complete final contents differ");
  }));
  return {
    round, mode, streams, record_bytes: size, elapsed_ms: roundTo2(acknowledged - start),
    samples: trace.flat(),
    archive: archive.map((item) => ({ ...item, observed_ms: roundTo2(item.observed_ms) })),
  };
}

function summarize(phases) {
  const { mode, streams, record_bytes } = phases[0];
  const samples = phases.flatMap((phase) => phase.samples);
  const latency = samples.map((sample) => sample.ms);
  const bindingLatency = samples.flatMap((sample) => sample.binding_ms === undefined ? [] : [sample.binding_ms]);
  const elapsed = phases.reduce((total, phase) => total + phase.elapsed_ms, 0);
  const finals = phases.map((phase) => Math.max(...phase.archive.map((item) => item.observed_ms)));
  const archive = phases.flatMap((phase) => phase.archive);
  return {
    streams, record_bytes, mode, operations: samples.length,
    p50_ms: roundTo2(quantile(latency, 0.5)), p95_ms: roundTo2(quantile(latency, 0.95)),
    p99_ms: roundTo2(quantile(latency, 0.99)),
    ...(bindingLatency.length === samples.length ? {
      binding_p50_ms: roundTo2(quantile(bindingLatency, 0.5)),
      binding_p95_ms: roundTo2(quantile(bindingLatency, 0.95)),
    } : {}),
    ops_per_second: roundTo2(samples.length * 1000 / elapsed),
    logical_mib_per_second: roundTo2(toMiB(samples.length * record_bytes) * 1000 / elapsed),
    uploaded_mib: roundTo2(toMiB(samples.reduce((total, sample) => total + sample.bytes, 0))),
    retries: samples.reduce((total, sample) => total + sample.retries, 0),
    ...(archive.length ? {
      archive_batch_objects: archive.reduce((total, item) => total + item.batches, 0),
      archived_records_including_warmups: archive.reduce((total, item) => total + item.generation, 0),
      final_archive_observed_ms_by_round: finals,
    } : {}),
  };
}

const smokeResult = await smoke();
console.error(JSON.stringify({ smoke: smokeResult }));
if (!values["smoke-only"]) {
  const measurements = [];
  const summary = [];
  for (const size of [4096, 65536]) {
    for (const streams of new Set([1, config.streams])) {
      const start = measurements.length;
      const fixtures = Array.from({ length: streams }, () => randomBytes(size * (config.writes + 1)));
      for (let round = 0; round < config.rounds; round++) {
        for (let i = 0; i < MODES.length; i++) {
          const mode = MODES[(round + i) % MODES.length];
          const phase = await exercise(mode, round + 1, streams, size, fixtures);
          measurements.push(phase);
          console.error(JSON.stringify(summarize([phase])));
        }
      }
      for (const mode of MODES) {
        summary.push(summarize(measurements.slice(start).filter((phase) => phase.mode === mode)));
      }
    }
  }
  const report = { timestamp: new Date().toISOString(), origin, run, config, smoke: smokeResult, summary, measurements };
  if (values.output) await writeFile(values.output, JSON.stringify(report) + "\n");
  console.log(JSON.stringify(summary, null, 2));
}
