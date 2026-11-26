import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { fileURLToPath } from "node:url";
import { convertV4MiniflareOptions, Miniflare } from "miniflare";

const root = fileURLToPath(new URL("../", import.meta.url));
const token = randomBytes(32).toString("hex");
const headers = { Authorization: "Bearer " + token };
const mf = new Miniflare(convertV4MiniflareOptions({
  name: "batch-tests", rootPath: root, modulesRoot: root,
  modules: ["tests/batch-worker.mjs", "worker.mjs", "append-log.mjs", "http.mjs", "batch.mjs",
    "generated/append-core.js", "generated/append-core_bg.wasm"].map((path) =>
    ({ path, type: path.endsWith(".wasm") ? "CompiledWasm" : "ESModule" })),
  compatibilityDate: "2026-11-18", bindings: { APPEND_BEARER_TOKEN: token, ENABLE_BENCHMARKS: "true" },
  durableObjects: { LOGS: { className: "TestLog", useSQLite: true } }, r2Buckets: ["ARCHIVE"], inspectorPort: 0,
}));
const call = (path, init = {}) => mf.dispatchFetch("http://local/" + path, { headers, ...init });
const batch = (key, records, body) => call("v1/batches/" + key, { method: "POST", body,
  headers: { ...headers, "Append-Records": JSON.stringify(records) } });
const record = (id, length, offset) => ({ id, length, offset });
async function send(key, records, bytes, statuses) {
  const r = await batch(key, records, bytes);
  assert.equal(r.status, 200);
  const { results } = await r.json();
  assert.deepEqual(results.map((result) => result.status), statuses);
  return results;
}

try {
  assert.equal((await batch("invalid", [record("a", 4)], "abc")).status, 400);
  assert.equal((await batch("invalid", [record("a", 1048577)], "")).status, 413);
  assert.equal((await batch("invalid", Array(33).fill(record("a", 1)), "a".repeat(33))).status, 400);
  assert.equal((await call("v1/objects/invalid")).status, 404);

  const records = [record("a", 3, "0"), record("b", 2, "3")];
  const first = await send("mixed", records, "abcde", [201, 201]);
  const replay = await send("mixed", records, "abcde", [200, 200]);
  assert.deepEqual(replay.map((r) => r.receipt), first.map((r) => r.receipt));
  const single = await call("v1/objects/mixed", { method: "POST", body: "abc",
    headers: { ...headers, "Idempotency-Key": "a", "Append-Offset": "0" } });
  assert.equal(single.status, 200);
  assert.deepEqual((await single.json()).receipt, first[0].receipt);
  const mixed = [record("b", 2, "3"), record("c", 1, "5"), record("stale", 1, "0"), record("dup", 1), record("dup", 1)];
  await send("mixed", mixed, "XXfQgg", [409, 201, 409, 201, 200]);
  await send("mixed", mixed, "XXfQgg", [409, 200, 409, 200, 200]);
  assert.equal(await (await call("v1/objects/mixed")).text(), "abcdefg");

  const attempts = await Promise.all(["one", "two"].map(async id =>
    (await (await batch("race", [record(id, 1, "0")], "r")).json()).results[0].status));
  assert.deepEqual(attempts.sort(), [201, 409]);
  await call("fault/on");
  const interrupted = [record("before", 1), record("injected", 1)];
  assert.equal((await batch("rollback", interrupted, "xy")).status, 503);
  assert.equal((await call("v1/objects/rollback")).status, 404);
  await call("fault/off");
  await send("rollback", interrupted, "xy", [201, 201]);
  await send("rollback", interrupted, "xy", [200, 200]);

  const capacity = await (await call("capacity")).json();
  assert.deepEqual(capacity.map((r) => r.status), [201, 507]);
  assert.equal(capacity[1].error, "staging_full");
  for (let wait = 0; ; wait++) {
    const p = await (await call("bench/archive/mixed")).json();
    if (p.archived_generation === 4) break;
    assert(wait < 100, "Archive did not catch up");
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  const range = await call("v1/objects/mixed", { headers: { ...headers, Range: "bytes=2-5" } });
  assert.equal(range.status, 206);
  assert.equal(await range.text(), "cdef");
  console.log("PASS framing, offsets, conflicts, replay across APIs, concurrent CAS, atomic rollback, 32 MiB staging cap and archived range");
} finally {
  await mf.dispose();
}
