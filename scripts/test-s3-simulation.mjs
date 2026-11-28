import assert from "node:assert/strict";
import { test } from "node:test";
import { simulate } from "../pages/simulation.mjs";

test("exact variants reuse status and body without contacting S3", () => {
  const replay = simulate("reads");
  const validation = simulate("reads", { mode: "validate" });
  assert.equal(replay.stats.calls, 5);
  assert.equal(validation.stats.calls, 10);
  assert.deepEqual(replay.rows.slice(-2).map(({ route, status }) => [route, status]), [
    ["validated", 206], ["local", 206],
  ]);
  assert.equal(replay.stats.bytes, validation.stats.bytes - 900 - 260);
});

test("a response started before a write cannot refill the post-write cache", () => {
  const { rows } = simulate("write");
  const [, cachedList, oldRead, write, concurrentList, nextRead, , hit] = rows;
  assert.equal(cachedList.route, "local");
  assert.equal(oldRead.revision, "v1");
  assert.ok(write.at < oldRead.end);
  assert.ok(concurrentList.at < write.end);
  assert.equal(concurrentList.route, "origin");
  assert.equal(nextRead.revision, "v2");
  assert.notEqual(nextRead.route, "local");
  assert.equal(hit.route, "local");
  assert.equal(hit.revision, "v2");
});

test("writeback acknowledges on SSD and serves pending bytes before S3 completes", () => {
  const staged = simulate("write", { writeMode: "writeback" });
  const through = simulate("write");
  const [, , old, write, listing, pending, complete] = staged.rows;
  assert.equal(write.route, "staged-write");
  assert.ok(write.end < write.archivedAt);
  assert.ok(write.end < through.rows[3].end);
  assert.equal(old.revision, "v1");
  assert.equal(listing.status, 503);
  assert.equal(pending.route, "staged-read");
  assert.equal(pending.revision, "v2");
  assert.equal(pending.originCalls, 0);
  assert.equal(complete.route, "origin");
  assert.equal(complete.revision, "v2");
  assert.equal(write.originCalls, 1);
});

test("external edits are visible once the response TTL expires", () => {
  const reuse = simulate("external").rows;
  const live = simulate("external", { mode: "validate" }).rows;
  assert.deepEqual(reuse.map(({ revision }) => revision), ["v1", "v1", "v2", "v1", "v2", "v2"]);
  assert.deepEqual(live.map(({ revision }) => revision), ["v1", "v1", "v2", "v2", "v2", "v2"]);
  const slow = simulate("reads", { ttlMs: 100, originMs: 120 });
  assert.equal(slow.stats.local, 0);
});

test("payloads over capacity stream while normal variants compete for space", () => {
  const small = simulate("capacity", { capacityMiB: 4 });
  const large = simulate("capacity", { capacityMiB: 8 });
  assert.equal(small.rows[3].route, "origin");
  assert.equal(large.rows[3].route, "local");
  assert.deepEqual(small.rows.slice(-2).map(({ route }) => route), ["origin", "origin"]);
  assert.deepEqual(large.rows.slice(-2).map(({ route }) => route), ["origin", "local"]);
});
