const MiB = 1024 * 1024;
const KiB = 1024;
const object = "/demo/events.json";
const listing = "/demo?list-type=2";

export const defaults = {
  mode: "replay",
  writeMode: "through",
  ttlMs: 1200,
  originMs: 48,
  capacityMiB: 4,
};

export const timing = {
  originMiBps: 20, clientMiBps: 200, localMiBps: 300, clientMs: 3, journalMs: 2, retireMs: 1,
};

const get = (at, target = object, options = {}) => ({ at, method: "GET", target, ...options });
const head = (at) => ({ at, method: "HEAD", target: object });
const put = (at, bytes, commit = "v2") => ({ at, method: "PUT", target: object, bytes, commit });

export const scenarios = {
  reads: {
    label: "Repeat reads",
    description: "GET, HEAD, listing, tags, and an exact byte range are each requested twice.",
    requests: () => [
      get(0), get(200), head(300), head(470), get(570, listing), get(730, listing),
      get(830, object + "?tagging"), get(995, object + "?tagging"),
      get(1120, object, { range: [0, 64 * KiB] }), get(1270, object, { range: [0, 64 * KiB] }),
    ],
  },
  write: {
    label: "Write during a read",
    description: "A PUT overlaps a large GET. Switch the write policy to compare S3 acknowledgment with SSD acknowledgment and see what later reads observe.",
    requests: () => [
      get(0, listing), get(170, listing), get(270), put(335, 256 * KiB),
      get(350, listing), get(375), get(590), get(780), get(925, listing), get(1100, listing),
    ],
  },
  external: {
    label: "Direct S3 change",
    description: "An update bypasses the proxy. Live validation sees the update on the next read. Response reuse can return the old revision until its TTL expires.",
    requests: ({ ttlMs }) => [
      get(0), get(200), { at: 340, method: "DIRECT PUT", target: object, bytes: 256 * KiB, commit: "v2" },
      get(470), get(Math.max(670, ttlMs + 160)), get(Math.max(860, ttlMs + 350)),
    ],
  },
  capacity: {
    label: "Cache capacity",
    description: "A version, a second key, and an oversized export compete for space. The contents and size of each representation determine which requests can reuse bytes.",
    requests: () => [
      get(0), get(200, object + "?versionId=v0"), get(405, "/demo/another.json"),
      get(610), get(810, object + "?versionId=v0"),
      get(1015, "/demo/export.tar"), get(1450, "/demo/export.tar"),
    ],
  },
};

function response(job, state) {
  const { method, target, range } = job;
  const [path, query] = target.split("?");
  const current = state.get(path);
  if (target === listing) {
    return { bytes: 900, revision: state.get(object).revision, status: 200 };
  }
  if (query === "tagging") {
    return { bytes: 260, revision: current.revision, status: 200 };
  }
  const stored = query === "versionId=v0" ? { bytes: MiB, revision: "v0" } : current;
  if (method === "HEAD") return { bytes: 0, revision: stored.revision, status: 200 };
  if (range) {
    const [start, end] = range;
    return { bytes: Math.min(end, stored.bytes) - start, revision: stored.revision, status: 206 };
  }
  return { ...stored, status: 200 };
}

export function simulate(scenario, options = {}) {
  const settings = { ...defaults, ...options };
  const ttl = settings.mode === "replay" ? settings.ttlMs : 0;
  const capacity = settings.capacityMiB * MiB;
  const origin = new Map([
    [object, { bytes: 2 * MiB, revision: "v1" }],
    ["/demo/another.json", { bytes: 1.5 * MiB, revision: "v1" }],
    ["/demo/export.tar", { bytes: 6 * MiB, revision: "v1" }],
  ]);
  const jobs = scenarios[scenario].requests(settings);
  const events = [];
  const entries = new Map();
  const spools = new Set();
  const journal = [];
  const rows = [];
  let epoch = 0;
  let mutations = 0;
  let nextEvent = 0;

  const after = (at, run) => events.push({ at, run, order: nextEvent++ });
  const transfer = (bytes, speed) => bytes / MiB * 1000 / speed;
  const upstreamTransfer = (bytes) => transfer(bytes, Math.min(timing.originMiBps, timing.clientMiBps));
  const localTransfer = (bytes) => transfer(bytes, Math.min(timing.localMiBps, timing.clientMiBps));

  function reclaim() {
    const retained = new Set(Array.from(entries.values(), (entry) => entry.spool));
    for (const spool of spools) {
      if (spool.pins === 0 && !retained.has(spool)) spools.delete(spool);
    }
  }

  function reserve(bytes) {
    if (bytes > capacity) return null;
    reclaim();
    while (Array.from(spools).reduce((total, spool) => total + spool.bytes, bytes) > capacity) {
      const oldest = entries.keys().next();
      if (oldest.done) return null;
      entries.delete(oldest.value);
      reclaim();
    }
    const spool = { bytes, pins: 1 };
    spools.add(spool);
    return spool;
  }

  function lookup(key, valid) {
    const entry = entries.get(key);
    if (!entry) return null;
    if (!valid(entry)) {
      if (key.startsWith("reply ")) entries.delete(key);
      return null;
    }
    entries.delete(key);
    entries.set(key, entry);
    return entry;
  }

  function remember(key, entry) {
    entries.delete(key);
    entries.set(key, entry);
    if (entries.size > 1024) entries.delete(entries.keys().next().value);
  }

  function drain(at) {
    const entry = journal[0];
    if (!entry) return;
    const { job, row, spool } = entry;
    row.uploadAt = at;
    row.archivedAt = at + settings.originMs + upstreamTransfer(job.bytes);
    row.originCalls = 1;
    row.originBytes = job.bytes;
    after(row.archivedAt, () => {
      origin.set(job.target, { bytes: job.bytes, revision: job.commit });
    });
    after(row.archivedAt + timing.retireMs, () => {
      epoch++;
      spool.pins--;
      journal.shift();
      drain(row.archivedAt + timing.retireMs);
    });
  }

  function retry(row, start) {
    Object.assign(row, {
      route: "retry", originCalls: 0, status: 503, end: start + timing.clientMs / 2,
    });
  }

  for (const job of jobs) {
    after(job.at, () => {
      const { at, method, target, range } = job;
      if (method === "DIRECT PUT") {
        origin.set(target, { bytes: job.bytes, revision: job.commit });
        rows.push({ ...job, route: "direct", end: at, revision: job.commit, originCalls: 0, originBytes: 0, status: null });
        return;
      }
      const row = { ...job, originCalls: 1, originBytes: 0, route: "origin" };
      rows.push(row);
      const start = at + timing.clientMs / 2;
      if (method === "PUT") {
        const recordSize = job.bytes + 36 + JSON.stringify({
          target, headers: [], length: job.bytes, sha256: "0".repeat(64),
        }).length;
        if (settings.writeMode === "writeback" && recordSize <= capacity) {
          const spool = reserve(recordSize);
          if (!spool) {
            retry(row, start);
            return;
          }
          const accepted = start + localTransfer(job.bytes) + timing.journalMs;
          Object.assign(row, {
            route: "staged-write", status: 200, revision: job.commit, end: accepted + timing.clientMs / 2,
          });
          after(accepted, () => {
            epoch++;
            journal.push({ job, row, spool });
            if (journal.length === 1) drain(accepted);
          });
          return;
        }
        if (journal.length > 0) {
          retry(row, start);
          return;
        }
        epoch++;
        mutations++;
        const spool = reserve(job.bytes);
        row.route = "write";
        row.originBytes = job.bytes;
        row.status = 200;
        row.revision = job.commit;
        const complete = start + settings.originMs + upstreamTransfer(job.bytes);
        row.end = complete + timing.clientMs / 2;
        after(complete, () => {
          origin.set(target, { bytes: job.bytes, revision: job.commit });
          if (spool) {
            remember("object " + target, { revision: job.commit, spool });
            spool.pins--;
          }
          mutations--;
        });
        return;
      }
      const pending = journal.findLast((entry) => entry.job.target === target);
      if (pending) {
        const bytes = method === "HEAD" ? 0 : range ? Math.min(range[1], pending.job.bytes) - range[0] : pending.job.bytes;
        Object.assign(row, {
          route: "staged-read",
          originCalls: 0,
          status: range ? 206 : 200,
          revision: pending.job.commit,
          end: start + localTransfer(bytes) + timing.clientMs / 2,
        });
        pending.spool.pins++;
        after(row.end, () => { pending.spool.pins--; });
        return;
      }
      if (journal.length > 0 && target.includes("?")) {
        retry(row, start);
        return;
      }
      const canValidate = method === "GET" && (target === object || target.includes("?versionId=") || !target.includes("?"));
      const readEpoch = ttl > 0 && mutations === 0 ? epoch : null;
      const replyKey = `reply ${method} ${target} ${range?.join("-") ?? ""}`;
      const payloadKey = "object " + target;
      const hit = readEpoch === null ? null
        : lookup(replyKey, (entry) => entry.epoch === epoch && start < entry.expires);
      if (hit) {
        hit.spool.pins++;
        row.route = "local";
        row.originCalls = 0;
        row.status = hit.status;
        row.revision = hit.revision;
        row.end = start + localTransfer(hit.bytes) + timing.clientMs / 2;
        after(row.end, () => { hit.spool.pins--; });
        return;
      }
      const headersAt = start + settings.originMs;
      after(headersAt, () => {
        const live = response(job, origin);
        row.status = live.status;
        row.revision = live.revision;
        const validated = canValidate
          ? lookup(payloadKey, (entry) => entry.revision === live.revision)
          : null;
        const rememberReply = (spool, complete) => {
          if (readEpoch === epoch && mutations === 0 && complete < start + ttl) {
            remember(replyKey, { ...live, spool, epoch, expires: start + ttl });
          }
        };
        if (validated) {
          row.route = "validated";
          row.end = headersAt + localTransfer(live.bytes) + timing.clientMs / 2;
          validated.spool.pins++;
          rememberReply(validated.spool, headersAt);
          after(row.end, () => { validated.spool.pins--; });
          return;
        }
        const wholeObject = canValidate && live.status === 200;
        const mayReplay = readEpoch !== null && headersAt < start + ttl;
        const spool = wholeObject || mayReplay ? reserve(live.bytes) : null;
        const complete = headersAt + upstreamTransfer(live.bytes);
        row.end = complete + timing.clientMs / 2;
        row.originBytes = live.bytes;
        if (spool) {
          after(complete, () => {
            if (wholeObject) remember(payloadKey, { revision: live.revision, spool });
            rememberReply(spool, complete);
            spool.pins--;
          });
        }
      });
    });
  }

  while (events.length) {
    events.sort((a, b) => a.at - b.at || a.order - b.order);
    events.shift().run();
  }
  const requests = rows.filter((row) => row.route !== "direct");
  const elapsed = requests.filter((row) => row.status < 400)
    .map((row) => row.end - row.at).sort((a, b) => a - b);
  const middle = Math.floor(elapsed.length / 2);
  const median = elapsed.length % 2 ? elapsed[middle] : (elapsed[middle - 1] + elapsed[middle]) / 2;
  return {
    rows,
    stats: {
      calls: requests.reduce((sum, row) => sum + row.originCalls, 0),
      bytes: requests.reduce((sum, row) => sum + row.originBytes, 0),
      local: requests.filter((row) => row.route === "local" || row.route === "staged-read").length,
      median,
    },
  };
}
