// Invoke the HTTP handler directly from a load Worker or pass the normal fetch
// function from a client. Both exercise one ordinary POST per logical record.
export async function runDrainTrial(invoke, { origin, token, key, size, count, concurrency, batchSize = 1, verifyWindowBytes = count * size }) {
  const require = (ok, message) => { if (!ok) throw new Error(message); };
  require(Number.isInteger(size) && size >= 4 && size <= 1048576, "Invalid record size");
  require(Number.isInteger(count) && count > 0 && count <= 2048, "Invalid record count");
  require(Number.isInteger(concurrency) && concurrency > 0 && concurrency <= 64, "Invalid concurrency");
  require(Number.isSafeInteger(verifyWindowBytes) && verifyWindowBytes > 0, "Invalid readback window");
  require(Number.isInteger(batchSize) && batchSize >= 1 && batchSize <= 32 && batchSize * size <= 1048576 &&
    concurrency % batchSize === 0, "Batch must fit the body and logical concurrency limits");
  const authorization = "Bearer " + token;
  const object = origin + "/v1/objects/" + encodeURIComponent(key);
  const progress = origin + "/bench/archive/" + encodeURIComponent(key);
  const id = crypto.randomUUID();
  const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  const now = () => performance.now();
  const round = (ms) => Math.round(ms * 100) / 100;
  const template = new Uint8Array(size);
  for (let i = 0; i < size; i++) template[i] = (i * 37 + (i >>> 8)) & 255;

  function payload(index) {
    const bytes = template.slice();
    new DataView(bytes.buffer).setUint32(0, index);
    return bytes;
  }

  function send(index, body) {
    return invoke(new Request(object, {
      method: "POST",
      headers: { authorization, "Idempotency-Key": id + "-" + index },
      body,
    }));
  }

  const transport = { appends: {}, reads: {}, warmup: {} };
  async function readJson(makeRequest, failures) {
    const deadline = now() + 60000;
    let delay = 100;
    for (;;) {
      let response, body;
      try {
        response = await makeRequest();
        body = await response.text();
      } catch (error) {
        if (now() >= deadline) throw error;
      }
      const status = response?.status;
      let result;
      try { result = JSON.parse(body); } catch { /* A dropped success reply is ambiguous. */ }
      if (result && ((status < 500 && ![408, 429].includes(status)) ||
          result.error === "staging_full" || result.error === "retry_same_request")) {
        return { response, result };
      }
      const transient = !status || [408, 429, 502, 503, 504, 520, 521, 522, 523, 524].includes(status)
        || (response.ok && !result);
      require(transient && now() < deadline, "Unexpected HTTP " + status + ": " + String(body).slice(0, 160));
      const label = status ? String(status) : "connection";
      failures[label] = (failures[label] ?? 0) + 1;
      const after = Number(response?.headers.get("Retry-After"));
      await sleep(Math.max(delay, Math.min(5000, Number.isFinite(after) ? after * 1000 : 0)));
      delay = Math.min(delay * 2, 2000);
    }
  }

  async function readProgress() {
    const { response, result } = await readJson(() =>
      invoke(new Request(progress, { headers: { authorization } })), transport.reads);
    require(response.ok, "Progress read failed: " + response.status);
    return result;
  }

  async function drained(generation) {
    const deadline = now() + 120000;
    do {
      const state = await readProgress();
      require(state.generation === generation, "Expected an exclusively owned benchmark key");
      if (state.archived_generation === generation) return state;
      await sleep(50);
    } while (now() < deadline);
    throw new Error("Archive did not catch up");
  }

  const { response: warm, result: warmResult } = await readJson(() => send("warm", template), transport.warmup);
  require(warm.status === 201 || warm.status === 200, "Warm-up append failed: " + warm.status);
  const warmReceipt = warmResult.receipt;
  const startState = await drained(warmReceipt.generation);
  require(startState.generation + count <= 4096, "Trial would exceed the object receipt limit");
  const order = new Array(count);
  const samples = new Array(count);
  const retries = { staging_full: 0, retry_same_request: 0 };
  let requests = 0;
  async function submit(indices) {
    const make = () => {
      requests++;
      if (batchSize === 1) return send(indices[0], payload(indices[0]));
      const body = new Uint8Array(indices.length * size);
      const records = indices.map((index, n) => {
        body.set(payload(index), n * size);
        return { id: id + "-" + index, length: size };
      });
      return invoke(new Request(origin + "/v1/batches/" + encodeURIComponent(key), {
        method: "POST", headers: { authorization, "Append-Records": JSON.stringify(records) }, body,
      }));
    };
    const { response, result } = await readJson(make, transport.appends);
    if (batchSize === 1 || !response.ok) return indices.map(() => ({ ...result, status: response.status }));
    require(result.results?.length === indices.length, "Batch result count disagrees");
    return result.results;
  }

  let cursor = 0;
  const start = now();
  async function writer() {
    while (cursor < count) {
      const first = cursor;
      cursor = Math.min(count, first + batchSize);
      let pending = Array.from({ length: cursor - first }, (_, n) => first + n);
      const firstSend = now();
      while (pending.length) {
        const results = await submit(pending);
        const retry = [];
        let wait = 100;
        for (const [n, result] of results.entries()) {
          const i = pending[n];
          if (result.status === 200 || result.status === 201) {
            const { receipt } = result;
            const ordinal = receipt.generation - startState.generation - 1;
            require(ordinal >= 0 && ordinal < count && order[ordinal] === undefined &&
              receipt.request_id === id + "-" + i && receipt.length === size &&
              receipt.offset === startState.length + ordinal * size &&
              receipt.total_length === receipt.offset + size, "Receipt disagrees with the logical stream");
            order[ordinal] = i;
            samples[i] = round(now() - firstSend);
          } else {
            require((result.status === 507 && result.error === "staging_full") ||
              (result.status === 503 && result.error === "retry_same_request"),
              "Unexpected append failure: " + result.status + " " + result.error);
            retries[result.error]++;
            if (result.status === 503) wait = 1000;
            retry.push(i);
          }
        }
        pending = retry;
        if (pending.length) {
          require(now() - firstSend < 60000, "Append retry deadline exceeded");
          await sleep(wait);
        }
      }
    }
  }
  await Promise.all(Array.from({ length: Math.min(count, concurrency / batchSize) }, writer));
  const ack = now();
  const archived = await drained(startState.generation + count);
  const end = now();
  require(archived.archived_length === startState.length + count * size, "Archive length disagrees");

  let position = 0;
  while (position < count * size) {
    const stop = Math.min(position + verifyWindowBytes, count * size);
    const response = await invoke(new Request(object, { headers: {
      authorization, Range: `bytes=${startState.length + position}-${startState.length + stop - 1}`,
    } }));
    require(response.status === 206, "Snapshot range read failed: " + response.status);
    for await (const bytes of response.body) {
      for (let i = 0; i < bytes.length; i++, position++) {
        const offset = position % size;
        const index = order[Math.floor(position / size)];
        const expected = offset < 4 ? (index >>> (24 - 8 * offset)) & 255 : template[offset];
        require(bytes[i] === expected, "Archived bytes differ from acknowledged record order");
      }
    }
    require(position === stop, "Incomplete archived range");
  }
  let operations;
  if (startState.counters) {
    require(startState.counters.epoch === archived.counters.epoch, "DO restarted during operation accounting");
    const delta = (name) => archived.counters[name] - startState.counters[name];
    operations = { r2_puts: delta("puts"), r2_heads: delta("heads"), alarms: delta("alarms") };
  }
  const sorted = [...samples].sort((a, b) => a - b);
  return {
    size, count, concurrency, batch_size: batchSize, http_write_requests: requests, ack_ms: round(ack - start), archived_ms: round(end - start),
    tail_drain_ms: round(end - ack), p50_ms: sorted[Math.ceil(count * .50) - 1],
    p95_ms: sorted[Math.ceil(count * .95) - 1], batches: archived.batches - startState.batches,
    verified_bytes: position, retries, transport, operations, samples_ms: samples,
  };
}
