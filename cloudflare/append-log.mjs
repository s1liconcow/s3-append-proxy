import { DurableObject } from "cloudflare:workers";
import wasm from "./generated/append-core_bg.wasm";
import { initSync, plan_staged_append } from "./generated/append-core.js";
import { parseRange, problem, sha256 } from "./http.mjs";

initSync({ module: wasm });

const MAX_PENDING_BYTES = 32 * 1024 * 1024;
const BATCH_BYTES = 8 * 1024 * 1024;
const BATCH_RECORDS = 64;
const FLUSH_DELAY_MS = 750;
const RETRY_DELAY_MS = 5000;
const EMPTY = { generation: 0, length: 0 };

function pack(key, rows) {
  const records = rows.map(({ payload, ...receipt }) => receipt);
  const json = new TextEncoder().encode(JSON.stringify({ format: 1, key, records }));
  const dataOffset = 4 + json.byteLength;
  const payloadLength = rows.reduce((total, row) => total + row.length, 0);
  const bytes = new Uint8Array(dataOffset + payloadLength);
  new DataView(bytes.buffer).setUint32(0, json.byteLength);
  bytes.set(json, 4);
  let pos = dataOffset;
  for (const row of rows) {
    bytes.set(new Uint8Array(row.payload), pos);
    pos += row.length;
  }
  return { bytes, dataOffset };
}

export class AppendLog extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.storage = ctx.storage;
    this.sql = ctx.storage.sql;
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS records (
        generation INTEGER PRIMARY KEY,
        request_id TEXT NOT NULL UNIQUE,
        offset INTEGER NOT NULL,
        length INTEGER NOT NULL,
        sha256 TEXT NOT NULL,
        expected_offset INTEGER,
        payload BLOB,
        batch INTEGER,
        CHECK ((payload IS NULL) != (batch IS NULL))
      );
      CREATE TABLE IF NOT EXISTS batches (
        first INTEGER PRIMARY KEY,
        last INTEGER NOT NULL,
        offset INTEGER NOT NULL,
        end_offset INTEGER NOT NULL,
        data_offset INTEGER NOT NULL,
        committed_at INTEGER NOT NULL
      );
    `);
  }

  #first(query, ...parameters) {
    return this.sql.exec(query, ...parameters).toArray()[0];
  }

  #head() {
    return this.#first("SELECT generation, offset + length AS length FROM records ORDER BY generation DESC LIMIT 1") ?? EMPTY;
  }

  #archiveHead() {
    return this.#first("SELECT last AS generation, end_offset AS length, committed_at FROM batches ORDER BY first DESC LIMIT 1") ?? EMPTY;
  }

  #archiveKey(first) {
    return `append/${this.ctx.id}/${String(first).padStart(8, "0")}.bin`;
  }

  async append(key, requestId, payload, digest, expectedOffset) {
    return this.storage.transaction(() => this.#appendInTransaction(key, requestId, payload, digest, expectedOffset));
  }

  async #appendInTransaction(key, requestId, payload, digest, expectedOffset) {
    const head = this.#head();
    const existing = this.#first(
      "SELECT generation, offset, length, sha256, expected_offset FROM records WHERE request_id = ?",
      requestId,
    );
    const decision = JSON.parse(plan_staged_append(JSON.stringify({
      ...head,
      request_id: requestId,
      payload_length: payload.byteLength,
      sha256: digest,
      expected_offset: expectedOffset,
      existing: existing ?? null,
    })));
    if (decision.status) {
      return problem(decision.status, decision.error, decision.message);
    }
    if (decision.replayed) return Response.json(decision);

    const { receipt } = decision;
    if (receipt.total_length - this.#archiveHead().length > MAX_PENDING_BYTES) {
      return problem(507, "staging_full", "Pending R2 data exceeds the per-object staging limit");
    }
    if (await this.storage.getAlarm() === null) {
      await this.storage.setAlarm(Date.now() + FLUSH_DELAY_MS);
    }
    if (head.generation === 0) this.storage.kv.put("key", key);
    this.sql.exec(
      "INSERT INTO records (generation, request_id, offset, length, sha256, expected_offset, payload) VALUES (?, ?, ?, ?, ?, ?, ?)",
      receipt.generation, requestId, receipt.offset, receipt.length, digest,
      expectedOffset === null ? null : receipt.offset, payload,
    );
    return Response.json(decision, { status: 201 });
  }

  async appendBatch(key, records, body) {
    return this.storage.transaction(async () => {
      const results = [];
      let position = 0;
      for (const { id, length, offset, digest } of records) {
        const payload = body.slice(position, position + length);
        const response = await this.#appendInTransaction(key, id, payload, digest, offset);
        results.push({ status: response.status, ...await response.json() });
        position += length;
      }
      return results;
    });
  }

  progress() {
    const head = this.#head();
    const archive = this.#archiveHead();
    return {
      generation: head.generation,
      length: head.length,
      archived_generation: archive.generation,
      archived_length: archive.length,
      last_archived_at: archive.committed_at ?? null,
      batches: this.#first("SELECT COUNT(*) AS count FROM batches").count,
    };
  }

  async alarm() {
    const draft = await this.storage.transaction(async () => {
      const existing = this.storage.kv.get("draft");
      if (existing) {
        await this.storage.setAlarm(Date.now() + RETRY_DELAY_MS);
        return existing;
      }
      const archived = this.#archiveHead();
      const end = this.#first(`
        SELECT generation FROM records
        WHERE generation > ? AND generation <= ? AND offset + length <= ?
        ORDER BY generation DESC LIMIT 1
      `, archived.generation, archived.generation + BATCH_RECORDS, archived.length + BATCH_BYTES);
      if (!end) return null;
      const next = { first: archived.generation + 1, last: end.generation, offset: archived.length };
      this.storage.kv.put("draft", next);
      // Leave a persistent wakeup in place before talking to R2.
      await this.storage.setAlarm(Date.now() + RETRY_DELAY_MS);
      return next;
    });
    if (!draft) return;

    const rows = this.sql.exec(`
      SELECT generation, request_id, offset, length, sha256, expected_offset, payload
      FROM records WHERE generation BETWEEN ? AND ? ORDER BY generation
    `, draft.first, draft.last).toArray();
    const { bytes, dataOffset } = pack(this.storage.kv.get("key"), rows);
    const digest = await sha256(bytes);
    const key = this.#archiveKey(draft.first);
    try {
      const put = await this.env.ARCHIVE.put(key, bytes, {
        onlyIf: new Headers({ "If-None-Match": "*" }),
        sha256: digest,
        customMetadata: { format: "append-batch-v1", sha256: digest },
      });
      if (!put) {
        // A previous invocation may have committed the PUT and lost its reply.
        const stored = await this.env.ARCHIVE.head(key);
        if (stored?.size !== bytes.byteLength || stored.customMetadata?.sha256 !== digest) {
          throw new Error("R2 batch differs from the persisted draft");
        }
      }
    } catch (error) {
      console.error("R2 archive PUT failed", error);
      return;
    }

    const endOffset = draft.offset + bytes.byteLength - dataOffset;
    await this.storage.transaction(async () => {
      this.sql.exec(
        "INSERT INTO batches (first, last, offset, end_offset, data_offset, committed_at) VALUES (?, ?, ?, ?, ?, ?)",
        draft.first, draft.last, draft.offset, endOffset, dataOffset, Date.now(),
      );
      this.sql.exec(
        "UPDATE records SET payload = NULL, batch = ? WHERE generation BETWEEN ? AND ?",
        draft.first, draft.first, draft.last,
      );
      this.storage.kv.delete("draft");
      if (this.#head().generation > draft.last) {
        await this.storage.setAlarm(Date.now() + FLUSH_DELAY_MS);
      } else {
        await this.storage.deleteAlarm();
      }
    });
  }

  read(headOnly, range, ifNoneMatch) {
    const head = this.#head();
    if (!head.generation) return problem(404, "not_found", "Virtual object does not exist");
    const etag = `"generation-${head.generation}"`;
    if (ifNoneMatch?.split(",").some((tag) => ["*", etag].includes(tag.trim()))) {
      return new Response(null, { status: 304, headers: { ETag: etag } });
    }
    const window = parseRange(headOnly ? null : range, head.length);
    if (window === 400) return problem(400, "invalid_request", "Expected one bytes range");
    if (window === 416) {
      return problem(416, "invalid_range", "Requested byte range is not satisfiable", {
        "Content-Range": `bytes */${head.length}`,
      });
    }
    const { start, end } = window;
    const headers = {
      "Content-Type": "application/octet-stream",
      "Content-Length": String(end - start),
      "Accept-Ranges": "bytes",
      "Cache-Control": "no-store",
      ETag: etag,
    };
    if (headOnly) return new Response(null, { headers });
    if (range !== null) headers["Content-Range"] = `bytes ${start}-${end - 1}/${head.length}`;
    return new Response(this.#readStream(start, end, head.generation), {
      status: range === null ? 200 : 206,
      headers,
    });
  }

  #readStream(start, end, lastGeneration) {
    const first = this.#first(
      "SELECT generation FROM records WHERE offset + length > ? ORDER BY generation LIMIT 1", start,
    );
    let next = first.generation;
    const stream = new ReadableStream({
      pull: async (controller) => {
        const row = this.#first(
          "SELECT generation, offset, length, sha256, batch FROM records WHERE generation = ?", next,
        );
        if (!row || row.offset >= end || next > lastGeneration) {
          controller.close();
          return;
        }
        // Select the location at the time of each pull. An alarm may have moved
        // the pinned snapshot's next bytes to R2 since the previous pull.
        const chunk = await this.#readChunk(row, end, lastGeneration);
        const low = Math.max(0, start - row.offset);
        const high = Math.min(chunk.bytes.byteLength, end - row.offset);
        controller.enqueue(chunk.bytes.subarray(low, high));
        next = chunk.last + 1;
      },
    });
    return stream.pipeThrough(new FixedLengthStream(end - start));
  }

  async #readChunk(row, end, lastGeneration) {
    if (row.batch === null) {
      const record = this.#first("SELECT payload FROM records WHERE generation = ?", row.generation);
      const bytes = new Uint8Array(record.payload);
      if (bytes.byteLength !== row.length || await sha256(bytes) !== row.sha256) {
        throw new Error("Staged record failed integrity check");
      }
      return { bytes, last: row.generation };
    }
    const batch = this.#first("SELECT offset, data_offset FROM batches WHERE first = ?", row.batch);
    const last = this.#first(`
      SELECT generation, offset + length AS end_offset FROM records
      WHERE generation BETWEEN ? AND ? AND batch = ? AND offset < ?
      ORDER BY generation DESC LIMIT 1
    `, row.generation, lastGeneration, row.batch, end);
    const length = last.end_offset - row.offset;
    const object = await this.env.ARCHIVE.get(this.#archiveKey(row.batch), {
      range: { offset: batch.data_offset + row.offset - batch.offset, length },
    });
    if (!object) throw new Error("Archived batch is missing");
    const bytes = new Uint8Array(await object.arrayBuffer());
    if (bytes.byteLength !== length) throw new Error("Archived range length disagrees with the log index");
    const records = this.sql.exec(`
      SELECT offset, length, sha256 FROM records WHERE generation BETWEEN ? AND ?
    `, row.generation, last.generation);
    for (const record of records.toArray()) {
      const offset = record.offset - row.offset;
      if (await sha256(bytes.subarray(offset, offset + record.length)) !== record.sha256) {
        throw new Error("Archived record failed integrity check");
      }
    }
    return { bytes, last: last.generation };
  }
}
