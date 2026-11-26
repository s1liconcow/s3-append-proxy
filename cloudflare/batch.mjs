import { limitedBody, MAX_APPEND_BYTES, problem, sha256 } from "./http.mjs";

export async function postBatch(request, key, log) {
  const header = request.headers.get("Append-Records");
  let records;
  if (header && header.length <= 8192) {
    try { records = JSON.parse(header); } catch { /* Reject malformed framing before staging any bytes. */ }
  }
  if (!Array.isArray(records) || records.length < 1 || records.length > 32) {
    return problem(400, "invalid_batch", "Append-Records must describe 1-32 records");
  }
  let length = 0;
  for (const record of records) {
    if (!record || typeof record.id !== "string" || !/^[!-~]{1,128}$/.test(record.id) ||
        !Number.isSafeInteger(record.length) || record.length < 1 ||
        (record.offset != null && typeof record.offset !== "string")) {
      return problem(400, "invalid_batch", "Each record needs an id, a positive byte length and an optional offset string");
    }
    length += record.length;
    if (length > MAX_APPEND_BYTES) return problem(413, "payload_too_large", "Batch exceeds 1 MiB");
  }
  const body = await limitedBody(request, MAX_APPEND_BYTES);
  if (body === null) return problem(413, "payload_too_large", "Batch exceeds 1 MiB");
  if (body.byteLength !== length) return problem(400, "invalid_batch", "Record lengths must match the body");
  let position = 0;
  const intents = await Promise.all(records.map(async (record) => {
    const bytes = new Uint8Array(body, position, record.length);
    position += record.length;
    return { id: record.id, length: record.length, offset: record.offset ?? null, digest: await sha256(bytes) };
  }));
  return Response.json({ results: await log.appendBatch(key, intents, body) });
}
