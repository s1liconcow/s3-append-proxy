export const MAX_APPEND_BYTES = 1024 * 1024;
export const MAX_PUT_BYTES = 8 * 1024 * 1024;
const encoder = new TextEncoder();

export function problem(status, error, message, headers) {
  return Response.json({ error, message }, { status, headers });
}

export function parseKey(path) {
  try {
    const key = decodeURIComponent(path);
    if (key && encoder.encode(key).length <= 1024 && !/\p{Cc}/u.test(key)) return key;
  } catch {
    // Invalid percent encoding is an invalid key.
  }
  return null;
}

export function authorized(request, secret) {
  if (typeof secret !== "string" || secret.length < 32) return false;
  const expected = encoder.encode("Bearer " + secret);
  const authorization = request.headers.get("Authorization") ?? "";
  if (authorization.length !== expected.length) return false;
  const supplied = encoder.encode(authorization);
  return supplied.length === expected.length && crypto.subtle.timingSafeEqual(supplied, expected);
}

export async function limitedBody(request, limit) {
  if (Number(request.headers.get("Content-Length")) > limit) return null;
  if (request.body === null) return new ArrayBuffer(0);
  const reader = request.body.getReader();
  const chunks = [];
  let length = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      length += value.byteLength;
      if (length > limit) {
        await reader.cancel();
        return null;
      }
      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }
  if (chunks.length === 1) {
    const [chunk] = chunks;
    if (chunk.byteLength === chunk.buffer.byteLength) return chunk.buffer;
  }
  const body = new Uint8Array(length);
  let offset = 0;
  for (const chunk of chunks) {
    body.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return body.buffer;
}

export async function sha256(bytes) {
  const hash = new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
  return Array.from(hash, (byte) => byte.toString(16).padStart(2, "0")).join("");
}

export function parseRange(value, length) {
  if (value === null) return { start: 0, end: length };
  const match = /^bytes=(\+?\d*)-(\+?\d*)$/.exec(value);
  if (!match || (!match[1] && !match[2]) || match[1] === "+" || match[2] === "+") return 400;
  const first = match[1] ? BigInt(match[1]) : null;
  const last = match[2] ? BigInt(match[2]) : null;
  const size = BigInt(length);
  const maximum = (1n << 64n) - 1n;
  if (first > maximum || last > maximum) return 400;
  if (first === null) {
    if (last === 0n) return 416;
    return { start: last < size ? Number(size - last) : 0, end: length };
  }
  if (first >= size || (last !== null && last < first)) return 416;
  return { start: Number(first), end: last === null || last >= size ? length : Number(last) + 1 };
}
