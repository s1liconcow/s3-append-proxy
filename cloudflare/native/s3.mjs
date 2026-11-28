import { limitedBody, parseKey, parseRange, sha256 } from "../http.mjs";

export const XML = "application/xml";
export const STAGE_LIMIT = 1024 * 1024;
const HTTP_METADATA = {
  "content-type": "contentType", "content-disposition": "contentDisposition",
  "content-encoding": "contentEncoding", "content-language": "contentLanguage",
  "cache-control": "cacheControl", expires: "cacheExpiry",
};
const conditionNames = ["if-match", "if-none-match", "if-modified-since", "if-unmodified-since"];
const shaHeader = "x-amz-content-sha256";

export function xml(text, status = 200, headers = {}) {
  const body = new TextEncoder().encode('<?xml version="1.0" encoding="UTF-8"?>' + text);
  return new Response(body, {
    status, headers: { "content-type": XML, "content-length": String(body.length), ...headers },
  });
}

function escape(value) {
  return String(value).replace(/[&<>"']/g, (char) =>
    ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&apos;" })[char]);
}

export function failure(status, code, message, headers) {
  return xml("<Error><Code>" + code + "</Code><Message>" + escape(message) + "</Message></Error>", status, headers);
}

export function slower() {
  return failure(503, "SlowDown", "Writes are pending. Retry after the journal drains.", { "retry-after": "1" });
}

export function target(request, bucket) {
  const url = new URL(request.url);
  const [resource, ...path] = url.pathname.slice(1).split("/");
  if (!resource && path.length === 0 && !url.search && request.method === "GET") {
    return { kind: "buckets", url };
  }
  if (resource !== bucket) return null;
  const names = Array.from(url.searchParams.keys());
  const method = request.method;
  const listFields = new Set(["list-type", "prefix", "delimiter", "continuation-token",
    "start-after", "max-keys", "encoding-type", "x-id"]);
  if (!path.length || path.length === 1 && !path[0]) {
    if (method === "HEAD" && !url.search) return { kind: "bucket", url };
    if (method === "GET" && url.searchParams.get("list-type") === "2"
        && names.every((name) => listFields.has(name)) && new Set(names).size === names.length
        && (!url.searchParams.has("x-id") || url.searchParams.get("x-id") === "ListObjectsV2")) {
      return { kind: "list", url };
    }
    return { kind: "unsupported", url };
  }
  const key = parseKey(path.join("/"));
  const operations = { GET: "GetObject", HEAD: "HeadObject", PUT: "PutObject", DELETE: "DeleteObject" };
  const supportedQuery = names.length === 0 || names.length === 1 && url.searchParams.get("x-id") === operations[method];
  return { kind: key && operations[method] && supportedQuery ? "object" : "unsupported", key, url };
}

export function metadata(headers) {
  const httpMetadata = {};
  const customMetadata = Object.create(null);
  for (const [name, value] of headers) {
    if (name.startsWith("x-amz-meta-")) customMetadata[name.slice(11)] = value;
    else if (Object.hasOwn(HTTP_METADATA, name)) {
      if (name === "expires") {
        const time = Date.parse(value);
        if (!Number.isFinite(time)) return null;
        httpMetadata.cacheExpiry = new Date(time).toISOString();
      } else {
        httpMetadata[HTTP_METADATA[name]] = value;
      }
    }
  }
  const result = { httpMetadata, customMetadata };
  return JSON.stringify(result).length <= 8192 ? result : null;
}

export function digestFor(headers) {
  const signed = headers.get(shaHeader);
  const checksum = headers.get("x-amz-checksum-sha256");
  let declared;
  if (checksum !== null) {
    try {
      const bytes = atob(checksum);
      if (bytes.length !== 32) return null;
      declared = Array.from(bytes, (byte) => byte.charCodeAt(0).toString(16).padStart(2, "0")).join("");
    } catch { return null; }
  }
  if (signed !== "UNSIGNED-PAYLOAD" && declared && signed !== declared) return null;
  return signed === "UNSIGNED-PAYLOAD" ? declared ?? "" : signed;
}

export function checkOperation(request, operation) {
  const { method, headers } = request;
  if (method !== "PUT" && request.body !== null) return failure(400, "InvalidRequest", "This operation requires an empty request body.");
  const readHeaders = new Set([shaHeader, "x-amz-date", "x-amz-user-agent"]);
  const uploadHeaders = ["x-amz-checksum-sha256", "x-amz-sdk-checksum-algorithm"];
  if (Array.from(headers.keys()).some((name) => {
    if (!name.startsWith("x-amz-") || readHeaders.has(name)) return false;
    return method !== "PUT" || !(uploadHeaders.includes(name) || name.startsWith("x-amz-meta-"));
  })) {
    return failure(501, "NotImplemented", "The Cloudflare gateway does not implement the requested S3 headers.");
  }
  if (method === "PUT" && (operation.kind !== "object" || headers.has("content-md5")
      || headers.has("trailer") || (headers.get("content-encoding") ?? "").split(",").some(x => x.trim().toLowerCase() === "aws-chunked"))) {
    return failure(501, "NotImplemented", "Use a single plain PutObject body with SHA-256.");
  }
  const algorithm = headers.get("x-amz-sdk-checksum-algorithm");
  if (algorithm !== null && (algorithm !== "SHA256" || !headers.has("x-amz-checksum-sha256"))) {
    return failure(501, "NotImplemented", "This gateway supports SHA-256 request checksums.");
  }
  return null;
}

export function condition(request) {
  const headers = new Headers();
  for (const name of conditionNames) {
    const value = request.headers.get(name);
    if (value !== null) headers.set(name, value);
  }
  return headers;
}

export async function writebackInput(request, digest, info) {
  const length = Number(request.headers.get("content-length"));
  const control = request.headers.get("x-append-writeback");
  if (control !== null && !["through", "stage"].includes(control)) {
    return failure(400, "InvalidArgument", "Use a writeback policy of stage or through.");
  }
  if (!digest || request.headers.get("content-length") === null || !Number.isSafeInteger(length)
    || length < 0 || length > STAGE_LIMIT || control === "through" || Array.from(condition(request)).length) return null;
  const payload = await limitedBody(request, STAGE_LIMIT);
  if (!payload || payload.byteLength !== length) return failure(400, "IncompleteBody", "Upload length differs from Content-Length.");
  if (await sha256(payload) !== digest) return failure(400, "XAmzContentSHA256Mismatch", "Upload SHA-256 differs from the supplied digest.");
  return { payload, digest, info };
}

export async function putObject(bucket, key, data, digest, info, onlyIf) {
  const { httpMetadata, customMetadata } = info;
  const options = { customMetadata, httpMetadata: { ...httpMetadata } };
  if (httpMetadata.cacheExpiry) options.httpMetadata.cacheExpiry = new Date(httpMetadata.cacheExpiry);
  if (digest) options.sha256 = digest;
  if (onlyIf) options.onlyIf = onlyIf;
  return bucket.put(key, data ?? new Uint8Array(), options);
}

export async function readObject(request, bucket, key) {
  const head = request.method === "HEAD";
  const cond = condition(request);
  const range = request.headers.get("range");
  if (range && !/^bytes=(?:\d+-\d*|-\d+)$/.test(range)) return failure(416, "InvalidRange", "A single byte range is supported.");
  // Range metadata comes from the same R2 snapshot as the bytes.
  const object = head ? await bucket.head(key) : await bucket.get(key, {
    onlyIf: cond, ...(range ? { range: new Headers({ range }) } : {}),
  });
  if (object === null) return failure(404, "NoSuchKey", "The object does not exist.");
  if (head && Array.from(cond).length) {
    return failure(501, "NotImplemented", "Conditional HeadObject requires the upstream S3 gateway.");
  }
  const headers = new Headers({ etag: object.httpEtag, "last-modified": object.uploaded.toUTCString(), "accept-ranges": "bytes" });
  if (!head && !("body" in object)) {
    return new Response(null, { status: cond.has("if-match") || cond.has("if-unmodified-since") ? 412 : 304, headers });
  }
  object.writeHttpMetadata(headers);
  for (const [name, value] of Object.entries(object.customMetadata ?? {})) headers.set("x-amz-meta-" + name, value);
  const selected = range && object.size === 0 ? 416 : parseRange(range, object.size);
  if (typeof selected === "number") return failure(416, "InvalidRange", "Requested range cannot be satisfied.", { "content-range": "bytes */" + object.size });
  const { start, end } = selected;
  if (range && !head) headers.set("content-range", "bytes " + start + "-" + (end - 1) + "/" + object.size);
  headers.set("content-length", String(end - start));
  headers.set("content-type", headers.get("content-type") ?? "application/octet-stream");
  return new Response(head ? null : object.body, { status: range && !head ? 206 : 200, headers, encodeBody: "manual" });
}

export function pendingRead(request, row) {
  if (Array.from(condition(request)).length || request.headers.has("cache-control")) return slower();
  const range = request.headers.get("range");
  const size = row.payload.byteLength;
  const selected = range && size === 0 ? 416 : parseRange(range, size);
  if (typeof selected === "number") return failure(416, "InvalidRange", "Requested range cannot be satisfied.", { "content-range": "bytes */" + size });
  const { start, end } = selected;
  const head = request.method === "HEAD";
  const headers = new Headers({
    "x-append-writeback": "pending", "cache-control": "no-store",
    etag: '"proxy-sha256-' + row.digest + '"', "last-modified": new Date(row.created).toUTCString(),
    "content-length": String(end - start), "accept-ranges": "bytes",
  });
  if (range && !head) headers.set("content-range", "bytes " + start + "-" + (end - 1) + "/" + size);
  const { httpMetadata, customMetadata } = JSON.parse(row.metadata);
  for (const [header, name] of Object.entries(HTTP_METADATA)) {
    if (httpMetadata[name] && header !== "cache-control") headers.set(header,
      header === "expires" ? new Date(httpMetadata[name]).toUTCString() : httpMetadata[name]);
  }
  for (const [name, value] of Object.entries(customMetadata)) headers.set("x-amz-meta-" + name, value);
  headers.set("content-type", headers.get("content-type") ?? "application/octet-stream");
  return new Response(head ? null : row.payload.slice(start, end), { status: range && !head ? 206 : 200, headers, encodeBody: "manual" });
}

export function listBuckets(bucket) {
  return xml('<ListAllMyBucketsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Buckets><Bucket><Name>'
    + escape(bucket) + "</Name></Bucket></Buckets></ListAllMyBucketsResult>");
}

export async function listObjects(bucket, name, url) {
  const params = url.searchParams;
  const prefix = params.get("prefix") ?? "";
  const delimiter = params.get("delimiter") ?? undefined;
  const cursor = params.get("continuation-token") ?? undefined;
  const startAfter = params.get("start-after") ?? undefined;
  const limit = Number(params.get("max-keys") ?? "1000");
  const encoding = params.get("encoding-type");
  if (!Number.isSafeInteger(limit) || limit < 0 || limit > 1000 || (encoding && encoding !== "url")) {
    return failure(400, "InvalidArgument", "ListObjectsV2 parameters are invalid.");
  }
  const page = limit === 0 ? { objects: [], delimitedPrefixes: [], truncated: false }
    : await bucket.list({ prefix, delimiter, cursor, startAfter: cursor ? undefined : startAfter, limit });
  const field = (tag, value) => "<" + tag + ">" + escape(value) + "</" + tag + ">";
  const encoded = (text) => encoding ? encodeURIComponent(text) : text;
  const objects = page.objects.map((object) => "<Contents>" + field("Key", encoded(object.key))
    + field("LastModified", object.uploaded.toISOString()) + field("ETag", object.httpEtag)
    + field("Size", object.size) + field("StorageClass", object.storageClass ?? "STANDARD")
    + "</Contents>").join("");
  const prefixes = page.delimitedPrefixes.map((value) => "<CommonPrefixes>" + field("Prefix", encoded(value)) + "</CommonPrefixes>").join("");
  return xml('<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
    + field("Name", name) + field("Prefix", encoded(prefix)) + field("MaxKeys", limit)
    + field("KeyCount", page.objects.length + page.delimitedPrefixes.length) + field("IsTruncated", page.truncated)
    + (delimiter ? field("Delimiter", encoded(delimiter)) : "") + (encoding ? field("EncodingType", encoding) : "")
    + (cursor ? field("ContinuationToken", cursor) : "") + (startAfter ? field("StartAfter", encoded(startAfter)) : "")
    + (page.truncated ? field("NextContinuationToken", page.cursor) : "")
    + objects + prefixes + "</ListBucketResult>");
}
