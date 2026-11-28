import { sha256 } from "../http.mjs";

const encoder = new TextEncoder();
const algorithm = "AWS4-HMAC-SHA256";
const hashHeader = "x-amz-content-sha256";
const dateHeader = "x-amz-date";
const authPattern = /^AWS4-HMAC-SHA256 Credential=([^/]+)\/(\d{8})\/([a-zA-Z0-9-]+)\/s3\/aws4_request,\s*SignedHeaders=([a-z0-9;-]+),\s*Signature=([0-9a-f]{64})$/;
const payloadHash = /^(?:[0-9a-f]{64}|UNSIGNED-PAYLOAD)$/;

function timeStamp(ms) {
  return new Date(ms).toISOString().replace(/[:-]|\.\d{3}/g, "");
}

function dateMillis(value) {
  const parts = /^(\d{4})(\d{2})(\d{2})T(\d{2})(\d{2})(\d{2})Z$/.exec(value ?? "");
  if (!parts) return NaN;
  const [, y, m, d, h, min, s] = parts;
  const time = Date.parse(y + "-" + m + "-" + d + "T" + h + ":" + min + ":" + s + "Z");
  return Number.isFinite(time) && timeStamp(time) === value ? time : NaN;
}

function encode(value) {
  return encodeURIComponent(value).replace(/[!'()*]/g, (char) =>
    "%" + char.charCodeAt(0).toString(16).toUpperCase());
}

function query(url) {
  return url.search.slice(1).split("&").filter(Boolean).map((part) => {
    const equals = part.indexOf("=");
    return equals === -1
      ? [encode(decodeURIComponent(part)), ""]
      : [encode(decodeURIComponent(part.slice(0, equals))), encode(decodeURIComponent(part.slice(equals + 1)))];
  }).sort(([a, av], [b, bv]) => a < b ? -1 : a > b ? 1 : av < bv ? -1 : av > bv ? 1 : 0)
    .map((pair) => pair.join("=")).join("&");
}

function hex(bytes) {
  return Array.from(new Uint8Array(bytes), (byte) => byte.toString(16).padStart(2, "0")).join("");
}

function unhex(text) {
  return Uint8Array.from(text.match(/../g), (byte) => Number.parseInt(byte, 16));
}

async function key(bytes) {
  return crypto.subtle.importKey("raw", bytes, { name: "HMAC", hash: "SHA-256" }, false, ["sign", "verify"]);
}

async function signHmac(bytes, text) {
  return crypto.subtle.sign("HMAC", await key(bytes), encoder.encode(text));
}

async function signingKey(secret, date, region) {
  let bytes = encoder.encode("AWS4" + secret);
  for (const field of [date, region, "s3", "aws4_request"]) bytes = await signHmac(bytes, field);
  return key(bytes);
}

async function signatureInput(method, url, headers, names, scope, date, digest) {
  const canonical = names.map((name) => {
    const value = name === "host" ? url.host : headers.get(name);
    if (value === null) throw new Error("Missing signed header");
    return name + ":" + value.trim().replace(/[\t ]+/g, " ") + "\n";
  }).join("");
  const request = [method, url.pathname, query(url), canonical, names.join(";"), digest].join("\n");
  return encoder.encode([algorithm, date, scope, await sha256(encoder.encode(request))].join("\n"));
}

export async function authenticate(request, accessKey, secret, now = Date.now()) {
  if (!accessKey || typeof secret !== "string" || secret.length < 32) return false;
  const headers = request.headers;
  const date = headers.get(dateHeader);
  const time = dateMillis(date);
  if (!Number.isFinite(time) || Math.abs(now - time) > 900_000) return false;
  const match = authPattern.exec(headers.get("authorization") ?? "");
  const digest = headers.get(hashHeader);
  if (!match || match[1] !== accessKey || match[2] !== date.slice(0, 8) || !payloadHash.test(digest)) return false;
  const [, , day, region, signed, signature] = match;
  const names = signed.split(";");
  if (!names.includes("host") || !names.includes(dateHeader) || names.includes("authorization")
      || names.some((name, i) => i > 0 && names[i - 1] >= name)) return false;
  for (const name of headers.keys()) {
    if (name === "x-amz-security-token") return false;
    if ((name.startsWith("x-amz-") && ![hashHeader, "x-amz-user-agent"].includes(name)
         || name === "x-append-writeback") && !names.includes(name)) return false;
  }
  const url = new URL(request.url);
  if (Array.from(url.searchParams.keys()).some((name) => name.toLowerCase().startsWith("x-amz-"))) return false;
  try {
    const scope = day + "/" + region + "/s3/aws4_request";
    const input = await signatureInput(request.method, url, headers, names, scope, date, digest);
    return crypto.subtle.verify("HMAC", await signingKey(secret, day, region), unhex(signature), input);
  } catch {
    return false;
  }
}

export async function signedRequest(urlString, method, headers, body, accessKey, secret, now = Date.now()) {
  const url = new URL(urlString);
  const fields = new Headers(headers ?? undefined);
  const digest = await sha256(body ?? new Uint8Array());
  const date = timeStamp(now);
  const day = date.slice(0, 8);
  const region = "auto";
  const scope = day + "/" + region + "/s3/aws4_request";
  fields.set(hashHeader, digest);
  fields.set(dateHeader, date);
  if (body !== undefined) fields.set("content-length", String(body.byteLength));
  const names = ["host", ...fields.keys()].sort();
  const input = await signatureInput(method, url, fields, names, scope, date, digest);
  const signature = hex(await crypto.subtle.sign("HMAC", await signingKey(secret, day, region), input));
  fields.set("authorization", algorithm + " Credential=" + accessKey + "/" + scope
    + ", SignedHeaders=" + names.join(";") + ", Signature=" + signature);
  return new Request(url, { method, headers: fields, body });
}
