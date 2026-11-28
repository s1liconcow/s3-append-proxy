import { runTtfb } from "../native/benchmark.mjs";

const [origin, bucket = "s3-append-proxy-native"] = process.argv.slice(2);
const secret = process.env.S3_SECRET_ACCESS_KEY;
if (!origin || !secret) {
  console.error("Usage: S3_SECRET_ACCESS_KEY=… node cloudflare/benchmarks/native-ttfb.mjs ORIGIN [BUCKET]");
  process.exit(2);
}
const url = new URL(origin);
if (url.protocol !== "https:" || url.origin !== origin) throw new Error("Use the HTTPS gateway origin");
const report = await runTtfb({
  call: (request) => fetch(request, { signal: AbortSignal.timeout(30_000), redirect: "manual" }),
  origin, bucket, secret,
  accessKey: process.env.S3_ACCESS_KEY_ID ?? "native-proxy",
  run: new Date().toISOString().replace(/[^0-9TZ]/g, ""),
  client: { runtime: "Node " + process.versions.node, ingress: true },
});
console.log(JSON.stringify(report, null, 2));
