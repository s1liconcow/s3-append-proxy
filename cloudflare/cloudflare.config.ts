import { bindings, defineConfig, exports } from "cf/config";
import native from "./native/config.ts";

// Also names the bucket. deploy/cloudflare/deploy.sh sets these variables.
const name = process.env.APPEND_WORKER_NAME ?? "s3-append-proxy-r2-experiment";
const benchmarks = process.env.APPEND_ENABLE_BENCHMARKS ?? "true";
const location = process.env.APPEND_LOCATION ?? "wnam";

const append = defineConfig({
  worker: {
    name,
    entrypoint: "./worker.mjs",
    compatibilityDate: "2026-11-18",
    workersDev: true,
    previewUrls: false,
    env: {
      ARCHIVE: bindings.r2({ name }),
      LOGS: bindings.durableObject({ worker: name, exportName: "AppendLog" }),
      APPEND_BEARER_TOKEN: bindings.secret(),
      ENABLE_BENCHMARKS: bindings.text(benchmarks),
      LOCATION: bindings.text(location),
    },
    exports: {
      AppendLog: exports.durableObject({ storage: "sqlite" }),
    },
  },
});

export default process.env.APPEND_NATIVE_S3 === "1" ? native : append;
