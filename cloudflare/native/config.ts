import { bindings, defineConfig, exports } from "cf/config";

const name = "s3-append-proxy-native";

export default defineConfig({
  worker: {
    name,
    entrypoint: "./native/worker.mjs",
    compatibilityDate: "2026-11-28",
    workersDev: true,
    previewUrls: false,
    observability: { enabled: true, traces: { enabled: true, headSamplingRate: 0.1 } },
    env: {
      ARCHIVE: bindings.r2({ name }),
      PROXY: bindings.durableObject({ worker: name, exportName: "NativeBucket" }),
      BUCKET_NAME: bindings.text(name),
      CACHE_TTL_MS: bindings.text("1000"),
      S3_ACCESS_KEY_ID: bindings.text("native-proxy"),
      S3_SECRET_ACCESS_KEY: bindings.secret(),
      BENCH_RUN: bindings.text(""),
    },
    exports: {
      NativeBucket: exports.durableObject({ storage: "sqlite" }),
    },
  },
});
