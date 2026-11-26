import { bindings, defineConfig, exports } from "cf/config";

const name = "s3-append-proxy-r2-experiment";

export default defineConfig({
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
      ENABLE_BENCHMARKS: bindings.text("true"),
    },
    exports: {
      AppendLog: exports.durableObject({ storage: "sqlite" }),
    },
  },
});
