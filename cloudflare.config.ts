import { defineConfig, exports } from "cf/config";

import * as entrypoint from "./src/index.ts" with { type: "cf-worker" };

export default defineConfig({
  worker: {
    name: "dst-in-wasm",
    entrypoint,
    compatibilityDate: "2026-12-01",
    compatibilityFlags: ["enable_ctx_exports"],
    exports: {
      Explorer: exports.durableObject({ storage: "sqlite" }),
      Campaign: exports.durableObject({ storage: "sqlite" }),
    },
  },
});
