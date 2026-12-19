import { defineConfig } from "vite-plus";
import { cloudflareTest } from "@cloudflare/vitest-pool-workers";

export default defineConfig({
  pack: {
    entry: {
      index: "src/index.ts",
      client: "src/client.ts",
      hub: "src/hub.ts",
    },
    exports: {
      devExports: true,
      customExports(exports, { isPublish }) {
        if (!isPublish) return exports;
        return Object.fromEntries(
          Object.entries(exports).map(([key, value]) => [
            key,
            typeof value === "string" && value.endsWith(".mjs")
              ? { types: value.replace(/\.mjs$/, ".d.mts"), default: value }
              : value,
          ]),
        );
      },
    },
    deps: { neverBundle: ["@do-sync-engine/core", "cloudflare:workers"] },
  },
  lint: { options: { typeAware: true, typeCheck: true } },
  fmt: {},
  test: {
    fileParallelism: false,
    projects: [
      {
        test: { name: "node", include: ["tests/hub.test.ts"] },
      },
      {
        test: { name: "cloudflare", include: ["tests/index.test.ts"] },
        plugins: [
          cloudflareTest({
            main: "./tests/cloudflare-worker.ts",
            miniflare: {
              compatibilityDate: "2026-07-28",
              durableObjects: {
                FIXTURE_SYNC_OBJECT: { className: "FixtureSyncObject", useSQLite: true },
                COMPOSABLE_SYNC_OBJECT: { className: "ComposableSyncObject", useSQLite: true },
              },
            },
          }),
        ],
      },
    ],
  },
});
