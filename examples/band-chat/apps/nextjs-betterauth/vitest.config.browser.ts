import { defineConfig } from "vitest/config";
import { fileURLToPath } from "node:url";
import { resolve } from "node:path";
import react from "@vitejs/plugin-react";
import { playwright } from "@vitest/browser-playwright";
import topLevelAwait from "vite-plugin-top-level-await";
import wasm from "vite-plugin-wasm";
import {
  jazzAppFront,
  jazzTestDeployment,
  jazzAppRequest,
  jazzAppUser,
  jazzServerInfo,
  jazzBrowserServerLifecycle,
  stopJazzServerByUrl,
} from "../../../../packages/jazz-tools/tests/browser/testing-server-node.js";

const sealedWasmPackage = process.env.JAZZ_CORRECTNESS_WASM_PACKAGE;
if (process.env.JAZZ_CORRECTNESS_ARTIFACT_RUN === "1" && !sealedWasmPackage)
  throw new Error("sealed correctness consumer is missing its admitted WASM package");
// The plain build (no end-to-end encryption) is sealed beside the full one.
const sealedWasmPlainPackage = process.env.JAZZ_CORRECTNESS_WASM_PLAIN_PACKAGE;
if (process.env.JAZZ_CORRECTNESS_ARTIFACT_RUN === "1" && !sealedWasmPlainPackage)
  throw new Error("sealed correctness consumer is missing its admitted plain WASM package");

function jazzBrowserTopologyLog(
  _context: unknown,
  status: "start" | "complete" | "failed",
  label: string,
  elapsedMs: number,
) {
  console.info(`[jazz-browser-topology] ${status} ${label} (${elapsedMs}ms)`);
}

export default defineConfig({
  resolve: {
    alias: {
      "@": fileURLToPath(new URL(".", import.meta.url)),
      // `jazz-wasm/plain` first: the `jazz-wasm` entry would also rewrite it.
      ...(sealedWasmPlainPackage
        ? { "jazz-wasm/plain": resolve(sealedWasmPlainPackage, "jazz_wasm_plain.js") }
        : {}),
      ...(sealedWasmPackage ? { "jazz-wasm": resolve(sealedWasmPackage, "jazz_wasm.js") } : {}),
    },
  },
  define: {
    // The topology tests replay a seed from the shell: JAZZ_EXAMPLE_TOPOLOGY_SEED=29 pnpm test:browser.
    "process.env.JAZZ_EXAMPLE_TOPOLOGY_SEED":
      JSON.stringify(process.env.JAZZ_EXAMPLE_TOPOLOGY_SEED) ?? "undefined",
  },
  plugins: [jazzBrowserServerLifecycle, wasm(), topLevelAwait(), react()],
  worker: { plugins: () => [wasm(), topLevelAwait()] },
  test: {
    browser: {
      enabled: true,
      trace: "retain-on-failure",
      provider: playwright(),
      instances: [{ browser: "chromium", headless: true }],
      commands: {
        jazzBrowserTopologyLog,
        jazzServerInfo: async (_context, appId) => jazzServerInfo(appId),
        jazzServerStop: async (_context, serverUrl) => stopJazzServerByUrl(serverUrl),
        jazzAppFront: async (_context, coreUrl, app) => jazzAppFront(coreUrl, app),
        jazzTestDeployment: async (_context, bound, permissions) =>
          jazzTestDeployment(bound, permissions),
        jazzAppUser: async (_context, frontUrl, userId, claims) =>
          jazzAppUser(frontUrl, userId, claims),
        jazzAppRequest: async (_context, url, init) => jazzAppRequest(url, init),
      },
    },
    include: ["tests/browser/**/*.test.tsx"],
    sequence: { concurrent: false },
    testTimeout: 30_000,
  },
});
