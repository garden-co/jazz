import { defineConfig } from "vitest/config";
import wasm from "vite-plugin-wasm";
import topLevelAwait from "vite-plugin-top-level-await";
import react from "@vitejs/plugin-react";
import { playwright } from "@vitest/browser-playwright";
import { resolve } from "node:path";
import { topologyReceipt } from "./vitest-receipts.mjs";
import {
  jazzServerInfo,
  jazzBrowserServerLifecycle,
  jazzAppFront,
  jazzTestDeployment,
  jazzAppRequest,
  jazzAppUser,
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
  // The workspace browser partition runs this project while the package's unit
  // and provider projects run in the Node partition. They must not concurrently
  // replace Vite's optimized-dependency cache while Chromium imports a test.
  cacheDir: "node_modules/.vite-record-player-topology",
  resolve: {
    // `jazz-wasm/plain` first: the `jazz-wasm` entry would also rewrite it.
    alias: {
      ...(sealedWasmPlainPackage
        ? { "jazz-wasm/plain": resolve(sealedWasmPlainPackage, "jazz_wasm_plain.js") }
        : {}),
      ...(sealedWasmPackage ? { "jazz-wasm": resolve(sealedWasmPackage, "jazz_wasm.js") } : {}),
    },
  },
  optimizeDeps: {
    include: ["react", "react-dom/client", "react/jsx-dev-runtime"],
  },
  define: {
    "process.env.NEXT_PUBLIC_JAZZ_SERVER_URL": "undefined",
  },
  plugins: [jazzBrowserServerLifecycle, wasm(), topLevelAwait(), react()],
  worker: { plugins: () => [wasm(), topLevelAwait()] },
  test: {
    // This project owns the Jazz server lifecycle. Keep the mocked provider
    // receipt in vitest.config.provider.ts so `test:browser` remains a true
    // topology-only gate.
    include: [topologyReceipt],
    browser: {
      enabled: true,
      // Other parallel Vitest projects can reach any port in the default
      // range. Let Vite retry EADDRINUSE instead of treating a source-code
      // port convention as an operating-system reservation.
      api: { port: 63318, strictPort: false },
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
    setupFiles: ["tests/browser/setup-react.ts"],
    testTimeout: 90_000,
    sequence: { concurrent: false },
  },
});
