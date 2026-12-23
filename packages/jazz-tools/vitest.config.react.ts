import { defineConfig } from "vitest/config";
import react from "@vitejs/plugin-react";
import { resolve } from "node:path";

const sealedWasmPackage = process.env.JAZZ_CORRECTNESS_WASM_PACKAGE;
if (process.env.JAZZ_CORRECTNESS_ARTIFACT_RUN === "1" && !sealedWasmPackage)
  throw new Error("sealed correctness consumer is missing its admitted WASM package");
// The plain build (no end-to-end encryption) is sealed beside the full one.
const sealedWasmPlainPackage = process.env.JAZZ_CORRECTNESS_WASM_PLAIN_PACKAGE;
if (process.env.JAZZ_CORRECTNESS_ARTIFACT_RUN === "1" && !sealedWasmPlainPackage)
  throw new Error("sealed correctness consumer is missing its admitted plain WASM package");

/**
 * Vitest configuration for React component/hook tests in react-core.
 * Uses happy-dom and @vitejs/plugin-react.
 * This configuration uses happy-dom because it exercises React hooks.
 */
export default defineConfig({
  plugins: [react()],
  resolve: {
    alias: [
      { find: /^jazz-tools$/, replacement: resolve(__dirname, "src/index.ts") },
      { find: /^react-native$/, replacement: resolve(__dirname, "tests/react-native/ui-host.ts") },
      // Before `jazz-wasm`, which would otherwise also rewrite `jazz-wasm/plain`.
      ...(sealedWasmPlainPackage
        ? [
            {
              find: "jazz-wasm/plain",
              replacement: resolve(sealedWasmPlainPackage, "jazz_wasm_plain.js"),
            },
          ]
        : []),
      ...(sealedWasmPackage
        ? [{ find: "jazz-wasm", replacement: resolve(sealedWasmPackage, "jazz_wasm.js") }]
        : []),
    ],
  },
  test: {
    environment: "happy-dom",
    include: ["src/**/*.test.tsx"],
    exclude: ["node_modules/**", "src/solid/**"],
  },
});
