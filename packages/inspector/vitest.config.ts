import { resolve } from "node:path";
import { defineConfig } from "vitest/config";
import react from "@vitejs/plugin-react";

const sealedWasmPackage = process.env.JAZZ_CORRECTNESS_WASM_PACKAGE;
if (process.env.JAZZ_CORRECTNESS_ARTIFACT_RUN === "1" && !sealedWasmPackage)
  throw new Error("sealed correctness consumer is missing its admitted WASM package");
// The plain build (no end-to-end encryption) is sealed beside the full one.
const sealedWasmPlainPackage = process.env.JAZZ_CORRECTNESS_WASM_PLAIN_PACKAGE;
if (process.env.JAZZ_CORRECTNESS_ARTIFACT_RUN === "1" && !sealedWasmPlainPackage)
  throw new Error("sealed correctness consumer is missing its admitted plain WASM package");

export default defineConfig({
  plugins: [react()],
  resolve: {
    alias: [
      // Exact, ahead of the "jazz-tools" prefix alias below, which would turn
      // the backend's `import("jazz-tools/package.json")` into src/index.ts/package.json.
      {
        find: /^jazz-tools\/package\.json$/,
        replacement: resolve(__dirname, "../jazz-tools/package.json"),
      },
      {
        find: "jazz-tools/_dev/inspector-client",
        replacement: resolve(__dirname, "../jazz-tools/src/_dev/inspector-client.ts"),
      },
      {
        find: "jazz-tools/backend",
        replacement: resolve(__dirname, "../jazz-tools/src/backend/index.ts"),
      },
      {
        find: "jazz-tools/inspect",
        replacement: resolve(__dirname, "../jazz-tools/src/inspect/protocol.ts"),
      },
      {
        find: "jazz-tools/react",
        replacement: resolve(__dirname, "../jazz-tools/src/react/index.ts"),
      },
      {
        find: "jazz-tools/testing",
        replacement: resolve(__dirname, "../jazz-tools/src/testing/index.ts"),
      },
      {
        find: "jazz-tools",
        replacement: resolve(__dirname, "../jazz-tools/src/index.ts"),
      },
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
    include: ["src/**/*.test.{ts,tsx}"],
    setupFiles: ["./src/test/setup.ts"],
  },
});
