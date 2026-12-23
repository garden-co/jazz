import { relative, resolve } from "node:path";
import type { NextConfig } from "next";

// Monorepo CI only: the correctness harness admits sealed jazz-wasm builds
// (the full one and the plain one without end-to-end encryption) and names
// them in JAZZ_CORRECTNESS_WASM_PACKAGE and JAZZ_CORRECTNESS_WASM_PLAIN_PACKAGE.
// Every import of jazz-wasm must load those builds, or the bundle carries two
// different copies.
function sealedWasmAlias(): Record<string, string> {
  const sealed = process.env.JAZZ_CORRECTNESS_WASM_PACKAGE;
  const sealedPlain = process.env.JAZZ_CORRECTNESS_WASM_PLAIN_PACKAGE;
  if (!sealed) return {};
  // Turbopack reads alias targets relative to the project.
  const local = (path: string) => {
    const entry = relative(process.cwd(), path);
    return entry.startsWith(".") ? entry : `./${entry}`;
  };
  return {
    // Before `jazz-wasm`, which would otherwise also rewrite `jazz-wasm/plain`.
    ...(sealedPlain
      ? { "jazz-wasm/plain": local(resolve(sealedPlain, "jazz_wasm_plain.js")) }
      : {}),
    "jazz-wasm": local(resolve(sealed, "jazz_wasm.js")),
  };
}

export default {
  // jazz-napi is a native addon: Node loads it at runtime, the bundler leaves it alone.
  serverExternalPackages: ["jazz-napi"],
  turbopack: { resolveAlias: sealedWasmAlias() },
} satisfies NextConfig;
