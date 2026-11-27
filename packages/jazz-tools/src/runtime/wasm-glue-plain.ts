import type { WasmGlue } from "./wasm-loader.js";

/**
 * The plain build's glue (`jazz-wasm/plain`, without end-to-end encryption).
 * Only the tab's runtime source imports this module: the broker worker loads
 * the full build and does not bundle this glue.
 */
export const plainWasmGlue: WasmGlue = {
  variant: "plain",
  import: () => import("jazz-wasm/plain"),
};
