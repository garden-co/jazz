import type { RuntimeSourcesConfig } from "./context.js";
import type { SchemaSourceInput } from "../schema-source.js";
import { declaresEncryption } from "../encryption/plain-schema.js";
import { resolveRuntimeConfigWasmUrl } from "./runtime-config.js";
import { browserRuntimeModuleUrl, bundledWasmUrl } from "./browser-worker-assets.js";

/**
 * Which jazz-wasm build a runtime loads. `full` holds the end-to-end
 * encryption runtime; `plain` (`jazz-wasm/plain`) leaves it out and is about
 * a quarter smaller. Both open the same stores.
 */
export type WasmVariant = "full" | "plain";

/** Where the runtime runs, as far as the choice of build goes. */
export interface WasmVariantHost {
  /** Node, where download size does not matter and suites cover the full build. */
  node: boolean;
  /**
   * The runtime finds its binary itself, at a URL that names the full build's
   * file (a page served from `file:`, or Metro, which ships only the binary
   * beside the worker). Elsewhere the bundler resolves the glue's own URL.
   */
  locatesOwnWasm: boolean;
}

/** The facts of the app the choice reads, as `createDb` passes them. */
export interface WasmVariantConfig {
  encryption?: { app: SchemaSourceInput };
  runtimeSources?: RuntimeSourcesConfig;
}

/**
 * The build to load: the full one when the app declares encryption, names its
 * own binary (`wasmUrl`, `baseUrl`, `wasmSource`, `wasmModule`: those are the
 * full build's file), runs in Node, or finds its binary itself; otherwise the
 * plain one.
 */
export function wasmVariantFor(
  config: WasmVariantConfig,
  host: WasmVariantHost = currentWasmVariantHost(),
): WasmVariant {
  if (config.encryption && declaresEncryption(config.encryption.app)) return "full";
  if (namesOwnWasm(config.runtimeSources)) return "full";
  if (host.node || host.locatesOwnWasm) return "full";
  return "plain";
}

export function namesOwnWasm(runtime: RuntimeSourcesConfig | undefined): boolean {
  return Boolean(
    runtime?.wasmModule || runtime?.wasmSource || runtime?.wasmUrl || runtime?.baseUrl,
  );
}

export function currentWasmVariantHost(): WasmVariantHost {
  const node = typeof process !== "undefined" && Boolean(process.versions?.node);
  const locatesOwnWasm =
    typeof location !== "undefined" &&
    (resolveRuntimeConfigWasmUrl(browserRuntimeModuleUrl, location.href) ?? bundledWasmUrl()) !==
      null;
  return { node, locatesOwnWasm };
}
