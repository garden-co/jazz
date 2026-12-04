import type { RuntimeSourcesConfig } from "./context.js";
import type { SchemaSourceInput } from "../schema-source.js";
import { declaresEncryption } from "../encryption/plain-schema.js";
import { resolveRuntimeConfigWasmUrl } from "./runtime-config.js";
import { browserRuntimeModuleUrl } from "./browser-worker-assets.js";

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
   * The runtime derives its binary's URL itself, naming the full build's file:
   * a page served from `file:`, with the binary copied beside it. Elsewhere a
   * bundler resolves each build's URL (Metro names both).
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
 * own binary or worker (`wasmUrl`, `baseUrl`, `wasmSource`, `wasmModule`,
 * `brokerWorkerUrl`: those are the full build's files), runs in Node, or
 * derives its binary's URL itself; otherwise the plain one. A page's broker worker loads the same build
 * ({@link workerRuntimeSourcesFor}).
 */
export function wasmVariantFor(
  config: WasmVariantConfig,
  host: WasmVariantHost = currentWasmVariantHost(),
): WasmVariant {
  if (config.encryption && declaresEncryption(config.encryption.app)) return "full";
  if (namesOwnWasm(config.runtimeSources) || config.runtimeSources?.brokerWorkerUrl) return "full";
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
    resolveRuntimeConfigWasmUrl(browserRuntimeModuleUrl, location.href) !== null;
  return { node, locatesOwnWasm };
}

/**
 * The runtime sources a page hands its broker worker (both the foreground
 * lease and the runtime connection, and a store delete): the app's, naming
 * the plain build when the page loads it. The build is part of the worker
 * realm's name, so the page and its worker load the same build. The schema
 * decides it: a build named in the app's sources (a stale or forwarded
 * `wasmVariant`) is replaced, so an app that declares encryption never hands
 * its worker the plain build.
 */
export function workerRuntimeSourcesFor(
  config: WasmVariantConfig,
  host?: WasmVariantHost,
): RuntimeSourcesConfig | undefined {
  if (wasmVariantFor(config, host) === "plain") {
    return { ...config.runtimeSources, wasmVariant: "plain" };
  }
  if (!config.runtimeSources || !("wasmVariant" in config.runtimeSources)) {
    return config.runtimeSources;
  }
  const { wasmVariant: _forwarded, ...sources } = config.runtimeSources;
  return sources;
}
