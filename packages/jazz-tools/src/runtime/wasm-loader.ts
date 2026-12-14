import type { RuntimeSourcesConfig } from "./context.js";
import {
  resolveRuntimeConfigSyncInitInput,
  resolveRuntimeConfigWasmUrl,
} from "./runtime-config.js";
import { assertNativeArtifactCompatibility } from "./native-artifact-compatibility.js";
import { installJsonSchemaValidator } from "./json-schema-validator.js";
import { browserRuntimeModuleUrl, bundledWasmUrl } from "./browser-worker-assets.js";
import { isMetroBundle, METRO_SETUP_ERROR } from "./metro-setup-error.js";
import type { WasmVariant } from "./wasm-variant.js";

/** WASM-only loader, deliberately outside the shared client implementation. */
export type WasmModule = typeof import("jazz-wasm");
export type { WasmVariant } from "./wasm-variant.js";

/** Each build's binary in its package, and the sealed package a correctness run admits. */
const nodePackagedWasm = {
  full: {
    path: "pkg/jazz_wasm_bg.wasm",
    file: "jazz_wasm_bg.wasm",
    sealedEnv: "JAZZ_CORRECTNESS_WASM_PACKAGE",
    label: "WASM package",
  },
  plain: {
    path: "plain/pkg/jazz_wasm_plain_bg.wasm",
    file: "jazz_wasm_plain_bg.wasm",
    sealedEnv: "JAZZ_CORRECTNESS_WASM_PLAIN_PACKAGE",
    label: "plain WASM package",
  },
} as const;

/**
 * Each build's wasm-bindgen glue. Two literal imports, so bundlers see both
 * and ship each binary beside its glue; a page fetches only the one it loads.
 */
function importWasmGlue(variant: WasmVariant): Promise<unknown> {
  return variant === "plain" ? import("jazz-wasm/plain") : import("jazz-wasm");
}

/**
 * The sealed package a correctness run admits for `variant`, if any. A sealed
 * run without one fails here, never falling back to another binary.
 */
function admittedSealedWasmPackage(variant: WasmVariant): string | undefined {
  const packaged = nodePackagedWasm[variant];
  // A bundler's `process` shim can claim a Node version and have no `env`.
  const sealedWasmPackage = process.env?.[packaged.sealedEnv];
  if (process.env?.JAZZ_CORRECTNESS_ARTIFACT_RUN === "1" && !sealedWasmPackage)
    throw new Error(`sealed correctness consumer is missing its admitted ${packaged.label}`);
  return sealedWasmPackage;
}

async function tryLoadNodePackagedWasmBinary(
  variant: WasmVariant,
  sealedWasmPackage: string | undefined,
): Promise<Uint8Array | null> {
  const moduleBuiltin = process.getBuiltinModule?.("module");
  const fsBuiltin = process.getBuiltinModule?.("fs");
  const pathBuiltin = process.getBuiltinModule?.("path");

  if (!moduleBuiltin || !fsBuiltin || !pathBuiltin) return null;

  const { createRequire } = moduleBuiltin;
  const { existsSync, readFileSync } = fsBuiltin;
  const { dirname, resolve } = pathBuiltin;

  const packaged = nodePackagedWasm[variant];
  if (sealedWasmPackage) {
    const wasmPath = resolve(sealedWasmPackage, packaged.file);
    return existsSync(wasmPath) ? readFileSync(wasmPath) : null;
  }

  const require = createRequire(import.meta.url);
  const packageJsonPath = require.resolve("jazz-wasm/package.json");
  const wasmPath = resolve(dirname(packageJsonPath), packaged.path);
  return existsSync(wasmPath) ? readFileSync(wasmPath) : null;
}

let wasmInitializationTail: Promise<void> = Promise.resolve();
/** The URL each build's glue was last initialized from. */
const initializedWasmUrls = new Map<WasmVariant, string>();

/**
 * Load and initialize the browser/Node WASM runtime: the full build, or the
 * plain one without end-to-end encryption (`wasmVariantFor` picks; a broker
 * worker loads the one its sources name).
 */
export function loadWasmModule(
  runtime?: RuntimeSourcesConfig,
  variant: WasmVariant = runtime?.wasmVariant === "plain" ? "plain" : "full",
): Promise<WasmModule> {
  const initialization = wasmInitializationTail.then(() => initializeWasmModule(runtime, variant));
  wasmInitializationTail = initialization.then(
    () => undefined,
    () => undefined,
  );
  return initialization;
}

async function initializeWasmModule(
  runtime: RuntimeSourcesConfig | undefined,
  variant: WasmVariant,
): Promise<WasmModule> {
  // The binary an app names is the full build's: plain glue would instantiate
  // it against the wrong imports. (A `wasmUrl` reaching a plain load is the
  // bundler's URL for the plain binary, which a page hands its worker.)
  if (variant === "plain" && (runtime?.wasmModule || runtime?.wasmSource || runtime?.baseUrl))
    throw new Error(
      "The plain WASM build cannot load a binary the app names (baseUrl, wasmSource or wasmModule); those load the full build",
    );
  const wasmModule: any = await importWasmGlue(variant);
  const syncInitInput = resolveRuntimeConfigSyncInitInput(runtime);
  if (syncInitInput) {
    wasmModule.initSync(syncInitInput);
    return readyWasmModule(wasmModule, variant);
  }

  let nodeInitDone = false;
  if (typeof process !== "undefined" && process.versions?.node) {
    // Outside the catch below: a sealed run loads its admitted package or fails.
    const sealedWasmPackage = admittedSealedWasmPackage(variant);
    let wasmBinary: Uint8Array | null = null;
    try {
      wasmBinary = await tryLoadNodePackagedWasmBinary(variant, sealedWasmPackage);
    } catch (error) {
      if (sealedWasmPackage) throw error;
      // Node builtins can be polyfilled but unavailable in browser-like hosts.
    }
    if (sealedWasmPackage && !wasmBinary) {
      const { label, file } = nodePackagedWasm[variant];
      throw new Error(
        `sealed correctness consumer cannot read ${file} from its admitted ${label} (${sealedWasmPackage})`,
      );
    }
    if (wasmBinary) {
      wasmModule.initSync({ module: wasmBinary });
      nodeInitDone = true;
    }
  }
  if (!nodeInitDone && typeof wasmModule.default === "function") {
    // A bundler that does not follow wasm-bindgen's own reference to the
    // binary (Metro) names its URL for it instead.
    const wasmUrl =
      typeof location !== "undefined" ? browserWasmUrl(runtime, variant, location.href) : null;
    if (wasmUrl) await initializeWasmFromUrl(wasmModule, wasmUrl, variant);
    else if (typeof location !== "undefined" && isMetroBundle()) throw new Error(METRO_SETUP_ERROR);
    // wasm-bindgen downloads the binary the bundler resolved, and downloads
    // again on a second call after a failed one.
    else await retryOnceAfterNetworkError(() => wasmModule.default());
  }

  return readyWasmModule(wasmModule, variant);
}

/**
 * The URL a browser loads `variant`'s binary from when the glue's own URL is
 * not followed: the one the app or page names, one derived for a page served
 * from `file:` (the full build's file: such hosts get the full build), or the
 * bundler's (Metro). Null lets wasm-bindgen use the bundler-resolved URL.
 */
function browserWasmUrl(
  runtime: RuntimeSourcesConfig | undefined,
  variant: WasmVariant,
  locationHref: string,
): string | null {
  const resolved = resolveRuntimeConfigWasmUrl(browserRuntimeModuleUrl, locationHref, runtime);
  if (variant === "full" || runtime?.wasmUrl) return resolved ?? bundledWasmUrl(variant);
  if (resolved)
    throw new Error(
      `The plain WASM build cannot load ${resolved}: this host ships only the full build's binary`,
    );
  return bundledWasmUrl("plain");
}

function readyWasmModule(wasmModule: any, variant: WasmVariant): WasmModule {
  assertNativeArtifactCompatibility(wasmModule, variant === "plain" ? "plain WASM" : "WASM", [
    "initSync",
    "WasmDb",
    "setJsonSchemaValidator",
  ]);
  installJsonSchemaValidator(wasmModule);
  return wasmModule;
}

async function initializeWasmFromUrl(
  wasmModule: any,
  wasmUrl: string,
  variant: WasmVariant,
): Promise<void> {
  // The initialization tail serializes callers within this realm. Reuse a
  // successful URL load across account-manager and database initialization.
  if (initializedWasmUrls.get(variant) === wasmUrl) return;

  const compiled = await retryOnceAfterNetworkError(() => downloadWasm(wasmUrl));
  await wasmModule.default({ module_or_path: compiled });
  initializedWasmUrls.set(variant, wasmUrl);
}

/**
 * Run a browser WASM download, and once more if it fails with a network error.
 *
 * A page and its broker worker download the same binary at once, in different
 * realms. Chromium may fail one of two such downloads, with a network error,
 * when the response is too large for its HTTP cache entry (an Incognito
 * window's or an automated browser's in-memory cache holds at most about 6 MB
 * per entry). By the time that error arrives the other download has its own
 * copy, so one fresh attempt loads the binary. Only network errors (a
 * TypeError from fetch or from reading the body) are retried; HTTP errors and
 * non-WebAssembly bodies fail as before.
 */
async function retryOnceAfterNetworkError<T>(download: () => Promise<T>): Promise<T> {
  try {
    return await download();
  } catch (error) {
    if (!(error instanceof TypeError)) throw error;
    return await download();
  }
}

/** Download `wasmUrl` and compile it while it streams, or return its validated bytes. */
async function downloadWasm(wasmUrl: string): Promise<WebAssembly.Module | Uint8Array> {
  const response = await fetch(wasmUrl);
  if (!response.ok) {
    throw new Error(
      `WASM asset request failed (${response.status} ${response.statusText}) for ${wasmUrl}`,
    );
  }
  const contentType = response.headers.get("content-type");
  if (canCompileStreaming(contentType)) {
    // Compile while the body downloads. compileStreaming requires the exact
    // application/wasm content type; any other response takes the buffered
    // path below, which also validates the magic bytes.
    try {
      return await WebAssembly.compileStreaming(response);
    } catch (error) {
      if (error instanceof WebAssembly.CompileError) {
        throw new Error(
          `WASM asset response is not a WebAssembly binary for ${wasmUrl} (${contentType}): ${error.message}`,
        );
      }
      throw error;
    }
  }
  const bytes = new Uint8Array(await response.arrayBuffer());
  if (
    bytes.length < 4 ||
    bytes[0] !== 0x00 ||
    bytes[1] !== 0x61 ||
    bytes[2] !== 0x73 ||
    bytes[3] !== 0x6d
  ) {
    throw new Error(
      `WASM asset response is not a WebAssembly binary for ${wasmUrl} (${contentType ?? "unknown content type"})`,
    );
  }
  return bytes;
}

function canCompileStreaming(contentType: string | null): boolean {
  if (typeof WebAssembly.compileStreaming !== "function") return false;
  // compileStreaming rejects anything but exactly application/wasm (engines
  // differ on case, and parameters are never accepted), so only that exact
  // type streams; everything else is buffered and validated.
  return contentType?.trim() === "application/wasm";
}
