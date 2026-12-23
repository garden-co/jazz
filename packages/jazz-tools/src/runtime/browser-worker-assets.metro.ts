/**
 * Expo web takes this module in place of `browser-worker-assets.ts`, through
 * `withJazz` from `jazz-tools/expo/metro`. See that module for the exports.
 *
 * Metro does not follow `new URL(..., import.meta.url)`, and Expo rewrites
 * `new SharedWorker(new URL(...))` into a dedicated Worker. So both assets go
 * through Metro's own graph here, which serves them in development and writes
 * them to an export under content-hashed names:
 * - the worker as a worker chunk, started by URL as a real SharedWorker;
 * - the WASM as an asset (`withJazz` adds `wasm` to `assetExts`).
 *
 * The chunk is the shipped worker. Expo compiles its `import.meta` to a
 * registry that worker chunks do not have, so the worker must not read
 * `import.meta.url` here: the page hands it the WASM URL, and the loader asks
 * for its own module's URL only when it has none.
 */

import { METRO_WORKER_API_ERROR } from "./metro-setup-error.js";

// Metro's module-scoped `require`. `unstable_resolveWorker` is how Expo names
// a worker chunk without constructing the worker.
declare const require: {
  (path: string): unknown;
  unstable_resolveWorker(path: string): string;
};

function pageUrl(path: string): string {
  return new URL(path, location.href).href;
}

/**
 * Expo's `import.meta.url` is the URL of the script that is executing, and is
 * null once that script has finished (SDK 54). A Metro bundle is served from
 * the page's origin, so the page stands in for the module.
 */
export function browserRuntimeModuleUrl(): string {
  return location.href;
}
export function bundledBrowserWorkerUrl(): string {
  // Expo rewrites this exact call at build time (@expo/metro-config's
  // collect-dependencies matches `require.unstable_resolveWorker(...)`), so
  // `require.unstable_resolveWorker` never exists at runtime: never read it
  // except in this call. Undocumented in Expo, so a Metro that no longer
  // rewrites it fails here by name, not with a bare TypeError.
  let worker: string;
  try {
    worker = require.unstable_resolveWorker("../worker/jazz-broker-worker.js");
  } catch {
    throw new Error(METRO_WORKER_API_ERROR);
  }
  return pageUrl(worker);
}

/**
 * A build's binary shipped beside the worker, which is the pair the worker's
 * glue for that build was checked against: the full one, or the plain one
 * without end-to-end encryption. Metro writes both to an export; a page
 * fetches only the one it loads.
 */
export function bundledWasmUrl(variant: "full" | "plain" = "full"): string | null {
  return pageUrl(
    (variant === "plain"
      ? require("../worker/jazz_wasm_plain_bg.wasm")
      : require("../worker/jazz_wasm_bg.wasm")) as string,
  );
}

/** A Metro chunk is a classic script. */
export function bundledBrowserWorkerType(): WorkerType | null {
  return "classic";
}
