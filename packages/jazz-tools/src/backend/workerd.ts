/**
 * `jazz-tools/backend` in a Cloudflare Worker (the `workerd` export
 * condition, which wrangler sets): the same API as under Node, on jazz-wasm
 * instead of jazz-napi, which workerd can't load: its backend build
 * (`jazz-wasm/backend`, which the browser build leaves out), initialised
 * from its statically imported module, which wrangler bundles as a
 * CompiledWasm module.
 * `createJazz` serves its routes in the Worker itself (`jazzWorkerFetch`),
 * with a bound Durable Object core or a remote core; its HTTP stream
 * sessions go to the app's `JazzBackend` object (`jazzBackend`).
 */
import * as wasm from "jazz-wasm/backend";
import { provideBackendNative, type BackendNative } from "./backend-native.js";
import {
  createJazz as createJazzOnEngine,
  createJazzClient as createJazzClientOnEngine,
  type BackendClientSession,
  type CreateJazzOptions,
  type Jazz,
  type JazzClientConfig,
} from "./api.js";

const engine = wasmBackendNative(wasm);
provideBackendNative(engine);

// Keep engine installation reachable when a bundler resolves barrel re-exports directly.
export function createJazz(options: CreateJazzOptions): Jazz {
  provideBackendNative(engine);
  return createJazzOnEngine(options);
}

export function createJazzClient(input: JazzClientConfig): Promise<BackendClientSession> {
  provideBackendNative(engine);
  return createJazzClientOnEngine(input);
}

export * from "./api.js";

// The same encryption names as under Node (index.ts), so an app's backend
// code imports `keyless`, the error classes and `unreadableRows` from
// `jazz-tools/backend` on either host. Except `memoryPrivateStore`: a
// private store holds an app's keys, and a Worker serves encrypted apps
// keylessly (building encryption there refuses with an `EncryptionError`),
// so there is nothing for it to hold. workerd-entry.test.ts checks the two
// lists stay in step.
export {
  keyless,
  type EncryptedColumnName,
  type KeylessApp,
  type KeylessRow,
  type KeylessTypes,
} from "../encryption/keyless-types.js";
export {
  PrivateStoreConflictError,
  PrivateStoreWipedError,
  EncryptionError,
  KeyDeliveryPendingError,
  EncryptionNotDeclaredError,
  EncryptionStoreRequiredError,
  unreadableRows,
} from "../encryption/index.js";
export type {
  Encryption,
  EncryptionReport,
  MergeResolutionMetrics,
  WaitingWrite,
  UnreadableCode,
  UnreadableRow,
  PrivateStore,
  StoredDocument,
} from "../encryption/index.js";

/** jazz-wasm's backend build as a backend's engine. */
function wasmBackendNative(module: typeof wasm): BackendNative {
  const unsupported = (what: string) => () => {
    throw new Error(`${what} is not available in a Cloudflare Worker`);
  };
  return {
    host: "workerd",
    Db: module.WasmDb as unknown as BackendNative["Db"],
    ThinRouter: module.WasmThinRouter as BackendNative["ThinRouter"],
    captureTextAnchor: module.captureTextAnchor as unknown as BackendNative["captureTextAnchor"],
    captureTextRange: module.captureTextRange as unknown as BackendNative["captureTextRange"],
    resolveTextAnchor: module.resolveTextAnchor as unknown as BackendNative["resolveTextAnchor"],
    resolveTextRange: module.resolveTextRange as unknown as BackendNative["resolveTextRange"],
    codegen: {
      loadBackendApp: module.loadBackendApp,
      // Code generation is a build step: `jazz-tools generate`, not a Worker's.
      generate: unsupported("Code generation"),
    },
    importPeer: async (peer) => {
      throw new Error(`${peer} is not available in a Cloudflare Worker`);
    },
  };
}
