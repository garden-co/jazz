import { afterEach, expect, it, vi } from "vitest";

// What a bundler says about Jazz's assets: null for bundlers that leave the
// binary to wasm-bindgen (browser-worker-assets.ts), a URL for Metro (its
// .metro.ts), which Expo builds a web app with.
const bundler = vi.hoisted(() => ({ wasmUrl: null as string | null }));
vi.mock("../browser-worker-assets.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../browser-worker-assets.js")>()),
  bundledWasmUrl: () => bundler.wasmUrl,
}));

import type { RuntimeSourcesConfig } from "../context.js";
import {
  deleteBrowserStore,
  SharedBrowserForegroundNodeLease,
  SharedBrowserWorkerConnection,
} from "./browser-shared-worker-connection.js";

// A broker worker loads one WASM asset for life. It refuses a request that
// names another one, or the same one in another way: every request to a
// store's worker has to name the same realm and the same sources.

type Request = {
  type: string;
  attemptId?: string;
  wasmPrefetch?: { runtimeSources?: RuntimeSourcesConfig };
  options?: { runtimeSources?: RuntimeSourcesConfig };
  runtimeSources?: RuntimeSourcesConfig;
};

const originalLocation = globalThis.location;
afterEach(() => {
  bundler.wasmUrl = null;
  vi.unstubAllGlobals();
  (globalThis as Record<string, unknown>).location = originalLocation;
});

/** Every worker started, and what was sent to it. The worker answers as an idle one does. */
function stubSharedWorker() {
  const started: Array<{ url: string; realm: string; sent: Request[] }> = [];
  vi.stubGlobal(
    "SharedWorker",
    class {
      readonly port: object;
      constructor(url: URL | string, options: WorkerOptions) {
        const sent: Request[] = [];
        // A delete renews the store's generation, which the name ends with.
        const realm = options.name!.replace(/:generation-.*$/, "");
        started.push({ url: String(url), realm, sent });
        const listeners = new Set<(event: MessageEvent) => void>();
        const answer = (data: object) =>
          queueMicrotask(() => {
            for (const listener of listeners) listener({ data } as MessageEvent);
          });
        this.port = {
          start() {},
          close() {},
          addEventListener: (type: string, listener: (event: MessageEvent) => void) => {
            if (type === "message") listeners.add(listener);
          },
          removeEventListener: (_type: string, listener: (event: MessageEvent) => void) =>
            listeners.delete(listener),
          postMessage(message: Request) {
            sent.push(message);
            if (message.type === "probe-foreground-node-lease-worker")
              answer({
                type: "foreground-node-lease-worker-alive",
                attemptId: message.attemptId,
              });
            if (message.type === "acquire-foreground-node-lease")
              answer({
                type: "foreground-node-lease-ready",
                leaseId: "00000000-0000-4000-8000-000000000001",
                node: new Uint8Array(16),
                confirmedTxTime: "0",
              });
            if (message.type === "delete-store")
              answer({ type: "delete-store-result", outcome: "deleted" });
          },
        };
      }
    },
  );
  return started;
}

const bytes = new Uint8Array([0, 97, 115, 109]);
const ownBinary = "https://app.test/engine/jazz_wasm_bg.wasm?jazz-runtime-version=1";
const metroBinary = "https://app.test/assets/jazz_wasm_bg.1f2e.wasm";

it.each<{
  name: string;
  sources?: RuntimeSourcesConfig;
  bundled?: string;
  wasmUrl?: string;
}>([
  { name: "Jazz's own assets" },
  {
    name: "a relative baseUrl",
    sources: { baseUrl: "/engine/", wasmVersion: "1" },
    wasmUrl: ownBinary,
  },
  {
    name: "a relative wasmUrl",
    sources: { wasmUrl: "/engine/jazz_wasm_bg.wasm", wasmVersion: "1" },
    wasmUrl: ownBinary,
  },
  {
    name: "an own worker",
    sources: { brokerWorkerUrl: "/engine/worker.js", wasmVersion: "1" },
  },
  { name: "a binary in memory", sources: { wasmSource: bytes } },
  { name: "the binary Metro names", bundled: metroBinary, wasmUrl: metroBinary },
  {
    name: "the binary Metro names for the plain build",
    sources: { wasmVariant: "plain" },
    bundled: metroBinary,
    wasmUrl: metroBinary,
  },
])("names the same worker and sources to open and to delete a store: $name", async (assets) => {
  bundler.wasmUrl = assets.bundled ?? null;
  (globalThis as Record<string, unknown>).location = { href: "https://app.test/notes/" };
  const started = stubSharedWorker();
  const root = { dbName: "store", storageOwner: "owner", runtimeSources: assets.sources };

  await SharedBrowserForegroundNodeLease.acquire(root);
  const connection = new SharedBrowserWorkerConnection(
    {} as never,
    {
      ...root,
      schema: {},
      author: new Uint8Array(16),
      initialSyncFlushEvery: 1,
      appId: "app",
      authSessionKey: "scope",
      authJson: "{}",
      sessionClaims: {},
    },
    "fingerprint",
    {
      onAuthFailure: vi.fn(),
      onAuthRestored: vi.fn(),
      onExplicitOfflineChange: vi.fn(),
      onFailure: vi.fn(),
      onStorageReset: vi.fn(),
      onStorageInvalidated: vi.fn(),
    },
  );
  await vi.waitFor(() => expect(started).toHaveLength(2));
  expect(await deleteBrowserStore(assets.sources, "store")).toBe("deleted");

  const [lease, runtime, deletion] = started;
  expect(new Set(started.map(({ url }) => url)).size).toBe(1);
  expect(new Set(started.map(({ realm }) => realm)).size).toBe(1);
  const connected = runtime!.sent.find(({ type }) => type === "connect-runtime")!;
  const sources = connected.options!.runtimeSources;
  expect(deletion!.sent).toEqual([
    { type: "delete-store", dbName: "store", ...(sources ? { runtimeSources: sources } : {}) },
  ]);
  expect(sources?.wasmUrl).toBe(assets.wasmUrl);
  // The lease has the worker load its binary early, unless that is in memory.
  if (!assets.sources?.wasmSource)
    expect(lease!.sent[0]!.wasmPrefetch).toEqual({ runtimeSources: sources });
  void connection.shutdown().catch(() => {});
});
