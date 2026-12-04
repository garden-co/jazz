// The tab's runtime source loads the build the schema calls for: the plain
// one for an app that declares no encryption, the full one otherwise.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { app as encryptedApp } from "../../tests/fixtures/encrypted/jazz.generated.js";
import { app as plainApp } from "../../tests/typed-app/apps/thin/jazz.generated.js";
import type { DbConfig } from "./db.js";
import type { DefaultRuntimeSource } from "./default-runtime-source.js";

const { loadWasmModule, acquireLease, openConnection, deleteBrowserStore } = vi.hoisted(() => ({
  loadWasmModule: vi.fn(),
  acquireLease: vi.fn(),
  openConnection: vi.fn(),
  deleteBrowserStore: vi.fn(),
}));
vi.mock("./wasm-loader.js", () => ({ loadWasmModule }));
// What the page hands its broker worker: the foreground lease, the runtime
// connection with its fingerprint, and a store delete.
vi.mock("./native-runtime/browser-shared-worker-connection.js", async (importOriginal) => ({
  ...(await importOriginal<
    typeof import("./native-runtime/browser-shared-worker-connection.js")
  >()),
  SharedBrowserForegroundNodeLease: { acquire: acquireLease },
  SharedBrowserWorkerConnection: class {
    constructor(_runtime: unknown, options: unknown, fingerprint: string) {
      openConnection(options, fingerprint);
    }
  },
  deleteBrowserStore,
}));

beforeEach(() => {
  loadWasmModule.mockReset().mockResolvedValue({});
  acquireLease.mockReset().mockResolvedValue({});
  openConnection.mockReset();
  deleteBrowserStore.mockReset().mockResolvedValue("deleted");
  // A browser page whose bundler resolves the glue's own binary URL.
  vi.stubGlobal("process", { ...process, versions: {} });
});

afterEach(() => vi.unstubAllGlobals());

async function loadedVariant(config: Partial<DbConfig>) {
  const { DefaultRuntimeSource } = await import("./default-runtime-source.js");
  await new DefaultRuntimeSource()
    .load({ appId: "variant-app", accountId: "alice", ...config } as DbConfig)
    .catch(() => {
      // The stub module has no encryption runtime; only the load matters here.
    });
  expect(loadWasmModule).toHaveBeenCalledTimes(1);
  return loadWasmModule.mock.calls[0]![1];
}

describe("DefaultRuntimeSource picks the WASM build", () => {
  it("loads the plain build for an app that declares no encryption", async () => {
    expect(await loadedVariant({ encryption: { app: plainApp } as DbConfig["encryption"] })).toBe(
      "plain",
    );
  });

  it("loads the full build for an app that declares encryption", async () => {
    expect(
      await loadedVariant({ encryption: { app: encryptedApp } as DbConfig["encryption"] }),
    ).toBe("full");
  });

  it("loads the full build for an app that names its own binary", async () => {
    expect(
      await loadedVariant({
        encryption: { app: plainApp } as DbConfig["encryption"],
        runtimeSources: { baseUrl: "/assets/" },
      }),
    ).toBe("full");
  });
});

/**
 * The build the page loads, the build its broker worker loads (the worker reads
 * `wasmVariant` from the sources it is handed: jazz-broker-worker-core.ts), and
 * the worker realm it names.
 */
async function pageAndWorker(config: Partial<DbConfig>) {
  const { createBrowserSharedWorkerBaseName } =
    await import("./native-runtime/browser-shared-worker-connection.js");
  const { DefaultRuntimeSource } = await import("./default-runtime-source.js");
  vi.stubGlobal("window", {});
  vi.stubGlobal("Worker", class {});
  const full = {
    appId: "variant-app",
    accountId: "00000000-0000-4000-8000-00000000a11c",
    accountRegistryAuthority: "https://registry.test",
    ...config,
  } as DbConfig;
  const source = new DefaultRuntimeSource();
  await source.load(full).catch(() => {
    // The stub module has no encryption runtime; only the load matters here.
  });
  await source.acquireBrowserForegroundNodeLease(full);
  expect(loadWasmModule).toHaveBeenCalledTimes(1);
  expect(acquireLease).toHaveBeenCalledTimes(1);
  const workerSources = acquireLease.mock.calls[0]![0].runtimeSources;
  return {
    page: loadWasmModule.mock.calls[0]![1],
    worker: workerSources?.wasmVariant === "plain" ? "plain" : "full",
    realm: createBrowserSharedWorkerBaseName(workerSources, "app-db"),
    realmOf: (sources: DbConfig["runtimeSources"]) =>
      createBrowserSharedWorkerBaseName(sources, "app-db"),
    source,
    config: full,
  };
}

/**
 * The build each other channel names to the worker: the runtime connection's
 * sources, the build in its fingerprint, and the sources of a store delete.
 */
async function otherWorkerChannels(source: DefaultRuntimeSource, config: DbConfig) {
  const { NativeRuntimeAdapter } = await import("./native-runtime/native-runtime-adapter.js");
  const { deleteLocalFirstStore } = await import("./delete-local-first-store.js");
  const runtime = Object.assign(Object.create(NativeRuntimeAdapter.prototype), {
    noteWorkerConnection: () => {},
    migrations: undefined,
  });
  // An external issuer's token: its claims give the connection its author.
  const claims = btoa(JSON.stringify({ iss: "https://issuer.test", sub: "alice" }));
  source.createBrowserWorkerConnection({
    config: { ...config, jwtToken: `e30.${claims}.sig` },
    schema: {},
    client: { getRuntime: () => runtime },
    onFailure: () => {},
  } as unknown as Parameters<DefaultRuntimeSource["createBrowserWorkerConnection"]>[0]);
  expect(openConnection).toHaveBeenCalledTimes(1);
  const [options, fingerprint] = openConnection.mock.calls[0]!;
  const scope = JSON.parse(JSON.parse(fingerprint).workerAssetScope);
  await deleteLocalFirstStore(config as Parameters<typeof deleteLocalFirstStore>[0]);
  expect(deleteBrowserStore).toHaveBeenCalledTimes(1);
  const variantOf = (sources: DbConfig["runtimeSources"]) =>
    sources?.wasmVariant === "plain" ? "plain" : "full";
  return {
    connection: variantOf(options.runtimeSources),
    fingerprint: scope.wasmVariant === "plain" ? "plain" : "full",
    delete: variantOf(deleteBrowserStore.mock.calls[0]![0]),
  };
}

describe("every channel to the broker worker names the page's build", () => {
  for (const [name, app, build] of [
    ["a plain app", plainApp, "plain"],
    ["an app that declares encryption", encryptedApp, "full"],
  ] as const)
    it(`hands the worker the ${build} build for ${name}`, async () => {
      const { page, worker, source, config } = await pageAndWorker({
        encryption: { app } as DbConfig["encryption"],
      });
      expect(page).toBe(build);
      expect(worker).toBe(build);
      expect(await otherWorkerChannels(source, config)).toEqual({
        connection: build,
        fingerprint: build,
        delete: build,
      });
    });
});

describe("the schema, not a forwarded build hint, picks the page's and the worker's build", () => {
  it("opens an app that declares encryption on the full build in page and worker, despite a stale plain hint", async () => {
    const { page, worker, realm, realmOf } = await pageAndWorker({
      encryption: { app: encryptedApp } as DbConfig["encryption"],
      runtimeSources: { wasmVariant: "plain" },
    });
    expect(page).toBe("full");
    expect(worker).toBe("full");
    // The full build's realm, not the plain one, whose worker refuses a keyless open.
    expect(realm).toBe(realmOf(undefined));
    expect(realm).not.toBe(realmOf({ wasmVariant: "plain" }));
  });

  it("keeps a plain app on the plain build in page and worker, despite a stale full hint", async () => {
    const { page, worker, realm, realmOf } = await pageAndWorker({
      encryption: { app: plainApp } as DbConfig["encryption"],
      // Not a value Jazz writes; a hand-built or older config could carry it.
      runtimeSources: { wasmVariant: "full" as unknown as "plain" },
    });
    expect(page).toBe("plain");
    expect(worker).toBe("plain");
    expect(realm).toBe(realmOf({ wasmVariant: "plain" }));
  });
});
