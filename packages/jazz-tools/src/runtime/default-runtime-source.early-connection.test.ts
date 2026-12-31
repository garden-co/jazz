// A connection to the browser worker started before the page's runtime
// exists: the client the page then makes adopts it only if it would connect
// with exactly the same request, and otherwise (or never adopted) it is shut
// down, its runtime refused.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { app as plainApp } from "../../tests/typed-app/apps/thin/jazz.generated.js";
import { BrowserPhysicalDatabaseBusyError } from "./browser-physical-database-epoch.js";
import type { DbConfig } from "./db.js";
import type { BrowserWorkerConnectionContext } from "./runtime-source.js";

const { opened } = vi.hoisted(() => ({
  opened: [] as Array<{
    runtime: Promise<unknown>;
    options: unknown;
    fingerprint: string;
    fail: (error: Error) => void;
    shutdown: ReturnType<typeof vi.fn>;
  }>,
}));
vi.mock("./native-runtime/browser-shared-worker-connection.js", async (importOriginal) => ({
  ...(await importOriginal<
    typeof import("./native-runtime/browser-shared-worker-connection.js")
  >()),
  SharedBrowserWorkerConnection: class {
    readonly shutdown = vi.fn(async () => undefined);
    constructor(
      runtime: Promise<unknown>,
      options: unknown,
      fingerprint: string,
      callbacks: { onFailure: (error: Error) => void },
    ) {
      runtime.catch(() => undefined);
      const fail = (error: Error) => callbacks.onFailure(error);
      opened.push({ runtime, options, fingerprint, fail, shutdown: this.shutdown });
    }
  },
}));

beforeEach(() => {
  opened.length = 0;
  vi.stubGlobal("window", {});
  vi.stubGlobal("Worker", class {});
});

afterEach(() => vi.unstubAllGlobals());

// An external issuer's token: its claims give the connection its author.
const claims = btoa(JSON.stringify({ iss: "https://issuer.test", sub: "alice" }));
const config = {
  appId: "early-connection-app",
  accountId: "00000000-0000-4000-8000-00000000a11c",
  accountRegistryAuthority: "https://registry.test",
  jwtToken: `e30.${claims}.sig`,
  serverUrl: "https://server.test",
  driver: { type: "persistent" },
  encryption: { app: plainApp },
} as unknown as DbConfig;

async function earlyConnection() {
  const { DefaultRuntimeSource } = await import("./default-runtime-source.js");
  const { NativeRuntimeAdapter } = await import("./native-runtime/native-runtime-adapter.js");
  const { resolveSchemaSource } = await import("../schema-source.js");
  const { shippedMigrations } = await import("./client-migrations.js");
  const schema = resolveSchemaSource(plainApp);
  const source = new DefaultRuntimeSource();
  const early = source.startBrowserWorkerConnection(config, schema)!;
  expect(early).toBeDefined();
  expect(opened).toHaveLength(1);
  const client = Object.assign(Object.create(NativeRuntimeAdapter.prototype), {
    noteWorkerConnection: () => {},
    // A client of the same build ships the same migrations.
    migrations: shippedMigrations(schema),
  });
  const context = (overrides: Partial<DbConfig> = {}, contextSchema = schema) =>
    ({
      config: { ...config, ...overrides },
      schema: contextSchema,
      client: { getRuntime: () => client },
      onAuthFailure: () => {},
      onAuthRestored: () => {},
      onFailure: () => {},
    }) as unknown as BrowserWorkerConnectionContext<DbConfig>;
  return { early, connection: opened[0]!, client, context, schema };
}

describe("an early browser worker connection", () => {
  it("is adopted by a client that would send the same request, and given its runtime", async () => {
    const { early, connection, client, context } = await earlyConnection();
    const adopted = early.adopt(context());
    expect(adopted).toBeDefined();
    await expect(connection.runtime).resolves.toBe(client);
    // Adopted once: a second client, or a shutdown, leaves it alone.
    expect(early.adopt(context())).toBeUndefined();
    await early.shutdown();
    expect(connection.shutdown).not.toHaveBeenCalled();
  });

  it("is shut down, and its runtime refused, when the client's request differs", async () => {
    const { early, connection, context } = await earlyConnection();
    expect(early.adopt(context({ serverUrl: "https://other-server.test" }))).toBeUndefined();
    await expect(connection.runtime).rejects.toThrow("The early worker connection was not adopted");
    await vi.waitFor(() => expect(connection.shutdown).toHaveBeenCalledOnce());
    // Refused once: a later client that would match connects on its own.
    expect(early.adopt(context())).toBeUndefined();
    expect(opened).toHaveLength(1);
  });

  it("is shut down when the client's schema differs", async () => {
    const { early, connection, context, schema } = await earlyConnection();
    const other = { ...schema, extra_table: { columns: [] } } as typeof schema;
    expect(early.adopt(context({}, other))).toBeUndefined();
    await expect(connection.runtime).rejects.toThrow("not adopted");
    await vi.waitFor(() => expect(connection.shutdown).toHaveBeenCalledOnce());
  });

  it("isn't adopted once another deployment's worker still held the store when it asked", async () => {
    const { early, connection, context } = await earlyConnection();
    connection.fail(new BrowserPhysicalDatabaseBusyError("the store"));
    expect(early.adopt(context())).toBeUndefined();
    await vi.waitFor(() => expect(connection.shutdown).toHaveBeenCalledOnce());
  });

  it("is adopted when it failed for another reason, which its client then reports", async () => {
    const { early, connection, context } = await earlyConnection();
    connection.fail(new Error("incompatible persistent browser configuration"));
    expect(early.adopt(context())).toBeDefined();
    expect(connection.shutdown).not.toHaveBeenCalled();
  });

  it("is shut down, its runtime refused, when it is closed before any client adopts it", async () => {
    const { early, connection, context } = await earlyConnection();
    await early.shutdown();
    expect(connection.shutdown).toHaveBeenCalledOnce();
    await expect(connection.runtime).rejects.toThrow("not adopted");
    expect(early.adopt(context())).toBeUndefined();
  });
});
