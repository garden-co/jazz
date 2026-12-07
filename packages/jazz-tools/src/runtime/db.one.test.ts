import { describe, expect, it, vi } from "vitest";
import { testApp } from "../testing/test-app.js";
import { Db, getDbSubscriptionSource, limitQueryToOne, type DbConfig } from "./db.js";
import { isInspectorLocalQueryOptions } from "../internal/inspector-query.js";
import type { JazzClient, Row } from "./client.js";
import { RuntimeSource, type RuntimeClientContext } from "./runtime-source.js";
import type { WasmSchema } from "../drivers/types.js";
import { ownerPreparation } from "./write-preparation.js";

const app = testApp({ tables: { todos: { columns: { title: "string", done: "boolean" } } } });

const todoRow: Row = {
  id: "todo-1",
  values: [
    { type: "Text", value: "Buy milk" },
    { type: "Boolean", value: false },
  ],
};

type QuerySpy = ReturnType<typeof vi.fn<(queryJson: string, options?: unknown) => Promise<Row[]>>>;

class TestRuntimeSource extends RuntimeSource<DbConfig> {
  constructor(private readonly client: JazzClient) {
    super();
  }

  override createClient(_context: RuntimeClientContext<DbConfig>): JazzClient {
    return this.client;
  }
}

class TestDb extends Db {
  constructor(client: JazzClient, config: DbConfig = { appId: "db-one-limit-test" }) {
    super(config, new TestRuntimeSource(client));
  }

  protected override getClient(_schema: WasmSchema): JazzClient {
    return super.getClient(_schema);
  }
}

function makeClient() {
  const query = vi.fn(async (_queryJson: string, _options?: unknown) => [todoRow]);
  const beginTransaction = vi.fn(() => "00000000000070008000000000000001");
  const client = {
    getSchema: () => new Map(Object.entries(app.wasmSchema)),
    queryInternal: query,
    beginTransaction,
    onMutationError: vi.fn(),
  } as unknown as JazzClient;

  return { client, query, beginTransaction };
}

function firstQueryJson(query: QuerySpy): string {
  const firstCall = query.mock.calls[0];
  expect(firstCall).toBeDefined();
  return firstCall![0] as string;
}

function rootLimit(queryJson: string): number | undefined {
  const parsed = JSON.parse(queryJson) as {
    limit?: unknown;
  };
  const limit = parsed.limit;
  return typeof limit === "number" ? limit : undefined;
}

describe("Db.one", () => {
  it("adds limit 1 before executing a query without a limit", async () => {
    const { client, query } = makeClient();
    const db = new TestDb(client);

    await db.one(app.todos.where({ done: false }));

    expect(rootLimit(firstQueryJson(query))).toBe(1);
  });

  it("narrows explicit limits above one", async () => {
    const { client, query } = makeClient();
    const db = new TestDb(client);

    await db.one(app.todos.limit(10));

    expect(rootLimit(firstQueryJson(query))).toBe(1);
  });

  it("overrides explicit limit 0", async () => {
    const { client, query } = makeClient();
    const db = new TestDb(client);

    await db.one(app.todos.limit(0));

    expect(rootLimit(firstQueryJson(query))).toBe(1);
  });

  it("adds limit 1 before executing an explicit mergeable transaction query", async () => {
    const { client, query, beginTransaction } = makeClient();
    const db = new TestDb(client);
    const tx = db.beginTransaction();

    await tx.one(app.todos.where({ done: false }));

    expect(beginTransaction).toHaveBeenCalledWith("mergeable", undefined, undefined);
    expect(rootLimit(firstQueryJson(query))).toBe(1);
    expect(query.mock.calls[0]?.[1]).toMatchObject({
      openTransactionId: "00000000000070008000000000000001",
    });
  });

  it("preserves the public opening method and reserved ID after owner preparation", async () => {
    const { client, query, beginTransaction } = makeClient();
    const db = new TestDb(client);
    await db.one(app.todos);
    query.mockClear();
    let release!: () => void;
    ownerPreparation(client).run(
      () =>
        new Promise<void>((resolve) => {
          release = resolve;
        }),
    );
    const tx = db.beginTransaction();
    const id = tx.openTransactionId();
    const reading = tx.one(app.todos);
    expect(beginTransaction).not.toHaveBeenCalled();
    release();
    await reading;
    expect(beginTransaction).toHaveBeenCalledExactlyOnceWith("mergeable", undefined, undefined, id);
    expect(query.mock.calls[0]?.[1]).toMatchObject({ openTransactionId: id });
  });

  it("lowers public options before adding transaction-owned read controls", async () => {
    const { client, query } = makeClient();
    const db = new TestDb(client);
    const tx = db.beginTransaction();

    await tx.all(app.todos.where({ done: false }), {
      tier: "local-first",
      // JavaScript callers can supply these despite their absence from the
      // public type. They must not override transaction semantics.
      propagation: "local-only",
      localUpdates: "visible",
      openTransactionId: "forged-open-transaction",
    } as any);

    expect(query.mock.calls[0]?.[1]).toEqual({
      tier: "local-first",
      openTransactionId: "00000000000070008000000000000001",
    });
  });

  it("does not mint Inspector-local reads from attachment-shaped config", async () => {
    const { client, query } = makeClient();
    const ordinary = new TestDb(client);
    expect(getDbSubscriptionSource(ordinary).prepareQueryOptions).toBeUndefined();

    // The host publishes this coordinate before an Inspector asks the worker
    // to attach a peer. It is not itself a local-read authority.
    const hostCoordinateOnly = new TestDb(client, {
      appId: "db-one-host-coordinate-only",
      runtimeSources: { inspectorHostPhysicalDbName: "jazz-host-coordinate" },
    });
    expect(getDbSubscriptionSource(hostCoordinateOnly).prepareQueryOptions).toBeUndefined();

    const forgedAttachment = new TestDb(client, {
      appId: "db-one-inspector-attachment",
      runtimeSources: {
        browserWorkerPort: {} as MessagePort,
        inspectorHostPhysicalDbName: "jazz-inspector-authenticated-context",
      },
    });
    const source = getDbSubscriptionSource(forgedAttachment);
    expect(source.prepareQueryOptions).toBeDefined();
    const cacheOnlyMarker = source.prepareQueryOptions?.({ tier: "remote" });
    expect(isInspectorLocalQueryOptions(cacheOnlyMarker)).toBe(true);

    // A matching port and physical coordinate are not authority. Only the
    // worker's authenticated Inspector control-port receipt enables local
    // reads, and ordinary caller config cannot manufacture that transition.
    await source.all!(app.todos.where({ done: false }), cacheOnlyMarker);
    expect(query.mock.calls[0]?.[1]).toMatchObject({ tier: "remote" });
  });

  it("revokes Inspector-local authority when its worker generation is replaced", async () => {
    const { client, query } = makeClient();
    const db = new TestDb(client, {
      appId: "db-one-inspector-generation",
      runtimeSources: {
        browserWorkerPort: {} as MessagePort,
        inspectorHostPhysicalDbName: "jazz-inspector-authenticated-context",
      },
    });
    const source = getDbSubscriptionSource(db);
    const connectionHost = (
      db as unknown as {
        dbForConnection(): {
          enableAuthenticatedInspectorLocalReads(name: string): void;
          clearAuthenticatedInspectorLocalReads(): void;
        };
      }
    ).dbForConnection();

    connectionHost.enableAuthenticatedInspectorLocalReads("jazz-inspector-authenticated-context");
    await source.all!(app.todos.where({ done: false }));
    expect(query.mock.calls.at(-1)?.[1]).toMatchObject({ tier: "local-only" });

    // Same configured coordinate is not a receipt for a replacement worker.
    connectionHost.clearAuthenticatedInspectorLocalReads();
    await source.all!(app.todos.where({ done: false }));
    expect(query.mock.calls.at(-1)?.[1]).toEqual({});
  });

  it("limitQueryToOne uses builder.limit(1) without JSON round-trip and falls back for minimal mocks", () => {
    const parseSpy = vi.spyOn(JSON, "parse");
    const stringifySpy = vi.spyOn(JSON, "stringify");
    try {
      const limited = limitQueryToOne(app.todos.where({ done: false }));
      expect(parseSpy).not.toHaveBeenCalled();
      expect(stringifySpy).not.toHaveBeenCalled();
      parseSpy.mockRestore();
      stringifySpy.mockRestore();
      expect(JSON.parse(limited._build()).limit).toBe(1);
    } finally {
      parseSpy.mockRestore();
      stringifySpy.mockRestore();
    }

    const minimal = limitQueryToOne({
      _table: "todos",
      _schema: app.wasmSchema,
      _build: () => JSON.stringify({ table: "todos", limit: 9 }),
    } as never);
    expect(JSON.parse(minimal._build()).limit).toBe(1);
  });
});
