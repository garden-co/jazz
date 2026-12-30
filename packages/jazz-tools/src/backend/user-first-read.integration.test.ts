import { afterEach, beforeEach, expect, it } from "vitest";
import { deploy } from "../dev/catalogue.js";
import { startLocalJazzServer, type LocalJazzServerHandle } from "../dev/dev-server.js";
import type { Db } from "../runtime/db.js";
import {
  createTransportControl,
  type TransportControl,
} from "../runtime/testing/transport-control.js";
import { loadTestPermissions, testApp } from "../testing/test-app.js";
import { createJazzContext, type JazzContext } from "./create-jazz-context.js";

// The first `local-first` read of a user a backend acts for: their store
// starts empty, so it waits for the server by default. The transport control
// holds the connection where each test needs it.

const app = testApp({ tables: { entries: { columns: { title: "string" } } } });
const permissions = { tables: { entries: { read: "true", insert: "true" } } };
const secrets = { backendSecret: "backend-secret", adminSecret: "admin-secret" };
const LOCAL = { tier: "local-first" } as const;
const ON_SERVER = ["Already on the server"];

let server: LocalJazzServerHandle;
let transport: TransportControl;
let open: (serverUrl: string, idleMs?: number) => JazzContext;
const contexts: JazzContext[] = [];

const alice = (context: JazzContext) =>
  context.forSession({
    issuer: "https://issuer.example",
    user_id: "alice",
    account_id: "00000000-0000-4000-8000-000000000001",
    claims: {},
    authMode: "external",
  });
const runtimeOf = (db: Db) => (db as any).coreSource.currentRuntime;
const titles = (rows: readonly { title: string }[]) => rows.map((row) => row.title);

beforeEach(async () => {
  server = await startLocalJazzServer(secrets);
  const { bundle } = await deploy({
    appId: server.appId,
    serverUrl: server.url,
    adminSecret: secrets.adminSecret,
    app,
    permissions: { format: 1, ...permissions } as never,
  });
  open = (serverUrl, idleMs) => {
    const context = createJazzContext({
      appId: server.appId,
      app,
      permissions: loadTestPermissions(app as never, permissions as never).permissions,
      driver: { type: "memory" },
      serverUrl,
      backendSecret: secrets.backendSecret,
      bundle,
      env: "test",
      userConnections: { idleMs },
    });
    contexts.push(context);
    return context;
  };
  await open(server.url)
    .asBackend()
    .insert(app.entries, { title: ON_SERVER[0]! })
    .wait({ tier: "global" });
  transport = await createTransportControl(server.url);
});

afterEach(async () => {
  transport.unblock();
  await Promise.all(contexts.splice(0).map((context) => context.shutdown()));
  await transport.stop();
  await server.stop();
});

it("waits for the server's rows, and so does a live read's first callback", async () => {
  transport.block();
  const db = alice(open(transport.url));
  const read = db.all(app.entries, LOCAL);
  const first = new Promise<string[]>((resolve) => {
    db.subscribe(app.entries, (rows) => resolve(titles(rows)), LOCAL);
  });
  transport.unblock();
  expect(titles(await read)).toEqual(ON_SERVER);
  expect(await first).toEqual(ON_SERVER);
});

it("waits again after its connection closed while idle", async () => {
  const db = alice(open(transport.url, 1));
  await db.all(app.entries, LOCAL);
  await expect.poll(() => runtimeOf(db), { timeout: 20_000, interval: 5 }).toBeUndefined();
  transport.block();
  const read = db.all(app.entries, LOCAL);
  transport.unblock();
  expect(titles(await read)).toEqual(ON_SERVER);
});

it("an explicit `firstLoadRemoteWaitMs` wins over the default", async () => {
  transport.block();
  const db = alice(open(transport.url));
  expect(await db.all(app.entries, { ...LOCAL, firstLoadRemoteWaitMs: 0 })).toEqual([]);
  expect(await db.all(app.entries, { ...LOCAL, firstLoadRemoteWaitMs: 1 })).toEqual([]);
  expect(runtimeOf(db).remoteLinkState()).toBe("connecting");
});

it("answers from the user's store once the connection failed, without marking the result", async () => {
  transport.block();
  const db = alice(open(transport.url));
  const read = db.all(app.entries, { ...LOCAL, firstLoadRemoteWaitMs: 600_000 });
  transport.down();
  expect(await read).toEqual([]);
  await expect
    .poll(() => runtimeOf(db).remoteLinkState(), { timeout: 20_000, interval: 5 })
    .toBe("unavailable");
  expect(await db.all(app.entries, LOCAL)).toEqual([]);
});

it("leaves the backend's own reads as they were", async () => {
  transport.block();
  const db = open(transport.url).asBackend();
  expect(await db.all(app.entries, LOCAL)).toEqual([]);
  expect(runtimeOf(db).remoteLinkState()).toBe("connecting");
});
