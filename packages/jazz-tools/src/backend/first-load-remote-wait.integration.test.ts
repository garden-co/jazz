import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { deploy } from "../dev/catalogue.js";
import { startLocalJazzServer, type LocalJazzServerHandle } from "../dev/dev-server.js";
import {
  createTransportControl,
  type TransportControl,
} from "../runtime/testing/transport-control.js";
import type { Db } from "../runtime/db.js";
import { loadTestPermissions, testApp } from "../testing/test-app.js";
import { createJazzContext, type JazzContext } from "./create-jazz-context.js";

// A backend that has just started: its store is empty, and its link to the
// core is still being made. The transport control holds that link where each
// test needs it, so nothing here depends on how fast a connection is.

const app = testApp({ tables: { entries: { columns: { title: "string" } } } });
const permissions = { tables: { entries: { read: "true", insert: "true" } } };
const secrets = { backendSecret: "backend-secret", adminSecret: "admin-secret" };
/** Longer than any test may run: a read that ends was not ended by its wait. */
const WAIT = { tier: "local-first", firstLoadRemoteWaitMs: 600_000 } as const;

let server: LocalJazzServerHandle;
let transport: TransportControl;
let open: (serverUrl: string) => Db;
const contexts: JazzContext[] = [];

/** The backend runtime behind `db`, and what it tells its store about the link. */
function linkOf(db: Db) {
  const runtime = (db as any).coreSource.currentRuntime;
  return {
    runtime,
    state: () => runtime.remoteLinkState() as string,
    told: vi.spyOn(runtime.db, "setUpstreamConnecting"),
  };
}

beforeEach(async () => {
  server = await startLocalJazzServer(secrets);
  const { bundle } = await deploy({
    appId: server.appId,
    serverUrl: server.url,
    adminSecret: secrets.adminSecret,
    app,
    permissions: { format: 1, ...permissions } as never,
  });
  open = (serverUrl) => {
    const context = createJazzContext({
      appId: server.appId,
      app,
      permissions: loadTestPermissions(app as never, permissions as never).permissions,
      driver: { type: "memory" },
      serverUrl,
      backendSecret: secrets.backendSecret,
      bundle,
      env: "test",
    });
    contexts.push(context);
    return context.asBackend();
  };
  await open(server.url)
    .insert(app.entries, { title: "Already on the server" })
    .wait({ tier: "global" });
  transport = await createTransportControl(server.url);
});

afterEach(async () => {
  transport.unblock();
  await Promise.all(contexts.splice(0).map((context) => context.shutdown()));
  await transport.stop();
  await server.stop();
});

it("waits for the server's rows while the backend is still connecting", async () => {
  transport.block();
  const db = open(transport.url);
  expect(linkOf(db).state()).toBe("connecting");
  const read = db.all(app.entries, WAIT);
  transport.unblock();
  expect((await read).map((row) => row.title)).toEqual(["Already on the server"]);
}, 30_000);

it("gives a live read the server's rows as its first callback", async () => {
  transport.block();
  const db = open(transport.url);
  const deliveries: string[][] = [];
  const first = new Promise<void>((resolve) => {
    db.subscribe(
      app.entries,
      (rows) => {
        deliveries.push(rows.map((row) => row.title));
        resolve();
      },
      WAIT,
    );
  });
  transport.unblock();
  await first;
  expect(deliveries[0]).toEqual(["Already on the server"]);
}, 30_000);

it("answers locally when the connection fails during the wait", async () => {
  transport.block();
  const db = open(transport.url);
  const link = linkOf(db);
  const read = db.all(app.entries, WAIT);
  const opening = new Promise<unknown[]>((resolve) => {
    db.subscribe(app.entries, (rows) => resolve([...rows]), WAIT);
  });
  transport.down();
  expect(await read).toEqual([]);
  expect(await opening).toEqual([]);
  // Told that the attempt failed, not left to outlast the attempt's window.
  expect(link.told.mock.calls[0]).toEqual([false]);
}, 30_000);

it("does not wait once the server is known to be unreachable", async () => {
  transport.down();
  const db = open(transport.url);
  const link = linkOf(db);
  await expect.poll(() => link.told.mock.calls.length, { timeout: 20_000 }).toBeGreaterThan(0);
  await expect.poll(link.state, { timeout: 20_000, interval: 5 }).toBe("unavailable");
  expect(await db.all(app.entries, WAIT)).toEqual([]);
}, 30_000);

it("opens a subscription on its own when the connection fails during the wait", async () => {
  transport.block();
  const db = open(transport.url);
  const link = linkOf(db);
  const deliveries: unknown[][] = [];
  db.subscribe(app.entries, (rows) => deliveries.push([...rows]), WAIT);
  transport.down();
  await expect.poll(() => link.told.mock.calls.length, { timeout: 20_000 }).toBeGreaterThan(0);
  // Well inside the 5 s after which the attempt would no longer hold it.
  await expect.poll(() => deliveries, { timeout: 2_000 }).toEqual([[]]);
}, 30_000);

it("gives a second connect a wait of its own", async () => {
  transport.block();
  const db = open(transport.url);
  const link = linkOf(db);
  link.runtime.connect(link.runtime.serverEndpointUrl, link.runtime.serverAuthJson);
  expect(link.state()).toBe("connecting");
  expect(link.told.mock.calls).toEqual([[true]]);
}, 30_000);

it("waits for the new link when the credential changes while the old one is admitted", async () => {
  const db = open(transport.url);
  const { runtime, state } = linkOf(db);
  const connectUpstream = runtime.connectNegotiatedUpstream.bind(runtime);
  let begun!: () => void;
  const admission = new Promise<void>((resolve) => (begun = resolve));
  let proceed!: () => void;
  const held = new Promise<void>((resolve) => (proceed = resolve));
  // The store takes the first link only after the credential has changed.
  vi.spyOn(runtime, "connectNegotiatedUpstream").mockImplementationOnce(async (negotiation) => {
    begun();
    await held;
    return await connectUpstream(negotiation);
  });
  await admission;
  transport.block();
  await runtime.updateAuth(runtime.serverAuthJson);
  proceed();
  await runtime.serverReplacementRetirement;
  expect(state()).toBe("connecting");
  const read = db.all(app.entries, WAIT);
  transport.unblock();
  expect((await read).map((row) => row.title)).toEqual(["Already on the server"]);
}, 30_000);
