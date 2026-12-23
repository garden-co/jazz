import { afterEach, expect, it } from "vitest";
import type { SyncStatus } from "../runtime/sync-status.js";
import { testApp } from "../testing/index.js";
import { createJazz, memory } from "./index.js";

// Every `Db` of a backend client shares that client's runtime, which reports
// the link and the uploads the server hasn't answered yet:
//
//   client.db ───────────┐
//                        ├──► the client's runtime ──► core
//   client.forUser(…) ───┘

const app = testApp({ tables: { notes: { columns: { title: "string" } } } });
const permissions = { format: 1, tables: { notes: { read: "true", insert: "true" } } };

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  while (cleanups.length) await cleanups.pop()!();
});

async function open() {
  const jazz = await createJazz({
    app,
    permissions,
    store: memory(),
    authenticate: () => null,
  } as Parameters<typeof createJazz>[0]).ready();
  cleanups.push(() => jazz.close());
  const client = await jazz.createClient();
  await client.db.insert(app.notes, { title: "first" }).wait({ tier: "global" });
  return { jazz, client, db: client.db };
}

it("a backend's sync status follows its connection and its unsent writes", async () => {
  const { db } = await open();
  await expect
    .poll(() => db.getSyncStatus())
    .toMatchObject({
      link: { state: "connected" },
      pendingUploads: 0,
      synced: true,
    });
  expect(db.getSyncStatus()).toBe(db.getSyncStatus());

  const changes: SyncStatus[] = [];
  const stop = db.onSyncStatusChange((status) => changes.push(status));
  await db.disconnect();
  const note = db.insert(app.notes, { title: "unsent" });
  expect(db.getSyncStatus()).toMatchObject({
    link: { state: "offline", reason: "disconnected" },
    pendingUploads: 1,
    synced: false,
  });
  expect(db.getSyncStatus().oldestPendingAt).toEqual(expect.any(Number));
  expect(db.getPendingUploadRows(app.notes)).toEqual([note.value.id]);
  await expect.poll(() => changes.at(-1)).toMatchObject({ pendingUploads: 1 });

  await db.reconnect();
  await note.wait({ tier: "global" });
  await expect.poll(() => changes.at(-1)).toMatchObject({ pendingUploads: 0, synced: true });
  expect(db.getPendingUploadRows(app.notes)).toEqual([]);
  stop();
});

it("counts the unsent writes a backend makes for its users", async () => {
  const { jazz, client, db } = await open();
  await jazz.createAccountFor("alice");
  const alice = await client.forUser({ userId: "alice" });
  await db.disconnect();
  db.insert(app.notes, { title: "the backend's" });
  alice.insert(app.notes, { title: "alice's" });
  expect(db.getSyncStatus().pendingUploads).toBe(2);
  await db.reconnect();
  await db.waitForSync();
  await expect.poll(() => db.getSyncStatus()).toMatchObject({ pendingUploads: 0, synced: true });
});
