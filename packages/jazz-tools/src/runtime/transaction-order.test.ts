import { afterEach, describe, expect, it } from "vitest";
import {
  cleanUpTestApp,
  openEncryptedTestDevice,
  serveEncryptedTestApp,
  testApp,
} from "../testing/index.js";

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(() => cleanUpTestApp(cleanups));

const LOCAL = { tier: "local" } as const;
const app = testApp({
  tables: {
    docs: {
      columns: { label: "string", count: { type: "int", merge: "counter", default: 0 } },
    },
    files: { columns: { data: "bytes" } },
    // What the test device is opened with: an app that declares encryption.
    projects: { columns: { name: "string" } },
    notes: {
      columns: { project: "uuid", body: "bytes" },
      relations: { of: { rel: "projects", column: "project" } },
      encryption: { space: "project", scope: "projects", columns: { body: "string" } },
    },
  },
} as never) as any;
const open = { read: "true", insert: "true", update: "true" };
const member = "exists __e2ee_members(scopeId = table_id('projects'), identifier = ";
const inProject = `${member}this.project, accountId = session.user)`;
const permissions = {
  format: 1,
  tables: {
    docs: open,
    files: open,
    projects: {
      read: `${member}this.id, accountId = session.user)`,
      insert: "$createdBy.account = session.user",
    },
    notes: { read: inProject, insert: inProject },
  },
} as never;

/** A row, and a function that makes the writes of `write` wait behind a stream. */
async function setup() {
  const host = await serveEncryptedTestApp({ app, permissions }, cleanups);
  const db = (await openEncryptedTestDevice(host, { app, permissions }, cleanups)).db as any;
  const { id } = await db.insert(app.docs, { label: "start", count: 5 }).wait(LOCAL);
  const whileWaiting = async (write: () => Promise<unknown>[]) => {
    let end!: () => void;
    const ended = new Promise<void>((resolve) => (end = resolve));
    const streamed = db.insertStreaming(app.files, {
      data: (async function* () {
        yield new Uint8Array([1]);
        await ended;
      })(),
    });
    const written = write();
    end();
    await (await streamed).wait(LOCAL);
    await Promise.all(written);
    const [row] = await db.all(app.docs.where({ id }), { tier: "local-first" });
    return { label: row.label, count: row.count };
  };
  return { db, id, whileWaiting };
}

describe("a transaction that waits to be stored", () => {
  it("is stored before a transaction committed after it", async () => {
    const { db, id, whileWaiting } = await setup();
    const row = await whileWaiting(() => {
      const first = db.beginTransaction();
      first.update(app.docs, id, { label: "one" });
      first.update(app.docs, id, { label: "two", count: 6 });
      const second = db.beginTransaction();
      const committed = first.commit().wait(LOCAL);
      second.update(app.docs, id, { label: "three", count: 7 });
      return [committed, second.commit().wait(LOCAL)];
    });
    expect(row).toEqual({ label: "three", count: 7 });
  });

  it("is stored before a write made after its commit", async () => {
    const { db, id, whileWaiting } = await setup();
    const row = await whileWaiting(() => {
      const tx = db.beginTransaction();
      tx.update(app.docs, id, { label: "one" });
      tx.update(app.docs, id, { label: "two", count: 6 });
      const committed = tx.commit().wait(LOCAL);
      return [committed, db.update(app.docs, id, { label: "three", count: 7 }).wait(LOCAL)];
    });
    expect(row).toEqual({ label: "three", count: 7 });
  });

  it("keeps its place if a callback made it", async () => {
    const { db, id, whileWaiting } = await setup();
    const row = await whileWaiting(() => {
      const committed = db.transaction((tx: any) => {
        tx.update(app.docs, id, { label: "one" });
        tx.update(app.docs, id, { label: "two", count: 6 });
      });
      const next = Promise.resolve().then(() => new Promise((resolve) => setTimeout(resolve, 0)));
      return [
        committed.then((handle: any) => handle.wait(LOCAL)),
        next.then(() => db.update(app.docs, id, { label: "three", count: 7 }).wait(LOCAL)),
      ];
    });
    expect(row).toEqual({ label: "three", count: 7 });
  });
});
