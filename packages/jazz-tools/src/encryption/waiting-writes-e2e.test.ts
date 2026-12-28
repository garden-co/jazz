import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, expect, it } from "vitest";
import {
  cleanUpTestApp,
  memoryTestAccountStore,
  openEncryptedTestDevice,
  pollTestValue as until,
  serveEncryptedTestApp,
  testApp,
} from "../testing/index.js";
import { memoryPrivateStore, unreadableRows, type EncryptionReport } from "./index.js";

// End to end on Node: a member's writes in a space whose key only its creator
// may make wait on the device. The app hears of it, lists them, can take one
// back, and the others go on once the creator has written.

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(() => cleanUpTestApp(cleanups));

const app = testApp({
  tables: {
    projects: { columns: { name: "string" } },
    notes: {
      columns: { projectId: "uuid", text: "bytes" },
      relations: { project: { rel: "projects", column: "projectId" } },
      encryption: { space: "projectId", scope: "projects", columns: { text: "string" } },
    },
  },
});
// `testApp` infers a table's columns, not that others name it as their space.
const projects = app.projects as typeof app.projects & { readonly _encryptionSpace: true };
const member = "exists __e2ee_members(scopeId = table_id('projects'), identifier = ";
const inProject = `${member}this.projectId, accountId = session.user)`;
const permissions = {
  format: 1,
  tables: {
    projects: {
      read: `${member}this.id, accountId = session.user)`,
      insert: "$createdBy.account = session.user",
      update: "$createdBy.account = session.user",
    },
    notes: { read: inProject, insert: inProject, update: inProject },
  },
};
const GLOBAL = { tier: "global" } as const;
const LOCAL = { tier: "local-first" } as const;

it("lists the writes that wait for a space's key, takes one back and sends the rest", async () => {
  const host = await serveEncryptedTestApp({ app, permissions, storage: "memory" }, cleanups);
  const alice = await openEncryptedTestDevice(host, { app, permissions }, cleanups);
  const bob = await openEncryptedTestDevice(host, { app, permissions }, cleanups);
  const project = await alice.db.insert(app.projects, { name: "plans" }).wait(GLOBAL);
  await alice.db.encryption.members.add(projects, project.id, bob.account).wait(GLOBAL);
  const notes = app.notes.where({ projectId: project.id });

  const reports: EncryptionReport[] = [];
  bob.db.encryption.onReport((report) => reports.push(report));
  const waits = async (count: number) =>
    until(async () => {
      const waiting = await bob.db.encryption.waitingWrites.list();
      return waiting.length === count && waiting.every((w) => w.waitsFor.type !== "unknown-key")
        ? waiting
        : undefined;
    }, `${count} waiting writes`);

  const kept = bob.db.insert(app.notes, { projectId: project.id, text: "kept" });
  const mistake = bob.db.insert(app.notes, { projectId: project.id, text: "mistake" });
  const told = await until(
    async () => reports.find((report) => report.type === "writes-wait-for-space-key"),
    "the report",
  );
  expect(told).toMatchObject({ space: { id: project.id } });

  const waiting = await waits(2);
  const mistaken = (await bob.db.all(notes, LOCAL)).find((note) => note.text === "mistake")!;
  const write = waiting.find((w) => w.rows.some((row) => row.id === mistaken.id))!;
  expect(write.rows).toEqual([{ table: "notes", id: mistaken.id }]);
  expect(write.waitsFor).toMatchObject({ type: "space-key", space: { id: project.id } });

  const refused = expect(mistake.wait(GLOBAL)).rejects.toMatchObject({ code: "write_rejected" });
  expect(await bob.db.encryption.waitingWrites.discard(write.id)).toBe(true);
  await refused;
  expect(await bob.db.encryption.waitingWrites.discard(write.id)).toBe(false);
  await waits(1);
  expect((await bob.db.all(notes, LOCAL)).map((note) => note.text)).toEqual(["kept"]);
  expect(await alice.db.all(notes, { tier: "remote" })).toEqual([]);

  // The server has refused Bob's key by now: what he writes still waits.
  const later = bob.db.insert(app.notes, { projectId: project.id, text: "later" });
  await later.wait({ tier: "local" });
  await waits(2);

  // Alice's own write makes the key; Bob's then goes on by itself.
  await alice.db.insert(app.notes, { projectId: project.id, text: "alice" }).wait(GLOBAL);
  await Promise.all([kept.wait(GLOBAL), later.wait(GLOBAL)]);
  expect(await bob.db.encryption.waitingWrites.list()).toEqual([]);
  const read = await alice.db.all(notes, { tier: "remote" });
  expect(unreadableRows(read)).toEqual([]);
  expect(read.map((note) => note.text).sort()).toEqual(["alice", "kept", "later"]);
}, 90_000);

it("shows the writer its first writes in a new space in a server read", async () => {
  const host = await serveEncryptedTestApp({ app, permissions, storage: "memory" }, cleanups);
  const alice = await openEncryptedTestDevice(host, { app, permissions }, cleanups);
  const bob = await openEncryptedTestDevice(host, { app, permissions }, cleanups);
  for (const members of [[], [bob.account]]) {
    const project = await alice.db.insert(app.projects, { name: "plans" }).wait(GLOBAL);
    for (const account of members) {
      await alice.db.encryption.members.add(projects, project.id, account).wait(GLOBAL);
    }
    const notes = app.notes.where({ projectId: project.id });
    for (const text of ["one", "two"]) {
      await alice.db.insert(app.notes, { projectId: project.id, text }).wait({ tier: "local" });
    }
    const read = await alice.db.all(notes, { tier: "remote" });
    expect(read.map((note) => note.text).sort()).toEqual(["one", "two"]);
  }
}, 90_000);

// The app may be open when its user is removed, or hear of it at its next start.
it.each(["open", "closed"])(
  "fails a waiting write once its writer is removed from the space, with the app %s",
  async (state) => {
    const host = await serveEncryptedTestApp({ app, permissions, storage: "memory" }, cleanups);
    const alice = await openEncryptedTestDevice(host, { app, permissions }, cleanups);
    const dir = await mkdtemp(join(tmpdir(), "waiting-writes-"));
    cleanups.unshift(() => rm(dir, { recursive: true, force: true }));
    const stores = {
      accounts: memoryTestAccountStore(),
      privateStore: memoryPrivateStore(),
      dataPath: join(dir, "bob"),
    };
    const openBob = () => openEncryptedTestDevice(host, { app, permissions, ...stores }, cleanups);
    let bob = await openBob();
    const project = await alice.db.insert(app.projects, { name: "plans" }).wait(GLOBAL);
    await alice.db.encryption.members.add(projects, project.id, bob.account).wait(GLOBAL);
    const notes = app.notes.where({ projectId: project.id });
    const waiting = () => bob.db.encryption.waitingWrites.list();
    const remove = () => alice.db.encryption.members.remove(projects, project.id, bob.account);

    const write = bob.db.insert(app.notes, { projectId: project.id, text: "late" });
    await until(async () => (await waiting()).length === 1 || undefined, "the waiting write");
    if (state === "open") {
      const refused = expect(write.wait(GLOBAL)).rejects.toMatchObject({
        code: "permission_denied",
      });
      expect(await remove()).toBe(1);
      await refused;
    } else {
      await bob.session.close();
      expect(await remove()).toBe(1);
      bob = await openBob();
      const failed: string[] = [];
      bob.db.onMutationError((event) => failed.push(event.code));
      await until(async () => failed.length > 0 || undefined, "the refusal");
      expect(failed).toEqual(["permission_denied"]);
    }
    const nothingWaits = async () => {
      expect(await waiting()).toEqual([]);
      expect(await bob.db.all(notes, LOCAL)).toEqual([]);
    };
    await nothingWaits();
    await bob.session.close();
    bob = await openBob();
    await nothingWaits();
    // Nor does it go up once the project has a key.
    await alice.db.insert(app.notes, { projectId: project.id, text: "alice" }).wait(GLOBAL);
    const read = await alice.db.all(notes, { tier: "remote" });
    expect(read.map((note) => note.text)).toEqual(["alice"]);
  },
  90_000,
);
