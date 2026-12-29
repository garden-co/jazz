import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { readdirSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it, vi } from "vitest";
import { startTestJazz, testApp, testPermissions } from "../testing/index.js";
import type { MutationErrorEvent } from "../runtime/client.js";
import type { Db } from "../runtime/db.js";
import { createJazzClient } from "./index.js";

const app = testApp({
  tables: {
    notes: {
      columns: { title: "string", body: "string", votes: { type: "int", merge: "counter" } },
    },
  },
});
const permissionsFile = {
  format: 1,
  tables: { notes: { read: "true", insert: "title != 'refused'", update: "true", delete: "true" } },
};
const permissions = testPermissions(app, permissionsFile);

/** A text of about 90 kB, stored apart from its row. */
const long = (word: string) =>
  Array.from({ length: 9_000 }, (_, index) => `${word} ${index}`).join("\n");

/**
 * The parts of long texts the closed store in `file` holds, as hex hashes,
 * once it lost `remove`, as a disk error and a later edit make it. A process
 * of its own reads the file: two SQLite libraries in one process break each
 * other's locks.
 */
function partsIn(file: string, remove: string[] = []): string[] {
  const script = `
    const { DatabaseSync } = require("node:sqlite");
    const [file, remove] = JSON.parse(process.argv[1]);
    const store = new DatabaseSync(file);
    const statement = store.prepare("DELETE FROM _jazz_lv_node WHERE hex(hash) = ?");
    for (const hash of remove) statement.run(hash);
    const rows = store.prepare("SELECT hex(hash) AS hash FROM _jazz_lv_node").all();
    store.close();
    console.log(JSON.stringify(rows.map((row) => row.hash)));`;
  return JSON.parse(
    execFileSync(process.execPath, ["-e", script, JSON.stringify([file, remove])], {
      encoding: "utf8",
      stdio: ["ignore", "pipe", "ignore"],
    }),
  );
}

/** The store's file in `folder`, once nothing has it open. */
function storeIn(folder: string): string {
  const file = (readdirSync(folder, { recursive: true }) as string[]).find((name) =>
    name.endsWith("jazz.sqlite"),
  );
  if (!file) throw new Error("the device has no store");
  return join(folder, file);
}

describe("a waiting write whose long text the store no longer holds", () => {
  /// Alice's device writes a note with a long text offline and edits it. Its
  /// store then loses the first text, which the server never got. Each time
  /// the app opens, it is told once that the note's outcome is unknown, reads
  /// the edited text, and finds later writes waiting: a rename with three more
  /// votes, a deletion, a restored note and new ones. It gets out by copying
  /// what differs from the server's rows, deleting the store and saving that
  /// again. The five votes Bob adds meanwhile stay.
  ///
  ///   alice: note "first" ─ edit "second" ─ (store loses "first") ─ rename, delete, restore
  ///   open ×2: outcome_unknown, "second" readable, new notes wait
  ///   copy what differs ─► delete store ─► save again ─► server ─► bob reads all
  it("is reported at each opening, and a new store takes the copied rows", async () => {
    const directory = await mkdtemp(join(tmpdir(), "jazz-lost-text-"));
    const folder = join(directory, "alice");
    const settings = {
      appId: randomUUID(),
      dataDir: join(directory, "server"),
      adminSecret: randomUUID(),
      backendSecret: randomUUID(),
    };
    const server = await startTestJazz({
      app,
      permissions: permissionsFile,
      coreOptions: settings,
    });
    let secret: string | undefined;
    const open = async (at: string) => {
      const session = await createJazzClient({
        appId: settings.appId,
        app,
        permissions,
        serverUrl: server.url,
        driver: { type: "persistent", dataPath: join(at, "store") },
        initial: "device",
      });
      if (secret) await session.restoreDeviceAccount(secret);
      else secret = session.exportDeviceKey();
      const snapshot = session.getSnapshot();
      if (!snapshot.client) throw snapshot.error ?? new Error(snapshot.status);
      const { db } = snapshot.client;
      const events: MutationErrorEvent[] = [];
      db.onMutationError((event) => events.push(event));
      const close = async () => {
        await session.getSnapshot().client?.shutdown({ waitForSync: false });
        await session.close({ timeoutMs: 0 });
      };
      return { db, events, close };
    };
    let device: Awaited<ReturnType<typeof open>> | undefined;
    try {
      device = await open(folder);
      const [id, renamed, dropped, restored] = Array.from({ length: 4 }, () => randomUUID());
      for (const [title, id] of [
        ["before", randomUUID()],
        ["to rename", renamed],
        ["to drop", dropped],
        ["to restore", restored],
      ] as const) {
        const note = { title, body: "", votes: 10 };
        await device.db.insert(app.notes, note, { id }).wait({ tier: "global" });
      }
      await device.db.delete(app.notes, restored).wait({ tier: "global" });
      await device.db.disconnect();
      await device.db
        .insert(app.notes, { title: "note", body: long("first"), votes: 0 }, { id })
        .wait({ tier: "local" });
      await device.close();
      const first = partsIn(storeIn(folder));
      expect(first.length).toBeGreaterThan(0);

      device = await open(folder);
      await device.db.disconnect();
      await device.db.update(app.notes, id, { body: long("second") }).wait({ tier: "local" });
      await device.close();
      partsIn(storeIn(folder), first);

      device = await open(folder);
      await device.db.disconnect();
      const rename = { title: "renamed", votes: 13 };
      await device.db.update(app.notes, renamed, rename).wait({ tier: "local" });
      await device.db.delete(app.notes, dropped).wait({ tier: "local" });
      const back = { title: "restored", body: "", votes: 1 };
      await device.db.restore(app.notes, restored, back).wait({ tier: "local" });
      await device.close();

      for (const title of ["new 1", "new 2"]) {
        device = await open(folder);
        const { db, events } = device;
        const rows = await db.all(app.notes, { tier: "local-first" });
        expect(rows.find((row) => row.id === id)?.body).toBe(long("second"));
        await expect(db.waitForSync({ timeoutMs: 20_000 })).rejects.toMatchObject({
          code: "outcome_unknown",
        });
        await vi.waitFor(() => expect(events).toHaveLength(1), 10_000);
        expect(events[0]).toMatchObject({
          code: "outcome_unknown",
          rows: [{ table: "notes", id }],
        });
        await expect(
          db
            .insert(app.notes, { title, body: "", votes: 0 })
            .wait({ tier: "global", timeoutMs: 20_000 }),
        ).rejects.toMatchObject({ code: "outcome_unknown" });
        // What an app can show: connected, and a write that has waited since.
        const status = db.getSyncStatus();
        expect(status).toMatchObject({ link: { state: "connected" }, synced: false, rejected: 0 });
        expect(status.pendingUploads).toBeGreaterThan(1);
        expect(status.oldestPendingAt).not.toBeNull();
        expect(events).toHaveLength(1);
        await device.close();
      }

      device = await open(folder);
      const read = async (tier: "remote" | "local-first") => {
        const rows = app.notes.includeDeleted().select("title", "body", "votes", "$deletedAt");
        return new Map((await device!.db.all(rows, { tier })).map((row) => [row.id, row]));
      };
      const remote = await read("remote");
      const local = await read("local-first");
      const waiting = device.db.getPendingUploadRows(app.notes);
      type Save = (db: Db, votes: number) => unknown;
      const copies: [id: string, save: Save][] = [];
      for (const [id, { title, body, votes, $deletedAt }] of local) {
        const there = remote.get(id);
        const change = {
          ...(title !== there?.title && { title }),
          ...(body !== there?.body && { body }),
        };
        const more = votes - (there?.votes ?? 0);
        if (!there) copies.push([id, (db) => db.insert(app.notes, { title, body, votes }, { id })]);
        else if ($deletedAt && !there.$deletedAt)
          copies.push([id, (db) => db.delete(app.notes, id)]);
        else if (!$deletedAt && there.$deletedAt)
          copies.push([id, (db) => db.restore(app.notes, id, { title, body, votes })]);
        else if (more || Object.keys(change).length)
          copies.push([
            id,
            (db, now) =>
              db.update(app.notes, id, { ...change, ...(more && { votes: now + more }) }),
          ]);
      }
      const copied = copies.map(([id]) => id).sort();
      const news = [...local].filter(([, row]) => row.title.startsWith("new ")).map(([id]) => id);
      expect(copied).toEqual([id, renamed, dropped, restored, ...news].sort());
      expect([...(waiting ?? [])].sort()).toEqual(copied);
      await device.close();
      await rm(folder, { recursive: true });

      device = await open(join(directory, "bob"));
      await device.db.all(app.notes, { tier: "remote" });
      await device.db.update(app.notes, renamed, { votes: 15 }).wait({ tier: "global" });
      await device.close();

      device = await open(folder);
      const now = await read("remote");
      for (const [id, save] of copies) save(device.db, now.get(id)?.votes ?? 0);
      await device.db.waitForSync({ timeoutMs: 20_000 });
      expect(device.events).toEqual([]);
      expect(device.db.getSyncStatus()).toMatchObject({ pendingUploads: 0, synced: true });
      await device.close();

      device = await open(join(directory, "bob"));
      const rows = await device.db.all(app.notes, { tier: "remote" });
      expect(rows.map((row) => row.title).sort()).toEqual([
        "before",
        "new 1",
        "new 2",
        "note",
        "renamed",
        "restored",
      ]);
      expect(rows.find((row) => row.id === id)?.body).toBe(long("second"));
      expect(rows.find((row) => row.id === renamed)?.votes).toBe(18);

      // A write the server refuses is still told as refused.
      device.db.insert(app.notes, { title: "refused", body: "", votes: 0 });
      await expect(device.db.waitForSync({ timeoutMs: 20_000 })).rejects.toMatchObject({
        code: "write_rejected",
      });
    } finally {
      await device?.close();
      await server.stop();
      await rm(directory, { recursive: true, force: true });
    }
  }, 120_000);
});
