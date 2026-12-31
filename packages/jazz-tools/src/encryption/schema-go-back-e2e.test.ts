/**
 * An encrypted app that goes back to an earlier version of its schema after
 * deploying a later one (#6776), with two devices of one account: one that
 * follows each deploy, and one that stays on the later version.
 */
import { mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { createAppMigration, generateApp } from "../dev/project.js";
import {
  cleanUpTestApp,
  memoryTestAccountStore,
  openEncryptedTestDevice,
  serveEncryptedTestApp,
} from "../testing/encrypted-app.js";
import { testApp } from "../testing/index.js";
import { memoryPrivateStore, unreadableRows } from "./index.js";

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(() => cleanUpTestApp(cleanups));

const schema = (columns: string, indexes: string) => `import { schema as s } from "jazz-tools";
export const schema = s.defineSchema({
  rooms: s.table({ name: s.string() }, {}, { space: "id" }),
  messages: s.table(
    { roomId: s.uuid(), text: s.string().encrypted()${columns} },
    { room: s.rel("rooms", "roomId") },
    { space: "room" },
  )${indexes},
});
const { definePermissions, isMember, session } = schema;
export const permissions = definePermissions({
  rooms: {
    read: (room) => isMember("rooms", room.id),
    insert: { "$createdBy.account": session.user },
    update: { "$createdBy.account": session.user },
  },
  messages: {
    read: (message) => isMember("rooms", message.roomId),
    insert: (message) => isMember("rooms", message.roomId),
    update: (message) => isMember("rooms", message.roomId),
  },
});
`;

/** The further columns of `messages`, and its indexes. */
type Version = readonly [columns: string, indexes?: string];

/** Writes the schema, its migration (filled in) and the app's files. */
async function version(
  cwd: string,
  [columns, indexes = ""]: Version,
  fill?: readonly [RegExp, string],
) {
  await writeFile(join(cwd, "schema.ts"), schema(columns, indexes));
  const { file } = await createAppMigration({ cwd, name: "next" });
  if (file && fill) await writeFile(file, (await readFile(file, "utf8")).replace(...fill));
  await generateApp({ cwd });
  return {
    file,
    app: testApp(await readFile(join(cwd, "jazz.app.json"), "utf8")),
    permissions: JSON.parse(await readFile(join(cwd, "jazz.permissions.json"), "utf8")),
  };
}

type Row = Record<string, unknown>;
type Device = Awaited<ReturnType<typeof openEncryptedTestDevice>>;

const TODO = /\/\/ TODO.*/;
const SUBJECT = ", subject: s.string().optional().encrypted()";

/** v1's and v2's columns, and a row of each as it is written and as the other version reads it. */
const CASES: Record<
  string,
  { v1: Version; v2: Version; fill?: readonly [RegExp, string]; one: [Row, Row]; two: [Row, Row] }
> = {
  "an added encrypted column": {
    v1: [""],
    v2: [SUBJECT],
    one: [{}, { subject: null }],
    two: [{ subject: "hi" }, {}],
  },
  "a renamed encrypted column": {
    v1: [SUBJECT],
    v2: [", topic: s.string().optional().encrypted()"],
    fill: [TODO, '"topic": m.renameFrom("subject"),'],
    one: [{ subject: "old" }, { topic: "old" }],
    two: [{ topic: "new" }, { subject: "new" }],
  },
  "a widened encrypted enum": {
    v1: [', kind: s.enum("a", "b").encrypted()'],
    v2: [', kind: s.enum("a", "b", "c").encrypted(), rank: s.int().optional()'],
    one: [{ kind: "a" }, { kind: "a", rank: null }],
    two: [{ kind: "c", rank: 1 }, { kind: "c" }],
  },
  "an encrypted enum widened with a single-column index": {
    v1: [', kind: s.enum("a", "b").encrypted(), rank: s.int()'],
    v2: [', kind: s.enum("a", "b", "c").encrypted(), rank: s.int()', '.indexOnly(["rank"])'],
    one: [
      { kind: "a", rank: 1 },
      { kind: "a", rank: 1 },
    ],
    two: [
      { kind: "c", rank: 2 },
      { kind: "c", rank: 2 },
    ],
  },
};

describe("an encrypted app that goes back from", () => {
  it.each(Object.entries(CASES))(
    "%s keeps every row readable on both devices",
    async (_, { v1, v2, fill, one, two }) => {
      const cwd = await mkdtemp(join(tmpdir(), "jazz-test-go-back-"));
      await writeFile(join(cwd, "package.json"), '{ "type": "module" }\n');
      const first = await version(cwd, v1);
      const second = await version(cwd, v2, fill);
      const back = await version(cwd, v1);
      expect(back.file).toBeUndefined();

      const phoneKeeps = {
        accounts: memoryTestAccountStore(),
        privateStore: memoryPrivateStore(),
        dataPath: join(cwd, "phone"),
      };
      let host: Awaited<ReturnType<typeof serveEncryptedTestApp>> | undefined;
      let phone: Device | undefined;
      /** Deploys to the same store and origin, and opens the phone on the new version. */
      const deploy = async (next: typeof first) => {
        await phone?.session.close();
        await host?.stop();
        host = await serveEncryptedTestApp(
          { ...next, ...(host ? { dir: host.dir, port: host.port } : {}) },
          cleanups,
        );
        phone = await openEncryptedTestDevice(host, { ...next, ...phoneKeeps }, cleanups);
        return phone;
      };
      const room = crypto.randomUUID();
      const tables = ({ app }: typeof first) =>
        app as never as Record<string, never> & { messages: { where(on: Row): never } };
      const insert = ({ db }: Device, at: typeof first, text: string, row: Row) =>
        db
          .insert(tables(at).messages as never, { roomId: room, text, ...row } as never)
          .wait({ tier: "global" });
      const read = async ({ db }: Device, at: typeof first) => {
        const rows = (await db.all(tables(at).messages.where({ roomId: room }), {
          tier: "remote",
        })) as Row[];
        expect(unreadableRows(rows as never)).toEqual([]);
        return rows
          .map(({ id: _, roomId: __, ...row }) => row)
          .sort((a, b) => String(a.text).localeCompare(String(b.text)));
      };

      let alice = await deploy(first);
      const member = await alice.db.encryption.members.row(
        { table: "rooms", id: room },
        alice.account,
      );
      const created = await alice.db.transaction((tx) => {
        tx.insert(tables(first).rooms!, { name: "band" } as never, { id: room });
        tx.insert(tables(first).__e2ee_members!, member as never);
      });
      await created.wait({ tier: "global" });
      await insert(alice, first, "1", one[0]);

      alice = await deploy(second);
      await insert(alice, second, "2", two[0]);
      const laptop = await openEncryptedTestDevice(
        host!,
        { ...second, key: alice.session.exportDeviceKey() },
        cleanups,
      );
      expect(await read(laptop, second)).toEqual([
        { text: "1", ...one[1] },
        { text: "2", ...two[0] },
      ]);

      alice = await deploy(back);
      await insert(alice, back, "3", one[0]);
      // The laptop hasn't reloaded: it is still on v2.
      await insert(laptop, second, "4", two[0]);
      expect(await read(alice, back)).toEqual([
        { text: "1", ...one[0] },
        { text: "2", ...two[1] },
        { text: "3", ...one[0] },
        { text: "4", ...two[1] },
      ]);
      const onTwo = [
        { text: "1", ...one[1] },
        { text: "2", ...two[0] },
        { text: "3", ...one[1] },
        { text: "4", ...two[0] },
      ];
      expect(await read(laptop, second)).toEqual(onTwo);

      alice = await deploy(await version(cwd, v2));
      expect(await read(alice, second)).toEqual(onTwo);
    },
    120_000,
  );
});
