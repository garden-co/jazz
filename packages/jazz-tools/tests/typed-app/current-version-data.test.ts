/**
 * `jazz.generated.ts` ships what `jazz-tools generate` computed for the app's
 * current version, which a fresh in-memory client opens by. An app may forget
 * to regenerate, merge the file wrongly or hold an older generator's: its
 * client then opens along the migrations, and reads and writes the same
 * columns either way.
 */
import { afterEach, describe, expect, it } from "vitest";
import { createDb } from "../../src/runtime/default-create-db.js";
import type { Db } from "../../src/runtime/db.js";
import { localAccountConfig } from "../../src/runtime/testing/account-fixtures.js";
import { startTestJazz, type TestJazz } from "../../src/testing/index.js";
import { compileTestApp } from "../../src/testing/test-app.js";
import { bindApp } from "../../src/typed-app.js";

/** v1's `title` is `to` now, and `stars` came with it. */
const file = (to: string) => ({
  tables: { notes: { columns: { [to]: "string", stars: { type: "int", default: 3 } } } },
  history: { v1: { tables: { notes: { columns: { title: "string" } } } } },
  migrations: [
    {
      name: "rename",
      from: "v1",
      migrate: { notes: { [to]: { renameFrom: "title" }, stars: { add: "int", default: 3 } } },
    },
  ],
});
const v1 = { tables: { notes: { columns: { title: "string" } } } };
const permissions = {
  format: 1,
  tables: { notes: { read: "true", insert: "true", update: "true" } },
} as const;

type Options = { currentVersion?: unknown; schema: object };
const options = compileTestApp(file("body")) as Options;
const other = compileTestApp(file("text")) as Options;
const bound = (currentVersion: unknown) => {
  const { currentVersion: _fitting, ...rest } = options;
  return bindApp({ ...rest, ...(currentVersion === undefined ? {} : { currentVersion }) } as never);
};

describe("the current version's generated data", () => {
  let server: TestJazz | undefined;
  const dbs: Db[] = [];
  afterEach(async () => {
    await Promise.all(dbs.splice(0).map((db) => db.shutdown()));
    await server?.stop();
    server = undefined;
  });

  it.each([
    ["as generated", options.currentVersion],
    ["missing", undefined],
    ["another app's", other.currentVersion],
    ["of a format this build doesn't know", { ...(options.currentVersion as object), format: 99 }],
    ["unreadable", { nonsense: true }],
  ])(
    "%s: alice and an app still on v1 read each other's rows",
    async (_label, data) => {
      expect(options.currentVersion).toBeDefined();
      const old = bindApp(compileTestApp(v1) as never) as any;
      const app = bound(data) as any;
      server = await startTestJazz({ app, permissions });
      const open = async () => {
        const db = await createDb({
          ...(await localAccountConfig(server!.appId, server!.url)),
          driver: { type: "memory" },
        });
        dbs.push(db);
        return db;
      };
      const alice = await open();
      const bob = await open();
      await alice.insert(app.notes, { body: "from alice", stars: 5 }).wait({ tier: "global" });
      await bob.insert(old.notes, { title: "from bob" }).wait({ tier: "global" });

      const rows = async (db: Db, table: any) =>
        (await db.all(table, { tier: "remote" }))
          .map(({ id: _id, ...row }: any) => JSON.stringify(row, Object.keys(row).sort()))
          .sort();
      expect(await rows(alice, app.notes)).toEqual([
        '{"body":"from alice","stars":5}',
        '{"body":"from bob","stars":3}',
      ]);
      expect(await rows(bob, old.notes)).toEqual([
        '{"title":"from alice"}',
        '{"title":"from bob"}',
      ]);
    },
    30_000,
  );
});
