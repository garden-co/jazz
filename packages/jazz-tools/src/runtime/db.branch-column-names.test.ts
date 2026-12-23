import { afterEach, describe, expect, it } from "vitest";
import {
  cleanUpTestApp,
  openEncryptedTestDevice,
  serveEncryptedTestApp,
  startTestJazz,
  testApp,
} from "../testing/index.js";
import type { Db } from "./db.js";
import { createDb } from "./default-create-db.js";
import { localAccountConfig } from "./testing/account-fixtures.js";

// A branch column may have the name of another table's column of another
// type, also of a column in the tables Jazz adds to apps with encryption.

const GLOBAL = { tier: "global" } as const;
const cleanups: Array<() => Promise<unknown>> = [];
afterEach(() => cleanUpTestApp(cleanups));

/** Write a row on `main` and edit it on `draft`, and read both. */
async function branch(db: Db, docs: any, column: string) {
  const row = { [column]: "main", body: "a" };
  const { id }: any = await db.insert(docs, row, { branch: "main" }).wait(GLOBAL);
  const draft = { branch: "draft", base: "main" } as const;
  await db.update(docs, id, { body: "b" }, draft).wait(GLOBAL);
  expect(await db.all(docs, { branch: "main" })).toMatchObject([row]);
  expect(await db.all(docs, { branch: "draft" })).toMatchObject([{ [column]: "draft", body: "b" }]);
}

const docs = (column: string) => ({
  columns: { [column]: "string", body: "string" },
  branchBy: [column],
});
const open = { read: "true", insert: "true", update: "true" };

describe("branch columns named like another table's column", () => {
  it("takes the type of the branch column", async () => {
    const app = testApp({
      tables: { archives: { columns: { branch: "bytes" } }, docs: docs("branch") },
    }) as any;
    const permissions = { format: 1, tables: { docs: open } };
    const server = await startTestJazz({ app, permissions, coreOptions: { inMemory: true } });
    cleanups.push(() => server.stop());
    const db = await createDb(await localAccountConfig(server.appId, server.url));
    cleanups.push(() => db.shutdown());
    await branch(db, app.docs, "branch");
  }, 60_000);

  it.each(["branch", "version"])(
    "branches by a column named %s in an app with encryption",
    async (column) => {
      const app = testApp({
        $schema: "https://jazz.tools/schemas/jazz.app.v1.json",
        tables: {
          rooms: {
            // Merged encrypted text adds the table with a `branch` column.
            columns: { topic: { type: "bytes", merge: "text" } },
            encryption: { space: "id", scope: "rooms", columns: { topic: "string" } },
          },
          docs: docs(column),
        },
      }) as any;
      const read =
        "exists __e2ee_members(scopeId = table_id('rooms'), identifier = this.id, accountId = session.user)";
      const permissions = { format: 1, tables: { rooms: { read, insert: "true" }, docs: open } };
      const host = await serveEncryptedTestApp({ app, permissions, storage: "sqlite" }, cleanups);
      const { db } = await openEncryptedTestDevice(host, { app, permissions }, cleanups);
      await branch(db, app.docs, column);
    },
    60_000,
  );
});
