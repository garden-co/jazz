import { expect } from "vitest";
import { testApp } from "../../testing/index.js";
import type { BackendClientSession, Jazz } from "../index.js";

const label = { columns: { label: "string" } } as const;
const before = { tables: { plants: label } };

/** The app before its migration. */
export const originalApp = testApp(before);
/** The app after it: `plants` renamed to `flowers`, and `pots` created. */
export const migratedApp = testApp({
  tables: { flowers: label, pots: label },
  history: { before },
  migrations: [{ from: "before", renameTables: { flowers: "plants" }, createTables: ["pots"] }],
});

const rules = (...tables: string[]) => ({
  format: 1,
  tables: Object.fromEntries(tables.map((table) => [table, { read: "false" }])),
});
export const originalPermissions = rules("plants");
export const migratedPermissions = rules("flowers", "pots");

/** An app's backend, on a core that keeps its data between two of them. */
export interface RunningBackend {
  jazz: Jazz;
  client: BackendClientSession;
  /** Close the backend and stop its core. */
  stop(): Promise<void>;
}

/**
 * The app's backend truncates and erases rows of the table its migration
 * renamed and of the one it created, right after the migration and again
 * after the core restarts:
 *
 * ```
 * original app ──write plants──► core (opened at `plants`)
 * migrated app ──deploy, truncate, erase──► core ──restart──► the same again
 * ```
 */
export async function removesRowsOfMigratedTables(
  start: (app: "original" | "migrated") => Promise<RunningBackend>,
): Promise<void> {
  const original = await start("original");
  const { id: oldest } = await original.client.db
    .insert(originalApp.plants, { label: "first" })
    .wait({ tier: "global" });
  await original.client.db
    .update(originalApp.plants, oldest, { label: "second" })
    .wait({ tier: "global" });
  await original.stop();

  for (const run of ["after the migration", "after a restart"]) {
    const { jazz, client, stop } = await start("migrated");
    const { db } = client;
    for (const table of [migratedApp.flowers, migratedApp.pots]) {
      const where = `${table._table}, ${run}`;
      const { id } = await db.insert(table, { label: "first" }).wait({ tier: "global" });
      await db.update(table, id, { label: "second" }).wait({ tier: "global" });

      const truncation = await jazz.truncateHistory(table, [id]);
      expect(truncation, where).toMatchObject({ rows: [id], versionsDeleted: 1 });
      expect(await db.all(table), where).toContainEqual({ id, label: "second" });

      expect((await jazz.eraseRows(table, [id])).rows, where).toEqual([id]);
      expect(
        (await db.all(table)).map((row) => row.id),
        where,
      ).not.toContain(id);
    }
    if (run === "after a restart") {
      // The row written before the rename, by the table's new name.
      expect((await jazz.eraseRows(migratedApp.flowers, [oldest])).rows).toEqual([oldest]);
      expect(await db.all(migratedApp.flowers)).toEqual([]);
    }
    await expect(jazz.eraseRows("vases", [oldest])).rejects.toMatchObject({ status: 400 });
    await stop();
  }
}

const one = { tables: { plants: label } };
const two = { tables: { flowers: label } };
const three = { tables: { flowers: label, plants: label } };
const renameFirst = { from: "one", to: "two", renameTables: { flowers: "plants" } };

/** The app whose `plants` is a new table: the first one is `flowers` now. */
export const reusedNameApp = testApp({
  ...three,
  history: { one, two },
  migrations: [renameFirst, { from: "two", createTables: ["plants"] }],
});
/** The app after it: the new `plants` is renamed too, to `pots`. */
export const retiredNameApp = testApp({
  tables: { flowers: label, pots: label },
  history: { one, two, three },
  migrations: [
    renameFirst,
    { from: "two", to: "three", createTables: ["plants"] },
    { from: "three", renameTables: { pots: "plants" } },
  ],
});
export const reusedNamePermissions = rules("flowers", "plants");
export const retiredNamePermissions = rules("flowers", "pots");

/**
 * `plants` meant two tables in turn, and is a name of the newest app no
 * more: both calls refuse it there and leave the rows. The app that still
 * has the name, running beside the newest one, erases from its own table.
 */
export async function refusesANameThatMeantTwoTables(
  start: (app: "original" | "reused" | "retired") => Promise<Jazz>,
): Promise<void> {
  await start("original");
  const reused = await start("reused");
  const newest = await start("retired");
  const client = await newest.createClient();
  try {
    const { db } = client;
    const flower = await db
      .insert(retiredNameApp.flowers, { label: "rose" })
      .wait({ tier: "global" });
    const pot = await db.insert(retiredNameApp.pots, { label: "clay" }).wait({ tier: "global" });
    const ids = [flower.id, pot.id];

    for (const call of [newest.eraseRows, newest.truncateHistory]) {
      await expect(call("plants", ids)).rejects.toMatchObject({
        status: 400,
        message: expect.stringMatching(/2 different tables: `flowers`; `pots`/),
      });
    }
    expect(await db.all(retiredNameApp.flowers)).toHaveLength(1);
    expect(await db.all(retiredNameApp.pots)).toHaveLength(1);

    expect((await reused.eraseRows("plants", ids)).rows).toEqual([pot.id]);
    expect((await newest.eraseRows(retiredNameApp.flowers, ids)).rows).toEqual([flower.id]);
  } finally {
    await client.close();
  }
}
