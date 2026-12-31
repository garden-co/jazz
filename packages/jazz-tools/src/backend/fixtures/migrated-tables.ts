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
