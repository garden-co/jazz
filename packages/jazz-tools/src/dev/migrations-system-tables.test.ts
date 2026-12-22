import { mkdir, mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { afterEach, expect, it, vi } from "vitest";

// Migration files import "jazz-tools"; the DSL is all they need.
vi.mock("jazz-tools", async () => ({
  ...(await import("../schema-namespace.js")),
  ...(await import("../migration-namespace.js")),
}));

// A Jazz with system tables after the newest it ships: the released binding,
// with one more system tables version whose only change is the table
// `LATER`. It compiles a version at that number as the version before it
// plus `LATER`, and says a schema with `LATER` has it. The app file the
// loader writes for it is not compiled here: the released Rust refuses the
// number, as it should.
const LATER = "__e2ee_later_events";
vi.mock("jazz-napi", async (importOriginal) => {
  const real = (await importOriginal()) as Record<string, (...args: string[]) => unknown>;
  const newest = () => (real.latestSystemTablesVersion() as number) + 1;
  const without = (json: string) => {
    const schema = JSON.parse(json);
    delete schema.tables[LATER];
    return JSON.stringify(schema);
  };
  return {
    ...real,
    latestSystemTablesVersion: newest,
    systemTablesVersion: (json: string) =>
      JSON.parse(json).tables[LATER] ? newest() : real.systemTablesVersion(json),
    versionTables: (json: string) => real.versionTables(without(json)),
    compileApp: (appJson: string) => {
      const app = JSON.parse(appJson);
      const later = app.systemTablesVersion === newest();
      if (later) delete app.systemTablesVersion;
      const compiled = JSON.parse(real.compileApp(JSON.stringify(app)) as string);
      if (later) {
        const current = compiled.schema.schemas.find(
          (entry: { hash: string }) => entry.hash === compiled.schema.current,
        );
        current.schema.tables[LATER] = {
          columns: [{ name: "event", column_type: { type: "Text" }, nullable: false }],
        };
        current.hash = real.schemaHash(JSON.stringify({ tables: current.schema.tables }));
        compiled.schema.current = current.hash;
      }
      return JSON.stringify(compiled);
    },
  };
});

import { printTs } from "../printer/cli.js";
import { createAppMigration, generateApp } from "./project.js";
import { loadTsApp } from "./ts-project.js";

const dirs: string[] = [];
afterEach(async () => {
  await Promise.all(dirs.splice(0).map((dir) => rm(dir, { recursive: true, force: true })));
});

async function tempDir(): Promise<string> {
  // Inside the package, so the migration files resolve "jazz-tools" as the app's would.
  const base = join(import.meta.dirname, "..", "..", "node_modules", ".cache");
  await mkdir(base, { recursive: true });
  const dir = await mkdtemp(join(base, "jazz-system-tables-"));
  dirs.push(dir);
  return dir;
}

// A new path each time: the import cache would hand back the schema.ts of an
// earlier load, as the real loader never does.
let loads = 0;
const loadModule = (file: string) => import(/* @vite-ignore */ `${file}?load=${loads++}`);

it("moves a schema.ts app to newer system tables when migrations create writes a migration", async () => {
  const newest = (
    (await import("jazz-napi")) as { latestSystemTablesVersion(): number }
  ).latestSystemTablesVersion();
  const cwd = await tempDir();
  await writeFile(join(cwd, "package.json"), '{"type":"module"}');
  const writeSchema = (columns: string) =>
    writeFile(
      join(cwd, "schema.ts"),
      `import { schema as s } from "jazz-tools";
export const schema = s.defineSchema({
  notes: s.table({ title: s.string().encrypted()${columns} }, {}, { space: "id" }),
});
const { definePermissions, isMember } = schema;
export const permissions = definePermissions({
  notes: { read: (note) => isMember("notes", note.id) },
});`,
    );
  const snapshots = async () =>
    (await readdir(join(cwd, "migrations", "snapshots")))
      .filter((file) => !file.endsWith(".encryption.json"))
      .sort();
  const read = async (file: string) =>
    JSON.parse(await readFile(join(cwd, "migrations", "snapshots", file), "utf8"));

  // The first version keeps the system tables the app started with.
  await writeSchema("");
  await createAppMigration({ cwd, name: "initial" });
  await generateApp({ cwd });
  const [first] = await snapshots();
  expect((await read(first!))[LATER]).toBeUndefined();

  // A migration moves the new version to the newest system tables, says
  // so, and leaves Jazz's tables out of the author's migration.
  await writeSchema(", rank: s.int().optional()");
  const created = await createAppMigration({ cwd, name: "add-rank" });
  expect(created.note).toMatch(`moved the app to Jazz's system tables version ${newest} `);
  const second = (await snapshots()).find((file) => file !== first)!;
  expect((await read(second))[LATER]).toBeDefined();
  expect(await readFile(created.file!, "utf8")).not.toContain("__e2ee_");

  // The loader writes each version's own system tables version: the newest
  // for the current one, none (the first) for the one before.
  const { app } = await loadTsApp(cwd, { loadModule });
  expect(app.systemTablesVersion).toBe(newest);
  const versions = async () =>
    Object.values((await loadTsApp(cwd, { loadModule })).app.history ?? {}).map(
      (version) => (version as { systemTablesVersion?: number }).systemTablesVersion,
    );
  expect(await versions()).toEqual([undefined]);

  // Already at the newest, the next migration moves nothing, and the version
  // it moves into the history keeps the newest system tables.
  await writeSchema(", rank: s.int().optional(), done: s.boolean().optional()");
  expect((await createAppMigration({ cwd, name: "add-done" })).note).toBeUndefined();
  expect((await loadTsApp(cwd, { loadModule })).app.systemTablesVersion).toBe(newest);
  expect(await versions()).toEqual([undefined, newest]);

  // Without its snapshot, the first version is rebuilt from the one after it
  // along the migration, with the system tables it was published with.
  await rm(join(cwd, "migrations", "snapshots", first!));
  expect(await versions()).toEqual([undefined, newest]);
});

it("moves an unchanged schema.ts app to newer system tables at migrations create, saying so", async () => {
  const newest = (
    (await import("jazz-napi")) as { latestSystemTablesVersion(): number }
  ).latestSystemTablesVersion();
  const cwd = await tempDir();
  await writeFile(join(cwd, "package.json"), '{"type":"module"}');
  await writeFile(
    join(cwd, "schema.ts"),
    `import { schema as s } from "jazz-tools";
export const schema = s.defineSchema({
  notes: s.table({ title: s.string().encrypted() }, {}, { space: "id" }),
});
const { definePermissions, isMember } = schema;
export const permissions = definePermissions({
  notes: { read: (note) => isMember("notes", note.id) },
});`,
  );
  const snapshots = async () =>
    (await readdir(join(cwd, "migrations", "snapshots")))
      .filter((file) => !file.endsWith(".encryption.json"))
      .sort();
  await createAppMigration({ cwd, name: "initial" });
  await generateApp({ cwd });
  const [first] = await snapshots();

  // The schema is unchanged: the newer tables are a new version, reached by
  // a migration with no steps of the app's own.
  const created = await createAppMigration({ cwd, name: "move" });
  expect(created).toMatchObject({ changed: true, todos: [] });
  expect(created.note).toMatch(`moved the app to Jazz's system tables version ${newest} `);
  expect(await readFile(created.file!, "utf8")).not.toContain("__e2ee_");
  const second = (await snapshots()).find((file) => file !== first)!;
  const schema = JSON.parse(await readFile(join(cwd, "migrations", "snapshots", second), "utf8"));
  expect(schema[LATER]).toBeDefined();
  expect((await loadTsApp(cwd, { loadModule })).app.systemTablesVersion).toBe(newest);

  // Already at the newest, there is nothing to do.
  const again = await createAppMigration({ cwd, name: "again" });
  expect(again.changed).toBe(false);
  expect(again.note).toBeUndefined();
});

it("prints a schema.ts app on newer system tables back with each version's own", async () => {
  const newest = (
    (await import("jazz-napi")) as { latestSystemTablesVersion(): number }
  ).latestSystemTablesVersion();
  const cwd = await tempDir();
  await writeFile(join(cwd, "package.json"), '{"type":"module"}');
  const writeSchema = (columns: string) =>
    writeFile(
      join(cwd, "schema.ts"),
      `import { schema as s } from "jazz-tools";
export const schema = s.defineSchema({
  notes: s.table({ title: s.string().encrypted()${columns} }, {}, { space: "id" }),
});
const { definePermissions, isMember } = schema;
export const permissions = definePermissions({
  notes: { read: (note) => isMember("notes", note.id) },
});`,
    );
  await writeSchema("");
  await createAppMigration({ cwd, name: "initial" });
  await writeSchema(", rank: s.int().optional()");
  await createAppMigration({ cwd, name: "add-rank" });
  const { app, permissions } = await loadTsApp(cwd, { loadModule });
  expect(app.systemTablesVersion).toBe(newest);

  // Only the app files: printed back to schema.ts and migrations/.
  const printed = await tempDir();
  await writeFile(join(printed, "package.json"), '{"type":"module"}');
  await writeFile(join(printed, "jazz.app.json"), JSON.stringify(app));
  await writeFile(join(printed, "jazz.permissions.json"), JSON.stringify(permissions));
  await printTs({ dir: printed });

  const again = (await loadTsApp(printed, { loadModule })).app;
  expect(again.systemTablesVersion).toBe(newest);
  expect(
    Object.values(again.history ?? {}).map(
      (version) => (version as { systemTablesVersion?: number }).systemTablesVersion,
    ),
  ).toEqual([undefined]);
  expect(again.tables).toEqual(app.tables);
});
