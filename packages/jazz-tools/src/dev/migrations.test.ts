import { mkdtemp, readFile, readdir, rm, writeFile, mkdir, copyFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { schema as s } from "../schema-namespace.js";
import { migration as m } from "../migration-namespace.js";

// Migration files import "jazz-tools"; the DSL is all they need (the package
// root also loads the native runtime).
vi.mock("jazz-tools", async () => ({
  ...(await import("../schema-namespace.js")),
  ...(await import("../migration-namespace.js")),
}));
import {
  createMigration,
  loadMigrationHistory,
  snapshotFromVersion,
  snapshotToVersion,
  SYSTEM_POLICIES_FILE,
  systemPoliciesText,
  type ModuleLoader,
} from "./migrations.js";
import { createAppMigration, generateApp } from "./project.js";
import { loadAppFiles, validateBindings } from "./codegen-napi.js";
import type { ReadableTable } from "../schema-dsl/readable-app.js";
import { readableSchema } from "../schema-dsl/define-schema.js";

const FIXTURE = join(import.meta.dirname, "fixtures", "migrations-history");
const MIGRATION_FILE = "20261104T192647-remove-better-auth-issuer-8acd8a85eef5-c95f3dba1806.ts";

const loadModule: ModuleLoader = (file) => import(/* @vite-ignore */ file);

const dirs: string[] = [];
afterEach(async () => {
  await Promise.all(dirs.splice(0).map((dir) => rm(dir, { recursive: true, force: true })));
});

async function tempDir(): Promise<string> {
  // Inside the package, so the migration files resolve "jazz-tools" as the app's would.
  const base = join(import.meta.dirname, "..", "..", "node_modules", ".cache");
  await mkdir(base, { recursive: true });
  const dir = await mkdtemp(join(base, "jazz-migrations-"));
  dirs.push(dir);
  return dir;
}

async function fixtureApp(): Promise<{ tables: Record<string, ReadableTable>; text: string }> {
  const text = await readFile(join(FIXTURE, "jazz.app.json"), "utf8");
  return { tables: JSON.parse(text).tables, text };
}

async function fixtureMigrations(withFromSnapshot: boolean): Promise<string> {
  const dir = join(await tempDir(), "migrations");
  await mkdir(join(dir, "snapshots"), { recursive: true });
  await copyFile(join(FIXTURE, `${MIGRATION_FILE}.fixture`), join(dir, MIGRATION_FILE));
  if (withFromSnapshot)
    await copyFile(
      join(FIXTURE, "snapshots", "8acd8a85eef5.json"),
      join(dir, "snapshots", "8acd8a85eef5.json"),
    );
  return dir;
}

it("validateBindings refuses a migration that changes an encrypted column's default", async () => {
  const notes = (columns: Record<string, string>, titleDefault: string) => ({
    columns: { title: "bytes", ...columns },
    encryption: {
      space: "id",
      scope: "notes",
      columns: { title: { type: "string", default: titleDefault } },
    },
  });
  const file = {
    $schema: "https://jazz.tools/schemas/jazz.app.v1.json",
    tables: { notes: notes({ done: "boolean" }, "untitled") },
    history: { v1: { tables: { notes: notes({}, "draft") } } },
    migrations: [{ from: "v1", migrate: { notes: { done: { add: "boolean", default: false } } } }],
  };
  await expect(validateBindings(JSON.stringify(file), null)).rejects.toThrow(
    "notes.title: the encrypted column's default changes",
  );
});

it("creates a migration when only the routing column changes", async () => {
  const migrationsDir = await tempDir();
  const tables = (key: "owner" | "viewer") =>
    readableSchema(
      s.defineSchema({
        workspaces: s.table({ name: s.string() }).root(),
        pages: s
          .table(
            { owner: s.uuid(), viewer: s.uuid() },
            {
              owning: s.rel("workspaces", "owner"),
              viewing: s.rel("workspaces", "viewer"),
            },
          )
          .routedBy(key),
      }),
    )!.tables;
  const currentTables = tables("viewer");
  const initial = await createMigration({
    migrationsDir,
    currentTables: tables("owner"),
    loadModule,
  });
  const next = await createMigration({ migrationsDir, currentTables, loadModule });
  expect(next.toHash).not.toBe(initial.toHash);
  expect(next.migrationRequired).toBe(true);
  const stub = await readFile(join(migrationsDir, next.file!), "utf8");
  expect(stub).toContain('.routedBy("owner")');
  expect(stub).toContain('.routedBy("viewer")');
  expect(stub).toContain(".root()");
  // Reconstruct the previous routing declaration from the migration alone.
  const witnessDir = await tempDir();
  await copyFile(join(migrationsDir, next.file!), join(witnessDir, next.file!));
  const { history, migrations } = await loadMigrationHistory({
    migrationsDir: witnessDir,
    currentTables,
    loadModule,
  });
  const loaded = await loadAppFiles(
    JSON.stringify({ format: 1, tables: currentTables, history, migrations }),
    '{"format":1,"tables":{}}',
  );
  expect(loaded).toMatchObject({ current: next.toHash });
  const snapshot = await snapshotFromVersion(currentTables);
  expect((await snapshotToVersion(snapshot.schema)).tables.pages!.sharding).toEqual(
    currentTables.pages!.sharding,
  );
  expect((await createMigration({ migrationsDir, currentTables, loadModule })).changed).toBe(false);
});

describe("snapshots", () => {
  it("round-trips a .64 snapshot through the readable form with the same hash", async () => {
    const snapshot = JSON.parse(
      await readFile(join(FIXTURE, "snapshots", "8acd8a85eef5.json"), "utf8"),
    );
    const version = await snapshotToVersion(snapshot);
    const back = await snapshotFromVersion(version.tables);
    expect(back.hash.slice(0, 12)).toBe("8acd8a85eef5");
  });

  // A history version is written by Rust's `versionTables`, as
  // `jazz.app.json`'s writer prints one: every column option, index,
  // branchBy and retention comes back as written and hashes the same.
  it("writes a history version as jazz.app.json's writer does", async () => {
    const tables = {
      todos: {
        columns: {
          title: { type: "string", default: "x" },
          big: { type: "bigint", default: "1234" },
          when: { type: "timestamp", default: 5 },
          blob: { type: "bytes", default: "AAE=" },
          meta: { json: { type: "object" }, default: { a: 1 } },
          tags: { array: "string", default: ["a"] },
          views: { type: "int", default: 0, merge: "counter" },
          owner: { type: "uuid", optional: true, references: "users" },
          status: { enum: ["a", "b"], default: "a" },
          ratio: { type: "float", default: 1.5 },
          flag: "boolean?",
          branch: { type: "string", default: "main" },
        },
        indexes: ["title", ["title", "when"]],
        branchBy: ["branch"],
      },
      users: { columns: { name: "string" }, history: "latest" },
    } as unknown as Parameters<typeof snapshotFromVersion>[0];
    const snapshot = await snapshotFromVersion(tables);
    const version = await snapshotToVersion(snapshot.schema);
    expect(version.tables).toEqual(tables);
    expect((await snapshotFromVersion(version.tables)).hash).toBe(snapshot.hash);
  });

  it("hashes the current tables as main's jazz.app.json does", async () => {
    const { tables } = await fixtureApp();
    const current = await snapshotFromVersion(tables);
    expect(current.hash.slice(0, 12)).toBe("c95f3dba1806");
    // Relations are kept on the snapshot, as .64 wrote them.
    expect(current.schema.better_auth_account?.relations).toEqual({
      user: { kind: "forward", table: "better_auth_user", column: "userId" },
    });
  });
});

describe("defineMigration", () => {
  it("loads a real .64 stub unchanged", async () => {
    const dir = await fixtureMigrations(false);
    const loaded = (await loadModule(join(dir, MIGRATION_FILE))).default as {
      fromHash: string;
      toHash: string;
      steps: unknown;
    };
    expect(loaded.fromHash).toBe("8acd8a85eef5");
    expect(loaded.toHash).toBe("c95f3dba1806");
    expect(loaded.steps).toEqual({
      migrate: { better_auth_account: { issuer: { drop: "string", backwardsDefault: "" } } },
    });
  });

  it("writes add, drop, rename and table steps in readable form", () => {
    const migration = m.defineMigration({
      migrate: {
        todos: {
          due: m.add.timestamp({ default: new Date(5) }),
          title: m.renameFrom("name"),
          legacy: m.drop.int({ backwardsDefault: 0 }),
        },
      },
      renameTables: { lists: m.renameTableFrom("projects") },
      createTables: { tags: true },
      fromHash: "aaaaaaaaaaaa",
      toHash: "bbbbbbbbbbbb",
      from: {
        todos: s.table({ name: s.string(), legacy: s.int() }, {}),
        projects: s.table({ name: s.string() }, {}),
      },
      to: {
        todos: s.table({ title: s.string(), due: s.timestamp() }, {}),
        lists: s.table({ name: s.string() }, {}),
        tags: s.table({ label: s.string() }, {}),
      },
    });
    expect(migration.steps).toEqual({
      createTables: ["tags"],
      renameTables: { lists: "projects" },
      migrate: {
        todos: {
          due: { add: "timestamp", default: 5 },
          title: { renameFrom: "name" },
          legacy: { drop: "int", backwardsDefault: 0 },
        },
      },
    });
  });
});

describe("loadMigrationHistory", () => {
  for (const withFromSnapshot of [true, false]) {
    it(`gives main's history and migrations (${withFromSnapshot ? "from a snapshot" : "derived from the witness"})`, async () => {
      const { tables, text } = await fixtureApp();
      const migrationsDir = await fixtureMigrations(withFromSnapshot);
      const loaded = await loadMigrationHistory({
        migrationsDir,
        currentTables: tables,
        loadModule,
      });
      const main = JSON.parse(text);
      expect(loaded.migrations).toEqual(main.migrations);
      expect(Object.keys(loaded.history)).toEqual(Object.keys(main.history));
      // The same version: Rust loads the app and finds the same hashes.
      const app = JSON.stringify({ format: 1, ...loaded });
      const files = (await loadAppFiles(
        JSON.stringify({
          format: 1,
          tables,
          history: loaded.history,
          migrations: loaded.migrations,
        }),
        '{"format":1,"tables":{}}',
      )) as { current: string };
      expect(files.current).toBe(loaded.current);
      void app;
      const mainLoaded = (await loadAppFiles(text, '{"format":1,"tables":{}}')) as {
        bundle: string;
      };
      const ours = (await loadAppFiles(
        JSON.stringify({
          format: 1,
          tables,
          history: loaded.history,
          migrations: loaded.migrations,
        }),
        '{"format":1,"tables":{}}',
      )) as { bundle: string };
      expect(ours.bundle).toBe(mainLoaded.bundle);
    });
  }

  it("has no history without migrations", async () => {
    const { tables } = await fixtureApp();
    const loaded = await loadMigrationHistory({
      migrationsDir: join(await tempDir(), "missing"),
      currentTables: tables,
      loadModule,
    });
    expect(loaded).toMatchObject({ history: {}, migrations: [] });
  });
});

describe("createMigration", () => {
  const v1 = s.defineSchema({
    todos: s.table({ title: s.string(), done: s.boolean() }, {}),
  });
  const v2 = s.defineSchema({
    todos: s.table({ title: s.string(), done: s.boolean(), note: s.string() }, {}),
  });
  const tablesOf = (schema: unknown) => readableSchema(schema)!.tables;

  it("snapshots first, then writes a stub that loads back into the history", async () => {
    const migrationsDir = join(await tempDir(), "migrations");
    const now = new Date(Date.UTC(2026, 10, 16, 4, 0, 0));
    const first = await createMigration({
      migrationsDir,
      currentTables: tablesOf(v1),
      loadModule,
      now,
    });
    expect(first).toMatchObject({ changed: true, initial: true });
    expect(
      await createMigration({ migrationsDir, currentTables: tablesOf(v1), loadModule, now }),
    ).toEqual({ changed: false });

    const second = await createMigration({
      migrationsDir,
      currentTables: tablesOf(v2),
      name: "Add note",
      loadModule,
      now,
    });
    expect(second).toMatchObject({ changed: true, migrationRequired: true });
    expect(second.file).toMatch(/^20261116T040001-add-note-[0-9a-f]{12}-[0-9a-f]{12}\.ts$/);
    expect(second.todos?.length).toBe(1);
    const stubPath = join(migrationsDir, second.file!);
    const stub = await readFile(stubPath, "utf8");
    // Fill in the TODO as an author would.
    await writeFile(
      stubPath,
      stub.replace(
        '// TODO: Added required column "note" needs an explicit default.',
        'note: m.add.string({ default: "" }),',
      ),
    );
    expect((await readdir(join(migrationsDir, "snapshots"))).length).toBe(2);

    const history = await loadMigrationHistory({
      migrationsDir,
      currentTables: tablesOf(v2),
      loadModule,
    });
    expect(history.migrations).toEqual([
      {
        from: second.fromHash!.slice(0, 12),
        migrate: { todos: { note: { add: "string", default: "" } } },
      },
    ]);
    await loadAppFiles(
      JSON.stringify({
        format: 1,
        tables: tablesOf(v2),
        history: history.history,
        migrations: history.migrations,
      }),
      '{"format":1,"tables":{}}',
    );
  });

  it("does not advance the baseline without its declarations", async () => {
    const migrationsDir = join(await tempDir(), "migrations");
    const snapshotsDir = join(migrationsDir, "snapshots");
    const now = new Date(Date.UTC(2026, 10, 16, 4, 0, 0));
    const encrypted = s.defineSchema({
      notes: s.table({ title: s.string().encrypted() }, {}, { space: "id" }),
    });
    const currentTables = tablesOf(encrypted);
    const { hash } = await snapshotFromVersion(currentTables);
    const stem = `20261116T040000-${hash.slice(0, 12)}`;
    const sidecar = join(snapshotsDir, `${stem}.encryption.json`);
    // Put a directory at the intended declarations path, so the create
    // cannot publish this new version and must not overwrite old data.
    await mkdir(sidecar, { recursive: true });
    await expect(
      createMigration({ migrationsDir, currentTables, loadModule, now }),
    ).rejects.toThrow();
    expect(await readdir(snapshotsDir)).toEqual([`${stem}.encryption.json`]);

    await rm(sidecar, { recursive: true });
    const retried = await createMigration({ migrationsDir, currentTables, loadModule, now });
    expect(retried).toMatchObject({ changed: true, initial: true });
    expect((await readdir(snapshotsDir)).sort()).toEqual([
      `${stem}.encryption.json`,
      `${stem}.json`,
    ]);
    expect(await loadMigrationHistory({ migrationsDir, currentTables, loadModule })).toMatchObject({
      history: {},
      migrations: [],
      current: hash,
    });
  });
});

describe("schema.ts system policies version", () => {
  async function encryptedApp() {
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
    await generateApp({ cwd });
    return { cwd, appFile: join(cwd, "jazz.app.json"), writeSchema };
  }

  async function sidecars(cwd: string): Promise<string[]> {
    const dir = join(cwd, "migrations", "snapshots");
    return (await readdir(dir)).filter((file) => file.endsWith(".encryption.json")).sort();
  }

  async function latest(): Promise<number> {
    const specifier = "jazz-napi";
    return (
      (await import(/* @vite-ignore */ specifier)) as { latestSystemPolicies(): number }
    ).latestSystemPolicies();
  }

  it("records the newest version in migrations/system-policies.ts, beside the migrations", async () => {
    const { cwd, writeSchema } = await encryptedApp();
    await writeSchema(", rank: s.int().optional()");
    await createAppMigration({ cwd, name: "add-rank" });
    expect(await readFile(join(cwd, "migrations", SYSTEM_POLICIES_FILE), "utf8")).toBe(
      systemPoliciesText(await latest()),
    );
    // The sidecars keep the tables' declarations alone, as the first release reads them.
    const files = await sidecars(cwd);
    expect(files).toHaveLength(2);
    for (const file of files) {
      const sidecar = JSON.parse(
        await readFile(join(cwd, "migrations", "snapshots", file), "utf8"),
      );
      expect(Object.keys(sidecar)).toEqual(["tables"]);
    }
  });

  it("refuses a migrations/system-policies.ts it didn't write", async () => {
    const { cwd } = await encryptedApp();
    await writeFile(
      join(cwd, "migrations", SYSTEM_POLICIES_FILE),
      "export default { systemPolicies: 0 };\n",
    );
    await expect(generateApp({ cwd, force: true })).rejects.toThrow(
      `migrations/${SYSTEM_POLICIES_FILE}: export default { systemPolicies: <a positive integer> }`,
    );
  });

  it("moves an unchanged app on the first version to the newest at migrations create, saying so", async () => {
    const { cwd, appFile } = await encryptedApp();
    const policies = await latest();
    expect(policies).toBeGreaterThan(1);
    const tables = (
      (await import(/* @vite-ignore */ "jazz-napi")) as { latestSystemTablesVersion(): number }
    ).latestSystemTablesVersion();
    // The app as the first release's `migrations create` and `generate`
    // left it: no version file, and a jazz.app.json that names no version.
    const [file] = await sidecars(cwd);
    await rm(join(cwd, "migrations", SYSTEM_POLICIES_FILE));
    await rm(appFile);
    await generateApp({ cwd, force: true });
    expect(JSON.parse(await readFile(appFile, "utf8")).encryption).toBeUndefined();

    // No schema change: no migration or snapshot, only system-policies.ts.
    const created = await createAppMigration({ cwd, name: "move" });
    expect(created).toMatchObject({ changed: true, todos: [] });
    expect(created.file).toBeUndefined();
    expect(created.snapshot).toBeUndefined();
    expect(created.note).toBe(
      `moved the app to Jazz's system tables version ${tables} and system policies version ${policies}`,
    );
    expect(await sidecars(cwd)).toEqual([file]);
    await generateApp({ cwd, force: true });
    expect(JSON.parse(await readFile(appFile, "utf8")).encryption).toEqual({
      systemPolicies: policies,
    });

    // Already at the newest, there is nothing to do.
    const again = await createAppMigration({ cwd, name: "again" });
    expect(again.changed).toBe(false);
    expect(again.note).toBeUndefined();
  });

  it("moves the app and says so at every migrations create: the first, and one that writes only a snapshot", async () => {
    const policies = await latest();
    const tables = (
      (await import(/* @vite-ignore */ "jazz-napi")) as { latestSystemTablesVersion(): number }
    ).latestSystemTablesVersion();
    const moved = `moved the app to Jazz's system tables version ${tables} and system policies version ${policies}`;
    const cwd = await tempDir();
    await writeFile(join(cwd, "package.json"), '{"type":"module"}');
    const notes = `s.table({ title: s.string().encrypted(), rank: s.int().optional() }, {}, { space: "id" })`;
    const writeSchema = (table: string) =>
      writeFile(
        join(cwd, "schema.ts"),
        `import { schema as s } from "jazz-tools";
export const schema = s.defineSchema({ notes: ${table} });
const { definePermissions, isMember } = schema;
export const permissions = definePermissions({
  notes: { read: (note) => isMember("notes", note.id) },
});`,
      );
    await writeSchema(notes);
    const first = await createAppMigration({ cwd, name: "initial" });
    expect(first.note).toBe(moved);

    // The app as the first release's tooling left it.
    await rm(join(cwd, "migrations", SYSTEM_POLICIES_FILE));
    await generateApp({ cwd, force: true });

    // An index-only edit: a snapshot and no migration.
    await writeSchema(`${notes}.indexOnly(["rank"])`);
    const indexed = await createAppMigration({ cwd, name: "index" });
    expect(indexed.file).toBeUndefined();
    expect(indexed.snapshot).toBeDefined();
    expect(indexed.note).toBe(moved);
    await generateApp({ cwd, force: true });
    expect(JSON.parse(await readFile(join(cwd, "jazz.app.json"), "utf8")).encryption).toEqual({
      systemPolicies: policies,
    });
  });

  it("carries the recorded version into jazz.app.json, and refuses one it doesn't know", async () => {
    const { cwd, appFile } = await encryptedApp();
    // The first release's version is left out of the file.
    const policies = await latest();
    expect(JSON.parse(await readFile(appFile, "utf8")).encryption).toEqual(
      policies > 1 ? { systemPolicies: policies } : undefined,
    );
    const later = (await latest()) + 1;
    await writeFile(join(cwd, "migrations", SYSTEM_POLICIES_FILE), systemPoliciesText(later));
    const { loadTsApp } = await import("./ts-project.js");
    expect((await loadTsApp(cwd, { loadModule })).app.encryption).toEqual({
      systemPolicies: later,
    });
    // Generated with this Jazz, the version is refused, never dropped.
    await expect(generateApp({ cwd, force: true })).rejects.toMatchObject({
      code: "JAZZ_UNSUPPORTED_SYSTEM_POLICIES",
    });
  });

  it("refuses a recorded version it doesn't know at migrations create, before writing anything", async () => {
    const { cwd, writeSchema } = await encryptedApp();
    const later = (await latest()) + 1;
    await writeFile(join(cwd, "migrations", SYSTEM_POLICIES_FILE), systemPoliciesText(later));
    const files = async () => [
      ...(await readdir(join(cwd, "migrations"))),
      ...(await readdir(join(cwd, "migrations", "snapshots"))),
    ];
    const before = await files();
    await writeSchema(", rank: s.int().optional()");
    await expect(createAppMigration({ cwd, name: "rank" })).rejects.toMatchObject({
      code: "JAZZ_UNSUPPORTED_SYSTEM_POLICIES",
      message: expect.stringContaining(`system policies version ${later}`),
    });
    expect(await files()).toEqual(before);
    await expect(readFile(join(cwd, "migrations", SYSTEM_POLICIES_FILE), "utf8")).resolves.toBe(
      systemPoliciesText(later),
    );
  });
});

const napiModule = async () => {
  const specifier = "jazz-napi";
  return (await import(/* @vite-ignore */ specifier)) as {
    latestSystemTablesVersion(): number;
  };
};
// Only a binding built with Jazz's test-only system tables has a version
// after the first: `node dev/artifacts/build.mjs napi debug --features jazz/testing`.
const LATER_SYSTEM_TABLES = (await napiModule()).latestSystemTablesVersion() > 1;

describe("schema.ts system tables version", () => {
  it.skipIf(!LATER_SYSTEM_TABLES)(
    "moves an app a first release made to the newest system tables at migrations create",
    async () => {
      const latest = (await napiModule()).latestSystemTablesVersion();
      const cwd = await tempDir();
      await writeFile(join(cwd, "package.json"), '{"type":"module"}');
      const appFile = join(cwd, "jazz.app.json");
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
      // The first version, as the first release's `migrations create` wrote
      // it: a snapshot with the first system tables.
      const { loadTsApp } = await import("./ts-project.js");
      const { encryptionEntries, encryptionEntriesText } = await import("./migrations.js");
      const { shortSchemaHash } = await import("./schema-utils.js");
      const tables = (await loadTsApp(cwd, { loadModule })).app.tables as Record<
        string,
        ReadableTable
      >;
      const first = await snapshotFromVersion(tables, 1);
      const snapshots = join(cwd, "migrations", "snapshots");
      await mkdir(snapshots, { recursive: true });
      const name = `20260101T000000-${shortSchemaHash(first.hash)}`;
      await writeFile(
        join(snapshots, `${name}.json`),
        `${JSON.stringify(first.schema, null, 2)}\n`,
      );
      await writeFile(
        join(snapshots, `${name}.encryption.json`),
        encryptionEntriesText(encryptionEntries(tables)),
      );
      await generateApp({ cwd });
      expect(JSON.parse(await readFile(appFile, "utf8")).systemTablesVersion).toBeUndefined();

      await writeSchema(", rank: s.int().optional()");
      const created = await createAppMigration({ cwd, name: "add-rank" });
      expect(created.todos).toEqual([]);
      expect(created.note).toMatch(`moved the app to Jazz's system tables version ${latest} `);
      await generateApp({ cwd });
      const app = JSON.parse(await readFile(appFile, "utf8"));
      expect(app.systemTablesVersion).toBe(latest);
      // The first version keeps the system tables it was published with.
      expect(
        Object.values(app.history as Record<string, { systemTablesVersion?: number }>).map(
          (version) => version.systemTablesVersion,
        ),
      ).toEqual([undefined]);
      // Nothing more moves once the app is on the newest.
      await writeSchema(", rank: s.int().optional(), done: s.boolean().optional()");
      expect((await createAppMigration({ cwd, name: "add-done" })).note).toBeUndefined();
      await generateApp({ cwd });
      expect(JSON.parse(await readFile(appFile, "utf8")).systemTablesVersion).toBe(latest);
    },
  );
});

describe("schema.ts encrypted enums", () => {
  async function encryptedEnumApp() {
    const cwd = await tempDir();
    await writeFile(join(cwd, "package.json"), '{"type":"module"}');
    const appFile = join(cwd, "jazz.app.json");
    const writeSchema = (
      variants: string[],
      indexes: string[],
      column = "status",
      table = "notes",
    ) =>
      writeFile(
        join(cwd, "schema.ts"),
        `import { schema as s } from "jazz-tools";
export const schema = s.defineSchema({
  ${table}: s.table({
    title: s.string(),
    rank: s.int(),
    ${column}: s.enum(${variants.map((variant) => JSON.stringify(variant)).join(", ")}).optional().default("draft").encrypted(),
  }, {}, { space: "id" }).indexOnly(${JSON.stringify(indexes)}),
});
const { definePermissions, isMember } = schema;
export const permissions = definePermissions({
  ${table}: { read: (note) => isMember("${table}", note.id) },
});`,
      );
    await writeSchema(["draft"], ["title"]);
    await generateApp({ cwd });
    return { cwd, appFile, writeSchema };
  }

  it("pins the original type across index changes and repeated generation", async () => {
    const { cwd, appFile, writeSchema } = await encryptedEnumApp();
    for (const [variants, indexes] of [
      [["draft", "sent"], ["rank"]],
      [
        ["draft", "sent", "archived"],
        ["title", "rank"],
      ],
    ] as const) {
      await writeSchema([...variants], [...indexes]);
      await expect(createAppMigration({ cwd, name: "append-status" })).resolves.toMatchObject({
        changed: true,
        todos: [],
      });
      await generateApp({ cwd });
      const first = await readFile(appFile, "utf8");
      expect(JSON.parse(first).tables.notes.encryption.columns.status).toEqual({
        type: { enum: variants, optional: true },
        sealedType: { enum: ["draft"], optional: true },
        default: "draft",
      });
      await expect(generateApp({ cwd })).resolves.toMatchObject({ wroteFiles: false });
      expect(await readFile(appFile, "utf8")).toBe(first);
    }
  });

  it("keeps the original sealed enum type when a migration renames a widened column", async () => {
    const { cwd, appFile, writeSchema } = await encryptedEnumApp();
    const variants = ["draft", "sent"];
    await writeSchema(variants, ["rank"]);
    await createAppMigration({ cwd, name: "append-status" });
    await generateApp({ cwd });

    await writeSchema(variants, ["rank"], "phase");
    const rename = await createAppMigration({ cwd, name: "rename-status" });
    expect(rename.todos).toHaveLength(1);
    const stubPath = rename.file!;
    const stub = await readFile(stubPath, "utf8");
    await writeFile(stubPath, stub.replace(rename.todos![0]!, 'phase: m.renameFrom("status"),'));

    await generateApp({ cwd });
    expect(
      JSON.parse(await readFile(appFile, "utf8")).tables.notes.encryption.columns.phase,
    ).toEqual({
      type: { enum: variants, optional: true },
      sealedType: { enum: ["draft"], optional: true },
      default: "draft",
    });
    await expect(generateApp({ cwd })).resolves.toMatchObject({ wroteFiles: false });

    await writeSchema([...variants, "archived"], ["title", "rank"], "phase");
    await createAppMigration({ cwd, name: "append-phase" });
    await generateApp({ cwd });
    expect(
      JSON.parse(await readFile(appFile, "utf8")).tables.notes.encryption.columns.phase.sealedType,
    ).toEqual({ enum: ["draft"], optional: true });
  });

  it.each(["status", "phase"])(
    "keeps the original sealed enum type when a migration renames the table and uses column %s",
    async (column) => {
      const { cwd, appFile, writeSchema } = await encryptedEnumApp();
      const variants = ["draft", "sent"];
      await writeSchema(variants, ["rank"]);
      await createAppMigration({ cwd, name: "append-status" });
      await generateApp({ cwd });

      await writeSchema(variants, ["rank"], column, "memos");
      const rename = await createAppMigration({ cwd, name: "rename-notes" });
      const stubPath = rename.file!;
      const stub = await readFile(stubPath, "utf8");
      if (column === "phase") {
        // The stub only detects exact table renames. Declare both renames.
        await writeFile(
          stubPath,
          stub.replace(
            /  createTables: \{[^}]*\},\n  dropTables: \{[^}]*\},/,
            '  renameTables: { memos: m.renameTableFrom("notes") },\n' +
              '  migrate: { memos: { phase: m.renameFrom("status") } },',
          ),
        );
      }
      expect(await readFile(stubPath, "utf8")).toContain('memos: m.renameTableFrom("notes")');

      await generateApp({ cwd });
      expect(
        JSON.parse(await readFile(appFile, "utf8")).tables.memos.encryption.columns[column],
      ).toEqual({
        type: { enum: variants, optional: true },
        sealedType: { enum: ["draft"], optional: true },
        default: "draft",
      });
      await expect(generateApp({ cwd })).resolves.toMatchObject({ wroteFiles: false });
    },
  );

  it("names the column and the required schema change when appending variants alone", async () => {
    const { cwd, writeSchema } = await encryptedEnumApp();
    await writeSchema(["draft", "sent"], ["title"]);
    for (const run of [
      () => createAppMigration({ cwd, name: "append-status" }),
      () => generateApp({ cwd }),
    ]) {
      await expect(run()).rejects.toThrow(
        "notes.status: adding variants to an encrypted enum leaves the schema version unchanged. " +
          "Make a schema change that creates a new version, such as adding an index, and run jazz-tools migrations create again.",
      );
    }
  });
});
