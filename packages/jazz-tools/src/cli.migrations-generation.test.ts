/**
 * `jazz-tools migrations create` and `generate` on a TS app's history:
 * snapshots in migrations/snapshots, `m.defineMigration` stubs beside them
 * (the .64 model, restored for alpha.66).
 */
import { cp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { createCliFixtures } from "../tests/cli/fixtures.js";
import { UNFILLED_STUB_TODO } from "./dev/migrations.js";
import { createAppMigration, generateApp } from "./dev/project.js";

const { createWorkspace } = createCliFixtures(import.meta.url);

/** A schema.ts with these tables (each `name: s.table(…)`), every table denying everything. */
async function writeSchema(dir: string, tables: Record<string, string>): Promise<void> {
  const lines = [
    'import { schema as s } from "jazz-tools";',
    "",
    "export const schema = s.defineSchema({",
    ...Object.entries(tables).map(([name, table]) => `  ${name}: ${table},`),
    "});",
    "",
    "export const permissions = schema.definePermissions({",
    ...Object.keys(tables).map((name) => `  ${name}: {},`),
    "});",
    "",
  ];
  await writeFile(join(dir, "schema.ts"), lines.join("\n"));
}

const TODOS = "s.table({ title: s.string(), done: s.boolean() }, {})";

async function stubs(dir: string): Promise<string[]> {
  return (await readdir(join(dir, "migrations"))).filter((name) => name.endsWith(".ts")).sort();
}

async function stubText(dir: string, file: string | undefined): Promise<string> {
  if (!file) throw new Error("no migration stub was written");
  return readFile(file, "utf8");
}

/** `file` with its one TODO line replaced by `step`. */
async function fillIn(dir: string, file: string | undefined, step: string): Promise<void> {
  const stub = await stubText(dir, file);
  const lines = stub.split("\n").map((line) => (UNFILLED_STUB_TODO.test(line) ? step : line));
  await writeFile(file!, lines.join("\n"));
}

/** A project whose current schema is snapshotted (as its first `generate` does). */
async function baseline(tables: Record<string, string>): Promise<string> {
  const { root } = await createWorkspace();
  await writeSchema(root, tables);
  await generateApp({ cwd: root });
  expect((await readdir(join(root, "migrations", "snapshots"))).length).toBe(1);
  return root;
}

describe("migrations create", () => {
  it("snapshots the schema first, migrates from it next, and no-ops when rerun", async () => {
    const { root } = await createWorkspace();
    await writeSchema(root, { todos: TODOS });
    const first = await createAppMigration({ cwd: root, name: "initial" });
    expect(first.file).toBeUndefined();
    expect(first.snapshot).toMatch(/snapshots[\\/]\d{8}T\d{6}-[0-9a-f]{12}\.json$/);
    expect(await stubs(root)).toEqual([]);

    await writeSchema(root, {
      todos: "s.table({ title: s.string(), done: s.boolean(), notes: s.string().optional() }, {})",
    });
    const second = await createAppMigration({ cwd: root, name: "add-notes" });
    expect(second.changed).toBe(true);
    expect(second.file).toMatch(/add-notes/);
    const stub = await stubText(root, second.file);
    expect(stub).toContain('import { schema as s, migration as m } from "jazz-tools";');
    expect(stub).toContain("m.defineMigration({");
    expect(stub).toMatch(/"?notes"?: m\.add\.string\(\{ default: null \}\)/);
    expect(second.todos).toEqual([]);

    const again = await createAppMigration({ cwd: root, name: "add-notes-again" });
    expect(again.changed).toBe(false);
    expect(await stubs(root)).toHaveLength(1);

    await generateApp({ cwd: root });
    const app = JSON.parse(await readFile(join(root, "jazz.app.json"), "utf8"));
    expect(Object.keys(app.history)).toHaveLength(1);
    expect(app.migrations).toHaveLength(1);
    expect(app.migrations[0].migrate.todos.notes).toEqual({ add: "string", default: null });
  });

  it("counts the steps a stub leaves to fill in, and generate refuses it until they are", async () => {
    const root = await baseline({ todos: TODOS });
    await writeSchema(root, {
      todos: "s.table({ title: s.string(), done: s.boolean(), priority: s.int() }, {})",
    });
    const created = await createAppMigration({ cwd: root, name: "add-priority" });
    expect(created.todos).toHaveLength(1);
    const stub = await stubText(root, created.file);
    const todo = stub.split("\n").find((line) => UNFILLED_STUB_TODO.test(line));
    expect(todo).toMatch(/Added required column "priority" needs an explicit default/);

    await expect(generateApp({ cwd: root })).rejects.toThrow(
      /has 1 unresolved TODO left by `jazz-tools migrations create`: line \d+: Added required column "priority" needs an explicit default/,
    );

    const filled = stub
      .split("\n")
      .map((line) =>
        UNFILLED_STUB_TODO.test(line) ? '      "priority": m.add.int({ default: 0 }),' : line,
      )
      .join("\n");
    await writeFile(created.file!, filled);
    await generateApp({ cwd: root });
    const app = JSON.parse(await readFile(join(root, "jazz.app.json"), "utf8"));
    expect(app.migrations[0].migrate.todos.priority).toEqual({ add: "int", default: 0 });
  });

  it("refuses a same-column nullability change instead of writing a stub", async () => {
    const root = await baseline({ todos: TODOS });
    await writeSchema(root, {
      todos: "s.table({ title: s.string().optional(), done: s.boolean() }, {})",
    });
    await expect(createAppMigration({ cwd: root, name: "optional-title" })).rejects.toThrow(
      /title/,
    );
    expect(await stubs(root)).toEqual([]);
  });

  it("makes a column required once the author gives the default", async () => {
    const root = await baseline({ todos: "s.table({ title: s.string().optional() }, {})" });
    await writeSchema(root, { todos: "s.table({ title: s.string() }, {})" });
    const required = await createAppMigration({ cwd: root, name: "required-title" });
    expect(required.todos).toHaveLength(1);
    expect(required.todos[0]).toContain("m.require({ default: ... })");
    await expect(generateApp({ cwd: root })).rejects.toThrow(/"title" becomes required/);
    await fillIn(root, required.file, 'title: m.require({ default: "none" }),');
    await generateApp({ cwd: root });

    const app = JSON.parse(await readFile(join(root, "jazz.app.json"), "utf8"));
    expect(app.migrations[0].migrate).toEqual({
      todos: { title: { require: "string", default: "none" } },
    });
  });

  it("fills in the default a column made required declares", async () => {
    const root = await baseline({
      todos: "s.table({ title: s.string(), rank: s.int().optional() }, {})",
    });
    await writeSchema(root, {
      todos: "s.table({ title: s.string(), rank: s.int().default(3) }, {})",
    });
    const created = await createAppMigration({ cwd: root, name: "required-rank" });
    expect(created.todos).toEqual([]);
    expect(await stubText(root, created.file)).toContain('"rank": m.require({ default: 3 }),');
    await generateApp({ cwd: root });
  });

  // Rows of an enum gaining variants pass unchanged, but a deployment needs
  // the (empty) migration to reach them.
  it("writes an empty stub to add enum variants, and refuses dropping one", async () => {
    const root = await baseline({
      todos: 's.table({ title: s.string(), status: s.enum("todo", "done") }, {})',
    });
    await writeSchema(root, {
      todos: 's.table({ title: s.string(), status: s.enum("todo", "done", "archived") }, {})',
    });
    const added = await createAppMigration({ cwd: root, name: "archived" });
    expect(added.file).toMatch(/archived/);
    expect(added.todos).toEqual([]);
    await generateApp({ cwd: root });
    const app = JSON.parse(await readFile(join(root, "jazz.app.json"), "utf8"));
    expect(app.migrations).toHaveLength(1);

    await writeSchema(root, {
      todos: 's.table({ title: s.string(), status: s.enum("todo", "archived") }, {})',
    });
    await expect(createAppMigration({ cwd: root, name: "drop-done" })).rejects.toThrow(/status/);
  });

  it("writes an empty stub for a changed default, and one when a table gains branchBy", async () => {
    const notes = (options: { branchBy: boolean; titleDefault: string }) =>
      `s.table({ title: s.string().default(${JSON.stringify(options.titleDefault)}), ` +
      `branch: s.string().default("main") }, {})` +
      (options.branchBy ? '.branchBy("branch")' : "");
    const root = await baseline({ notes: notes({ branchBy: false, titleDefault: "x" }) });

    await writeSchema(root, { notes: notes({ branchBy: false, titleDefault: "y" }) });
    const titleDefault = await createAppMigration({ cwd: root, name: "title-default" });
    expect(titleDefault.file).toMatch(/title-default/);
    expect(titleDefault.snapshot).toBeDefined();
    expect(titleDefault.todos).toEqual([]);
    expect(await stubText(root, titleDefault.file)).toContain(
      "// Rows pass unchanged: only defaults changed.",
    );
    await generateApp({ cwd: root });

    await writeSchema(root, { notes: notes({ branchBy: true, titleDefault: "y" }) });
    const branched = await createAppMigration({ cwd: root, name: "branch-by" });
    expect(branched.file).toMatch(/branch-by/);
    expect(await stubs(root)).toHaveLength(2);
  });

  // #6773: these keep every row and still change the schema version, so
  // `generate` refuses them until `migrations create` has written a migration.
  describe("a change that keeps every row but changes the version", () => {
    const table = (columns: string, options = "") => `s.table({ ${columns} }, {})${options}`;
    const plain = table('title: s.string().default("x"), done: s.boolean()');
    const edits: [name: string, edited: string, changed: string][] = [
      [
        "a composite index",
        table(
          'title: s.string().default("x"), done: s.boolean()',
          '.compositeIndex(["done", "title"])',
        ),
        "indexes",
      ],
      [
        'history("latest")',
        table('title: s.string().default("x"), done: s.boolean()', '.history("latest")'),
        "history retention",
      ],
      [
        "a text merge",
        table('title: s.string().default("x").merge("text"), done: s.boolean()'),
        "merge strategies",
      ],
      [
        "reordered columns",
        table('done: s.boolean(), title: s.string().default("x")'),
        "the column order",
      ],
      ["a default", table('title: s.string().default("y"), done: s.boolean()'), "defaults"],
    ];
    const refusal = /the schema changed since the last version/;

    /** The versions in the app file, and its migrations. */
    async function shipped(root: string) {
      const app = JSON.parse(await readFile(join(root, "jazz.app.json"), "utf8"));
      return { history: Object.keys(app.history ?? {}), migrations: app.migrations ?? [] };
    }

    it.each(edits)("goes from %s to generated bindings", async (_, edited, changed) => {
      const root = await baseline({ todos: plain });
      await writeSchema(root, { todos: edited });
      await expect(generateApp({ cwd: root })).rejects.toThrow(refusal);

      const created = await createAppMigration({ cwd: root, name: "edit" });
      expect(created.todos).toEqual([]);
      expect(await stubText(root, created.file)).toContain(
        `// Rows pass unchanged: only ${changed} changed.`,
      );
      await generateApp({ cwd: root });
      const app = await shipped(root);
      expect(app.history).toHaveLength(1);
      expect(app.migrations).toHaveLength(1);

      // A later column builds on it.
      await writeSchema(root, {
        todos: edited.replace("}, {})", ", note: s.string().optional() }, {})"),
      });
      await createAppMigration({ cwd: root, name: "add-note" });
      await generateApp({ cwd: root });
      expect((await shipped(root)).migrations).toHaveLength(2);
    });

    it.each(edits)("asks for no file for %s when history has the version", async (_, edited) => {
      const root = await baseline({ todos: "s.table({ done: s.boolean() }, {})" });
      // Its migration names the version the edit starts from.
      await writeSchema(root, { todos: plain });
      await createAppMigration({ cwd: root, name: "add-title" });
      await generateApp({ cwd: root });

      await writeSchema(root, { todos: edited });
      await generateApp({ cwd: root });
      const created = await createAppMigration({ cwd: root, name: "edit" });
      expect(created.file).toBeUndefined();
      expect(created.snapshot).toBeDefined();
      expect(await stubs(root)).toHaveLength(1);
      await generateApp({ cwd: root });

      // The next such change starts from a version no migration names.
      await writeSchema(root, { todos: `${edited}.compositeIndex(["title", "done"])` });
      await expect(generateApp({ cwd: root })).rejects.toThrow(refusal);
      const second = await createAppMigration({ cwd: root, name: "second-edit" });
      expect(second.file).toMatch(/second-edit/);
      expect(second.todos).toEqual([]);
      await generateApp({ cwd: root });
      expect(await stubs(root)).toHaveLength(2);
    });

    it("writes the migration an earlier `migrations create` left out", async () => {
      const root = await baseline({ todos: plain });
      await writeSchema(root, { todos: edits[0]![1] });
      const created = await createAppMigration({ cwd: root, name: "edit" });
      // As beta.11 left it: the snapshot alone.
      await rm(created.file!);
      await expect(generateApp({ cwd: root })).rejects.toThrow(refusal);

      const again = await createAppMigration({ cwd: root, name: "edit" });
      expect(again.file).toMatch(/edit/);
      // The same migration: the file name ends with the versions it connects.
      const versions = (file: string | undefined) =>
        /-[0-9a-f]{12}-[0-9a-f]{12}\.ts$/.exec(file!)![0];
      expect(versions(again.file)).toBe(versions(created.file));
      await generateApp({ cwd: root });
      expect((await createAppMigration({ cwd: root, name: "edit" })).changed).toBe(false);
    });

    it("needs no migration for a single-column index", async () => {
      const root = await baseline({ todos: plain });
      await writeSchema(root, { todos: `${plain}.indexOnly(["title"])` });
      await generateApp({ cwd: root });
      const created = await createAppMigration({ cwd: root, name: "index" });
      expect(created.file).toBeUndefined();
      expect(created.snapshot).toBeDefined();
      await generateApp({ cwd: root });
      expect((await createAppMigration({ cwd: root, name: "index" })).changed).toBe(false);
      expect(await stubs(root)).toEqual([]);
    });
  });

  // `generate` takes these edits without a migration, so nothing has made it
  // ask for `migrations create`: the next edit must still start from them.
  describe("the edit after one `generate` took without a migration", () => {
    const table = (columns = "", options = "") =>
      `s.table({ title: s.string(), done: s.boolean()${columns} }, {})${options}`;
    const N = ", n: s.string().optional()";
    const composite = '.compositeIndex(["done", "title"])';
    const cases: [name: string, migrated: boolean, first: string, next: string][] = [
      [
        "a composite index, then a column",
        true,
        composite,
        table(`${N}, m: s.int().optional()`, composite),
      ],
      [
        "a composite index, then a second one",
        true,
        composite,
        table(N, `${composite}.compositeIndex(["title", "done"])`),
      ],
      ["a composite index, then none", true, composite, table(`${N}, m: s.int().optional()`)],
      [
        "a single-column index, then a column",
        true,
        '.indexOnly(["title"])',
        table(`${N}, m: s.int().optional()`, '.indexOnly(["title"])'),
      ],
      [
        "a single-column index in an app without migrations, then a column",
        false,
        '.indexOnly(["title"])',
        table(N, '.indexOnly(["title"])'),
      ],
    ];

    /** The app after `first`: generated, `migrations create` never run for it. */
    async function generatedOnly(migrated: boolean, first: string): Promise<string> {
      const root = await baseline({ todos: table() });
      if (migrated) {
        await writeSchema(root, { todos: table(N) });
        await createAppMigration({ cwd: root, name: "add-n" });
        await generateApp({ cwd: root });
      }
      await writeSchema(root, { todos: table(migrated ? N : "", first) });
      await generateApp({ cwd: root });
      return root;
    }

    it.each(cases)("%s", async (_, migrated, first, next) => {
      const root = await generatedOnly(migrated, first);
      await writeSchema(root, { todos: next });
      const created = await createAppMigration({ cwd: root, name: "next" });
      expect(created.file).toBeDefined();
      expect(created.todos).toEqual([]);
      await generateApp({ cwd: root });
      expect((await createAppMigration({ cwd: root, name: "again" })).changed).toBe(false);
    });

    it.each([
      ["a composite index", composite, true],
      ["a single-column index", '.indexOnly(["title"])', true],
      ["a single-column index in an app without migrations", '.indexOnly(["title"])', false],
    ] as const)("still suggests renaming the table after %s", async (_, index, migrated) => {
      const root = await generatedOnly(migrated, index);
      await writeSchema(root, { tasks: table(migrated ? N : "", index) });
      const created = await createAppMigration({ cwd: root, name: "rename" });
      const stub = (await stubs(root)).find((file) => file.includes("rename"))!;
      const texts = await Promise.all(
        (await stubs(root)).map((file) => stubText(root, join(root, "migrations", file))),
      );
      expect(stub).toBeDefined();
      expect(texts.join("\n")).toContain('tasks: m.renameTableFrom("todos")');
      expect(created.changed).toBe(true);
    });

    it("records an encrypted app's declarations with its version", async () => {
      const { root } = await createWorkspace();
      const write = (columns: string, index = "") =>
        writeFile(
          join(root, "schema.ts"),
          `import { schema as s } from "jazz-tools";
export const schema = s.defineSchema({
  notes: s.table({ title: s.string().encrypted(), rank: s.int()${columns} }, {}, { space: "id" })${index},
});
const { definePermissions, isMember } = schema;
export const permissions = definePermissions({
  notes: { read: (note) => isMember("notes", note.id) },
});
`,
        );
      const index = '.compositeIndex(["rank", "$createdAt"])';
      const M = ", m: s.string().optional().encrypted()";
      await write("");
      await generateApp({ cwd: root });
      await write(M);
      await createAppMigration({ cwd: root, name: "add-m" });
      await generateApp({ cwd: root });
      await write(M, index);
      await generateApp({ cwd: root });
      const before = await readdir(join(root, "migrations", "snapshots"));

      await write(`${M}, done: s.boolean().optional()`, index);
      await createAppMigration({ cwd: root, name: "add-done" });
      await generateApp({ cwd: root });
      const written = (await readdir(join(root, "migrations", "snapshots")))
        .filter((file) => !before.includes(file))
        .sort();
      expect(written).toHaveLength(4);
      const texts = await Promise.all(
        written
          .filter((file) => file.endsWith(".encryption.json"))
          .map((file) => readFile(join(root, "migrations", "snapshots", file), "utf8")),
      );
      expect(texts).toHaveLength(2);
      for (const text of texts) expect(text).toMatch(/"m":/);
      expect((await createAppMigration({ cwd: root, name: "again" })).changed).toBe(false);
    });
  });

  // #6776: a version is named by its content, so undoing an edit gives the
  // earlier version back, and a migration to it would close a loop.
  describe("undoing an edit that has a migration", () => {
    const EDITED =
      "s.table({ title: s.string(), done: s.boolean(), n: s.string().optional() }, {})";
    const GENERATED = ["jazz.app.json", "jazz.permissions.json", "jazz.generated.ts"];
    /** `migrations/` and the generated files, as version control keeps them. */
    async function committed(root: string): Promise<Record<string, string>> {
      const migrations = (await readdir(join(root, "migrations"), { recursive: true }))
        .filter((file) => /\.\w+$/.test(file))
        .map((file) => `migrations/${file}`);
      const texts: Record<string, string> = {};
      for (const file of [...GENERATED, ...migrations])
        texts[file] = await readFile(join(root, file), "utf8");
      return texts;
    }

    async function refusal(work: Promise<unknown>): Promise<string> {
      return work.then(
        () => {
          throw new Error("expected a refusal");
        },
        (error: Error) => error.message,
      );
    }

    /** What `generate` says after going back, which it takes. */
    async function note(root: string): Promise<string> {
      const { warnings } = await generateApp({ cwd: root });
      const said = warnings.filter((warning) => warning.includes("back at an earlier version"));
      expect(said).toHaveLength(1);
      return said[0]!;
    }

    /** Undoes an edit that was never deployed as the message says: restores what was committed. */
    async function follow(
      root: string,
      message: string,
      before: Record<string, string>,
    ): Promise<void> {
      // It can't know what was deployed, so it names no files to delete.
      expect(message).not.toMatch(/1\. Delete|snapshots\//);
      expect(message).toContain("every file in migrations/");
      const never = message.indexOf("Only if this edit was never deployed anywhere");
      expect(never).toBeGreaterThan(message.indexOf("every file in migrations/"));
      expect(message.slice(never)).toContain("restore migrations/ and the generated files");
      for (const file of Object.keys(await committed(root)))
        if (!(file in before)) await rm(join(root, file));
      for (const [file, text] of Object.entries(before)) await writeFile(join(root, file), text);
    }

    it("says how to undo one that was never deployed, and the steps work", async () => {
      const root = await baseline({ todos: TODOS });
      const before = await committed(root);
      await writeSchema(root, { todos: EDITED });
      await createAppMigration({ cwd: root, name: "add-n" });
      await generateApp({ cwd: root });
      const files = await stubs(root);

      await writeSchema(root, { todos: TODOS });
      const undo = await createAppMigration({ cwd: root, name: "undo" });
      expect(undo.changed).toBe(false);
      const message = await note(root);
      expect(undo.back).toBe(message);
      expect(await stubs(root)).toEqual(files);

      expect(message).toContain(
        "Keep every file in migrations/, and deploy: nothing else is needed.",
      );
      expect(message).toContain("Without version control, keep the files: that is always fine.");

      await follow(root, message, before);
      await generateApp({ cwd: root });
      expect((await createAppMigration({ cwd: root, name: "again" })).changed).toBe(false);
    });

    it("says so for a migration whose TODOs were never filled in", async () => {
      const root = await baseline({ todos: TODOS });
      const before = await committed(root);
      await writeSchema(root, {
        todos: "s.table({ title: s.string(), done: s.boolean(), priority: s.int() }, {})",
      });
      expect((await createAppMigration({ cwd: root, name: "add-priority" })).todos).toHaveLength(1);
      await writeSchema(root, { todos: TODOS });
      const message = await refusal(generateApp({ cwd: root }));
      // Without version control, finishing the migration is the way forward.
      expect(message).toMatch(/\.ts has 1 unresolved TODO.*"priority" needs an explicit default/);
      expect(message).toContain("Without version control, finish the migration.");
      await follow(root, message, before);
      await generateApp({ cwd: root });
    });

    it("undoes every version made since, also those without a migration", async () => {
      const root = await baseline({ todos: TODOS });
      const before = await committed(root);
      for (const [name, table] of [
        ["add-n", EDITED],
        ["index", `${EDITED}.indexOnly(["title"])`],
        ["add-m", EDITED.replace("n: s", "m: s.int().optional(), n: s")],
      ] as const) {
        await writeSchema(root, { todos: table });
        await createAppMigration({ cwd: root, name });
        await generateApp({ cwd: root });
      }
      await writeSchema(root, { todos: TODOS });
      const message = await note(root);
      await follow(root, message, before);
      expect(await stubs(root)).toEqual([]);
      expect(await readdir(join(root, "migrations", "snapshots"))).toHaveLength(1);
      await generateApp({ cwd: root });
    });

    it.each([
      ["added encryption", false],
      ["changed an encrypted app", true],
    ])("the steps work for an edit that %s", async (_, encrypted) => {
      const { root } = await createWorkspace();
      const write = (fields: string, encrypts: boolean) =>
        writeFile(
          join(root, "schema.ts"),
          `import { schema as s } from "jazz-tools";
export const schema = s.defineSchema({
  notes: s.table({ ${fields} }, {}${encrypts ? ', { space: "id" }' : ""}),
});
const { definePermissions, isMember } = schema;
export const permissions = definePermissions({
  notes: { read: ${encrypts ? '(note) => isMember("notes", note.id)' : "true"} },
});
`,
        );
      const columns = encrypted ? "title: s.string().encrypted()" : "title: s.string()";
      await write(columns, encrypted);
      await createAppMigration({ cwd: root, name: "initial" });
      await generateApp({ cwd: root });
      const before = await committed(root);
      await write(`${columns}, secret: s.string().optional().encrypted()`, true);
      await createAppMigration({ cwd: root, name: "add-secret" });
      await generateApp({ cwd: root });

      await write(columns, encrypted);
      const message = encrypted ? await note(root) : await refusal(generateApp({ cwd: root }));
      expect(message.includes("Put the edit back in schema.ts")).toBe(!encrypted);
      await follow(root, message, before);
      await generateApp({ cwd: root });
      expect((await createAppMigration({ cwd: root, name: "again" })).changed).toBe(false);
    });

    // beta.11 wrote only a snapshot for the index, so no migration leads from
    // the first version to the encrypted one.
    it("refuses going back past encryption where a version has only a snapshot", async () => {
      const { root } = await createWorkspace();
      const write = (fields: string, indexes = "", encrypts = false) =>
        writeFile(
          join(root, "schema.ts"),
          `import { schema as s } from "jazz-tools";
export const schema = s.defineSchema({
  notes: s.table({ ${fields} }, {}${encrypts ? ', { space: "id" }' : ""})${indexes},
});
const { definePermissions, isMember } = schema;
export const permissions = definePermissions({
  notes: { read: ${encrypts ? '(note) => isMember("notes", note.id)' : "true"} },
});
`,
        );
      const step = async (name: string) => {
        await createAppMigration({ cwd: root, name });
        await generateApp({ cwd: root });
      };
      const FIRST = "title: s.string()";
      const SECOND = `${FIRST}, n: s.string().optional()`;
      const INDEX = '.compositeIndex(["n", "title"])';
      await write(FIRST);
      await step("initial");
      await write(SECOND);
      await step("add-n");
      await write(SECOND, INDEX);
      await step("index");
      await write(`${SECOND}, secret: s.string().optional().encrypted()`, INDEX, true);
      await step("add-secret");
      // As beta.11 wrote it: no step for the index, and the next one leads on
      // from the version with it.
      const dir = join(root, "migrations");
      const [, index, secret] = (await stubs(root)).filter((file) => /-\w{12}\.ts$/.test(file));
      const [, before, indexed] = /-(\w{12})-(\w{12})\.ts$/.exec(index!)!;
      const text = await readFile(join(dir, secret!), "utf8");
      expect(text).toContain(`fromHash: "${before}"`);
      await rm(join(dir, index!));
      await rm(join(dir, secret!));
      await writeFile(
        join(dir, secret!.replace(before!, indexed!)),
        text.replace(before!, indexed!),
      );
      await generateApp({ cwd: root });

      await write(FIRST);
      const message = await refusal(createAppMigration({ cwd: root, name: "undo" }));
      expect(message).toContain("An app can't go back to a version from before it had encryption");
      expect(await refusal(generateApp({ cwd: root }))).toBe(message);
    });

    it("keeps a snapshot from before the undone edit", async () => {
      const root = await baseline({ todos: TODOS });
      // An index added and removed again: a snapshot each, no migration.
      for (const [name, table] of [
        ["index", `${TODOS}.indexOnly(["title"])`],
        ["no-index", TODOS],
      ] as const) {
        await writeSchema(root, { todos: table });
        await createAppMigration({ cwd: root, name });
        await generateApp({ cwd: root });
      }
      const before = await committed(root);
      const snapshots = () => readdir(join(root, "migrations", "snapshots"));
      const earlier = await snapshots();
      expect(earlier).toHaveLength(3);
      await writeSchema(root, { todos: EDITED });
      await createAppMigration({ cwd: root, name: "add-n" });
      await generateApp({ cwd: root });

      await writeSchema(root, { todos: TODOS });
      await follow(root, await note(root), before);
      expect(await snapshots()).toEqual(earlier);
      await generateApp({ cwd: root });
      expect((await createAppMigration({ cwd: root, name: "again" })).changed).toBe(false);
    });

    it("lists no files to delete when another branch leads to the same versions", async () => {
      const root = await baseline({ todos: TODOS });
      await writeSchema(root, { todos: EDITED });
      await createAppMigration({ cwd: root, name: "add-n" });
      const other = await baseline({
        todos: TODOS.replace("done: s", "p: s.string().optional(), done: s"),
      });
      await writeSchema(other, { todos: EDITED });
      await createAppMigration({ cwd: other, name: "other-branch" });
      await cp(join(other, "migrations"), join(root, "migrations"), { recursive: true });
      await writeSchema(root, { todos: TODOS });
      // The other branch's migration has a TODO: `p` may have become `n`.
      const refused = await refusal(generateApp({ cwd: root }));
      expect(refused).toContain("unresolved TODO");
      const [file] = (await stubs(root)).filter((name) => name.includes("other-branch"));
      const path = join(root, "migrations", file!);
      await writeFile(
        path,
        (await readFile(path, "utf8")).replace(
          /\/\/ TODO: Added.*/,
          '"n": m.add.string({ default: null }),\n"p": m.drop.string({ backwardsDefault: null }),',
        ),
      );
      const { back } = await createAppMigration({ cwd: root, name: "undo" });
      // Filled in, it still starts from a version that nothing here leads to.
      const message = await refusal(generateApp({ cwd: root }));
      expect(message).toContain("The server takes only one first version");
      for (const said of [back, refused]) expect(said).toContain("Keep every file in migrations/");
      for (const said of [back, refused, message]) expect(said).not.toContain("1. Delete");
    });

    it("takes undoing one together with a column reorder, from the version before it", async () => {
      const root = await baseline({ todos: TODOS });
      await writeSchema(root, { todos: EDITED });
      await createAppMigration({ cwd: root, name: "add-n" });
      await generateApp({ cwd: root });
      await writeSchema(root, { todos: "s.table({ done: s.boolean(), title: s.string() }, {})" });
      // Rows of the version before the undone edit pass as they are.
      const undo = await createAppMigration({ cwd: root, name: "undo" });
      expect(undo.changed).toBe(true);
      expect(undo.file).toBeUndefined();
      await generateApp({ cwd: root });
    });

    it("refuses that where beta.11 led a migration on from the undone edit, as the server does", async () => {
      const root = await baseline({ todos: TODOS });
      await writeSchema(root, { todos: EDITED });
      await createAppMigration({ cwd: root, name: "add-n" });
      await generateApp({ cwd: root });
      // The migration beta.11 wrote: from the edited version to the reordered one.
      const reordered = "s.table({ done: s.boolean(), title: s.string() }, {})";
      const other = await baseline({ todos: EDITED });
      await writeSchema(other, { todos: reordered });
      await createAppMigration({ cwd: other, name: "undo" });
      const [undo] = await stubs(other);
      await cp(join(other, "migrations", undo!), join(root, "migrations", undo!));
      await writeSchema(root, { todos: reordered });
      const message = await refusal(generateApp({ cwd: root }));
      expect(message).toContain("refuses such a history as a cycle");
    });
  });

  // Rust's diff (jazz-napi `migrationDiff`) decides the steps; TS only renders them.
  it("refuses moving a kept column's reference to another table", async () => {
    const tables = (target: string) => ({
      lists: "s.table({ name: s.string() }, {})",
      boards: "s.table({ name: s.string() }, {})",
      todos: `s.table({ title: s.string(), parent: s.uuid() }, { parentRel: s.rel(${JSON.stringify(target)}, "parent") })`,
    });
    const root = await baseline(tables("lists"));
    await writeSchema(root, tables("boards"));
    await expect(createAppMigration({ cwd: root, name: "move-parent" })).rejects.toThrow(
      /Moving the reference of column `todos.parent` from lists to boards is not supported yet/,
    );
    expect(await stubs(root)).toEqual([]);
  });

  it("says what changed when rows pass unchanged, and the stub loads", async () => {
    const root = await baseline({
      notes: 's.table({ title: s.string(), branch: s.string().default("main") }, {})',
    });
    await writeSchema(root, {
      notes:
        's.table({ title: s.string(), branch: s.string().default("main") }, {}).branchBy("branch")',
    });
    const created = await createAppMigration({ cwd: root, name: "branch-by" });
    const stub = await stubText(root, created.file);
    expect(stub).toContain("// Rows pass unchanged: only branchBy changed.");
    expect(created.todos).toEqual([]);
    await generateApp({ cwd: root });
    const app = JSON.parse(await readFile(join(root, "jazz.app.json"), "utf8"));
    expect(app.migrations).toHaveLength(1);
  });

  // A deployment refuses to change a row's branch columns, so create refuses first.
  it("refuses removing branchBy or changing a branch column's default", async () => {
    const notes = (branchBy: boolean, branchDefault: string) =>
      `s.table({ title: s.string(), branch: s.string().default(${JSON.stringify(branchDefault)}) }, {})` +
      (branchBy ? '.branchBy("branch")' : "");
    const root = await baseline({ notes: notes(true, "main") });
    await writeSchema(root, { notes: notes(false, "main") });
    await expect(createAppMigration({ cwd: root, name: "unbranch" })).rejects.toThrow(
      /Removing `branch` from the branchBy of table `notes` is not supported/,
    );
    await writeSchema(root, { notes: notes(true, "draft") });
    await expect(createAppMigration({ cwd: root, name: "draft" })).rejects.toThrow(
      /Changing the default of branch column `notes.branch` is not supported/,
    );
    expect(await stubs(root)).toEqual([]);
  });

  it("writes createTables and dropTables for added and removed tables", async () => {
    const root = await baseline({
      todos: TODOS,
      tags: "s.table({ label: s.string() }, {})",
    });
    await writeSchema(root, {
      todos: TODOS,
      projects: "s.table({ name: s.string(), archived: s.boolean() }, {})",
    });
    const created = await createAppMigration({ cwd: root, name: "projects-not-tags" });
    const stub = await stubText(root, created.file);
    expect(stub).toMatch(/createTables: \{\s*"projects": true,?\s*\}/);
    expect(stub).toMatch(/dropTables: \{\s*"tags": true,?\s*\}/);
    expect(stub).not.toContain("renameTables");
  });

  it("suggests renameTables for a single exact table rename", async () => {
    const root = await baseline({ todos: TODOS });
    await writeSchema(root, { tasks: TODOS });
    const created = await createAppMigration({ cwd: root, name: "rename" });
    const stub = await stubText(root, created.file);
    expect(stub).toMatch(/renameTables: \{\s*tasks: m\.renameTableFrom\("todos"\),?\s*\}/);
    expect(stub).not.toContain("createTables");
    expect(stub).not.toContain("dropTables");
  });

  it("suggests renameTables for several exact, unambiguous table renames", async () => {
    const root = await baseline({
      todos: TODOS,
      tags: "s.table({ label: s.string() }, {})",
    });
    await writeSchema(root, {
      tasks: TODOS,
      labels: "s.table({ label: s.string() }, {})",
    });
    const created = await createAppMigration({ cwd: root, name: "renames" });
    const stub = await stubText(root, created.file);
    expect(stub).toContain('tasks: m.renameTableFrom("todos")');
    expect(stub).toContain('labels: m.renameTableFrom("tags")');
  });

  it("keeps duplicate-shape table changes as add and drop instead of guessing a rename", async () => {
    const root = await baseline({
      first: "s.table({ label: s.string() }, {})",
      second: "s.table({ label: s.string() }, {})",
    });
    await writeSchema(root, {
      third: "s.table({ label: s.string() }, {})",
      fourth: "s.table({ label: s.string() }, {})",
    });
    const created = await createAppMigration({ cwd: root, name: "ambiguous" });
    const stub = await stubText(root, created.file);
    expect(stub).not.toContain("renameTableFrom");
    expect(stub).toMatch(/createTables:/);
    expect(stub).toMatch(/dropTables:/);
  });

  it("names the stub after --name and refuses a name it can't use", async () => {
    const root = await baseline({ todos: TODOS });
    await writeSchema(root, {
      todos: "s.table({ title: s.string(), done: s.boolean(), due: s.timestamp().optional() }, {})",
    });
    const created = await createAppMigration({ cwd: root, name: "add-due-date" });
    expect(created.file).toMatch(/add-due-date[^/\\]*\.ts$/);
    await expect(createAppMigration({ cwd: root, name: "" })).rejects.toThrow(/--name <name>/);
  });

  it("refuses changing a kept column's type", async () => {
    const root = await baseline({ todos: TODOS });
    await writeSchema(root, { todos: "s.table({ title: s.int(), done: s.boolean() }, {})" });
    await expect(createAppMigration({ cwd: root, name: "int-title" })).rejects.toThrow(/title/);
    expect(await stubs(root)).toEqual([]);
  });

  it("asks for a dropped required column's backwardsDefault", async () => {
    const root = await baseline({ todos: TODOS });
    await writeSchema(root, { todos: "s.table({ title: s.string() }, {})" });
    const created = await createAppMigration({ cwd: root, name: "drop-done" });
    expect(created.todos).toEqual([
      expect.stringMatching(/Removed required column "done" needs an explicit backwardsDefault/),
    ]);
  });

  it("writes a complete migration for a defaulted bigint counter column", async () => {
    const root = await baseline({ todos: TODOS });
    await writeSchema(root, {
      todos:
        's.table({ title: s.string(), done: s.boolean(), views: s.bigint().default(0n).merge("counter") }, {})',
    });
    const created = await createAppMigration({ cwd: root, name: "views" });
    expect(created.todos).toEqual([]);
    expect(await stubText(root, created.file)).toMatch(
      /"?views"?: m\.add\.bigint\(\{ default: 0n \}\)/,
    );
    await generateApp({ cwd: root });
    const app = JSON.parse(await readFile(join(root, "jazz.app.json"), "utf8"));
    expect(app.migrations[0].migrate.todos.views).toEqual({ add: "bigint", default: "0" });
  });

  it("refuses in generate a step a deploy would refuse, naming the column", async () => {
    const root = await baseline({ todos: TODOS });
    await writeSchema(root, {
      todos: "s.table({ title: s.string(), done: s.boolean(), notes: s.string().optional() }, {})",
    });
    const created = await createAppMigration({ cwd: root, name: "notes" });
    const stub = await stubText(root, created.file);
    // Hand-edited to add the wrong column: the lens no longer leads to the schema.
    await writeFile(created.file!, stub.replace(/"?notes"?: m\.add/, '"memo": m.add'));
    await expect(generateApp({ cwd: root })).rejects.toThrow(/notes/);
  });

  it("offers a same-shape column as a rename, which keeps its values once chosen", async () => {
    const root = await baseline({ todos: TODOS });
    await writeSchema(root, { todos: "s.table({ name: s.string(), done: s.boolean() }, {})" });
    const created = await createAppMigration({ cwd: root, name: "rename-title" });
    expect(created.todos).toEqual([
      expect.stringContaining('Added column "name" may be a rename of "title"'),
    ]);
    const stub = await stubText(root, created.file);
    expect(stub).toContain('m.renameFrom("title")');
    expect(stub).not.toMatch(/m\.(add|drop)\.string\(/);
    await expect(generateApp({ cwd: root })).rejects.toThrow(/may be a rename of "title"/);

    await writeFile(
      created.file!,
      stub
        .split("\n")
        .map((line) =>
          UNFILLED_STUB_TODO.test(line) ? '      "name": m.renameFrom("title"),' : line,
        )
        .join("\n"),
    );
    await generateApp({ cwd: root });
    const app = JSON.parse(await readFile(join(root, "jazz.app.json"), "utf8"));
    expect(app.migrations[0].migrate.todos).toEqual({ name: { renameFrom: "title" } });
  });

  it("doesn't offer a rename for a column of another shape", async () => {
    const root = await baseline({ todos: TODOS });
    await writeSchema(root, { todos: "s.table({ count: s.int(), done: s.boolean() }, {})" });
    const created = await createAppMigration({ cwd: root, name: "count-not-title" });
    const stub = await stubText(root, created.file);
    expect(stub).not.toContain("renameFrom");
    expect(created.todos.join("\n")).not.toContain("may be a rename");
  });
});
