/**
 * An app that goes back to an earlier version of its schema after deploying a
 * later one (#6776): on one store it runs v1, v2, v1 again beside a client
 * still on v2, v2 again, and a different edit made from v1. No row or value
 * may be lost on the way.
 */
import { readFile, readdir, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { createCliFixtures } from "../tests/cli/fixtures.js";
import type { AppPermissionsFile } from "./backend/create-jazz.js";
import { createJazzClient } from "./backend/index.js";
import { createAppMigration, generateApp } from "./dev/project.js";
import { startTestJazz, testApp, type TestJazz } from "./testing/index.js";

const { createWorkspace } = createCliFixtures(import.meta.url);
const ALLOW = { read: "true", insert: "true", update: "true", delete: "true" };

const GENERATED = ["jazz.app.json", "jazz.permissions.json", "jazz.generated.ts"];

type Row = Record<string, unknown>;
const parse = (text: string) => testApp(text);
type App = ReturnType<typeof parse>;

const servers: TestJazz[] = [];
const sessions: { close(): Promise<unknown> }[] = [];
afterEach(async () => {
  await Promise.all(sessions.splice(0).map((session) => session.close()));
  await Promise.all(servers.splice(0).map((server) => server.stop()));
});

class Project {
  server?: TestJazz;
  constructor(readonly root: string) {}

  static async create(tables: string): Promise<Project> {
    const project = new Project((await createWorkspace()).root);
    await project.edit(tables);
    await project.generate();
    return project;
  }

  async edit(tables: string): Promise<void> {
    await writeFile(
      join(this.root, "schema.ts"),
      `import { schema as s } from "jazz-tools";
export const schema = s.defineSchema({ ${tables} });
`,
    );
  }

  async generate(): Promise<string[]> {
    const { warnings } = await generateApp({ cwd: this.root });
    await generateApp({ cwd: this.root, check: true });
    return warnings;
  }

  create() {
    return createAppMigration({ cwd: this.root, name: "next" });
  }

  /** Edits, writes the migration, fills it in and generates. */
  async migrate(tables: string, fill?: readonly [RegExp, string]): Promise<void> {
    await this.edit(tables);
    const { file } = await this.create();
    if (file && fill) await writeFile(file, (await readFile(file, "utf8")).replace(...fill));
    await this.generate();
  }

  /** Goes to a version the app had: nothing is written for it. */
  async goTo(tables: string): Promise<string[]> {
    const files = await this.files();
    await this.edit(tables);
    expect((await this.create()).changed).toBe(false);
    const warnings = await this.generate();
    expect(await this.files()).toEqual(files);
    return warnings;
  }

  async files(): Promise<string[]> {
    return (await readdir(join(this.root, "migrations"), { recursive: true })).sort();
  }

  /** `schema.ts`, `migrations/` and the generated files, as version control keeps them. */
  async commit(): Promise<Record<string, string>> {
    const migrations = (await this.files())
      .filter((file) => /\.\w+$/.test(file))
      .map((file) => `migrations/${file}`);
    const texts: Record<string, string> = {};
    for (const file of ["schema.ts", ...GENERATED, ...migrations])
      texts[file] = await readFile(join(this.root, file), "utf8");
    return texts;
  }

  /** Restores a commit's files, without those added since. */
  async checkOut(commit: Record<string, string>): Promise<void> {
    for (const file of Object.keys(await this.commit()))
      if (!(file in commit)) await rm(join(this.root, file));
    for (const [file, text] of Object.entries(commit)) await writeFile(join(this.root, file), text);
    await this.generate();
  }

  /**
   * `migrations create` records a version that keeps every row with a
   * migration of its own, and leads the next one from the version before.
   * Beta.11 recorded nothing, and led the next one from it.
   */
  async asBeta11Wrote(): Promise<void> {
    const dir = join(this.root, "migrations");
    const [, recorded, next] = (await this.files()).filter((file) => file.endsWith(".ts"));
    const [, before, unwritten] = /-(\w{12})-(\w{12})\.ts$/.exec(recorded!)!;
    const text = await readFile(join(dir, next!), "utf8");
    expect(text).toContain(`fromHash: "${before}"`);
    await rm(join(dir, recorded!));
    await rm(join(dir, next!));
    await writeFile(
      join(dir, next!.replace(before!, unwritten!)),
      text.replace(before!, unwritten!),
    );
    await this.generate();
  }

  text(): Promise<string> {
    return readFile(join(this.root, "jazz.app.json"), "utf8");
  }

  /** Deploys over the last version (or to a store of its own) and opens a client on it. */
  async deploy(fresh = false): Promise<Client> {
    const app = parse(await this.text());
    const names = Object.keys(JSON.parse(await this.text()).tables);
    const permissions: AppPermissionsFile = {
      format: 1,
      tables: Object.fromEntries(names.map((name) => [name, ALLOW])),
    };
    if (this.server && !fresh) await this.server.redeploy({ app, permissions });
    else {
      const server = await startTestJazz({ app, permissions });
      servers.push(server);
      if (fresh) return client(server, app, permissions);
      this.server = server;
    }
    return client(this.server!, app, permissions);
  }
}

type Client = Awaited<ReturnType<typeof client>>;

/** A user's own client of this version, which stays on it when the app redeploys. */
async function client(server: TestJazz, app: App, permissions: AppPermissionsFile) {
  const login = await server.as(`user-${sessions.length}`);
  let stored: string | null = null;
  const session = await createJazzClient({
    app,
    permissions,
    appId: server.appId,
    serverUrl: login.serverUrl,
    driver: { type: "memory" },
    store: {
      read: async () => stored,
      update: async (transform) => void (stored = transform(stored)),
    },
  });
  sessions.push(session);
  await session.refresh();
  const { db } = session;
  const tables = app as unknown as Record<string, never>;
  return {
    async insert(table: string, row: Row, id?: string): Promise<string> {
      const write = db.insert(tables[table]!, row as never, id ? { id } : undefined);
      await write.wait({ tier: "global" });
      return (write.value as { id: string }).id;
    },
    async update(table: string, id: string, row: Row): Promise<void> {
      await db.update(tables[table]!, id, row as never).wait({ tier: "global" });
    },
    /** The title of each todo's list, by the todo's. */
    async lists(): Promise<(string | null)[]> {
      const { todos } = app as unknown as {
        todos: { include(relations: { list: true }): { orderBy(column: string): never } };
      };
      const rows = await db.all(todos.include({ list: true }).orderBy("title"), { tier: "remote" });
      return (rows as { list: Row | null }[]).map(({ list }) => (list?.title as string) ?? null);
    },
    /** The table's rows without ids, by title. */
    async rows(table = "todos"): Promise<Row[]> {
      const rows = (await db.all(tables[table]!, { tier: "remote" })) as Row[];
      return rows
        .map(({ id: _, ...row }) => row)
        .sort((a, b) => String(a.title).localeCompare(String(b.title)));
    },
  };
}

const todos = (columns = "", after = "") =>
  `todos: s.table({ title: s.string()${columns} }, {})${after}`;
const INDEX = '.compositeIndex(["n", "title"])';
const OTHER_INDEX = '.compositeIndex(["title", "n"])';
const TODO = /\/\/ TODO.*/;

interface Case {
  v1: string;
  v2: string;
  fill?: readonly [RegExp, string];
  /** The columns of a row written under v1, as each version reads them. */
  one: { write: Row; v1: Row; v2: Row };
  /** The same of a row written under v2. */
  two: { write: Row; v1: Row; v2: Row };
  /** The table that has v2's rows, where that isn't `todos`. */
  table2?: string;
}

const same = (row: Row) => ({ write: row, v1: row, v2: row });

const CASES: Record<string, Case> = {
  "an added optional column": {
    v1: todos(),
    v2: todos(", n: s.string().optional()"),
    one: { write: {}, v1: {}, v2: { n: null } },
    two: { write: { n: "x" }, v1: {}, v2: { n: "x" } },
  },
  "an added required column": {
    v1: todos(),
    v2: todos(", n: s.int()"),
    fill: [TODO, '"n": m.add.int({ default: 7 }),'],
    one: { write: {}, v1: {}, v2: { n: 7 } },
    two: { write: { n: 1 }, v1: {}, v2: { n: 1 } },
  },
  "a dropped column": {
    v1: todos(", n: s.string()"),
    v2: todos(),
    fill: [TODO, '"n": m.drop.string({ backwardsDefault: "none" }),'],
    one: { write: { n: "x" }, v1: { n: "x" }, v2: {} },
    two: { write: {}, v1: { n: "none" }, v2: {} },
  },
  "a renamed column": {
    v1: todos(", n: s.string().optional()"),
    v2: todos(", m: s.string().optional()"),
    fill: [TODO, '"m": m.renameFrom("n"),'],
    one: { write: { n: "x" }, v1: { n: "x" }, v2: { m: "x" } },
    two: { write: { m: "y" }, v1: { n: "y" }, v2: { m: "y" } },
  },
  "a renamed table": {
    v1: todos(),
    v2: "tasks: s.table({ title: s.string() }, {})",
    fill: [TODO, ""],
    table2: "tasks",
    one: same({}),
    two: same({}),
  },
  "an added enum variant": {
    v1: todos(', kind: s.enum("a", "b")'),
    v2: todos(', kind: s.enum("a", "b", "c")'),
    one: same({ kind: "a" }),
    // v1's types don't list it: the app must expect a value it doesn't know.
    two: same({ kind: "c" }),
  },
  "an added counter": {
    v1: todos(),
    v2: todos(', n: s.int().merge("counter")'),
    fill: [TODO, '"n": m.add.int({ default: 0 }),'],
    one: { write: {}, v1: {}, v2: { n: 0 } },
    two: { write: { n: 5 }, v1: {}, v2: { n: 5 } },
  },
  "a number made a counter": {
    v1: todos(", n: s.int()"),
    v2: todos(', n: s.int().merge("counter")'),
    one: same({ n: 1 }),
    two: same({ n: 2 }),
  },
  "a counter made a number": {
    v1: todos(', n: s.int().merge("counter")'),
    v2: todos(", n: s.int()"),
    one: same({ n: 1 }),
    two: same({ n: 2 }),
  },
  "an optional column made required": {
    v1: todos(", n: s.int().optional()"),
    v2: todos(", n: s.int()"),
    fill: [TODO, '"n": m.require({ default: 7 }),'],
    one: { write: {}, v1: { n: null }, v2: { n: 7 } },
    two: same({ n: 1 }),
  },
  "an added composite index": {
    v1: todos(", n: s.int()"),
    v2: todos(", n: s.int()", '.compositeIndex(["n", "title"])'),
    one: same({ n: 1 }),
    two: same({ n: 2 }),
  },
  "a removed composite index": {
    v1: todos(", n: s.int()", '.compositeIndex(["n", "title"])'),
    v2: todos(", n: s.int()"),
    one: same({ n: 1 }),
    two: same({ n: 2 }),
  },
};

describe("going back from", () => {
  it.each(Object.entries(CASES))(
    "%s keeps every row and value",
    async (_, { v1, v2, fill, one, two, table2 = "todos" }) => {
      const project = await Project.create(v1);
      const first = await project.deploy();
      await first.insert("todos", { title: "1", ...one.write });

      await project.migrate(v2, fill);
      const secondText = await project.text();
      const second = await project.deploy();
      await second.insert(table2, { title: "2", ...two.write });
      const onTwo = [
        { title: "1", ...one.v2 },
        { title: "2", ...two.v2 },
      ];
      expect(await second.rows(table2)).toEqual(onTwo);

      await project.goTo(v1);
      const back = await project.deploy();
      expect(await back.rows()).toEqual([
        { title: "1", ...one.v1 },
        { title: "2", ...two.v1 },
      ]);
      const three = await back.insert("todos", { title: "3", ...one.write });
      // A client that hasn't reloaded yet is still on v2.
      await second.insert(table2, { title: "4", ...two.write });
      expect(await back.rows()).toHaveLength(4);
      await back.update("todos", three, { title: "3" });

      await project.goTo(v2);
      expect(await project.text()).toBe(secondText);
      const again = await project.deploy();
      const all = [...onTwo, { title: "3", ...one.v2 }, { title: "4", ...two.v2 }];
      expect(await again.rows(table2)).toEqual(all);

      // A different edit from v1, beside v2.
      await project.goTo(v1);
      await project.migrate(
        v1.replace("title: s.string()", "title: s.string(), z: s.int().optional()"),
      );
      const beside = await project.deploy();
      expect(await beside.rows()).toHaveLength(4);
      await beside.insert("todos", { title: "5", z: 5, ...one.write });
      expect(await second.rows(table2)).toHaveLength(5);
      expect(await (await project.deploy(true)).rows()).toEqual([]);
    },
    60_000,
  );
});

describe("a deployed m.require default", () => {
  it("can't change, and a deploy says which column has which default", async () => {
    const project = await Project.create(todos(", n: s.int().optional()"));
    await (await project.deploy()).insert("todos", { title: "1" });
    await project.migrate(todos(", n: s.int()"), [TODO, '"n": m.require({ default: 3 }),']);
    const second = await project.deploy();
    expect(await second.rows()).toEqual([{ title: "1", n: 3 }]);

    const deployed = await project.commit();
    const file = Object.keys(deployed).find((name) => /^migrations\/[^/]*-\w{12}\.ts$/.test(name))!;
    const edited = deployed[file]!.replace("default: 3", "default: 5");
    expect(edited).not.toBe(deployed[file]);
    await writeFile(join(project.root, file), edited);
    await project.generate();
    await expect(project.deploy()).rejects.toThrow(
      /deployed with `m\.require\(\{ default: 3 \}\)` for `todos\.n`, and can't change it to 5/,
    );
    expect(await second.rows()).toEqual([{ title: "1", n: 3 }]);

    await project.checkOut(deployed);
    expect(await (await project.deploy()).rows()).toEqual([{ title: "1", n: 3 }]);
  }, 60_000);

  it("deploys again unchanged, whatever its type", async () => {
    const columns = (suffix: (value: string) => string) =>
      Object.entries({
        "s.int()": "-1",
        "s.float()": "0.1",
        "s.boolean()": "true",
        "s.string()": '"é"',
        's.enum("a", "b")': '"b"',
        "s.timestamp()": "new Date(1700000000123)",
        "s.array(s.int())": "[1, 2]",
        "s.bytes()": "new Uint8Array([0, 255])",
      })
        .map(([type, value], index) => `, c${index}: ${type}${suffix(value)}`)
        .join("");
    const project = await Project.create(todos(columns(() => ".optional()")));
    await (await project.deploy()).insert("todos", { title: "1" });
    await project.migrate(todos(columns((value) => `.default(${value})`)));
    const [before] = await (await project.deploy()).rows();
    expect(Object.values(before!)).not.toContain(null);
    expect(await (await project.deploy()).rows()).toEqual([before]);
  }, 60_000);
});

describe("a foreign key made required", () => {
  it("points a null to the default row, once that exists", async () => {
    const inbox = "00000000-0000-4000-8000-0000000000aa";
    const tables = (optional: string) =>
      `lists: s.table({ title: s.string() }, {}),
       todos: s.table({ title: s.string(), listId: s.uuid()${optional} }, { list: s.rel("lists", "listId") })`;
    const project = await Project.create(tables(".optional()"));
    const first = await project.deploy();
    const work = await first.insert("lists", { title: "Work" });
    await first.insert("todos", { title: "1" });
    await first.insert("todos", { title: "2", listId: work });
    await project.edit(tables(""));
    const { file } = await project.create();
    const stub = await readFile(file!, "utf8");
    expect(stub).toContain('the id of the "lists" row its nulls point to');
    await writeFile(file!, stub.replace(TODO, `"listId": m.require({ default: "${inbox}" }),`));
    await project.generate();

    const second = await project.deploy();
    expect(await second.rows()).toEqual([
      { title: "1", listId: inbox },
      { title: "2", listId: work },
    ]);
    expect(await second.lists()).toEqual([null, "Work"]);
    await second.insert("lists", { title: "Inbox" }, inbox);
    expect(await second.lists()).toEqual(["Inbox", "Work"]);
    expect(await first.rows()).toMatchObject([{ listId: null }, { listId: work }]);
  }, 60_000);
});

describe("an app that went back", () => {
  it("starts a later column of the same name empty, beside clients on the undone one", async () => {
    const project = await Project.create(todos());
    await (await project.deploy()).insert("todos", { title: "1" });
    await project.migrate(todos(", n: s.string().optional()"));
    const undone = await project.deploy();
    await undone.insert("todos", { title: "2", n: "undone" });

    await project.goTo(todos());
    await project.migrate(todos(", n: s.int().optional()"));
    const beside = await project.deploy();
    await beside.insert("todos", { title: "3", n: 3 });
    await undone.insert("todos", { title: "4", n: "still open" });
    expect(await beside.rows()).toEqual([
      { title: "1", n: null },
      { title: "2", n: null },
      { title: "3", n: 3 },
      { title: "4", n: null },
    ]);
    expect(await undone.rows()).toEqual([
      { title: "1", n: null },
      { title: "2", n: "undone" },
      { title: "3", n: null },
      { title: "4", n: "still open" },
    ]);

    // And on from there, which leads on from the new edit alone.
    await project.migrate(todos(", n: s.int().optional(), o: s.string().optional()"));
    const on = await project.deploy();
    await on.insert("todos", { title: "5", n: 5, o: "x" });
    expect((await on.rows()).map(({ n }) => n)).toEqual([null, null, 3, null, 5]);
    expect(await undone.rows()).toHaveLength(5);
  });

  it.each([
    ["a number made a counter", "", '.merge("counter")'],
    ["a counter made a number", '.merge("counter")', ""],
  ])(
    "undoes %s, with updates from both versions",
    async (_, one, two) => {
      const v1 = todos(`, n: s.int()${one}`);
      const v2 = todos(`, n: s.int()${two}`);
      const project = await Project.create(v1);
      const first = await project.deploy();
      const id = await first.insert("todos", { title: "1", n: 100 });
      await first.update("todos", id, { n: 101 });

      await project.migrate(v2);
      const second = await project.deploy();
      expect(await second.rows()).toEqual([{ title: "1", n: 101 }]);
      await second.update("todos", id, { n: 102 });

      await project.goTo(v1);
      const back = await project.deploy();
      expect(await back.rows()).toEqual([{ title: "1", n: 102 }]);
      await back.update("todos", id, { n: 103 });
      // Still on v2.
      expect(await second.rows()).toEqual([{ title: "1", n: 103 }]);
      await second.update("todos", id, { n: 104 });
      expect(await back.rows()).toEqual([{ title: "1", n: 104 }]);

      await project.goTo(v2);
      const again = await project.deploy();
      expect(await again.rows()).toEqual([{ title: "1", n: 104 }]);
      await again.update("todos", id, { n: 105 });
      expect(await back.rows()).toEqual([{ title: "1", n: 105 }]);
    },
    60_000,
  );

  it("goes back over two versions, one of them an index alone, and forward to either", async () => {
    const versions = [
      todos(", n: s.int()"),
      todos(", n: s.int()", '.compositeIndex(["n", "title"])'),
      todos(", n: s.int(), m: s.string().optional()", '.compositeIndex(["n", "title"])'),
    ] as const;
    const project = await Project.create(versions[0]);
    await (await project.deploy()).insert("todos", { title: "0", n: 0 });
    await project.migrate(versions[1]);
    await (await project.deploy()).insert("todos", { title: "1", n: 1 });
    await project.migrate(versions[2]);
    await (await project.deploy()).insert("todos", { title: "2", n: 2, m: "kept" });
    for (const [title, version] of [
      ["3", 0],
      ["4", 2],
      ["5", 1],
      ["6", 0],
      ["7", 1],
      ["8", 2],
    ] as const) {
      await project.goTo(versions[version]);
      const client = await project.deploy();
      await client.insert("todos", { title, n: 1 });
      const rows = await client.rows();
      expect(rows).toHaveLength(Number(title) + 1);
      if (version === 2) expect(rows[2]).toEqual({ title: "2", n: 2, m: "kept" });
      expect(await (await project.deploy(true)).rows()).toEqual([]);
    }
  });

  // #6777: the migration must lead on from the earlier version, as one from
  // the undone version would close a loop.
  it("takes an edit undone together with a column reorder", async () => {
    const project = await Project.create(todos(", n: s.int()"));
    await (await project.deploy()).insert("todos", { title: "1", n: 1 });
    await project.migrate(todos(", n: s.int(), m: s.string().optional()"));
    const undone = await project.deploy();
    await undone.insert("todos", { title: "2", n: 2, m: "kept" });

    await project.migrate("todos: s.table({ n: s.int(), title: s.string() }, {})");
    const reordered = await project.deploy();
    await reordered.insert("todos", { title: "3", n: 3 });
    expect(await reordered.rows()).toEqual([
      { title: "1", n: 1 },
      { title: "2", n: 2 },
      { title: "3", n: 3 },
    ]);
    expect(await undone.rows()).toEqual([
      { title: "1", n: 1, m: null },
      { title: "2", n: 2, m: "kept" },
      { title: "3", n: 3, m: null },
    ]);
    expect(await (await project.deploy(true)).rows()).toEqual([]);
  });

  // Up to beta.11, `migrations create` wrote only a snapshot for a change that
  // keeps every row, so no migration joins that version to the one before it.
  // Stores hold the step between them, and going back must ship the same one.
  it.each([
    ["an index", (columns: string) => todos(`, m: s.int().optional()${columns}`, INDEX)],
    [
      "reordered columns",
      (columns: string) =>
        `todos: s.table({ m: s.int().optional()${columns}, title: s.string() }, {})`,
    ],
  ])(
    "goes back past %s that beta.11 wrote no migration for",
    async (_, changed) => {
      const N = ", n: s.string().optional()";
      const M = ", m: s.int().optional()";
      const versions = [todos(M), todos(M + N), changed(N), changed(`${N}, o: s.int().optional()`)];
      const project = await Project.create(versions[0]!);
      await (await project.deploy()).insert("todos", { title: "0" });
      for (const [index, tables] of versions.slice(1).entries()) {
        await project.migrate(tables);
        if (index === 2) await project.asBeta11Wrote();
        await (await project.deploy()).insert("todos", { title: String(index + 1), n: "x" });
      }

      let count = versions.length;
      for (const index of [1, 0, 3, 2, 0]) {
        await project.goTo(versions[index]!);
        const client = await project.deploy();
        await client.insert("todos", { title: String(count) });
        const rows = await client.rows();
        expect(rows).toHaveLength(++count);
        if (index > 0) expect(rows.slice(0, 4).map(({ n }) => n)).toEqual([null, "x", "x", "x"]);
      }
      // A new change of the same kind, from the version before the gap.
      await project.goTo(versions[1]!);
      await project.migrate(todos(M + N, OTHER_INDEX));
      expect(await (await project.deploy()).rows()).toHaveLength(count);
      expect(await (await project.deploy(true)).rows()).toEqual([]);
    },
    60_000,
  );

  it("says so once: to keep the files, and names none to delete", async () => {
    const project = await Project.create(todos());
    await project.migrate(todos(", n: s.int().optional()"));
    const said = (warnings: string[]) =>
      warnings.filter((warning) => warning.includes("back at an earlier version"));
    const [note] = said(await project.goTo(todos()));
    expect(note).toContain("Keep every file in migrations/, and deploy: nothing else is needed.");
    expect(note).toContain("Without version control, keep the files: that is always fine.");
    expect(note!.indexOf("Only if this edit was never deployed anywhere")).toBeGreaterThan(
      note!.indexOf("Keep every file"),
    );
    expect(note).not.toMatch(/delete/i);
    expect(said(await project.generate())).toEqual([]);
  });

  it("ships every deployed version after going to an edit again", async () => {
    const N = todos(", n: s.string().optional()");
    const Z = todos(", z: s.int().optional()");
    const project = await Project.create(todos());
    await (await project.deploy()).insert("todos", { title: "1" });
    // One edit, never deployed.
    await project.migrate(N);
    await project.goTo(todos());
    const before = await project.commit();
    // Another, deployed, and gone back from.
    await project.migrate(Z);
    await (await project.deploy()).insert("todos", { title: "2", z: 7 });
    await project.goTo(todos());
    await project.deploy();
    const deployed = await project.commit();
    // The first edit again, which writes no files, and its undo.
    await project.goTo(N);
    const notes = (await project.goTo(todos())).filter((said) => said.includes("back at"));
    expect(notes).toHaveLength(1);
    expect(notes[0]).not.toMatch(/delete/i);

    // Restored as it says: a commit that has every deployed version.
    expect(deployed).not.toEqual(before);
    await project.checkOut(deployed);
    await project.goTo(Z);
    expect(await (await project.deploy()).rows()).toEqual([
      { title: "1", z: null },
      { title: "2", z: 7 },
    ]);
  }, 60_000);

  // Before, the message listed files to delete. Somebody may have deleted
  // those of a deployed version, and make the same edit again later.
  it("says which migration to restore where a deployed one was deleted", async () => {
    const N = todos(", n: s.string().optional()");
    const project = await Project.create(todos());
    const first = await project.commit();
    await (await project.deploy()).insert("todos", { title: "1" });
    await project.migrate(N);
    await (await project.deploy()).insert("todos", { title: "2", n: "kept" });
    await project.goTo(todos());
    await project.deploy();
    const whole = await project.commit();
    await project.checkOut(first);
    await project.migrate(todos(", q: s.int().optional()"));
    await project.deploy();
    await project.migrate(N);

    const error = await project.deploy().then(
      () => "",
      (refused: Error) => refused.message,
    );
    const [, restore] = /whose name ends with (\w{12}-\w{12}) was deleted, restore it/.exec(error)!;
    const [, remove] = /remove the one that ends with (\w{12}-\w{12})\./.exec(error)!;
    const version = restore!.split("-")[1]!;
    for (const [file, text] of Object.entries(whole))
      if (file.endsWith(`-${restore}.ts`) || file.endsWith(`-${version}.json`))
        await writeFile(join(project.root, file), text);
    for (const file of await project.files())
      if (file.endsWith(`-${remove}.ts`)) await rm(join(project.root, "migrations", file));
    await project.generate();
    expect(await (await project.deploy()).rows()).toEqual([
      { title: "1", n: null },
      { title: "2", n: "kept" },
    ]);
  }, 60_000);

  it("says to restore every deleted file where two deployed versions were deleted", async () => {
    const N = ", n: s.string().optional()";
    const NM = todos(`${N}, m: s.string().optional()`);
    const Q = todos(", q: s.int().optional()");
    const project = await Project.create(todos());
    const first = await project.commit();
    await (await project.deploy()).insert("todos", { title: "1" });
    await project.migrate(todos(N));
    await (await project.deploy()).insert("todos", { title: "2", n: "kept" });
    await project.migrate(NM);
    await (await project.deploy()).insert("todos", { title: "3", n: "kept", m: "too" });
    const whole = await project.commit();
    await project.checkOut(first);
    await project.migrate(Q);
    await (await project.deploy()).insert("todos", { title: "4", q: 4 });
    await project.migrate(NM);

    const refusal = (work: Promise<unknown>) =>
      work.then(
        () => "",
        (refused: Error) => refused.message,
      );
    const error = await refusal(project.deploy());
    expect(error).toContain("every other file deleted from migrations/");
    const [, restore] = /whose name ends with (\w{12}-\w{12}) was deleted/.exec(error)!;
    const [, remove] = /remove the one that ends with (\w{12}-\w{12})\./.exec(error)!;
    const files = Object.entries(whole).filter(([file]) => file.startsWith("migrations/"));
    for (const file of await project.files())
      if (file.endsWith(`-${remove}.ts`)) await rm(join(project.root, "migrations", file));

    // Only the one it names: `generate` asks for the other, and to remove none.
    for (const [file, text] of files)
      if (file.endsWith(`-${restore}.ts`) || file.endsWith(".json"))
        await writeFile(join(project.root, file), text);
    const missing = await refusal(project.generate());
    expect(missing).toContain("restore it from version control");
    expect(missing).not.toContain("remove");

    for (const [file, text] of files) await writeFile(join(project.root, file), text);
    await project.generate();
    expect(await (await project.deploy()).rows()).toEqual([
      { title: "1", n: null, m: null },
      { title: "2", n: "kept", m: null },
      { title: "3", n: "kept", m: "too" },
      { title: "4", n: null, m: null },
    ]);
    await project.goTo(Q);
    expect((await (await project.deploy()).rows()).at(-1)).toEqual({ title: "4", q: 4 });
  }, 60_000);

  it("keeps two stores working whose branches led to the same version", async () => {
    const N = ", n: s.string().optional()";
    const Z = todos(", z: s.int().optional()");
    const NM = todos(`${N}, m: s.string().optional()`);
    const staging = await Project.create(todos());
    const first = await staging.commit();
    await (await staging.deploy()).insert("todos", { title: "1" });
    await staging.migrate(todos(N));
    await (await staging.deploy()).insert("todos", { title: "2", n: "kept" });

    const production = await Project.create(todos());
    await production.checkOut(first);
    await (await production.deploy()).insert("todos", { title: "1" });
    await production.migrate(Z);
    await (await production.deploy()).insert("todos", { title: "2", z: 2 });
    await production.migrate(todos(N));
    await (await production.deploy()).insert("todos", { title: "3", n: "kept" });

    // Merged, and on to a version of its own.
    for (const [file, text] of Object.entries(await production.commit()))
      if (file.startsWith("migrations/")) await writeFile(join(staging.root, file), text);
    await staging.generate();
    const refusal = () =>
      staging.deploy().then(
        () => "",
        (refused: Error) => refused.message,
      );
    const error = await refusal();
    const never = error.indexOf("was never deployed to another store");
    expect(never).toBeGreaterThan(0);
    expect(error.indexOf("remove the one")).toBeGreaterThan(never);
    const [, other] = /remove the one that ends with (\w{12}-\w{12})\./.exec(error)!;
    const [, own] = /this store has the migration (\w{12}-\w{12}),/.exec(error)!;
    await staging.migrate(NM);
    expect(await refusal()).toContain("already published with different predecessors");
    const merged = await staging.commit();

    // Each from a branch without the other's migration.
    for (const [project, drop] of [
      [staging, other],
      [production, own],
    ] as const)
      await project.checkOut(
        Object.fromEntries(
          Object.entries(merged).filter(([file]) => !file.endsWith(`-${drop}.ts`)),
        ),
      );
    expect(await (await staging.deploy()).rows()).toEqual([
      { title: "1", n: null, m: null },
      { title: "2", n: "kept", m: null },
    ]);
    expect(await (await production.deploy()).rows()).toEqual([
      { title: "1", n: null, m: null },
      { title: "2", n: null, m: null },
      { title: "3", n: "kept", m: null },
    ]);
  }, 60_000);
});
