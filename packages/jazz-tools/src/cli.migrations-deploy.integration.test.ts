/**
 * What `jazz-tools generate` and `migrations create` write, deployed: every
 * version an app accepts goes to one store in turn, the last one to a fresh
 * store too, and clients read and write each. A history the CLI takes and a
 * deploy refuses, or one that loses another branch's values, fails here.
 */
import { cp, mkdir, readFile, readdir, rename, rm, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { createCliFixtures } from "../tests/cli/fixtures.js";
import { createAppMigration, generateApp } from "./dev/project.js";
import WIDENED_WITH_BETA_11 from "../tests/fixtures/beta11-encrypted-enum-widened.json" with { type: "json" };
import SWAPPED_WITH_BETA_11 from "../tests/fixtures/beta11-column-swapped-for-index.json" with { type: "json" };
import { startTestJazz, testApp, type TestJazz } from "./testing/index.js";

const { createWorkspace } = createCliFixtures(import.meta.url);

const GENERATED = ["jazz.app.json", "jazz.permissions.json", "jazz.generated.ts"];
const PERMISSIONS = {
  format: 1,
  tables: { todos: { read: "true", insert: "true", update: "true", delete: "true" } },
};
const COMPOSITE = '.compositeIndex(["done", "title"])';
const SINGLE = '.indexOnly(["title"])';
const N = ", n: s.string().optional()";
const M = ", m: s.int().optional()";
const O = ", o: s.int().optional()";

const servers: TestJazz[] = [];
afterEach(async () => {
  await Promise.all(servers.splice(0).map((server) => server.stop()));
});

type Row = Record<string, unknown>;

class Project {
  private server?: TestJazz;
  constructor(readonly root: string) {}

  static async create(): Promise<Project> {
    const project = new Project((await createWorkspace()).root);
    await project.edit("");
    await project.generate();
    return project;
  }

  /** The files of a project made earlier. */
  async write(files: Record<string, string>): Promise<void> {
    for (const [file, text] of Object.entries(files)) {
      await mkdir(dirname(join(this.root, file)), { recursive: true });
      await writeFile(join(this.root, file), text);
    }
  }

  /** `schema.ts` with `todos` having these further columns and indexes. */
  async edit(columns: string, indexes = ""): Promise<void> {
    await writeFile(
      join(this.root, "schema.ts"),
      `import { schema as s } from "jazz-tools";
export const schema = s.defineSchema({
  todos: s.table({ title: s.string(), done: s.boolean()${columns} }, {})${indexes},
});
export const permissions = schema.definePermissions({ todos: {} });
`,
    );
  }

  /** Generates, and returns what it said about going back to an earlier version. */
  async generate(): Promise<string | undefined> {
    const { warnings } = await generateApp({ cwd: this.root });
    await generateApp({ cwd: this.root, check: true });
    return warnings.find((warning) => warning.includes("back at an earlier version"));
  }

  create(name = "next") {
    return createAppMigration({ cwd: this.root, name });
  }

  /** `migrations create` as up to beta.12: it didn't know what `generate` last took. */
  async createUnaware(name: string): Promise<void> {
    const file = join(this.root, "jazz.app.json");
    await rename(file, `${file}.aside`);
    try {
      await this.create(name);
    } finally {
      await rename(`${file}.aside`, file);
    }
  }

  /** An edit that needs a migration, through to `generate`. */
  async migrate(columns: string, indexes = ""): Promise<void> {
    await this.edit(columns, indexes);
    await expect(this.generate()).rejects.toThrow();
    await this.create();
    await this.generate();
  }

  /** An edit `generate` takes as it is. */
  async take(columns: string, indexes: string): Promise<void> {
    await this.edit(columns, indexes);
    await this.generate();
  }

  /** A branch from here, in its own checkout, deploying to the same store. */
  async branch(): Promise<Project> {
    const branch = new Project((await createWorkspace()).root);
    await cp(this.root, branch.root, { recursive: true });
    branch.server = this.server;
    return branch;
  }

  /** Merges `other`, keeping this side of the generated files. */
  async merge(other: Project): Promise<void> {
    await cp(join(other.root, "migrations"), join(this.root, "migrations"), { recursive: true });
  }

  async app() {
    return testApp(await readFile(join(this.root, "jazz.app.json"), "utf8"));
  }

  private async rows(server: TestJazz, insert: Row): Promise<Row[]> {
    const app = await this.app();
    const { db } = await server.jazz.createClient();
    await db.insert(app.todos, { done: false, ...insert } as never).wait({ tier: "global" });
    const rows = (await db.all(app.todos, { tier: "remote" })) as Row[];
    return rows.sort((a, b) => String(a.title).localeCompare(String(b.title)));
  }

  /** Deploys this version over the store's last one, writes `insert` and reads every row. */
  async deploy(insert: Row): Promise<Row[]> {
    const next = { app: await this.app(), permissions: PERMISSIONS };
    if (this.server) await this.server.redeploy(next);
    else servers.push((this.server = await startTestJazz(next)));
    return this.rows(this.server, insert);
  }

  /** Deploys this version to a store of its own. */
  async deployFresh(): Promise<void> {
    const server = await startTestJazz({ app: await this.app(), permissions: PERMISSIONS });
    servers.push(server);
    expect(await this.rows(server, { title: "fresh" })).toMatchObject([{ title: "fresh" }]);
  }

  async files(): Promise<string[]> {
    return (await readdir(join(this.root, "migrations"), { recursive: true })).sort();
  }

  generated(): Promise<string[]> {
    return Promise.all(GENERATED.map((file) => readFile(join(this.root, file), "utf8")));
  }

  async restore(texts: readonly string[]): Promise<void> {
    for (const [index, file] of GENERATED.entries())
      await writeFile(join(this.root, file), texts[index]!);
  }

  /** `migrations/` and the generated files, as version control keeps them. */
  async commit(): Promise<Record<string, string>> {
    const migrations = (await this.files())
      .filter((file) => /\.\w+$/.test(file))
      .map((file) => `migrations/${file}`);
    const texts: Record<string, string> = {};
    for (const file of [...GENERATED, ...migrations])
      texts[file] = await readFile(join(this.root, file), "utf8");
    return texts;
  }

  /** Restores a commit's files, without those added since. */
  async checkOut(commit: Record<string, string>): Promise<void> {
    for (const file of Object.keys(await this.commit()))
      if (!(file in commit)) await rm(join(this.root, file));
    await this.write(commit);
  }
}

/** An app with the column `n`: added by a migration, or there from the start. */
async function start(migrated: boolean): Promise<Project> {
  const project = await Project.create();
  if (migrated) await project.migrate(N);
  return project;
}

const APPS = [
  ["an app with migrations", true],
  ["an app without migrations", false],
] as const;

// In an app without migrations, `generate` asks for one for a composite index.
describe.each([
  ["a composite index", COMPOSITE, true],
  ["a single-column index", SINGLE, true],
  ["a single-column index in an app without migrations", SINGLE, false],
] as const)("%s `generate` took without a migration", (_, index, migrated) => {
  const base = migrated ? N : "";

  it("leads on to a column, and to another", async () => {
    const project = await start(migrated);
    await project.deploy({ title: "1" });
    await project.take(base, index);
    await project.deploy({ title: "2" });
    await project.migrate(base + M, index);
    await project.deploy({ title: "3", m: 3 });
    await project.migrate(base + M + O, index);
    expect(await project.deploy({ title: "4", o: 4 })).toMatchObject([
      { title: "1" },
      { title: "2" },
      { title: "3", m: 3 },
      { title: "4", o: 4 },
    ]);
    await project.deployFresh();
  });

  it("leads on to a second index, and to a column", async () => {
    const second = `${index}.compositeIndex(["title", "done"])`;
    const project = await start(migrated);
    await project.deploy({ title: "1" });
    await project.take(base, index);
    await project.deploy({ title: "2" });
    await project.edit(base, second);
    await project.create();
    await project.generate();
    await project.deploy({ title: "3" });
    await project.migrate(base + M, second);
    expect(await project.deploy({ title: "4", m: 4 })).toMatchObject([
      { title: "1" },
      { title: "2" },
      { title: "3" },
      { title: "4", m: 4 },
    ]);
    await project.deployFresh();
  });

  it("leads on to a column in place of the index", async () => {
    const project = await start(migrated);
    await project.deploy({ title: "1" });
    await project.take(base, index);
    await project.deploy({ title: "2" });
    await project.migrate(base + M);
    expect(await project.deploy({ title: "3", m: 3 })).toHaveLength(3);
    await project.deployFresh();
  });

  it("is repaired after edits an earlier `migrations create` left stuck", async () => {
    const project = await start(migrated);
    await project.deploy({ title: "1" });
    await project.take(base, index);
    await project.deploy({ title: "2" });
    for (const columns of [base + M, base + M + O]) {
      await project.edit(columns, index);
      await project.createUnaware("stuck");
      // A single-column index makes no version, so those were never stuck.
      if (index === COMPOSITE)
        await expect(project.generate()).rejects.toThrow(/the schema changed since/);
    }
    expect((await project.create("repair")).changed).toBe(index === COMPOSITE);
    await project.generate();
    expect((await project.create("again")).changed).toBe(false);
    expect(await project.deploy({ title: "3", m: 3, o: 3 })).toMatchObject([
      { title: "1" },
      { title: "2" },
      { title: "3", m: 3, o: 3 },
    ]);
    await project.migrate(`${base + M + O}, p: s.int().optional()`, index);
    expect(await project.deploy({ title: "4", p: 4 })).toHaveLength(4);
    await project.deployFresh();
  });

  it.each([
    ["as it is", "", false],
    ["as it is, the index deployed before", "", true],
    ["with one more column", O, false],
    ["with one more column, the index deployed before", O, true],
  ] as const)("keeps another branch's values, merged %s", async (_, more, deployed) => {
    const project = await start(migrated);
    await project.deploy({ title: "1" });
    const column = await project.branch();
    await column.migrate(base + M);
    await project.take(base, index);
    if (deployed) await project.deploy({ title: "2" });
    await column.deploy({ title: "3", m: 3 });

    await project.merge(column);
    await project.edit(base + M + more, index);
    await project.create("merged");
    await project.generate();
    const rows = await project.deploy({ title: "4", m: 4 });
    expect(rows.find(({ title }) => title === "3")).toMatchObject({ m: 3 });
    expect(rows).toHaveLength(deployed ? 4 : 3);
    await project.deployFresh();
  });
});

describe("removing an index again", () => {
  it.each(APPS)("takes a single-column one, in %s", async (_, migrated) => {
    const base = migrated ? N : "";
    const project = await start(migrated);
    await project.deploy({ title: "1" });
    await project.take(base, SINGLE);
    await project.deploy({ title: "2" });
    await project.take(base, "");
    expect(await project.deploy({ title: "3" })).toHaveLength(3);
    await project.migrate(base + M);
    expect(await project.deploy({ title: "4", m: 4 })).toHaveLength(4);
    await project.deployFresh();
  });

  it.each([
    ["`generate` took", false],
    ["`migrations create` recorded", true],
  ])("takes a composite one %s, and putting it back", async (_, recorded) => {
    const base = N;
    const project = await start(true);
    await project.deploy({ title: "1" });
    const before = await project.commit();
    const first = await project.files();
    await project.take(base, COMPOSITE);
    if (recorded) await project.create("index");
    const neverDeployed = await project.branch();
    await neverDeployed.edit(base);
    await project.deploy({ title: "2" });

    await project.edit(base);
    const files = await project.files();
    await expect(project.generate()).rejects.toThrow(/the schema changed since/);
    // It records the version the app goes back from, and changes nothing else.
    await project.create("undo");
    const kept = await project.files();
    expect(kept).toEqual(expect.arrayContaining(files));
    expect((await project.create("again")).changed).toBe(false);
    expect(await project.files()).toEqual(kept);
    const message = await project.generate();
    expect(await project.deploy({ title: "3" })).toHaveLength(3);
    await project.deployFresh();
    const onward = await project.branch();

    // Never deployed: the steps it prints.
    await neverDeployed.merge(project);
    await follow(neverDeployed, message!, before);
    expect(await neverDeployed.files()).toEqual(first);
    await neverDeployed.migrate(base + M);
    await neverDeployed.deployFresh();

    await project.take(base, COMPOSITE);
    expect(await project.deploy({ title: "4" })).toHaveLength(4);
    await project.migrate(base + M, COMPOSITE);
    expect(await project.deploy({ title: "5", m: 5 })).toHaveLength(5);
    await project.deployFresh();

    // And a column added while the index is gone.
    await onward.migrate(base + O);
    expect(await onward.deploy({ title: "6", o: 6 })).toHaveLength(6);
    await onward.deployFresh();
  });
});

/** Undoes an edit that was never deployed as the message says: restores what was committed. */
async function follow(
  project: Project,
  message: string,
  before: Record<string, string>,
): Promise<void> {
  expect(message).toContain("Only if this edit was never deployed");
  expect(message).toContain("restore migrations/ and the generated files");
  expect(message).not.toContain("1. Delete");
  await project.checkOut(before);
  await project.generate();
}

// Single-column indexes don't make a version: a schema that differs from an
// earlier version only in them is back at it (#6776).
describe("undoing edits around an index", () => {
  it.each([
    ["an index and a column after it", SINGLE, M, SINGLE],
    ["an index, swapped for a composite one", SINGLE, "", COMPOSITE],
  ])(
    "takes undoing %s, and the steps for one never deployed work",
    async (_, index, columns, next) => {
      const project = await start(false);
      const before = await project.commit();
      await project.deploy({ title: "1" });
      await project.take("", index);
      await project.migrate(columns, next);
      const files = await project.files();
      await project.edit("");
      const { changed, back } = await project.create("undo");
      expect(changed).toBe(false);
      expect(await project.files()).toEqual(files);

      const undone = await project.branch();
      expect(await project.generate()).toBe(back);
      await follow(undone, back!, before);
      expect(await undone.deploy({ title: "2" })).toHaveLength(2);

      await project.take(columns, next);
      expect(await project.deploy({ title: "3" })).toHaveLength(3);
      await project.take("", "");
      expect(await project.deploy({ title: "4" })).toHaveLength(4);
      await project.deployFresh();
    },
  );

  it.each([
    ["an app without migrations", false, true],
    ["an app with migrations", true, false],
    ["an app with migrations, once recorded", true, true],
  ])(
    "takes swapping a composite index for a single-column one, in %s",
    async (_, migrated, recorded) => {
      const base = migrated ? N : "";
      const project = await start(migrated);
      await project.deploy({ title: "0" });
      await project.edit(base, COMPOSITE);
      if (recorded) await project.create("index");
      await project.generate();
      await project.deploy({ title: "1" });
      await project.edit(base, SINGLE);
      await project.create("swap");
      await project.generate();
      expect(await project.deploy({ title: "2" })).toHaveLength(3);
      await project.deployFresh();
      await project.migrate(base + M, SINGLE);
      expect(await project.deploy({ title: "3", m: 3 })).toHaveLength(4);
      await project.deployFresh();
    },
  );

  it("writes nothing for a removed single-column index, before `generate` too", async () => {
    const project = await start(true);
    await project.deploy({ title: "1" });
    await project.take(N, SINGLE);
    await project.deploy({ title: "2" });
    await project.edit(N);
    expect((await project.create("undo")).changed).toBe(false);
    await project.generate();
    expect(await project.deploy({ title: "3" })).toHaveLength(3);
  });

  it("writes nothing more when run again after swapping a recorded index", async () => {
    const swapped = `${SINGLE}.compositeIndex(["title", "done"])`;
    const project = await start(false);
    await project.deploy({ title: "1" });
    await project.migrate("", COMPOSITE);
    await project.deploy({ title: "2" });
    await project.edit("", `${COMPOSITE}${SINGLE}`);
    await project.create("single");
    await project.generate();
    await project.deploy({ title: "3" });
    await project.take("", swapped);
    await project.deploy({ title: "4" });
    await project.create("swap");
    await project.generate();
    await project.deploy({ title: "5" });
    const files = await project.files();
    await project.create("again");
    expect(await project.files()).toEqual(files);
    await project.generate();
    expect(await project.deploy({ title: "6" })).toHaveLength(6);
    await project.deployFresh();
  });

  it("takes undoing only the column after a composite index", async () => {
    const project = await start(true);
    await project.deploy({ title: "1" });
    await project.take(N, COMPOSITE);
    await project.migrate(N + M, COMPOSITE);
    await project.deploy({ title: "2", m: 2 });
    await project.edit(N, COMPOSITE);
    expect((await project.create("undo")).changed).toBe(false);
    await project.generate();
    expect(await project.deploy({ title: "3" })).toHaveLength(3);
  });

  it("takes undoing only the column after a single-column index", async () => {
    const project = await start(true);
    await project.deploy({ title: "1" });
    await project.take(N, SINGLE);
    await project.migrate(N + M, SINGLE);
    await project.deploy({ title: "2", m: 2 });
    await project.edit(N, SINGLE);
    expect((await project.create("undo")).changed).toBe(false);
    await project.generate();
    expect(await project.deploy({ title: "3" })).toHaveLength(3);
    await project.take(N + M, SINGLE);
    expect(await project.deploy({ title: "4", m: 4 })).toMatchObject([{}, { m: 2 }, {}, { m: 4 }]);
    await project.deployFresh();
  });

  it("takes going back to a version an index was added to", async () => {
    const project = await start(false);
    await project.deploy({ title: "1" });
    await project.edit("", SINGLE);
    await project.create("index");
    await project.generate();
    await project.deploy({ title: "2" });
    await project.edit(M, SINGLE);
    await project.create("column");
    await project.generate();
    await project.deploy({ title: "3", m: 3 });
    await project.edit("");
    await project.create("undo");
    await project.generate();
    expect(await project.deploy({ title: "4" })).toHaveLength(4);
    await project.deployFresh();
  });

  it("takes swapping a column for a single-column index", async () => {
    const project = await start(true);
    await project.deploy({ title: "1", n: "1" });
    await project.take("", SINGLE);
    expect(await project.deploy({ title: "2" })).toHaveLength(2);
    await project.deployFresh();
  });

  it("takes one swapped with beta.11, unchanged and on to a column", async () => {
    const project = new Project((await createWorkspace()).root);
    await project.write(SWAPPED_WITH_BETA_11.files);
    await project.deploy({ title: "1" });
    await project.generate();
    expect(await project.deploy({ title: "2" })).toHaveLength(2);
    await project.migrate(M, SINGLE);
    expect(await project.deploy({ title: "3", m: 3 })).toHaveLength(3);
    await project.deployFresh();
  });
});

describe("merging a branch whose index `migrations create` recorded", () => {
  it.each(
    [
      ["a composite index", COMPOSITE, true],
      ["a single-column index", SINGLE, true],
      ["a single-column index in an app without migrations", SINGLE, false],
    ].flatMap(([name, index, migrated]) =>
      ["index first", "column first"].flatMap((order) =>
        ["the index's", "the column's"].map(
          (side) =>
            [name, order, side, index, migrated] as [string, string, string, string, boolean],
        ),
      ),
    ),
  )(
    "keeps the other's values: %s, %s, keeping %s files",
    async (_, order, side, index, migrated) => {
      const base = migrated ? N : "";
      const project = await start(migrated);
      await project.deploy({ title: "1" });
      const column = await project.branch();
      const record = async () => {
        await project.take(base, index);
        await project.create("index");
      };
      if (order === "index first") await record();
      // Snapshots are dated by the second.
      await new Promise((resolve) => setTimeout(resolve, 1100));
      await column.migrate(base + M);
      if (order === "column first") {
        await new Promise((resolve) => setTimeout(resolve, 1100));
        await record();
      }
      await project.deploy({ title: "2" });
      await column.deploy({ title: "3", m: 3 });

      const [ours, theirs] = side === "the index's" ? [project, column] : [column, project];
      await ours.merge(theirs);
      await ours.edit(base + M, index);
      await ours.create("merged");
      await ours.generate();
      const rows = await ours.deploy({ title: "4", m: 4 });
      expect(rows).toHaveLength(4);
      expect(rows.find(({ title }) => title === "3")).toMatchObject({ m: 3 });
      await ours.migrate(base + M + O, index);
      expect(await ours.deploy({ title: "5", o: 5 })).toHaveLength(5);
      await ours.deployFresh();
    },
  );

  it("takes the same version recorded on both branches", async () => {
    const project = await start(true);
    await project.take(N, COMPOSITE);
    await project.deploy({ title: "1" });
    const other = await project.branch();
    await project.edit(N + M, COMPOSITE);
    await project.create("add-m");
    await project.generate();
    await other.edit(N, `${COMPOSITE}.compositeIndex(["title", "done"])`);
    await other.create("add-index");
    await other.generate();
    await project.deploy({ title: "2", m: 2 });

    await other.merge(project);
    await other.edit(N + M, `${COMPOSITE}.compositeIndex(["title", "done"])`);
    await other.create("merged");
    await other.generate();
    const rows = await other.deploy({ title: "3" });
    expect(rows.find(({ title }) => title === "2")).toMatchObject({ m: 2 });
    await other.deployFresh();
  });

  it.each([["the second index's"], ["the column's"]])(
    "keeps values when both branches have an index, keeping %s files",
    async (side) => {
      const project = await start(true);
      await project.deploy({ title: "1" });
      const third = '.compositeIndex(["n", "done"])';
      const column = await project.branch();
      await project.take(N, COMPOSITE);
      await project.edit(N, `${COMPOSITE}.compositeIndex(["title", "done"])`);
      await project.create("second");
      await project.generate();
      await column.take(N, third);
      await column.migrate(N + M, third);
      await column.deploy({ title: "2", m: 2 });

      const [ours, theirs] = side === "the column's" ? [column, project] : [project, column];
      await ours.merge(theirs);
      await ours.edit(N + M, `${COMPOSITE}.compositeIndex(["title", "done"])${third}`);
      await ours.create("merged");
      await ours.generate();
      const rows = await ours.deploy({ title: "3", m: 3 });
      expect(rows.find(({ title }) => title === "2")).toMatchObject({ m: 2 });
      await ours.deployFresh();
    },
  );
});

// An encrypted enum's variants aren't in the schema, only in its declarations:
// widening one with an index, as the refusal advises, is no version of its own.
describe("an encrypted enum widened together with a single-column index", () => {
  const NOTE = ", note: s.string().optional()";
  const DUE = ", due: s.int().optional()";
  const RANK = '.indexOnly(["rank"])';

  async function open(first = NOTE) {
    const root = (await createWorkspace()).root;
    const project = new Project(root);
    const edit = (variants: string, columns = "", index = "") =>
      writeFile(
        join(root, "schema.ts"),
        `import { schema as s } from "jazz-tools";
export const schema = s.defineSchema({
  notes: s.table({ kind: s.enum(${variants}).encrypted(), title: s.string().encrypted(), rank: s.int()${columns} }, {}, { space: "id" })${index},
});
const { definePermissions, isMember } = schema;
export const permissions = definePermissions({
  notes: { read: (note) => isMember("notes", note.id) },
});
`,
      );
    const migrate = async (name: string) => {
      await expect(project.generate()).rejects.toThrow();
      await project.create(name);
      await project.generate();
    };
    const permissions = async () =>
      JSON.parse(await readFile(join(root, "jazz.permissions.json"), "utf8"));
    let server: TestJazz | undefined;
    const deploy = async () => {
      const next = { app: await project.app(), permissions: await permissions() };
      if (server) await server.redeploy(next);
      else servers.push((server = await startTestJazz(next)));
      // A fresh store refuses the version an enum was first widened in when it
      // has the id of the one before: a bug of its own.
      if (first) servers.push(await startTestJazz(next));
    };
    return { project, edit, migrate, deploy };
  }

  async function widened(first = NOTE) {
    const { project, edit, migrate, deploy } = await open(first);
    await edit('"a", "b"');
    await project.generate();
    await deploy();
    if (first) {
      await edit('"a", "b"', first);
      await migrate("note");
      await deploy();
    }
    await edit('"a", "b", "c"', first);
    await expect(project.create("widen")).rejects.toThrow("such as adding an index");
    await edit('"a", "b", "c"', first, RANK);
    await project.create("widen");
    await project.generate();
    await deploy();
    return { project, edit, migrate, deploy };
  }

  it.each([
    ["in an app with migrations", NOTE],
    ["in an app without migrations", ""],
  ])("leads on to a column, and to another, %s", async (_, first) => {
    const { edit, migrate, deploy } = await widened(first);
    await edit('"a", "b", "c"', first + DUE, RANK);
    await migrate("due");
    await deploy();
    await edit('"a", "b", "c"', first + DUE + ", m: s.int().optional()", RANK);
    await migrate("m");
    await deploy();
  });

  it("leads on from one widened with beta.11", async () => {
    const { project, edit, migrate, deploy } = await open();
    await project.write(WIDENED_WITH_BETA_11.files);
    await deploy();
    await project.generate();
    await deploy();
    await edit('"a", "b", "c"', NOTE + DUE, RANK);
    await migrate("due");
    await deploy();
  });

  it("takes undoing the column after it", async () => {
    const { project, edit, migrate, deploy } = await widened();
    await edit('"a", "b", "c"', NOTE + DUE, RANK);
    await migrate("due");
    await deploy();
    await edit('"a", "b", "c"', NOTE, RANK);
    await project.create("undo");
    await project.generate();
    await deploy();
  });
});

it("refuses a history with two first versions, as the deploy does", async () => {
  const project = await start(true);
  const other = new Project((await createWorkspace()).root);
  await other.edit(M);
  await other.generate();
  await other.migrate(N);
  await project.merge(other);
  await expect(project.generate()).rejects.toThrow("The server takes only one first version");
});

describe("a jazz.app.json that isn't the app's last version", () => {
  it("makes no history from one edited by hand", async () => {
    const project = await start(true);
    const path = join(project.root, "jazz.app.json");
    await writeFile(path, (await readFile(path, "utf8")).replaceAll('"done"', '"made_up"'));
    await project.edit(N + M);
    const created = await project.create();
    expect(await readFile(created.file!, "utf8")).not.toContain("made_up");
    await generateApp({ cwd: project.root, force: true });
    await project.deployFresh();
  });

  it("says what is missing when an edit was undone without the generated files", async () => {
    const project = await start(true);
    const before = await project.generated();
    const files = await project.files();
    await project.migrate(N + M);
    await project.edit(N);
    for (const file of await project.files())
      if (!files.includes(file)) await rm(join(project.root, "migrations", file));

    await expect(project.create("undo")).rejects.toThrow(/Restore the generated files/);
    expect(await project.files()).toEqual(files);
    await project.restore(before);
    await project.generate();
    await project.deployFresh();
  });
});
