import { existsSync, readFileSync } from "node:fs";
import { mkdir, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { describe, expect, it } from "vitest";
import { createCliFixtures } from "../../tests/cli/fixtures.js";
import { publishLoadedDeployment, type LoadedDeployment } from "../dev/catalogue.js";
import { startLocalJazzServer } from "../dev/dev-server.js";
import {
  generateForDir,
  generateTs,
  loadAppFiles,
  migrationsCreate,
  migrationsCreateForDir,
  writeAppFiles,
} from "../dev/codegen-napi.js";
import { createAppMigration, generateApp } from "../dev/project.js";
import { SYSTEM_POLICIES_FILE, systemPoliciesText } from "../dev/migrations.js";
import { printTs } from "../printer/cli.js";
import { loadModule as loadSchemaModule } from "../schema-loader.js";
import { loadNapiModule } from "../runtime/testing/napi-runtime-test-utils.js";

const { createWorkspace } = createCliFixtures(import.meta.url);

/** The hand-written encrypted app the code generators are tested with. */
const CODEGEN_FIXTURE = resolve(
  __dirname,
  "../../../../crates/jazz-codegen/tests/apps/encrypted/jazz.app.json",
);

/** A project with `schema.ts` (and its permissions) as given, run through `generate`. */
async function project(schema: string): Promise<string> {
  const { root } = await createWorkspace();
  await writeFile(join(root, "schema.ts"), schema);
  return root;
}

async function generated(root: string): Promise<{ app: string; permissions: string }> {
  await generateApp({ cwd: root });
  return {
    app: await readFile(join(root, "jazz.app.json"), "utf8"),
    permissions: await readFile(join(root, "jazz.permissions.json"), "utf8"),
  };
}

/**
 * The Rust writer's text of a hand-written app file, with the same
 * `$generated` marker as `generated`: what `generate` must print for a
 * `schema.ts` that declares the same app.
 */
async function written(handWritten: string, files: { app: string; permissions: string }) {
  const by = (JSON.parse(files.app) as { $generated: { by: string } }).$generated.by;
  return (await writeAppFiles(handWritten, files.permissions, { generated: { by } })).app;
}

/**
 * Whether the jazz-napi under test takes encrypted text columns (the
 * `e2ee-text-merge` gate). CI's gate-on job sets JAZZ_E2EE_TEXT_MERGE=1, where
 * a gate-off binding is a failure, not a reason to test `main`'s refusal.
 */
async function textMergeGate(): Promise<boolean> {
  const napi = (await loadNapiModule()) as { __testE2eeTextMerge?: () => boolean };
  const gated = napi.__testE2eeTextMerge?.() === true;
  if (process.env.JAZZ_E2EE_TEXT_MERGE === "1" && !gated)
    throw new Error(
      "JAZZ_E2EE_TEXT_MERGE=1, but the jazz-napi under test is built without the gate",
    );
  return gated;
}

function withoutMarker(text: string): unknown {
  const { $generated: _marker, ...rest } = JSON.parse(text) as Record<string, unknown>;
  return rest;
}

/**
 * A hand-written app file as `generate` writes it for a new app: on system
 * policies 2, which a new encrypted `schema.ts` app starts on.
 */
function onSystemPolicies2(text: string): string {
  const app = JSON.parse(text) as { encryption?: Record<string, unknown> };
  return JSON.stringify({ ...app, encryption: { ...app.encryption, systemPolicies: 2 } });
}

/** `jazz.app.json` without its `encryption.systemPolicies`. */
function withoutPolicies(text: string): unknown {
  const app = JSON.parse(text) as { encryption?: Record<string, unknown> };
  const { systemPolicies: _policies, ...encryption } = app.encryption ?? {};
  return {
    ...app,
    encryption: Object.keys(encryption).length > 0 ? encryption : undefined,
  };
}

/**
 * `migrations create` then `generate` on a JSON app's directory accept the
 * app. `migrations create` changes the file, but only moves
 * `encryption.systemPolicies` (every `migrations create` moves an encrypted
 * app to the newest system policies), writing no history version or
 * migration, and regenerates the bindings itself.
 */
async function acceptedByMigrationsCreate(dir: string, name: string): Promise<void> {
  const path = join(dir, "jazz.app.json");
  const before = await readFile(path, "utf8");
  const created = await migrationsCreateForDir(dir, name);
  const after = await readFile(path, "utf8");
  expect(created.todos).toEqual([]);
  expect(created.changed).toBe(true);
  expect(after).not.toBe(before);
  expect(withoutPolicies(after)).toEqual(withoutPolicies(before));
  expect((await generateForDir(dir)).current).toEqual(["jazz.generated.ts"]);
}

describe("declaring encryption in schema.ts", () => {
  it("generates the hand-written encrypted fixture app", async () => {
    const root = await project(`
import { schema as s } from "jazz-tools";

export const schema = s.defineSchema({
  projects: s.table({ name: s.string().encrypted(), ownerId: s.uuid() }, {}, { space: "id" }),
  tasks: s.table(
    {
      projectId: s.uuid(),
      title: s.string().encrypted({ equality: true }),
      notes: s.string().optional().encrypted(),
      done: s.boolean(),
    },
    { project: s.rel("projects", "projectId") },
    { space: "project" },
  ),
});

const { definePermissions, isMember } = schema;
export const permissions = definePermissions({
  projects: { read: (project) => isMember("projects", project.id) },
  tasks: { read: (task) => isMember("projects", task.projectId) },
});
`);
    const files = await generated(root);
    const handWritten = readFileSync(CODEGEN_FIXTURE, "utf8");
    expect(files.app).toBe(await written(onSystemPolicies2(handWritten), files));
    // The same app as written by hand: the writer only orders an entry's columns.
    expect(withoutMarker(files.app)).toEqual(JSON.parse(onSystemPolicies2(handWritten)));
  });

  it("preserves account reset through generation and printing", async () => {
    const root = await project(`
import { schema as s } from "jazz-tools";
export const schema = s.defineSchema({
  rooms: s.table({ name: s.string().encrypted() }, {}, { space: "id" }),
}, { encryption: { allowAccountReset: true } });
export const permissions = schema.definePermissions({
  rooms: { read: (room) => schema.isMember("rooms", room.id) },
});
`);
    const files = await generated(root);
    expect(JSON.parse(files.app).encryption).toEqual({
      allowAccountReset: true,
      systemPolicies: 2,
    });
    await printTs({ dir: root, force: true });
    expect((await generated(root)).app).toBe(files.app);
  });

  it("starts a new encrypted app on the newest system policies, so generate writes the same files twice", async () => {
    const root = await project(`
import { schema as s } from "jazz-tools";
export const schema = s.defineSchema({
  rooms: s.table({ name: s.string().encrypted() }, {}, { space: "id" }),
});
export const permissions = schema.definePermissions({
  rooms: { read: (room) => schema.isMember("rooms", room.id) },
});
`);
    const files = await generated(root);
    expect(JSON.parse(files.app).encryption).toEqual({ systemPolicies: 2 });
    expect(readFileSync(join(root, "migrations", SYSTEM_POLICIES_FILE), "utf8")).toBe(
      systemPoliciesText(2),
    );
    await generateApp({ cwd: root, check: true });
    expect(await generated(root)).toEqual(files);

    const unchanged = await createAppMigration({ cwd: root, name: "newest-policies" });
    expect(unchanged.changed).toBe(false);
    expect(unchanged.note).toBeUndefined();
    expect(await generated(root)).toEqual(files);
  });

  it("keeps an existing app on its system policies when its migrations are missing", async () => {
    const root = await project(`
import { schema as s } from "jazz-tools";
export const schema = s.defineSchema({
  rooms: s.table({ name: s.string().encrypted() }, {}, { space: "id" }),
});
export const permissions = schema.definePermissions({
  rooms: { read: (room) => schema.isMember("rooms", room.id) },
});
`);
    // An app older tooling generated: on version 1, its jazz.app.json committed.
    await mkdir(join(root, "migrations"));
    await writeFile(join(root, "migrations", SYSTEM_POLICIES_FILE), systemPoliciesText(1));
    const files = await generated(root);
    expect(JSON.parse(files.app).encryption).toBeUndefined();

    // A checkout without migrations/: generate doesn't take it for a new app.
    await rm(join(root, "migrations"), { recursive: true });
    expect(await generated(root)).toEqual(files);
    expect(existsSync(join(root, "migrations", SYSTEM_POLICIES_FILE))).toBe(false);
  });

  it("removes the system policies file a failed generate of a new app wrote", async () => {
    const root = await project(`
import { schema as s } from "jazz-tools";
export const schema = s.defineSchema({
  rooms: s.table({ name: s.string().encrypted() }, {}, { space: "id" }),
});
export const permissions = schema.definePermissions({
  rooms: { read: (room) => schema.isMember("rooms", room.id) },
});
`);
    const policiesFile = join(root, "migrations", SYSTEM_POLICIES_FILE);
    // The first snapshot, written after the system policies file, fails.
    const loadModule = async (file: string) => {
      if (file === policiesFile) throw new Error("the first snapshot failed");
      return loadSchemaModule(file);
    };
    await expect(generateApp({ cwd: root, loadModule })).rejects.toThrow(
      "the first snapshot failed",
    );
    expect(existsSync(policiesFile)).toBe(false);
    expect(existsSync(join(root, "jazz.app.json"))).toBe(false);
  });

  it("stores every type the example app encrypts as bytes, its plaintext type in the entry", async () => {
    const root = await project(`
import { schema as s } from "jazz-tools";

export const schema = s.defineSchema({
  rooms: s.table({ name: s.string() }),
  messages: s.table(
    {
      roomId: s.uuid(),
      text: s.string().encrypted(),
      attachmentName: s.string().optional().encrypted(),
      attachment: s.bytes().optional().encrypted(),
      pinned: s.boolean().default(false).encrypted(),
    },
    { room: s.rel("rooms", "roomId") },
    { space: "room" },
  ),
  readMarkers: s.table(
    { roomId: s.uuid(), userId: s.uuid(), lastReadAt: s.timestamp().encrypted() },
    { room: s.rel("rooms", "roomId") },
    { space: "room" },
  ),
});

const { definePermissions, isMember, session } = schema;
export const permissions = definePermissions({
  rooms: { read: (room) => isMember("rooms", room.id) },
  messages: { read: (message) => isMember("rooms", message.roomId) },
  readMarkers: { read: (marker) => ({ userId: session.user }) },
});
`);
    const files = await generated(root);
    const handWritten = JSON.stringify({
      $schema: "https://jazz.tools/schemas/jazz.app.v1.json",
      encryption: { systemPolicies: 2 },
      tables: {
        rooms: { columns: { name: "string" } },
        messages: {
          columns: {
            roomId: "uuid",
            text: "bytes",
            attachmentName: "bytes",
            attachment: "bytes",
            pinned: "bytes",
          },
          relations: { room: { rel: "rooms", column: "roomId" } },
          encryption: {
            space: "roomId",
            scope: "rooms",
            columns: {
              text: "string",
              attachmentName: "string?",
              attachment: "bytes?",
              pinned: { type: "boolean", default: false },
            },
          },
        },
        readMarkers: {
          columns: { roomId: "uuid", userId: "uuid", lastReadAt: "bytes" },
          relations: { room: { rel: "rooms", column: "roomId" } },
          encryption: { space: "roomId", scope: "rooms", columns: { lastReadAt: "timestamp" } },
        },
      },
    });
    expect(files.app).toBe(await written(handWritten, files));
  });

  it("generates an app without encryption as before: no entry, no members table", async () => {
    const root = await project(`
import { schema as s } from "jazz-tools";

export const schema = s.defineSchema({ notes: s.table({ text: s.string() }) });
export const permissions = schema.definePermissions({ notes: { read: true } });
`);
    const files = await generated(root);
    expect(withoutMarker(files.app)).toEqual({
      $schema: "https://jazz.tools/schemas/jazz.app.v1.json",
      tables: { notes: { columns: { text: "string" } } },
    });
  });

  it("lets migrations create start the history at an encrypted first version", async () => {
    const root = await project(`
import { schema as s } from "jazz-tools";

export const schema = s.defineSchema({
  rooms: s.table({ name: s.string().encrypted() }, {}, { space: "id" }),
});
const { definePermissions, isMember } = schema;
export const permissions = definePermissions({
  rooms: { read: (room) => isMember("rooms", room.id) },
});
`);
    const created = await createAppMigration({ cwd: root, name: "init" });
    expect(created.changed).toBe(true);
    expect(created.file).toBeUndefined();
    expect(created.snapshot && existsSync(created.snapshot)).toBe(true);
    const files = await generated(root);
    expect(JSON.parse(files.app).tables.rooms.encryption).toEqual({
      space: "id",
      scope: "rooms",
      columns: { name: "string" },
    });
    // The schema is unchanged since: nothing to create.
    expect((await createAppMigration({ cwd: root, name: "again" })).changed).toBe(false);
  });
});

/** A room-chat schema.ts: `rooms` plain, `messages` in the rooms' spaces with `text` encrypted. */
function chat(options: { rooms?: string; messages?: string; text?: string } = {}): string {
  return `
import { schema as s } from "jazz-tools";

export const schema = s.defineSchema({
  rooms: s.table({ name: s.string()${options.rooms ?? ""} }),
  messages: s.table(
    { roomId: s.uuid(), text: ${options.text ?? "s.string().encrypted()"}${options.messages ?? ""} },
    { room: s.rel("rooms", "roomId") },
    { space: "room" },
  ),
});

const { definePermissions, isMember } = schema;
export const permissions = definePermissions({
  rooms: { read: (room) => isMember("rooms", room.id) },
  messages: { read: (message) => isMember("rooms", message.roomId) },
});
`;
}

describe("later versions of an encrypted app", () => {
  async function firstVersion(): Promise<string> {
    const root = await project(chat());
    await createAppMigration({ cwd: root, name: "init" });
    await generated(root);
    return root;
  }

  /** Write the second version's schema.ts, create its migration (asking nothing) and generate. */
  async function secondVersion(root: string, schema: string) {
    await writeFile(join(root, "schema.ts"), schema);
    const created = await createAppMigration({ cwd: root, name: "second" });
    expect(created.changed).toBe(true);
    expect(created.todos).toEqual([]);
    return generated(root);
  }

  const TEXT_ENTRY = { space: "roomId", scope: "rooms", columns: { text: "string" } };

  it("keeps the first version's declarations beside its snapshot, and in the history", async () => {
    const root = await firstVersion();
    const snapshots = await readdir(join(root, "migrations", "snapshots"));
    const sidecar = snapshots.find((file) => file.endsWith(".encryption.json"))!;
    expect(snapshots.sort()).toEqual(
      [sidecar, sidecar.replace(".encryption.json", ".json")].sort(),
    );
    expect(
      JSON.parse(await readFile(join(root, "migrations", "snapshots", sidecar), "utf8")),
    ).toEqual({ tables: { messages: TEXT_ENTRY } });

    const files = await secondVersion(root, chat({ rooms: ", topic: s.string().optional()" }));
    const app = JSON.parse(files.app) as {
      history: Record<string, { tables: Record<string, { encryption?: unknown }> }>;
    };
    expect(
      Object.values(app.history).map((version) => version.tables.messages!.encryption),
    ).toEqual([TEXT_ENTRY]);
  });

  it("generates a second version that adds columns to the encrypted table", async () => {
    const root = await firstVersion();
    // A new encrypted column is stored as required bytes: the stub fills the
    // rows stored before it with the empty ciphertext, read as never written.
    const files = await secondVersion(
      root,
      chat({
        messages:
          ", editedAt: s.timestamp().optional(), subject: s.string().optional().encrypted()",
      }),
    );
    const [stub] = (await readdir(join(root, "migrations"))).filter((file) => file.endsWith(".ts"));
    expect(await readFile(join(root, "migrations", stub!), "utf8")).toContain(
      '"subject": m.add.bytes({ default: new Uint8Array() }),',
    );
    const app = JSON.parse(files.app) as {
      tables: Record<string, { encryption?: unknown }>;
      history: Record<string, { tables: Record<string, { encryption?: unknown }> }>;
    };
    expect(app.tables.messages!.encryption).toEqual({
      ...TEXT_ENTRY,
      columns: { subject: "string?", text: "string" },
    });
    expect(
      Object.values(app.history).map((version) => version.tables.messages!.encryption),
    ).toEqual([TEXT_ENTRY]);
  });

  // The migration's witnesses spell an encrypted text column as it is
  // stored, `s.bytes().merge("markdown")`: loading them must not refuse it.
  it("generates a second version that adds a table with an encrypted text column", async () => {
    if (!(await textMergeGate())) return;
    const root = await firstVersion();
    const files = await secondVersion(
      root,
      chat()
        .replace(
          "});\n\nconst { definePermissions",
          `  pages: s.table(
    { roomId: s.uuid(), body: s.string().merge("markdown").encrypted() },
    { room: s.rel("rooms", "roomId") },
    { space: "room" },
  ),
});

const { definePermissions`,
        )
        .replace(
          '  messages: { read: (message) => isMember("rooms", message.roomId) },',
          `  messages: { read: (message) => isMember("rooms", message.roomId) },
  pages: { read: (page) => isMember("rooms", page.roomId) },`,
        ),
    );
    const [stub] = (await readdir(join(root, "migrations"))).filter((file) => file.endsWith(".ts"));
    expect(await readFile(join(root, "migrations", stub!), "utf8")).toContain(
      '"body": s.bytes().merge("markdown"),',
    );
    const app = JSON.parse(files.app) as {
      tables: Record<string, { columns: Record<string, unknown>; encryption?: unknown }>;
    };
    expect(app.tables.pages!.columns.body).toEqual({ type: "bytes", merge: "markdown" });
    expect(app.tables.pages!.encryption).toEqual({
      space: "roomId",
      scope: "rooms",
      columns: { body: "string" },
    });
  });

  // A witness may spell a text strategy on `bytes` only for an encrypted
  // text column: on a plain one, the version it describes has no such
  // column, and generate refuses it.
  it("refuses a migration witness with a text strategy on a plain bytes column", async () => {
    if (!(await textMergeGate())) return;
    const root = await firstVersion();
    await secondVersion(
      root,
      chat()
        .replace(
          "});\n\nconst { definePermissions",
          `  files: s.table({ blob: s.bytes() }),
});

const { definePermissions`,
        )
        .replace(
          "export const permissions = definePermissions({",
          "export const permissions = definePermissions({\n  files: {},",
        ),
    );
    const [stub] = (await readdir(join(root, "migrations"))).filter((file) => file.endsWith(".ts"));
    const path = join(root, "migrations", stub!);
    const text = await readFile(path, "utf8");
    expect(text).toContain('"blob": s.bytes(),');
    await writeFile(path, text.replace('"blob": s.bytes(),', '"blob": s.bytes().merge("text"),'));
    await expect(generateApp({ cwd: root })).rejects.toThrow(
      /to\.files\.blob: a text merge strategy on a `bytes` column is only for an encrypted text column; declare the column encrypted as a string/,
    );
  });

  it("fills a new encrypted column with a declared default without asking", async () => {
    const root = await firstVersion();
    const files = await secondVersion(
      root,
      chat({ messages: ', subject: s.string().default("(no subject)").encrypted()' }),
    );
    expect(JSON.parse(files.app).tables.messages.encryption.columns.subject).toEqual({
      type: "string",
      default: "(no subject)",
    });
  });

  it("passes on Rust's refusal of a required encrypted addition before writing a stub and at generate", async () => {
    const root = await firstVersion();
    const refusal = /messages\.subject: the migration adds a required encrypted column/;
    const before = await readdir(join(root, "migrations"), { recursive: true });
    // The new plain column would need a TODO, independently of the encrypted addition.
    await writeFile(
      join(root, "schema.ts"),
      chat({ messages: ", subject: s.string().encrypted()", rooms: ", topic: s.string()" }),
    );
    await expect(createAppMigration({ cwd: root, name: "second" })).rejects.toThrow(refusal);
    expect(await readdir(join(root, "migrations"), { recursive: true })).toEqual(before);

    // A migration and snapshot for the column with a default, then the
    // default taken out of both the schema and the snapshot's declarations.
    await secondVersion(root, chat({ messages: ', subject: s.string().default("").encrypted()' }));
    await writeFile(
      join(root, "schema.ts"),
      chat({ messages: ", subject: s.string().encrypted()" }),
    );
    const dir = join(root, "migrations", "snapshots");
    let edited = 0;
    for (const file of await readdir(dir)) {
      if (!file.endsWith(".encryption.json")) continue;
      const entries = JSON.parse(await readFile(join(dir, file), "utf8"));
      if (!entries.tables.messages.columns.subject) continue;
      entries.tables.messages.columns.subject = "string";
      await writeFile(join(dir, file), JSON.stringify(entries));
      edited += 1;
    }
    expect(edited).toBe(1);
    await expect(generateApp({ cwd: root })).rejects.toThrow(refusal);
  });

  it("refuses a new equality column on an existing table, writing no stub", async () => {
    const root = await firstVersion();
    const before = await readdir(join(root, "migrations"), { recursive: true });
    // The rows stored before it have no tokens, and a migration can't write
    // theirs without their spaces' keys.
    await writeFile(
      join(root, "schema.ts"),
      chat({ messages: ", subject: s.string().optional().encrypted({ equality: true })" }),
    );
    await expect(createAppMigration({ cwd: root, name: "second" })).rejects.toThrow(
      /messages\.subject: the table existed in the earlier version, whose rows have no equality token for it; adding equality to an existing table is unsupported/,
    );
    expect(await readdir(join(root, "migrations"), { recursive: true })).toEqual(before);
  });

  it("refuses an impossible encrypted rename before writing a migration or snapshot", async () => {
    const root = await firstVersion();
    const migrationsDir = join(root, "migrations");
    const before = (await readdir(migrationsDir, { recursive: true })).sort();
    await writeFile(
      join(root, "schema.ts"),
      chat({ text: "s.boolean().encrypted()" }).replace("text:", "subject:"),
    );

    await expect(createAppMigration({ cwd: root, name: "replace-text" })).rejects.toThrow(
      /messages\.subject: the migration adds a required encrypted column/,
    );
    expect((await readdir(migrationsDir, { recursive: true })).sort()).toEqual(before);
  });

  it("refuses two required encrypted renames sharing one source before writing files", async () => {
    const root = await firstVersion();
    const migrationsDir = join(root, "migrations");
    const before = (await readdir(migrationsDir, { recursive: true })).sort();
    await writeFile(
      join(root, "schema.ts"),
      chat({ messages: ", subject: s.string().encrypted()" }).replace("text:", "body:"),
    );

    await expect(createAppMigration({ cwd: root, name: "replace-text" })).rejects.toThrow(
      /messages\.(body|subject): the migration adds a required encrypted column/,
    );
    expect((await readdir(migrationsDir, { recursive: true })).sort()).toEqual(before);
  });

  // Rust's refusal of a retyped encrypted column, which keeps its stored bytes.
  const TYPE_CHANGE =
    /messages\.text: the encrypted column's type changes from "string", which its cells were sealed under, to "int"/;

  it("refuses an encrypted column's new plaintext type, which stores the same bytes", async () => {
    const root = await firstVersion();
    const before = await readdir(join(root, "migrations"), { recursive: true });
    await writeFile(join(root, "schema.ts"), chat({ text: "s.int().encrypted()" }));
    await expect(createAppMigration({ cwd: root, name: "retype" })).rejects.toThrow(TYPE_CHANGE);
    expect(await readdir(join(root, "migrations"), { recursive: true })).toEqual(before);
    await expect(generateApp({ cwd: root })).rejects.toThrow(TYPE_CHANGE);
  });

  it("refuses a new plaintext type beside another change", async () => {
    const root = await firstVersion();
    await writeFile(
      join(root, "schema.ts"),
      chat({ text: "s.int().encrypted()", rooms: ", topic: s.string().optional()" }),
    );
    await expect(createAppMigration({ cwd: root, name: "retype" })).rejects.toThrow(TYPE_CHANGE);
  });

  it("leaves a possible encrypted rename to the author and checks it at generate", async () => {
    const root = await firstVersion();
    await writeFile(join(root, "schema.ts"), chat().replace("text:", "subject:"));
    const created = await createAppMigration({ cwd: root, name: "rename" });
    expect(created.todos).toEqual([
      expect.stringContaining('Added column "subject" may be a rename'),
    ]);
    const stub = await readFile(created.file!, "utf8");
    const decision = /^.*\/\/ TODO: Added column "subject".*$/m;
    await writeFile(
      created.file!,
      stub.replace(
        decision,
        '"subject": m.add.bytes({ default: new Uint8Array() }), "text": m.drop.bytes({ backwardsDefault: new Uint8Array() }),',
      ),
    );
    await expect(generateApp({ cwd: root })).rejects.toThrow(
      /messages\.subject: the migration adds a required encrypted column/,
    );

    await writeFile(created.file!, stub.replace(decision, '"subject": m.renameFrom("text"),'));
    const files = await generated(root);
    expect(JSON.parse(files.app).tables.messages.encryption.columns).toEqual({ subject: "string" });
  });

  it("round-trips through the printer, which writes each version's declarations beside its snapshot", async () => {
    const root = await firstVersion();
    const files = await secondVersion(root, chat({ rooms: ", topic: s.string().optional()" }));

    // A project with only the app files, printed back to schema.ts and migrations/.
    const { root: printed } = await createWorkspace();
    await writeFile(join(printed, "jazz.app.json"), files.app);
    await writeFile(join(printed, "jazz.permissions.json"), files.permissions);
    await printTs({ dir: printed });
    const snapshots = (await readdir(join(printed, "migrations", "snapshots"))).sort();
    const sidecars = snapshots.filter((file) => file.endsWith(".encryption.json"));
    expect(sidecars.map((file) => file.replace(".encryption.json", ".json"))).toEqual(
      snapshots.filter((file) => !file.endsWith(".encryption.json")),
    );
    for (const sidecar of sidecars)
      expect(await readFile(join(printed, "migrations", "snapshots", sidecar), "utf8")).toBe(
        JSON.stringify({ tables: { messages: TEXT_ENTRY } }, null, 2) + "\n",
      );

    // generate reads the printed migrations, history and declarations as the originals.
    await rm(join(printed, "jazz.app.json"));
    const again = await generated(printed);
    expect(withoutMarker(again.app)).toEqual(withoutMarker(files.app));
    expect(again.permissions).toEqual(files.permissions);
  });

  it("names the version whose declarations are missing", async () => {
    const root = await firstVersion();
    const dir = join(root, "migrations", "snapshots");
    const sidecar = (await readdir(dir)).find((file) => file.endsWith(".encryption.json"))!;
    await rm(join(dir, sidecar));
    await writeFile(join(root, "schema.ts"), chat({ rooms: ", topic: s.string().optional()" }));
    await expect(createAppMigration({ cwd: root, name: "second" })).rejects.toThrow(
      new RegExp(
        `version [0-9a-f]{12} declares encryption .*migrations/snapshots/${sidecar.replace(".", "\\.")}, which holds its encryption declarations, is missing`,
      ),
    );
  });
});

/** `chat()` with a second encrypted table, `archived`, in the same rooms. */
function chatWithArchive(archived: boolean): string {
  return `
import { schema as s } from "jazz-tools";

export const schema = s.defineSchema({
  rooms: s.table({ name: s.string() }),
  messages: s.table(
    { roomId: s.uuid(), text: s.string().encrypted() },
    { room: s.rel("rooms", "roomId") },
    { space: "room" },
  ),${
    archived
      ? `
  archived: s.table(
    { roomId: s.uuid(), note: s.string().encrypted() },
    { room: s.rel("rooms", "roomId") },
    { space: "room" },
  ),`
      : ""
  }
});

const { definePermissions, isMember } = schema;
export const permissions = definePermissions({
  rooms: { read: (room) => isMember("rooms", room.id) },
  messages: { read: (message) => isMember("rooms", message.roomId) },${
    archived ? `\n  archived: { read: (row) => isMember("rooms", row.roomId) },` : ""
  }
});
`;
}

describe("a history version whose snapshot is missing", () => {
  type App = { history: Record<string, { tables: Record<string, { encryption?: unknown }> }> };

  /** v1 with `messages` and `archived` encrypted, v2 without `archived`: the root and v1's snapshot. */
  async function twoVersions(): Promise<{ root: string; app: App; snapshot: string }> {
    const root = await project(chatWithArchive(true));
    await createAppMigration({ cwd: root, name: "init" });
    await generated(root);
    const [snapshot] = (await readdir(join(root, "migrations", "snapshots")))
      .filter((file) => !file.endsWith(".encryption.json"))
      .sort();
    await writeFile(join(root, "schema.ts"), chatWithArchive(false));
    const created = await createAppMigration({ cwd: root, name: "drop-archived" });
    expect(created.changed).toBe(true);
    const app = JSON.parse((await generated(root)).app) as App;
    expect(
      Object.values(app.history).map((version) => version.tables.archived?.encryption),
    ).toEqual([{ space: "roomId", scope: "rooms", columns: { note: "string" } }]);
    return { root, app, snapshot: snapshot! };
  }

  it("is rebuilt with the declarations its .encryption.json keeps", async () => {
    const { root, app, snapshot } = await twoVersions();
    await rm(join(root, "migrations", "snapshots", snapshot));
    await rm(join(root, "jazz.app.json"));
    const rebuilt = JSON.parse((await generated(root)).app) as App;
    expect(rebuilt.history).toEqual(app.history);
  });

  it("is refused without its .encryption.json, naming what is missing", async () => {
    const { root, snapshot } = await twoVersions();
    await rm(join(root, "migrations", "snapshots", snapshot));
    await rm(
      join(root, "migrations", "snapshots", snapshot.replace(/\.json$/, ".encryption.json")),
    );
    await rm(join(root, "jazz.app.json"));
    await expect(generateApp({ cwd: root })).rejects.toThrow(
      /neither the version's snapshot nor its \.encryption\.json is there/,
    );
    expect(existsSync(join(root, "jazz.app.json"))).toBe(false);
  });
});

describe("what deploy would refuse is refused at generate, naming the table", () => {
  async function refusal(tables: string): Promise<string> {
    const root = await project(`
import { schema as s } from "jazz-tools";

export const schema = s.defineSchema({
${tables}
});
`);
    const error = await generateApp({ cwd: root }).then(
      () => undefined,
      (e: Error) => e,
    );
    expect(error, "generate succeeded").toBeInstanceOf(Error);
    expect(existsSync(join(root, "jazz.app.json"))).toBe(false);
    return error!.message;
  }

  const ROOMS = "rooms: s.table({ name: s.string() }),";

  // As Rust refuses it: a text strategy on `bytes` is only the stored
  // column of an encrypted text column, which schema.ts never spells.
  it("a text strategy on a plain bytes column", async () => {
    for (const strategy of ["text", "markdown", "html"])
      expect(await refusal(`files: s.table({ blob: s.bytes().merge("${strategy}") }),`)).toMatch(
        /files\.blob: a text merge strategy on a `bytes` column is only for an encrypted text column; declare the column encrypted as a string/,
      );
    // Optional, it isn't even that column's stored shape.
    expect(await refusal(`files: s.table({ blob: s.bytes().optional().merge("text") }),`)).toMatch(
      /text merge strategy is only supported on TEXT columns/,
    );
  });

  it("a space that names no relation of the table", async () => {
    expect(
      await refusal(`${ROOMS}
messages: s.table(
  { roomId: s.uuid(), text: s.string().encrypted() },
  { room: s.rel("rooms", "roomId") },
  { space: "rom" },
),`),
    ).toMatch(/messages: space "rom" is not a relation of the table/);
  });

  it("a space that names a reverse relation", async () => {
    expect(
      await refusal(`
rooms: s.table(
  { name: s.string().encrypted() },
  { messages: s.reverse("messages", "room") },
  { space: "messages" },
),
messages: s.table({ roomId: s.uuid() }, { room: s.rel("rooms", "roomId") }),`),
    ).toMatch(/rooms: space "messages" is a reverse relation/);
  });

  it("a space through a uuid-array column", async () => {
    expect(
      await refusal(`${ROOMS}
messages: s.table(
  { roomIds: s.array(s.uuid()), text: s.string().encrypted() },
  { rooms: s.rel("rooms", "roomIds") },
  { space: "rooms" },
),`),
    ).toMatch(/messages: space "rooms" goes through roomIds, which is not a uuid column/);
  });

  it("encrypted columns without a space", async () => {
    expect(
      await refusal(`${ROOMS}
messages: s.table(
  { roomId: s.uuid(), text: s.string().encrypted() },
  { room: s.rel("rooms", "roomId") },
),`),
    ).toMatch(/messages: encrypted columns \(text\) need the table's space/);
  });

  it("counter and g-set on an encrypted column", async () => {
    for (const column of [
      's.int().merge("counter").encrypted()',
      's.array(s.string()).encrypted().merge("g-set")',
    ]) {
      expect(
        await refusal(`${ROOMS}
messages: s.table(
  { roomId: s.uuid(), text: ${column} },
  { room: s.rel("rooms", "roomId") },
  { space: "room" },
),`),
      ).toMatch(/messages\.text: an encrypted column takes no merge strategy/);
    }
  });

  // A text strategy on an encrypted string column makes an encrypted text
  // column (E2EE §1.5), behind the `e2ee-text-merge` gate: without it the
  // column is refused as before; with it, the strategy goes on the stored
  // `bytes` column and the entry declares the string.
  it("a text strategy on an encrypted string column, declared before or after", async () => {
    const gated = await textMergeGate();
    for (const text of [
      's.string().merge("text").encrypted()',
      's.string().encrypted().merge("markdown")',
      's.string().optional().merge("html").encrypted()',
    ]) {
      const tables = `${ROOMS}
messages: s.table(
  { roomId: s.uuid(), text: ${text} },
  { room: s.rel("rooms", "roomId") },
  { space: "room" },
),`;
      if (!gated) {
        expect(await refusal(tables)).toMatch(
          /messages\.text: an encrypted column takes no merge strategy/,
        );
        continue;
      }
      // A space table's read rule must come from its members table.
      const root = await project(`
import { schema as s } from "jazz-tools";

export const schema = s.defineSchema({
${tables}
});

const { definePermissions, isMember } = schema;
export const permissions = definePermissions({
  rooms: { read: (room) => isMember("rooms", room.id) },
  messages: { read: (message) => isMember("rooms", message.roomId) },
});
`);
      const app = JSON.parse((await generated(root)).app) as {
        tables: { messages: { columns: { text: unknown }; encryption: { columns: unknown } } };
      };
      const strategy = /merge\("(\w+)"\)/.exec(text)![1];
      expect(app.tables.messages.columns.text).toEqual({ type: "bytes", merge: strategy });
      expect(app.tables.messages.encryption.columns).toEqual({
        text: text.includes("optional") ? "string?" : "string",
      });
    }
  });

  it("an equality index on an encrypted text column, where the gate takes them", async () => {
    const gated = await textMergeGate();
    expect(
      await refusal(`${ROOMS}
messages: s.table(
  { roomId: s.uuid(), text: s.string().merge("text").encrypted({ equality: true }) },
  { room: s.rel("rooms", "roomId") },
  { space: "room" },
),`),
    ).toMatch(
      gated
        ? /an encrypted text column takes no equality index/
        : /messages\.text: an encrypted column takes no merge strategy/,
    );
  });
});

describe("encryption on column builders that don't store a whole column", () => {
  it.each([
    ["array element", "s.array(s.string().encrypted())", "encrypt the whole array column"],
    [
      "nested array element",
      "s.array(s.array(s.string().encrypted()).optional()).encrypted()",
      "encrypt the whole array column",
    ],
    [
      "array element with a default",
      's.array(s.string().encrypted().default("untitled"))',
      "encrypt the whole array column",
    ],
    [
      "array element referencing a table",
      's.array(s.uuid().references("notes").encrypted())',
      "encrypt the whole array column",
    ],
    [
      "transform view",
      's.string().transform("asTitle", s.string().encrypted())',
      "use a stored column without a transform",
    ],
    [
      "array element of a transform view",
      's.string().transform("asTitles", s.array(s.string().encrypted()))',
      "use a stored column without a transform",
    ],
    ["JSON schema", "s.json(s.string().encrypted())", "encrypt the whole JSON column"],
    [
      "property in a JSON schema",
      's.json({ type: "object", properties: { title: s.string().encrypted() } })',
      "encrypt the whole JSON column",
    ],
    ["computed field", 's.computed(s.string().encrypted(), ["title"])', "encrypt a stored column"],
    [
      "array element of a computed field",
      's.computed(s.array(s.string().encrypted()), ["title"])',
      "encrypt a stored column",
    ],
  ])("refuses encryption on a %s during generate", async (_case, expression, guidance) => {
    const root = await project(`
import { schema as s } from "jazz-tools";

export const schema = s.defineSchema({
  notes: s.table({ title: s.string(), details: ${expression} }, {}, { space: "id" }),
});
`);
    await expect(generateApp({ cwd: root })).rejects.toThrow(
      new RegExp(`notes\\.details:.*${guidance}`),
    );
    expect(existsSync(join(root, "jazz.app.json"))).toBe(false);
  });

  it("encrypts a whole array column and preserves its optional default", async () => {
    const root = await project(`
import { schema as s } from "jazz-tools";

export const schema = s.defineSchema({
  notes: s.table(
    { titles: s.array(s.string()).encrypted().optional().default(["untitled"]) },
    {},
    { space: "id" },
  ),
});
export const permissions = schema.definePermissions({
  notes: { read: (note) => schema.isMember("notes", note.id) },
});
`);
    const files = await generated(root);
    const table = JSON.parse(files.app).tables.notes;
    expect(table.columns.titles).toBe("bytes");
    expect(table.encryption.columns.titles).toEqual({
      array: "string",
      optional: true,
      default: ["untitled"],
    });
  });
});

describe("encryption declarations in migrations", () => {
  it.each([
    ["add array operation", "add", "m.add.array({ of: s.string().encrypted(), default: null })"],
    [
      "drop array operation",
      "drop",
      "m.drop.array({ of: s.array(s.string().encrypted()), backwardsDefault: null })",
    ],
    ["add JSON operation", "add", "m.add.json({ schema: s.string().encrypted(), default: null })"],
    [
      "drop JSON operation",
      "drop",
      "m.drop.json({ schema: { items: s.string().encrypted() }, backwardsDefault: null })",
    ],
    ["source witness", "drop", "s.array(s.array(s.string())).optional().encrypted()"],
    ["target witness", "add", "s.array(s.string().encrypted()).optional()"],
  ])(
    "refuses encryption on a migration %s during generate",
    async (where, direction, expression) => {
      const withoutArray = chat();
      const withLabels = chat({
        messages: where.includes("JSON")
          ? ", labels: s.json().optional()"
          : direction === "add"
            ? ", labels: s.array(s.string()).optional()"
            : ", labels: s.array(s.array(s.string())).optional()",
      });
      const root = await project(direction === "add" ? withoutArray : withLabels);
      const original = await generated(root);
      await writeFile(join(root, "schema.ts"), direction === "add" ? withLabels : withoutArray);
      const created = await createAppMigration({ cwd: root, name: direction });
      expect(created.todos).toEqual([]);
      const path = created.file!;
      const stub = await readFile(path, "utf8");
      const edited = where.endsWith("operation")
        ? stub.replace(new RegExp(`m\\.${direction}\\.(?:array|json)\\(.*\\)`), expression)
        : stub.replace(/"labels": s\.array\(.*\)\.optional\(\)/, `"labels": ${expression}`);
      expect(edited).not.toBe(stub);
      await writeFile(path, edited);

      await expect(generateApp({ cwd: root })).rejects.toThrow(
        /messages\.labels:.*encryption.*schema\.ts/,
      );
      expect(await readFile(join(root, "jazz.app.json"), "utf8")).toBe(original.app);
    },
  );
});

describe("migrations create over a shipped encrypted migration", () => {
  /** An encrypted `tasks` table, with or without its encrypted `notes`. */
  function tasksApp(notes: boolean): string {
    return JSON.stringify({
      $schema: "https://jazz.tools/schemas/jazz.app.v1.json",
      tables: {
        tasks: {
          columns: { title: "bytes", ...(notes ? { notes: "bytes" } : {}) },
          encryption: {
            space: "id",
            scope: "tasks",
            columns: { title: "string", ...(notes ? { notes: "string?" } : {}) },
          },
        },
      },
    });
  }

  it("returns the loader's error for a dropped column's non-empty ciphertext default", async () => {
    const second = await migrationsCreate(
      tasksApp(false),
      await generateTs(tasksApp(true)),
      "drop-notes",
    );
    expect(second.todos).toEqual(["migrations[0].migrate.tasks.notes.backwardsDefault"]);
    const shipped = second.app.replace(
      /"backwardsDefault": "TODO:[^"]*"/,
      '"backwardsDefault": ""',
    );
    const bindings = await generateTs(shipped);
    const edited = shipped.replace('"backwardsDefault": ""', '"backwardsDefault": "AQ=="');
    expect(edited).not.toBe(shipped);
    // The tables are the bindings' version, so no new migration would make
    // the file load: say why it doesn't, rather than that only indexes changed.
    await expect(migrationsCreate(edited, bindings, "again")).rejects.toThrow(
      "jazz.app.json: migrations[0]: tasks.notes: the migration's backwardsDefault must be an empty byte string",
    );
  });
});

describe("encrypted declarations across an index edit", () => {
  function notes(detail: unknown, indexes: string[]) {
    return JSON.stringify({
      format: 1,
      tables: {
        notes: {
          columns: { title: "string", rank: "int", detail: "bytes" },
          indexes,
          encryption: { scope: "notes", space: "id", columns: { detail } },
        },
      },
    });
  }

  it("generates and deploys an appended enum under its shipped sealed type", async () => {
    const { root } = await createWorkspace();
    const path = join(root, "jazz.app.json");
    const detail = (...variants: string[]) => ({
      type: { enum: variants },
      sealedType: { enum: ["a"] },
    });
    const permissions = JSON.stringify({
      format: 1,
      tables: {
        notes: {
          read: "exists __e2ee_members(scopeId = table_id('notes'), identifier = this.id, accountId = session.user)",
        },
      },
    });
    const server = await startLocalJazzServer();
    try {
      const publish = async () =>
        publishLoadedDeployment(
          { serverUrl: server.url, appId: server.appId, adminSecret: server.adminSecret },
          (await loadAppFiles(await readFile(path, "utf8"), permissions)) as LoadedDeployment,
        );
      // The first deployment establishes the sealed type before either append.
      await writeFile(path, notes({ enum: ["a"] }, ["rank"]));
      await publish();
      await writeFile(path, notes(detail("a", "b"), []));
      await generateForDir(root);
      const first = await publish();

      await writeFile(path, notes(detail("a", "b", "c"), ["title"]));
      await acceptedByMigrationsCreate(root, "index-title");
      await generateForDir(root, { check: true });
      const next = await publish();
      expect(next.schema.status).toBe("published");
      expect(next.schema.hash).not.toBe(first.schema.hash);
    } finally {
      await server.stop();
    }
  });

  it("refuses a new plaintext type and preserves the shipped bindings", async () => {
    const { root } = await createWorkspace();
    const path = join(root, "jazz.app.json");
    const bindings = join(root, "jazz.generated.ts");
    await writeFile(path, notes("string?", []));
    await generateForDir(root);
    const original = await readFile(bindings);
    await writeFile(path, notes("int?", ["title"]));

    await expect(migrationsCreateForDir(root, "index-title")).rejects.toThrow("notes.detail");
    await expect(generateForDir(root)).rejects.toThrow("notes.detail");
    await expect(generateForDir(root, { check: true })).rejects.toThrow("notes.detail");
    expect(await readFile(bindings)).toEqual(original);
  });
});

describe("encrypted declarations across sibling versions", () => {
  const permissions = JSON.stringify({
    format: 1,
    tables: {
      notes: {
        read: "exists __e2ee_members(scopeId = table_id('notes'), identifier = this.id, accountId = session.user)",
      },
    },
  });
  /** `notes` with its encrypted column `column` declared as `declaration`. */
  function tables(column: string, declaration: unknown, indexes: string[]) {
    return {
      notes: {
        columns: { title: "string", rank: "int", [column]: "bytes" },
        indexes,
        encryption: { scope: "notes", space: "id", columns: { [column]: declaration } },
      },
    };
  }
  const sealed = (...variants: string[]) => ({
    type: { enum: variants },
    sealedType: { enum: ["a"] },
  });
  const root = tables("detail", { enum: ["a"] }, []);
  const app = (current: unknown, rest: Record<string, unknown> = {}) =>
    JSON.stringify({ format: 1, tables: current, ...rest });

  async function workspace() {
    const { root: dir } = await createWorkspace();
    const path = join(dir, "jazz.app.json");
    const bindings = join(dir, "jazz.generated.ts");
    return {
      dir,
      write: (text: string) => writeFile(path, text),
      bindings: () => readFile(bindings),
      async refused(column: string) {
        const original = await readFile(bindings);
        await expect(migrationsCreateForDir(dir, "edit")).rejects.toThrow(column);
        await expect(generateForDir(dir)).rejects.toThrow(column);
        await expect(generateForDir(dir, { check: true })).rejects.toThrow(column);
        expect(await readFile(bindings)).toEqual(original);
      },
      async accepted() {
        await acceptedByMigrationsCreate(dir, "edit");
        await generateForDir(dir, { check: true });
      },
      publish: async (server: Awaited<ReturnType<typeof startLocalJazzServer>>) =>
        publishLoadedDeployment(
          { serverUrl: server.url, appId: server.appId, adminSecret: server.adminSecret },
          (await loadAppFiles(await readFile(path, "utf8"), permissions)) as LoadedDeployment,
        ),
    };
  }

  it("refuses a divergent sibling enum after an index edit", async () => {
    const project = await workspace();
    await project.write(app(tables("detail", sealed("a", "b"), [])));
    await generateForDir(project.dir);
    await project.write(app(tables("detail", sealed("a", "c"), ["title"])));
    await project.refused("notes.detail");
  });

  it("agrees with the deploy on a root with several shipped branches", async () => {
    const project = await workspace();
    const server = await startLocalJazzServer();
    try {
      const shipped = tables("detail", sealed("a", "b"), ["title"]);
      const extended = tables("detail", sealed("a", "b", "c"), ["rank"]);
      await project.write(app(root));
      await project.publish(server);
      await project.write(
        app(shipped, { history: { root: { tables: root } }, migrations: [{ from: "root" }] }),
      );
      await generateForDir(project.dir);
      await project.publish(server);

      // A second branch from the root extends the shipped enum: both accept it.
      await project.write(
        app(extended, {
          history: { root: { tables: root }, shipped: { tables: shipped } },
          migrations: [{ from: "root", to: "shipped" }, { from: "root" }],
        }),
      );
      await project.accepted();
      expect((await project.publish(server)).schema.status).toBe("published");

      // A third diverges from both shipped branches: both refuse it. It
      // keeps the system policies `migrations create` moved the app to.
      const { encryption } = JSON.parse(
        await readFile(join(project.dir, "jazz.app.json"), "utf8"),
      ) as { encryption?: unknown };
      await project.write(
        app(tables("detail", sealed("a", "c"), ["title", "rank"]), {
          encryption,
          history: {
            root: { tables: root },
            shipped: { tables: shipped },
            extended: { tables: extended },
          },
          migrations: [
            { from: "root", to: "shipped" },
            { from: "root", to: "extended" },
            { from: "root" },
          ],
        }),
      );
      await project.refused("notes.detail");
      await expect(project.publish(server)).rejects.toThrow("notes.detail");
    } finally {
      await server.stop();
    }
  });
});
