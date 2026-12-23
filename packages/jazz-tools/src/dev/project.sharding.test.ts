import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import * as s from "../schema-builders.js";
import { readableSchema } from "../schema-dsl/define-schema.js";
import { generateApp } from "./project.js";

vi.mock("./codegen-napi.js", () => ({
  writeAppFiles: (app: string, permissions: string) => ({ app, permissions }),
  loadAppFiles: () => ({ deployment: { targetSchemaHash: "schema-hash" } }),
  generateForDir: () => ({ current: [], written: [], warnings: [] }),
}));
vi.mock("./catalogue.js", () => ({ permissionCoverageWarnings: () => [] }));
vi.mock("./migrations.js", () => ({
  SYSTEM_POLICIES_FILE: "system-policies.ts",
  encryptionEntries: () => ({}),
  listSnapshots: () => [],
  createMigration: () => undefined,
}));

it("generates and checks the sharding declarations in jazz.app.json", async () => {
  const dir = await mkdtemp(join(tmpdir(), "jazz-sharding-"));
  try {
    await writeFile(join(dir, "schema.ts"), "");
    const workspaces = s.table({ root: s.string() });
    const pages = s.table(
      { workspaceId: s.uuid() },
      { workspace: s.rel("workspaces", "workspaceId") },
    );
    const unsharded = s.defineSchema({ workspaces, pages: pages.indexOnly(["workspaceId"]) });
    const sharded = s.defineSchema({
      workspaces: workspaces.root(),
      pages: pages.routedBy("workspaceId").indexOnly(["workspaceId"]),
    });
    expect(readableSchema(sharded)).not.toEqual(readableSchema(unsharded));
    expect(sharded.tables.workspaces.root).toEqual(unsharded.tables.workspaces.root);
    expect(typeof unsharded.tables.workspaces.root).toBe("object");

    let schema = sharded;
    const options = { cwd: dir, loadModule: async () => ({ schema }) };
    expect((await generateApp(options)).wroteFiles).toBe(true);
    const path = join(dir, "jazz.app.json");
    const { tables } = JSON.parse(await readFile(path, "utf8"));
    expect(tables.workspaces.sharding).toEqual({ kind: "root" });
    expect(tables.pages.sharding).toEqual({
      kind: "routed",
      column: "workspaceId",
      root: "workspaces",
    });
    await generateApp({ ...options, check: true });

    schema = unsharded;
    await expect(generateApp({ ...options, check: true })).rejects.toThrow("jazz.app.json");
    expect((await generateApp({ ...options, force: true })).wroteFiles).toBe(true);
    expect(JSON.parse(await readFile(path, "utf8")).tables.pages).not.toHaveProperty("sharding");
    await expect(readFile(join(dir, "jazz.sharding.json"))).rejects.toMatchObject({
      code: "ENOENT",
    });
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

it("rejects a routing column without a scalar, required reference to a root", () => {
  const workspaces = s.table({ name: s.string() });
  const relation = { workspace: s.rel("workspaces", "workspaceId") };
  const pages = s.table({ workspaceId: s.uuid() }, relation).routedBy("workspaceId");
  expect(() => s.defineSchema({ workspaces, pages })).toThrow("requires a relation to a root");
  const nullable = s.table({ workspaceId: s.uuid().optional() }, relation).routedBy("workspaceId");
  expect(() => s.defineSchema({ workspaces: workspaces.root(), pages: nullable })).toThrow(
    "requires a stored, non-null UUID",
  );
});
