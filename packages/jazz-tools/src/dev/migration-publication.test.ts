import { mkdir, mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { publishMigrationFiles } from "./migration-publication.js";

const dirs: string[] = [];
afterEach(async () => {
  await Promise.all(dirs.splice(0).map((dir) => rm(dir, { recursive: true, force: true })));
});

async function paths() {
  const dir = await mkdtemp(join(tmpdir(), "jazz-publish-migration-"));
  dirs.push(dir);
  const snapshots = join(dir, "snapshots");
  const metadata = { path: join(snapshots, "version.encryption.json"), text: "metadata\n" };
  const stub = { path: join(dir, "migration.ts"), text: "stub\n" };
  const snapshot = { path: join(snapshots, "version.json"), text: "snapshot\n" };
  return { dir, snapshots, metadata, stub, snapshot };
}

describe("publishMigrationFiles", () => {
  it("publishes each complete file and leaves no staging directories", async () => {
    const { dir, snapshots, metadata, stub, snapshot } = await paths();
    await publishMigrationFiles([metadata, stub], snapshot);
    for (const file of [metadata, stub, snapshot]) {
      expect(await readFile(file.path, "utf8")).toBe(file.text);
    }
    expect((await readdir(dir)).sort()).toEqual(["migration.ts", "snapshots"]);
    expect((await readdir(snapshots)).sort()).toEqual(["version.encryption.json", "version.json"]);
  });

  it("leaves existing author edits in place and does not advance the snapshot", async () => {
    const { dir, snapshots, metadata, stub, snapshot } = await paths();
    await writeFile(stub.path, "edited\n");
    await expect(publishMigrationFiles([metadata, stub], snapshot)).rejects.toThrow(
      "already exists",
    );
    expect(await readFile(stub.path, "utf8")).toBe("edited\n");
    expect((await readdir(dir)).sort()).toEqual(["migration.ts", "snapshots"]);
    expect(await readdir(snapshots)).toEqual([]);
  });

  it("rolls back newly published companions when publishing the snapshot fails", async () => {
    const { dir, snapshots, metadata, stub, snapshot } = await paths();
    await mkdir(snapshot.path, { recursive: true });
    await expect(publishMigrationFiles([metadata, stub], snapshot)).rejects.toThrow(
      "already exists",
    );
    expect(await readdir(dir)).toEqual(["snapshots"]);
    expect(await readdir(snapshots)).toEqual(["version.json"]);
  });

  it("reuses identical existing companions on retry without removing them on failure", async () => {
    const { dir, snapshots, metadata, stub, snapshot } = await paths();
    await mkdir(snapshot.path, { recursive: true });
    await writeFile(metadata.path, metadata.text);
    await expect(publishMigrationFiles([metadata, stub], snapshot)).rejects.toThrow(
      "already exists",
    );
    expect(await readFile(metadata.path, "utf8")).toBe(metadata.text);
    expect(await readdir(dir)).toEqual(["snapshots"]);
    await rm(snapshot.path, { recursive: true });
    await publishMigrationFiles([metadata, stub], snapshot);
    expect(await readFile(metadata.path, "utf8")).toBe(metadata.text);
    expect(await readFile(stub.path, "utf8")).toBe(stub.text);
    expect(await readFile(snapshot.path, "utf8")).toBe(snapshot.text);
    expect((await readdir(snapshots)).sort()).toEqual(["version.encryption.json", "version.json"]);
  });
});
