import { lstat, mkdir, mkdtemp, readFile, rename, rm, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";

/**
 * Publish a generated version's companions before the snapshot becomes the
 * next migration's baseline. Stage complete files beside their destinations
 * first. On failure, try to remove only newly published files, leaving
 * previously existing files alone.
 *
 * Each rename publishes one complete file; this is not a multi-file
 * transaction across process death or concurrent generator invocations.
 */
export async function publishMigrationFiles(
  companions: readonly { path: string; text: string }[],
  snapshot: { path: string; text: string },
): Promise<void> {
  const staged: { dir: string; temp: string; path: string; text: string }[] = [];
  const published: string[] = [];
  try {
    for (const { path, text } of [...companions, snapshot]) {
      const parent = dirname(path);
      await mkdir(parent, { recursive: true });
      const dir = await mkdtemp(join(parent, ".jazz-migration-"));
      const temp = join(dir, "content");
      staged.push({ dir, temp, path, text });
      await writeFile(temp, text);
    }
    for (const { temp, path, text } of staged) {
      // A previous interrupted create may have left a stub or declarations
      // but no snapshot. Reuse matching generated files; never overwrite
      // differing contents (the author may already have edited a stub).
      try {
        if ((await lstat(path)).isFile() && (await readFile(path, "utf8")) === text) continue;
        throw new Error(`Cannot publish migration: ${path} already exists.`);
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
      }
      await rename(temp, path);
      published.push(path);
    }
  } catch (error) {
    for (const path of published.reverse()) await rm(path, { force: true }).catch(() => {});
    throw error;
  } finally {
    for (const { dir } of staged) await rm(dir, { recursive: true, force: true }).catch(() => {});
  }
}
