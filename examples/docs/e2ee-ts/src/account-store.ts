import { mkdir, open, readFile, rename } from "node:fs/promises";
import { dirname } from "node:path";
import type { PrivateStore } from "jazz-tools/backend";
import type { AccountStore } from "jazz-tools/client";

/**
 * Keeps the signed-in account, with its key, in the file at `path`, encrypted
 * by your private store. Use one instance for a file, in one process.
 */
export function fileAccountStore(path: string, privateStore: PrivateStore): AccountStore {
  const load = async () => {
    let sealed: Buffer;
    try {
      sealed = await readFile(path);
    } catch (error) {
      // Only a missing file means "no account yet"; any other error must not start a new account.
      if ((error as NodeJS.ErrnoException).code === "ENOENT") return null;
      throw error;
    }
    return Buffer.from(await privateStore.unprotect(sealed)).toString("utf8");
  };
  let queue: Promise<unknown> = Promise.resolve();
  // One operation at a time: an update reads and replaces atomically.
  const serial = <T>(work: () => Promise<T>) => (queue = queue.then(work, work)) as Promise<T>;
  return {
    read: () => serial(load),
    update: (change) =>
      serial(async () => {
        const sealed = await privateStore.protect(Buffer.from(change(await load()), "utf8"));
        await mkdir(dirname(path), { recursive: true });
        const file = await open(`${path}.tmp`, "w", 0o600);
        try {
          await file.writeFile(sealed);
          await file.sync();
        } finally {
          await file.close();
        }
        await rename(`${path}.tmp`, path);
      }),
  };
}
