import { cp, mkdtemp, rm, stat } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { storedBytes as readStoredBytes } from "jazz-tools/testing";

const APP_DIR = resolve(import.meta.dirname, "..");

/** Where the app server keeps its data (as server/jazz.ts reads it). */
function serverDataPath(): string {
  return resolve(APP_DIR, process.env.JAZZ_DATA_PATH || ".jazz");
}

/** Every byte the server has stored. */
export function storedBytes(): Promise<Buffer> {
  return readStoredBytes(serverDataPath());
}

type Backend = Omit<Awaited<ReturnType<typeof openSnapshot>>, "jazz" | "client">;

/**
 * The server's own read of its data, as BandChat's keyless backend reads it:
 * a copy of the server's store opened with the app's generated files. The
 * server keeps running; the copy is read and thrown away.
 */
export async function serverRead<R>(read: (backend: Backend) => Promise<R>): Promise<R> {
  const dir = await mkdtemp(join(tmpdir(), "band-chat-e2ee-snapshot-"));
  const source = serverDataPath();
  const copy = join(dir, "store");
  try {
    const info = await stat(source);
    if (info.isDirectory()) await cp(source, copy, { recursive: true });
    else
      for (const suffix of ["", "-wal", "-shm", "-journal"])
        await cp(`${source}${suffix}`, `${copy}${suffix}`).catch((error: NodeJS.ErrnoException) => {
          if (suffix === "" || error.code !== "ENOENT") throw error;
        });
    const { jazz, client, ...backend } = await openSnapshot(copy);
    try {
      return await read(backend);
    } finally {
      // The client before the Jazz it is a client of.
      await client.close().finally(() => jazz.close());
    }
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

async function openSnapshot(path: string) {
  const { createJazz, createJazzClient, keyless, sqlite } = await import("jazz-tools/backend");
  const { app: clientApp } = await import("../jazz.generated");
  // The app typed as the backend reads it: its encrypted columns are absent.
  const app = keyless(clientApp);
  const permissions = (await import("../jazz.permissions.json", { with: { type: "json" } }))
    .default;
  const jazz = await createJazz({
    app,
    permissions,
    store: sqlite({ path, blobs: "sqlite" }),
    authenticate: async () => null,
  }).ready();
  const client = await createJazzClient({
    app,
    permissions,
    jazz,
    driver: { type: "memory" },
  }).catch(async (error: unknown) => {
    await jazz.close();
    throw error;
  });
  const db = client.db;
  // Jazz's key-version table is not part of the app's typed bindings.
  const tables = app as unknown as Record<string, Parameters<typeof db.all>[0]>;
  return { jazz, client, db, app, tables };
}

/** The server's count of `reader`'s read markers in a room. */
export function serverMarkerCount(roomId: string, reader: string): Promise<number> {
  return serverRead(
    async ({ db, app }) =>
      (await db.all(app.readMarkers.where({ roomId, reader }).select("id"))).length,
  );
}

/** The server's rows of the key-version table for a room. */
export function serverSuccessors(roomId: string): Promise<Array<Record<string, unknown>>> {
  return serverRead(async ({ db, tables }) =>
    ((await db.all(tables.__e2ee_space_successors!)) as Array<Record<string, unknown>>).filter(
      (row) => row.identifier === roomId,
    ),
  );
}

/** The first key version of a room that has never been rotated. */
export function serverSpaceRoot(roomId: string): Promise<unknown[]> {
  return serverRead(async ({ db, tables }) =>
    ((await db.all(tables.__e2ee_spaces!)) as Array<Record<string, unknown>>)
      .filter((row) => row.identifier === roomId)
      .map((row) => row.epochId),
  );
}
