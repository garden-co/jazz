import { createTestJazz, type Jazz } from "../../src/backend/create-jazz.js";
import { createJazzClient, type BackendClientSession } from "../../src/backend/index.js";
import { remote } from "../../src/backend/remote-provider.js";
import { readFileSync } from "node:fs";
import { testApp } from "../../src/testing/test-app.js";
import type { LiveAuthoritySeed } from "./live-authority-replay-schema.js";
import type { JazzServerInfo } from "./testing-server.js";

// The app's backend, run against the test core in `info`, as the app runs it.
// It reads the committed apps/live-authority-replay files: vitest bundles this
// module into its config, where no jazz.generated.ts can be imported.
const appDir = new URL("./apps/live-authority-replay/", import.meta.url);
const app = testApp(readFileSync(new URL("jazz.app.json", appDir), "utf8"));
const liveAuthorityPermissions = JSON.parse(
  readFileSync(new URL("jazz.permissions.json", appDir), "utf8"),
);
const backends = new Map<string, { jazz: Jazz; client?: BackendClientSession }>();
function backendDb(appId: string) {
  const client = backends.get(appId)?.client;
  if (!client) throw new Error("Live-authority backend was not opened");
  return client.db;
}
export async function liveAuthorityBackendOpen(info: JazzServerInfo): Promise<LiveAuthoritySeed> {
  const jazz = createTestJazz({
    app,
    permissions: liveAuthorityPermissions,
    store: remote({ url: info.serverUrl, appId: info.appId, secret: info.adminSecret }),
  });
  const backend: { jazz: Jazz; client?: BackendClientSession } = { jazz };
  backends.set(info.appId, backend);
  try {
    backend.client = await createJazzClient({
      app,
      permissions: liveAuthorityPermissions,
      jazz,
      driver: { type: "memory" },
    });
    const db = backend.client.db;
    const parent = await db.insert(app.parents, { name: "Parent" }).wait({ tier: "global" });
    const author = await db.insert(app.authors, { name: "Author" }).wait({ tier: "global" });
    const label = await db.insert(app.labels, { name: "Label" }).wait({ tier: "global" });
    await db.insert(app.unrelated, { value: "still usable" }).wait({ tier: "global" });
    const seed = { parentId: parent.id, authorId: author.id, labelId: label.id, itemId: "" };
    seed.itemId = await liveAuthorityBackendInsert(info.appId, seed, "hydrated");
    return seed;
  } catch (error) {
    try {
      await liveAuthorityBackendClose(info.appId);
    } catch (cleanupError) {
      throw new AggregateError([error, cleanupError], "Backend seed and cleanup failed");
    }
    throw error;
  }
}
export async function liveAuthorityBackendInsert(
  appId: string,
  seed: LiveAuthoritySeed,
  title: string,
): Promise<string> {
  const db = backendDb(appId);
  const row = await db
    .insert(app.items, {
      title,
      parent_id: seed.parentId,
      author_id: seed.authorId,
      label_id: seed.labelId,
    })
    .wait({ tier: "global" });
  const readable = await db.all(app.items.where({ id: row.id }), { tier: "remote" });
  if (readable.length !== 1) throw new Error("Globally settled backend insert is not readable");
  return row.id;
}
export async function liveAuthorityBackendClose(appId: string): Promise<void> {
  const backend = backends.get(appId);
  if (!backend) return;
  try {
    await backend.client?.close();
  } finally {
    await backend.jazz.close();
    if (backends.get(appId) === backend) backends.delete(appId);
  }
}
