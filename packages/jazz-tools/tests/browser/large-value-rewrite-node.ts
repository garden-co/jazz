import { createTestJazz, type Jazz } from "../../src/backend/create-jazz.js";
import { createJazzClient, type BackendClientSession } from "../../src/backend/index.js";
import { remote } from "../../src/backend/remote-provider.js";
import { readFileSync } from "node:fs";
import { testApp } from "../../src/testing/test-app.js";
import type { JazzServerInfo } from "./testing-server.js";

// The app's backend, run against the test core in `info`, as the app runs it.
// It reads the committed apps/large-value-rewrite files: vitest bundles this
// module into its config, where no jazz.generated.ts can be imported.
const appDir = new URL("./apps/large-value-rewrite/", import.meta.url);
const app = testApp(readFileSync(new URL("jazz.app.json", appDir), "utf8"));
const largeValueRewritePermissions = JSON.parse(
  readFileSync(new URL("jazz.permissions.json", appDir), "utf8"),
);

const backends = new Map<string, { jazz: Jazz; client: BackendClientSession }>();

function backendDb(appId: string) {
  const backend = backends.get(appId);
  if (!backend) throw new Error("Large-value rewrite backend is not open");
  return backend.client.db;
}

export async function largeValueRewriteBackendOpen(info: JazzServerInfo): Promise<void> {
  const jazz = createTestJazz({
    app,
    permissions: largeValueRewritePermissions,
    store: remote({ url: info.serverUrl, appId: info.appId, secret: info.adminSecret }),
  });
  try {
    const client = await createJazzClient({
      app,
      permissions: largeValueRewritePermissions,
      jazz,
      driver: { type: "memory" },
    });
    backends.set(info.appId, { jazz, client });
  } catch (error) {
    await jazz.close();
    throw error;
  }
}

/** Insert a large attachment and an empty reply into the conversation. */
export async function largeValueRewriteBackendSeed(
  appId: string,
  conversationId: string,
  attachmentBytes: number,
): Promise<string> {
  const db = backendDb(appId);
  const payload = new Uint8Array(attachmentBytes);
  for (let i = 0; i < payload.length; i++) payload[i] = (i * 31) & 0xff;
  await db
    .insert(app.attachments, {
      conversation_id: conversationId,
      filename: "rough-mix.wav",
      payload,
    })
    .wait({ tier: "global" });
  const turn = await db
    .insert(app.turns, { conversation_id: conversationId, body: "" })
    .wait({ tier: "global" });
  return turn.id;
}

/**
 * Append each word to the reply in its own serializable read-modify-write
 * transaction, as MusicAgent's runner streams a model reply.
 */
export async function largeValueRewriteBackendAppend(
  appId: string,
  turnId: string,
  words: string[],
  delayMs: number,
): Promise<string> {
  const db = backendDb(appId);
  for (const word of words) {
    const write = await db.serializableTransaction(async (tx) => {
      const turn = await tx.one(app.turns.where({ id: turnId }));
      tx.update(app.turns, turnId, { body: (turn?.body ?? "") + word });
    });
    await write.wait();
    await new Promise((resolve) => setTimeout(resolve, delayMs));
  }
  const turn = await db.one(app.turns.where({ id: turnId }), {
    tier: "remote",
  });
  return turn?.body ?? "";
}

export async function largeValueRewriteBackendClose(appId: string): Promise<void> {
  const backend = backends.get(appId);
  if (!backend) return;
  try {
    await backend.client.close();
  } finally {
    await backend.jazz.close();
    if (backends.get(appId) === backend) backends.delete(appId);
  }
}
