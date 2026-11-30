import { readFileSync } from "node:fs";
import { testApp } from "../../src/testing/test-app.js";
import { openEncryptedTestDevice } from "../../src/testing/encrypted-app.js";
import { jazzAppFrontAt } from "./testing-server-node.js";

// A Node client of the app's encrypted fixture: a device account of the app
// (founded under its real id, as Node and native clients always are) that a
// browser test shares an encrypted space with. It reads the committed
// fixture files: vitest bundles this module into its config, where no
// jazz.generated.ts can be imported.
const fixture = new URL("../fixtures/encrypted/", import.meta.url);
const app = testApp(readFileSync(new URL("jazz.app.json", fixture), "utf8")) as ReturnType<
  typeof testApp
> &
  Record<string, any>;
const permissions = JSON.parse(readFileSync(new URL("jazz.permissions.json", fixture), "utf8"));

type Peer = Awaited<ReturnType<typeof openEncryptedTestDevice>>;
const peers = new Map<string, { peer: Peer; cleanups: Array<() => Promise<unknown>> }>();

function peerOf(id: string): Peer {
  const found = peers.get(id);
  if (!found) throw new Error(`No encrypted Node peer ${id} is open`);
  return found.peer;
}

/** Open a Node device account on the app behind `frontUrl`; returns its account id. */
export async function encryptedNodePeerOpen(
  id: string,
  frontUrl: string,
  options: { withoutAppId?: boolean } = {},
): Promise<string> {
  const front = await jazzAppFrontAt(frontUrl);
  const cleanups: Array<() => Promise<unknown>> = [];
  const peer = await openEncryptedTestDevice(
    { serverUrl: front.url, jazz: front.jazz },
    { app, permissions, ...(options.withoutAppId ? { withoutAppId: true } : {}) },
    cleanups,
  );
  peers.set(id, { peer, cleanups });
  return peer.account;
}

/** Add `account` to the project space `project` the peer is a member of. */
export async function encryptedNodePeerAddMember(
  id: string,
  project: string,
  account: string,
): Promise<void> {
  const { db } = peerOf(id);
  const row = await db.encryption.members.row({ table: "projects", id: project }, account);
  await db.insert(app.__e2ee_members, row).wait({ tier: "global" });
}

/** Create a project space with the peer as its first member; returns its id. */
export async function encryptedNodePeerCreateProject(id: string, name: string): Promise<string> {
  const { db, account } = peerOf(id);
  const project = crypto.randomUUID();
  const self = await db.encryption.members.row({ table: "projects", id: project }, account);
  const written = await db.transaction((tx) => {
    tx.insert(app.projects, { name, ownerId: account }, { id: project });
    tx.insert(app.__e2ee_members, self);
  });
  await written.wait({ tier: "global" });
  return project;
}

/** Write an encrypted task in `project`, and serve its key to the space's members. */
export async function encryptedNodePeerInsertTask(
  id: string,
  project: string,
  title: string,
): Promise<void> {
  const { db } = peerOf(id);
  await db.insert(app.tasks, { projectId: project, title }).wait({ tier: "global" });
  await db.encryption.keys.deliver();
}

/** The titles of `project`'s tasks the peer can read now, from the server. */
export async function encryptedNodePeerTaskTitles(id: string, project: string): Promise<string[]> {
  const { db } = peerOf(id);
  const rows = (await db.all(app.tasks.where({ projectId: project }), {
    tier: "remote",
  })) as Array<{ title: string }>;
  return rows.map((row) => row.title).sort();
}

export async function encryptedNodePeerClose(id: string): Promise<void> {
  const found = peers.get(id);
  peers.delete(id);
  while (found?.cleanups.length) await found.cleanups.pop()!().catch(() => undefined);
}
