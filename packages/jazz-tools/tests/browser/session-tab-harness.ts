// Runs in a tab of its own (see session-tab-node.ts): an app's page with a
// Jazz session, as `createJazzClient` opens it there.
import {
  openBrowserSessionCore as createJazzClient,
  type BrowserJazzSession,
} from "../../src/session/create-jazz-session.js";
import { createDb as createLocalFirstDb } from "../../src/runtime/default-create-db.js";
import { isThinDb } from "../../src/runtime/local-first-upgrade.js";
import { sessionTabApp } from "./session-tab-schema.js";

type NodeRequest = (
  url: string,
  init: { method: string; headers: [string, string][]; body: string | null },
) => Promise<{ status: number; headers: [string, string][]; body: string }>;

declare global {
  // Exposed by the Node side: the test backend answers no CORS.
  var __jazzSessionTabRequest: NodeRequest | undefined;
}

let session: BrowserJazzSession | undefined;
// What the tab went through: each status its session published, and what it
// logged as a warning or an error.
const history = { statuses: [] as string[], warnings: [] as string[], errors: [] as string[] };
for (const [level, into] of [
  ["warn", history.warnings],
  ["error", history.errors],
] as const) {
  const log = console[level].bind(console);
  console[level] = (...args: unknown[]) => {
    into.push(args.map((arg) => (arg instanceof Error ? arg.message : String(arg))).join(" "));
    log(...args);
  };
}
// While set, this tab's requests to the backend wait: its session can't
// learn of a sign-in elsewhere until they go on.
let held: { promise: Promise<void>; release: () => void } | undefined;

const nodeFetch: typeof fetch = async (input, init) => {
  const request = new Request(input, init);
  await held?.promise;
  const response = await globalThis.__jazzSessionTabRequest!(request.url, {
    method: request.method,
    headers: [...request.headers],
    body: request.method === "GET" || request.method === "HEAD" ? null : await request.text(),
  });
  return new Response(response.body, { status: response.status, headers: response.headers });
};

/**
 * Open a local-first guest's session at `serverUrl` (or, `signedIn`, the
 * session of whoever the backend says is signed in there), and wait for its
 * local-first client.
 */
export async function openSessionTab(input: {
  serverUrl: string;
  clearOnSignOut?: boolean;
  localFirst?: "now";
  signedIn?: boolean;
}): Promise<void> {
  const pageFetch = globalThis.fetch;
  globalThis.fetch = ((request: RequestInfo | URL, init?: RequestInit) => {
    const url = request instanceof Request ? request.url : String(request);
    return url.startsWith(new URL(input.serverUrl).origin)
      ? nodeFetch(request, init)
      : pageFetch(request, init);
  }) as typeof fetch;
  session = await createJazzClient({
    serverUrl: input.serverUrl,
    fetch: nodeFetch,
    ...(input.signedIn ? {} : { initial: "device" as const }),
    clearOnSignOut: input.clearOnSignOut,
    client: async () => ({ createClient: createLocalFirstDb }),
    ...(input.localFirst ? { localFirst: input.localFirst } : {}),
  });
  const opened = session;
  history.statuses.push(opened.getSnapshot().status);
  opened.subscribe(() => history.statuses.push(opened.getSnapshot().status));
  if (input.signedIn && opened.getSnapshot().status !== "ready") await opened.reauthenticate();
  const deadline = Date.now() + 30_000;
  while (Date.now() < deadline) {
    const client = session.getSnapshot().client;
    if (client && !isThinDb(client.db)) return;
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error("The tab did not upgrade to local-first");
}

/** What the tab shows: its session, its link and the tasks it reads. */
export async function sessionTabState(): Promise<{
  status: string;
  account?: string;
  subject?: string;
  link: unknown;
  titles: string[];
  error?: string;
  history: typeof history;
}> {
  const snapshot = session!.getSnapshot();
  const db = snapshot.client?.db;
  const titles = db ? (await db.all(sessionTabApp.tasks)).map((task) => task.title).sort() : [];
  return {
    status: snapshot.status,
    account: snapshot.account?.id,
    subject: snapshot.account?.identity?.subject,
    link: db?.getSyncStatus().link,
    titles,
    ...(snapshot.error ? { error: snapshot.error.message } : {}),
    history,
  };
}

/** Insert a task in this tab, and wait only for this browser's store to have it. */
export async function insertLocallyInSessionTab(input: { title: string }): Promise<void> {
  await session!
    .getSnapshot()
    .client!.db.insert(sessionTabApp.tasks, { title: input.title })
    .wait({ tier: "local" });
}

/** Delete the task called `title` in this tab, and wait only for this browser's store. */
export async function deleteLocallyInSessionTab(input: { title: string }): Promise<void> {
  const { db } = session!.getSnapshot().client!;
  const task = (await db.all(sessionTabApp.tasks)).find(({ title }) => title === input.title);
  if (!task) throw new Error(`This tab shows no task ${input.title}`);
  await db.delete(sessionTabApp.tasks, task.id).wait({ tier: "local" });
}

/** Sign this tab's session out, as the app's sign-out button calls `signOut()`. */
export async function signOutInSessionTab(): Promise<void> {
  await session!.logout();
}

/** Let this browser's worker sync again after a `db.disconnect()` (in any tab). */
export async function reconnectSessionTab(): Promise<void> {
  await session!.getSnapshot().client!.db.reconnect();
}

/** Insert a task in this tab and wait for the server to have it. */
export async function insertInSessionTab(input: { title: string }): Promise<void> {
  await session!
    .getSnapshot()
    .client!.db.insert(sessionTabApp.tasks, { title: input.title })
    .wait({ tier: "global" });
}

/** Hold this tab's requests to the backend, or let them (and those held) go on. */
export async function holdSessionTabBackend(input: { hold: boolean }): Promise<void> {
  if (input.hold) {
    if (held) return;
    let release!: () => void;
    const promise = new Promise<void>((resolve) => (release = resolve));
    held = { promise, release };
    return;
  }
  held?.release();
  held = undefined;
}

export async function closeSessionTab(): Promise<void> {
  await session?.close();
  session = undefined;
}
