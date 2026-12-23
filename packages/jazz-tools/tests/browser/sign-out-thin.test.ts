import { afterEach, expect, it, vi } from "vitest";
import { openBrowserSessionCore as createJazzClient } from "../../src/session/create-jazz-session.js";
import { isThinDb } from "../../src/runtime/local-first-upgrade.js";
import { UnsyncedWritesLostError } from "../../src/session/state.js";
import { uniqueDbName, waitForCondition, withTimeout } from "./support.js";
import {
  sessionTabApp as app,
  sessionTabPermissions as permissions,
} from "./session-tab-schema.js";
import {
  createJazzServerTransportControl,
  deploy,
  getJazzServerInfo,
  jazzAppFetch,
  jazzAppVisitor,
  signOutOfJazzApp,
  signUpAtJazzApp,
  startJazzApp,
} from "./testing-server.js";

// A thin client in a real browser signs out while only its sync connection
// is cut: the app's own login still answers, and may end the user's login
// before Jazz has uploaded their last change (as StagePlan's did).

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup().catch(() => {});
  vi.restoreAllMocks();
});

/** Ada signed in on a thin client, with a synced task and, once sync is cut, an unsent one. */
async function signedInWithAnUnsentTask(name: string, how: "insert" | "transaction") {
  const { appId, serverUrl: coreUrl, adminSecret } = await getJazzServerInfo(uniqueDbName(name));
  await deploy({ appId, serverUrl: coreUrl, adminSecret, app, permissions });
  const backend = await startJazzApp(
    { appId, serverUrl: coreUrl, adminSecret },
    { schema: app, permissions },
  );
  const front = new URL(await jazzAppVisitor(backend));
  const user = uniqueDbName("ada");
  await signUpAtJazzApp(backend, front.href, user);
  const sync = await createJazzServerTransportControl(front.origin);
  cleanups.push(() => sync.stop());
  const url = front.href.replace(front.origin, new URL(sync.url).origin);
  const session = await createJazzClient({
    serverUrl: url,
    fetch: jazzAppFetch,
  });
  cleanups.push(() => session.close());
  if (session.getSnapshot().status !== "ready") await session.loginWithBackend();
  const { db } = session.getSnapshot().client!;
  expect(isThinDb(db)).toBe(true);
  await db.insert(app.tasks, { title: "synced" }).wait({ tier: "global" });

  await sync.down();
  await waitForCondition(
    async () => db.getSyncStatus().link.state !== "connected",
    15_000,
    "The client should notice that its connection is gone",
  );
  if (how === "insert") db.insert(app.tasks, { title: "unsent" });
  else {
    const tx = db.beginTransaction();
    tx.insert(app.tasks, { title: "unsent" });
    tx.commit()
      .wait({ tier: "global" })
      .catch(() => undefined);
  }
  await waitForCondition(
    async () => db.getSyncStatus().pendingUploads === 1,
    5_000,
    "The unsent task should count as waiting",
  );
  return {
    session,
    sync,
    /** The app's own login answers, though sync is cut: the test backend's, past the proxy. */
    endLogin: () => signOutOfJazzApp(backend, url),
    // The proxy's origin gets the login the app's own origin still has.
    signIn: () => sync.up(front.origin),
  };
}
type Session = Awaited<ReturnType<typeof signedInWithAnUnsentTask>>["session"];
const becomesSignedOut = (session: Session) =>
  waitForCondition(
    async () => session.getSnapshot().status === "signed-out",
    45_000,
    "The sign-out should finish once the server answers",
  );
const titles = async (session: Session) =>
  (await session.getSnapshot().client!.db.all(app.tasks)).map((row) => row.title).sort();

it.each(["insert", "transaction"] as const)(
  "is signing-out while sync is cut, then uploads (%s)",
  async (how) => {
    const { session, sync } = await signedInWithAnUnsentTask("thin-sign-out", how);
    await withTimeout(session.logout(), 20_000, "The sign-out should not wait for the server");
    expect(session.getSnapshot().status).toBe("signing-out");
    await sync.up();
    await becomesSignedOut(session);
    expect(session.getSnapshot().error).toBeUndefined();
    await session.loginWithBackend();
    expect(await titles(session)).toEqual(["synced", "unsent"]);
  },
  120_000,
);

it.each(["insert", "transaction"] as const)(
  "says the change was lost when the login ended first, and lets the user sign in again (%s)",
  async (how) => {
    const { session, sync, signIn, endLogin } = await signedInWithAnUnsentTask("thin-lost", how);
    await endLogin();
    const leaving = session.logout();
    await sync.up();
    await withTimeout(leaving, 45_000, "The sign-out should not hang");
    await becomesSignedOut(session);
    expect(session.getSnapshot().error).toBeInstanceOf(UnsyncedWritesLostError);
    await signIn();
    await withTimeout(session.loginWithBackend(), 20_000, "Signing in again should not hang");
    expect(session.getSnapshot().status).toBe("ready");
    expect(session.getSnapshot().error).toBeUndefined();
    expect(await titles(session)).toEqual(["synced"]);
  },
  120_000,
);

it("discards the change on request while signing-out", async () => {
  const { session, sync } = await signedInWithAnUnsentTask("thin-discard", "transaction");
  await session.logout();
  expect(session.getSnapshot().status).toBe("signing-out");
  await withTimeout(
    session.logout({ discardUnsynced: true }),
    5_000,
    "The discard should not wait for the connection",
  );
  expect(session.getSnapshot().status).toBe("signed-out");
  await sync.up();
  await session.loginWithBackend();
  expect(await titles(session)).toEqual(["synced"]);
}, 120_000);
