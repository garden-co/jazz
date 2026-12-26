import { afterAll, describe, it, type ExpectStatic } from "vitest";
import {
  cleanUpTestApp,
  memoryTestAccountStore as memoryStore,
  testApp,
} from "../testing/index.js";
import { createTransportControl } from "../runtime/testing/transport-control.js";
import { openBrowserSessionCore } from "./create-jazz-session.js";
import { UnsyncedWritesLostError } from "./state.js";
import { serveThinTestApp } from "../../tests/fixtures/thin-session.js";

// A thin client signs out with a change the server doesn't have yet. It
// keeps nothing on the device, so the change either uploads or is lost, and
// the session says which. An insert and a transaction end alike: StagePlan
// writes in transactions, whose staged requests are answered before the
// commit is a write.

const app = testApp({
  format: 1,
  tables: {
    notes: { columns: { text: "string" } },
    // The server refuses every write to it.
    locked: { columns: { text: "string" } },
  },
});
const permissions = {
  $schema: "https://jazz.tools/schemas/jazz.permissions.v1.json",
  tables: {
    notes: { read: "true", insert: "true" },
    locked: { read: "true", insert: "false" },
  },
} as never;

const cleanups: Array<() => Promise<unknown>> = [];
afterAll(async () => {
  await cleanUpTestApp(cleanups);
}, 60_000);

/**
 * Alice signed in through a connection that can go away; `login.token` is
 * her cookie. The tests run concurrently, so each passes its own `expect`:
 * the global one belongs to whichever test ran last.
 */
async function signedIn(expect: ExpectStatic) {
  const host = await serveThinTestApp(app, permissions, cleanups);
  const origin = new URL(host.serverUrl).origin;
  const net = await createTransportControl(origin);
  cleanups.push(() => net.stop());
  const login: { token: string | undefined } = { token: "token-alice" };
  const session = await openBrowserSessionCore({
    scope: host.jazz.appId,
    serverUrl: host.serverUrl.replace(origin, new URL(net.url).origin),
    store: memoryStore(),
    driver: { type: "memory" },
    bearer: () => login.token,
  } as never);
  cleanups.push(() => session.close());
  const { db } = session.getSnapshot().client!;
  await db.insert(app.notes, { text: "synced" }).wait({ tier: "global" });
  return {
    expect,
    session,
    db,
    net,
    login,
    /** What the server has, read past the session. */
    async onServer() {
      const client = await host.jazz.createClient();
      try {
        return (await client.db.all(app.notes)).map((row) => row.text).sort();
      } finally {
        await client.close();
      }
    },
  };
}
type SignedIn = Awaited<ReturnType<typeof signedIn>>;

const kinds = {
  "an insert": ({ db }: SignedIn, table: "notes" | "locked" = "notes") => {
    db.insert(app[table], { text: "unsent" });
  },
  "a transaction": ({ db }: SignedIn, table: "notes" | "locked" = "notes") => {
    const tx = db.beginTransaction();
    tx.insert(app[table], { text: "unsent" });
    tx.commit()
      .wait({ tier: "global" })
      .catch(() => undefined);
  },
};

/** The connection goes, then the app writes. */
async function goOfflineAndWrite(on: SignedIn, write: (on: SignedIn) => void) {
  on.net.down();
  await on.expect.poll(() => on.db.getSyncStatus().link.state).not.toBe("connected");
  write(on);
  // An app that warns before the user leaves reads this.
  await on.expect.poll(() => on.db.getSyncStatus().pendingUploads).toBe(1);
}
const status = (on: SignedIn) => on.session.getSnapshot().status;
const signsOut = (on: SignedIn) =>
  on.expect.poll(() => status(on), { timeout: 30_000 }).toBe("signed-out");

describe.concurrent.each(Object.entries(kinds))("%s waiting at an offline sign-out", (_, write) => {
  it("is signing-out until the server is back, then uploads", async ({ expect }) => {
    const on = await signedIn(expect);
    await goOfflineAndWrite(on, write);
    const leaving = on.session.logout();
    await expect.poll(() => status(on)).toBe("transitioning");
    expect(on.db.getSyncStatus().pendingUploads).toBe(1);
    await leaving;
    expect(status(on)).toBe("signing-out");
    expect(on.db.getSyncStatus().pendingUploads).toBe(1);
    on.net.up();
    await signsOut(on);
    expect(on.session.getSnapshot().error).toBeUndefined();
    expect(await on.onServer()).toEqual(["synced", "unsent"]);
  }, 90_000);

  for (const when of ["before the sign-out gives up waiting", "while signing-out"])
    it(`says it was lost when the server is back ${when} and refuses the login`, async ({
      expect,
    }) => {
      const on = await signedIn(expect);
      await goOfflineAndWrite(on, write);
      // The app's own sign-out clears its cookie first.
      on.login.token = undefined;
      const leaving = on.session.logout();
      if (when === "while signing-out") {
        await leaving;
        expect(status(on)).toBe("signing-out");
      }
      on.net.up();
      await leaving;
      await signsOut(on);
      const { error } = on.session.getSnapshot();
      expect(error).toBeInstanceOf(UnsyncedWritesLostError);
      expect(error).toMatchObject({ writes: 1, message: expect.stringMatching(/1 change couldn/) });
      expect(await on.onServer()).toEqual(["synced"]);
      // Nobody is stuck: the same user signs in again, and the error goes.
      on.login.token = "token-alice";
      await on.session.loginWithBackend();
      expect(on.session.getSnapshot()).toMatchObject({ status: "ready" });
      expect(on.session.getSnapshot().error).toBeUndefined();
    }, 90_000);

  it("signs out when the server is back and refuses the change itself", async ({ expect }) => {
    const on = await signedIn(expect);
    await goOfflineAndWrite(on, () => write(on, "locked"));
    const leaving = on.session.logout();
    on.net.up();
    await leaving;
    await signsOut(on);
    // The write reported its rejection; the sign-in wasn't refused.
    expect(on.session.getSnapshot().error).toBeUndefined();
  }, 90_000);

  for (const when of ["before the sign-out gives up waiting", "while signing-out"])
    it(`is discarded on request ${when}`, async ({ expect }) => {
      const on = await signedIn(expect);
      await goOfflineAndWrite(on, write);
      const leaving = on.session.logout();
      if (when === "while signing-out") await leaving;
      const asked = Date.now();
      await on.session.logout({ discardUnsynced: true });
      expect(Date.now() - asked).toBeLessThan(5_000);
      await leaving;
      expect(status(on)).toBe("signed-out");
      expect(on.session.getSnapshot().error).toBeUndefined();
      on.net.up();
      expect(await on.onServer()).toEqual(["synced"]);
    }, 90_000);

  it("closes while signing-out without waiting for the server", async ({ expect }) => {
    const on = await signedIn(expect);
    await goOfflineAndWrite(on, write);
    await on.session.logout();
    expect(status(on)).toBe("signing-out");
    await on.session.close();
    expect(status(on)).toBe("closed");
    on.net.up();
    expect(await on.onServer()).toEqual(["synced"]);
  }, 90_000);
});
