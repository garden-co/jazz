import { afterEach, expect, it, vi } from "vitest";
import { GracefulShutdownSyncError } from "../runtime/graceful-shutdown-error.js";
import { isThinDb } from "../runtime/local-first-upgrade.js";
import { cleanUpTestApp, memoryTestAccountStore as memoryStore } from "../testing/index.js";
import { openBrowserSessionCore } from "./create-jazz-session.js";
import {
  gatedLoader,
  serveThinTestApp,
  thinHandleApp as app,
  thinHandlePermissions as permissions,
} from "../../tests/fixtures/thin-session.js";

// After the in-place upgrade the session's `db` is the thin one, a handle on
// the local-first Db that does its work: a sign-out must ask that one
// whether it still works, and cancel its upload.

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  await cleanUpTestApp(cleanups);
  vi.restoreAllMocks();
});

async function upgradedSession() {
  const host = await serveThinTestApp(app, permissions, cleanups);
  const gate = gatedLoader();
  const session = await openBrowserSessionCore({
    scope: host.jazz.appId,
    serverUrl: host.serverUrl,
    store: memoryStore(),
    driver: { type: "memory" },
    bearer: () => "token-alice",
    client: gate.loader,
  } as never);
  cleanups.push(() => session.close());
  const { db } = session.getSnapshot().client!;
  gate.release();
  await vi.waitFor(() => expect(isThinDb(db)).toBe(false), { timeout: 20_000 });
  return { session, db, live: db.current() };
}

it("is signing-out after an offline sign-out of an upgraded client, and uploads on retry()", async () => {
  const { session, db, live } = await upgradedSession();
  expect(live).not.toBe(db);
  expect(db.isUsable()).toBe(true);
  vi.spyOn(live, "shutdown").mockRejectedValueOnce(
    new GracefulShutdownSyncError(new Error("offline")),
  );
  // With a write still to upload.
  vi.spyOn(live, "getSyncStatus").mockReturnValue({ ...live.getSyncStatus(), pendingUploads: 1 });
  await session.logout();
  expect(session.getSnapshot().status).toBe("signing-out");
  await session.retry();
  expect(session.getSnapshot().status).toBe("signed-out");
  expect(live.isUsable()).toBe(false);
}, 60_000);

it("discards while an upgraded client's sign-out waits for a connection", async () => {
  vi.spyOn(console, "warn").mockImplementation(() => {});
  const { session, live } = await upgradedSession();
  // An upload that waits: neither done nor failed.
  const { connection } = live as unknown as {
    connection: { waitForPendingWrites(): Promise<void> };
  };
  const upload = vi
    .spyOn(connection, "waitForPendingWrites")
    .mockImplementation(() => new Promise(() => {}));
  const first = session.logout();
  await vi.waitFor(() => expect(upload).toHaveBeenCalled());
  await Promise.all([first, session.logout({ discardUnsynced: true })]);
  expect(session.getSnapshot()).toMatchObject({ status: "signed-out" });
  expect(session.getSnapshot().error).toBeUndefined();
  expect(live.isUsable()).toBe(false);
}, 60_000);
