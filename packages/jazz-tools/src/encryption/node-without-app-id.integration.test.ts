// A Node client that names no app id (the docs' Node example) learns it from
// the app's backend, as a browser does: its device account is founded under
// it, and it encrypts under it, so it shares an encrypted space with a
// client that names the app id (and with the app's browsers).
import { afterEach, expect, it, vi } from "vitest";
import { EncryptionStoreRequiredError } from "./index.js";
import { app } from "../../tests/fixtures/encrypted/jazz.generated.js";
import permissions from "../../tests/fixtures/encrypted/jazz.permissions.json";
import { localFirstAccountId } from "../accounts/local-first.js";
import {
  cleanUpTestApp,
  openEncryptedTestDevice,
  serveEncryptedTestApp,
} from "../testing/encrypted-app.js";

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(() => cleanUpTestApp(cleanups));

async function until<T>(read: () => Promise<T | undefined>, what: string): Promise<T> {
  const deadline = Date.now() + 30_000;
  for (;;) {
    const value = await read();
    if (value !== undefined) return value;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await new Promise((resolve) => setTimeout(resolve, 200));
  }
}

it("a Node client with no appId founds under the app id and shares an encrypted space both ways", async () => {
  const host = await serveEncryptedTestApp({ app, permissions }, cleanups);
  const named = await openEncryptedTestDevice(host, { app, permissions }, cleanups);
  const unnamed = await openEncryptedTestDevice(
    host,
    { app, permissions, withoutAppId: true },
    cleanups,
  );
  // Founded under the app id its backend named, not its server URL.
  const user = unnamed.session.getSnapshot().user!;
  expect(user.accountId).toBe(localFirstAccountId(host.jazz.appId, user.identity!.subject));

  const project = crypto.randomUUID();
  const self = await named.db.encryption.members.row(
    { table: "projects", id: project },
    named.account,
  );
  const member = await named.db.encryption.members.row(
    { table: "projects", id: project },
    unnamed.account,
  );
  const written = await named.db.transaction((tx) => {
    tx.insert(app.projects, { name: "shared", ownerId: named.account }, { id: project });
    tx.insert(app.__e2ee_members, self);
    tx.insert(app.__e2ee_members, member);
  });
  await written.wait({ tier: "global" });
  await named.db.insert(app.tasks, { projectId: project, title: "from named" }).wait({
    tier: "global",
  });
  // A failed pass fails here, not later as a timeout of the read.
  expect(await named.db.encryption.keys.deliver()).toMatchObject({ failed: 0 });
  const titles = async (db: typeof named.db) =>
    (await db.all(app.tasks.where({ projectId: project }), { tier: "remote" }))
      .map((row) => row.title)
      .sort();
  await until(
    async () => ((await titles(unnamed.db)).includes("from named") ? true : undefined),
    "the client with no appId to read the other's task",
  );
  await unnamed.db.insert(app.tasks, { projectId: project, title: "from unnamed" }).wait({
    tier: "global",
  });
  // A failed pass fails here, not later as a timeout of the read.
  expect(await unnamed.db.encryption.keys.deliver()).toMatchObject({ failed: 0 });
  await until(
    async () => ((await titles(named.db)).includes("from unnamed") ? true : undefined),
    "the client with appId to read the other's task",
  );
  expect(await titles(named.db)).toEqual(["from named", "from unnamed"]);
}, 90_000);

it("a Node client with no appId reports a missing private store at once, before waiting for its backend", async () => {
  const { createJazzClient } = await import("../backend/index.js");
  const started = Date.now();
  await expect(
    createJazzClient({
      serverUrl: "http://127.0.0.1:9/jazz",
      app,
      permissions,
      initial: "device",
      driver: { type: "memory" },
    }),
  ).rejects.toThrow(EncryptionStoreRequiredError);
  expect(Date.now() - started).toBeLessThan(5_000);
});

it("a Node client with no appId fails, naming its backend, when the backend never answers on its first run", async () => {
  const { createJazzClient } = await import("../backend/index.js");
  const { memoryPrivateStore } = await import("./private-store.js");
  const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
  try {
    await expect(
      createJazzClient({
        serverUrl: "http://127.0.0.1:9/jazz",
        app,
        permissions,
        initial: "device",
        driver: { type: "memory" },
        encryption: { store: memoryPrivateStore() },
      }),
    ).rejects.toMatchObject({
      code: "device_account_founding_needs_backend",
      message: expect.stringContaining("http://127.0.0.1:9/jazz"),
    });
    expect(warn).toHaveBeenCalled();
  } finally {
    warn.mockRestore();
  }
}, 60_000);
