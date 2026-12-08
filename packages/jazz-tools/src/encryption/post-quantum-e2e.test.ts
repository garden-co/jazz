import { mkdtemp, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { afterEach, expect, it, vi } from "vitest";
import { app } from "../../tests/fixtures/encrypted/jazz.generated.js";
import permissions from "../../tests/fixtures/encrypted/jazz.permissions.json";
import {
  cleanUpTestApp,
  openEncryptedTestDevice,
  pollTestValue as until,
  serveEncryptedTestApp,
} from "../testing/index.js";
import { startLocalJazzServer } from "../dev/dev-server.js";
import {
  acceptDeviceAccounts,
  createJazz,
  memory,
  remote,
  type CreateJazzOptions,
  type EncryptionKeyCounts,
  type Jazz,
} from "../backend/index.js";

// Post-quantum end-to-end encryption on Node, through createJazz and a real
// core: devices publish their post-quantum keys on their own once approved,
// `jazz.encryption.keyCounts()` counts them, and `encryption.classicalKeys`
// reaches the core, which keeps it.

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(() => cleanUpTestApp(cleanups));

async function serve(encryption?: CreateJazzOptions["encryption"]) {
  return serveEncryptedTestApp({ app, permissions, storage: "memory", encryption }, cleanups);
}

type Host = Awaited<ReturnType<typeof serve>>;

async function device(host: Host) {
  return openEncryptedTestDevice(host, { app, permissions }, cleanups);
}

/** Waits until the core counts `published` devices out of `total`, and answers the counts. */
function published(jazz: Jazz, total: number, count = total): Promise<EncryptionKeyCounts> {
  return until(async () => {
    const counts = await jazz.encryption.keyCounts();
    return counts.total === total && counts.published === count ? counts : undefined;
  }, `${count} of ${total} devices to publish`);
}

async function makeProject(owner: Awaited<ReturnType<typeof device>>, name: string) {
  const id = crypto.randomUUID();
  const self = await owner.db.encryption.members.row({ table: "projects", id }, owner.account);
  const written = await owner.db.transaction((tx) => {
    tx.insert(app.projects, { name, ownerId: owner.account }, { id });
    tx.insert(app.__e2ee_members, self);
  });
  await written.wait({ tier: "global" });
  return id;
}

it("refuses an unknown encryption.classicalKeys before opening anything", () => {
  expect(() =>
    createJazz({
      app,
      permissions,
      authenticate: acceptDeviceAccounts,
      store: memory(),
      encryption: { classicalKeys: "never" as never },
    }),
  ).toThrow(/encryption\.classicalKeys must be "accept", "unpublished-only" or "refuse"/);
});

it("a new app locks refuse at its first user; a new device publishes its post-quantum keys on its own, and the count shows it", async () => {
  // No setting sent and no encrypted data yet: the core serves as "accept"
  // until its first E2EE row, and locks "refuse" then.
  const host = await serve();
  await expect(host.jazz.encryption.keyCounts()).resolves.toEqual({
    total: 0,
    published: 0,
    unpublished: 0,
    unverified: 0,
    classicalKeys: "accept",
  });
  await device(host);
  await device(host);
  await expect(published(host.jazz, 2)).resolves.toEqual({
    total: 2,
    published: 2,
    unpublished: 0,
    unverified: 0,
    classicalKeys: "refuse",
  });
}, 90_000);

it("under accept, new devices publish their post-quantum keys too; counted under another environment label, they show as unverified", async () => {
  const host = await serve({ classicalKeys: "accept" });
  await expect(host.jazz.encryption.keyCounts()).resolves.toMatchObject({
    total: 0,
    classicalKeys: "accept",
  });
  await device(host);
  await device(host);
  await expect(published(host.jazz, 2)).resolves.toEqual({
    total: 2,
    published: 2,
    unpublished: 0,
    unverified: 0,
    classicalKeys: "accept",
  });
  // Under another environment label than the devices sign with, nothing
  // verifies: they show as unverified, not as published.
  await expect(host.jazz.encryption.keyCounts({ environment: "prod" })).resolves.toEqual({
    total: 2,
    published: 0,
    unpublished: 2,
    unverified: 2,
    classicalKeys: "accept",
  });
}, 90_000);

it("under refuse, upgraded devices share a space and read each other's encrypted rows", async () => {
  const host = await serve({ classicalKeys: "refuse" });
  const alice = await device(host);
  const bob = await device(host);
  await expect(published(host.jazz, 2)).resolves.toMatchObject({ classicalKeys: "refuse" });

  const projectId = await makeProject(alice, "plans");
  const member = await alice.db.encryption.members.row(
    { table: "projects", id: projectId },
    bob.account,
  );
  await alice.db.insert(app.__e2ee_members, member).wait({ tier: "global" });
  await alice.db.insert(app.tasks, { projectId, title: "secret" }).wait({ tier: "global" });
  await alice.db.encryption.keys.deliver();
  await expect(
    until(async () => {
      const rows = await bob.db.all(app.tasks.where({ projectId }), { tier: "remote" });
      return rows[0]?.title;
    }, "Bob to read Alice's task"),
  ).resolves.toBe("secret");

  // And back: Bob writes, Alice reads.
  await bob.db.insert(app.tasks, { projectId, title: "reply" }).wait({ tier: "global" });
  await expect(
    until(async () => {
      const rows = await alice.db.all(app.tasks.where({ projectId }), { tier: "remote" });
      return rows.find((row) => row.title === "reply")?.title;
    }, "Alice to read Bob's task"),
  ).resolves.toBe("reply");
}, 120_000);

it("an in-process store from before the default starts at the configured encryption.classicalKeys", async () => {
  const dir = await mkdtemp(join(tmpdir(), "jazz-pq-e2ee-configured-"));
  cleanups.push(() => rm(dir, { recursive: true, force: true }));
  const first = await serveEncryptedTestApp({ app, permissions, dir }, cleanups);
  // No E2EE row yet: the stage is provisional.
  await expect(first.jazz.encryption.keyCounts()).resolves.toMatchObject({
    classicalKeys: "accept",
  });
  await first.stop();
  // A store an earlier version wrote holds the app's tables but no stage:
  // its core opens with the store, before createJazz could send the option,
  // and would lock "refuse" at its first E2EE row.
  const files = await readdir(dir, { recursive: true });
  const file = files.map(String).find((name) => name.endsWith("jazz.sqlite"));
  const sql = new DatabaseSync(join(dir, file!));
  sql.exec("DELETE FROM _jazz_host_device_account_settings WHERE name LIKE 'encryption.%'");
  sql.close();

  // The option is stored in place of that decision, so the core reads
  // "accept" and no warning says it kept a stricter one.
  const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
  cleanups.push(async () => warn.mockRestore());
  const host = await serveEncryptedTestApp(
    { app, permissions, dir, encryption: { classicalKeys: "accept" } },
    cleanups,
  );
  await expect(host.jazz.encryption.keyCounts()).resolves.toMatchObject({
    classicalKeys: "accept",
  });
  expect(warn).not.toHaveBeenCalledWith(expect.stringContaining("encryption.classicalKeys"));
}, 60_000);

it("sets encryption.classicalKeys on a remote core, which keeps it; a backend only raises it unless it lowers it explicitly", async () => {
  const appId = crypto.randomUUID();
  const core = await startLocalJazzServer({ appId, inMemory: true });
  cleanups.push(() => core.stop());
  const open = async (encryption?: CreateJazzOptions["encryption"]) => {
    const jazz = await createJazz({
      app,
      permissions,
      authenticate: acceptDeviceAccounts,
      store: remote({ url: core.url, appId, secret: core.adminSecret }),
      ...(encryption ? { encryption } : {}),
    }).ready();
    cleanups.push(() => jazz.close());
    return jazz;
  };

  const first = await open({ classicalKeys: "refuse" });
  await expect(first.encryption.keyCounts()).resolves.toMatchObject({ classicalKeys: "refuse" });

  // Another backend of the core, with the option unset: it sends nothing
  // and doesn't warn, and the core keeps "refuse".
  const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
  cleanups.push(async () => warn.mockRestore());
  const other = await open();
  await expect(other.encryption.keyCounts()).resolves.toMatchObject({ classicalKeys: "refuse" });
  expect(warn).not.toHaveBeenCalledWith(expect.stringContaining("encryption.classicalKeys"));

  // A third backend starts with a less strict value (a stale deploy): the
  // core keeps "refuse", and the third warns that only an explicit call
  // lowers it.
  const third = await open({ classicalKeys: "unpublished-only" });
  await expect(third.encryption.keyCounts()).resolves.toMatchObject({ classicalKeys: "refuse" });
  expect(warn).toHaveBeenCalledWith(
    expect.stringContaining('keeps its stricter encryption.classicalKeys "refuse"'),
  );

  // Lowering it is explicit. The first, which set "refuse", warns when it
  // next reads the core's.
  await expect(third.encryption.setClassicalKeys("unpublished-only")).resolves.toBe(
    "unpublished-only",
  );
  await expect(first.encryption.keyCounts()).resolves.toMatchObject({
    classicalKeys: "unpublished-only",
  });
  expect(warn).toHaveBeenCalledWith(
    expect.stringContaining('encryption.classicalKeys is "unpublished-only"'),
  );

  // A stricter value from a starting backend still raises it.
  await open({ classicalKeys: "refuse" });
  await expect(first.encryption.keyCounts()).resolves.toMatchObject({ classicalKeys: "refuse" });
}, 60_000);

it("refuses an encryption.classicalKeys the core answers that this version does not know, without warning it was lowered", async () => {
  const appId = crypto.randomUUID();
  const core = await startLocalJazzServer({ appId, inMemory: true });
  cleanups.push(() => core.stop());
  const jazz = await createJazz({
    app,
    permissions,
    authenticate: acceptDeviceAccounts,
    store: remote({ url: core.url, appId, secret: core.adminSecret }),
    encryption: { classicalKeys: "refuse" },
  }).ready();
  cleanups.push(() => jazz.close());

  // A newer core answers a stage this version doesn't know.
  const realFetch = globalThis.fetch;
  const answer = (path: string, body: unknown) =>
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      const url = typeof input === "string" ? input : (input as Request).url;
      return String(url).endsWith(path) ? Response.json(body) : realFetch(input, init);
    });
  const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
  cleanups.push(async () => warn.mockRestore());

  const counts = answer("/admin/accounts/encryption-key-counts", {
    total: 0,
    published: 0,
    unpublished: 0,
    unverified: 0,
    classicalKeys: "refuse-everything",
  });
  cleanups.push(async () => counts.mockRestore());
  await expect(jazz.encryption.keyCounts()).rejects.toThrow(
    /encryption\.classicalKeys "refuse-everything", which this version of jazz-tools does not know/,
  );
  counts.mockRestore();

  const settings = answer("/admin/accounts/encryption-settings", {
    classicalKeys: "refuse-everything",
  });
  cleanups.push(async () => settings.mockRestore());
  await expect(jazz.encryption.setClassicalKeys("refuse")).rejects.toThrow(/does not know/);
  settings.mockRestore();
  expect(warn).not.toHaveBeenCalledWith(expect.stringContaining("lowered"));
}, 60_000);

it("the local dev server starts a new encrypting app at its encryptionClassicalKeys, accept unless named, none with null", async () => {
  const stageOn = async (
    encryptionClassicalKeys?: "accept" | "unpublished-only" | "refuse" | null,
  ) => {
    const appId = crypto.randomUUID();
    const core = await startLocalJazzServer({
      appId,
      inMemory: true,
      ...(encryptionClassicalKeys === undefined ? {} : { encryptionClassicalKeys }),
    });
    cleanups.push(() => core.stop());
    const jazz = await createJazz({
      app,
      permissions,
      authenticate: acceptDeviceAccounts,
      store: remote({ url: core.url, appId, secret: core.adminSecret }),
    }).ready();
    cleanups.push(() => jazz.close());
    return (await jazz.encryption.keyCounts()).classicalKeys;
  };
  await expect(stageOn()).resolves.toBe("accept");
  await expect(stageOn("unpublished-only")).resolves.toBe("unpublished-only");
  // As an app's own core: a new encrypting app serves as "accept" until its
  // first E2EE row locks "refuse".
  await expect(stageOn(null)).resolves.toBe("accept");
}, 90_000);
