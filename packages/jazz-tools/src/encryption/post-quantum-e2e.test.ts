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

it("a new app starts at refuse; a new device publishes its post-quantum keys on its own, and the count shows it", async () => {
  // No setting sent and no encrypted data yet, so the core decides "refuse".
  const host = await serve();
  await expect(host.jazz.encryption.keyCounts()).resolves.toEqual({
    total: 0,
    published: 0,
    unpublished: 0,
    classicalKeys: "refuse",
  });
  await device(host);
  await device(host);
  await expect(published(host.jazz, 2)).resolves.toEqual({
    total: 2,
    published: 2,
    unpublished: 0,
    classicalKeys: "refuse",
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

it("sets encryption.classicalKeys on a remote core, which keeps it; a backend that set another value warns", async () => {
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

  // A third backend sets another value: the first, which set "refuse",
  // warns when it next reads the core's.
  await open({ classicalKeys: "unpublished-only" });
  await expect(first.encryption.keyCounts()).resolves.toMatchObject({
    classicalKeys: "unpublished-only",
  });
  expect(warn).toHaveBeenCalledWith(
    expect.stringContaining('encryption.classicalKeys is "unpublished-only"'),
  );
}, 60_000);
