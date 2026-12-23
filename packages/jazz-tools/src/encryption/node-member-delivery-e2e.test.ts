import { afterEach, expect, it } from "vitest";
import { app } from "../../tests/fixtures/encrypted/jazz.generated.js";
import permissions from "../../tests/fixtures/encrypted/jazz.permissions.json";
import {
  cleanUpTestApp,
  openEncryptedTestDevice,
  pollTestValue as until,
  serveEncryptedTestApp,
} from "../testing/index.js";
import { unreadableRows } from "./index.js";

// End to end on Node: a wait at the global tier for a write that added
// members also waits for their key deliveries, so the adding client can close
// right after it and the members still read the space.

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(() => cleanUpTestApp(cleanups));

async function serve() {
  return serveEncryptedTestApp({ app, permissions, storage: "memory" }, cleanups);
}

async function device(host: Awaited<ReturnType<typeof serve>>) {
  return openEncryptedTestDevice(host, { app, permissions }, cleanups);
}

type Device = Awaited<ReturnType<typeof device>>;

/** Bob's read of the space's tasks, once the server has them: their titles, nothing unreadable. */
async function readsEverything(bob: Device, projectId: string, title: string) {
  const query = app.tasks.where({ projectId });
  const found = await until(async () => {
    const rows = await bob.db.all(query, { tier: "remote" });
    return rows.length > 0 ? rows : undefined;
  }, "bob's read of the space");
  expect(unreadableRows(found)).toEqual([]);
  expect(found.map((row) => row.title)).toEqual([title]);
}

it("a member added to an existing space reads it after the adder closes right after the global wait", async () => {
  const host = await serve();
  const alice = await device(host);
  const bob = await device(host);
  const project = await alice.db
    .insert(app.projects, { name: "plans", ownerId: alice.account })
    .wait({ tier: "global" });
  await alice.db
    .insert(app.tasks, { projectId: project.id, title: "first" })
    .wait({ tier: "global" });

  const added = await alice.db.encryption.members
    .add(app.projects, project.id, bob.account)
    .wait({ tier: "global" });
  expect(added.accountId).toBe(bob.account);
  // The tab closes at once.
  await alice.session.close();

  await readsEverything(bob, project.id, "first");
}, 90_000);

it("a member added with the space reads it after the creator closes right after the global wait", async () => {
  const host = await serve();
  const alice = await device(host);
  const bob = await device(host);
  const id = crypto.randomUUID();
  const created = await alice.db.transaction(async (tx) => {
    tx.insert(app.projects, { name: "plans", ownerId: alice.account }, { id });
    await tx.encryption.members.add(app.projects, id, bob.account);
    tx.insert(app.tasks, { projectId: id, title: "first" });
  });
  await created.wait({ tier: "global" });
  await alice.session.close();

  await readsEverything(bob, id, "first");
}, 90_000);

it("a member added before the first encrypted write reads it after the writer closes right after that write's global wait", async () => {
  const host = await serve();
  const alice = await device(host);
  const bob = await device(host);
  const project = await alice.db
    .insert(app.projects, { name: "plans", ownerId: alice.account })
    .wait({ tier: "global" });
  // The space has no key yet: nothing to deliver.
  await alice.db.encryption.members
    .add(app.projects, project.id, bob.account)
    .wait({ tier: "global" });

  // The first encrypted write creates the key; its wait covers Bob's.
  await alice.db
    .insert(app.tasks, { projectId: project.id, title: "first" })
    .wait({ tier: "global" });
  await alice.session.close();

  await readsEverything(bob, project.id, "first");
}, 90_000);

it("the first encrypted write's global wait covers the members' deliveries though the row was written again before it", async () => {
  const host = await serve();
  const alice = await device(host);
  const bob = await device(host);
  const project = await alice.db
    .insert(app.projects, { name: "plans", ownerId: alice.account })
    .wait({ tier: "global" });
  await alice.db.encryption.members
    .add(app.projects, project.id, bob.account)
    .wait({ tier: "global" });

  // Create, then patch at once: the first write's wait runs after both.
  // The fixture's rules allow no task update, so the server refuses the
  // patch; the row was written again on Alice's device all the same.
  const first = alice.db.insert(app.tasks, { projectId: project.id, title: "draft" });
  await alice.db.update(app.tasks, first.value.id, { title: "patched" }).wait({ tier: "local" });
  await first.wait({ tier: "global" });
  await alice.session.close();

  await readsEverything(bob, project.id, "draft");
}, 90_000);

it("a write that creates no key waits at the global tier as before", async () => {
  const host = await serve();
  const alice = await device(host);
  const project = await alice.db
    .insert(app.projects, { name: "plans", ownerId: alice.account })
    .wait({ tier: "global" });
  await alice.db
    .insert(app.tasks, { projectId: project.id, title: "first" })
    .wait({ tier: "global" });
  // The key exists: later writes, plain or in a transaction, have no
  // deliveries to wait for.
  const second = await alice.db
    .insert(app.tasks, { projectId: project.id, title: "second" })
    .wait({ tier: "global" });
  expect(second.title).toBe("second");
  const done = await alice.db.transaction((tx) => {
    tx.insert(app.tasks, { projectId: project.id, title: "third" });
    return "ok";
  });
  await expect(done.wait({ tier: "global" })).resolves.toBe("ok");
}, 90_000);
