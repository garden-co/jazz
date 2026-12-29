import { afterEach, describe, expect, it, vi } from "vitest";
import {
  cleanUpTestApp,
  openEncryptedTestDevice,
  pollTestValue as until,
  serveEncryptedTestApp,
  testApp,
} from "../testing/index.js";
import { createJazz, remote } from "../backend/index.js";
import { startLocalJazzServer } from "../dev/dev-server.js";
import type { JazzClient, MutationErrorEvent } from "./client.js";
import { WriteBaseChangedError } from "./write-base-changed-error.js";
import { ownerPreparation } from "./write-preparation.js";

// A write can wait: behind an earlier one, for a row to load, or for the key
// of an encrypted space. These tests change its row meanwhile. Each holds the
// device's write queue (or its key check) until the other device's edit
// arrived, so nothing depends on timing.

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  vi.restoreAllMocks();
  await cleanUpTestApp(cleanups);
});

const app = testApp({
  tables: {
    projects: { columns: { name: "string" } },
    docs: {
      columns: {
        text: { type: "string", merge: "text" },
        count: { type: "int", merge: "counter", default: 0 },
        label: "string?",
      },
    },
    pages: {
      columns: { edition: "string", text: { type: "string", merge: "text" } },
      branchBy: ["edition"],
    },
    secrets: {
      columns: {
        project: "uuid",
        body: { type: "bytes", merge: "text" },
        note: "bytes",
      },
      relations: { of: { rel: "projects", column: "project" } },
      encryption: {
        space: "project",
        scope: "projects",
        columns: { body: "string", note: "string" },
      },
    },
  },
} as never) as any;
const open = { read: "true", insert: "true", update: "true", delete: "true" };
const member = "exists __e2ee_members(scopeId = table_id('projects'), identifier = ";
const inProject = `${member}this.project, accountId = session.user)`;
const permissions = {
  format: 1,
  tables: {
    projects: {
      read: `${member}this.id, accountId = session.user)`,
      insert: "$createdBy.account = session.user",
      update: "$createdBy.account = session.user",
    },
    docs: open,
    pages: open,
    secrets: { read: inProject, insert: inProject, update: inProject },
  },
} as never;
const GLOBAL = { tier: "global" } as const;

// Untyped, as this file's app is: it names a merge kind per column.
type Device = Omit<Awaited<ReturnType<typeof openEncryptedTestDevice>>, "db"> & { db: any };

function clientOf(device: Device): JazzClient {
  return device.db.getClient(app.docs._schema);
}

/** Make `device`'s writes wait until the returned function is called. */
function holdWrites(device: Device): () => void {
  let release!: () => void;
  const held = new Promise<void>((resolve) => (release = resolve));
  void ownerPreparation(clientOf(device) as never).run(() => held);
  return release;
}

/** What `device`'s live query shows of one row: it doesn't wait for held writes. */
function watch(device: Device, query: any) {
  let row: any;
  const stop = device.db.subscribe(query, (update: any) => {
    row = (update.rows ?? update.all ?? update)?.[0];
  });
  cleanups.push(async () => (typeof stop === "function" ? stop() : stop?.unsubscribe?.()));
  return (column: string, value: unknown) =>
    until(
      async () => (row?.[column] === value ? true : undefined),
      () => `${column} to show ${JSON.stringify(value)}, not ${JSON.stringify(row)}`,
    );
}

async function devices() {
  const host = await serveEncryptedTestApp({ app, permissions }, cleanups);
  const device = (): Promise<Device> =>
    openEncryptedTestDevice(host, { app, permissions }, cleanups);
  return { device, alice: await device(), bob: await device() };
}

async function sharedDoc(values: object = {}) {
  const { device, alice, bob } = await devices();
  const doc = await bob.db
    .insert(app.docs, { text: "one two", count: 5, label: "first", ...values })
    .wait(GLOBAL);
  const query = app.docs.where({ id: doc.id });
  const shows = watch(alice, query);
  await shows("text", "one two");
  const stored = async () => (await bob.db.all(query, { tier: "remote" }))[0] as any;
  return { device, alice, bob, id: doc.id as string, shows, stored };
}

const failure = (write: { wait(options: typeof GLOBAL): Promise<unknown> }) =>
  write.wait(GLOBAL).then(
    () => undefined,
    (error: unknown) => error,
  );

describe("a write that waited", () => {
  it.each(["update", "upsert"] as const)(
    "is not stored if its text changed since the call (%s)",
    async (operation) => {
      const { alice, bob, id, shows, stored } = await sharedDoc();
      const release = holdWrites(alice);
      const values = { text: "one two three", label: "mine" };
      const write = alice.db[operation](app.docs, id, values);
      // The first edit to arrive after the call returned.
      await bob.db.update(app.docs, id, { text: "zero one two" }).wait(GLOBAL);
      await shows("text", "zero one two");
      release();
      const error = (await failure(write)) as WriteBaseChangedError;
      expect(error).toBeInstanceOf(WriteBaseChangedError);
      expect(error).toMatchObject({
        code: "write_base_changed",
        table: "docs",
        id,
        columns: ["text"],
      });
      expect(error.values).toEqual(values);
      expect(error.message).toBe(
        `${operation === "update" ? "Update" : "Upsert"} of \`docs\` was not stored: \`text\` ` +
          "changed while the write was waiting. Read the row and write again.",
      );
      // Nothing of it was stored, so the app can read the row and write again.
      expect(await stored()).toMatchObject({ text: "zero one two", label: "first" });
      await alice.db[operation](app.docs, id, { text: "zero one two three" }).wait(GLOBAL);
      expect(await stored()).toMatchObject({ text: "zero one two three" });
    },
  );

  it("is not stored if its counter changed since the call", async () => {
    const { alice, bob, id, shows, stored } = await sharedDoc();
    const release = holdWrites(alice);
    const write = alice.db.update(app.docs, id, { count: 6 });
    await bob.db.update(app.docs, id, { count: 6 }).wait(GLOBAL);
    await shows("count", 6);
    release();
    expect(await failure(write)).toMatchObject({ columns: ["count"] });
    await alice.db.update(app.docs, id, { count: 7 }).wait(GLOBAL);
    expect(await stored()).toMatchObject({ count: 7 });
  });

  it("is stored if only other columns changed", async () => {
    const { alice, bob, id, shows, stored } = await sharedDoc();
    const release = holdWrites(alice);
    // `count` merges, but the first write doesn't name it; `label`, which
    // both name, doesn't merge.
    const writes = [
      alice.db.update(app.docs, id, { text: "one two three", label: "mine" }),
      alice.db.update(app.docs, id, { label: "mine again" }),
    ];
    await bob.db.update(app.docs, id, { count: 9, label: "theirs" }).wait(GLOBAL);
    await shows("label", "theirs");
    release();
    await Promise.all(writes.map((write) => write.wait(GLOBAL)));
    expect(await stored()).toMatchObject({ text: "one two three", count: 9, label: "mine again" });
  });

  it("follows its author's own writes before it", async () => {
    const { alice, id, stored } = await sharedDoc();
    const release = holdWrites(alice);
    const writes = [
      alice.db.update(app.docs, id, { text: "one two thre" }),
      alice.db.update(app.docs, id, { text: "one two three", count: 6 }),
      alice.db.upsert(app.docs, id, { text: "one two three four" }),
      alice.db.update(app.docs, id, { text: "two three four", count: 7 }),
    ];
    release();
    await Promise.all(writes.map((write) => write.wait(GLOBAL)));
    expect(await stored()).toMatchObject({ text: "two three four", count: 7 });
  });

  it("follows a row its author inserted while waiting", async () => {
    const { alice, bob } = await sharedDoc();
    const release = holdWrites(alice);
    const doc = alice.db.insert(app.docs, { text: "new" });
    const write = alice.db.update(app.docs, doc.value.id, { text: "new text" });
    release();
    await write.wait(GLOBAL);
    const query = app.docs.where({ id: doc.value.id });
    expect(await bob.db.all(query, { tier: "remote" })).toMatchObject([{ text: "new text" }]);
  });

  // An editor that saves while its first save still waits, right after opening.
  const saves = ["one two t", "one two ", "one two", "one two t", "one two th", "one two three"];

  it("is stored for each save of someone typing", async () => {
    const { alice, id, stored } = await sharedDoc();
    const release = holdWrites(alice);
    const writes = saves.map((text) => alice.db.update(app.docs, id, { text }));
    release();
    await Promise.all(writes.map((write) => write.wait(GLOBAL)));
    expect(await stored()).toMatchObject({ text: "one two three" });
  });

  it("is not stored for any save of someone typing once another edit arrived", async () => {
    const { alice, bob, id, shows, stored } = await sharedDoc();
    const release = holdWrites(alice);
    const writes = saves.map((text) => alice.db.update(app.docs, id, { text }));
    await bob.db.update(app.docs, id, { text: "zero one two" }).wait(GLOBAL);
    await shows("text", "zero one two");
    release();
    // Those behind the first one follow it: none replaces the other edit.
    for (const error of await Promise.all(writes.map(failure)))
      expect(error).toMatchObject({ code: "write_base_changed" });
    expect(await stored()).toMatchObject({ text: "zero one two" });
  });

  it("does not replace its author's own write unseen", async () => {
    const { alice, id, stored } = await sharedDoc();
    const release = holdWrites(alice);
    const first = alice.db.update(app.docs, id, { text: "one two three" });
    // Made from "one two", which the live query still shows.
    const second = alice.db.update(app.docs, id, { text: "zero one two" });
    release();
    await first.wait(GLOBAL);
    expect(await failure(second)).toMatchObject({ code: "write_base_changed" });
    expect(await stored()).toMatchObject({ text: "one two three" });
  });

  it("is stored after the server confirmed its author's earlier write", async () => {
    const { alice, id, shows, stored } = await sharedDoc();
    await alice.db.update(app.docs, id, { text: "one two three" });
    const release = holdWrites(alice);
    const write = alice.db.update(app.docs, id, { text: "one two three four" });
    await shows("text", "one two three");
    await until(
      async () => (alice.db.getSyncStatus().pendingUploads === 0 ? true : undefined),
      "the first write to be confirmed",
    );
    release();
    await write.wait(GLOBAL);
    expect(await stored()).toMatchObject({ text: "one two three four" });
  });

  it("counts many queued counter writes once each", async () => {
    const { alice, id, stored } = await sharedDoc();
    const reads = vi.spyOn(clientOf(alice).getRuntime(), "heldRow");
    const release = holdWrites(alice);
    const writes = Array.from({ length: 200 }, (_, index) =>
      alice.db.update(app.docs, id, { count: 6 + index }),
    );
    release();
    await Promise.all(writes.map((write) => write.wait(GLOBAL)));
    expect(await stored()).toMatchObject({ count: 205 });
    // A few reads per write, however many wait behind it.
    expect(reads.mock.calls.length).toBeLessThan(200 * 6);
  });

  it("keeps an update made from a text it names", async () => {
    const { alice, bob, id, shows, stored } = await sharedDoc();
    const release = holdWrites(alice);
    const write = alice.db.update(
      app.docs,
      id,
      { text: "one two three" },
      { editedFrom: { text: "one two" } },
    );
    await bob.db.update(app.docs, id, { text: "zero one two" }).wait(GLOBAL);
    await shows("text", "zero one two");
    release();
    await write.wait(GLOBAL);
    expect(await stored()).toMatchObject({ text: "zero one two three" });
  });

  it("is made from the row it loads, if the device held none", async () => {
    const { device, bob, id, stored } = await sharedDoc();
    const carol = await device();
    const release = holdWrites(carol);
    const write = carol.db.update(app.docs, id, { text: "one two three" });
    await bob.db.update(app.docs, id, { text: "zero one two" }).wait(GLOBAL);
    release();
    await write.wait(GLOBAL);
    expect(await stored()).toMatchObject({ text: "one two three" });
  });
});

describe("a branch write that waited", () => {
  const draft = { branch: "draft", base: "main" } as const;

  async function sharedPage() {
    const { alice, bob } = await devices();
    const values = { edition: "main", text: "one two" };
    const page = await bob.db.insert(app.pages, values, { branch: "main" }).wait(GLOBAL);
    await bob.db.update(app.pages, page.id, { text: "one two" }, draft).wait(GLOBAL);
    let row: any;
    const stop = alice.db.subscribe(
      app.pages.where({ id: page.id }),
      (update: any) => {
        row = (update.rows ?? update.all ?? update)?.[0];
      },
      draft,
    );
    cleanups.push(async () => (typeof stop === "function" ? stop() : stop?.unsubscribe?.()));
    const shows = (text: string) =>
      until(async () => (row?.text === text ? true : undefined), `the draft to show ${text}`);
    await shows("one two");
    const stored = async () =>
      ((await bob.db.all(app.pages, { ...draft, tier: "remote" })) as any[]).map((r) => r.text);
    return { alice, bob, id: page.id as string, shows, stored };
  }

  it("is not stored if its text changed on the branch", async () => {
    const { alice, bob, id, shows, stored } = await sharedPage();
    const release = holdWrites(alice);
    const write = alice.db.update(app.pages, id, { text: "one two three" }, draft);
    await bob.db.update(app.pages, id, { text: "zero one two" }, draft).wait(GLOBAL);
    await shows("zero one two");
    release();
    expect(await failure(write)).toMatchObject({ code: "write_base_changed", columns: ["text"] });
    expect(await stored()).toEqual(["zero one two"]);
  });

  it("is stored if nobody else changed it", async () => {
    const { alice, id, stored } = await sharedPage();
    const release = holdWrites(alice);
    const writes = [
      alice.db.update(app.pages, id, { text: "one two three" }, draft),
      alice.db.update(app.pages, id, { text: "one two three four" }, draft),
    ];
    release();
    await Promise.all(writes.map((write) => write.wait(GLOBAL)));
    expect(await stored()).toEqual(["one two three four"]);
  });
});

describe("a transaction whose write waited", () => {
  it("is not stored if the text changed since the call", async () => {
    const { alice, bob, id, shows, stored } = await sharedDoc();
    const release = holdWrites(alice);
    const tx = alice.db.beginTransaction();
    tx.update(app.docs, id, { label: "mine" });
    tx.update(app.docs, id, { text: "one two three" });
    const commit = tx.commit();
    await bob.db.update(app.docs, id, { text: "zero one two" }).wait(GLOBAL);
    await shows("text", "zero one two");
    release();
    expect(await failure(commit)).toMatchObject({
      code: "write_base_changed",
      columns: ["text"],
      values: { text: "one two three" },
    });
    expect(await stored()).toMatchObject({ text: "zero one two", label: "first" });
  });

  it("is stored with several writes of one row", async () => {
    const { alice, id, stored } = await sharedDoc();
    const release = holdWrites(alice);
    const before = alice.db.update(app.docs, id, { text: "one two thr" });
    const tx = alice.db.beginTransaction();
    tx.update(app.docs, id, { text: "one two three" });
    tx.upsert(app.docs, id, { text: "one two three four", count: 6 });
    const commit = tx.commit();
    release();
    await before.wait(GLOBAL);
    await commit.wait(GLOBAL);
    const write = alice.db.update(app.docs, id, { text: "one two three four five", count: 7 });
    await write.wait(GLOBAL);
    expect(await stored()).toMatchObject({ text: "one two three four five", count: 7 });
  });

  it("does not replace a write its author made after it", async () => {
    const { alice, id, stored } = await sharedDoc();
    const release = holdWrites(alice);
    const tx = alice.db.beginTransaction();
    tx.update(app.docs, id, { text: "one two three" });
    const commit = tx.commit();
    // Stored before the transaction, which commits once its writes are staged.
    const write = alice.db.update(app.docs, id, { text: "one two three four" });
    release();
    await write.wait(GLOBAL);
    expect(await failure(commit)).toMatchObject({ code: "write_base_changed" });
    expect(await stored()).toMatchObject({ text: "one two three four" });
  });

  it.each([true, false])("reports a commit only if nobody waits (waits: %s)", async (waits) => {
    const { alice, bob, id, shows } = await sharedDoc();
    const events: MutationErrorEvent[] = [];
    alice.db.onMutationError((event: MutationErrorEvent) => events.push(event));
    const release = holdWrites(alice);
    const committed = alice.db.transaction((tx: any) => {
      tx.update(app.docs, id, { text: "one two three" });
    });
    await bob.db.update(app.docs, id, { text: "zero one two" }).wait(GLOBAL);
    await shows("text", "zero one two");
    release();
    if (waits) {
      expect(await failure(await committed)).toMatchObject({ code: "write_base_changed" });
      await new Promise((resolve) => setTimeout(resolve, 0));
      expect(events).toEqual([]);
    } else {
      await until(async () => (events.length > 0 ? true : undefined), "the event");
      expect(events).toMatchObject([{ code: "write_base_changed", write: { table: "docs", id } }]);
    }
  });
});

describe("a write that waited for a key", () => {
  /**
   * A row both devices read, and a way to make `alice` wait for its key: her
   * next write is refused as `key-pending`, as after a member was removed,
   * until the returned function is called.
   */
  async function sharedSecret() {
    const { alice, bob } = await devices();
    const project = await bob.db.insert(app.projects, { name: "band" }).wait(GLOBAL);
    await bob.db.encryption.members
      .add({ table: "projects", id: project.id }, alice.account)
      .wait(GLOBAL);
    const secret = await bob.db
      .insert(app.secrets, { project: project.id, body: "one two", note: "first" })
      .wait(GLOBAL);
    await bob.db.encryption.keys.deliver();
    const query = app.secrets.where({ id: secret.id });
    const shows = watch(alice, query);
    await shows("body", "one two");
    const holdKey = () => {
      const { db } = clientOf(alice).getRuntime() as any;
      const pending = Object.assign(new Error("key-pending"), {
        code: "not_observed",
        reason: "key-pending",
        space: { scopeId: crypto.randomUUID(), identifier: project.id },
      });
      const refused = ["insert", "update", "upsert"].map((name) =>
        vi.spyOn(db, name).mockImplementation(() => {
          throw pending;
        }),
      );
      let released = false;
      let release!: () => void;
      const ready = new Promise<void>((resolve) => (release = resolve));
      const { native } = (clientOf(alice).getRuntime() as any).ownerRuntime.encryptionState;
      const call = native.encryptionCall.bind(native);
      vi.spyOn(native, "encryptionCall").mockImplementation(async (name: any, args: any) => {
        // Only this refusal is made up: the engine's own check follows it.
        if (name !== "retryWrite" || args.identifier !== pending.space.identifier || released)
          return call(name, args);
        await ready;
        return JSON.stringify("retry");
      });
      return () => {
        for (const refusal of refused) refusal.mockRestore();
        released = true;
        release();
      };
    };
    const stored = async () => (await bob.db.all(query, { tier: "remote" }))[0] as any;
    return { alice, bob, project: project.id, id: secret.id as string, shows, stored, holdKey };
  }

  it.each(["update", "upsert"] as const)(
    "is not stored if its text changed since the call (%s)",
    async (operation) => {
      const { alice, bob, id, shows, stored, holdKey } = await sharedSecret();
      const release = holdKey();
      const write = alice.db[operation](app.secrets, id, { body: "one two three" });
      await bob.db.update(app.secrets, id, { body: "zero one two" }).wait(GLOBAL);
      await shows("body", "zero one two");
      release();
      expect(await failure(write)).toMatchObject({
        code: "write_base_changed",
        columns: ["body"],
      });
      expect(await stored()).toMatchObject({ body: "zero one two" });
    },
  );

  it("is stored if only encrypted columns that don't merge changed", async () => {
    const { alice, bob, id, shows, stored, holdKey } = await sharedSecret();
    const release = holdKey();
    const writes = [
      alice.db.update(app.secrets, id, { body: "one two three", note: "mine" }),
      alice.db.update(app.secrets, id, { body: "one two three four" }),
    ];
    await bob.db.update(app.secrets, id, { note: "theirs" }).wait(GLOBAL);
    await shows("note", "theirs");
    release();
    await Promise.all(writes.map((write) => write.wait(GLOBAL)));
    expect(await stored()).toMatchObject({ body: "one two three four", note: "mine" });
  });

  it("is not stored behind an insert that waits, if its text changed", async () => {
    const { alice, bob, id, project, shows, stored, holdKey } = await sharedSecret();
    const release = holdKey();
    const inserted = alice.db.insert(app.secrets, { project, body: "new", note: "" });
    const write = alice.db.update(app.secrets, id, { body: "one two three" });
    await bob.db.update(app.secrets, id, { body: "zero one two" }).wait(GLOBAL);
    await shows("body", "zero one two");
    release();
    await inserted.wait(GLOBAL);
    expect(await failure(write)).toMatchObject({ code: "write_base_changed" });
    expect(await stored()).toMatchObject({ body: "zero one two" });
  });

  it("is not stored if its text could not be read at the call", async () => {
    const { alice, id, stored } = await sharedSecret();
    const release = holdWrites(alice);
    const held = vi.spyOn(clientOf(alice).getRuntime(), "heldRow").mockReturnValue("unreadable");
    const text = alice.db.update(app.secrets, id, { body: "one two three" });
    const other = alice.db.update(app.secrets, id, { note: "mine" });
    held.mockRestore();
    release();
    const error = (await failure(text)) as Error;
    expect(error).toMatchObject({ code: "write_base_changed", columns: ["body"] });
    expect(error.message).toContain("`body` could not be read when the write was made.");
    await other.wait(GLOBAL);
    expect(await stored()).toMatchObject({ body: "one two", note: "mine" });
  });
});

describe("a backend's write for a user that waited", () => {
  const team = testApp({
    tables: {
      docs: { columns: { text: { type: "string", merge: "text" } } },
      members: {
        columns: { doc: "uuid", user: "uuid" },
        relations: { of: { rel: "docs", column: "doc" } },
      },
    },
  } as never) as any;
  const member = "exists members(doc = this.id, user = session.user)";
  const rules = { format: 1, tables: { docs: { read: member, insert: "true", update: member } } };

  async function backend() {
    const appId = crypto.randomUUID();
    const core = await startLocalJazzServer({ appId, inMemory: true });
    cleanups.push(() => core.stop());
    const start = async () => {
      const jazz = await createJazz({
        app: team,
        permissions: rules as never,
        store: remote({ url: core.url, appId, secret: core.adminSecret }),
        authenticate: () => null,
      }).ready();
      cleanups.push(() => jazz.close());
      return { jazz, client: (await jazz.createClient()) as any };
    };
    const other = await start();
    const { client } = await start();
    const users = { bob: "", eve: "" };
    for (const name of ["bob", "eve"] as const)
      users[name] = await other.jazz.createAccountFor(name);
    const doc = await other.client.db.insert(team.docs, { text: "one two" }).wait(GLOBAL);
    await other.client.db.insert(team.members, { doc: doc.id, user: users.bob }).wait(GLOBAL);
    // The backend holds the row: it may read it, whatever the user may.
    const query = team.docs.where({ id: doc.id });
    let text: unknown;
    client.db.subscribe(query, (update: any) => {
      text = (update.rows ?? update.all ?? update)?.[0]?.text;
    });
    const shows = (value: string) =>
      until(async () => (text === value ? true : undefined), `the backend to hold ${value}`);
    await shows("one two");
    const hold = () => {
      let release!: () => void;
      const held = new Promise<void>((resolve) => (release = resolve));
      void ownerPreparation(client.db.getClient(team.docs._schema)).run(() => held);
      return release;
    };
    const change = async () => {
      await other.client.db.update(team.docs, doc.id, { text: "zero one two" }).wait(GLOBAL);
      await shows("zero one two");
    };
    return { client, id: doc.id as string, hold, change };
  }

  it("tells a user who may read the row, and only their listeners", async () => {
    const { client, id, hold, change } = await backend();
    const bob = await client.forUser({ userId: "bob", claims: {} });
    const eve = await client.forUser({ userId: "eve", claims: {} });
    const events: Record<string, string[]> = { bob: [], eve: [], backend: [] };
    bob.onMutationError((event: MutationErrorEvent) => events.bob!.push(event.code));
    eve.onMutationError((event: MutationErrorEvent) => events.eve!.push(event.code));
    client.db.onMutationError((event: MutationErrorEvent) => events.backend!.push(event.code));
    const release = hold();
    const write = bob.update(team.docs, id, { text: "one two three" });
    bob.update(team.docs, id, { text: "one two three four" });
    await change();
    release();
    expect(await failure(write)).toMatchObject({ code: "write_base_changed", columns: ["text"] });
    await until(async () => (events.bob!.length > 0 ? true : undefined), "bob's event");
    expect(events).toEqual({ bob: ["write_base_changed"], eve: [], backend: [] });
  });

  it("tells a user who may not read it nothing", async () => {
    const { client, id, hold, change } = await backend();
    const eve = await client.forUser({ userId: "eve", claims: {} });
    const refusal = async (row: string, during: () => Promise<void>) => {
      const release = hold();
      const write = eve.update(team.docs, row, { text: "one two three" });
      await during();
      release();
      const { name, code, message } = (await failure(write)) as Error & { code: string };
      return { name, code, message };
    };
    const missing = await refusal(crypto.randomUUID(), async () => {});
    expect(missing.code).toBe("permission_denied");
    expect(await refusal(id, change)).toEqual(missing);
  });
});

describe("the event of a write that was not stored", () => {
  async function refused(listen: boolean) {
    const { alice, bob, id, shows } = await sharedDoc();
    const events: MutationErrorEvent[] = [];
    const logged = vi.spyOn(console, "error").mockImplementation(() => {});
    if (listen) alice.db.onMutationError((event: MutationErrorEvent) => events.push(event));
    const release = holdWrites(alice);
    alice.db.update(app.docs, id, { text: "a private thought" });
    await bob.db.update(app.docs, id, { text: "zero one two" }).wait(GLOBAL);
    await shows("text", "zero one two");
    release();
    await until(
      async () => (events.length + logged.mock.calls.length > 0 ? true : undefined),
      "the event",
    );
    return { id, events, logged };
  }

  it("names the row and keeps what was to be written out of serializing", async () => {
    const { id, events } = await refused(true);
    expect(events).toHaveLength(1);
    const [event] = events as [MutationErrorEvent];
    expect(event).toMatchObject({ code: "write_base_changed", write: { table: "docs", id } });
    expect(event.write!.values).toEqual({ text: "a private thought" });
    expect(JSON.stringify(event)).not.toContain("private");
    expect(JSON.stringify({ ...event, write: { ...event.write } })).not.toContain("private");
  });

  it("is logged without it", async () => {
    const { inspect } = await import("node:util");
    const { logged } = await refused(false);
    for (const call of logged.mock.calls)
      expect(inspect(call, { showHidden: true, depth: 10 })).not.toContain("private");
    expect(logged.mock.calls[0]![1]).toMatchObject({ code: "write_base_changed" });
  });

  it("has a matching error that serializes without it", () => {
    const values = { text: "a private thought" };
    const error = new WriteBaseChangedError("Update", "docs", "1", ["text"], values);
    expect(error.values).toBe(values);
    expect(JSON.stringify(error)).not.toContain("private");
    expect({ ...error }).not.toHaveProperty("values");
    expect(`${error.stack}${error.message}`).not.toContain("private");
  });
});
