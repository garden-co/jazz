import { afterEach, describe, expect, it } from "vitest";
import { createDb as createLocalFirstDb } from "../runtime/default-create-db.js";
import { isThinDb } from "../runtime/local-first-upgrade.js";
import { memoryTestAccountStore, startTestJazz, testApp } from "../testing/index.js";
import { openBrowserSessionCore } from "./create-jazz-session.js";

// A transaction that waits behind a stream on the thin client while the page
// switches to the local-first one, and the server never answers.
const app = testApp({
  tables: {
    notes: { columns: { text: "string", n: { type: "int", merge: "counter", default: 0 } } },
  },
} as never) as any;
const open = { read: "true", insert: "true", update: "true", delete: "true" };
const permissions = { format: 1, tables: { notes: open } } as never;
const GLOBAL = { tier: "global" } as const;
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const cleanups: Array<() => unknown> = [];
afterEach(async () => {
  for (const clean of cleanups.splice(0).reverse())
    await Promise.race([Promise.resolve(clean()).catch(() => {}), sleep(1_000)]);
});

/** Once `silence` is called, what the clients open so far send goes nowhere. */
function controlledNetwork() {
  const Real = globalThis.WebSocket;
  const silent = new WeakSet<WebSocket>();
  const sockets = new Set<WebSocket>();
  globalThis.WebSocket = class extends Real {
    constructor(...args: ConstructorParameters<typeof WebSocket>) {
      super(...args);
      sockets.add(this);
    }
    override send(data: any) {
      if (!silent.has(this)) super.send(data);
    }
  } as never;
  cleanups.push(() => void (globalThis.WebSocket = Real));
  return () => {
    for (const socket of sockets) silent.add(socket);
  };
}

async function setup() {
  const server = await startTestJazz({ app, permissions, coreOptions: { inMemory: true } });
  cleanups.push(() => server.stop());
  const silence = controlledNetwork();
  const session: any = await openBrowserSessionCore({
    scope: server.appId,
    serverUrl: server.url,
    store: memoryTestAccountStore(),
    initial: "device",
    driver: { type: "memory" },
  } as never);
  cleanups.push(() => session.close());
  const db = session.getSnapshot().client!.db as any;
  const { id } = await db.insert(app.notes, { text: "start", n: 5 }).wait(GLOBAL);
  let end!: () => void;
  const ended = new Promise<void>((resolve) => (end = resolve));
  const streamed = db.insertStreaming(app.notes, {
    text: (async function* () {
      yield "streamed ";
      await ended;
      yield "note";
    })(),
  });
  return { db, id, silence, streamed, end };
}

const forms = ["beginTransaction", "transaction"] as const;
async function commit(form: (typeof forms)[number], db: any, id: string) {
  const write = (tx: any) => tx.update(app.notes, id, { text: "two", n: 6 });
  if (form === "transaction") return db.transaction(write);
  const tx = db.beginTransaction();
  write(tx);
  return tx.commit();
}

describe.each(forms)("a waiting %s while the page switches to local-first", (form) => {
  it("doesn't hold up the app when no answer comes", async () => {
    const { db, id, silence, streamed, end } = await setup();
    commit(form, db, id).then(
      (handle) => handle.wait(GLOBAL).catch(() => {}),
      () => {},
    );
    await sleep(20);
    const later = db.update(app.notes, id, { text: "three", n: 7 });
    later.wait(GLOBAL).catch(() => {});
    void streamed.then(() => silence());
    end();
    await streamed;
    await db.upgradeToLocalFirst(async () => ({ createClient: createLocalFirstDb }));
    const working = Promise.all([
      db.insert(app.notes, { text: "after the switch" }).wait({ tier: "local" }),
      db.all(app.notes, { tier: "local-first" }),
    ]).then(() => "works");
    expect(await Promise.race([working, sleep(5_000)])).toBe("works");
  }, 60_000);
});

it("a callback that writes nothing doesn't wait for the write before it", async () => {
  const { db, id, streamed, end } = await setup();
  const none = db.transaction(() => "nothing").then(() => "done");
  expect(await Promise.race([none, sleep(2_000)])).toBe("done");
  // One that reads does, and gets its answer.
  const read = db.transaction((tx: any) => tx.one(app.notes.where({ id })));
  end();
  await streamed;
  await read;
}, 60_000);
