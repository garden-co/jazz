import { afterEach, describe, expect, it, vi } from "vitest";
import { createDb as createLocalFirstDb } from "../runtime/default-create-db.js";
import { isThinDb, type LocalFirstLoader } from "../runtime/local-first-upgrade.js";
import type { Db } from "../runtime/db.js";
import type { AccountStore } from "../accounts/persistence.js";
import { startTestJazz, testApp, type TestJazz } from "../testing/index.js";
import { holdConnections } from "../runtime/testing/hold-connections.js";
import { openBrowserSessionCore, type BrowserJazzSession } from "./create-jazz-session.js";

// The band-book E2E lost keystrokes typed while the page upgraded from the
// thin client to the local-first one (beta.7 release gate): each keystroke is
// an `applyDiffs` splice at the end of the text the user sees. The thin
// client's last keystrokes were still on their way to the server when the
// session handed over, so the local-first store held an older, shorter text,
// and the next keystroke's splice was past its end: "value range is out of
// bounds", for it and every key after it.

const app = testApp({ tables: { notes: { columns: { text: "string" } } } });
const permissions = {
  format: 1,
  tables: {
    notes: {
      read: "$createdBy = session.user",
      insert: "true",
      update: "$createdBy = session.user",
    },
  },
};

let server: TestJazz | undefined;
const sessions: BrowserJazzSession[] = [];

afterEach(async () => {
  for (const session of sessions.splice(0)) await session.close();
  await server?.stop();
  server = undefined;
  vi.restoreAllMocks();
});

function memoryStore(): AccountStore {
  let stored: string | null = null;
  return {
    async read() {
      return stored;
    },
    async update(transform) {
      stored = transform(stored);
    },
  };
}

const loadLocalFirst: LocalFirstLoader = async () => ({ createClient: createLocalFirstDb });

/** One keystroke at the end of `typed`, as a text field sends it. */
function type(db: Db, id: string, typed: string, key: string) {
  return db.update(
    app.notes,
    id,
    {},
    {
      applyDiffs: {
        text: {
          within: { from: 0, to: typed.length },
          splices: [{ at: typed.length, delete: 0, insert: key }],
        },
      },
    },
  );
}

describe("thin to local-first upgrade", () => {
  it("applies a keystroke made after the hand-over to the text the thin client's unanswered keystrokes made", async () => {
    const connections = holdConnections();
    server = await startTestJazz({ app, permissions, coreOptions: { inMemory: true } });
    const session = await openBrowserSessionCore({
      scope: server.appId,
      serverUrl: server.url,
      store: memoryStore(),
      initial: "device",
      driver: { type: "memory" },
      // No loader: the session stays thin until the test upgrades it.
    });
    sessions.push(session);
    const db = session.getSnapshot().client!.db;
    expect(isThinDb(db)).toBe(true);
    const { id } = await db.insert(app.notes, { text: "" }).wait({ tier: "global" });
    const stop = db.subscribe(app.notes, { onUpdate: () => {} });

    // Confirmed by the server before the upgrade.
    await type(db, id, "", "B").wait({ tier: "global" });
    await type(db, id, "B", "r").wait({ tier: "global" });
    // Still on their way to the server when the session hands over.
    connections.hold();
    const unanswered = [type(db, id, "Br", "i"), type(db, id, "Bri", "d")];

    await db.upgradeToLocalFirst(loadLocalFirst);
    expect(isThinDb(db)).toBe(false);

    // Typed on the local-first client, against the text the user sees.
    let after;
    try {
      after = [type(db, id, "Brid", "g"), type(db, id, "Bridg", "e")];
    } finally {
      connections.release();
    }
    for (const write of [...unanswered, ...after]) await write.wait({ tier: "global" });

    // Locally, and as the server stored it.
    expect((await db.all(app.notes)).map((row) => row.text)).toEqual(["Bridge"]);
    expect((await db.all(app.notes, { tier: "remote" })).map((row) => row.text)).toEqual([
      "Bridge",
    ]);
    stop();
  }, 60_000);
});
