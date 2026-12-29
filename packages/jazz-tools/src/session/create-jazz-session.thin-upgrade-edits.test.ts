import { afterEach, describe, expect, it, vi } from "vitest";
import { createDb as createLocalFirstDb } from "../runtime/default-create-db.js";
import { isThinDb, type LocalFirstLoader } from "../runtime/local-first-upgrade.js";
import type { Db } from "../runtime/db.js";
import type { AccountStore } from "../accounts/persistence.js";
import { startTestJazz, testApp, type TestJazz } from "../testing/index.js";
import { holdConnections, thinConnection } from "../runtime/testing/hold-connections.js";
import { DbClosedError } from "../runtime/graceful-shutdown-error.js";
import { openBrowserSessionCore, type BrowserJazzSession } from "./create-jazz-session.js";

// The band-book E2E lost keystrokes typed while the page upgraded from the
// thin client to the local-first one (beta.7 release gate): each keystroke is
// an `applyDiffs` splice at the end of the text the user sees. The thin
// client's last keystrokes were still on their way to the server when the
// session handed over, so the local-first store held an older, shorter text,
// and the next keystroke's splice was past its end: "value range is out of
// bounds", for it and every key after it.
//
// The local-first client's writes now wait for the thin client's last ones,
// whichever way either was made: each test here leaves one kind of thin
// write unanswered at the hand-over, or makes one kind of write after it.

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
function keystroke(typed: string, key: string) {
  return {
    applyDiffs: {
      text: {
        within: { from: 0, to: typed.length },
        splices: [{ at: typed.length, delete: 0, insert: key }],
      },
    },
  };
}

function type(db: Db, id: string, typed: string, key: string) {
  return db.update(app.notes, id, {}, keystroke(typed, key));
}

/**
 * A thin session with a note whose text the server confirmed as `confirmed`,
 * a live query on it (as the app's page has), and a way to keep back what
 * the thin client sends from then on.
 */
async function thinSessionWithNote(confirmed: string) {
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
  const { id } = await db.insert(app.notes, { text: confirmed }).wait({ tier: "global" });
  const stop = db.subscribe(app.notes, { onUpdate: () => {} });
  const thin = db.currentRuntime();
  return {
    session,
    db,
    id,
    /** What the thin client sends from now on stays on its way. */
    hold: () => connections.hold(thinConnection(thin)),
    release: () => connections.release(),
    async upgrade() {
      await db.upgradeToLocalFirst(loadLocalFirst);
      expect(isThinDb(db)).toBe(false);
    },
    /** The note's text locally, and as the server stored it. */
    async expectText(text: string) {
      expect((await db.all(app.notes)).map((row) => row.text)).toEqual([text]);
      expect((await db.all(app.notes, { tier: "remote" })).map((row) => row.text)).toEqual([text]);
      stop();
    },
  };
}

/** Run `typeAfter` (writes made after the hand-over), then send what was held. */
function afterHandOver<T>(note: { release(): void }, typeAfter: () => T): T {
  try {
    return typeAfter();
  } finally {
    note.release();
  }
}

describe("thin to local-first upgrade", () => {
  describe("thin writes still unanswered at the hand-over", () => {
    it("standalone writes: a keystroke after it applies to the text they made", async () => {
      const note = await thinSessionWithNote("Br");
      note.hold();
      const unanswered = [type(note.db, note.id, "Br", "i"), type(note.db, note.id, "Bri", "d")];
      await note.upgrade();
      const after = afterHandOver(note, () => [
        type(note.db, note.id, "Brid", "g"),
        type(note.db, note.id, "Bridg", "e"),
      ]);
      for (const write of [...unanswered, ...after]) await write.wait({ tier: "global" });
      await note.expectText("Bridge");
    }, 60_000);

    it("a transaction's commit still being sent: a keystroke after it applies to the text it made", async () => {
      const note = await thinSessionWithNote("Br");
      note.hold();
      // Its staged write and its commit both wait for the server.
      const tx = note.db.beginTransaction();
      tx.update(app.notes, note.id, {}, keystroke("Br", "i"));
      tx.update(app.notes, note.id, {}, keystroke("Bri", "d"));
      const committed = tx.commit();
      await note.upgrade();
      const after = afterHandOver(note, () => type(note.db, note.id, "Brid", "g"));
      await committed.wait({ tier: "global" });
      await after.wait({ tier: "global" });
      await note.expectText("Bridg");
    }, 60_000);

    it("a stream still sending its value: a keystroke after it applies to the streamed text", async () => {
      const note = await thinSessionWithNote("");
      let finish!: () => void;
      const finished = new Promise<void>((resolve) => (finish = resolve));
      let started!: () => void;
      const sending = new Promise<void>((resolve) => (started = resolve));
      async function* text() {
        yield "Bri";
        started();
        await finished;
        yield "dge";
      }
      const streamed = note.db.updateStreaming(app.notes, note.id, { text: text() });
      await sending;
      await note.upgrade();
      // Typed at the end of the streamed text, once the stream sent it all.
      const after = afterHandOver(note, () => type(note.db, note.id, "Bridge", "!"));
      finish();
      await (await streamed).wait({ tier: "global" });
      await after.wait({ tier: "global" });
      await note.expectText("Bridge!");
    }, 60_000);
  });

  describe("writes made on the local-first client during the hand-off", () => {
    it("a callback transaction applies to the text the thin client's unanswered writes made", async () => {
      const note = await thinSessionWithNote("Br");
      note.hold();
      const unanswered = type(note.db, note.id, "Br", "i");
      await note.upgrade();
      const after = afterHandOver(note, () =>
        note.db.transaction((tx) => {
          tx.update(app.notes, note.id, {}, keystroke("Bri", "d"));
          tx.update(app.notes, note.id, {}, keystroke("Brid", "g"));
        }),
      );
      await unanswered.wait({ tier: "global" });
      await (await after).wait({ tier: "global" });
      await note.expectText("Bridg");
    }, 60_000);

    it("an explicit transaction applies to the text the thin client's unanswered writes made", async () => {
      const note = await thinSessionWithNote("Br");
      note.hold();
      const unanswered = type(note.db, note.id, "Br", "i");
      await note.upgrade();
      const committed = afterHandOver(note, () => {
        const tx = note.db.beginTransaction();
        tx.update(app.notes, note.id, {}, keystroke("Bri", "d"));
        tx.update(app.notes, note.id, {}, keystroke("Brid", "g"));
        return tx.commit();
      });
      await unanswered.wait({ tier: "global" });
      await committed.wait({ tier: "global" });
      await note.expectText("Bridg");
    }, 60_000);

    it("a write made after an explicit transaction's commit runs after that commit", async () => {
      const note = await thinSessionWithNote("Br");
      note.hold();
      const unanswered = type(note.db, note.id, "Br", "i");
      await note.upgrade();
      const [committed, after] = afterHandOver(note, () => {
        const tx = note.db.beginTransaction();
        tx.update(app.notes, note.id, { text: "A" });
        const committed = tx.commit();
        return [committed, note.db.update(app.notes, note.id, { text: "B" })] as const;
      });
      await unanswered.wait({ tier: "global" });
      await committed.wait({ tier: "global" });
      await after.wait({ tier: "global" });
      await note.expectText("B");
    }, 60_000);

    it("a keystroke made after an explicit transaction's commit applies to the text it made", async () => {
      const note = await thinSessionWithNote("Br");
      note.hold();
      const unanswered = type(note.db, note.id, "Br", "i");
      await note.upgrade();
      const [committed, after] = afterHandOver(note, () => {
        const tx = note.db.beginTransaction();
        tx.update(app.notes, note.id, {}, keystroke("Bri", "d"));
        tx.update(app.notes, note.id, {}, keystroke("Brid", "g"));
        const committed = tx.commit();
        return [committed, type(note.db, note.id, "Bridg", "e")] as const;
      });
      await unanswered.wait({ tier: "global" });
      await committed.wait({ tier: "global" });
      await after.wait({ tier: "global" });
      await note.expectText("Bridge");
    }, 60_000);

    it("a stream starts only after the thin client's unanswered writes reached it", async () => {
      const note = await thinSessionWithNote("Br");
      note.hold();
      const unanswered = type(note.db, note.id, "Br", "i");
      await note.upgrade();
      // A whole new value, so the text can't tell the order: whether the
      // stream started reading its source can.
      let started = false;
      async function* text() {
        started = true;
        yield "Bridge";
      }
      const streamed = note.db.updateStreaming(app.notes, note.id, { text: text() });
      await new Promise((resolve) => setTimeout(resolve, 50));
      expect(started).toBe(false);
      note.release();
      await unanswered.wait({ tier: "global" });
      await (await streamed).wait({ tier: "global" });
      expect(started).toBe(true);
      await note.expectText("Bridge");
    }, 60_000);

    it("closed during the hand-off: a held write fails as on a closed Db", async () => {
      const note = await thinSessionWithNote("Br");
      note.hold();
      type(note.db, note.id, "Br", "i");
      await note.upgrade();
      const held = type(note.db, note.id, "Bri", "d");
      const failed = held.wait({ tier: "local" }).then(
        () => undefined,
        (error: unknown) => error,
      );
      // Closed with the thin client's write still unanswered.
      await note.session.close();
      sessions.splice(sessions.indexOf(note.session), 1);
      note.release();
      const error = await failed;
      expect(error).toBeInstanceOf(DbClosedError);
    }, 60_000);
  });
});
