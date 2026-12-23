/** A live query always shows what a fresh read of the same query returns. */
import { afterEach, describe, expect, it } from "vitest";
import { testApp } from "../testing/test-app.js";
import { startTestJazz } from "../testing/test-jazz.js";
import type { Db, QueryBuilder } from "./db.js";
import { createDb } from "./default-create-db.js";
import { localAccountConfig } from "./testing/account-fixtures.js";

const app = testApp({
  tables: {
    lists: {
      columns: { name: "string" },
      relations: { notes: { reverse: "notes", relation: "list" } },
    },
    notes: {
      columns: { rank: "int", bucket: "int?", text: "string", list_id: "uuid?" },
      relations: { list: { rel: "lists", column: "list_id" } },
      indexes: ["rank"],
    },
  },
});
type Row = { id: string; [column: string]: unknown };

/** A repeatable source of whole numbers below `n`. */
const seededRandom = (seed: number) => {
  let state = seed;
  return (n: number) => {
    state = (Math.imul(state, 1103515245) + 12345) & 0x7fffffff;
    return (state >>> 8) % n;
  };
};

describe("live query order", () => {
  let db: Db | undefined;
  let server: Awaited<ReturnType<typeof startTestJazz>> | undefined;
  const stops: Array<() => void> = [];
  afterEach(async () => {
    for (const stop of stops.splice(0)) stop();
    await db?.shutdown();
    db = undefined;
    await server?.stop();
    server = undefined;
  });
  const open = async (name: string) =>
    (db = await createDb({
      ...(await localAccountConfig(`live-query-order-${name}`)),
      driver: { type: "memory" },
    }));
  /** Subscribes, and returns a check that the live rows become a fresh read's. */
  const watch = (db: Db, query: QueryBuilder<Row>) => {
    let live: Row[] | undefined;
    stops.push(db.subscribe(query, { onUpdate: (rows) => void (live = [...rows]) }));
    return async (what: string) => {
      const fresh = await db.all(query);
      await expect.poll(() => live, { message: what, interval: 5 }).toEqual(fresh);
    };
  };
  const seed = async (db: Db, count: number) =>
    (
      await db.transaction((tx) =>
        Array.from({ length: count }, (_, n) =>
          tx.insert(app.notes, { rank: n * 10, bucket: null, text: `n${n}`, list_id: null }),
        ),
      )
    ).value;

  it("refills a limited page in order when one transaction deletes its first rows", async () => {
    const db = await open("refill");
    const notes = await seed(db, 16);
    const expectFresh = watch(db, app.notes.orderBy("rank").limit(6));
    await expectFresh("opening");
    await db.transaction((tx) => {
      for (const note of notes.slice(0, 4)) tx.delete(app.notes, note.id);
    });
    await expectFresh("after the deletes");
  });

  it("keeps an unlimited list in order when one transaction moves its first rows", async () => {
    const db = await open("move");
    const notes = await seed(db, 16);
    const expectFresh = watch(db, app.notes.orderBy("rank"));
    await expectFresh("opening");
    await db.transaction((tx) => {
      notes.slice(0, 2).forEach((note, n) => tx.update(app.notes, note.id, { rank: 1000 + n }));
    });
    await expectFresh("after the moves");
  });

  it("matches a fresh read after every random batch, for every query shape", async () => {
    const db = await open("random");
    const random = seededRandom(23);
    const lists = [
      db.insert(app.lists, { name: "a" }).value,
      db.insert(app.lists, { name: "b" }).value,
    ];
    await seed(db, 16);
    const { notes } = app;
    const shapes: Record<string, QueryBuilder<Row>> = {
      "no order": notes,
      ascending: notes.orderBy("rank"),
      descending: notes.orderBy("rank", "desc"),
      "ascending page": notes.orderBy("rank").limit(6),
      "descending page": notes.orderBy("rank", "desc").limit(6),
      "offset page": notes.orderBy("rank").limit(6).offset(3),
      "descending offset page": notes.orderBy("rank", "desc").limit(6).offset(3),
      "two columns, nulls and ties": notes.orderBy("bucket", "desc").orderBy("rank").limit(8),
      "ties only": notes.orderBy("bucket").limit(8),
      "included, sorted": app.lists
        .orderBy("name")
        .include({ notes: notes.orderBy("rank", "desc").limit(5) }) as QueryBuilder<Row>,
    };
    const checks = Object.entries(shapes).map(([name, query]) => [name, watch(db, query)] as const);
    const expectFresh = (when: string) =>
      Promise.all(checks.map(([name, check]) => check(`${name}, ${when}`)));
    await expectFresh("opening");
    for (let step = 0; step < 40; step++) {
      const rows = (await db.all(notes.orderBy("rank"))) as Row[];
      const values = () => ({
        rank: random(200),
        bucket: random(4) === 0 ? null : random(3),
        list_id: random(3) === 0 ? null : lists[random(2)]!.id,
      });
      await db.transaction((tx) => {
        const left = [...rows];
        // Every tenth batch empties the table; the next ones refill it.
        const deletes = step % 10 === 9 ? left.length : left.length > 10 ? random(6) : 0;
        for (let n = 0; n < deletes; n++) {
          const from = random(2) === 0 ? 0 : random(left.length);
          tx.delete(notes, left.splice(from, 1)[0]!.id);
        }
        for (let n = random(5); n > 0 && left.length > 0; n--) {
          const [row] = left.splice(random(left.length), 1);
          tx.update(notes, row!.id, random(2) === 0 ? values() : { text: `edit ${step}.${n}` });
        }
        for (let n = step % 10 === 9 ? 0 : random(7); n > 0; n--) {
          tx.insert(notes, { ...values(), text: `new ${step}.${n}` });
        }
      });
      await expectFresh(`batch ${step}`);
    }
  });

  // Deleting one row takes all its versions out of the result at once.
  it("matches a fresh history read after every random batch", async () => {
    const allowed = { read: "true", insert: "true", update: "true", delete: "true" };
    server = await startTestJazz({
      app,
      permissions: { format: 1, tables: { lists: allowed, notes: allowed } },
      coreOptions: { inMemory: true },
    });
    db = await createDb({
      ...(await localAccountConfig(server.appId, server.url)),
      driver: { type: "memory" },
    });
    const connected = db;
    const random = seededRandom(5);
    const left = [...(await seed(connected, 40))];
    const history = app.$history.notes.where({ id: { in: left.map((note) => note.id) } });
    const shapes: Record<string, QueryBuilder<Row>> = {
      "newest page": history.orderBy("rank", "desc").orderBy("text").orderBy("id").limit(6),
      "offset page": history.orderBy("rank").orderBy("text").orderBy("id").limit(6).offset(3),
      "all versions": history.orderBy("rank").orderBy("text").orderBy("id"),
    };
    const checks = Object.entries(shapes).map(
      ([name, query]) => [name, watch(connected, query)] as const,
    );
    for (let version = 0; version < 3; version++) {
      const edited = await connected.transaction((tx) => {
        for (const note of left) tx.update(app.notes, note.id, { text: `version ${version}` });
      });
      await edited.wait({ tier: "global" });
    }
    for (const [name, check] of checks) await check(`${name}, opening`);
    for (let step = 0; step < 30; step++) {
      const page = (await connected.all(shapes["newest page"]!)) as Row[];
      expect(page).toHaveLength(6);
      const changed = await connected.transaction((tx) => {
        const batch = [...left];
        // Every other batch deletes a row on the page.
        const at = batch.findIndex((note) => note.id === page[0]?.id);
        if (step % 2 === 0 && at !== -1) {
          tx.delete(app.notes, left.splice(at, 1)[0]!.id);
          batch.splice(at, 1);
        }
        for (let n = random(4); n > 0 && batch.length > 0; n--) {
          const [note] = batch.splice(random(batch.length), 1);
          tx.update(app.notes, note!.id, { rank: random(400), text: `edit ${step}.${n}` });
        }
      });
      await changed.wait({ tier: "global" });
      for (const [name, check] of checks) await check(`${name}, batch ${step}`);
    }
  });
});
