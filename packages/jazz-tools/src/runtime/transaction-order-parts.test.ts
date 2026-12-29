import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { createAccountDbWithRuntimeSource } from "../accounts/context.js";
import { testApp } from "../testing/test-app.js";
import type { JazzClient } from "./client.js";
import type { Db } from "./db.js";
import { DefaultRuntimeSource } from "./default-runtime-source.js";
import type { RuntimeClientContext } from "./runtime-source.js";
import { localAccountConfig } from "./testing/account-fixtures.js";
import { ownerPreparation } from "./write-preparation.js";

class Source extends DefaultRuntimeSource {
  client!: JazzClient;
  override createClient(context: RuntimeClientContext): JazzClient {
    return (this.client = super.createClient(context));
  }
}

const LOCAL = { tier: "local" } as const;
const app = testApp({
  tables: {
    docs: { columns: { label: "string" } },
    files: { columns: { data: "bytes" } },
  },
} as never) as any;
const bytes = (...values: number[]) => new Uint8Array(values);
const stream = async function* (...chunks: Uint8Array[]) {
  yield* chunks;
};

let db: any;
let source: Source;
beforeEach(async () => {
  source = new Source();
  db = (await createAccountDbWithRuntimeSource(
    await localAccountConfig(`transaction-order-${crypto.randomUUID()}`),
    source,
  )) as Db;
  await db.all(app.docs, { tier: "local-first" });
});
afterEach(async () => {
  vi.restoreAllMocks();
  await db.shutdown();
});

/** Every write made from now on waits until the function returned is called. */
function hold(): () => void {
  let release!: () => void;
  const held = new Promise<void>((resolve) => (release = resolve));
  void ownerPreparation(source.client).run(() => held);
  return release;
}

const rows = (table: any, id: string) => db.all(table.where({ id }), { tier: "local-first" });

describe("what a waiting transaction does comes before a write made after its commit", () => {
  it("an insert", async () => {
    const release = hold();
    const tx = db.beginTransaction();
    const { id } = tx.insert(app.docs, { label: "in the transaction" });
    const committed = tx.commit().wait(LOCAL);
    const next = db.update(app.docs, id, { label: "after" }).wait(LOCAL);
    release();
    await Promise.all([committed, next]);
    expect(await rows(app.docs, id)).toEqual([{ id, label: "after" }]);
  });

  it("a delete", async () => {
    const { id } = await db.insert(app.docs, { label: "start" }).wait(LOCAL);
    const release = hold();
    const tx = db.beginTransaction();
    tx.delete(app.docs, id);
    const committed = tx.commit().wait(LOCAL);
    const next = db.restore(app.docs, id, { label: "after" }).wait(LOCAL);
    release();
    await Promise.all([committed, next]);
    expect(await rows(app.docs, id)).toEqual([{ id, label: "after" }]);
  });

  it("a restore", async () => {
    const { id } = await db.insert(app.docs, { label: "start" }).wait(LOCAL);
    await db.delete(app.docs, id).wait(LOCAL);
    const release = hold();
    const tx = db.beginTransaction();
    tx.restore(app.docs, id, { label: "in the transaction" });
    const committed = tx.commit().wait(LOCAL);
    const next = db.update(app.docs, id, { label: "after" }).wait(LOCAL);
    release();
    await Promise.all([committed, next]);
    expect(await rows(app.docs, id)).toEqual([{ id, label: "after" }]);
  });

  it("a stream", async () => {
    const { id } = await db.insert(app.files, { data: bytes(1) }).wait(LOCAL);
    const release = hold();
    const tx = db.beginTransaction();
    const streamed = tx.updateStreaming(app.files, id, { data: stream(bytes(2), bytes(3)) });
    const committed = tx.commit().wait(LOCAL);
    const next = db.update(app.files, id, { data: bytes(4) }).wait(LOCAL);
    release();
    await Promise.all([streamed, committed, next]);
    expect(await rows(app.files, id)).toEqual([{ id, data: bytes(4) }]);
  });
});

describe("a write made after a waiting transaction's commit", () => {
  it.each([
    ["an async iterable", (source: AsyncIterable<Uint8Array>) => source],
    [
      "a ReadableStream",
      (source: AsyncIterable<Uint8Array>) => {
        const iterator = source[Symbol.asyncIterator]();
        return new ReadableStream<Uint8Array>({
          async pull(controller) {
            const next = await iterator.next();
            if (next.done) controller.close();
            else controller.enqueue(next.value);
          },
        });
      },
    ],
  ])("is stored if a stream in the transaction waits for it: %s", async (_, as) => {
    const { id } = await db.insert(app.docs, { label: "start" }).wait(LOCAL);
    const release = hold();
    let stored!: () => void;
    const needed = new Promise<void>((resolve) => (stored = resolve));
    const tx = db.beginTransaction();
    const streamed = tx.insertStreaming(app.files, {
      data: as(
        (async function* () {
          yield bytes(1);
          await needed;
          yield bytes(2);
        })(),
      ),
    });
    const committed = tx.commit().wait(LOCAL);
    const next = db.update(app.docs, id, { label: "after" }).wait(LOCAL);
    release();
    await next;
    stored();
    await committed;
    const file = await streamed;
    expect(await rows(app.files, file.id)).toEqual([{ id: file.id, data: bytes(1, 2) }]);
    expect(await rows(app.docs, id)).toEqual([{ id, label: "after" }]);
  });

  it("doesn't wait for a read still in flight in the transaction", async () => {
    const { id } = await db.insert(app.docs, { label: "start" }).wait(LOCAL);
    const release = hold();
    const tx = db.beginTransaction();
    let answer!: (rows: unknown[]) => void;
    vi.spyOn(tx, "readAll").mockReturnValue(new Promise((resolve) => (answer = resolve)));
    const read = tx.all(app.docs);
    tx.insert(app.docs, { label: "in the transaction" });
    let done = false;
    const committed = tx
      .commit()
      .wait(LOCAL)
      .then(() => (done = true));
    const next = db.update(app.docs, id, { label: "after" }).wait(LOCAL);
    release();
    await next;
    expect(done).toBe(false);
    answer([]);
    await Promise.all([read, committed]);
  });

  it("goes on after a callback whose waiting writes stored nothing", async () => {
    const { id } = await db.insert(app.docs, { label: "start" }).wait(LOCAL);
    const committed = db.transaction((tx: any) => {
      void tx.insertStreaming(app.files, { data: stream(bytes(1)) });
    });
    vi.spyOn(source.client, "hasStagedTransactionWrites").mockReturnValue(false);
    const next = Promise.resolve()
      .then(() => new Promise((resolve) => setTimeout(resolve, 0)))
      .then(() => db.update(app.docs, id, { label: "after" }).wait(LOCAL));
    await (await committed).wait(LOCAL);
    await next;
    expect(await rows(app.docs, id)).toEqual([{ id, label: "after" }]);
  });

  it("goes on after a callback whose commit is refused at once", async () => {
    const { id } = await db.insert(app.docs, { label: "start" }).wait(LOCAL);
    vi.spyOn(source.client, "commitTransaction").mockImplementationOnce(() => {
      throw new Error("refused at once");
    });
    // Nothing is staged when the callback ends, so the commit is made once the stream is.
    vi.spyOn(source.client, "hasStagedTransactionWrites").mockReturnValueOnce(false);
    let end!: () => void;
    const ended = new Promise<void>((resolve) => (end = resolve));
    const committed = db.transaction((tx: any) => {
      void tx.insertStreaming(app.files, {
        data: (async function* () {
          yield bytes(1);
          await ended;
        })(),
      });
    });
    const refused = expect(committed).rejects.toThrow("refused at once");
    await new Promise((resolve) => setTimeout(resolve, 0));
    const next = db.update(app.docs, id, { label: "after" }).wait(LOCAL);
    end();
    await refused;
    await next;
    expect(await rows(app.docs, id)).toEqual([{ id, label: "after" }]);
  });
});
