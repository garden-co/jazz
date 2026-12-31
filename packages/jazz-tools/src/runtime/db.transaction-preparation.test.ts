import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { testApp } from "../testing/test-app.js";
import { createAccountDbWithRuntimeSource } from "../accounts/context.js";
import { createTestAccountManager } from "./testing/account-fixtures.js";
import { DefaultRuntimeSource } from "./default-runtime-source.js";
import type { RuntimeClientContext } from "./runtime-source.js";
import type { JazzClient } from "./client.js";
import type { Db } from "./db.js";
import { beginDbTransactionAfter } from "./db.js";
import { localAccountConfig } from "./testing/account-fixtures.js";
import { translateQuery } from "./query-adapter.js";
import { ownerPreparation } from "./write-preparation.js";
import { retryAfterKey } from "../encryption/key-retry.js";

// Use the real database and handles with a controlled asynchronous preparation callback.
class PreparationSource extends DefaultRuntimeSource {
  client!: JazzClient;
  override createClient(context: RuntimeClientContext): JazzClient {
    this.client = super.createClient(context);
    return this.client;
  }
}

const app = testApp({
  tables: {
    documents: {
      columns: { payload: "bytes", label: { type: "string", default: "untitled" } },
    },
  },
});
let db: Db;
let source: PreparationSource;
beforeEach(async () => {
  source = new PreparationSource();
  db = await createAccountDbWithRuntimeSource(
    await localAccountConfig(`transaction-preparation-${crypto.randomUUID()}`),
    source,
  );
  await db.all(app.documents, { tier: "local-first" });
});
afterEach(async () => {
  vi.restoreAllMocks();
  await db.shutdown();
});

it.each(["ready", "rejected", "cancelled"])(
  "owns deferred snapshot admission through wait (%s)",
  async (outcome) => {
    const opening = vi.spyOn(source.client.getRuntime(), "beginTransaction");
    let release!: () => void;
    let entered!: () => void;
    const started = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const ready = new Promise<void>((resolve) => {
      release = resolve;
    });
    const tx = beginDbTransactionAfter(db, async () => {
      entered();
      await ready;
      if (outcome === "rejected") throw new Error("Admission prerequisite failed");
    });
    const inserted = tx.insert(app.documents, { payload: new Uint8Array([6]) });
    expect(inserted).not.toBeInstanceOf(Promise);
    const reading = tx.all(app.documents, { tier: "local-first" });
    reading.catch(() => {});
    const earlyWait = outcome === "cancelled" ? undefined : tx.commit().wait();
    earlyWait?.catch(() => {});
    await started;
    expect(opening).not.toHaveBeenCalled();
    expect(await db.all(app.documents, { tier: "local-first" })).toEqual([]);
    if (outcome === "cancelled") await tx.rollback();
    const wait = earlyWait ?? tx.commit().wait();
    wait.catch(() => {});
    release();
    if (outcome === "ready") {
      await wait;
      expect(await reading).toEqual([inserted]);
      expect(await db.all(app.documents, { tier: "local-first" })).toEqual([inserted]);
      expect(opening).toHaveBeenCalledTimes(1);
    } else {
      const message =
        outcome === "rejected" ? "Admission prerequisite failed" : "rolled back before admission";
      await expect(wait).rejects.toThrow(message);
      await expect(reading).rejects.toThrow(message);
      if (outcome === "rejected") await tx.rollback();
      expect(await db.all(app.documents, { tier: "local-first" })).toEqual([]);
      expect(opening).not.toHaveBeenCalled();
    }
  },
);

it("does not enter the runtime after shutdown during admission", async () => {
  const opening = vi.spyOn(source.client.getRuntime(), "beginTransaction");
  let release!: () => void;
  let entered!: () => void;
  const started = new Promise<void>((resolve) => {
    entered = resolve;
  });
  const ready = new Promise<void>((resolve) => {
    release = resolve;
  });
  const tx = beginDbTransactionAfter(db, async () => {
    entered();
    await ready;
  });
  tx.insert(app.documents, { payload: new Uint8Array([4]) });
  const wait = tx.commit().wait();
  wait.catch(() => {});
  await started;
  await db.shutdown();
  release();
  await expect(wait).rejects.toThrow();
  expect(opening).not.toHaveBeenCalled();
});

it("does not enter a discarded runtime after suspended admission", async () => {
  const opening = vi.spyOn(source.client.getRuntime(), "beginTransaction");
  let release!: () => void;
  let entered!: () => void;
  const started = new Promise<void>((resolve) => {
    entered = resolve;
  });
  const ready = new Promise<void>((resolve) => {
    release = resolve;
  });
  const tx = beginDbTransactionAfter(db, async () => {
    entered();
    await ready;
  });
  tx.insert(app.documents, { payload: new Uint8Array([5]) });
  const reading = tx.all(app.documents, { tier: "local-first" });
  reading.catch(() => {});
  const wait = tx.commit().wait();
  wait.catch(() => {});
  await started;
  source.client.discard();
  release();
  await expect(wait).rejects.toThrow();
  await expect(reading).rejects.toThrow();
  expect(opening).not.toHaveBeenCalled();
});

it.each(["selection", "logout"])(
  "preserves account isolation during suspended admission (%s)",
  async (change) => {
    await db.shutdown();
    const appId = `account-admission-${crypto.randomUUID()}`;
    let saved: string | null = null;
    const accounts = await createTestAccountManager({
      appId,
      serverUrl: "http://127.0.0.1:1",
      store: {
        async read() {
          return saved;
        },
        async update(transform) {
          saved = transform(saved);
        },
      },
    });
    const first = accounts.createLocalFirst();
    db = await createAccountDbWithRuntimeSource(
      { appId, account: first, driver: { type: "memory" } },
      source,
    );
    await db.all(app.documents, { tier: "local-first" });
    const opening = vi.spyOn(source.client.getRuntime(), "beginTransaction");
    let release!: () => void;
    let entered!: () => void;
    const started = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const ready = new Promise<void>((resolve) => {
      release = resolve;
    });
    const tx = beginDbTransactionAfter(db, async () => {
      entered();
      await ready;
    });
    const oldRow = tx.insert(app.documents, {
      payload: new Uint8Array([1]),
      label: "first account",
    });
    const wait = tx.commit().wait();
    wait.catch(() => {});
    await started;
    if (change === "logout") accounts.logout();
    const second = accounts.createLocalFirst();
    expect(second.id).not.toBe(first.id);
    expect(accounts.getLoggedIn()!.id).toBe(second.id);
    const replacement = await createAccountDbWithRuntimeSource(
      { appId, account: second, driver: { type: "memory" } },
      new PreparationSource(),
    );
    try {
      const newRow = await replacement
        .insert(app.documents, { payload: new Uint8Array([2]), label: "second account" })
        .wait({ tier: "local" });
      release();
      if (change === "logout") {
        await expect(wait).rejects.toThrow();
        expect(opening).not.toHaveBeenCalled();
      } else {
        await wait;
        expect(opening).toHaveBeenCalledTimes(1);
        expect(JSON.parse(opening.mock.calls[0]![2]!).account_id).toBe(first.id);
        expect(await db.all(app.documents, { tier: "local-first" })).toEqual([oldRow]);
      }
      expect(await replacement.all(app.documents, { tier: "local-first" })).toEqual([newRow]);
    } finally {
      release();
      await replacement.shutdown();
      accounts.logout();
    }
  },
);

it("does not delay an ordinary transaction beside suspended admission", async () => {
  let release!: () => void;
  const ready = new Promise<void>((resolve) => {
    release = resolve;
  });
  const deferred = beginDbTransactionAfter(db, () => ready);
  deferred.insert(app.documents, { payload: new Uint8Array([1]) });
  const pending = deferred.commit().wait();
  pending.catch(() => {});
  try {
    const ordinary = db.beginSerializableTransaction();
    const row = ordinary.insert(app.documents, { payload: new Uint8Array([2]) });
    await ordinary.commit().wait();
    expect(await db.all(app.documents, { tier: "local-first" })).toEqual([row]);
  } finally {
    release();
  }
  await pending;
  expect(await db.all(app.documents, { tier: "local-first" })).toHaveLength(2);
});

it("returns an inserted row immediately without overtaking earlier preparation", async () => {
  const tx = db.beginSerializableTransaction();
  const id = tx.openTransactionId();
  let documentId: string;
  source.client.prepareTransaction(id, async () => {
    const query = app.documents.where({ id: documentId });
    const earlier = await source.client
      .getRuntime()
      .query(
        translateQuery(query._build(), query._schema),
        undefined,
        "local-first",
        JSON.stringify({ transaction_id: id }),
      );
    expect(earlier).toEqual([]);
  });
  const inserted = tx.insert(app.documents, { payload: new Uint8Array([3]) });
  documentId = inserted.id;
  expect(inserted).not.toBeInstanceOf(Promise);
  expect(inserted.payload).toEqual(new Uint8Array([3]));
  const reading = tx.all(app.documents, { tier: "local-first" });
  // Keep a failed preparation visible through both read and commit handles.
  const result = await Promise.allSettled([reading, tx.commit().wait()]);
  expect(result).toEqual([
    { status: "fulfilled", value: [inserted] },
    { status: "fulfilled", value: undefined },
  ]);
});

it.each(
  ["update", "upsert", "delete"].flatMap((operation) =>
    ["mergeable", "serializable"].map((kind) => ({ operation, kind })),
  ),
)(
  "preserves an ordinary $operation after deferred preparation in a $kind transaction",
  async ({ operation, kind }) => {
    const inserted = db.insert(app.documents, { payload: new Uint8Array([0]) });
    await inserted.wait({ tier: "local" });
    const tx = kind === "serializable" ? db.beginSerializableTransaction() : db.beginTransaction();
    // Bind to the table before registering work at the logical-operation seam.
    await tx.all(app.documents, { tier: "local-first" });
    const id = tx.openTransactionId();
    let release!: () => void;
    const ready = new Promise<void>((resolve) => {
      release = resolve;
    });
    source.client.prepareTransaction(id, async () => {
      await ready;
      source.client
        .getRuntime()
        .update(
          "documents",
          inserted.value.id,
          { payload: { type: "Bytea", value: new Uint8Array([1]) } },
          JSON.stringify({ transaction_id: id }),
        );
    });
    const payload = new Uint8Array([2]);
    if (operation === "delete") tx.delete(app.documents, inserted.value.id);
    else if (operation === "upsert") tx.upsert(app.documents, inserted.value.id, { payload });
    else tx.update(app.documents, inserted.value.id, { payload });
    payload[0] = 9;
    const reading = tx.all(app.documents, { tier: "local-first" });
    const committed = tx.commit();
    release();
    await committed.wait({ tier: "local" });
    const expected = operation === "delete" ? [] : [{ payload: new Uint8Array([2]) }];
    await expect(reading).resolves.toMatchObject(expected);
    await expect(db.all(app.documents, { tier: "local-first" })).resolves.toMatchObject(expected);
  },
);

it("queues restoration with defaults and isolates returned and input bytes", async () => {
  const original = await db
    .insert(app.documents, { payload: new Uint8Array([0]) })
    .wait({ tier: "local" });
  await db.delete(app.documents, original.id).wait({ tier: "local" });
  const tx = db.beginSerializableTransaction();
  source.client.prepareTransaction(tx.openTransactionId(), async () => {});
  const payload = new Uint8Array([5]);
  const restored = tx.restore(app.documents, original.id, { payload });
  expect(restored.label).toBe("untitled");
  payload[0] = 8;
  restored.payload[0] = 7;
  await tx.commit().wait();
  await expect(
    db.one(app.documents.where({ id: original.id }), { tier: "local-first" }),
  ).resolves.toMatchObject({
    payload: new Uint8Array([5]),
    label: "untitled",
  });
});

it("returns the committed row id when a transaction insert waits for its space key", async () => {
  // The first attempt fails for want of a key and stores nothing; the write
  // is staged again once the key is ready.
  let keyPending = true;
  vi.spyOn(source.client, "retryAfterKey").mockImplementation(<T>(operation: () => T) =>
    retryAfterKey(
      () => {
        if (keyPending) {
          keyPending = false;
          throw Object.assign(new Error("key needed"), {
            reason: "key-pending",
            space: { scopeId: "0a", identifier: "0b" },
          });
        }
        return operation();
      },
      async () => "retry",
    ),
  );
  const tx = db.beginTransaction();
  const inserted = tx.insert(app.documents, { payload: new Uint8Array([4]) });
  expect(inserted.id).toEqual(expect.any(String));
  await tx.commit().wait({ tier: "local" });
  await expect(db.all(app.documents, { tier: "local-first" })).resolves.toEqual([inserted]);
});

it("waits for a space key in a transaction that waited behind another write", async () => {
  let finish!: () => void;
  const before = new Promise<void>((resolve) => (finish = resolve));
  void ownerPreparation(source.client).run(() => before);
  const tx = db.beginTransaction();
  const inserted = tx.insert(app.documents, { payload: new Uint8Array([4]) });
  let keyPending = true;
  vi.spyOn(source.client, "retryAfterKey").mockImplementation(<T>(operation: () => T) =>
    retryAfterKey(
      () => {
        if (keyPending) {
          keyPending = false;
          throw Object.assign(new Error("key needed"), {
            reason: "key-pending",
            space: { scopeId: "0a", identifier: "0b" },
          });
        }
        return operation();
      },
      async () => "retry",
    ),
  );
  const committed = tx.commit().wait({ tier: "local" });
  finish();
  await committed;
  expect(keyPending).toBe(false);
  await expect(db.all(app.documents, { tier: "local-first" })).resolves.toEqual([inserted]);
});
