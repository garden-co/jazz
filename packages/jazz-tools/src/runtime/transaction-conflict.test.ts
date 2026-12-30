import { expect, it, vi } from "vitest";
import { JazzClient, PersistedWriteRejectedError, type OpenTransactionId } from "./client.js";
import { ThinRemoteError } from "../thin/thin-runtime.js";
import {
  runtimeTransactionRecordStubs,
  testTxId,
  type AppContext,
  type Runtime,
} from "./client-tests/support.js";

const open = "open-transaction" as OpenTransactionId;
const query = JSON.stringify({ table: "notes" });

function clientOf(runtime: Partial<Runtime>): JazzClient {
  const Constructor = JazzClient as unknown as {
    new (runtime: Runtime, context: AppContext, options: object): JazzClient;
  };
  return new Constructor(
    { ...runtimeTransactionRecordStubs, ...runtime } as unknown as Runtime,
    { appId: "transaction-conflict", schema: {} } as AppContext,
    {},
  );
}

const failure = (run: Promise<unknown>) =>
  run.then(
    () => undefined,
    (error: unknown) => error,
  );

const conflicts = [
  ["thin", new ThinRemoteError("transaction_conflict", "Retry the transaction")],
  [
    "React Native",
    Object.assign(
      new Error(
        "React Native native foreground read failed: (transaction_conflict): Retry the transaction",
      ),
      { code: "transaction_conflict" },
    ),
  ],
  [
    "native",
    Object.assign(new Error("(transaction_conflict): Retry the transaction"), {
      code: "transaction_conflict",
    }),
  ],
] as const;

it.each(conflicts)("types a conflict a transaction's read meets (%s)", async (_, conflict) => {
  const client = clientOf({ query: vi.fn().mockRejectedValue(conflict) });
  const error = await failure(client.queryInternal(query, { openTransactionId: open }));
  expect(error).toBeInstanceOf(PersistedWriteRejectedError);
  expect(error).toMatchObject({
    code: "transaction_conflict",
    reason: "Retry the transaction",
    cause: conflict,
  });
});

it.each(conflicts)("types a conflict a commit meets (%s)", async (_, conflict) => {
  const refused = clientOf({ commitTransaction: () => Promise.reject(conflict) });
  expect(await failure(refused.commitTransaction(open).txId)).toBeInstanceOf(
    PersistedWriteRejectedError,
  );

  const id = testTxId("committed");
  const lost = clientOf({
    waitForTransaction: async (committed: unknown) => {
      await committed;
      throw conflict;
    },
  } as Partial<Runtime>);
  expect(await failure(lost.waitForTransaction(Promise.resolve(id), "global"))).toMatchObject({
    name: "PersistedWriteRejectedError",
    transactionId: id,
    code: "transaction_conflict",
  });
});

it("leaves other errors, and a conflict outside a transaction, as they are", async () => {
  const denied = new ThinRemoteError("query", "no such column");
  const reading = clientOf({ query: vi.fn().mockRejectedValue(denied) });
  expect(await failure(reading.queryInternal(query, { openTransactionId: open }))).toBe(denied);
  const [, conflict] = conflicts[0];
  const outside = clientOf({ query: vi.fn().mockRejectedValue(conflict) });
  expect(await failure(outside.queryInternal(query))).toBe(conflict);
});
