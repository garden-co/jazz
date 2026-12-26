import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { replicaLedger, wipeAccountStoreNow } from "./replica-ledger.js";

// The `wiping` mark in the ledger of accounts with data here says a delete may
// have begun: the store must not be opened before it is finished.

const alice = {
  account: "alice",
  kind: "backend" as const,
  identity: { issuer: "jazz:backend", subject: "alice" },
};

beforeEach(() => {
  const storage = new Map<string, string>();
  vi.stubGlobal("localStorage", {
    getItem: (key: string) => storage.get(key) ?? null,
    setItem: (key: string, value: string) => void storage.set(key, value),
    removeItem: (key: string) => void storage.delete(key),
    key: (index: number) => [...storage.keys()][index] ?? null,
    get length() {
      return storage.size;
    },
  });
});
afterEach(() => vi.unstubAllGlobals());

it("a held-off discard leaves the mark of an unfinished wipe", async () => {
  const ledger = replicaLedger("registry");
  ledger.record(alice);
  // A page crashed in the middle of a delete.
  ledger.markWiping("alice", true);
  expect(await wipeAccountStoreNow("registry", "alice", async () => "held", undefined)).toBe(
    "held",
  );
  expect(ledger.get("alice")?.wiping).toBe(true);
});

it("a held-off discard takes its own mark back", async () => {
  const ledger = replicaLedger("registry");
  ledger.record(alice);
  expect(await wipeAccountStoreNow("registry", "alice", async () => "held", undefined)).toBe(
    "held",
  );
  expect(ledger.get("alice")?.wiping).toBeUndefined();
});
