import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, expect, it } from "vitest";
import type { AccountStore } from "../../src/accounts/persistence.js";
import { localFirstAccountId } from "../../src/accounts/local-first.js";
import { createJazzClient } from "../../src/react-native/create-jazz-session.js";
import { endpointScope } from "../../src/runtime/client-scope.js";
import { ReadTier } from "../../src/runtime/client.js";
import { startTestJazz, testApp } from "../../src/testing/index.js";
import { createPlatformHost, installPlatformHost } from "./native-platform.js";

// An RN app from before it learned its app's id founded its device accounts
// under its endpoint. A key backed up there and restored on a new device,
// which learns the app's id from its backend, must open the same account:
// the backend says where the key's account was founded.

const app = testApp({ tables: { notes: { columns: { title: "string" } } } });
const permissions = { format: 1, tables: { notes: { read: "true", insert: "true" } } };

const cleanups: Array<() => unknown | Promise<unknown>> = [];

afterEach(async () => {
  const errors: unknown[] = [];
  for (const cleanup of cleanups.splice(0).reverse()) {
    try {
      await cleanup();
    } catch (error) {
      errors.push(error);
    }
  }
  if (errors.length) throw new AggregateError(errors, "React Native restore cleanup failed");
});

/** A new device: its own native storage and account store. */
async function device(): Promise<AccountStore> {
  const directory = await mkdtemp(join(tmpdir(), "jazz-rn-restore-founding-"));
  cleanups.push(() => rm(directory, { recursive: true, force: true }));
  const platform = createPlatformHost(directory);
  cleanups.push(() => {
    platform.close();
  });
  installPlatformHost(platform);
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

it("a key founded under the endpoint, restored on a new RN device, opens the same account", async () => {
  const backend = await startTestJazz({ app, permissions });
  cleanups.push(() => backend.stop());
  const endpoint = endpointScope(backend.url);

  // The old device: scoped by its endpoint, as an RN app was before.
  const old = await createJazzClient({
    scope: endpoint,
    serverUrl: backend.url,
    initial: "device",
    store: await device(),
  });
  cleanups.push(() => old.close());
  const oldUser = old.getSnapshot().user!;
  expect(oldUser.accountId).toBe(localFirstAccountId(endpoint, oldUser.identity!.subject));
  const note = await old.db.insert(app.notes, { title: "from the old device" }).wait({
    tier: "global",
  });
  const key = old.exportDeviceKey();
  await old.close();

  // A new device names no scope: it learns the app's id and would found a
  // new device account under it.
  const fresh = await createJazzClient({
    serverUrl: backend.url,
    initial: "device",
    store: await device(),
  });
  cleanups.push(() => fresh.close());
  const ownAccount = fresh.getSnapshot().user!;
  expect(ownAccount.accountId).toBe(
    localFirstAccountId(backend.appId, ownAccount.identity!.subject),
  );

  await fresh.restoreDeviceAccount(key);
  expect(fresh.getSnapshot().user?.accountId).toBe(oldUser.accountId);
  await expect
    .poll(() => fresh.db.all(app.notes, { tier: ReadTier.Remote }), { timeout: 30_000 })
    .toEqual([note]);
}, 90_000);
