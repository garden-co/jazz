import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { startTestJazz, testApp, testPermissions, type TestJazz } from "../testing/index.js";
import { memoryTestAccountStore } from "../testing/encrypted-app.js";
import { createJazzClient, type JazzClientConfig } from "./index.js";

const app = testApp({ tables: { notes: { columns: { title: "string" } } } });
const rules = { format: 1, tables: { notes: { read: "true", insert: "true" } } };

let backend: TestJazz;
let directory: string;
beforeAll(async () => {
  directory = await mkdtemp(join(tmpdir(), "jazz-unkept-account-"));
  backend = await startTestJazz({ app, permissions: rules });
}, 60_000);
afterEach(() => void vi.restoreAllMocks());
afterAll(async () => {
  await backend?.stop();
  await rm(directory, { recursive: true, force: true });
});

/** What a client that starts as a device account warns of about its account. */
async function warnings(config: Partial<JazzClientConfig>): Promise<string[]> {
  const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
  const session = await createJazzClient({
    appId: backend.appId,
    serverUrl: backend.url,
    app,
    permissions: testPermissions(app, rules),
    driver: { type: "persistent", dataPath: join(directory, "device") },
    initial: "device",
    ...config,
  });
  expect(session.getSnapshot().status).toBe("ready");
  await session.close();
  return warn.mock.calls.map(String).filter((text) => text.includes("account store"));
}

it("warns that an account it creates is lost with the process, and still opens", async () => {
  const [warning, ...more] = await warnings({});
  expect(warning).toContain(join(directory, "device"));
  expect(warning).toContain("exportDeviceKey()");
  expect(more).toEqual([]);
});

it("doesn't warn when the app keeps the account, or nothing of it is on disk", async () => {
  expect(await warnings({ store: memoryTestAccountStore() })).toEqual([]);
  expect(await warnings({ driver: { type: "memory" } })).toEqual([]);
});

it("doesn't warn of an account the app restores from a key it kept", async () => {
  const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
  const open = () =>
    createJazzClient({
      appId: backend.appId,
      serverUrl: backend.url,
      app,
      permissions: testPermissions(app, rules),
      driver: { type: "persistent", dataPath: join(directory, "restored") },
    });
  const warned = () => warn.mock.calls.filter(([text]) => String(text).includes("account store"));

  const first = await open();
  await first.createDeviceAccount();
  const key = first.exportDeviceKey();
  const { accountId } = first.getSnapshot().user!;
  await first.close();
  expect(warned().length).toBe(1);

  const second = await open();
  await second.restoreDeviceAccount(key);
  expect(second.getSnapshot().user!.accountId).toBe(accountId);
  // Also when it signs out and in again.
  await second.signOut();
  await second.reopenDeviceAccount();
  await second.close();
  expect(warned().length).toBe(1);
});
