// `deviceAccounts.classicalKeys` on a Durable Object core: createJazz sends it
// when it starts, the object applies it (an Ed25519-only device-account
// sign-in is refused under "refuse") and keeps it in its own storage, past a
// workerd restart.
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  acceptDeviceAccounts,
  createJazz,
  remote,
  type CreateJazzOptions,
  type Jazz,
} from "../../src/backend/index.js";
import { generateSecret, signToken } from "../../src/local-first-auth/index.js";
import { testApp } from "../../src/testing/index.js";
import { bundleWorker } from "./bundle.js";
import { hostBuilt } from "./host.js";
import { startDurableObjectCore, type DurableObjectCore } from "./harness.js";

const app = testApp({ tables: { notes: { columns: { title: "string" } } } });
const permissions = { format: 1, tables: { notes: { read: "true", insert: "true" } } };

describe.skipIf(!hostBuilt && !process.env.CI)(
  "deviceAccounts.classicalKeys on a Durable Object",
  () => {
    let script: string;
    let persist: string;
    const open: Array<{ core: DurableObjectCore; jazz: Jazz }> = [];

    async function start(deviceAccounts?: CreateJazzOptions["deviceAccounts"]) {
      const core = await startDurableObjectCore({ script, persist });
      const appId = await core.appId();
      const jazz = await createJazz({
        app,
        permissions,
        store: remote({ url: core.url, appId, secret: core.secret }),
        authenticate: (request) => acceptDeviceAccounts(request),
        ...(deviceAccounts ? { deviceAccounts } : {}),
      }).ready();
      open.push({ core, jazz });
      return { appId, jazz };
    }

    async function stop() {
      for (const { core, jazz } of open.splice(0)) {
        await jazz.close().catch(() => undefined);
        await core.dispose();
      }
    }

    beforeAll(async () => {
      script = await bundleWorker(join(__dirname, "real-core-worker.ts"));
      persist = await mkdtemp(join(tmpdir(), "jazz-do-classical-keys-"));
    });
    afterAll(async () => {
      await stop();
      await rm(persist, { recursive: true, force: true });
    });

    it("takes the setting createJazz sends, applies it, and keeps it", async () => {
      const ed25519 = (jazz: Jazz, appId: string) =>
        jazz.sessionFor(
          new Request("http://app/api", {
            method: "POST",
            headers: {
              authorization: `Bearer ${signToken(generateSecret(), { audience: appId })}`,
            },
          }),
          { deviceAccounts: true },
        );

      const first = await start({ classicalKeys: "refuse" });
      await expect(ed25519(first.jazz, first.appId)).rejects.toMatchObject({
        code: "post_quantum_required",
      });
      await stop();

      // A restart, and a backend that leaves the option unset: the object
      // still has "refuse".
      const again = await start();
      await expect(again.jazz.deviceAccounts.keyCounts()).resolves.toMatchObject({
        classicalKeys: "refuse",
      });
      await expect(ed25519(again.jazz, again.appId)).rejects.toMatchObject({
        code: "post_quantum_required",
      });
    }, 120_000);

    it("decides a new object's stage at its first sign-in: opened first without the option, then a backend's accept, it ends at accept", async () => {
      // A fresh object.
      await stop();
      await rm(persist, { recursive: true, force: true });
      persist = await mkdtemp(join(tmpdir(), "jazz-do-classical-keys-"));
      const ed25519 = (jazz: Jazz, appId: string) =>
        jazz.sessionFor(
          new Request("http://app/api", {
            method: "POST",
            headers: {
              authorization: `Bearer ${signToken(generateSecret(), { audience: appId })}`,
            },
          }),
          { deviceAccounts: true },
        );
      // Opened first by a backend without the option: nothing is decided.
      const unset = await start();
      await expect(unset.jazz.deviceAccounts.keyCounts()).resolves.toMatchObject({
        total: 0,
        classicalKeys: "accept",
      });
      // Then the app's backend sets "accept" before anyone signed in: it
      // holds through the first founding.
      const accepting = await start({ classicalKeys: "accept" });
      await expect(ed25519(accepting.jazz, accepting.appId)).resolves.toMatchObject({
        user: expect.any(String),
      });
      await expect(accepting.jazz.deviceAccounts.keyCounts()).resolves.toMatchObject({
        total: 1,
        classicalKeys: "accept",
      });
    }, 120_000);
  },
);
