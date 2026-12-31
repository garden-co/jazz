import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it } from "vitest";
import type { AccountStore } from "../../src/accounts/persistence.js";
import { COMPOSITE_PROOF_MECHANISM, tokenMechanism } from "../../src/local-first-auth/composite.js";
import { createJazzClient } from "../../src/react-native/create-jazz-session.js";
import { ReadTier } from "../../src/runtime/client.js";
import { forgetPublishedMarks } from "../../src/runtime/local-first-sign-in.js";
import { startTestJazz, testApp } from "../../src/testing/index.js";
import { createPlatformHost, installPlatformHost } from "./native-platform.js";

const app = testApp({ tables: { notes: { columns: { title: "string" } } } });
const permissions = { format: 1, tables: { notes: { read: "true", insert: "true" } } };

// #7013: a device account publishes its post-quantum key before it signs in,
// and presents a composite token from then on. The native relay can't check
// one (it has no registry to find the key in), so it refused the session and
// the app ended signed out. It now gets the token's Ed25519 twin as its proof.
it("a device account whose post-quantum key is published opens, syncs and opens again", async () => {
  const backend = await startTestJazz({ app, permissions });
  const directory = await mkdtemp(join(tmpdir(), "jazz-rn-composite-"));
  const platform = createPlatformHost(directory);
  const presented: string[] = [];
  installPlatformHost({
    ...platform,
    beginAccountSession(config) {
      presented.push((JSON.parse(config) as { jwt: string }).jwt);
      return platform.beginAccountSession(config);
    },
  });
  let stored: string | null = null;
  const store: AccountStore = {
    async read() {
      return stored;
    },
    async update(transform) {
      stored = transform(stored);
    },
  };
  const open = () => createJazzClient({ serverUrl: backend.url, initial: "device", store });
  try {
    const first = await open();
    const account = first.getSnapshot().user!.accountId;
    const note = await first.db.insert(app.notes, { title: "first" }).wait({ tier: "global" });
    await first.close();

    // React Native has no localStorage to remember the publication in: a new
    // start of the app publishes again.
    forgetPublishedMarks();
    const second = await open();
    expect(second.getSnapshot().user!.accountId).toBe(account);
    await expect
      .poll(() => second.db.all(app.notes, { tier: ReadTier.Remote }), { timeout: 30_000 })
      .toEqual([note]);
    await second.close();

    expect(presented.length).toBeGreaterThanOrEqual(2);
    expect(presented.map(tokenMechanism)).toEqual(presented.map(() => COMPOSITE_PROOF_MECHANISM));
  } finally {
    platform.close();
    await backend.stop();
    await rm(directory, { recursive: true, force: true });
  }
}, 90_000);
