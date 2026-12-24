import { describe, expect, it, vi } from "vitest";
import { randomUUID } from "node:crypto";
import { instance, startRouter } from "./fixtures/vercel-store-router.js";
import {
  cleanups,
  fakeVercel,
  oidcToken,
  onVercel,
  runCleanupsAfterEach,
  startIssuer,
} from "./fixtures/vercel-store.js";

runCleanupsAfterEach();

describe("vercel() store: a core that takes a while to open", () => {
  it("says the core is still opening when a wake gives up on it", async () => {
    // The open outlasts the wake's deadline: the wake says so, and leaves
    // the core to finish opening.
    const appId = randomUUID();
    const issuer = await startIssuer();
    const router = await startRouter(() => undefined);
    const fake = fakeVercel({ appId, url: router });
    const launchedAt = Date.now();
    fake.state.coreState = () => `opening ${Math.round((Date.now() - launchedAt) / 1000)}`;
    vi.spyOn(console, "info").mockImplementation(() => {});
    cleanups.push(async () => vi.restoreAllMocks());
    onVercel({ VERCEL: "1", VERCEL_ENV: "production", VERCEL_PROJECT_ID: "prj_test" });

    await expect(instance(fake, () => oidcToken(issuer))).rejects.toThrow(
      /core jazz-prj-test-production is still opening its store: its process launched \d+ s ago and doesn't listen yet; gave up waiting after \d+ ms, and the core keeps opening/,
    );
    expect(fake.calls).not.toContain("stop");
  }, 90_000);
});
