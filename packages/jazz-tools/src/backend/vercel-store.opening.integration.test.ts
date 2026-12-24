import { describe, expect, it, vi } from "vitest";
import { randomUUID } from "node:crypto";
import { startLocalJazzServer } from "../dev/dev-server.js";
import { clientsOf, instance, startRouter } from "./fixtures/vercel-store-router.js";
import {
  app,
  AUDIENCE,
  cleanups,
  fakeVercel,
  oidcToken,
  onVercel,
  runCleanupsAfterEach,
  startIssuer,
  startTrustedCore,
  SUBJECT,
} from "./fixtures/vercel-store.js";

runCleanupsAfterEach();

describe("vercel() store: a core that takes a while to open", () => {
  it("waits for a core whose open outlasts the recycle timeout, from several instances at once, without stopping it", async () => {
    // A core with a large store: once started, it opens for 20 s (longer
    // than the 12 s after which a session the router doesn't reach is
    // recycled) before it listens. Stopping the session kills the open.
    const OPEN_MS = 20_000;
    const appId = randomUUID();
    const issuer = await startIssuer();
    let opening: ReturnType<typeof setTimeout> | undefined;
    let launchedAt = 0;
    let core: { port: number; stop: () => Promise<void> } | undefined;
    const router = await startRouter(() => core?.port);
    const fake = fakeVercel({ appId, url: router });
    fake.state.onStart = () => {
      if (opening || core) return;
      launchedAt = Date.now();
      opening = setTimeout(async () => {
        const started = await startLocalJazzServer({
          appId,
          inMemory: true,
          trustedWorkload: { issuer, audience: AUDIENCE, subject: SUBJECT },
        });
        cleanups.push(() => started.stop());
        core = { port: Number(new URL(started.url).port), stop: () => started.stop() };
      }, OPEN_MS);
    };
    fake.state.onStop = () => {
      clearTimeout(opening);
      opening = undefined;
      void core?.stop();
      core = undefined;
    };
    cleanups.push(async () => clearTimeout(opening));
    // What the Sandbox's own check sees: the core's process runs from its
    // launch, and listens once its open is done.
    fake.state.coreState = () => {
      const up = Math.round((Date.now() - launchedAt) / 1000);
      return core ? `listening ${up}` : opening ? `opening ${up}` : "down";
    };
    const info = vi.spyOn(console, "info").mockImplementation(() => {});
    cleanups.push(async () => info.mockRestore());
    onVercel({ VERCEL: "1", VERCEL_ENV: "production", VERCEL_PROJECT_ID: "prj_test" });

    // Three function instances of the deployment, each with its own store,
    // wake the core at once, each with a request of its own waiting too.
    const credential = () => oidcToken(issuer);
    const instances = await Promise.all([1, 2, 3].map(() => instance(fake, credential)));
    for (const jazz of instances) cleanups.push(() => jazz.close());
    const clients = await clientsOf(instances);
    const rows = await Promise.all(
      clients.map((client, i) =>
        client.db.insert(app.notes, { text: `from ${i}` }).wait({ tier: "global" }),
      ),
    );
    const seen = await clients[0]!.db.all(app.notes, { tier: "remote" });
    expect(seen.map((note) => note.id).sort()).toEqual(rows.map((row) => row.id).sort());

    // One session, never stopped: the core opened once.
    expect(fake.calls).not.toContain("stop");
    expect(fake.recycleClaims).toEqual([]);
    expect(Date.now() - launchedAt).toBeGreaterThanOrEqual(OPEN_MS);
    // Each instance said why it waited.
    expect(info).toHaveBeenCalledWith(
      expect.stringMatching(/core jazz-prj-test-production is opening its store/),
    );
    expect(info).toHaveBeenCalledWith(
      expect.stringMatching(/woke in \d+ ms \(.*waited for its core to open its store/),
    );
  }, 90_000);

  it("keeps waiting for a core that accepted the connection and is slow to say hello, without recycling it", async () => {
    // The core's 101 and `Accepted` frame get through; its hello is held
    // back past the handshake timeout (10 s), as when its store is busy.
    // `Accepted` keeps the client waiting past 10 s (its core-busy budget
    // instead of `websocket_silent`), and the 101 already counts the
    // connection as reached, so its session is never recycled
    // (UNREACHED_RECYCLE_*).
    const core = await startTrustedCore(randomUUID());
    const port = Number(new URL(core.url).port);
    const held = { chunks: 0 };
    const router = await startRouter(
      () => port,
      () => false,
      { ms: 13_000, passed: held },
    );
    const fake = fakeVercel({ appId: core.appId, url: router });
    Object.assign(fake.state, { exists: true, drive: true, status: "stopped" });
    vi.spyOn(console, "warn").mockImplementation(() => {});
    vi.spyOn(console, "info").mockImplementation(() => {});
    cleanups.push(async () => vi.restoreAllMocks());
    onVercel({ VERCEL: "1", VERCEL_ENV: "production", VERCEL_PROJECT_ID: "prj_test" });

    const jazz = await instance(fake, core.credential);
    cleanups.push(() => jazz.close());
    const [client] = await clientsOf([jazz]);
    const row = await client!.db.insert(app.notes, { text: "slow but there" }).wait({
      tier: "global",
    });
    const seen = await client!.db.all(app.notes.where({ id: row.id }), { tier: "remote" });
    expect(seen.map((note) => note.text)).toEqual(["slow but there"]);
    expect(held.chunks).toBeGreaterThan(2);
    expect(fake.calls.filter((call) => /stop|recycle/.test(call))).toEqual([]);
  }, 90_000);
});
