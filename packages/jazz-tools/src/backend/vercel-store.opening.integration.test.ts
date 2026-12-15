import { describe, expect, it, vi } from "vitest";
import { randomUUID } from "node:crypto";
import {
  connect as connectTcp,
  createServer as createNetServer,
  type AddressInfo,
  type Server,
} from "node:net";
import { startLocalJazzServer } from "../dev/dev-server.js";
import { createJazz, type Jazz } from "./index.js";
import { vercel } from "../vercel/index.js";
import {
  app,
  AUDIENCE,
  cleanups,
  fakeVercel,
  legacyNamespace,
  oidcToken,
  onVercel,
  permissions,
  runCleanupsAfterEach,
  startIssuer,
  startTrustedCore,
  SUBJECT,
} from "./fixtures/vercel-store.js";

runCleanupsAfterEach();

/**
 * Vercel's router in front of a core: while `target()` names no port the
 * core listens on, it answers as Vercel's does for a Sandbox whose port
 * nothing listens on (or for the session it can't route, `refuse()`), and
 * otherwise passes the connection through.
 */
async function startRouter(
  target: () => number | undefined,
  refuse: () => boolean = () => false,
  /**
   * Hold the core's bytes back from the third chunk of each connection on
   * (the 101 and the core's first frame pass), as a core whose store is slow
   * to open a session holds back its hello.
   */
  holdBack?: { ms: number; passed: { chunks: number } },
) {
  const router: Server = createNetServer((client) => {
    client.on("error", () => {});
    client.once("data", (head) => {
      const port = target();
      if (port === undefined || refuse()) {
        client.end(
          "HTTP/1.1 502 Bad Gateway\r\nx-vercel-error: SANDBOX_NOT_LISTENING\r\n" +
            "content-length: 21\r\nconnection: close\r\n\r\nSANDBOX_NOT_LISTENING",
        );
        return;
      }
      const upstream = connectTcp(port, "127.0.0.1", () => {
        upstream.write(head);
        client.pipe(upstream);
        if (!holdBack) {
          upstream.pipe(client);
        } else {
          let chunks = 0;
          upstream.on("data", (chunk) => {
            chunks += 1;
            holdBack.passed.chunks = Math.max(holdBack.passed.chunks, chunks);
            if (chunks <= 2) client.write(chunk);
            else setTimeout(() => client.write(chunk), holdBack.ms);
          });
        }
      });
      const end = () => {
        client.destroy();
        upstream.destroy();
      };
      client.on("close", end);
      upstream.on("error", end).on("close", end);
    });
  });
  await new Promise<void>((resolve) => router.listen(0, "127.0.0.1", resolve));
  cleanups.push(() => new Promise((resolve) => router.close(resolve)));
  return `http://127.0.0.1:${(router.address() as AddressInfo).port}`;
}

const instance = (fake: ReturnType<typeof fakeVercel>, credential: () => string) =>
  createJazz({
    app,
    permissions,
    store: vercel({
      blobs: "sqlite",
      namespace: legacyNamespace,
      region: "iad1",
      sdk: fake.sdk,
      backendCredential: credential,
    }),
  }).ready();

/** Each instance's own database: a client of its Jazz, closed before it. */
async function clientsOf(instances: readonly Jazz[]) {
  const clients = await Promise.all(instances.map((jazz) => jazz.createClient()));
  for (const client of clients) cleanups.push(() => client.close({ timeoutMs: 0 }));
  return clients;
}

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

  /**
   * A core that listens, behind a router that answers SANDBOX_NOT_LISTENING
   * for the first session it resumes in; a fresh session routes. Three
   * instances wake it at once, and one writes and another reads through it.
   */
  async function glitchedSession(
    prepare: (fake: ReturnType<typeof fakeVercel>) => void = () => {},
  ) {
    const core = await startTrustedCore(randomUUID());
    const port = Number(new URL(core.url).port);
    let glitched: Date | undefined;
    let routed!: ReturnType<typeof fakeVercel>;
    const router = await startRouter(
      () => port,
      () => routed.state.startedAt === glitched,
    );
    routed = fakeVercel({ appId: core.appId, url: router });
    routed.state.onStart = () => {
      glitched ??= routed.state.startedAt;
    };
    Object.assign(routed.state, { exists: true, drive: true, status: "stopped" });
    prepare(routed);
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    vi.spyOn(console, "info").mockImplementation(() => {});
    cleanups.push(async () => vi.restoreAllMocks());
    onVercel({ VERCEL: "1", VERCEL_ENV: "production", VERCEL_PROJECT_ID: "prj_test" });

    const instances = await Promise.all([1, 2, 3].map(() => instance(routed, core.credential)));
    for (const jazz of instances) cleanups.push(() => jazz.close());
    const clients = await clientsOf(instances);
    const row = await clients[1]!.db.insert(app.notes, { text: "routed" }).wait({
      tier: "global",
    });
    const seen = await clients[2]!.db.all(app.notes.where({ id: row.id }), { tier: "remote" });
    expect(seen.map((note) => note.text)).toEqual(["routed"]);
    expect(routed.state.startedAt).not.toBe(glitched);
    const warned = (pattern: RegExp) =>
      warn.mock.calls.map(([message]) => String(message)).filter((m) => pattern.test(m));
    return { fake: routed, glitched: glitched!, warned };
  }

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

  it("recycles a session the router doesn't reach while its core listens, exactly once for all instances", async () => {
    const { fake, glitched, warned } = await glitchedSession();
    // The glitched session was stopped once, by the one waiter that
    // claimed it; every instance came up on the next.
    expect(fake.calls.filter((call) => call === "stop")).toHaveLength(1);
    expect(fake.recycleClaims).toEqual([glitched.getTime()]);
    expect(warned(/stopping core/)).toEqual([
      expect.stringMatching(
        /stopping core jazz-prj-test-production's session, whose core listens, so the next wake starts a fresh one: Vercel's router answered SANDBOX_NOT_LISTENING for \d+ ms while it listened/,
      ),
    ]);
  }, 90_000);

  it("gives back a session's recycle when its stop fails, so another waiter stops it", async () => {
    const { fake, glitched, warned } = await glitchedSession((fake) => {
      fake.state.failStops = 1;
    });
    // The first claimant's stop failed and it released the claim; the next
    // claimed it again and stopped the session.
    expect(fake.calls.filter((call) => /stop|recycle/.test(call))).toEqual([
      "stop failed",
      "release recycle",
      "stop",
    ]);
    expect(fake.recycleClaims).toEqual([glitched.getTime()]);
    expect(warned(/could not stop/)).toEqual([
      expect.stringMatching(
        /could not stop core jazz-prj-test-production's session \(Error: Status code 500 is not ok\); released its recycle for the next waiter/,
      ),
    ]);
  }, 90_000);
});
