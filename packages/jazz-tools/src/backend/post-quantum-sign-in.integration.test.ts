import { randomBytes } from "node:crypto";
import { mkdtemp, readdir, rm } from "node:fs/promises";
import { createServer, type Server } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ed25519 } from "@noble/curves/ed25519.js";
import { sha512 } from "@noble/hashes/sha2.js";
import { ml_dsa65 } from "@noble/post-quantum/ml-dsa.js";
import { afterEach, describe, expect, it, vi } from "vitest";
import { startLocalJazzServer } from "../dev/dev-server.js";
import { base64urlEncode, utf8 } from "../local-first-auth/encoding.js";
import { ed25519KeyOf, identityOf } from "../local-first-auth/identity.js";
import { generateSecret, signToken } from "../local-first-auth/index.js";
import {
  COMPOSITE_PROOF_MECHANISM,
  signCompositeChallenge,
  signCompositeToken,
  signKeyPublication,
  tokenMechanism,
  type DeviceAccountKeyPublication,
} from "../local-first-auth/composite.js";
import { forgetPublishedMarks, publishBeforeSignIn } from "../runtime/local-first-sign-in.js";
import { accountRegistryUrl } from "../accounts/context.js";
import { clientScope } from "../runtime/client-scope.js";
import { testApp, testPermissions } from "../testing/index.js";
import {
  acceptDeviceAccounts,
  createJazz,
  createJazzClient,
  memory,
  remote,
  sqlite,
  type Jazz,
  type ClassicalKeys,
} from "./index.js";

// Post-quantum sign-in for device accounts, end to end through createJazz
// and its in-process core: an updated client publishes its composite key
// before it signs in, then signs in with it; `deviceAccounts.classicalKeys`
// decides what an Ed25519-only sign-in still gets.
//
//   device ──publish──► createJazz ──publish-device-account-key──► core (key table)
//   device ──composite token──► createJazz ──verify vs published key──► core (stage)

const opt = { deviceAccounts: true } as const;
const app = testApp({ tables: { todos: { columns: { title: "string", owner: "uuid" } } } });
const permissions = {
  format: 1,
  tables: { todos: { read: "owner = session.user", insert: "owner = session.user" } },
};
const clientPermissions = testPermissions(app, permissions);
const authenticate = (request: Request) => acceptDeviceAccounts(request);

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  while (cleanups.length) await cleanups.pop()!().catch(() => undefined);
  forgetPublishedMarks();
});

async function serve(jazz: Jazz): Promise<string> {
  const server: Server = createServer((req, res) =>
    jazz.nodeHandler(req, res, () => {
      res.statusCode = 404;
      res.end();
    }),
  );
  await jazz.attach(server);
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  cleanups.push(
    () =>
      new Promise((resolve) => {
        server.closeAllConnections();
        server.close(resolve);
      }),
  );
  return `http://127.0.0.1:${(server.address() as { port: number }).port}`;
}

const route = (origin: string, token: string) =>
  new Request(`${origin}/api/notes`, {
    method: "POST",
    headers: { authorization: `Bearer ${token}` },
  });

/** A client of `jazz` (backend authority), closed after the test, before `jazz`. */
async function clientOf(jazz: Jazz) {
  const client = await jazz.createClient();
  cleanups.push(() => client.close());
  return client;
}

async function device(origin: string, key?: string) {
  const session = await createJazzClient({
    app,
    permissions: clientPermissions,
    serverUrl: `${origin}/jazz`,
    driver: { type: "memory" },
    initial: "device",
  });
  cleanups.push(() => session.close());
  if (key) await session.restoreDeviceAccount(key);
  const client = session.getSnapshot().client!;
  return { session, client, account: client.session!.user! };
}

/** Publish `secret`'s key through `jazz`'s handler, as a client does. */
async function publishToCore(jazz: Jazz, appId: string, secret: string): Promise<number> {
  return publish(await serve(jazz), appId, secret);
}

/** Publish `secret`'s key the way a client does, and answer the backend's status. */
async function publish(
  origin: string,
  appId: string,
  secret: string,
  body: DeviceAccountKeyPublication = signKeyPublication(secret, { audience: appId }),
): Promise<number> {
  const response = await fetch(`${origin}/jazz/apps/${appId}/accounts/device-account-key`, {
    method: "POST",
    headers: { "content-type": "text/plain" },
    body: JSON.stringify(body),
  });
  return response.status;
}

/**
 * A valid publish of another composite key for `secret`'s identity: a
 * foreign ML-DSA-65 half with the identity's own Ed25519 half, signed by both.
 */
function otherKeyPublication(secret: string, audience: string): DeviceAccountKeyPublication {
  const cat = (...parts: Uint8Array[]) => Uint8Array.from(parts.flatMap((part) => [...part]));
  const ml = ml_dsa65.keygen(randomBytes(32));
  const edSecret = ed25519KeyOf(secret);
  const publicKey = base64urlEncode(cat(ml.publicKey, ed25519.getPublicKey(edSecret)));
  const issuedAt = Math.floor(Date.now() / 1000);
  const statement = utf8(
    JSON.stringify({
      audience,
      issuedAt,
      mechanism: "jazz.sign.mldsa65-ed25519",
      publicKey,
      subject: identityOf(secret).subject,
      version: 1,
    }),
  );
  const label = utf8("COMPSIG-MLDSA65-Ed25519-SHA512");
  const context = utf8("jazz-local-first-publish-v1");
  const framed = cat(
    utf8("CompositeAlgorithmSignatures2025"),
    label,
    Uint8Array.of(context.length),
    context,
    sha512(statement),
  );
  const signature = cat(
    ml_dsa65.sign(framed, ml.secretKey, { context: label }),
    ed25519.sign(framed, edSecret),
  );
  return {
    mechanism: "jazz.sign.mldsa65-ed25519",
    version: 1,
    publicKey,
    audience,
    issuedAt,
    signature: base64urlEncode(signature),
  };
}

describe("post-quantum sign-in", () => {
  it("a new device publishes, then syncs and calls the backend with its post-quantum key; a restored key does the same", async () => {
    const jazz = await createJazz({ app, permissions, store: memory(), authenticate }).ready();
    cleanups.push(() => jazz.close());
    const origin = await serve(jazz);

    const alice = await device(origin);
    const proof = alice.client.db.getDeviceAccountProof()!;
    expect(tokenMechanism(proof)).toBe(COMPOSITE_PROOF_MECHANISM);
    await expect(jazz.sessionFor(route(origin, proof), opt)).resolves.toMatchObject({
      user: alice.account,
    });
    const row = await alice.client.db
      .insert(app.todos, { title: "from alice", owner: alice.account })
      .wait({ tier: "global" });
    const backend = await clientOf(jazz);
    const db = await backend.forUser((await jazz.sessionFor(route(origin, proof), opt))!);
    expect((await db.all(app.todos)).map((todo) => todo.id)).toEqual([row.id]);
    await expect(jazz.deviceAccounts.keyCounts()).resolves.toMatchObject({
      published: 1,
      unpublished: 0,
    });

    // Another device with only the secret: same key, published again with no
    // effect, the same account.
    forgetPublishedMarks();
    const restored = await device(origin, alice.session.exportDeviceKey());
    expect(restored.account).toBe(alice.account);
    expect(tokenMechanism(restored.client.db.getDeviceAccountProof()!)).toBe(
      COMPOSITE_PROOF_MECHANISM,
    );
    await expect
      .poll(async () => (await restored.client.db.all(app.todos)).map((todo) => todo.id), {
        timeout: 10_000,
      })
      .toEqual([row.id]);
    // Alice's key again was a no-op. The second device's own first account
    // published too, and is counted once a sign-in founds it: every account
    // that exists has published.
    const counts = await jazz.deviceAccounts.keyCounts();
    expect(counts.published).toBe(counts.total);
    expect(counts.total).toBeGreaterThanOrEqual(1);
  }, 60_000);

  it("under refuse, a device that published syncs and calls the backend: its Ed25519 author copy never signs in", async () => {
    // The client keeps an Ed25519 copy of each composite token for its own
    // runtime's author proof. Under "refuse" any Ed25519 sign-in is 426, so a
    // copy reaching the socket or a backend route would fail this.
    const jazz = await createJazz({
      app,
      permissions,
      store: memory(),
      authenticate,
      deviceAccounts: { classicalKeys: "refuse" },
    }).ready();
    cleanups.push(() => jazz.close());
    const origin = await serve(jazz);

    const alice = await device(origin);
    const row = await alice.client.db
      .insert(app.todos, { title: "under refuse", owner: alice.account })
      .wait({ tier: "global" });
    const proof = alice.client.db.getDeviceAccountProof()!;
    expect(tokenMechanism(proof)).toBe(COMPOSITE_PROOF_MECHANISM);
    const backend = await clientOf(jazz);
    const db = await backend.forUser((await jazz.sessionFor(route(origin, proof), opt))!);
    expect((await db.all(app.todos)).map((todo) => todo.id)).toEqual([row.id]);
    await expect(jazz.deviceAccounts.keyCounts()).resolves.toMatchObject({
      published: 1,
      unpublished: 0,
      classicalKeys: "refuse",
    });
  }, 60_000);

  it.each<ClassicalKeys>(["unpublished-only", "refuse"])(
    "under %s, restoring a published account's key on another device signs in with its post-quantum key",
    async (stage) => {
      const jazz = await createJazz({ app, permissions, store: memory(), authenticate }).ready();
      cleanups.push(() => jazz.close());
      const origin = await serve(jazz);
      const alice = await device(origin);
      const row = await alice.client.db
        .insert(app.todos, { title: "before the switch", owner: alice.account })
        .wait({ tier: "global" });
      await jazz.deviceAccounts.setClassicalKeys(stage);

      // Another device: no published mark, only the key.
      forgetPublishedMarks();
      const restored = await device(origin, alice.session.exportDeviceKey());
      expect(restored.account).toBe(alice.account);
      expect(tokenMechanism(restored.client.db.getDeviceAccountProof()!)).toBe(
        COMPOSITE_PROOF_MECHANISM,
      );
      await expect
        .poll(async () => (await restored.client.db.all(app.todos)).map((todo) => todo.id), {
          timeout: 10_000,
        })
        .toEqual([row.id]);
    },
    60_000,
  );

  it("a stale published mark heals: the refused composite sign-in drops it and publishes again", async () => {
    const jazz = await createJazz({ app, permissions, store: memory(), authenticate }).ready();
    cleanups.push(() => jazz.close());
    const origin = await serve(jazz);
    const appId = jazz.appId;
    // A device that once published to a server at this address (a core
    // since reset): its mark says published, this core has no key.
    const secret = generateSecret();
    const { posts, fetch } = {
      posts: [] as string[],
      fetch: (async (url: string) => {
        posts.push(url);
        return Response.json({ account: "d31c2893-e3f2-5285-9034-66bb6757657c", published: true });
      }) as unknown as typeof globalThis.fetch,
    };
    // The mark exactly as the client keeps it for this server.
    const scope = clientScope({ serverUrl: `${origin}/jazz` });
    await publishBeforeSignIn({
      secret,
      audience: scope,
      registry: accountRegistryUrl(`${origin}/jazz`, scope),
      appId,
      fetch,
    });
    expect(posts).toHaveLength(1);
    const subject = identityOf(secret).subject;
    expect(await jazz.deviceAccounts.keyCounts()).toMatchObject({ published: 0 });

    const healed = await device(origin, secret);
    const row = await healed.client.db
      .insert(app.todos, { title: "after the reset", owner: healed.account })
      .wait({ tier: "global" });
    expect(row.id).toEqual(expect.any(String));
    // Its key is published again, on this core.
    const counts = await jazz.deviceAccounts.keyCounts();
    expect(counts.published).toBe(counts.total);
    const proof = healed.client.db.getDeviceAccountProof()!;
    expect(tokenMechanism(proof)).toBe(COMPOSITE_PROOF_MECHANISM);
    expect(JSON.parse(atob(proof.split(".")[1]!.replace(/-/g, "+").replace(/_/g, "/"))).sub).toBe(
      subject,
    );
  }, 60_000);

  it("on a new app, a device whose publish fails is refused, keeps publishing and syncs without a restart", async () => {
    const jazz = await createJazz({ app, permissions, store: memory(), authenticate }).ready();
    cleanups.push(() => jazz.close());
    // A first device founds the app's first account, which stores the new
    // app's "refuse". Then a second device's first three publishes fail (a
    // backend hiccup): the two at open and the first renewal's. It signs in
    // with Ed25519, which the app refuses, and renews again until a publish
    // goes through.
    let failing = false;
    let publishes = 0;
    const server: Server = createServer((req, res) => {
      if (failing && req.url?.endsWith("/accounts/device-account-key") && ++publishes <= 3) {
        res.statusCode = 503;
        return void res.end();
      }
      jazz.nodeHandler(req, res, () => {
        res.statusCode = 404;
        res.end();
      });
    });
    await jazz.attach(server);
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    cleanups.push(
      () =>
        new Promise((resolve) => {
          server.closeAllConnections();
          server.close(resolve);
        }),
    );
    const origin = `http://127.0.0.1:${(server.address() as { port: number }).port}`;
    const founder = await device(origin);
    await founder.client.db
      .insert(app.todos, { title: "the app's first", owner: founder.account })
      .wait({ tier: "global" });
    await expect(jazz.deviceAccounts.keyCounts()).resolves.toMatchObject({
      classicalKeys: "refuse",
    });
    failing = true;
    const alice = await device(origin);
    expect(tokenMechanism(alice.client.db.getDeviceAccountProof()!)).toBe("ed25519");
    // Written while refused: its Global wait outlasts the refusals.
    const row = await alice.client.db
      .insert(app.todos, { title: "written while refused", owner: alice.account })
      .wait({ tier: "global" });
    expect(row.id).toEqual(expect.any(String));
    expect(publishes).toBeGreaterThan(3);
    expect(tokenMechanism(alice.client.db.getDeviceAccountProof()!)).toBe(
      COMPOSITE_PROOF_MECHANISM,
    );
    await expect(jazz.deviceAccounts.keyCounts()).resolves.toMatchObject({
      total: 2,
      published: 2,
      classicalKeys: "refuse",
    });
  }, 60_000);

  it("a composite link proof counts only with the key its account published", async () => {
    const jazz = await createJazz({
      app,
      permissions,
      store: memory(),
      authenticate: (request) => {
        const user = request.headers.get("x-test-user");
        return user
          ? { userId: user, expiresAt: Math.floor(Date.now() / 1000) + 3600 }
          : acceptDeviceAccounts(request);
      },
    }).ready();
    cleanups.push(() => jazz.close());
    const origin = await serve(jazz);
    const appId = jazz.appId;
    const accounts = `${origin}/jazz/apps/${appId}/accounts`;
    const link = async (secret: string, userId: string) => {
      const user = { "x-test-user": userId, "content-type": "application/json" };
      const { challenge } = (await (
        await fetch(`${accounts}/backend-link/challenge`, { method: "POST", headers: user })
      ).json()) as { challenge: string };
      const response = await fetch(`${accounts}/backend-link`, {
        method: "POST",
        headers: user,
        body: JSON.stringify({
          challenge,
          proof: signCompositeChallenge(secret, challenge),
          appId,
        }),
      });
      return response.status;
    };

    // Alice's account published another composite key (its Ed25519 half is
    // hers): her own composite key's proof is someone else's key here.
    const alice = generateSecret();
    expect(await publish(origin, appId, alice, otherKeyPublication(alice, appId))).toBe(200);
    expect(await link(alice, "alice")).toBe(401);
    // Bob's proof by the key he published links.
    const bob = generateSecret();
    expect(await publish(origin, appId, bob)).toBe(200);
    expect(await link(bob, "bob")).toBe(200);
  }, 60_000);

  it("a signed-in device whose server lost its key publishes again when its composite sign-in is refused", async () => {
    // One address, one store: the backend restarts on it after the core
    // lost its published keys.
    const listen = async (jazz: Jazz, port = 0) => {
      const server: Server = createServer((req, res) =>
        jazz.nodeHandler(req, res, () => {
          res.statusCode = 404;
          res.end();
        }),
      );
      await jazz.attach(server);
      // Upgraded sockets too, which closeAllConnections() doesn't reach.
      const sockets = new Set<import("node:net").Socket>();
      server.on("connection", (socket) => {
        sockets.add(socket);
        socket.on("close", () => sockets.delete(socket));
      });
      open.set(server, sockets);
      await new Promise<void>((resolve) => server.listen(port, "127.0.0.1", resolve));
      return server;
    };
    const open = new Map<Server, Set<import("node:net").Socket>>();
    const stop = (server: Server) =>
      new Promise<void>((resolve) => {
        for (const socket of open.get(server) ?? []) socket.destroy();
        server.closeAllConnections();
        server.close(() => resolve());
      });
    const dir = await mkdtemp(join(tmpdir(), "jazz-pq-lost-"));
    cleanups.push(() => rm(dir, { recursive: true, force: true }));
    // Under "refuse" a signed-in account can't publish a first key again:
    // only its Ed25519 key would attest it. "unpublished-only" lets it.
    const backendOn = () =>
      createJazz({
        app,
        permissions,
        store: sqlite({ path: join(dir, "store"), blobs: "sqlite" }),
        authenticate,
        deviceAccounts: { classicalKeys: "unpublished-only" },
      }).ready();

    const first = await backendOn();
    const before = await listen(first);
    const port = (before.address() as { port: number }).port;
    const origin = `http://127.0.0.1:${port}`;
    const alice = await device(origin);
    await alice.client.db
      .insert(app.todos, { title: "on the first core", owner: alice.account })
      .wait({ tier: "global" });
    expect(tokenMechanism(alice.client.db.getDeviceAccountProof()!)).toBe(
      COMPOSITE_PROOF_MECHANISM,
    );
    await stop(before);
    await first.close();

    // The core loses its published keys (a restore from an older backup,
    // say) but keeps its data: its store is the same, the key row is gone.
    const { DatabaseSync } = await import("node:sqlite");
    const files = await readdir(dir, { recursive: true });
    const file = files.map(String).find((name) => name.endsWith("jazz.sqlite"));
    expect(file).toBeDefined();
    const sql = new DatabaseSync(join(dir, file!));
    sql.exec("DELETE FROM _jazz_host_device_account_keys");
    sql.close();

    const reset = await backendOn();
    cleanups.push(() => reset.close());
    const after = await listen(reset, port);
    cleanups.push(() => stop(after));
    expect(await reset.deviceAccounts.keyCounts()).toMatchObject({ published: 0 });
    // The device reconnects with its composite token, which the core
    // refuses (no published key); the refusal drops its mark, it publishes
    // again, and its writes reach the core.
    await expect
      .poll(async () => (await reset.deviceAccounts.keyCounts()).published, {
        timeout: 30_000,
      })
      .toBe(1);
    const row = await alice.client.db
      .insert(app.todos, { title: "after the keys were lost", owner: alice.account })
      .wait({ tier: "global" });
    expect(row.id).toEqual(expect.any(String));
  }, 90_000);

  it("publishing the same key again succeeds; another key for the same identity is refused and changes nothing", async () => {
    const jazz = await createJazz({ app, permissions, store: memory(), authenticate }).ready();
    cleanups.push(() => jazz.close());
    const origin = await serve(jazz);
    const appId = jazz.appId;
    const alice = generateSecret();
    expect(await publish(origin, appId, alice)).toBe(200);
    expect(await publish(origin, appId, alice)).toBe(200);
    const other = otherKeyPublication(alice, appId);
    expect(await publish(origin, appId, alice, other)).toBe(409);
    // The first key still signs in.
    await expect(
      jazz.sessionFor(route(origin, signCompositeToken(alice, { audience: appId })), opt),
    ).resolves.toMatchObject({ user: expect.any(String) });
    // A publish whose ML-DSA-65 half doesn't verify is refused outright.
    const forged = {
      ...other,
      signature: signKeyPublication(alice, { audience: appId }).signature,
    };
    expect(await publish(origin, appId, alice, forged)).toBe(400);
    await expect(jazz.deviceAccounts.keyCounts()).resolves.toMatchObject({
      total: 1,
      published: 1,
    });
  }, 60_000);

  it("the founding lookup reads a composite proof past the Ed25519 cap", async () => {
    const jazz = await createJazz({ app, permissions, store: memory(), authenticate }).ready();
    cleanups.push(() => jazz.close());
    const origin = await serve(jazz);
    const appId = jazz.appId;
    const alice = generateSecret();
    expect(await publish(origin, appId, alice)).toBe(200);
    const proof = signCompositeToken(alice, { audience: appId });
    expect(proof.length).toBeGreaterThan(4096);
    // A publish founds nothing: the lookup finds no account until a sign-in.
    const before = await fetch(`${origin}/jazz/apps/${appId}/accounts/founding`, {
      method: "POST",
      headers: { "content-type": "text/plain" },
      body: proof,
    });
    expect(await before.json()).toMatchObject({ founded: null });
    await jazz.sessionFor(route(origin, proof), opt);
    const response = await fetch(`${origin}/jazz/apps/${appId}/accounts/founding`, {
      method: "POST",
      headers: { "content-type": "text/plain" },
      body: proof,
    });
    expect(await response.json()).toMatchObject({ founded: "app" });
  }, 60_000);

  it("a new app refuses Ed25519-only sign-in from the start; one created with accept admits it", async () => {
    // Unset, a new store's core starts at "refuse": a brand-new device still
    // gets in with its published key, an Ed25519-only sign-in doesn't.
    const jazz = await createJazz({ app, permissions, store: memory(), authenticate }).ready();
    cleanups.push(() => jazz.close());
    const origin = await serve(jazz);
    const published = await device(origin);
    const key = published.session.exportDeviceKey();
    await expect(
      jazz.sessionFor(route(origin, signCompositeToken(key, { audience: jazz.appId })), opt),
    ).resolves.toMatchObject({ user: published.account });
    for (const secret of [key, generateSecret()]) {
      const token = signToken(secret, { audience: jazz.appId });
      await expect(jazz.sessionFor(route(origin, token), opt)).rejects.toMatchObject({
        code: "post_quantum_required",
      });
    }
    await expect(jazz.deviceAccounts.keyCounts()).resolves.toMatchObject({
      total: 1,
      published: 1,
      unpublished: 0,
      classicalKeys: "refuse",
    });

    // An app that keeps older clients sets "accept" from its first start: an
    // older client of a published account, and of one that never published.
    const older = await createJazz({
      app,
      permissions,
      store: memory(),
      authenticate,
      deviceAccounts: { classicalKeys: "accept" },
    }).ready();
    cleanups.push(() => older.close());
    const olderOrigin = await serve(older);
    const olderPublished = await device(olderOrigin);
    for (const secret of [olderPublished.session.exportDeviceKey(), generateSecret()]) {
      const token = signToken(secret, { audience: older.appId });
      await expect(older.sessionFor(route(olderOrigin, token), opt)).resolves.toMatchObject({
        user: expect.any(String),
      });
    }
    await expect(older.deviceAccounts.keyCounts()).resolves.toMatchObject({
      total: 2,
      published: 1,
      unpublished: 1,
      classicalKeys: "accept",
    });
  }, 60_000);

  it("an in-process store from before the default starts at the configured stage", async () => {
    const dir = await mkdtemp(join(tmpdir(), "jazz-pq-configured-"));
    cleanups.push(() => rm(dir, { recursive: true, force: true }));
    const start = (classicalKeys?: ClassicalKeys) =>
      createJazz({
        app,
        permissions,
        store: sqlite({ path: join(dir, "store"), blobs: "sqlite" }),
        authenticate,
        ...(classicalKeys ? { deviceAccounts: { classicalKeys } } : {}),
      }).ready();
    const first = await start();
    await first.close();
    // A store an earlier version wrote holds data but no stage: its core
    // opens with the store, before createJazz could send the option.
    const { DatabaseSync } = await import("node:sqlite");
    const files = await readdir(dir, { recursive: true });
    const file = files.map(String).find((name) => name.endsWith("jazz.sqlite"));
    const sql = new DatabaseSync(join(dir, file!));
    sql.exec("DELETE FROM _jazz_host_device_account_settings");
    sql.close();

    const jazz = await start("accept");
    cleanups.push(() => jazz.close());
    await expect(jazz.deviceAccounts.keyCounts()).resolves.toMatchObject({
      classicalKeys: "accept",
    });
    await expect(
      jazz.sessionFor(
        route("http://app", signToken(generateSecret(), { audience: jazz.appId })),
        opt,
      ),
    ).resolves.toMatchObject({ user: expect.any(String) });
  }, 60_000);

  it.each<[ClassicalKeys, { published: boolean; unpublished: boolean }]>([
    ["accept", { published: true, unpublished: true }],
    ["unpublished-only", { published: false, unpublished: true }],
    ["refuse", { published: false, unpublished: false }],
  ])(
    "under %s, an Ed25519-only sign-in of a published / unpublished account is admitted: %o",
    async (classicalKeys, admitted) => {
      const dir = await mkdtemp(join(tmpdir(), "jazz-pq-"));
      cleanups.push(() => rm(dir, { recursive: true, force: true }));
      const store = () => sqlite({ path: join(dir, "store"), blobs: "sqlite" });

      // Both accounts exist before the setting changes: alice published, bob
      // didn't, under an app that started at "accept".
      const before = await createJazz({
        app,
        permissions,
        store: store(),
        authenticate,
        deviceAccounts: { classicalKeys: "accept" },
      }).ready();
      const origin = await serve(before);
      const alice = generateSecret();
      const bob = generateSecret();
      expect(await publish(origin, before.appId, alice)).toBe(200);
      await expect(
        before.sessionFor(route(origin, signToken(bob, { audience: before.appId })), opt),
      ).resolves.toMatchObject({ user: expect.any(String) });
      await before.close();

      const jazz = await createJazz({
        app,
        permissions,
        store: store(),
        authenticate,
        deviceAccounts: { classicalKeys },
      }).ready();
      cleanups.push(() => jazz.close());
      const appId = jazz.appId;
      const ed25519 = (secret: string) =>
        jazz.sessionFor(route("http://app", signToken(secret, { audience: appId })), opt);
      for (const [secret, ok] of [
        [alice, admitted.published],
        [bob, admitted.unpublished],
      ] as const) {
        if (ok) await expect(ed25519(secret)).resolves.toMatchObject({ user: expect.any(String) });
        else
          await expect(ed25519(secret)).rejects.toMatchObject({
            code: "post_quantum_required",
          });
      }
      // The published account's composite sign-in works under every value.
      await expect(
        jazz.sessionFor(route("http://app", signCompositeToken(alice, { audience: appId })), opt),
      ).resolves.toMatchObject({ user: expect.any(String) });
      await expect(jazz.deviceAccounts.keyCounts()).resolves.toMatchObject({ classicalKeys });
    },
    60_000,
  );

  it("a new app's stage is decided at its first device-account sign-in: a remote core opened first without the option, then a backend's accept, ends at accept", async () => {
    // A core as an app's own core starts: no stage stored before a sign-in.
    const appId = crypto.randomUUID();
    const core = await startLocalJazzServer({ appId, inMemory: true, classicalKeys: null });
    cleanups.push(() => core.stop());
    const store = () => remote({ url: core.url, appId, secret: core.adminSecret });
    // A preview or a CLI deploy opens the core first, without the option.
    const first = await createJazz({ app, permissions, store: store(), authenticate }).ready();
    cleanups.push(() => first.close());
    // Then the app's backend starts with "accept", before anyone signed in.
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    cleanups.push(async () => warn.mockRestore());
    const second = await createJazz({
      app,
      permissions,
      store: store(),
      authenticate,
      deviceAccounts: { classicalKeys: "accept" },
    }).ready();
    cleanups.push(() => second.close());
    await expect(second.deviceAccounts.keyCounts()).resolves.toMatchObject({
      classicalKeys: "accept",
    });
    // The first device-account sign-in founds an account and keeps "accept".
    await expect(
      second.sessionFor(route("http://app", signToken(generateSecret(), { audience: appId })), opt),
    ).resolves.toMatchObject({ user: expect.any(String) });
    await expect(first.deviceAccounts.keyCounts()).resolves.toMatchObject({
      total: 1,
      classicalKeys: "accept",
    });
    expect(warn).not.toHaveBeenCalledWith(expect.stringContaining("classicalKeys"));
  }, 60_000);

  it("once a first sign-in decided refuse, a backend's accept is ignored with a warning that says how to lower it", async () => {
    const appId = crypto.randomUUID();
    const core = await startLocalJazzServer({ appId, inMemory: true, classicalKeys: null });
    cleanups.push(() => core.stop());
    const store = () => remote({ url: core.url, appId, secret: core.adminSecret });
    const first = await createJazz({ app, permissions, store: store(), authenticate }).ready();
    cleanups.push(() => first.close());
    // The first device-account sign-in (composite, after a publish) founds
    // the app's first account: the new app's stage is stored, "refuse".
    const secret = generateSecret();
    expect(await publishToCore(first, appId, secret)).toBe(200);
    await first.sessionFor(
      route("http://app", signCompositeToken(secret, { audience: appId })),
      opt,
    );
    await expect(first.deviceAccounts.keyCounts()).resolves.toMatchObject({
      classicalKeys: "refuse",
    });
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    cleanups.push(async () => warn.mockRestore());
    const second = await createJazz({
      app,
      permissions,
      store: store(),
      authenticate,
      deviceAccounts: { classicalKeys: "accept" },
    }).ready();
    cleanups.push(() => second.close());
    await expect(second.deviceAccounts.keyCounts()).resolves.toMatchObject({
      classicalKeys: "refuse",
    });
    const warning = warn.mock.calls
      .map((call) => String(call[0]))
      .find((message) => message.includes("classicalKeys"));
    expect(warning).toContain('the core keeps its stricter "refuse"');
    expect(warning).toContain('setClassicalKeys("accept")');
    expect(warning).toContain('"allowLowering":true');
    // Lowered on purpose, it holds.
    await expect(second.deviceAccounts.setClassicalKeys("accept")).resolves.toBe("accept");
    await expect(
      second.sessionFor(route("http://app", signToken(generateSecret(), { audience: appId })), opt),
    ).resolves.toMatchObject({ user: expect.any(String) });
  }, 60_000);

  it("sets deviceAccounts.classicalKeys on a remote core, which applies and keeps it; a backend only raises it unless it lowers it explicitly", async () => {
    const appId = crypto.randomUUID();
    const core = await startLocalJazzServer({ appId, inMemory: true });
    cleanups.push(() => core.stop());
    const store = () => remote({ url: core.url, appId, secret: core.adminSecret });
    const jazz = await createJazz({
      app,
      permissions,
      store: store(),
      authenticate,
      deviceAccounts: { classicalKeys: "refuse" },
    }).ready();
    cleanups.push(() => jazz.close());
    await expect(
      jazz.sessionFor(route("http://app", signToken(generateSecret(), { audience: appId })), opt),
    ).rejects.toMatchObject({ code: "post_quantum_required" });

    // Another backend of the core, with the option unset: it sends nothing
    // and doesn't warn, and the core keeps "refuse".
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    cleanups.push(async () => warn.mockRestore());
    const other = await createJazz({ app, permissions, store: store(), authenticate }).ready();
    cleanups.push(() => other.close());
    await expect(other.deviceAccounts.keyCounts()).resolves.toMatchObject({
      classicalKeys: "refuse",
    });
    expect(warn).not.toHaveBeenCalledWith(expect.stringContaining("classicalKeys"));

    // A third backend starts with a less strict value (a stale deploy): the
    // core keeps "refuse", and the third warns that only an explicit call
    // lowers it.
    const third = await createJazz({
      app,
      permissions,
      store: store(),
      authenticate,
      deviceAccounts: { classicalKeys: "unpublished-only" },
    }).ready();
    cleanups.push(() => third.close());
    await expect(third.deviceAccounts.keyCounts()).resolves.toMatchObject({
      classicalKeys: "refuse",
    });
    expect(warn).toHaveBeenCalledWith(
      expect.stringContaining('the core keeps its stricter "refuse"'),
    );
    await expect(
      jazz.sessionFor(route("http://app", signToken(generateSecret(), { audience: appId })), opt),
    ).rejects.toMatchObject({ code: "post_quantum_required" });

    // Lowering it is explicit. The first, which set "refuse", warns when it
    // next reads the core's.
    await expect(third.deviceAccounts.setClassicalKeys("unpublished-only")).resolves.toBe(
      "unpublished-only",
    );
    await expect(jazz.deviceAccounts.keyCounts()).resolves.toMatchObject({
      classicalKeys: "unpublished-only",
    });
    expect(warn).toHaveBeenCalledWith(
      expect.stringContaining('classicalKeys is "unpublished-only"'),
    );

    // A stricter value from a starting backend still raises it.
    const fourth = await createJazz({
      app,
      permissions,
      store: store(),
      authenticate,
      deviceAccounts: { classicalKeys: "refuse" },
    }).ready();
    cleanups.push(() => fourth.close());
    await expect(jazz.deviceAccounts.keyCounts()).resolves.toMatchObject({
      classicalKeys: "refuse",
    });
  }, 60_000);
});
