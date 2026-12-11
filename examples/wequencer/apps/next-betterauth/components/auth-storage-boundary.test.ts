import { afterEach, describe, expect, it } from "vitest";
import {
  createJazz,
  createJazzClient,
  remote,
  type BackendClientSession,
  type Jazz,
} from "jazz-tools/backend";
import {
  startLocalJazzServer,
  startTestJazz,
  type LocalJazzServerHandle,
  type TestJazz,
} from "jazz-tools/testing";
import permissions from "../jazz.permissions.json" with { type: "json" };
import { app } from "../jazz.generated";
import { memoryAccountStore } from "../../../../testing/accounts";

describe("Better Auth storage boundary", () => {
  let server: LocalJazzServerHandle | undefined;
  let backend: { jazz: Jazz; client: BackendClientSession } | undefined;
  let front: TestJazz | undefined;
  let client: Awaited<ReturnType<typeof createJazzClient>> | undefined;

  const closeBackend = async () => {
    await backend?.client.close();
    await backend?.jazz.close();
    backend = undefined;
  };

  afterEach(async () => {
    await closeBackend();
    await client?.close({ timeoutMs: 0 });
    await front?.stop();
    await server?.stop();
  });

  it("allows backend persistence across reopen while denying client reads and writes", async () => {
    // Published as the app's createJazz publishes it, with the migrations
    // it ships.
    server = await startLocalJazzServer({ schema: app, permissions });

    // The app's backend, as its server runs it: its Jazz, and the client of
    // it Better Auth persists through.
    const openBackend = async () => {
      const jazz = createJazz({
        app,
        permissions,
        store: remote({ url: server!.url, appId: server!.appId, secret: server!.adminSecret }),
      });
      const client = await createJazzClient({ app, permissions, jazz, driver: { type: "memory" } });
      return { jazz, client };
    };

    backend = await openBackend();
    const stored = await backend.client.db
      .insert(app.better_auth_user, {
        name: "Persisted auth user",
        email: "persisted@example.test",
        emailVerified: false,
        createdAt: new Date(0),
        updatedAt: new Date(0),
      })
      .wait({ tier: "global" });

    // An ordinary client is a device account (a guest), syncing through the app's
    // backend: a core admits only its app's backend.
    front = await startTestJazz({ core: server, app, permissions });
    client = await createJazzClient({
      app,
      permissions,
      serverUrl: front.url,
      initial: "device",
      store: memoryAccountStore(),
      driver: { type: "memory" },
    });
    await expect(client.db.all(app.better_auth_user, { tier: "remote" })).resolves.toEqual([]);
    await expect(
      client.db
        .insert(app.better_auth_user, {
          name: "Forbidden client user",
          email: "forbidden@example.test",
          emailVerified: false,
          createdAt: new Date(0),
          updatedAt: new Date(0),
        })
        .wait({ tier: "global" }),
    ).rejects.toThrow(/AuthorizationDenied|Write rejected by server authorization/);

    await closeBackend();
    backend = await openBackend();
    await expect
      .poll(
        async () =>
          (await backend!.client.db.all(app.better_auth_user, { tier: "remote" })).find(
            (row) => row.id === stored.id,
          ),
        { timeout: 10_000 },
      )
      .toEqual(expect.objectContaining({ email: "persisted@example.test" }));
  }, 30_000);
});
