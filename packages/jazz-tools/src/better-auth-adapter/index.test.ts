import { afterEach, beforeEach, describe, expect, it, test, vi } from "vitest";
import { betterAuth, type BetterAuthOptions, type DBAdapter } from "better-auth";
import { bearer, jwt } from "better-auth/plugins";
import { createLocalJWKSet, jwtVerify } from "jose";
import { createJazzContext, type JazzContext } from "../backend/create-jazz-context.js";
import {
  startLocalJazzServer,
  deploy as deployFixture,
  testPermissions,
  type LocalJazzServerHandle,
} from "../testing/index.js";
import {
  app as fixtureApp,
  appFile as fixtureAppFile,
  permissions as fixturePermissions,
  permissionsFile as fixturePermissionsFile,
  wasmSchema as wasmSchemaExample,
} from "./fixtures/app.js";
import { PersistedWriteRejectedError } from "../runtime/client.js";
import { jazzAdapter } from "./index.js";
import { UnsupportedBetterAuthQueryError } from "./utils.js";
import { accountRegistryUrl } from "../accounts/context.js";
import { readAccountAssignment, requestVouchedAccount } from "../accounts/registry-client.js";

const atomicAdapterOptions = {
  user: {
    additionalFields: {
      loginCount: {
        type: "number",
        required: false,
        fieldName: "login_count",
      },
      remainingUses: {
        type: "number",
        required: false,
        fieldName: "remaining_uses",
      },
      transitionStatus: {
        type: "string",
        required: false,
        fieldName: "transition_status",
      },
    },
  },
} satisfies BetterAuthOptions;

type AtomicUser = {
  id: string;
  name: string;
  email: string;
  emailVerified: boolean;
  image: string | null;
  loginCount: number;
  remainingUses: number;
  transitionStatus: string;
};

/** A signed-in app user's session, with the account the core assigns them. */
async function appUserSession(
  server: { url: string; appId: string; backendSecret: string },
  userId: string,
) {
  const identity = { issuer: "https://app.example", subject: userId };
  const assignment = await requestVouchedAccount(
    accountRegistryUrl(server.url, server.appId),
    "login-or-register",
    identity,
    server.backendSecret,
  );
  return {
    issuer: identity.issuer,
    user_id: userId,
    account_id: readAccountAssignment(assignment, identity),
    claims: {},
    authMode: "external" as const,
  };
}

describe("jazzAdapter", () => {
  describe("generated auth-table permissions", () => {
    it("denies client CRUD for every generated Better Auth table", () => {
      expect(Object.keys(fixturePermissions).sort()).toEqual(
        Object.keys(fixtureAppFile.tables).sort(),
      );

      for (const tableName of Object.keys(fixtureAppFile.tables)) {
        const tablePermissions = fixturePermissions[tableName]!;

        expect(tablePermissions.select?.using).toEqual({ type: "False" });
        expect(tablePermissions.insert?.with_check).toEqual({ type: "False" });
        expect(tablePermissions.update?.using).toEqual({ type: "False" });
        expect(tablePermissions.update?.with_check).toEqual({ type: "False" });
        expect(tablePermissions.delete?.using).toEqual({ type: "False" });
      }
    });
  });

  it("rejects ordinary-session reads and writes to Better Auth tables", async () => {
    const server = await startLocalJazzServer({});
    // Published as createJazz publishes it; the backend link is pinned to it.
    const { bundle } = await deployFixture({
      serverUrl: server.url,
      appId: server.appId,
      adminSecret: server.adminSecret,
      app: fixtureApp,
      permissions: fixturePermissionsFile,
    });
    const context = createJazzContext({
      appId: server.appId,
      app: fixtureApp,
      permissions: fixturePermissions,
      driver: { type: "memory" },
      serverUrl: server.url,
      backendSecret: server.backendSecret,
      bundle,
    });

    try {
      const adapter = jazzAdapter({
        db: () => context.asBackend(fixtureApp),
        schema: fixtureApp.wasmSchema,
      })({});
      await adapter.create({
        model: "user",
        data: {
          name: "Backend user",
          email: "backend@example.com",
          emailVerified: false,
          image: null,
        },
      });

      // An app user the backend vouches for, as createJazz's authenticate would.
      const sessionDb = context.forSession(await appUserSession(server, "ordinary-session-user"));

      await expect(sessionDb.all(fixtureApp.better_auth_user, { tier: "remote" })).resolves.toEqual(
        [],
      );
      await expect(
        sessionDb
          .insert(fixtureApp.better_auth_user, {
            name: "Client user",
            email: "client@example.com",
            emailVerified: false,
            createdAt: new Date(),
            updatedAt: new Date(),
          })
          .wait({ tier: "global" }),
      ).rejects.toThrow(/AuthorizationDenied|Write rejected by server authorization/);
    } finally {
      await context.shutdown();
      await server.stop();
    }
  }, 30_000);

  it("applies generated deny-all policies to a verified external session", async () => {
    const server = await startLocalJazzServer();
    // Published as createJazz publishes it; the backend link is pinned to it.
    const { bundle } = await deployFixture({
      serverUrl: server.url,
      appId: server.appId,
      adminSecret: server.adminSecret,
      app: fixtureApp,
      permissions: fixturePermissionsFile,
    });
    const context = createJazzContext({
      appId: server.appId,
      app: fixtureApp,
      permissions: fixturePermissions,
      driver: { type: "memory" },
      serverUrl: server.url,
      backendSecret: server.backendSecret,
      bundle,
    });

    try {
      const adapter = jazzAdapter({
        db: () => context.asBackend(fixtureApp),
        schema: fixtureApp.wasmSchema,
      })({});
      const user = await adapter.create<any>({
        model: "user",
        data: {
          name: "Backend user",
          email: "external-policy-backend@example.com",
          emailVerified: false,
          image: null,
        },
      });
      const session = await adapter.create<any>({
        model: "session",
        data: {
          expiresAt: new Date(Date.now() + 60_000),
          token: "external-policy-session",
          createdAt: new Date(),
          updatedAt: new Date(),
          ipAddress: null,
          userAgent: null,
          userId: user.id,
        },
      });
      const account = await adapter.create<any>({
        model: "account",
        data: {
          accountId: "external-policy-account",
          providerId: "test",
          userId: user.id,
          accessToken: null,
          refreshToken: null,
          idToken: null,
          accessTokenExpiresAt: null,
          refreshTokenExpiresAt: null,
          scope: null,
          password: null,
          createdAt: new Date(),
          updatedAt: new Date(),
        },
      });
      await adapter.create({
        model: "verification",
        data: {
          identifier: "external-policy-verification",
          value: "backend-only",
          expiresAt: new Date(Date.now() + 60_000),
          createdAt: new Date(),
          updatedAt: new Date(),
        },
      });
      await context
        .asBackend(fixtureApp)
        .insert(fixtureApp.better_auth_jwks, {
          publicKey: "external-policy-public-key",
          privateKey: "external-policy-private-key",
          createdAt: new Date(),
          expiresAt: null,
        })
        .wait({ tier: "global" });

      // An app user the backend vouches for, as createJazz's authenticate would.
      const sessionDb = context.forSession(await appUserSession(server, "external-policy-user"));
      await expect(sessionDb.all(fixtureApp.better_auth_user, { tier: "remote" })).resolves.toEqual(
        [],
      );
      await expect(
        sessionDb.all(fixtureApp.better_auth_session, { tier: "remote" }),
      ).resolves.toEqual([]);
      await expect(
        sessionDb.all(fixtureApp.better_auth_account, { tier: "remote" }),
      ).resolves.toEqual([]);
      await expect(
        sessionDb.all(fixtureApp.better_auth_verification, { tier: "remote" }),
      ).resolves.toEqual([]);
      await expect(sessionDb.all(fixtureApp.better_auth_jwks, { tier: "remote" })).resolves.toEqual(
        [],
      );

      await expect(
        sessionDb
          .insert(fixtureApp.better_auth_user, {
            name: "External user",
            email: "external-policy-client@example.com",
            emailVerified: false,
            createdAt: new Date(),
            updatedAt: new Date(),
          })
          .wait({ tier: "global" }),
      ).rejects.toThrow(/AuthorizationDenied|Write rejected by server authorization/);
      await expect(
        Promise.resolve().then(() =>
          sessionDb
            .update(fixtureApp.better_auth_session, session.id, { userAgent: "changed" })
            .wait({ tier: "global" }),
        ),
      ).rejects.toThrow(
        /AuthorizationDenied|Write rejected by server authorization|read policy denied/,
      );
      await expect(
        Promise.resolve().then(() =>
          sessionDb.delete(fixtureApp.better_auth_account, account.id).wait({ tier: "global" }),
        ),
      ).rejects.toThrow(
        /AuthorizationDenied|Write rejected by server authorization|read policy denied/,
      );
    } finally {
      await context.shutdown();
      await server.stop();
    }
  }, 30_000);

  /** A row for each Better Auth table, as its adapter would write it. */
  const betterAuthRows = (userId: string): Record<string, Record<string, unknown>> => ({
    better_auth_user: {
      name: "Denied",
      email: `denied-${crypto.randomUUID()}@example.com`,
      emailVerified: false,
      createdAt: new Date(),
      updatedAt: new Date(),
    },
    better_auth_session: {
      expiresAt: new Date(Date.now() + 60_000),
      token: `denied-${crypto.randomUUID()}`,
      createdAt: new Date(),
      updatedAt: new Date(),
      userId,
    },
    better_auth_account: {
      accountId: "denied-account",
      providerId: "test",
      userId,
      createdAt: new Date(),
      updatedAt: new Date(),
    },
    better_auth_verification: {
      identifier: "denied-verification",
      value: "backend-only",
      expiresAt: new Date(Date.now() + 60_000),
      createdAt: new Date(),
      updatedAt: new Date(),
    },
    better_auth_jwks: {
      publicKey: "denied-public-key",
      privateKey: "denied-private-key",
      createdAt: new Date(),
    },
  });

  // Deny-all must hold for a client both for tables absent from
  // jazz.permissions.json and as the generated schema-better-auth/schema.ts
  // writes them (`false` for each operation).
  it.each([
    ["absent from jazz.permissions.json", {}],
    [
      "as schema-better-auth/schema.ts writes them",
      Object.fromEntries(
        Object.keys(fixtureAppFile.tables).map((name) => [
          name,
          { read: "false", insert: "false", update: "false", delete: "false" },
        ]),
      ),
    ],
  ])(
    "denies a verified client session every operation on Better Auth tables %s",
    async (label, betterAuthTables: Record<string, unknown>) => {
      const permissionsFile = { ...fixturePermissionsFile, tables: betterAuthTables };
      const tableNames = Object.keys(fixtureAppFile.tables);
      expect(tableNames.sort()).toEqual(Object.keys(betterAuthRows("")).sort());
      const server = await startLocalJazzServer();
      const { bundle } = await deployFixture({
        serverUrl: server.url,
        appId: server.appId,
        adminSecret: server.adminSecret,
        app: fixtureApp,
        permissions: permissionsFile,
      });
      const context = createJazzContext({
        appId: server.appId,
        app: fixtureApp,
        permissions: testPermissions(fixtureApp, permissionsFile),
        driver: { type: "memory" },
        serverUrl: server.url,
        backendSecret: server.backendSecret,
        bundle,
      });
      const table = (name: string) => (fixtureApp as Record<string, any>)[name];

      try {
        const backend = context.asBackend(fixtureApp);
        const user = (await backend
          .insert(table("better_auth_user"), betterAuthRows("").better_auth_user)
          .wait({ tier: "global" })) as { id: string };
        const ids: Record<string, string> = { better_auth_user: user.id };
        for (const name of tableNames.filter((name) => name !== "better_auth_user")) {
          const row = (await backend
            .insert(table(name), betterAuthRows(user.id)[name])
            .wait({ tier: "global" })) as { id: string };
          ids[name] = row.id;
        }

        const sessionDb = context.forSession(
          await appUserSession(server, `deny-${label.split(" ")[0]}`),
        );
        const denied =
          /AuthorizationDenied|Write rejected by server authorization|read policy denied/;
        const attempt = (write: () => { wait(options: { tier: "global" }): Promise<unknown> }) =>
          Promise.resolve().then(() => write().wait({ tier: "global" }));
        for (const name of tableNames) {
          await expect(
            sessionDb.all(table(name), { tier: "remote" }),
            `${name} read`,
          ).resolves.toEqual([]);
          await expect(
            attempt(() => sessionDb.insert(table(name), betterAuthRows(user.id)[name])),
            `${name} insert`,
          ).rejects.toThrow(denied);
          await expect(
            attempt(() => sessionDb.update(table(name), ids[name]!, { createdAt: new Date(0) })),
            `${name} update`,
          ).rejects.toThrow(denied);
          await expect(
            attempt(() => sessionDb.delete(table(name), ids[name]!)),
            `${name} delete`,
          ).rejects.toThrow(denied);
        }
        // The rows are there, unchanged: the client saw none because it was denied.
        for (const name of tableNames) {
          const rows = (await backend.all(table(name), { tier: "remote" })) as {
            id: string;
            createdAt: Date;
          }[];
          expect(
            rows.map((row) => row.id),
            `${name} rows`,
          ).toEqual([ids[name]]);
          expect(rows[0]!.createdAt.getTime(), `${name} updated`).not.toBe(0);
        }
      } finally {
        await context.shutdown();
        await server.stop();
      }
    },
    60_000,
  );

  describe("adapter methods", () => {
    let adapter: DBAdapter<BetterAuthOptions>;
    let context: JazzContext;
    let server: LocalJazzServerHandle;

    beforeEach(async () => {
      server = await startLocalJazzServer({
        backendSecret: "backend-secret-for-adapter-methods",
      });

      await deployFixture({
        serverUrl: server.url,
        appId: server.appId,
        adminSecret: server.adminSecret,
        app: fixtureApp,
        permissions: fixturePermissionsFile,
      });

      context = createJazzContext({
        appId: server.appId,
        driver: { type: "memory" },
        serverUrl: server.url,
        backendSecret: server.backendSecret,
      });

      adapter = jazzAdapter({
        db: () => context.asBackend(wasmSchemaExample),
        schema: wasmSchemaExample,
      })({});
    });

    afterEach(async () => {
      await context.shutdown();
      await server.stop();
    });

    it("awaits backend admission lazily and recovers after an unavailable backend", async () => {
      const db = context.asBackend(wasmSchemaExample);
      const supplyDb = vi
        .fn()
        .mockRejectedValueOnce(new Error("Backend admission unavailable"))
        .mockResolvedValue(db);
      const asyncAdapter = jazzAdapter({ db: supplyDb, schema: wasmSchemaExample })({});
      expect(supplyDb).not.toHaveBeenCalled();
      const data = { name: "Async backend", email: "async@example.com", emailVerified: false };
      await expect(asyncAdapter.create({ model: "user", data })).rejects.toThrow(
        "Backend admission unavailable",
      );
      const created = await asyncAdapter.create({ model: "user", data });
      const where = [{ field: "id", value: created.id }];
      expect(await asyncAdapter.findOne({ model: "user", where })).toMatchObject(data);
      await asyncAdapter.update({ model: "user", where, update: { name: "Updated" } });
      expect(await asyncAdapter.findOne({ model: "user", where })).toMatchObject({
        name: "Updated",
      });
      await asyncAdapter.delete({ model: "user", where });
      expect(await asyncAdapter.findOne({ model: "user", where })).toBeNull();
    });

    it("runs a mutation again after a conflict met while reading, a bounded number of times", async () => {
      const db = context.asBackend(wasmSchemaExample);
      const conflict = new PersistedWriteRejectedError(
        "tx" as never,
        "transaction_conflict",
        "Retry the transaction",
      );
      const transact = vi.spyOn(db, "serializableTransaction");
      const retrying = jazzAdapter({ db: () => db, schema: wasmSchemaExample })({});
      const data = { name: "Racer", email: "racer@example.com", emailVerified: false };
      transact.mockRejectedValueOnce(conflict).mockRejectedValueOnce(conflict);
      const created = await retrying.create({ model: "user", data });
      expect(transact).toHaveBeenCalledTimes(3);
      const where = [{ field: "id", value: created.id }];
      expect(await retrying.findOne({ model: "user", where })).toMatchObject(data);

      transact.mockClear().mockRejectedValue(conflict);
      await expect(
        retrying.update({ model: "user", where, update: { name: "Never" } }),
      ).rejects.toBe(conflict);
      expect(transact).toHaveBeenCalledTimes(20);
    });

    it("lets every request racing for one row through", async () => {
      const racing = jazzAdapter({
        db: () => context.asBackend(wasmSchemaExample),
        schema: wasmSchemaExample,
      })({});
      const data = { name: "Racer 0", email: "racers@example.com", emailVerified: false };
      const { id } = await racing.create({ model: "user", data });
      const where = [{ field: "id", value: id }];
      const requests = Array.from({ length: 30 }, (_, i) =>
        racing.update({ model: "user", where, update: { name: `Racer ${i}` } }),
      );
      const failed = (await Promise.allSettled(requests)).filter((r) => r.status === "rejected");
      expect(failed).toEqual([]);
    }, 60_000);

    it("lowers supported result bounds into the Jazz query", async () => {
      const boundedDb = context.asBackend(wasmSchemaExample);
      const allSpy = vi.spyOn(boundedDb, "all");
      const boundedAdapter = jazzAdapter({
        db: () => boundedDb,
        schema: wasmSchemaExample,
      })({});

      await boundedAdapter.findMany({
        model: "user",
        where: [
          {
            field: "email",
            operator: "eq",
            value: "missing@example.com",
            connector: "AND",
          },
        ],
        limit: 2,
        offset: 3,
      });

      expect(allSpy).toHaveBeenCalledTimes(1);
      const query = allSpy.mock.calls[0]![0] as { _build(): string };
      expect(JSON.parse(query._build())).toMatchObject({ limit: 2, offset: 3 });
    });

    it("backend access can insert, read, update, and delete despite deny-all client policies", async () => {
      const alpha = await adapter.create<any>({
        model: "user",
        data: {
          name: "Alpha",
          email: "alpha@example.com",
          emailVerified: false,
          image: null,
        },
      });
      expect(alpha.id).toEqual(expect.any(String));
      expect(alpha.name).toBe("Alpha");
      await expect(
        adapter.findOne<any>({
          model: "user",
          where: [{ field: "id", operator: "eq", value: alpha.id, connector: "AND" }],
        }),
      ).resolves.toMatchObject({
        id: alpha.id,
        email: "alpha@example.com",
        name: "Alpha",
      });

      const beta = await adapter.create<any>({
        model: "user",
        data: {
          name: "Beta",
          email: "beta@example.com",
          emailVerified: false,
          image: null,
        },
      });
      await adapter.create<any>({
        model: "user",
        data: {
          name: "Gamma",
          email: "gamma@example.com",
          emailVerified: true,
          image: null,
        },
      });

      const updated = await adapter.update<any>({
        model: "user",
        where: [{ field: "email", operator: "eq", value: "beta@example.com", connector: "AND" }],
        update: { name: "Beta Prime" },
      });

      expect(updated).toMatchObject({
        id: beta.id,
        name: "Beta Prime",
      });

      await expect(
        adapter.updateMany({
          model: "user",
          where: [{ field: "image", operator: "eq", value: null, connector: "AND" }],
          update: { emailVerified: true },
        }),
      ).resolves.toBe(3);

      await adapter.delete({
        model: "user",
        where: [{ field: "email", operator: "eq", value: "alpha@example.com", connector: "AND" }],
      });

      await expect(
        adapter.findOne<any>({
          model: "user",
          where: [{ field: "id", operator: "eq", value: alpha.id, connector: "AND" }],
        }),
      ).resolves.toBeNull();

      // As Better Auth's SQL adapters read it: every AND clause, and at
      // least one OR clause. No row has the missing email, so none goes.
      await expect(
        adapter.deleteMany({
          model: "user",
          where: [
            { field: "email", operator: "eq", value: "missing@example.com", connector: "AND" },
            { field: "name", operator: "contains", value: "mm", connector: "OR" },
          ],
        }),
      ).resolves.toBe(0);

      // OR clauses alone: a row matching any of them goes.
      await expect(
        adapter.deleteMany({
          model: "user",
          where: [
            { field: "email", operator: "eq", value: "missing@example.com", connector: "OR" },
            { field: "name", operator: "contains", value: "mm", connector: "OR" },
          ],
        }),
      ).resolves.toBe(1);

      const remaining = await adapter.findMany<any>({
        model: "user",
        limit: 100,
        offset: 0,
        sortBy: { field: "id", direction: "asc" },
      });

      expect(remaining.map((row) => row.id)).toEqual([beta.id]);
    });

    it("sorts and pages in the engine: byte order, nulls first ascending, Date equality", async () => {
      const users = [];
      for (const [name, image] of [
        ["charlie", "c.png"],
        ["Zulu", null],
        ["alpha", "a.png"],
        ["Bravo", "b.png"],
      ] as const) {
        users.push(
          await adapter.create<any>({
            model: "user",
            data: { name, email: `${name}@sort.example`, emailVerified: false, image },
          }),
        );
      }
      const ids = users.map((user) => user.id);
      const names = (rows: any[]) => rows.map((row) => row.name);
      const page = (
        sortBy: { field: string; direction: "asc" | "desc" },
        limit?: number,
        offset?: number,
      ) =>
        adapter.findMany<any>({
          model: "user",
          where: [{ field: "id", operator: "in", value: ids, connector: "AND" }],
          sortBy,
          limit,
          offset,
        });

      // Bytewise, uppercase sorts before lowercase (`localeCompare` would give alpha, Bravo, charlie, Zulu).
      expect(names(await page({ field: "name", direction: "asc" }))).toEqual([
        "Bravo",
        "Zulu",
        "alpha",
        "charlie",
      ]);
      expect(names(await page({ field: "name", direction: "asc" }, 2, 1))).toEqual([
        "Zulu",
        "alpha",
      ]);
      expect(names(await page({ field: "name", direction: "desc" }, 2))).toEqual([
        "charlie",
        "alpha",
      ]);
      // NULL sorts first ascending and last descending.
      expect(names(await page({ field: "image", direction: "asc" }, 1))).toEqual(["Zulu"]);
      expect(names(await page({ field: "image", direction: "desc" }, 1, 3))).toEqual(["Zulu"]);

      // A Date compares by instant, not by object identity.
      await expect(
        adapter.findMany<any>({
          model: "user",
          where: [
            { field: "id", operator: "in", value: ids, connector: "AND" },
            {
              field: "createdAt",
              operator: "eq",
              value: new Date(users[2]!.createdAt.getTime()),
              connector: "AND",
            },
          ],
        }),
      ).resolves.toMatchObject([{ id: users[2]!.id }]);
    });

    it("filters starts_with and ends_with, sorts and pages in the engine", async () => {
      for (const name of ["ann-1", "ann-2", "ann-3", "joann-4", "ann-5x"]) {
        await adapter.create<any>({
          model: "user",
          data: { name, email: `${name}@prefix.example`, emailVerified: false, image: null },
        });
      }

      const prefixed = await adapter.findMany<any>({
        model: "user",
        where: [
          { field: "name", operator: "starts_with", value: "ann-", connector: "AND" },
          { field: "email", operator: "ends_with", value: "@prefix.example", connector: "AND" },
        ],
        sortBy: { field: "name", direction: "desc" },
        limit: 2,
        offset: 1,
      });
      expect(prefixed.map((row) => row.name)).toEqual(["ann-3", "ann-2"]);

      await expect(
        adapter.count({
          model: "user",
          where: [{ field: "name", operator: "ends_with", value: "x", connector: "AND" }],
        }),
      ).resolves.toBe(1);

      // OR clauses, with an AND clause, still sorted and paged by the engine.
      const either = await adapter.findMany<any>({
        model: "user",
        where: [
          { field: "email", operator: "ends_with", value: "@prefix.example", connector: "AND" },
          { field: "name", operator: "starts_with", value: "jo", connector: "OR" },
          { field: "name", operator: "ends_with", value: "x", connector: "OR" },
          { field: "name", operator: "eq", value: "ann-1", connector: "OR" },
        ],
        sortBy: { field: "name", direction: "asc" },
        limit: 2,
        offset: 1,
      });
      expect(either.map((row) => row.name)).toEqual(["ann-5x", "joann-4"]);
    });

    it("starts_with/ends_with take LIKE wildcards and backslashes literally", async () => {
      for (const name of ["%admin", "_x", "a_b", "back\\slash", "plain"]) {
        await adapter.create<any>({
          model: "user",
          data: {
            name,
            email: `${name.length}-${Math.random()}@wild.example`,
            emailVerified: false,
            image: null,
          },
        });
      }
      const names = async (operator: "starts_with" | "ends_with", value: string) =>
        (
          await adapter.findMany<any>({
            model: "user",
            where: [{ field: "name", operator, value, connector: "AND" }],
            sortBy: { field: "name", direction: "asc" },
          })
        ).map((row) => row.name);
      expect(await names("starts_with", "%")).toEqual(["%admin"]);
      expect(await names("starts_with", "_")).toEqual(["_x"]);
      expect(await names("ends_with", "_b")).toEqual(["a_b"]);
      expect(await names("starts_with", "back\\")).toEqual(["back\\slash"]);
      expect(await names("starts_with", "PLAIN")).toEqual([]);
      // The empty needle matches every row (as LIKE '%' does for non-null text).
      expect((await names("starts_with", "")).length).toBe(5);
    });

    it("OR clauses with ne and a NULL column, and OR-only deleteMany/updateMany", async () => {
      const withImage = await adapter.create<any>({
        model: "user",
        data: { name: "or-img", email: "or-img@or.example", emailVerified: false, image: "x" },
      });
      const noImage = await adapter.create<any>({
        model: "user",
        data: { name: "or-null", email: "or-null@or.example", emailVerified: false, image: null },
      });
      // SQL adapters: image <> 'y' is NULL (false) for the NULL row. Jazz's
      // ne is NULL-safe (IS NOT), so the NULL row matches too. Pinned as
      // today's behaviour; diverges from Kysely/Drizzle/Prisma.
      const ne = await adapter.findMany<any>({
        model: "user",
        where: [
          { field: "email", operator: "ends_with", value: "@or.example", connector: "AND" },
          { field: "image", operator: "ne", value: "y", connector: "OR" },
          { field: "name", operator: "eq", value: "nobody", connector: "OR" },
        ],
        sortBy: { field: "name", direction: "asc" },
      });
      expect(ne.map((row) => row.id)).toEqual([withImage.id, noImage.id]);

      // A single OR clause alone means that clause.
      await expect(
        adapter.count({
          model: "user",
          where: [{ field: "name", operator: "eq", value: "or-null", connector: "OR" }],
        }),
      ).resolves.toBe(1);

      // updateMany with AND + OR only touches rows matching both parts.
      await expect(
        adapter.updateMany({
          model: "user",
          where: [
            { field: "email", operator: "ends_with", value: "@or.example", connector: "AND" },
            { field: "name", operator: "eq", value: "or-null", connector: "OR" },
            { field: "name", operator: "eq", value: "absent", connector: "OR" },
          ],
          update: { emailVerified: true },
        }),
      ).resolves.toBe(1);
      const after = await adapter.findMany<any>({
        model: "user",
        where: [{ field: "email", operator: "ends_with", value: "@or.example", connector: "AND" }],
        sortBy: { field: "name", direction: "asc" },
      });
      expect(after.map((row) => [row.name, row.emailVerified])).toEqual([
        ["or-img", false],
        ["or-null", true],
      ]);

      // deleteMany: OR clauses that match nothing delete nothing, even with no AND clause.
      await expect(
        adapter.deleteMany({
          model: "user",
          where: [
            { field: "name", operator: "eq", value: "absent-1", connector: "OR" },
            { field: "name", operator: "eq", value: "absent-2", connector: "OR" },
          ],
        }),
      ).resolves.toBe(0);
      await expect(
        adapter.count({
          model: "user",
          where: [
            { field: "email", operator: "ends_with", value: "@or.example", connector: "AND" },
          ],
        }),
      ).resolves.toBe(2);
      void noImage;
    });

    it("refuses where shapes the engine cannot answer with a typed error", async () => {
      await expect(
        adapter.findMany<any>({
          model: "user",
          where: [
            { field: "name", operator: "eq", value: "a", connector: "AND", mode: "insensitive" },
          ],
        }),
      ).rejects.toMatchObject({
        code: "unsupported_better_auth_query",
        message:
          'Reading "better_auth_user" with case-insensitive "eq" on "name" is not supported by the Jazz Better Auth adapter yet',
      });
      await expect(
        adapter.findMany<any>({
          model: "user",
          where: [
            { field: "emailVerified", operator: "starts_with", value: "t", connector: "AND" },
          ],
        }),
      ).rejects.toThrow(UnsupportedBetterAuthQueryError);
    });

    it("supports findMany, count, select, sort, limit, and offset on Jazz ids", async () => {
      const createdUsers = [];
      for (const [name, email] of [
        ["user-2", "two@example.com"],
        ["user-1", "one@example.com"],
        ["user-3", "three@example.com"],
      ] as const) {
        createdUsers.push(
          await adapter.create<any>({
            model: "user",
            data: {
              name,
              email,
              emailVerified: false,
              image: null,
            },
          }),
        );
      }

      const rows = await adapter.findMany<any>({
        model: "user",
        where: [
          {
            field: "id",
            operator: "in",
            value: createdUsers.map((user) => user.id),
            connector: "AND",
          },
        ],
        select: ["id", "email"],
        sortBy: { field: "id", direction: "asc" },
        limit: 2,
        offset: 1,
      });

      expect(rows.map((row) => ({ id: row.id, email: row.email }))).toEqual(
        [...createdUsers]
          .sort((left, right) => left.id.localeCompare(right.id))
          .slice(1, 3)
          .map((row) => ({ id: row.id, email: row.email })),
      );
      for (const row of rows) {
        expect(
          Object.entries(row).every(
            ([key, value]) => ["email", "id"].includes(key) || value === undefined,
          ),
        ).toBe(true);
      }

      await expect(
        adapter.count({
          model: "user",
          where: [
            {
              field: "id",
              operator: "in",
              value: createdUsers.map((user) => user.id),
              connector: "AND",
            },
          ],
        }),
      ).resolves.toBe(3);

      const withoutFirst = await adapter.findMany<any>({
        model: "user",
        where: [
          {
            field: "id",
            operator: "not_in",
            value: [createdUsers[0]!.id],
            connector: "AND",
          },
        ],
        sortBy: { field: "id", direction: "asc" },
      });
      expect(withoutFirst.map((row) => row.id)).toEqual(
        createdUsers
          .slice(1)
          .map((row) => row.id)
          .sort(),
      );

      const withoutOneEmail = await adapter.findMany<any>({
        model: "user",
        where: [
          {
            field: "email",
            operator: "not_in",
            value: [createdUsers[1]!.email],
            connector: "AND",
          },
        ],
        sortBy: { field: "id", direction: "asc" },
      });
      expect(withoutOneEmail.map((row) => row.id)).toEqual(
        [createdUsers[0]!.id, createdUsers[2]!.id].sort(),
      );
    });

    it("consumes at most one matching row and returns the deleted row", async () => {
      const first = await adapter.create({
        model: "verification",
        data: {
          identifier: "shared-credential",
          value: "first",
          expiresAt: new Date(Date.now() + 60_000),
          createdAt: new Date(),
          updatedAt: new Date(),
        },
      });
      const second = await adapter.create({
        model: "verification",
        data: {
          identifier: "shared-credential",
          value: "second",
          expiresAt: new Date(Date.now() + 60_000),
          createdAt: new Date(),
          updatedAt: new Date(),
        },
      });

      const consumed = await adapter.consumeOne<{ id: string; identifier: string }>({
        model: "verification",
        where: [
          {
            field: "identifier",
            operator: "eq",
            value: "shared-credential",
            connector: "AND",
          },
        ],
      });

      expect(consumed).toMatchObject({ identifier: "shared-credential" });
      expect([first.id, second.id]).toContain(consumed?.id);

      await expect(
        adapter.findMany({
          model: "verification",
          where: [
            {
              field: "identifier",
              operator: "eq",
              value: "shared-credential",
              connector: "AND",
            },
          ],
          limit: 10,
        }),
      ).resolves.toHaveLength(1);
    });

    it("applies mapped signed increments and set values while honoring the where guard", async () => {
      const atomicAdapter = jazzAdapter({
        db: () => context.asBackend(wasmSchemaExample),
        schema: wasmSchemaExample,
      })(atomicAdapterOptions);
      const user = await atomicAdapter.create<AtomicUser>({
        model: "user",
        data: {
          name: "Counter",
          email: "counter@example.com",
          emailVerified: false,
          image: null,
          loginCount: 2,
          remainingUses: 1,
          transitionStatus: "open",
        },
      });

      const updated = await atomicAdapter.incrementOne<AtomicUser>({
        model: "user",
        where: [
          { field: "id", operator: "eq", value: user.id, connector: "AND" },
          { field: "remainingUses", operator: "gt", value: 0, connector: "AND" },
        ],
        increment: { loginCount: 3, remainingUses: -1 },
        set: { transitionStatus: "closed" },
      });

      expect(updated).toMatchObject({
        id: user.id,
        loginCount: 5,
        remainingUses: 0,
        transitionStatus: "closed",
      });
      await expect(
        atomicAdapter.incrementOne({
          model: "user",
          where: [
            { field: "id", operator: "eq", value: user.id, connector: "AND" },
            { field: "remainingUses", operator: "gt", value: 0, connector: "AND" },
          ],
          increment: { remainingUses: -1 },
        }),
      ).resolves.toBeNull();
    });

    it("projects custom stored fields through findOne and findMany", async () => {
      const atomicAdapter = jazzAdapter({
        db: () => context.asBackend(wasmSchemaExample),
        schema: wasmSchemaExample,
      })(atomicAdapterOptions);
      const low = await atomicAdapter.create<AtomicUser>({
        model: "user",
        data: {
          name: "mapped-low",
          email: "mapped-low@example.com",
          emailVerified: false,
          image: null,
          loginCount: 2,
          remainingUses: 1,
          transitionStatus: "open",
        },
      });
      const high = await atomicAdapter.create<AtomicUser>({
        model: "user",
        data: {
          name: "mapped-high",
          email: "mapped-high@example.com",
          emailVerified: false,
          image: null,
          loginCount: 8,
          remainingUses: 1,
          transitionStatus: "open",
        },
      });
      await expect(
        atomicAdapter.findOne({
          model: "user",
          where: [{ field: "id", operator: "eq", value: low.id, connector: "AND" }],
          select: ["id", "name", "loginCount"],
        }),
      ).resolves.toMatchObject({
        id: low.id,
        name: "mapped-low",
        loginCount: 2,
      });

      const selected = await atomicAdapter.findMany<any>({
        model: "user",
        where: [
          {
            field: "id",
            operator: "in",
            value: [low.id, high.id],
            connector: "AND",
          },
        ],
        select: ["id", "name", "loginCount"],
      });
      expect(
        selected
          .map(({ id, name, loginCount }) => ({ id, name, loginCount }))
          .sort((left, right) => left.id.localeCompare(right.id)),
      ).toEqual(
        [
          { id: low.id, name: "mapped-low", loginCount: 2 },
          { id: high.id, name: "mapped-high", loginCount: 8 },
        ].sort((left, right) => left.id.localeCompare(right.id)),
      );
    });

    it("sorts custom stored fields descending in supported and fallback findMany paths", async () => {
      const atomicAdapter = jazzAdapter({
        db: () => context.asBackend(wasmSchemaExample),
        schema: wasmSchemaExample,
      })(atomicAdapterOptions);
      const low = await atomicAdapter.create<AtomicUser>({
        model: "user",
        data: {
          name: "mapped-sort-low",
          email: "mapped-sort-low@example.com",
          emailVerified: false,
          image: null,
          loginCount: 2,
          remainingUses: 1,
          transitionStatus: "open",
        },
      });
      const high = await atomicAdapter.create<AtomicUser>({
        model: "user",
        data: {
          name: "mapped-sort-high",
          email: "mapped-sort-high@example.com",
          emailVerified: false,
          image: null,
          loginCount: 8,
          remainingUses: 1,
          transitionStatus: "open",
        },
      });

      const supportedRows = await atomicAdapter.findMany<any>({
        model: "user",
        where: [
          {
            field: "id",
            operator: "in",
            value: [low.id, high.id],
            connector: "AND",
          },
        ],
        select: ["id", "name", "loginCount"],
        sortBy: { field: "loginCount", direction: "desc" },
      });
      expect(supportedRows.map((row) => row.id)).toEqual([high.id, low.id]);

      const fallbackRows = await atomicAdapter.findMany<any>({
        model: "user",
        where: [
          {
            field: "name",
            operator: "starts_with",
            value: "mapped-sort-",
            connector: "AND",
          },
        ],
        select: ["id", "name", "loginCount"],
        sortBy: { field: "loginCount", direction: "desc" },
      });
      expect(fallbackRows.map((row) => row.id)).toEqual([high.id, low.id]);
    });

    it("supports starts_with and ne null", async () => {
      const prefixUser = await adapter.create<any>({
        model: "user",
        data: {
          name: "Alice",
          email: "alice-prefix@example.com",
          emailVerified: false,
          image: null,
        },
      });
      const imageUser = await adapter.create<any>({
        model: "user",
        data: {
          name: "Bob",
          email: "bob-image@example.com",
          emailVerified: false,
          image: "https://example.com/avatar.png",
        },
      });

      const startsWith = await adapter.findMany<any>({
        model: "user",
        where: [{ field: "name", operator: "starts_with", value: "Ali", connector: "AND" }],
        limit: 10,
        offset: 0,
      });
      expect(startsWith.map((row) => row.id)).toEqual([prefixUser.id]);

      const nonNullImage = await adapter.findMany<any>({
        model: "user",
        where: [{ field: "image", operator: "ne", value: null, connector: "AND" }],
        limit: 10,
        offset: 0,
      });
      expect(nonNullImage.map((row) => row.id)).toEqual([imageUser.id]);
    });

    it("supports Better Auth fallback joins", async () => {
      const now = new Date();

      const user = await adapter.create<any>({
        model: "user",
        data: {
          name: "Join User",
          email: "join@example.com",
          emailVerified: true,
          image: null,
        },
      });

      const account = await adapter.create<any>({
        model: "account",
        data: {
          accountId: "github-account",
          providerId: "github",
          userId: user.id,
          accessToken: null,
          refreshToken: null,
          idToken: null,
          accessTokenExpiresAt: null,
          refreshTokenExpiresAt: null,
          scope: "repo",
          password: null,
          createdAt: now,
          updatedAt: now,
        },
      });

      const accounts = await adapter.findMany<any>({
        model: "account",
        where: [{ field: "providerId", operator: "eq", value: "github", connector: "AND" }],
        join: { user: true },
        limit: 10,
        offset: 0,
      });

      expect(accounts).toHaveLength(1);
      expect(accounts[0]).toMatchObject({
        id: account.id,
        providerId: "github",
        user: {
          id: user.id,
          email: "join@example.com",
        },
      });
    });

    it("rejects duplicate inserts on unique columns", async () => {
      await adapter.create({
        model: "user",
        data: {
          name: "Alice",
          email: "alice@example.com",
          emailVerified: false,
          image: null,
        },
      });

      await expect(
        adapter.create({
          model: "user",
          data: {
            name: "Bob",
            email: "alice@example.com",
            emailVerified: false,
            image: null,
          },
        }),
      ).rejects.toThrow();

      await expect(
        adapter.create({
          model: "user",
          data: {
            name: "Carol",
            email: "carol@example.com",
            emailVerified: false,
            image: null,
          },
        }),
      ).resolves.toMatchObject({ email: "carol@example.com" });
    });

    it("enforces Better Auth's mapped composite account identity on create and mutations", async () => {
      const firstUser = await adapter.create<any>({
        model: "user",
        data: {
          name: "First",
          email: "composite-first@example.com",
          emailVerified: false,
          image: null,
        },
      });
      const secondUser = await adapter.create<any>({
        model: "user",
        data: {
          name: "Second",
          email: "composite-second@example.com",
          emailVerified: false,
          image: null,
        },
      });
      const account = (providerId: string, accountId: string, userId: string) => ({
        accountId,
        providerId,
        userId,
        accessToken: null,
        refreshToken: null,
        idToken: null,
        accessTokenExpiresAt: null,
        refreshTokenExpiresAt: null,
        scope: null,
        password: null,
        createdAt: new Date(),
        updatedAt: new Date(),
      });

      const primary = await adapter.create<any>({
        model: "account",
        data: account("provider-a", "same-account", firstUser.id),
      });
      await expect(
        adapter.update({
          model: "account",
          where: [{ field: "id", operator: "eq", value: primary.id, connector: "AND" }],
          update: { accountId: primary.accountId },
        }),
      ).resolves.toMatchObject({ id: primary.id, accountId: primary.accountId });
      await expect(
        adapter.create({
          model: "account",
          data: account("provider-a", "same-account", secondUser.id),
        }),
      ).rejects.toThrow(/providerId, accountId/);
      await expect(
        adapter.create({
          model: "account",
          data: account("provider-b", "same-account", secondUser.id),
        }),
      ).resolves.toMatchObject({ providerId: "provider-b", accountId: "same-account" });

      const movable = await adapter.create<any>({
        model: "account",
        data: account("provider-a", "other-account", secondUser.id),
      });
      await expect(
        adapter.update({
          model: "account",
          where: [{ field: "id", operator: "eq", value: movable.id, connector: "AND" }],
          update: { accountId: primary.accountId },
        }),
      ).rejects.toThrow(/providerId, accountId/);
      await expect(
        adapter.incrementOne({
          model: "account",
          where: [{ field: "id", operator: "eq", value: movable.id, connector: "AND" }],
          increment: {},
          set: { accountId: primary.accountId },
        }),
      ).rejects.toThrow(/providerId, accountId/);

      await adapter.create({ model: "account", data: account("provider-c", "one", firstUser.id) });
      await adapter.create({ model: "account", data: account("provider-c", "two", secondUser.id) });
      await expect(
        adapter.updateMany({
          model: "account",
          where: [{ field: "providerId", operator: "eq", value: "provider-c", connector: "AND" }],
          update: { accountId: "shared" },
        }),
      ).rejects.toThrow(/providerId, accountId/);
    });

    it("allows inserts when unique column value is null or undefined", async () => {
      await adapter.create({
        model: "user",
        data: {
          name: "Alice",
          email: "alice@example.com",
          emailVerified: false,
          image: null,
        },
      });

      const second = await adapter.create({
        model: "user",
        data: {
          name: "Bob",
          email: "bob@example.com",
          emailVerified: false,
          image: null,
        },
      });

      expect(second.email).toBe("bob@example.com");
    });

    it("uses an explicit UUIDv5 as the persisted row id without surfacing it as a column", async () => {
      const presetId = "550e8400-e29b-51d4-a716-4466554400ab";

      const created = await adapter.create<any>({
        model: "user",
        data: {
          id: presetId,
          name: "Preset",
          email: "preset@example.com",
          emailVerified: false,
          image: null,
        },
        forceAllowId: true,
      });

      expect(created.id).toBe(presetId);
      await expect(
        adapter.findOne<any>({
          model: "user",
          where: [{ field: "id", operator: "eq", value: presetId, connector: "AND" }],
        }),
      ).resolves.toMatchObject({
        id: presetId,
        email: "preset@example.com",
        name: "Preset",
      });

      await expect(
        adapter.create({
          model: "user",
          data: {
            id: presetId,
            name: "Replacement",
            email: "replacement@example.com",
            emailVerified: false,
            image: null,
          },
          forceAllowId: true,
        }),
      ).rejects.toThrow(/row .* already exists/);
      await expect(
        adapter.findOne<any>({
          model: "user",
          where: [{ field: "id", operator: "eq", value: presetId, connector: "AND" }],
        }),
      ).resolves.toMatchObject({ name: "Preset", email: "preset@example.com" });

      const updated = await adapter.update<any>({
        model: "user",
        where: [{ field: "id", operator: "eq", value: presetId, connector: "AND" }],
        update: { id: presetId, name: "Preset Renamed" },
      });

      expect(updated).toMatchObject({ id: presetId, name: "Preset Renamed" });

      const changed = await adapter.updateMany({
        model: "user",
        where: [{ field: "id", operator: "eq", value: presetId, connector: "AND" }],
        update: { id: presetId, name: "Preset Renamed Again" },
      });

      expect(changed).toBe(1);
    });

    it("accepts app-like schema sources", async () => {
      const authSchema = { wasmSchema: wasmSchemaExample };
      const appAdapter = jazzAdapter({
        db: () => context.asBackend(authSchema),
        schema: authSchema,
      })({});

      const created = await appAdapter.create({
        model: "user",
        data: {
          name: "Schema App User",
          email: "schema-app@example.com",
          emailVerified: false,
          image: null,
        },
      });

      expect(created.id).toEqual(expect.any(String));
      await expect(
        appAdapter.findOne({
          model: "user",
          where: [{ field: "id", operator: "eq", value: created.id, connector: "AND" }],
        }),
      ).resolves.toMatchObject({
        id: created.id,
        email: "schema-app@example.com",
      });
    });

    it("creates schema-better-auth/schema.ts for Better Auth CLI generation", async () => {
      const generated = await (adapter as any).createSchema({
        tables: {
          user: {
            modelName: "user",
            fields: {
              name: {
                type: "string",
                required: true,
              },
            },
          },
        },
      });

      expect(generated).toMatchObject({
        path: "./schema-better-auth/schema.ts",
        overwrite: true,
      });
      expect(generated.code).toContain("export const tables = {");
      expect(generated.code).toContain("better_auth_user: s.table(");
      expect(generated.code).toContain("name: s.string(),");
      // No client may read or write the table.
      expect(generated.code).toContain(
        "better_auth_user: { read: false, insert: false, update: false, delete: false },",
      );
    });
  });

  /**
   * These adapter's calls are taken logging Better Auth's queries
   */
  describe("common user flows", async () => {
    let adapter: DBAdapter<BetterAuthOptions>;
    let context: JazzContext;
    let server: LocalJazzServerHandle;

    beforeEach(async () => {
      server = await startLocalJazzServer({
        backendSecret: "backend-secret-for-common-user-flows",
      });

      await deployFixture({
        serverUrl: server.url,
        appId: server.appId,
        adminSecret: server.adminSecret,
        app: fixtureApp,
        permissions: fixturePermissionsFile,
      });

      context = createJazzContext({
        appId: server.appId,
        driver: { type: "memory" },
        serverUrl: server.url,
        backendSecret: server.backendSecret,
      });

      adapter = jazzAdapter({
        db: () => context.asBackend(wasmSchemaExample),
        schema: wasmSchemaExample,
      })({});
    });

    afterEach(async () => {
      await context.shutdown();
      await server.stop();
    });

    test("Email and Password: signup + signin + logout", async () => {
      // Signup process
      const existingUser = await adapter.findOne({
        model: "user",
        where: [
          {
            operator: "eq",
            connector: "AND",
            field: "email",
            value: "test@test.com",
          },
        ],
        select: undefined,
      });
      expect(existingUser).toBeNull();

      const user = await adapter.create({
        model: "user",
        data: {
          name: "test",
          email: "test@test.com",
          emailVerified: false,
          createdAt: new Date(),
          updatedAt: new Date(),
        },
      });

      expect(user.id).toBeDefined();

      const account = await adapter.create({
        model: "account",
        data: {
          userId: user.id,
          providerId: "credential",
          accountId: user.id,
          password: "test:test",
          createdAt: new Date(),
          updatedAt: new Date(),
        },
      });

      expect(account.id).toBeDefined();

      const session = await adapter.create({
        model: "session",
        data: {
          expiresAt: new Date(Date.now() + 1000 * 60 * 60 * 24 * 7),
          token: "Gij57x0dpEkZAtwtAsXjXxgsWOBor5SH",
          createdAt: new Date(),
          updatedAt: new Date(),
          ipAddress: "",
          userAgent:
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/139.0.0.0 Safari/537.36",
          userId: user.id,
        },
      });

      expect(session.id).toBeDefined();

      // Get session
      const getSession = await adapter.findOne<{ userId: string }>({
        model: "session",
        where: [
          {
            operator: "eq",
            connector: "AND",
            field: "token",
            value: "Gij57x0dpEkZAtwtAsXjXxgsWOBor5SH",
          },
        ],
        select: undefined,
      });

      expect(getSession).toEqual(session);

      const getSessionUser = await adapter.findOne({
        model: "user",
        where: [
          {
            operator: "eq",
            connector: "AND",
            field: "id",
            value: getSession!.userId,
          },
        ],
        select: undefined,
      });

      expect(getSessionUser).toEqual(user);

      // Logout
      await adapter.delete({
        model: "session",
        where: [
          {
            operator: "eq",
            connector: "AND",
            field: "token",
            value: "Gij57x0dpEkZAtwtAsXjXxgsWOBor5SH",
          },
        ],
      });

      const postLogoutSession = await adapter.findOne<{ userId: string }>({
        model: "session",
        where: [
          {
            operator: "eq",
            connector: "AND",
            field: "token",
            value: "Gij57x0dpEkZAtwtAsXjXxgsWOBor5SH",
          },
        ],
        select: undefined,
      });

      expect(postLogoutSession).toBeNull();

      // SignIn process
      const signInUser = await adapter.findOne<{ id: string }>({
        model: "user",
        where: [
          {
            operator: "eq",
            connector: "AND",
            field: "email",
            value: "test@test.com",
          },
        ],
        select: undefined,
      });

      expect(signInUser).not.toBeNull();

      const signInAccounts = await adapter.findMany({
        model: "account",
        where: [
          {
            operator: "eq",
            connector: "AND",
            field: "userId",
            value: signInUser!.id,
          },
        ],
        limit: 100,
        sortBy: undefined,
        offset: undefined,
      });

      expect(signInAccounts.length).toBe(1);

      await adapter.create({
        model: "session",
        data: {
          ipAddress: "",
          userAgent:
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/139.0.0.0 Safari/537.36",
          expiresAt: new Date(Date.now() + 1000 * 60 * 60 * 24 * 7),
          userId: signInUser!.id,
          token: "s2JKPEV2eN0sio9JzvtlDwddHYcZjptW",
          createdAt: new Date(),
          updatedAt: new Date(),
        },
      });
    });

    test("Social Authentication: signup + signin", async () => {
      // Verification creation before leaving to Social Provider
      await adapter.create({
        model: "verification",
        data: {
          createdAt: new Date(),
          updatedAt: new Date(),
          value:
            '{"callbackURL":"http://localhost:3000","codeVerifier":"oNjY8cSPUXUc4mU_8-wNQ1IiZGV2UzKCxjjJpPx-O3nxetLyHlViXsDLzPh_5jdgizq77mzZpnR_fTnQ52hRvBWgYA1J0Z6qrMpn-GQ0S9fgJgjmnWpwClEiKKVd2e2-","expiresAt":1755607745884}',
          identifier: "Hsj2TincfRy5e96ReAwVfrkgJUa4CAcg",
          expiresAt: new Date(Date.now() + 1000 * 60 * 60 * 24 * 7),
        },
      });

      // Once back
      const verifications = await adapter.findMany<{ id: string }>({
        model: "verification",
        where: [
          {
            operator: "eq",
            connector: "AND",
            field: "identifier",
            value: "Hsj2TincfRy5e96ReAwVfrkgJUa4CAcg",
          },
        ],
        limit: 1,
        sortBy: { field: "createdAt", direction: "desc" },
        offset: undefined,
      });

      expect(verifications.length).toBe(1);

      await adapter.delete({
        model: "verification",
        where: [
          {
            operator: "eq",
            connector: "AND",
            field: "id",
            value: verifications[0]!.id,
          },
        ],
      });

      const accounts = await adapter.findMany({
        model: "account",
        where: [
          {
            operator: "eq",
            connector: "AND",
            field: "accountId",
            value: "account000",
          },
        ],
        limit: 100,
        sortBy: undefined,
        offset: undefined,
      });

      expect(accounts.length).toBe(0);

      const userWithSSOEmail = await adapter.findOne({
        model: "user",
        where: [
          {
            operator: "eq",
            connector: "AND",
            field: "email",
            value: "test@test.com",
          },
        ],
        select: undefined,
      });

      expect(userWithSSOEmail).toBeNull();

      const user = await adapter.create({
        model: "user",
        data: {
          name: "test",
          email: "test@test.com",
          emailVerified: false,
          createdAt: new Date(),
          updatedAt: new Date(),
        },
      });

      const account = await adapter.create({
        model: "account",
        data: {
          userId: user.id,
          providerId: "github",
          accountId: "account000",
          accessToken: "xyz",
          refreshToken: undefined,
          idToken: undefined,
          accessTokenExpiresAt: undefined,
          refreshTokenExpiresAt: undefined,
          scope: "read:user,user:email",
          createdAt: new Date(),
          updatedAt: new Date(),
        },
      });

      expect(account.id).toBeDefined();

      // Verification creation before leaving to Social Provider
      await adapter.create({
        model: "verification",
        data: {
          createdAt: new Date(),
          updatedAt: new Date(),
          value:
            '{"callbackURL":"http://localhost:3000","codeVerifier":"oNjY8cSPUXUc4mU_8-wNQ1IiZGV2UzKCxjjJpPx-O3nxetLyHlViXsDLzPh_5jdgizq77mzZpnR_fTnQ52hRvBWgYA1J0Z6qrMpn-GQ0S9fgJgjmnWpwClEiKKVd2e2-","expiresAt":1755607745884}',
          identifier: "identifier002",
          expiresAt: new Date(Date.now() + 1000 * 60 * 60 * 24 * 7),
        },
      });

      // Once back
      const verificationsSignIn = await adapter.findMany<{ id: string }>({
        model: "verification",
        where: [
          {
            operator: "eq",
            connector: "AND",
            field: "identifier",
            value: "identifier002",
          },
        ],
        limit: 1,
        sortBy: { field: "createdAt", direction: "desc" },
        offset: undefined,
      });

      expect(verificationsSignIn.length).toBe(1);

      await adapter.delete({
        model: "verification",
        where: [
          {
            operator: "eq",
            connector: "AND",
            field: "id",
            value: verificationsSignIn[0]!.id,
          },
        ],
      });

      const accountsSignIn = await adapter.findMany({
        model: "account",
        where: [
          {
            operator: "eq",
            connector: "AND",
            field: "accountId",
            value: "account000",
          },
        ],
        limit: 100,
        sortBy: undefined,
        offset: undefined,
      });

      expect(accountsSignIn.length).toBe(1);
    });
  });

  describe("better-auth usage", () => {
    let context: JazzContext;
    let auth: ReturnType<typeof betterAuth>;
    let server: LocalJazzServerHandle;

    beforeEach(async () => {
      server = await startLocalJazzServer({
        backendSecret: "backend-secret-for-better-auth-usage",
      });

      await deployFixture({
        serverUrl: server.url,
        appId: server.appId,
        adminSecret: server.adminSecret,
        app: fixtureApp,
        permissions: fixturePermissionsFile,
      });

      context = createJazzContext({
        appId: server.appId,
        driver: { type: "memory" },
        serverUrl: server.url,
        backendSecret: server.backendSecret,
      });

      // @ts-expect-error - better-auth + plugins
      auth = betterAuth({
        baseURL: "http://localhost:3000",
        database: jazzAdapter({
          db: () => context.asBackend(wasmSchemaExample),
          schema: wasmSchemaExample,
        }),
        emailAndPassword: {
          enabled: true,
        },
      });
    });

    afterEach(async () => {
      await context.shutdown();
      await server.stop();
    });

    test("Email and Password: signup + signin + logout", async () => {
      const signUpResponse = await auth.api.signUpEmail({
        body: {
          name: "test",
          email: "test@test.com",
          password: "Password123!",
        },
      });

      expect(signUpResponse.user).toEqual({
        id: expect.any(String),
        name: "test",
        email: "test@test.com",
        emailVerified: false,
        image: null,
        createdAt: expect.any(Date),
        updatedAt: expect.any(Date),
      });

      const signInResponse = await auth.api.signInEmail({
        body: {
          email: "test@test.com",
          password: "Password123!",
        },
      });

      expect(signInResponse.user).toEqual({
        id: expect.any(String),
        name: "test",
        email: "test@test.com",
        emailVerified: false,
        image: null,
        createdAt: expect.any(Date),
        updatedAt: expect.any(Date),
      });
    });

    test(
      "issues verified JWTs and rejects signed-out and expired sessions",
      { timeout: 10_000 },
      async () => {
        const sessionAuth = betterAuth({
          ...auth.options,
          secret: "better-auth-upgrade-test-secret-32-characters",
          session: { expiresIn: 60 },
          plugins: [bearer(), jwt({ jwks: { keyPairConfig: { alg: "ES256" } } })],
        });
        const body = {
          name: "Session user",
          email: "session@example.com",
          password: "Password123!",
        };
        const signUp = await sessionAuth.api.signUpEmail({ body, returnHeaders: true });
        const headers = new Headers({
          origin: "http://localhost:3000",
          cookie: signUp.headers
            .getSetCookie()
            .map((cookie) => cookie.split(";")[0])
            .join("; "),
        });
        expect(await sessionAuth.api.getSession({ headers })).toMatchObject({
          user: { id: signUp.response.user.id },
        });
        const { token } = await sessionAuth.api.getToken({ headers });
        const jwks = await sessionAuth.api.getJwks();
        const { payload } = await jwtVerify(token, createLocalJWKSet(jwks), {
          issuer: "http://localhost:3000",
        });
        expect(payload.sub).toBe(signUp.response.user.id);

        await sessionAuth.api.signOut({ headers });
        await expect(sessionAuth.api.getSession({ headers })).resolves.toBeNull();
        await expect(sessionAuth.api.getToken({ headers })).rejects.toThrow();

        const expiringAuth = betterAuth({ ...sessionAuth.options, session: { expiresIn: 1 } });
        const signIn = await expiringAuth.api.signInEmail({ body, returnHeaders: true });
        headers.set(
          "cookie",
          signIn.headers
            .getSetCookie()
            .map((cookie) => cookie.split(";")[0])
            .join("; "),
        );
        expect(await sessionAuth.api.getSession({ headers })).toMatchObject({
          user: { id: signUp.response.user.id },
        });
        await new Promise((resolve) => setTimeout(resolve, 1_100));
        await expect(sessionAuth.api.getSession({ headers })).resolves.toBeNull();
        await expect(sessionAuth.api.getToken({ headers })).rejects.toThrow();
      },
    );
  });

  describe("better-auth usage with local Jazz server + memory driver", () => {
    let context: JazzContext;
    let auth: ReturnType<typeof betterAuth>;
    let server: LocalJazzServerHandle;

    beforeEach(async () => {
      server = await startLocalJazzServer({
        backendSecret: "backend-secret-for-integration-tests",
      });

      await deployFixture({
        serverUrl: server.url,
        appId: server.appId,
        adminSecret: server.adminSecret,
        app: fixtureApp,
        permissions: fixturePermissionsFile,
      });

      context = createJazzContext({
        appId: server.appId,
        driver: { type: "memory" },
        serverUrl: server.url,
        backendSecret: server.backendSecret,
      });

      // @ts-expect-error - better-auth + plugins
      auth = betterAuth({
        baseURL: "http://localhost:3000",
        database: jazzAdapter({
          db: () => context.asBackend(wasmSchemaExample),
          schema: wasmSchemaExample,
        }),
        emailAndPassword: {
          enabled: true,
        },
      });
    });

    afterEach(async () => {
      await context.shutdown();
      await server.stop();
    });

    test("creates and reads records through the adapter", async () => {
      const adapter = jazzAdapter({
        db: () => context.asBackend(wasmSchemaExample),
        schema: wasmSchemaExample,
      })({});

      const user = await adapter.create({
        model: "user",
        data: {
          name: "memory-user",
          email: "memory-user@test.com",
          emailVerified: false,
          createdAt: new Date(),
          updatedAt: new Date(),
        },
      });

      expect(user.id).toEqual(expect.any(String));

      await expect(
        adapter.findOne({
          model: "user",
          where: [
            { field: "email", operator: "eq", value: "memory-user@test.com", connector: "AND" },
          ],
        }),
      ).resolves.toMatchObject({
        id: user.id,
        name: "memory-user",
        email: "memory-user@test.com",
      });
    });

    test("creates and reads records through the sync server", async () => {
      await deployFixture({
        serverUrl: server.url,
        appId: server.appId,
        adminSecret: server.adminSecret,
        app: fixtureApp,
        permissions: fixturePermissionsFile,
      });

      const ctx1 = createJazzContext({
        appId: server.appId,
        driver: { type: "memory" },
        serverUrl: server.url,
        backendSecret: server.backendSecret,
      });
      const ctx2 = createJazzContext({
        appId: server.appId,
        driver: { type: "memory" },
        serverUrl: server.url,
        backendSecret: server.backendSecret,
      });

      try {
        const adapter1 = jazzAdapter({
          db: () => ctx1.asBackend(wasmSchemaExample),
          schema: wasmSchemaExample,
        })({});

        const user = await adapter1.create({
          model: "user",
          data: {
            name: "memory-user",
            email: "memory-user@test.com",
            emailVerified: false,
            createdAt: new Date(),
            updatedAt: new Date(),
          },
        });

        expect(user.id).toEqual(expect.any(String));

        const adapter2 = jazzAdapter({
          db: () => ctx2.asBackend(wasmSchemaExample),
          schema: wasmSchemaExample,
        })({});

        await vi.waitFor(
          async () => {
            await expect(
              adapter2.findOne({
                model: "user",
                where: [
                  {
                    field: "email",
                    operator: "eq",
                    value: "memory-user@test.com",
                    connector: "AND",
                  },
                ],
              }),
            ).resolves.toMatchObject({
              id: user.id,
              name: "memory-user",
              email: "memory-user@test.com",
            });
          },
          { timeout: 15_000 },
        );
      } finally {
        await ctx1.shutdown();
        await ctx2.shutdown();
      }
    });

    test(
      "admits exactly one concurrent composite account identity across two backends",
      { timeout: 30_000 },
      async () => {
        await deployFixture({
          serverUrl: server.url,
          appId: server.appId,
          adminSecret: server.adminSecret,
          app: fixtureApp,
          permissions: fixturePermissionsFile,
        });
        const ctx1 = createJazzContext({
          appId: server.appId,
          driver: { type: "memory" },
          serverUrl: server.url,
          backendSecret: server.backendSecret,
        });
        const ctx2 = createJazzContext({
          appId: server.appId,
          driver: { type: "memory" },
          serverUrl: server.url,
          backendSecret: server.backendSecret,
        });
        try {
          const adapter1 = jazzAdapter({
            db: () => ctx1.asBackend(wasmSchemaExample),
            schema: wasmSchemaExample,
          })({});
          const adapter2 = jazzAdapter({
            db: () => ctx2.asBackend(wasmSchemaExample),
            schema: wasmSchemaExample,
          })({});
          const user = await adapter1.create<any>({
            model: "user",
            data: {
              name: "Race",
              email: "composite-race@example.com",
              emailVerified: false,
              image: null,
            },
          });
          await vi.waitFor(
            () =>
              expect(
                adapter2.findOne({
                  model: "user",
                  where: [{ field: "id", operator: "eq", value: user.id, connector: "AND" }],
                }),
              ).resolves.toMatchObject({ id: user.id }),
            { timeout: 15_000 },
          );
          const account = {
            accountId: "same-account",
            providerId: "test",
            userId: user.id,
            accessToken: null,
            refreshToken: null,
            idToken: null,
            accessTokenExpiresAt: null,
            refreshTokenExpiresAt: null,
            scope: null,
            password: null,
            createdAt: new Date(),
            updatedAt: new Date(),
          };
          const results = await Promise.allSettled([
            adapter1.create({ model: "account", data: account }),
            adapter2.create({ model: "account", data: account }),
          ]);
          expect(results.filter((result) => result.status === "fulfilled")).toHaveLength(1);
          expect(results.filter((result) => result.status === "rejected")).toHaveLength(1);

          const sharedId = "550e8400-e29b-51d4-a716-4466554400ac";
          const idResults = await Promise.allSettled([
            adapter1.create({
              model: "user",
              data: {
                id: sharedId,
                name: "ID race one",
                email: "id-race-one@example.com",
                emailVerified: false,
                image: null,
              },
              forceAllowId: true,
            }),
            adapter2.create({
              model: "user",
              data: {
                id: sharedId,
                name: "ID race two",
                email: "id-race-two@example.com",
                emailVerified: false,
                image: null,
              },
              forceAllowId: true,
            }),
          ]);
          expect(idResults.filter((result) => result.status === "fulfilled")).toHaveLength(1);
          expect(idResults.filter((result) => result.status === "rejected")).toHaveLength(1);
        } finally {
          await ctx1.shutdown();
          await ctx2.shutdown();
        }
      },
    );

    test(
      "allows exactly one consumeOne winner across concurrent clients",
      { timeout: 30_000 },
      async () => {
        const ctx1 = createJazzContext({
          appId: server.appId,
          driver: { type: "memory" },
          serverUrl: server.url,
          backendSecret: server.backendSecret,
        });
        const ctx2 = createJazzContext({
          appId: server.appId,
          driver: { type: "memory" },
          serverUrl: server.url,
          backendSecret: server.backendSecret,
        });

        try {
          const adapter1 = jazzAdapter({
            db: () => ctx1.asBackend(wasmSchemaExample),
            schema: wasmSchemaExample,
          })({});
          const adapter2 = jazzAdapter({
            db: () => ctx2.asBackend(wasmSchemaExample),
            schema: wasmSchemaExample,
          })({});
          const verification = await adapter1.create({
            model: "verification",
            data: {
              identifier: "consume-race",
              value: "single-use",
              expiresAt: new Date(Date.now() + 60_000),
              createdAt: new Date(),
              updatedAt: new Date(),
            },
          });

          await vi.waitFor(
            async () => {
              await expect(
                adapter2.findOne({
                  model: "verification",
                  where: [
                    {
                      field: "id",
                      operator: "eq",
                      value: verification.id,
                      connector: "AND",
                    },
                  ],
                }),
              ).resolves.toMatchObject({ id: verification.id });
            },
            { timeout: 15_000 },
          );

          const results = await Promise.all(
            Array.from({ length: 8 }, (_, index) =>
              (index % 2 === 0 ? adapter1 : adapter2).consumeOne<{ id: string }>({
                model: "verification",
                where: [
                  {
                    field: "id",
                    operator: "eq",
                    value: verification.id,
                    connector: "AND",
                  },
                ],
              }),
            ),
          );

          expect(results.filter((result) => result !== null)).toEqual([verification]);
          await expect(
            adapter1.findOne({
              model: "verification",
              where: [
                {
                  field: "id",
                  operator: "eq",
                  value: verification.id,
                  connector: "AND",
                },
              ],
            }),
          ).resolves.toBeNull();
        } finally {
          await ctx1.shutdown();
          await ctx2.shutdown();
        }
      },
    );

    test(
      "retries concurrent increments and preserves a guarded one-winner transition",
      { timeout: 30_000 },
      async () => {
        const ctx1 = createJazzContext({
          appId: server.appId,
          driver: { type: "memory" },
          serverUrl: server.url,
          backendSecret: server.backendSecret,
        });
        const ctx2 = createJazzContext({
          appId: server.appId,
          driver: { type: "memory" },
          serverUrl: server.url,
          backendSecret: server.backendSecret,
        });

        try {
          const adapter1 = jazzAdapter({
            db: () => ctx1.asBackend(wasmSchemaExample),
            schema: wasmSchemaExample,
          })(atomicAdapterOptions);
          const adapter2 = jazzAdapter({
            db: () => ctx2.asBackend(wasmSchemaExample),
            schema: wasmSchemaExample,
          })(atomicAdapterOptions);
          const user = await adapter1.create<AtomicUser>({
            model: "user",
            data: {
              name: "Concurrent counter",
              email: "concurrent-counter@example.com",
              emailVerified: false,
              image: null,
              loginCount: 0,
              remainingUses: 1,
              transitionStatus: "open",
            },
          });

          await vi.waitFor(
            async () => {
              await expect(
                adapter2.findOne({
                  model: "user",
                  where: [{ field: "id", operator: "eq", value: user.id, connector: "AND" }],
                }),
              ).resolves.toMatchObject({ id: user.id, loginCount: 0 });
            },
            { timeout: 15_000 },
          );

          const increments = await Promise.all(
            Array.from({ length: 8 }, (_, index) =>
              (index % 2 === 0 ? adapter1 : adapter2).incrementOne<AtomicUser>({
                model: "user",
                where: [{ field: "id", operator: "eq", value: user.id, connector: "AND" }],
                increment: { loginCount: 1 },
              }),
            ),
          );
          expect(increments).not.toContain(null);

          const guarded = await Promise.all(
            Array.from({ length: 8 }, (_, index) =>
              (index % 2 === 0 ? adapter1 : adapter2).incrementOne<AtomicUser>({
                model: "user",
                where: [
                  { field: "id", operator: "eq", value: user.id, connector: "AND" },
                  { field: "remainingUses", operator: "gt", value: 0, connector: "AND" },
                ],
                increment: { remainingUses: -1 },
                set: { transitionStatus: "claimed" },
              }),
            ),
          );
          expect(guarded.filter((result) => result !== null)).toHaveLength(1);

          await expect(
            adapter1.findOne<AtomicUser>({
              model: "user",
              where: [{ field: "id", operator: "eq", value: user.id, connector: "AND" }],
            }),
          ).resolves.toMatchObject({
            id: user.id,
            loginCount: 8,
            remainingUses: 0,
            transitionStatus: "claimed",
          });
        } finally {
          await ctx1.shutdown();
          await ctx2.shutdown();
        }
      },
    );

    test("supports email/password sign up and sign in", { timeout: 10_000 }, async () => {
      const signUpResponse = await auth.api.signUpEmail({
        body: {
          name: "memory-test",
          email: "memory-test@test.com",
          password: "Password123!",
        },
      });

      expect(signUpResponse.user).toEqual({
        id: expect.any(String),
        name: "memory-test",
        email: "memory-test@test.com",
        emailVerified: false,
        image: null,
        createdAt: expect.any(Date),
        updatedAt: expect.any(Date),
      });

      const signInResponse = await auth.api.signInEmail({
        body: {
          email: "memory-test@test.com",
          password: "Password123!",
        },
      });

      expect(signInResponse.user).toEqual({
        id: signUpResponse.user.id,
        name: "memory-test",
        email: "memory-test@test.com",
        emailVerified: false,
        image: null,
        createdAt: expect.any(Date),
        updatedAt: expect.any(Date),
      });
    });

    test("rejects duplicate emails with the sync server", async () => {
      const adapter = jazzAdapter({
        db: () => context.asBackend(wasmSchemaExample),
        schema: wasmSchemaExample,
      })({});

      await adapter.create({
        model: "user",
        data: {
          name: "alice",
          email: "alice-sync@test.com",
          emailVerified: false,
          createdAt: new Date(),
          updatedAt: new Date(),
        },
      });

      await expect(
        adapter.create({
          model: "user",
          data: {
            name: "bob",
            email: "alice-sync@test.com",
            emailVerified: false,
            createdAt: new Date(),
            updatedAt: new Date(),
          },
        }),
      ).rejects.toThrow();

      await expect(
        adapter.findMany({
          model: "user",
          where: [
            {
              field: "email",
              operator: "eq",
              value: "alice-sync@test.com",
              connector: "AND",
            },
          ],
          limit: 10,
          offset: 0,
        }),
      ).resolves.toHaveLength(1);
    });

    test.fails("rejects duplicate emails after a restart before local sync catches up", async () => {
      const firstAdapter = jazzAdapter({
        db: () => context.db(wasmSchemaExample),
        schema: wasmSchemaExample,
      })({});

      await firstAdapter.create({
        model: "user",
        data: {
          name: "alice",
          email: "restart-race@test.com",
          emailVerified: false,
          createdAt: new Date(),
          updatedAt: new Date(),
        },
      });

      await context.shutdown();

      context = createJazzContext({
        appId: server.appId,
        driver: { type: "memory" },
        serverUrl: server.url,
      });

      const restartedAdapter = jazzAdapter({
        db: () => context.db(wasmSchemaExample),
        schema: wasmSchemaExample,
      })({});

      await expect(
        restartedAdapter.findMany({
          model: "user",
          where: [
            {
              field: "email",
              operator: "eq",
              value: "restart-race@test.com",
              connector: "AND",
            },
          ],
          limit: 10,
          offset: 0,
        }),
      ).resolves.toHaveLength(0);

      await expect(
        restartedAdapter.create({
          model: "user",
          data: {
            name: "bob",
            email: "restart-race@test.com",
            emailVerified: false,
            createdAt: new Date(),
            updatedAt: new Date(),
          },
        }),
      ).rejects.toThrow();
    });
  });
});
