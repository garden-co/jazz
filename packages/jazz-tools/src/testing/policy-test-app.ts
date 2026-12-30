import { installNodeEngine } from "../backend/node-native.js";
import { createJazzContext, type JazzContext } from "../backend/create-jazz-context.js";
import { Db } from "../runtime/db.js";
import { nativeCoreErrorCode } from "../runtime/native-runtime/native-error-code.js";
import { localFirstAccountId } from "../accounts/local-first.js";
import { createHash } from "node:crypto";
import { mintLocalFirstTokenFromSeed } from "../runtime/local-first-token.js";
import { localFirstSessionFromToken } from "../backend/request-auth.js";
import { ANONYMOUS_JWT_ISSUER, LOCAL_FIRST_JWT_ISSUER } from "../runtime/client-session.js";
import type { Session } from "../runtime/context.js";
import type { WasmSchema } from "../drivers/types.js";
import { loadTestPermissions, type TestPermissionsFile } from "./test-app.js";
import { deploy as deployApp } from "../dev/catalogue.js";
import { startLocalJazzServer, type LocalJazzServerHandle } from "../dev/dev-server.js";

// Node's engine, by direct reference (see node-native.ts).
installNodeEngine();

type PolicyTestAppSchema = { wasmSchema: WasmSchema };
export type PolicyTestAppOptions = {
  /** Override only the client credential; the local authority keeps its configured secret. */
  clientBackendSecret?: string | null;
  /**
   * The test clients' slow-query threshold, as `slowQueryThresholdMs` on a
   * client (default 50; `0` turns the slow-query log off, so a suite whose
   * policies make slow queries prints no reports).
   */
  slowQueryThresholdMs?: number;
};
/**
 * Session accepted by {@link PolicyTestApp.as}.
 *
 * `issuer` may be omitted for `authMode: "device-account"`: the test app then
 * acts as a real device-account guest. It derives a device-account key from
 * `user_id` and uses that key's verified subject and founding account (see
 * {@link PolicyTestApp.sessionFor}). A guest has no custom claims or
 * `account_id`. An explicit external issuer keeps the
 * trusted `forSession` semantics: the session is that issuer's principal
 * acting for `account_id`, whatever `authMode` says.
 */
export type PolicyTestSession =
  | Session
  | (Omit<Session, "issuer" | "authMode"> & {
      authMode: "device-account";
      issuer?: undefined;
    });
type ExpectLike = (value: unknown) => {
  not: {
    toThrow(expected?: unknown): void;
  };
  toThrow(expected?: unknown): void;
  rejects: {
    toThrow(expected?: unknown): Promise<void>;
  };
};
type TestDbMethodCallback = (db: Db) => unknown;
type PendingWrite = {
  wait(options: { tier: "global" }): Promise<unknown>;
};
type SeedWrite<T> = {
  readonly value: T;
  wait(options: { tier: "local" | "global" }): Promise<T>;
};

/** @internal */
export async function settlePolicySeed<T>(write: SeedWrite<T>): Promise<T> {
  if (typeof (write as { wait?: unknown } | null | undefined)?.wait !== "function") {
    throw new TypeError(
      "PolicyTestApp.seed: the callback must return the write result itself " +
        "(for example `(db) => db.insert(table, data)`), not its `.value`.",
    );
  }
  return write.wait({ tier: "local" });
}

/** @internal */
export async function settlePolicySeedForSessionReads<T>(write: SeedWrite<T>): Promise<T> {
  await settlePolicySeed(write);
  return write.wait({ tier: "global" });
}

/**
 * Db used for testing permissions.
 * Supports all {@link Db} operations plus helpers for client-local write
 * staging and serving-authority rejection. A rejected write briefly exists as
 * an optimistic local batch, but is not persisted by the server.
 */
export type TestDb = Db & {
  /**
   * Assert that the callback does not throw while staging its write locally.
   * Write operations performed inside the callback are not persisted. It may
   * run twice, when it updates a seeded row this session hasn't read.
   */
  expectAllowed(callback: TestDbMethodCallback): void;

  /**
   * Assert that a write is rejected by the serving authority.
   *
   * Client writes are admitted optimistically, so this checks Core's write
   * outcome rather than expecting synchronous local permission enforcement.
   */
  expectDenied(callback: (db: Db) => PendingWrite): Promise<void>;
};

/**
 * `forSession` is a trusted test-only backend entry point. Non-anonymous
 * policy actors receive a stable synthetic account so rejected writes reach
 * the policy gate instead of the durable-author precondition.
 */
function policyTestAccountId(session: Session): string {
  return localFirstAccountId(
    "jazz-runtime-test-account-fixtures",
    JSON.stringify([session.issuer, session.user_id]),
  );
}

// Self-signed local-first proofs are accepted for at most one hour.
const LOCAL_FIRST_TOKEN_TTL_SECONDS = 3600;

/**
 * Build the session a real local-first client presents to a backend: a
 * self-signed local-first token for a key derived from `user_id`, verified and
 * bound to the registry's founding account exactly as `jazz.sessionFor()` does.
 * The native runtime then admits it through the same proof check, so no
 * reserved-issuer check is bypassed.
 */
function localFirstPolicySession(appId: string, session: PolicyTestSession): Session {
  if (session.account_id !== undefined) {
    throw new Error(
      "PolicyTestApp.as: local-first sessions own the founding account derived from their key; " +
        "omit `account_id` and read it from `testApp.accountFor(session)` instead.",
    );
  }
  if (Object.keys(session.claims ?? {}).length > 0) {
    throw new Error(
      "PolicyTestApp.as: local-first guests cannot carry custom claims, because a self-signed " +
        "local-first token has none; use an external session to test claim-based policies.",
    );
  }
  const seed = createHash("sha256")
    .update(`jazz-policy-test-local-first\0${session.user_id}`)
    .digest("base64url");
  const token = mintLocalFirstTokenFromSeed(seed, appId, LOCAL_FIRST_TOKEN_TTL_SECONDS);
  return localFirstSessionFromToken(token, appId);
}

function withPolicyTestAccount(session: Session): Session {
  if (
    session.account_id !== undefined ||
    session.authMode === "anonymous" ||
    session.issuer === ANONYMOUS_JWT_ISSUER
  )
    return session;
  return {
    ...session,
    account_id: policyTestAccountId(session),
  };
}

/** Rethrow `error` unless it is a policy's denial of the write. */
function throwUnlessDenial(error: unknown): void {
  const { code, message } = (error ?? {}) as { code?: unknown; message?: unknown };
  if (code === "permission_denied") return;
  if (
    typeof message === "string" &&
    /AuthorizationDenied|authorization_denied|Write rejected by server authorization/.test(message)
  )
    return;
  throw error;
}

function asTestDb(db: Db, seededBy: Db, expect: ExpectLike): TestDb {
  const testDb = db as TestDb;
  const stage = (on: Db, callback: TestDbMethodCallback) => {
    const tx = on.beginTransaction();
    try {
      callback(tx as unknown as Db);
    } finally {
      tx.rollback();
    }
  };

  Object.defineProperties(testDb, {
    expectAllowed: {
      value: (callback: TestDbMethodCallback) => {
        expect(() => {
          try {
            stage(db, callback);
          } catch (error) {
            // The session's own store holds only what it read or wrote. A
            // seeded row is in the store that seeded it.
            if (nativeCoreErrorCode(error) !== "not_observed") throw error;
            stage(seededBy, callback);
          }
        }).not.toThrow();
      },
    },
    expectDenied: {
      value: async (callback: (db: Db) => PendingWrite) => {
        // A write can be denied at once, as it is staged (a row this
        // replica holds deleted), or later by the server: both count.
        let write: PendingWrite;
        try {
          write = callback(db);
        } catch (error) {
          throwUnlessDenial(error);
          return;
        }
        try {
          await write.wait({ tier: "global" });
        } catch (error) {
          throwUnlessDenial(error);
          return;
        }
        throw new Error("expectDenied: expected the write to be denied, but it was accepted");
      },
    },
  });

  return testDb;
}

/**
 * A test app for permissions tests. Simplifies setting up a test app and provides methods
 * for seeding the database and validating policy checks.
 */
export class PolicyTestApp {
  constructor(
    private readonly expect: ExpectLike,
    private readonly app: any,
    private readonly jazzContext: JazzContext,
    private readonly server: LocalJazzServerHandle,
  ) {}

  /**
   * Seed the database with one admin write and wait until the serving
   * authority has accepted it before returning. Session-scoped reads default
   * to remote/Core confirmation, so local staging alone can otherwise race their first
   * policy-evaluated query.
   */
  async seed<T>(callback: (db: Db) => SeedWrite<T>): Promise<T> {
    const db = this.jazzContext.asBackend();
    return settlePolicySeedForSessionReads(callback(db));
  }

  /**
   * Get a database client for the given session.
   */
  as(session: PolicyTestSession): TestDb {
    const db = this.jazzContext.forSession(this.policySession(session));
    return asTestDb(db, this.jazzContext.asBackend(), this.expect);
  }

  /**
   * The account a session acts for. For a local-first session this is the
   * founding account derived from its key, as a real local-first client gets.
   */
  accountFor(session: PolicyTestSession): string {
    return this.sessionFor(session).account_id!;
  }

  /**
   * The session {@link PolicyTestApp.as} acts with. For a local-first guest
   * this is the verified session of its derived key: `user_id` is the
   * key-derived subject (not the `user_id` passed in) and `account_id` is its
   * founding account. Other sessions are returned as they will be used.
   */
  sessionFor(session: PolicyTestSession): Session {
    return this.policySession(session);
  }

  private policySession(session: PolicyTestSession): Session {
    if ((session.authMode as string) === "local-first") {
      throw new Error(
        'PolicyTestApp.as: authMode "local-first" was renamed to "device-account" ' +
          'when local-first auth became device accounts; pass authMode: "device-account".',
      );
    }
    // Only a session with no issuer, or the reserved device-account issuer, is
    // a real device-account guest. Other sessions are trusted `forSession` actors.
    if (
      session.authMode === "device-account" &&
      (session.issuer === undefined || session.issuer === LOCAL_FIRST_JWT_ISSUER)
    ) {
      return localFirstPolicySession(this.server.appId, session);
    }
    return withPolicyTestAccount(session as Session);
  }

  /**
   * Shutdown the test app. This will stop the local Jazz client and server.
   */
  async shutdown(): Promise<void> {
    await this.jazzContext.shutdown();
    await this.server.stop();
  }
}

/**
 * Create a new policy test app.
 * This will start a local Jazz server and push the schema catalogue to it.
 * @returns a {@link PolicyTestApp} instance that can be used to seed the database and validate policy checks.
 * @param app - The app, as `jazz.generated.ts` exports it (or `testApp(...)` makes it)
 * @param permissions - The app's `jazz.permissions.json`, imported as JSON (or an inline object)
 * @param expectFn - The `expect` function to use for assertions (e.g. `expect` from `vitest`)
 */
export async function createPolicyTestApp(
  app: PolicyTestAppSchema,
  permissionsFile: TestPermissionsFile,
  expectFn: ExpectLike,
  options: PolicyTestAppOptions = {},
): Promise<PolicyTestApp> {
  // Checked and compiled by Jazz's Rust loader, as a backend's createJazz does.
  const { permissions } = loadTestPermissions(app as never, permissionsFile);
  const backendSecret = `backend-secret`;
  const adminSecret = `admin-secret`;
  const server = await startLocalJazzServer({
    backendSecret,
    adminSecret,
  });

  // Published as createJazz publishes it, with every schema version and
  // migration the app ships; the backend link is pinned to it.
  const { bundle } = await deployApp({
    appId: server.appId,
    serverUrl: server.url,
    adminSecret,
    app,
    permissions: { format: 1, ...permissionsFile } as never,
  });

  const jazzContext = createJazzContext({
    appId: server.appId,
    app,
    permissions,
    driver: { type: "memory" },
    serverUrl: server.url,
    backendSecret:
      options.clientBackendSecret === undefined
        ? backendSecret
        : (options.clientBackendSecret ?? undefined),
    bundle,
    env: "test",
    ...(options.slowQueryThresholdMs === undefined
      ? {}
      : { slowQueryThresholdMs: options.slowQueryThresholdMs }),
  });

  return new PolicyTestApp(expectFn, app, jazzContext, server);
}
