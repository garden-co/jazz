import { installNodeEngine } from "../backend/node-native.js";
import { randomUUID } from "node:crypto";
import { createServer, type Server } from "node:http";
import type { AddressInfo, Socket } from "node:net";
import {
  acceptDeviceAccounts,
  createTestJazz,
  type CreateJazzOptions,
  type Jazz,
} from "../backend/create-jazz.js";
import { remote } from "../backend/remote-provider.js";
import type { Session } from "../runtime/context.js";
import type { AppPermissionsFile } from "../backend/create-jazz.js";
import type { SchemaSourceInput } from "../schema-source.js";
import {
  deploy,
  startLocalJazzServer,
  type LocalJazzServerHandle,
  type StartLocalJazzServerOptions,
} from "../dev/dev-server.js";
import type { DeployResult } from "../dev/catalogue.js";

// Node's engine, by direct reference (see node-native.ts).
installNodeEngine();

/** What a client needs to sync as a signed-in user, spread into its config. */
export interface TestUserConfig {
  appId: string;
  /** This user's own origin's `/jazz` endpoint. */
  serverUrl: string;
  /** The session the app's backend vouches for on this user's sockets. */
  cookieSession: Session;
  /** {@link StartTestJazzOptions.slowQueryThresholdMs}, when the test set one. */
  slowQueryThresholdMs?: number;
}

export interface TestJazz {
  readonly appId: string;
  /** The app's `/jazz` endpoint, for guests (local-first and anonymous clients). */
  readonly url: string;
  /** The core behind it: for deploys, admin calls and the backend's own clients. */
  readonly core: LocalJazzServerHandle;
  /** The core's admin secret. */
  readonly adminSecret: string;
  /** The core's backend secret, for the backend's own clients. */
  readonly backendSecret: string;
  /** The app's Jazz, fronting the core (replaced by {@link TestJazz.redeploy}). */
  readonly jazz: Jazz;
  /**
   * Sync as `userId`, signed in to the app with `claims`. Each user reaches
   * the app on their own origin, the way their own browser's cookie would
   * name them, and the app's `authenticate` reads who they are from it.
   */
  as(userId: string, claims?: Record<string, unknown>): Promise<TestUserConfig>;
  /**
   * An opaque bearer token the app's `authenticate` reads as `userId`, for a
   * client that sends `Authorization: Bearer` (a native app) to {@link url}.
   */
  bearer(userId: string, claims?: Record<string, unknown>): string;
  /**
   * Sign requests that reach the app with Host `host` in as the user whose
   * origin is `userUrl` (from {@link as}): for a proxy in front of their
   * origin, such as a transport control, which forwards their browser's
   * requests unchanged. Returns false (and signs nothing in) when `userUrl`
   * is not one of this app's user origins.
   */
  proxyOrigin(userUrl: string, host: string): boolean;
  /**
   * Sign the user whose origin is `userUrl` (from {@link as}) out, as the
   * app's logout clears their cookie: the app's `authenticate` names no one
   * there from now on. Returns false when `userUrl` is not one of this app's
   * user origins.
   */
  signOut(userUrl: string): boolean;
  /**
   * A new origin of the app where no one is signed in yet, as a visitor's own
   * browser: its `/jazz` endpoint. Sign them up there with {@link signUp}.
   */
  visitor(): Promise<string>;
  /**
   * Sign `userId` in on the origin `originUrl` (from {@link visitor}), as the
   * app's own sign-up sets their cookie: the app's `authenticate` names them
   * there from now on. No Jazz account is made for them: a guest who signs
   * up there keeps theirs with `linkDeviceAccount()`. Returns false when
   * `originUrl` is not one of this app's origins.
   */
  signUp(originUrl: string, userId: string, claims?: Record<string, unknown>): boolean;
  /**
   * Deploy a new version of the app, as a real redeploy does: publish it to
   * the core (with its migration), then restart the app's Jazz on it. Every
   * origin keeps its port, so clients reconnect where they were.
   */
  redeploy(next: {
    /** The next version: its history and migrations ship with it. */
    app: SchemaSourceInput;
    /** Its `jazz.permissions.json`. */
    permissions: AppPermissionsFile;
  }): Promise<DeployResult>;
  /** Stop the app's Jazz, its origins and (if this started it) the core. */
  stop(): Promise<void>;
}

export interface StartTestJazzOptions {
  /** The app, from `testApp` or a `jazz.generated.ts`. */
  app: SchemaSourceInput;
  /** Its `jazz.permissions.json`, as an object. */
  permissions: AppPermissionsFile;
  /** A running core to front; by default one is started in memory. */
  core?: LocalJazzServerHandle;
  /** Options for the core started when `core` is not given. */
  coreOptions?: Omit<StartLocalJazzServerOptions, "schema" | "permissions">;
  /**
   * Port for the guests' origin (default: any free port). A test that
   * redeploys the app passes the old origin's port to a new `startTestJazz`,
   * so clients keep their origin, as across a real redeploy.
   */
  port?: number;
  /**
   * Whether the app lets local-first guests sync, as an app's `authenticate`
   * does by returning `acceptDeviceAccounts(request)` (default true).
   */
  guests?: boolean;
  /**
   * The slow-query threshold for the clients this harness configures: the
   * user configs {@link TestJazz.as} returns carry it (default 50; `0` turns
   * the slow-query log off). A guest's client created from {@link TestJazz.url}
   * takes `slowQueryThresholdMs` in its own config.
   */
  slowQueryThresholdMs?: number;
  /** More `createJazz` options (not `app`, `permissions`, `store` or `authenticate`). */
  jazz?: Omit<CreateJazzOptions, "app" | "permissions" | "store" | "authenticate">;
}

/**
 * A core behind the app's own Jazz (`createJazz` with `remote()`), as an app
 * runs it: a core admits only its app's backend, so test clients sync
 * through it. Guests use {@link TestJazz.url}; signed-in users use
 * {@link TestJazz.as}.
 */
export async function startTestJazz(options: StartTestJazzOptions): Promise<TestJazz> {
  const ownsCore = !options.core;
  const core =
    options.core ?? (await startLocalJazzServer({ inMemory: true, ...options.coreOptions }));
  // Which user each origin (by its Host) is signed in as.
  const users = new Map<
    string,
    { userId: string; claims?: Record<string, unknown>; expiresAt?: number }
  >();
  // Who each bearer from `bearer()` is.
  const bearers = new Map<
    string,
    { userId: string; claims?: Record<string, unknown>; expiresAt?: number }
  >();
  // Origins from `visitor()`, where no one signed in yet.
  const visitors = new Set<string>();
  const userFor = (request: Request) => {
    const authorization = request.headers.get("authorization");
    const user = authorization?.startsWith("Bearer ")
      ? bearers.get(authorization.slice(7))
      : users.get(new URL(request.url).host);
    // A test user's sign-in holds for an hour unless the test says otherwise.
    if (user) return { ...user, expiresAt: user.expiresAt ?? Math.floor(Date.now() / 1000) + 3600 };
    return options.guests === false ? null : acceptDeviceAccounts(request);
  };
  // The app's origins: they listen until `stop()`, so nothing else can take
  // their ports while the app redeploys.
  const origins: Server[] = [];
  // Every connection, including upgraded sync sockets, which `server.close`
  // would otherwise wait on: a redeploy or stop drops them, as a real one does.
  const sockets = new Set<Socket>();
  // What the origins serve: a server of the running Jazz, which doesn't
  // listen itself. While there is none, they drop every connection, as an app
  // that is restarting does.
  let backend: Server | undefined;
  const boot = async (app: SchemaSourceInput, permissions: AppPermissionsFile) => {
    const jazz = await createTestJazz({
      ...options.jazz,
      app: app as CreateJazzOptions["app"],
      permissions,
      store: remote({ url: core.url, appId: core.appId, secret: core.adminSecret }),
      authenticate: userFor,
    }).ready();
    const server = createServer((req, res) =>
      jazz.nodeHandler(req, res, () => {
        res.statusCode = 404;
        res.end();
      }),
    );
    await jazz.attach(server);
    backend = server;
    return jazz;
  };
  let jazz: Jazz;
  try {
    jazz = await boot(options.app, options.permissions);
  } catch (error) {
    if (ownsCore) await core.stop();
    throw error;
  }

  async function serve(port = 0): Promise<string> {
    const origin = createServer((req, res) =>
      backend ? backend.emit("request", req, res) : req.socket.destroy(),
    );
    origin.on("upgrade", (req, socket, head) =>
      backend ? backend.emit("upgrade", req, socket, head) : socket.destroy(),
    );
    origin.on("connection", (socket) => {
      if (!backend) return socket.destroy();
      sockets.add(socket);
      socket.once("close", () => sockets.delete(socket));
    });
    await new Promise<void>((resolve, reject) => {
      origin.once("error", reject);
      origin.listen(port, "127.0.0.1", () => {
        origin.off("error", reject);
        resolve();
      });
    });
    origins.push(origin);
    return `127.0.0.1:${(origin.address() as AddressInfo).port}`;
  }
  /** Stops the running Jazz and drops its connections; the origins go on listening. */
  async function closeBackend(): Promise<void> {
    const closing = backend;
    backend = undefined;
    for (const socket of sockets) socket.destroy();
    await jazz.close();
    closing?.emit("close");
  }
  async function stop(): Promise<void> {
    await closeBackend();
    await Promise.all(
      origins.map((origin) => new Promise<void>((resolve) => origin.close(() => resolve()))),
    );
    if (ownsCore) await core.stop();
  }

  let guestHost: string;
  try {
    guestHost = await serve(options.port);
  } catch (error) {
    await stop();
    throw error;
  }
  let stopped: Promise<void> | undefined;
  const handle: TestJazz = {
    appId: core.appId,
    url: `http://${guestHost}${jazz.basePath}`,
    core,
    adminSecret: core.adminSecret,
    backendSecret: core.backendSecret,
    get jazz() {
      return jazz;
    },
    bearer(userId, claims) {
      const token = `test-bearer-${randomUUID()}`;
      bearers.set(token, { userId, claims });
      return token;
    },
    proxyOrigin(userUrl, host) {
      const user = users.get(new URL(userUrl).host);
      if (!user) return false;
      users.set(host, user);
      return true;
    },
    signOut(userUrl) {
      return users.delete(new URL(userUrl).host);
    },
    async visitor() {
      const host = await serve();
      visitors.add(host);
      return `http://${host}${jazz.basePath}`;
    },
    signUp(originUrl, userId, claims) {
      const host = new URL(originUrl).host;
      if (!visitors.has(host) && !users.has(host)) return false;
      users.set(host, { userId, claims });
      return true;
    },
    async as(userId, claims) {
      const host = await serve();
      users.set(host, { userId, claims });
      // Signed in as their browser would be: the sign-in gives them their account.
      const signIn = await jazz.handle(
        new Request(`http://${host}${jazz.basePath}/apps/${core.appId}/accounts/backend-sign-in`, {
          method: "POST",
        }),
      );
      if (!signIn.ok)
        throw new Error(`startTestJazz: ${userId} could not sign in (${signIn.status})`);
      const { account, identity } = (await signIn.json()) as {
        account: string;
        identity: { issuer: string };
      };
      return {
        appId: core.appId,
        serverUrl: `http://${host}${jazz.basePath}`,
        cookieSession: {
          account_id: account,
          issuer: identity.issuer,
          user_id: userId,
          claims: claims ?? {},
          authMode: "external",
        },
        ...(options.slowQueryThresholdMs === undefined
          ? {}
          : { slowQueryThresholdMs: options.slowQueryThresholdMs }),
      };
    },
    async redeploy({ app, permissions }) {
      const deployed = await deploy({
        serverUrl: core.url,
        appId: core.appId,
        adminSecret: core.adminSecret,
        app,
        permissions,
      });
      await closeBackend();
      jazz = await boot(app, permissions);
      return deployed;
    },
    stop() {
      return (stopped ??= stop());
    },
  };
  return handle;
}
