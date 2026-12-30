import { textAnchorsFrom, type TextAnchors } from "../runtime/text-anchors.js";
import { accountAppId } from "../accounts/local-first.js";
import { publishBeforeSignIn } from "../runtime/local-first-sign-in.js";
import { refuseInvalidSessionConfig } from "../session/config-options.js";
import { createHash, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import {
  isUnsupportedStorageCodecsError,
  UnsupportedStorageCodecsError,
} from "../runtime/unsupported-storage-codecs-error.js";
import { clientScope } from "../runtime/client-scope.js";
import { admitBackendSecret } from "./admission.js";
import { describeFailedUpgrade } from "./upgrade-status.js";
import {
  credentialedTransport,
  type BackendClientCredential,
} from "../runtime/credentialed-transport.js";
import type { WebSocketConstructor } from "../runtime/native-runtime/websocket.js";
import { backendNative } from "./backend-native.js";
import { mintLocalFirstTokenFromSeed } from "../runtime/local-first-token.js";
import { accountRegistryUrl, createAccountDbWithRuntimeSource } from "../accounts/context.js";
import { accountRegistry, getBackendAuth, type BackendAuth } from "../accounts/enrollment.js";
import { prepareAccountManager, type AccountStore } from "../accounts/persistence.js";
import type { AccountHandle } from "../accounts/state.js";
import { authSecretSeedForMinting } from "../runtime/auth-secret-codec.js";
import { resolveSchemaSource } from "../schema-source.js";
import { declaredEntries, declaresEncryption } from "../encryption/plain-schema.js";
import { Encryption, EncryptionStoreRequiredError } from "../encryption/index.js";
import { buildNodeEncryption, type NodeEncryptionConfig } from "../encryption/node-host.js";
import {
  deviceAccountSecretOf,
  deviceAccountSecretReader,
  encryptionAppIdOf,
} from "../accounts/enrollment.js";
import { learnFounding, locateFounding } from "../accounts/account-manager-core.js";
import {
  enginePermissions,
  isPermissionsFile,
  loadBackendAppFor,
  provideCodegenNapi,
  type PermissionsFile,
} from "../dev/codegen-napi.js";
import { mergePermissionsIntoWasmSchema } from "../schema-permissions.js";
import { serializeRuntimeSchema } from "../drivers/schema-wire.js";
import { authorBytesForSession } from "../runtime/author-id.js";
import { JazzClient as RuntimeClient } from "../runtime/client.js";
import { resolveClientInternalSessionSync } from "../runtime/client-session.js";
import type { AppContext, PublicSession, Session } from "../runtime/context.js";
import type { Db } from "../runtime/db.js";
import { NoJazzAccountError } from "./no-account-error.js";
import type { JazzUser } from "./create-jazz.js";
import { sessionOfRequest, type JazzClientHost } from "./jazz-client-host.js";
import {
  getTrustedReservedSession,
  setTrustedReservedSession,
} from "../runtime/db-internal-session.js";
import { selfSignedClientProofFromConfig } from "../runtime/self-signed-client-proof.js";
import { NativeRuntimeAdapter } from "../runtime/native-runtime/native-runtime-adapter.js";
import { RuntimeSource, type RuntimeClientContext } from "../runtime/runtime-source.js";
import { attachSubscriptionStore, getSubscriptionStore } from "../subscription-store-internal.js";
import { createJazzSessionOwner, type SessionCore } from "../session/state.js";
import { createStartedJazzSession, type JazzSession } from "../session/jazz-session.js";
// From registered-jazz-client, not create-jazz-client: that one also opens
// the browser db, whose runtime would bring the wasm builds into the trace.
import {
  createJazzClientFromDb,
  type JazzClient as SharedJazzClient,
} from "../web/registered-jazz-client.js";
import {
  JazzContext,
  pendingBackendUploads,
  type BackendContextConfig,
  type BackendNodeClock,
  type BackendSchemaInput,
  type PendingBackendUploads,
} from "./create-jazz-context.js";
import { randomNodeUuidBytes } from "../runtime/runtime-entropy.js";
import { deterministicBytes } from "../runtime/deterministic-bytes.js";
import { formatUuidAt } from "../runtime/hex.js";
import { runtimeClosedError } from "../runtime/native-runtime/native-error-code.js";

export type JazzClientConfig = Omit<
  BackendContextConfig,
  | "app"
  | "permissions"
  | "backendSecret"
  | "jwtToken"
  | "cookieSession"
  | "adminSecret"
  | "serverUrl"
  | "webSocket"
  | "appId"
  | "localFirstFounding"
> & {
  /** Leave out to act as a browser client, scoped by `serverUrl`. */
  appId?: string;
  /** The app id an existing local-first app's users were created under. */
  scope?: string;
  app: BackendSchemaInput;
  /** The app's `jazz.permissions.json` (or the engine's policies a load returned). */
  permissions: PermissionsFile | NonNullable<BackendContextConfig["permissions"]>;
  serverUrl: string;
  store?: AccountStore;
  /** Start as a device account (a guest of the main backend). */
  initial?: "device";
  /**
   * For a backend client (a machine that syncs through an app's main backend,
   * not a browser): its workload's OIDC token, or a function that returns a
   * fresh one. It is sent as `Authorization: Bearer` on every request and
   * socket to `serverUrl`, and the main backend trusts it with
   * `trustWorkload` (see `createJazz`'s `backendClients`). The session opens
   * as whatever the main backend trusts the token as: a trusted machine with
   * backend authority, a scoped machine as its user. It fails when the main
   * backend trusts the token as neither. Not with `initial`.
   */
  credential?: BackendClientCredential;
  /**
   * For an app that declares end-to-end encryption: where this device keeps
   * its private keys. Required for such an app; there is no default, since
   * protecting the keys is the app's decision (see the encryption docs).
   */
  encryption?: NodeEncryptionConfig;
};

/** @internal `createJazz`'s own session config: it may admit itself with the core's backend secret. */
type OpenJazzSessionConfig = Omit<JazzClientConfig, "initial" | "permissions"> & {
  /** Set only by jazz.createClient(). */
  host?: JazzClientHost;
  experimental_partition?: string;
  /** The engine's policies, compiled from the app's jazz.permissions.json. */
  permissions: NonNullable<BackendContextConfig["permissions"]>;
  /** `"local-first"`: the session core's name for a device account. */
  initial?: "local-first" | BackendAuth;
  /**
   * The bundle id `app` and the jazz.permissions.json this client was given
   * make; unknown when it was given compiled engine policies.
   */
  permissionsBundle?: string;
};

/**
 * Pass the original session from jazz.sessionFor(request) to preserve the
 * verified login and claims, including a device login. A trusted backend
 * can also supply an external user ID with its own claims (default {}).
 */
export type UserContext = PublicSession | JazzUser;

export interface JazzClient extends SharedJazzClient {
  flush(): void;
  /**
   * The database as a user, judged by your permissions: writes carry the
   * user's identity and are checked against their permissions. On a client
   * of a Jazz in this process (`jazz.createClient()`) and on a trusted
   * backend client (one the main backend trusts with `trustWorkload(..., as:
   * "backend")`).
   *
   * Reads and writes go over a connection of the user's own, into a store of
   * their own in memory, so the server decides both. Calls for the same user
   * with the same claims share them. They close 30 s after their last use and
   * open again on the next; `userConnections` sets that time and how many
   * stay open. When every one is in use, a read waits for one and then throws
   * a {@link UserConnectionLimitError}; a write stays queued, in memory only,
   * so wait for it (`.wait({ tier: "global", timeoutMs })`) when it must not
   * be lost.
   *
   * A `local-first` read waits up to 5 s for the server when it loads first,
   * unless it says otherwise with `firstLoadRemoteWaitMs`. With no server in
   * reach it answers from the user's store, which is empty until their first
   * read from the server.
   *
   * When opened with a jazz.permissions.json, a client whose app and
   * permissions make another bundle than the one the main backend publishes
   * throws (`code: "bundle_mismatch"`, naming both bundle ids). A main backend
   * from before this check names none, and a client opened with compiled
   * engine policies has no bundle to compare; neither is checked.
   *
   * Throws a {@link NoJazzAccountError} (`code: "no_account"`) for a user
   * who has no account yet (the main backend's `jazz.createAccountFor`
   * creates one), and an `Error` with `status: 403` for a user whose
   * identity was revoked. Any other client throws: a scoped machine already
   * acts as its own user.
   */
  forUser(user: UserContext): Promise<Db>;
  /**
   * Keep backend authority and stamp writes with the given identity.
   * Accepts the same inputs as forUser. Check authorization yourself.
   */
  withAttribution(user: UserContext): Promise<Db>;
}

/** Claims as `authenticate` returns them: a plain object, not an array or class instance. */
function isPlainClaims(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function copyUserClaims(claims: JazzUser["claims"], method: string): Record<string, unknown> {
  if (claims === undefined) return {};
  if (!isPlainClaims(claims))
    throw new TypeError(`${method}: claims must be a plain object (what authenticate returns)`);
  try {
    return structuredClone(claims);
  } catch {
    throw new TypeError(
      `${method}: claims must hold plain data (what authenticate returns), not functions or symbols`,
    );
  }
}

function notTrusted(method: string): Error {
  return new Error(
    `${method}() is only on a trusted backend client. Use jazz.createClient() or trustWorkload as "backend".`,
  );
}

function uuidBytes(uuid: string): Uint8Array {
  return Uint8Array.from(Buffer.from(uuid.replaceAll("-", ""), "hex"));
}

function backendNodeId(config: OpenJazzSessionConfig): string {
  if (config.driver.type === "memory") return randomUUID();
  // Preserve the existing persistent backend node identity across this API migration.
  return formatUuidAt(
    deterministicBytes(
      `${clientScope(config)}:${config.env ?? "dev"}:${config.driver.dataPath}:node`,
    ),
    0,
  );
}

/** Runs `open`; if the account's store can't be opened, the error says which one it is. */
function openingStore<T>(path: string | undefined, open: () => T): T {
  try {
    return open();
  } catch (error) {
    const { code, message } = error as { code?: unknown; message?: string };
    if (path === undefined || (code !== "storage" && !isUnsupportedStorageCodecsError(error)))
      throw error;
    const named =
      `Jazz can't open this account's store at ${path}: ${message}. ` +
      "If it is damaged, close the app and move that folder elsewhere: what the server has comes back at the next start. " +
      "Keep the moved folder, as only it holds writes the server never received.";
    if (isUnsupportedStorageCodecsError(error))
      throw new UnsupportedStorageCodecsError(error.missing ?? [], error.unknown ?? [], named, {
        cause: error,
        format: error.format,
      });
    throw Object.assign(new Error(named, { cause: error }), { code });
  }
}

/** Each selected user opens an ordinary native client, never a backend facade. */
class NodeUserRuntimeSource extends RuntimeSource {
  override textAnchors(): TextAnchors {
    return textAnchorsFrom({
      captureTextAnchor: backendNative().captureTextAnchor,
      captureTextRange: backendNative().captureTextRange,
      resolveTextAnchor: backendNative().resolveTextAnchor,
      resolveTextRange: backendNative().resolveTextRange,
    });
  }

  override readonly supportsPolicyBypass = false;
  flush(): void {
    // Native writes already cross the local durability boundary when committed.
  }
  private adapter: NativeRuntimeAdapter | undefined;

  constructor(
    private readonly host: OpenJazzSessionConfig & {
      webSocket?: WebSocketConstructor;
    },
    private readonly account: AccountHandle,
    /** The encryption runtime built for this account, for an app that declares encryption. */
    private readonly encryption?: {
      runtime: import("../encryption/private-store.js").StoreTarget;
      store: import("../encryption/private-store.js").PrivateStore;
    },
  ) {
    super();
  }

  override encryptionHandle(): Encryption | undefined {
    return this.adapter?.encryptionHandle();
  }

  /** Where this account's store is on disk; `undefined` for one in memory. */
  private storePath(): string | undefined {
    if (this.host.driver.type !== "persistent") return undefined;
    const scope = createHash("sha256")
      .update(
        JSON.stringify([
          accountRegistry(this.account),
          this.host.env ?? "dev",
          this.account.id,
          this.account.identity.issuer,
          this.account.identity.subject,
        ]),
      )
      .digest("hex");
    return `${this.host.driver.dataPath}.accounts/${scope}`;
  }

  /** Whether an earlier run left this account a store, which may hold writes it couldn't upload. */
  hasStore(): boolean {
    const path = this.storePath();
    return path !== undefined && existsSync(path);
  }
  override createClient({
    config,
    schema,
    migrations,
    onAuthFailure,
  }: RuntimeClientContext): RuntimeClient {
    const declaredSchema = resolveSchemaSource(this.host.app);
    if (
      serializeRuntimeSchema(mergePermissionsIntoWasmSchema(declaredSchema, {})) !==
      serializeRuntimeSchema(mergePermissionsIntoWasmSchema(schema, {}))
    ) {
      throw new Error("Node session query schema does not match its configured app");
    }
    const runtimeSchema = mergePermissionsIntoWasmSchema(schema, this.host.permissions);
    const trustedReservedSession = getTrustedReservedSession(config);
    const session = resolveClientInternalSessionSync({
      ...config,
      trustedReservedSession,
    });
    if (!session) throw new Error("Node user runtime requires an admitted account");
    const storePath = this.storePath();
    const runtime = openingStore(
      storePath,
      () =>
        new NativeRuntimeAdapter(
          backendNative().Db,
          runtimeSchema,
          storePath !== undefined
            ? deterministicBytes(
                `${clientScope(this.host)}:${this.host.env ?? "dev"}:${storePath}:node`,
              )
            : uuidBytes(randomUUID()),
          authorBytesForSession(session),
          1,
          false,
          {
            ...(storePath !== undefined ? { persistentPath: storePath } : {}),
            selfSignedClientProof: selfSignedClientProofFromConfig(config, session),
            readAuthorizationHost: "client-local",
            webSocket: this.host.webSocket,
            slowQueryLog: {
              appId: this.host.appId,
              thresholdMs: this.host.slowQueryThresholdMs,
            },
            migrations,
            plainEntries: declaredEntries(resolveSchemaSource(this.host.app)),
            ...(this.encryption
              ? {
                  encryption: {
                    ...this.encryption,
                    createHandle: (native, stateChanges) =>
                      new Encryption(native, {
                        stateChanges,
                        accountSecret: deviceAccountSecretReader(this.account),
                      }),
                  },
                }
              : {}),
          },
        ),
    );
    this.adapter = runtime;
    const context: AppContext = {
      ...config,
      appId: clientScope(config),
      schema: runtimeSchema,
    };
    setTrustedReservedSession(context, trustedReservedSession);
    return RuntimeClient.connectWithRuntime(runtime, context, {
      onAuthFailure,
    });
  }
}

/** A client whose app and permissions make another bundle than its main backend publishes. */
function bundleMismatch(caller: string, own: string, published: string): Error {
  return Object.assign(
    new Error(
      `${caller}: this client's permissions (bundle ${own}) are not the ones the main backend publishes (bundle ${published}). Open it with the app's current jazz.app.json bindings and jazz.permissions.json.`,
    ),
    { code: "bundle_mismatch" },
  );
}

/** How long a Node client of an encrypting app waits on its first run for its backend to name the app id. */
const NODE_FOUNDING_WAIT_MS = 30_000;

/** What a trusted backend client states as its secret: its token, not this, states its access. */
const BACKEND_CLIENT_STAND_IN_SECRET = "stated-by-backend-credential";

function memoryAccountStore(): AccountStore {
  let value: string | null = null;
  return {
    async read() {
      return value;
    },
    async update(transform) {
      value = transform(value);
    },
  };
}

/** How a backend client's session closes (see {@link BackendClientSession}). */
export interface BackendClientCloseOptions {
  /**
   * How long to wait for the writes this client holds to reach the server
   * first. Default `CLOSE_WAITS_FOR_UPLOADS_MS` (10 s); `0` closes at once.
   */
  timeoutMs?: number;
}

/** A backend client's session: its `close()` uploads the writes it holds first. */
export interface BackendClientSession extends Omit<JazzSession<JazzClient>, "close"> {
  /**
   * Upload the writes this client holds, for up to `timeoutMs`, then close.
   * With the memory driver, writes that didn't reach the server are lost:
   * then it rejects, saying how many, once closed (unless `timeoutMs` is 0,
   * which accepts that). A persistent driver keeps them for the next open,
   * and it says so on the console instead; writes made through `forUser`
   * live in memory whatever the driver, so they count as lost.
   */
  close(options?: BackendClientCloseOptions): Promise<void>;
  /** The open client's {@link JazzClient.forUser}. */
  forUser: JazzClient["forUser"];
  /** The open client's {@link JazzClient.withAttribution}. */
  withAttribution: JazzClient["withAttribution"];
}

/** Local storage and diagnostics for jazz.createClient(). Explicit bindings
 * can be supplied together to check them against the published bundle. */
export type HostedClientConfig = {
  /** Select a partition by UUID on a compatible remote store. Routing only.
   * Privileged queries must still filter by partition. Use separate persistent
   * data paths for different partitions. */
  experimental_partition?: string;
} & Partial<
  Pick<
    JazzClientConfig,
    "driver" | "slowQueryThresholdMs" | "subscriptionBacklogRows" | "userConnections"
  >
> &
  (Pick<JazzClientConfig, "app" | "permissions"> | { app?: never; permissions?: never });

const HOSTED_OPTIONS = {
  experimental_partition: true,
  driver: true,
  slowQueryThresholdMs: true,
  subscriptionBacklogRows: true,
  userConnections: true,
  app: true,
  permissions: true,
} as const satisfies Record<keyof HostedClientConfig, true>;

function refuseClientCredentials(config: object): void {
  for (const key of ["backendSecret", "jwtToken", "cookieSession", "adminSecret"]) {
    if (Object.hasOwn(config, key)) throw new Error(`${key} is not a createJazzClient option`);
  }
}

/** Every option a Node `createJazzClient` takes, checked against its config type. */
const BACKEND_SESSION_OPTIONS = {
  serverUrl: true,
  app: true,
  permissions: true,
  initial: true,
  credential: true,
  store: true,
  driver: true,
  appId: true,
  scope: true,
  env: true,
  accountId: true,
  bundle: true,
  slowQueryThresholdMs: true,
  subscriptionBacklogRows: true,
  userConnections: true,
  encryption: true,
} as const satisfies Record<keyof JazzClientConfig, true>;

/**
 * A Node client that syncs through an app's main backend (`createJazz`) as
 * a backend client, with `credential`, or as a device account (a guest).
 * Supply an AccountStore to keep device accounts across process restarts.
 */
export async function createJazzClient(input: JazzClientConfig): Promise<BackendClientSession> {
  // Credentials a backend client must not carry keep their own message.
  if (input && typeof input === "object") {
    refuseClientCredentials(input);
    // Its own hint: a backend client's socket comes from its credential.
    if (Object.hasOwn(input, "webSocket")) throw new Error("Use credential instead of webSocket");
  }
  refuseInvalidSessionConfig(input, BACKEND_SESSION_OPTIONS);
  if (typeof input.serverUrl !== "string" || !input.serverUrl)
    throw new Error("createJazzClient: pass the main backend's serverUrl");
  if (!input.driver) throw new Error("createJazzClient: pass a driver");
  if (input.initial !== undefined && input.initial !== "device")
    throw new Error('createJazzClient: initial is "device" or left out');
  // The session core's name for a device account.
  const initial = input.initial === "device" ? ("local-first" as const) : undefined;
  const { permissions, bundle } = await clientPermissions(input);
  let core!: SessionCore<JazzClient>;
  const session = await createStartedJazzSession(
    { ...input, permissions, initial, permissionsBundle: bundle },
    async (config) => {
      core = await openJazzSession(config);
      return core;
    },
  );
  return backendClientSession(session, () => core, input.driver.type !== "memory");
}

/** @internal Open through the core already owned by this Jazz. */
export async function openHostedClient(
  host: JazzClientHost,
  input: HostedClientConfig,
  app: BackendSchemaInput,
  publishedPermissions: NonNullable<BackendContextConfig["permissions"]>,
  onClose: () => void,
): Promise<BackendClientSession> {
  refuseInvalidSessionConfig(input, HOSTED_OPTIONS, "jazz.createClient");
  if ((input.app === undefined) !== (input.permissions === undefined))
    throw new Error("jazz.createClient: supply app and permissions together");
  const partition = input.experimental_partition;
  if (
    partition !== undefined &&
    (typeof partition !== "string" ||
      !/^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i.test(partition))
  )
    throw new Error("experimental_partition must be a UUID");
  const driver = input.driver ?? { type: "memory" };
  const published = host.bundle();
  const { permissions, bundle } =
    input.app === undefined
      ? { permissions: publishedPermissions, bundle: published }
      : await clientPermissions(input);
  if (bundle !== undefined && published !== undefined && bundle !== published)
    throw bundleMismatch("jazz.createClient", bundle, published);
  let core!: SessionCore<JazzClient>;
  const session = await host.opening(() =>
    createStartedJazzSession(
      {
        ...input,
        app: input.app ?? app,
        driver,
        appId: host.appId,
        env: host.environment,
        serverUrl: host.serverUrl,
        permissions,
        permissionsBundle: bundle,
        initial: { backendSecret: host.backendSecret },
        host,
      },
      async (config) => {
        core = await openJazzSession(config);
        return core;
      },
    ),
  );
  const client = session.getSnapshot().client;
  const unlink = client ? host.link(client) : () => undefined;
  return backendClientSession(
    session,
    () => core,
    driver.type !== "memory",
    () => {
      unlink();
      onClose();
    },
  );
}

/**
 * The engine's policies a client opens with, and, from a
 * jazz.permissions.json, the bundle id it makes with the app: what
 * `forUser` checks against the bundle the main backend publishes.
 */
async function clientPermissions(input: {
  app: BackendSchemaInput;
  permissions: JazzClientConfig["permissions"];
}): Promise<{
  permissions: NonNullable<BackendContextConfig["permissions"]>;
  bundle: string | undefined;
}> {
  // A jazz.permissions.json is checked against the app's bindings by the Rust loader.
  // Through a static jazz-napi import, so bundlers and file tracers ship it.
  provideCodegenNapi(backendNative().codegen);
  const loaded = isPermissionsFile(input.permissions)
    ? await loadBackendAppFor(input.app, input.permissions)
    : undefined;
  return {
    permissions: loaded?.permissions ?? (await enginePermissions(input.app, input.permissions)),
    bundle: loaded?.bundle,
  };
}

/** `session` as `createJazzClient` returns it: its `close()` uploads the writes it holds first. */
function backendClientSession(
  session: JazzSession<JazzClient>,
  core: () => SessionCore<JazzClient>,
  keeps: boolean,
  closed: () => void = () => undefined,
): BackendClientSession {
  let closing: Promise<void> | undefined;
  const close = (options?: BackendClientCloseOptions) => {
    if (closing) return closing;
    const timeoutMs = options?.timeoutMs ?? CLOSE_WAITS_FOR_UPLOADS_MS;
    if (!Number.isFinite(timeoutMs) || timeoutMs < 0) {
      return Promise.reject(new Error("close(): timeoutMs is a number of milliseconds, 0 or more"));
    }
    // An explicit close and the host's shutdown share one drain and deadline.
    closing = closeAfterUploads(core(), keeps, timeoutMs)
      .finally(() => session.close())
      .finally(closed);
    return closing;
  };
  const client = (): JazzClient => {
    const open = session.getSnapshot().client;
    if (!open) throw runtimeClosedError("Backend client is closed");
    return open;
  };
  // The session's own members (and its `db` getter), with this close.
  return Object.freeze(
    Object.create(session, {
      close: { value: close, enumerable: true },
      forUser: {
        value: (async (user) => client().forUser(user)) satisfies JazzClient["forUser"],
        enumerable: true,
      },
      withAttribution: {
        value: (async (user) =>
          client().withAttribution(user)) satisfies JazzClient["withAttribution"],
        enumerable: true,
      },
    }),
  ) as BackendClientSession;
}

/** How long a backend client's `close()` waits for its writes to reach the server. */
const CLOSE_WAITS_FOR_UPLOADS_MS = 10_000;

/**
 * A backend client's `close()`: its writes live only in this process (or
 * its driver) until the server accepts them, and a script's last act is
 * usually to close, so it uploads them first, the way a local-first client
 * shuts down. Writes the server rejects are reported as they always are
 * (`db.onMutationError`, their `wait()`). It stops waiting at the deadline,
 * or at once when the server refused this client or the app disconnected
 * it, and closes either way.
 */
async function closeAfterUploads(
  session: SessionCore<JazzClient>,
  keeps: boolean,
  timeoutMs: number,
): Promise<void> {
  const db = session.getSnapshot().client?.db;
  let left: { pending: PendingBackendUploads; why: unknown } | undefined;
  if (db && timeoutMs > 0) {
    const uploaded = db.shutdown({ waitForSync: true }).then(
      () => undefined,
      (error: unknown) => error,
    );
    let timer: ReturnType<typeof setInterval> | undefined;
    const deadline = Date.now() + timeoutMs;
    const gaveUp = new Promise<string>((resolve) => {
      timer = setInterval(() => {
        const refused = authError(db);
        const link = syncLink(db);
        if (refused) resolve(`the server refused this client (${refused})`);
        else if (link?.state === "offline" && !link.retrying) {
          resolve(`this client is offline (${link.reason})`);
        } else if (Date.now() >= deadline) {
          resolve(`the server didn't accept them within ${timeoutMs / 1000}s`);
        }
      }, 50);
    });
    const outcome = await Promise.race([uploaded.then((error) => ({ error })), gaveUp]);
    clearInterval(timer);
    if (typeof outcome === "string") {
      left = { pending: pendingUploads(db), why: outcome };
      db.abortGracefulShutdown();
      await uploaded;
    } else if (outcome.error !== undefined) {
      left = { pending: pendingUploads(db), why: outcome.error };
    }
  } else if (db) {
    left = {
      pending: pendingUploads(db),
      why: "close() was asked not to wait",
    };
  }
  // Its driver keeps the client's own writes; those made for users live in
  // memory whatever the driver.
  const pending = left?.pending ?? NOTHING_PENDING;
  const kept = keeps ? pending.own : 0;
  const gone = pending.own + pending.users - kept;
  const lost = gone > 0 ? lostOnClose(gone, left!.why) : undefined;
  try {
    await session.close();
  } catch (error) {
    if (lost)
      throw new Error(`createJazzClient: close() failed after: ${lost.message}`, { cause: error });
    throw error;
  }
  if (kept > 0) {
    console.warn(
      `createJazzClient: closed with ${kept} write${kept === 1 ? "" : "s"} not uploaded yet (${reasonOf(left!.why)}); this client's driver keeps them and uploads them when it opens again.`,
    );
  }
  if (!lost) return;
  if (timeoutMs > 0) throw lost;
  console.warn(lost.message);
}

const NOTHING_PENDING: PendingBackendUploads = { own: 0, users: 0 };

function authError(db: Db): string | undefined {
  try {
    return db.getAuthState().error;
  } catch {
    return undefined;
  }
}

function syncLink(db: Db) {
  try {
    return db.getSyncStatus().link;
  } catch {
    return undefined;
  }
}

function reasonOf(why: unknown): string {
  return why instanceof Error ? why.message : String(why);
}

function pendingUploads(db: Db | undefined): PendingBackendUploads {
  try {
    return db ? pendingBackendUploads(db) : NOTHING_PENDING;
  } catch {
    // A db already shutting down has nothing left to upload.
    return NOTHING_PENDING;
  }
}

function lostOnClose(pending: number, why: unknown): Error {
  return new Error(
    `createJazzClient: closed with ${pending} write${pending === 1 ? "" : "s"} the server never accepted, which are lost: ${reasonOf(why)}. Await \`db.waitForSync()\` before close() to handle this yourself.`,
    why instanceof Error ? { cause: why } : undefined,
  );
}

/**
 * @internal The session `createJazz` opens on its own core, admitted with the
 * core's backend secret (`initial: { backendSecret }`).
 */
export async function openJazzSession(
  input: OpenJazzSessionConfig,
): Promise<SessionCore<JazzClient>> {
  if (Object.hasOwn(input, "webSocket")) throw new Error("Use credential instead of webSocket");
  if (input.credential !== undefined && input.initial !== undefined) {
    throw new Error("A backend client's credential decides how it opens; leave out initial");
  }
  const transport =
    input.credential === undefined
      ? undefined
      : credentialedTransport(input.serverUrl, input.credential, globalThis, describeFailedUpgrade);
  const partition = input.experimental_partition;
  const socket =
    partition === undefined ? transport?.WebSocket : input.host?.partitionSocket?.(partition);
  if (partition !== undefined && !socket)
    throw new Error("experimental_partition requires remote()");
  const config: OpenJazzSessionConfig & { webSocket?: WebSocketConstructor } = {
    ...input,
    webSocket: socket,
  };
  refuseClientCredentials(config);
  if (!config.app) throw new Error("Node createJazzClient requires app");
  if (config.permissions == null) {
    throw new Error(
      "createJazzClient requires an explicit permissions bundle. Pass {} to deny all access.",
    );
  }
  const registry = accountRegistryUrl(config.serverUrl, clientScope(config));
  // A memory backend handle's pooled node and, after a clean handoff, its clock.
  const memoryClocks = new WeakMap<AccountHandle, { node: Uint8Array; highWater?: bigint }>();
  // A client that names no app id (as a browser names none) learns it from
  // the app's backend, as a browser does: its device accounts found under
  // it, and it encrypts under it, so it shares spaces with the app's
  // browsers and its other clients. One that names `appId` (or `scope`)
  // keeps that.
  const learnsAppId = !config.appId?.trim() && !config.scope?.trim();
  // What a device account of an encrypting app needs locally, before any
  // wait for the backend: the same error it would hit once it opens.
  if (
    config.initial === "local-first" &&
    declaresEncryption(config.app) &&
    !config.encryption?.store
  )
    throw new EncryptionStoreRequiredError();
  const foundingFetch = transport?.fetch ?? globalThis.fetch;
  const accounts = await prepareAccountManager({
    appId: clientScope(config),
    registry,
    store: config.store ?? memoryAccountStore(),
    fetch: transport?.fetch,
    ...(learnsAppId
      ? {
          founding: {
            learn: () => learnFounding(registry, foundingFetch),
            locate: (proof: string) => locateFounding(registry, proof, foundingFetch),
            required: declaresEncryption(config.app),
            beforeSignIn: !!transport,
            // A server or CLI can't wait for an `online` event: it fails
            // after a while, naming its backend, rather than hang.
            deadline: { ms: NODE_FOUNDING_WAIT_MS, backend: config.serverUrl },
          },
        }
      : {}),
    mintToken: (secret, audience) =>
      mintLocalFirstTokenFromSeed(authSecretSeedForMinting(secret), audience, 3600),
    // Published once, before the first sign-in; then it signs in with it.
    publish: (secret) =>
      publishBeforeSignIn({
        secret,
        audience: clientScope(config),
        registry,
        appId: config.appId?.trim()
          ? accountAppId(config.appId.trim())
          : () =>
              learnFounding(registry, foundingFetch).then((answer) =>
                answer.answered ? answer.appId : undefined,
              ),
        fetch: foundingFetch,
      }),
    backend: {
      async admitBackend({ backendSecret }) {
        await admitBackendSecret(
          `${registry.slice(0, -"/accounts".length)}/backend/admit`,
          backendSecret,
          { fetch: transport?.fetch },
        );
        return { nodeId: backendNodeId(config) };
      },
    },
  });
  // A backend client opens as what its credential is trusted as: a trusted
  // machine is admitted as a backend, a scoped one signs in as its user.
  let initial = config.initial;
  let signInAsUser = false;
  // The bundle the main backend pins this trusted client's socket to.
  let servedAppId: string | undefined;
  let servedBundle: string | undefined;
  let warned = false;
  /** Keys the app restored accounts from: it keeps those itself. */
  const appKeys = new Set<string>();
  if (transport) {
    try {
      ({ appId: servedAppId, bundle: servedBundle } = await admitBackendSecret(
        `${registry.slice(0, -"/accounts".length)}/backend/admit`,
        BACKEND_CLIENT_STAND_IN_SECRET,
        { fetch: transport.fetch },
      ));
      initial = { backendSecret: BACKEND_CLIENT_STAND_IN_SECRET };
    } catch (error) {
      const status = (error as { status?: number }).status;
      if (status !== 401 && status !== 404) throw error;
      signInAsUser = true;
    }
  }
  const session = await createJazzSessionOwner({
    accounts,
    initial: typeof initial === "object" ? undefined : initial,
    backend: typeof initial === "object" ? initial : undefined,
    openClient: async (account) => {
      const backend = getBackendAuth(account, registry);
      if (!backend) {
        // Its data stays on disk; its key only in this process.
        const key = deviceAccountSecretOf(account);
        if (
          !warned &&
          !config.store &&
          config.driver.type === "persistent" &&
          key &&
          !appKeys.has(key)
        ) {
          warned = true;
          console.warn(
            `Jazz created a device account, but createJazzClient has no account store to keep it in. When this process ends, the account is lost unless you keep its key: the next start gets a new one, and can't open what this one keeps in ${config.driver.dataPath}, writes the server hasn't received included. Pass \`store\`, an \`AccountStore\` that keeps the account, or keep the key yourself (\`exportDeviceKey()\`) and restore it at the next start (\`restoreDeviceAccount(key)\`). Whoever has the key is that account: keep it private.`,
          );
        }
        const encryption = await buildNodeEncryption({
          app: config.app,
          // The app id its account was founded under (or its backend named),
          // else its scope: the domain the app's other clients share.
          appId: encryptionAppIdOf(account) ?? clientScope(config),
          environment: config.env ?? "dev",
          accountId: account.id,
          deviceAccountSecret: deviceAccountSecretOf(account),
          encryption: config.encryption,
        });
        const source = new NodeUserRuntimeSource(config, account, encryption);
        const db = await createAccountDbWithRuntimeSource(
          {
            appId: clientScope(config),
            serverUrl: config.serverUrl,
            env: config.env,
            driver: { type: config.driver.type },
            account,
            // Which live queries read encrypted columns, so that they wait
            // until this client can open them.
            ...(encryption && config.encryption
              ? {
                  encryption: {
                    app: config.app,
                    store: config.encryption.store,
                  },
                }
              : {}),
          },
          source,
        );
        let client: SharedJazzClient;
        try {
          // An encrypted app starts verifying its account at open, not at its first query.
          if (encryption) db.openClientFor(resolveSchemaSource(config.app));
          // Writes an earlier run couldn't upload do so from here on, and waits cover them.
          else if (source.hasStore()) db.openStoredWrites(resolveSchemaSource(config.app));
          client = await createJazzClientFromDb(db);
        } catch (error) {
          await db.shutdown();
          throw error;
        }
        return Object.assign(client, {
          flush() {
            source.flush();
          },
          forUser: async () => {
            throw notTrusted("forUser");
          },
          withAttribution: async () => {
            throw notTrusted("withAttribution");
          },
        });
      }
      let memoryClock: BackendNodeClock | undefined;
      if (config.driver.type === "memory") {
        const pooled = memoryClocks.get(account);
        if (pooled && pooled.highWater === undefined) {
          throw new Error("Backend memory node cannot reopen without its completed clock handoff");
        }
        const node = pooled?.node ?? randomNodeUuidBytes();
        memoryClock = {
          node,
          initialHighWater: pooled?.highWater,
          closed(highWater: bigint) {
            memoryClocks.set(account, { node, highWater });
          },
        };
        // A failed/partial close must never reuse a stale earlier high-water.
        memoryClocks.set(account, { node });
      }
      // The class remains internal; only a validated opaque account can reach it.
      // Its SYSTEM provenance names the backend's node.
      const context = new JazzContext(
        {
          ...config,
          backendSecret: backend.backendSecret,
        } as BackendContextConfig,
        uuidBytes(backend.nodeId),
        memoryClock,
      );
      let db: Db;
      let client: SharedJazzClient;
      try {
        db = context.openBackendAccount({
          issuer: account.identity.issuer,
          user_id: account.identity.subject,
          account_id: account.id,
          claims: {},
          authMode: "external",
        });
        client = await createJazzClientFromDb(db);
      } catch (error) {
        await context.shutdown();
        throw error;
      }
      let closed = false;
      const assertActive = () => {
        if (closed) throw runtimeClosedError("Backend client is closed");
        getBackendAuth(account, registry);
      };
      const userSessionUrl = `${registry.slice(0, -"/accounts".length)}/backend/user-session`;
      // A user's store opens with this client's app and permissions: refuse
      // when they aren't the ones the main backend publishes (jazz#5808).
      // Unchecked when either side names no bundle:
      // an older main backend, or compiled engine policies instead of a
      // jazz.permissions.json.
      const checkScope = (method: string) => {
        assertActive();
        if (!config.host && !transport) throw notTrusted(method);
        const published = config.host ? config.host.bundle() : servedBundle;
        if (
          published !== undefined &&
          config.permissionsBundle !== undefined &&
          published !== config.permissionsBundle
        ) {
          throw bundleMismatch(method, config.permissionsBundle, published);
        }
      };
      const resolveSession = async (
        method: "forUser" | "withAttribution",
        target: UserContext,
      ): Promise<Session> => {
        checkScope(method);
        if (!target || typeof target !== "object" || "identity" in target)
          return sessionOfRequest(target, method, config.host?.appId ?? servedAppId);
        if (
          !Object.hasOwn(target, "userId") ||
          Object.keys(target).some((key) => key !== "userId" && key !== "claims")
        )
          throw new TypeError(`${method}: expected { userId, claims? }`);
        const id = target.userId;
        if (typeof id !== "string" || !id)
          throw new Error(
            `${method}: pass the user's id, as the main backend's authenticate names it`,
          );
        const copied = copyUserClaims(target.claims, method);
        if (config.host) {
          const session = await config.host.userSession({ userId: id, claims: copied }, method);
          checkScope(method);
          return session;
        }
        if (!transport) throw notTrusted(method);
        const response = await transport.fetch(userSessionUrl, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ userId: id }),
        });
        if (response.status === 404) {
          const body = (await response.json().catch(() => null)) as {
            code?: unknown;
          } | null;
          if (body?.code === "no_account") throw new NoJazzAccountError(id, method);
        }
        if (!response.ok) {
          const reason =
            response.status === 403 ? ` (identity_not_authorized: ${id} was revoked)` : "";
          throw Object.assign(
            new Error(`${method}: the main backend answered ${response.status}${reason}`),
            { status: response.status },
          );
        }
        const { account, issuer } = (await response.json().catch(() => ({}))) as {
          account?: unknown;
          issuer?: unknown;
        };
        if (typeof account !== "string" || typeof issuer !== "string")
          throw new Error(`${method}: the main backend's answer names no account`);
        checkScope(method);
        return { account_id: account, issuer, user_id: id, claims: copied, authMode: "external" };
      };
      const backendClient = attachSubscriptionStore(
        {
          db,
          flush() {
            assertActive();
            context.flush();
          },
          async forUser(user: UserContext) {
            return context.forSession(await resolveSession("forUser", user));
          },
          async withAttribution(user: UserContext) {
            return context.withAttributionForSession(await resolveSession("withAttribution", user));
          },
          get session(): PublicSession | null {
            return client.session;
          },
          async shutdown(options?: { waitForSync?: boolean }) {
            await client.shutdown(options);
            closed = true;
            await context.shutdown();
          },
        },
        getSubscriptionStore(client),
      );
      serverDemand.set(backendClient, {
        needsServer: () => context.needsServer(),
        onServerDemand: (listener) => context.onServerDemand(listener),
        userSessionsEnded: (user) => context.userSessionsEnded(user),
      });
      return backendClient;
    },
  });
  // A backend session syncs with its core, which admits only the app's
  // backend: a guest there would be refused. A guest syncs with the app's own
  // endpoint, from a session opened there.
  const refuseGuest =
    <Args extends unknown[]>(operation: string, switchTo: (...args: Args) => Promise<void>) =>
    (...args: Args): Promise<void> =>
      owned.getSnapshot().account?.identity.issuer === "urn:jazz:system"
        ? Promise.reject(
            new Error(
              `${operation}() on a backend session is not supported yet: open a session at the app's /jazz endpoint for a device account`,
            ),
          )
        : switchTo(...args);
  const owned = session;
  const guarded: SessionCore<JazzClient> = Object.freeze({
    ...owned,
    createLocalFirst: refuseGuest("createDeviceAccount", owned.createLocalFirst),
    restoreLocalFirst: refuseGuest("restoreDeviceAccount", (key: string) => {
      appKeys.add(key);
      return owned.restoreLocalFirst(key);
    }),
  });
  if (signInAsUser) {
    try {
      await guarded.loginWithBackend();
    } catch (error) {
      await guarded.close();
      // Only a refusal means the credential isn't trusted; an outage stays itself.
      if ((error as { status?: number }).status !== 401) throw error;
      throw new Error(
        "createJazzClient: the main backend trusts this backend client's credential neither as a trusted machine nor as a user (see trustWorkload in its backendClients)",
        { cause: error },
      );
    }
  }
  return guarded;
}

const serverDemand = new WeakMap<
  object,
  {
    needsServer(): boolean;
    onServerDemand(listener: () => void): () => void;
    userSessionsEnded(user: { issuer: string; subject: string }): void;
  }
>();

/**
 * Whether app work on a backend client's `Db`s needs its server now: a live
 * subscription, an open transaction, a read at the remote tier, or a write
 * the server hasn't decided yet. Not part of the public API.
 */
export function backendNeedsServer(client: JazzClient): boolean {
  const demand = serverDemand.get(client);
  if (!demand) throw new Error("backendNeedsServer: not a backend client");
  return demand.needsServer();
}

/**
 * Call `listener`, synchronously, whenever app work starts on a backend
 * client's `Db`s that needs its server, before that work waits for the
 * connection. Returns an unsubscribe. Not part of the public API.
 */
export function onBackendServerDemand(client: JazzClient, listener: () => void): () => void {
  const demand = serverDemand.get(client);
  if (!demand) throw new Error("onBackendServerDemand: not a backend client");
  return demand.onServerDemand(listener);
}

/**
 * The server ended `user`'s sessions so far: a backend client's next
 * `forUser` for them opens another connection. Not part of the public API.
 */
export function backendUserSessionsEnded(
  client: JazzClient,
  user: { issuer: string; subject: string },
): void {
  serverDemand.get(client)?.userSessionsEnded(user);
}
