import { clientScope } from "./client-scope.js";
import { selfSignedClientProofFromConfig } from "./self-signed-client-proof.js";
import { endsVerificationWait } from "./auth-state.js";
import { shippedMigrations, type ClientMigrations } from "./client-migrations.js";
import type { BrowserWorkerInitOptions } from "./native-runtime/browser-worker-protocol.js";
import { JazzClient, type ConnectRuntimeOptions } from "./client.js";
import { loadWasmModule, type WasmModule } from "./wasm-loader.js";
import { wasmVariantFor, workerRuntimeSourcesFor } from "./wasm-variant.js";
import { textAnchorsFrom, type TextAnchors } from "./text-anchors.js";
import type { AppContext } from "./context.js";
import { resolveDefaultPersistentDbName, type DbConfig } from "./db.js";
import { getTrustedReservedSession, setTrustedReservedSession } from "./db-internal-session.js";
import {
  RuntimeSource,
  type BrowserWorkerConnection,
  type BrowserWorkerConnectionContext,
  type BrowserFollowerConnection,
  type BrowserFollowerConnectionContext,
  type EarlyBrowserWorkerConnection,
  type RuntimeClientContext,
  type RuntimeTelemetryContext,
  type RuntimeTokenOptions,
} from "./runtime-source.js";
import {
  NativeRuntimeAdapter,
  type SlowQueryLogOptions,
} from "./native-runtime/native-runtime-adapter.js";
import type { NativeSelfSignedClientProof } from "./native-runtime/native-codec.js";
import {
  SharedBrowserForegroundNodeLease,
  SharedBrowserWorkerConnection,
} from "./native-runtime/browser-shared-worker-connection.js";
import { AttachedBrowserWorkerConnection } from "./native-runtime/attached-browser-worker-connection.js";
import { MessagePortBrowserFollowerConnection } from "./native-runtime/browser-follower-connection.js";
import { installWasmTelemetry } from "./sync-telemetry.js";
import {
  ANONYMOUS_JWT_ISSUER,
  internalSessionFromVerifiedReservedJwtPayload,
  LOCAL_FIRST_JWT_ISSUER,
  parseJwtPayload,
  resolveClientInternalSessionSync,
} from "./client-session.js";
import type { WasmSchema } from "../drivers/types.js";
import { httpUrlToWs } from "./url.js";
import { isBrowserPhysicalDatabaseBusyError } from "./browser-physical-database-epoch.js";
import { authorBytesForSession } from "./author-id.js";
import {
  createBrowserAuthSessionKey,
  createBrowserStorageOwner,
  createBrowserWorkerFingerprint,
} from "./browser-worker-config.js";
import { getRuntimeSchemaCacheKey, getWorkerAdmissionSchemaKey } from "../drivers/schema-wire.js";
import { randomNodeUuidBytes } from "./runtime-entropy.js";
import { buildEncryption, compiledBindings } from "../encryption/build.js";
import { browserPrivateStore } from "../encryption/browser-store.js";
import { resolveSchemaSource } from "../schema-source.js";
import { declaredEntries, declaresEncryption } from "../encryption/plain-schema.js";
import { Encryption } from "../encryption/index.js";
import { accountConfigBearer } from "../accounts/config-capability.js";
import { bearerWebSocket } from "./credentialed-transport.js";
import type { WebSocketConstructor } from "./native-runtime/websocket.js";

const DEFAULT_WASM_LOG_LEVEL = "warn";

function setGlobalWasmLogLevel(level?: DbConfig["logLevel"]): void {
  (globalThis as any).__JAZZ_WASM_LOG_LEVEL = level ?? DEFAULT_WASM_LOG_LEVEL;
}

function sessionFromConfig(config: DbConfig) {
  return resolveClientInternalSessionSync({
    ...config,
    trustedReservedSession: getTrustedReservedSession(config),
  });
}

/**
 * Admit the identity carried by a same-origin inspector attachment.
 *
 * The session is used only to bind the main-thread peer to the host worker's
 * identity. Reserved-issuer tokens remain fail-closed: the native constructor
 * verifies the self-signed proof and audience before this peer can open.
 */
export function trustAttachedBrowserWorkerSession(config: DbConfig): void {
  const attachedSession = config.runtimeSources?.browserWorkerSession;
  if (!config.runtimeSources?.browserWorkerPort || !attachedSession) return;

  const payload = parseJwtPayload(config.jwtToken ?? "");
  const authMode =
    payload?.iss === LOCAL_FIRST_JWT_ISSUER
      ? "device-account"
      : payload?.iss === ANONYMOUS_JWT_ISSUER
        ? "anonymous"
        : null;
  if (!authMode) return;

  const tokenSession = internalSessionFromVerifiedReservedJwtPayload(payload ?? {}, authMode);
  if (
    !tokenSession ||
    tokenSession.issuer !== attachedSession.issuer ||
    tokenSession.user_id !== attachedSession.user_id ||
    tokenSession.authMode !== attachedSession.authMode
  ) {
    throw new Error("Attached browser worker session does not match its identity token");
  }

  // Claims come from the token, not the cross-realm session object. The native
  // open below verifies the token before accepting this author.
  setTrustedReservedSession(config, tokenSession);
}

function runtimeAuthorFromConfig(config: DbConfig) {
  const session = sessionFromConfig(config);
  if (session) return session;

  // A sessionless default runtime may be an explicitly trusted admin open. Its
  // raw config still needs a syntactically valid, untrusted author because the
  // native constructor validates that input before its separate admin ABI
  // derives SYSTEM. This placeholder never becomes the runtime's author.
  if (config.adminSecret) {
    return { issuer: "https://jazz.invalid", user_id: "backend-open" };
  }
  throw new Error("Default runtime requires a verified session or admin credential");
}

function isBackendRuntime(config: DbConfig): boolean {
  return !sessionFromConfig(config) && Boolean(config.adminSecret);
}

export { selfSignedClientProofFromConfig };

/**
 * The app id a client's end-to-end encryption domain and private-store scope
 * use: the one its device account was founded under (the app's real id,
 * learned from its backend, so a browser shares keys with the app's Node
 * and native clients), else its client scope.
 */
function encryptionDomain(config: DbConfig): string {
  return config.localFirstFounding ?? clientScope(config);
}

function initialSyncFlushEvery(config: DbConfig): number {
  const value = config.initialSyncFlushEvery ?? 512;
  if (!Number.isSafeInteger(value) || value < 1) {
    throw new Error("initialSyncFlushEvery must be a positive integer");
  }
  return value;
}

function browserWorkerRuntimeSources(config: DbConfig): DbConfig["runtimeSources"] {
  // The bundled SharedWorker contains wasm-bindgen glue for both builds and
  // ships each matching binary beside it. Let wasm-bindgen resolve that
  // worker-local pair. Passing the page bundle's `jazz-wasm` URL here can
  // cross versions during a rebuild or cache transition, leaving a new binary
  // to instantiate against old worker glue. The sources name the build the
  // page loads, so its worker loads the same one.
  return workerRuntimeSourcesFor(config);
}

export class DefaultRuntimeSource extends RuntimeSource<DbConfig> {
  override readonly supportsBrowserWorker = true;
  private module: WasmModule | null = null;
  private ownerRuntime: NativeRuntimeAdapter | null = null;

  private get wasmModule(): WasmModule {
    if (!this.module) {
      throw new Error("Default runtime source is not loaded");
    }
    return this.module;
  }

  /** The end-to-end encryption runtime built for this tab's account, for an app that declares encryption. */
  private encryption:
    | {
        runtime: import("../encryption/private-store.js").StoreTarget;
        store: import("../encryption/private-store.js").PrivateStore;
        accountSecret?: () => string | undefined;
        app: import("../schema-source.js").SchemaSourceInput;
      }
    | undefined;

  override async load(config: DbConfig): Promise<void> {
    this.module ??= await loadWasmModule(config.runtimeSources, wasmVariantFor(config));
    if (config.encryption && !this.encryption) {
      if (!config.accountId) {
        throw new Error("End-to-end encryption needs an account: sign in before opening the app");
      }
      if (!declaresEncryption(config.encryption.app)) return;
      const host = this.module.EncryptionRuntime;
      if (!host) {
        throw new Error(
          "The WASM runtime does not support encrypted apps; rebuild the matching Jazz WASM artifact",
        );
      }
      const secret = config.encryption.accountSecret?.();
      const built = await buildEncryption({
        host,
        app: config.encryption.app,
        appId: encryptionDomain(config),
        environment: config.env ?? "dev",
        accountId: config.accountId,
        deviceAccountSecret: secret,
        store: config.encryption.store ?? browserPrivateStore(),
        addCreatorAsMember: config.encryption.addCreatorAsMember,
      });
      this.encryption = {
        ...built,
        accountSecret: config.encryption.accountSecret,
        app: config.encryption.app,
      };
    }
  }

  override encryptionHandle(): Encryption | undefined {
    return this.ownerRuntime?.encryptionHandle();
  }

  override admitConfig(config: DbConfig): void {
    trustAttachedBrowserWorkerSession(config);
  }

  override createClient({
    config,
    schema,
    migrations,
    onAuthFailure,
    onAuthRestored,
    foregroundNodeLease,
  }: RuntimeClientContext<DbConfig>): JazzClient {
    setGlobalWasmLogLevel(config.logLevel);

    const runtimeOptions: ConnectRuntimeOptions = {
      onAuthFailure,
      onAuthRestored,
    };

    const session = sessionFromConfig(config);
    const selfSignedClientProof = selfSignedClientProofFromConfig(config, session);
    const backendMode = isBackendRuntime(config);
    // The persistent worker owns durable recovery. A foreground runtime owns
    // only its live optimistic writes, so every new runtime needs a fresh node
    // identity. Reusing a deterministic node across independently opened tabs
    // would let their fresh HLC registers mint the same TxId before either has
    // observed the other's first commit.
    const node = foregroundNodeLease?.node.slice() ?? randomNodeUuidBytes();
    const author = authorBytesForSession(runtimeAuthorFromConfig(config));
    const flushEvery = initialSyncFlushEvery(config);
    const browserMode = isPersistentBrowserConfig(config);
    // A user the app's backend signed in with its bearer (a host without
    // cookies): the sync socket carries it, as a browser's carries the cookie.
    const bearer =
      config.cookieSession && config.accountId ? accountConfigBearer(config) : undefined;
    const mainThreadPeerRuntime = this.nativeSchemaView(
      schema,
      node,
      author,
      flushEvery,
      !browserMode,
      selfSignedClientProof,
      backendMode,
      {
        appId: clientScope(config),
        thresholdMs: config.slowQueryThresholdMs,
        // End users see a browser's console: plan and SQL go to debug.
        ...(isBrowserRuntime() ? { consoleDetail: "summary" as const } : {}),
      },
      migrations,
      bearer && config.serverUrl ? bearerWebSocket(config.serverUrl, bearer) : undefined,
      config.subscriptionBacklogRows,
    );
    if (foregroundNodeLease) {
      mainThreadPeerRuntime.seedForegroundTxTimeHighWater(foregroundNodeLease.confirmedTxTime);
    }
    if (browserMode) {
      mainThreadPeerRuntime.setNonDurableClient();
      if (!foregroundNodeLease) {
        throw new Error("Persistent browser runtime requires a foreground node lease");
      }
    }

    const context: AppContext = {
      appId: clientScope(config),
      accountId: config.accountId,
      ...(config.localFirstFounding ? { localFirstFounding: config.localFirstFounding } : {}),
      schema,
      driver: config.driver,
      serverUrl: config.serverUrl,
      env: config.env,
      jwtToken: config.jwtToken,
      cookieSession: config.cookieSession,
      adminSecret: config.adminSecret,
    };
    setTrustedReservedSession(context, getTrustedReservedSession(config));
    return JazzClient.connectWithRuntime(
      this.wrapClientRuntime(mainThreadPeerRuntime, config, schema),
      context,
      runtimeOptions,
    );
  }

  /** Private runtime sources may attach diagnostic reads to their admitted owner. */
  protected wrapClientRuntime(
    runtime: NativeRuntimeAdapter,
    _config: DbConfig,
    _schema: WasmSchema,
  ): NativeRuntimeAdapter {
    return runtime;
  }

  override async acquireBrowserForegroundNodeLease(config: DbConfig) {
    if (!isPersistentBrowserConfig(config)) {
      throw new Error("Browser foreground node leases require persistent browser storage");
    }
    const dbName = resolveDefaultPersistentDbName(config);
    return await SharedBrowserForegroundNodeLease.acquire({
      runtimeSources: browserWorkerRuntimeSources(config),
      dbName,
      storageOwner: createBrowserStorageOwner(config),
    });
  }

  override async acquireForegroundNodeLease(config: DbConfig) {
    if (!isNodeRuntime() || (config.driver?.type ?? "persistent") !== "persistent") {
      return undefined;
    }
    // This guarded dynamic import keeps Node filesystem code out of the path
    // executed by browser/RN bundles while remaining visible to Node test and
    // package tooling.
    const { acquireNodeForegroundNodeLease } =
      await import("./native-runtime/node-foreground-node-lease.js");
    return await acquireNodeForegroundNodeLease({
      appId: clientScope(config),
      env: config.env ?? "dev",
      authScope: createBrowserAuthSessionKey(config),
    });
  }

  override createBrowserWorkerConnection(
    context: BrowserWorkerConnectionContext<DbConfig>,
  ): BrowserWorkerConnection {
    const { config, schema, client } = context;
    const runtime = client.getRuntime();
    if (!(runtime instanceof NativeRuntimeAdapter)) {
      throw new Error("Browser worker connections require the native runtime adapter");
    }
    const callbacks = workerConnectionCallbacks(runtime, context);
    if (isBackendRuntime(config)) {
      throw new Error(
        "Persistent browser workers require a verified client session, not backend credentials",
      );
    }
    const dbName = resolveDefaultPersistentDbName(config);
    if (config.runtimeSources?.browserWorkerPort) {
      return new AttachedBrowserWorkerConnection(
        runtime,
        config.runtimeSources.browserWorkerPort,
        sessionFromConfig(config)?.claims ?? {},
        dbName,
        callbacks,
        config.runtimeSources.inspectorBinding,
      );
    }
    const request = this.browserWorkerRequest(config, schema, runtime.migrations);
    return new SharedBrowserWorkerConnection(
      runtime,
      request.options,
      request.fingerprint,
      callbacks,
    );
  }

  /**
   * Connect to the worker before this page's runtime exists: the worker
   * admits the tab, opens the store and dials the server while the page
   * loads its own runtime. `adopt` hands the connection to the client the
   * page then makes, only if that client would connect with exactly the
   * same request; otherwise it shuts this one down, and the client connects
   * as usual.
   */
  override startBrowserWorkerConnection(
    config: DbConfig,
    schema: WasmSchema,
  ): EarlyBrowserWorkerConnection<DbConfig> | undefined {
    if (config.runtimeSources?.browserWorkerPort) return undefined;
    const request = this.browserWorkerRequest(
      config,
      schema,
      shippedMigrations(schema),
      config.encryption && declaresEncryption(config.encryption.app)
        ? config.encryption.app
        : undefined,
    );
    let provide!: (runtime: NativeRuntimeAdapter) => void;
    let refuse!: (error: Error) => void;
    const runtime = new Promise<NativeRuntimeAdapter>((resolve, reject) => {
      provide = resolve;
      refuse = reject;
    });
    runtime.catch(() => undefined);
    // The follower installs these once the runtime is attached: by then the
    // adopting client's own are in place. A failure before then is kept by
    // the connection and reported by its `ready()`.
    let target: WorkerConnectionCallbacks | null = null;
    // Another deployment's worker still held the store when this one asked,
    // and nothing asks again on this connection.
    let foundStoreBusy = false;
    const relay: WorkerConnectionCallbacks = {
      onAuthFailure: (reason, message) => target?.onAuthFailure(reason, message),
      onAuthRestored: () => target?.onAuthRestored(),
      onExplicitOfflineChange: (offline) => target?.onExplicitOfflineChange?.(offline),
      onRemoteLinkChange: (state, link) => target?.onRemoteLinkChange?.(state, link),
      onFailure: (error) => {
        foundStoreBusy ||= isBrowserPhysicalDatabaseBusyError(error);
        target?.onFailure(error);
      },
      onStorageReset: (resetId) => target?.onStorageReset?.(resetId),
      onStorageInvalidated: () => target?.onStorageInvalidated?.(),
      onNewerBuild: () => target?.onNewerBuild?.(),
    };
    const connection = new SharedBrowserWorkerConnection(
      runtime,
      request.options,
      request.fingerprint,
      relay,
    );
    const schemaKey = getRuntimeSchemaCacheKey(schema);
    let settled = false;
    let adopted = false;
    const shutdown = async () => {
      if (adopted) return;
      if (!settled) {
        settled = true;
        refuse(new Error("The early worker connection was not adopted"));
      }
      await connection.shutdown();
    };
    return {
      schemaKey,
      adopt: (context) => {
        if (settled) return undefined;
        const client = context.client.getRuntime();
        if (
          !(client instanceof NativeRuntimeAdapter) ||
          // The page has got its lease since: the store is free now.
          foundStoreBusy ||
          getRuntimeSchemaCacheKey(context.schema) !== schemaKey ||
          !sameWorkerRequest(
            this.browserWorkerRequest(context.config, context.schema, client.migrations),
            request,
          )
        ) {
          void shutdown();
          return undefined;
        }
        settled = true;
        adopted = true;
        target = workerConnectionCallbacks(client, context);
        provide(client);
        return connection;
      },
      shutdown,
    };
  }

  /** What this tab sends the worker to connect: its options and their fingerprint. */
  private browserWorkerRequest(
    config: DbConfig,
    schema: WasmSchema,
    migrations: ClientMigrations | undefined,
    encryptionApp = this.encryption?.app,
  ): { options: BrowserWorkerInitOptions; fingerprint: string } {
    const session = sessionFromConfig(config);
    const selfSignedClientProof = selfSignedClientProofFromConfig(config, session);
    if (isBackendRuntime(config)) {
      throw new Error(
        "Persistent browser workers require a verified client session, not backend credentials",
      );
    }
    const dbName = resolveDefaultPersistentDbName(config);
    const author = authorBytesForSession(runtimeAuthorFromConfig(config));
    return {
      options: {
        runtimeSources: browserWorkerRuntimeSources(config),
        schema,
        dbName,
        author,
        selfSignedClientProof,
        initialSyncFlushEvery: initialSyncFlushEvery(config),
        migrations,
        appId: clientScope(config),
        slowQueryThresholdMs: config.slowQueryThresholdMs,
        ...(config.subscriptionBacklogRows === undefined
          ? {}
          : { subscriptionBacklogRows: config.subscriptionBacklogRows }),
        storageOwner: createBrowserStorageOwner(config),
        authSessionKey: createBrowserAuthSessionKey(config),
        serverUrl: config.serverUrl
          ? httpUrlToWs(config.serverUrl, clientScope(config))
          : undefined,
        authJson: JSON.stringify(browserWorkerTransportAuth(config)),
        sessionClaims: session?.claims ?? {},
        logLevel: config.logLevel,
        telemetryCollectorUrl: config.telemetryCollectorUrl,
        // The worker holds and relays sealed rows and no keys: the tabs hold them.
        ...(encryptionApp
          ? {
              keyless: {
                bindings: compiledBindings(encryptionApp),
                environment: config.env ?? "dev",
                ...(config.localFirstFounding ? { domain: config.localFirstFounding } : {}),
              },
            }
          : {}),
      },
      fingerprint: createBrowserWorkerFingerprint(
        { ...config, runtimeSources: browserWorkerRuntimeSources(config) },
        dbName,
        getWorkerAdmissionSchemaKey(schema),
      ),
    };
  }

  override createBrowserFollowerConnection({
    config,
    client,
    port,
    onAuthFailure,
    onAuthRestored,
    onExplicitOfflineChange,
    onRemoteLinkChange,
    onFailure,
  }: BrowserFollowerConnectionContext<DbConfig>): BrowserFollowerConnection {
    const runtime = client.getRuntime();
    if (!(runtime instanceof NativeRuntimeAdapter)) {
      throw new Error("Browser follower connections require the native runtime adapter");
    }
    ({ onRemoteLinkChange, onFailure } = relayWorkerLink(runtime, onRemoteLinkChange, onFailure));
    const sessionClaims = sessionFromConfig(config)?.claims ?? {};
    const connection = new MessagePortBrowserFollowerConnection(
      runtime,
      port,
      sessionClaims,
      null,
      {
        onAuthFailure,
        onAuthRestored,
        onExplicitOfflineChange,
        onRemoteLinkChange,
        onFailure,
      },
    );
    connection.updateAuth(JSON.stringify(browserWorkerTransportAuth(config)), sessionClaims);
    return connection;
  }

  private nativeSchemaView(
    schema: WasmSchema,
    node: Uint8Array,
    author: Uint8Array,
    flushEvery: number,
    historyComplete: boolean,
    selfSignedClientProof?: NativeSelfSignedClientProof,
    backendMode = false,
    slowQueryLog?: SlowQueryLogOptions,
    migrations?: ClientMigrations,
    webSocket?: WebSocketConstructor,
    subscriptionBacklogRows?: number,
  ): NativeRuntimeAdapter {
    if (!this.ownerRuntime || this.ownerRuntime.isClosed()) {
      const encryption = this.encryption;
      // The encryption runtime is built in `load` (it waits on the private
      // store) and given to the first owner runtime, which owns it from then
      // on. A runtime opened here after that one closed would have none, and
      // building another cannot happen in this synchronous path: say so,
      // rather than fail later with the wasm runtime's "not ready". Each
      // `createDb` has its own source, so a new client is the way back.
      if (this.ownerRuntime && encryption) {
        throw new Error(
          "This database's runtime closed, and its encryption runtime with it: open a new client to use an encrypted app again",
        );
      }
      this.ownerRuntime = new NativeRuntimeAdapter(
        this.wasmModule.WasmDb,
        schema,
        node,
        author,
        1,
        historyComplete,
        {
          initialSyncFlushEvery: flushEvery,
          selfSignedClientProof,
          backendMode,
          slowQueryLog,
          subscriptionBacklogRows,
          migrations,
          webSocket,
          ...(encryption
            ? {
                encryption: {
                  runtime: encryption.runtime,
                  store: encryption.store,
                  createHandle: (native, stateChanges) =>
                    new Encryption(native, {
                      accountSecret: encryption.accountSecret,
                      stateChanges,
                    }),
                },
                plainEntries: declaredEntries(resolveSchemaSource(encryption.app)),
              }
            : {}),
        },
      );
      return this.ownerRuntime;
    }
    return Object.keys(schema).length === 0
      ? this.ownerRuntime
      : this.ownerRuntime.registerSchemaView(schema, migrations);
  }

  override installTelemetry({
    config,
    collectorUrl,
    runtimeThread,
  }: RuntimeTelemetryContext<DbConfig>): (() => void) | null {
    return installWasmTelemetry({
      wasmModule: this.wasmModule,
      collectorUrl,
      runtimeThread,
    });
  }

  override textAnchors(): TextAnchors {
    return textAnchorsFrom(this.wasmModule);
  }

  override mintAnonymousToken(options: RuntimeTokenOptions): string {
    return this.wasmModule.mintAnonymousToken(
      options.secret,
      options.audience,
      options.ttlSeconds,
      options.nowSeconds,
    );
  }
}

function isBrowserRuntime(): boolean {
  return typeof window !== "undefined" && typeof Worker !== "undefined";
}

function isNodeRuntime(): boolean {
  return typeof process !== "undefined" && Boolean(process.versions?.node);
}

function isPersistentBrowserConfig(config: DbConfig): boolean {
  return isBrowserRuntime() && (config.driver?.type ?? "persistent") === "persistent";
}

/** @internal A client relay never acquires the application's admin capability. */
export function browserWorkerTransportAuth(config: DbConfig): Record<string, unknown> {
  return {
    jwt_token: config.jwtToken ?? null,
    // The namespace a device account was founded under, stated beside its
    // token for the app's backend to vouch for (`local_first_founding`).
    ...(config.jwtToken && config.localFirstFounding
      ? { local_first_founding: config.localFirstFounding }
      : {}),
    // Dev/deployment credentials may coexist with a user session in DbConfig.
    // Sending them here would override JWT admission at the server and remove
    // this connection's scope-isolated client-relay capability.
    ...(config.cookieSession ? { backend_session: config.cookieSession } : {}),
  };
}

/**
 * The callbacks of one connection to the shared worker, also telling the
 * tab's runtime the worker's server link: a tab has no link of its own, and
 * its encryption is online only while the worker is connected. A connection
 * that fails takes its link with it, as does one that replaced it.
 *
 * @internal Exported for tests.
 */
type WorkerConnectionCallbacks = Omit<
  BrowserWorkerConnectionContext<DbConfig>,
  "config" | "schema" | "client"
>;

/** `context`'s callbacks, as the worker connection of `runtime` reports to them. */
function workerConnectionCallbacks(
  runtime: NativeRuntimeAdapter,
  context: BrowserWorkerConnectionContext<DbConfig>,
): WorkerConnectionCallbacks {
  const { onRemoteLinkChange, onFailure } = relayWorkerLink(
    runtime,
    context.onRemoteLinkChange,
    context.onFailure,
  );
  // The worker holds the link: what it says of the server's refusal reaches
  // this tab's encryption handle too, so its ready() ends at once.
  return {
    onAuthFailure: (reason, message) => {
      if (endsVerificationWait(reason)) runtime.noteAuthRefused(message || reason);
      context.onAuthFailure(reason, message);
    },
    onAuthRestored: () => {
      runtime.noteAuthRestored();
      context.onAuthRestored();
    },
    onExplicitOfflineChange: context.onExplicitOfflineChange,
    onRemoteLinkChange,
    onFailure,
    onStorageReset: context.onStorageReset,
    onStorageInvalidated: context.onStorageInvalidated,
    onNewerBuild: context.onNewerBuild,
  };
}

/** Whether two worker requests are the same, as the worker receives them (structured clone). */
function sameWorkerRequest(
  a: { options: BrowserWorkerInitOptions; fingerprint: string },
  b: { options: BrowserWorkerInitOptions; fingerprint: string },
): boolean {
  if (a.fingerprint !== b.fingerprint) return false;
  try {
    return stableJson(a.options) === stableJson(b.options);
  } catch {
    // A value JSON can't hold: not known to be the same.
    return false;
  }
}

function stableJson(value: unknown): string {
  return JSON.stringify(value, (_key, inner: unknown) => {
    if (inner instanceof Uint8Array) return { bytes: Array.from(inner) };
    if (inner && typeof inner === "object" && !Array.isArray(inner)) {
      const prototype = Object.getPrototypeOf(inner);
      if (prototype !== Object.prototype && prototype !== null) {
        throw new Error("not plain data");
      }
      return Object.fromEntries(
        Object.keys(inner)
          .sort()
          .map((key) => [key, (inner as Record<string, unknown>)[key]]),
      );
    }
    if (typeof inner === "function") throw new Error("not plain data");
    return inner;
  });
}

export function relayWorkerLink(
  runtime: NativeRuntimeAdapter,
  onRemoteLinkChange: BrowserWorkerConnectionContext["onRemoteLinkChange"],
  onFailure: BrowserWorkerConnectionContext["onFailure"],
): Pick<BrowserWorkerConnectionContext, "onRemoteLinkChange" | "onFailure"> {
  const connection = {};
  runtime.noteWorkerConnection(connection);
  return {
    onRemoteLinkChange: (state, link) => {
      if (link) runtime.noteWorkerLink(connection, link);
      onRemoteLinkChange?.(state, link);
    },
    onFailure: (error) => {
      runtime.forgetWorkerLink(connection);
      onFailure(error);
    },
  };
}
