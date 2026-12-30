import { shippedMigrations } from "../client-migrations.js";
import { copyAccountConfigAdmission } from "../../accounts/config-capability.js";
import { getRuntimeSchemaCacheKey } from "../../drivers/schema-wire.js";
import type { WasmSchema } from "../../drivers/types.js";
import { setCredentialRenewal } from "../client.js";
import type { AuthUpdate, JazzClient, MutationErrorEvent } from "../client.js";
import type { DbConfig, DbPhase } from "../db.js";
import type { Session } from "../context.js";
import type { ForegroundNodeLease, RuntimeSource } from "../runtime-source.js";
import { resolveTelemetryCollectorUrlFromEnv } from "../sync-telemetry.js";
import type { AuthFailureReason } from "../auth-state.js";
import { getTrustedReservedSession, setTrustedReservedSession } from "../db-internal-session.js";
import type { RemoteLinkState } from "../remote-link-state.js";
import {
  CONNECTING,
  LOCAL_ONLY,
  offlineLink,
  syncStatus,
  NO_UPLOADS,
  type LinkStatus,
  type SyncStatus,
} from "../sync-status.js";

function shouldBypassLocalPolicies(config: DbConfig): boolean {
  return !!config.adminSecret;
}

function stripSchemaPolicies(schema: WasmSchema): WasmSchema {
  return Object.fromEntries(
    Object.entries(schema).map(([tableName, tableSchema]) => [
      tableName,
      {
        ...tableSchema,
        policies: undefined,
      },
    ]),
  ) as WasmSchema;
}

const policyStrippedSchemaCache = new WeakMap<WasmSchema, WasmSchema>();

function getPolicyStrippedSchema(schema: WasmSchema): WasmSchema {
  const cached = policyStrippedSchemaCache.get(schema);
  if (cached) return cached;

  const strippedSchema = stripSchemaPolicies(schema);
  policyStrippedSchemaCache.set(schema, strippedSchema);
  return strippedSchema;
}

/** Readiness required by an operation, independent of read or write tiers.
 * `runtime` admits local work, including browser worker initialization.
 * `upload` also waits out an explicit disconnect, but never for the server
 * link itself: a write's Global wait holds through an outage or a credential
 * refusal something renews, and only the runtime's wait decides when it
 * ends (#3923).
 * `server` also waits for the configured server transport to be available.
 */
export type ConnectionRequirement = "runtime" | "upload" | "server";

export interface ConnectionManagerClientInput {
  schemaKey: string;
  schema: WasmSchema;
  client: JazzClient;
}

/** The narrow part of Db needed by connection managers. */
export interface DbForConnection {
  readonly config: DbConfig;
  readonly runtimeSource: RuntimeSource<any>;
  /**
   * The Db's lifecycle phase (see `DbPhase`). `closing` and `closed` are
   * final: a manager stops recovering its connection then.
   */
  readonly phase: DbPhase;
  /**
   * Whether the Db, still `open`, waits for its pending writes to upload
   * before a graceful shutdown. It takes no new work, but its connection must
   * keep (re)connecting for that upload. If the wait fails, the Db is
   * plainly open again.
   */
  readonly draining: boolean;
  markUnauthenticated(reason: AuthFailureReason): void;
  /** Whether something renews the credential after this refusal. */
  renewsCredential?(reason: AuthFailureReason): boolean;
  clearAuthError(): void;
  onMutationError(event: MutationErrorEvent): void;
  /** Enables Inspector-local reads after the worker's authenticated receipt. */
  enableAuthenticatedInspectorLocalReads(physicalDbName: string): void;
  /**
   * Revokes an Inspector attachment receipt when its worker connection is no
   * longer current. A new generation must authenticate itself again.
   */
  clearAuthenticatedInspectorLocalReads(): void;
}

/**
 * Owns the single runtime client and schema associated with a Db.
 *
 * Platform-specific managers extend this boundary with their connection and
 * durability topology; Db remains responsible for the public typed API.
 */
export abstract class ConnectionManager {
  private client: JazzClient | null = null;
  private clientSchema: WasmSchema | null = null;
  private disposeRuntimeTelemetry: (() => void) | null = null;
  private remoteLinkHintBinding: AbortController | null = null;
  private readonly clientCreatedListeners = new Set<() => void>();
  private readonly syncStatusListeners = new Set<() => void>();
  private syncStatusBinding: AbortController | null = null;

  /** Browser managers set this during their asynchronous bootstrap. */
  protected foregroundNodeLease: ForegroundNodeLease | undefined;

  protected constructor(protected readonly host: DbForConnection) {}

  abstract start(): Promise<void>;

  /** The schema {@link openStoredWrites} opened the store with. */
  private storedSchema?: WasmSchema;

  /**
   * Open now a store that may hold writes an earlier run couldn't upload. If
   * it can't be opened, this doesn't throw: the app keeps its session, so its
   * user can still sign out. Each use of the Db and each wait for its writes
   * tries again, and throws what is wrong.
   */
  openStoredWrites(schema: WasmSchema): void {
    this.storedSchema = schema;
    try {
      this.getClient(schema);
    } catch (error) {
      console.error(error);
    }
  }

  /** Whether the store that may hold unsent writes couldn't be opened so far. */
  storeUnopened(): boolean {
    return this.storedSchema !== undefined && this.client === null;
  }

  /** Throws if the writes to wait for are in a store that can't be opened. */
  private requireStoredWrites(): void {
    if (this.storeUnopened()) this.getClient(this.storedSchema!);
  }

  getClient(schema: WasmSchema): JazzClient {
    const { config, runtimeSource } = this.host;
    const runtimeSchema =
      runtimeSource.supportsPolicyBypass && shouldBypassLocalPolicies(config)
        ? getPolicyStrippedSchema(schema)
        : schema;
    const schemaKey = getRuntimeSchemaCacheKey(runtimeSchema);

    if (this.client) {
      if (!this.clientSchema || getRuntimeSchemaCacheKey(this.clientSchema) !== schemaKey) {
        throw new Error(
          "Db is already initialized with a different schema. Create a separate Db for each schema/app.",
        );
      }
      return this.client;
    }

    this.installRuntimeTelemetry();
    const runtimeConfig = { ...config };
    copyAccountConfigAdmission(config, runtimeConfig);
    // Reserved local-first/anonymous sessions are carried by a package-private
    // capability sidecar, not an enumerable config property. Preserve that
    // capability when isolating the runtime's config object so native opens
    // retain the verified session author used by persistence and transport.
    setTrustedReservedSession(runtimeConfig, getTrustedReservedSession(config));
    const client = runtimeSource.createClient({
      config: runtimeConfig,
      schema: runtimeSchema,
      migrations: shippedMigrations(schema),
      onAuthFailure: (reason) => this.host.markUnauthenticated(reason),
      // Admitted again: the refusal's reason (`db.getAuthState().error`, and
      // the sync status's `authReason`) no longer holds, as `onAuthRestored`
      // clears it for a browser worker's connection.
      onAuthRestored: () => this.host.clearAuthError(),
      foregroundNodeLease: this.foregroundNodeLease,
    });
    // Every rejection, handled ones included: the Db decides which of its
    // listeners asked for which.
    client.onMutationError((event) => this.host.onMutationError(event), { includeHandled: true });
    setCredentialRenewal(client, (reason) => this.host.renewsCredential?.(reason) === true);

    this.client = client;
    this.clientSchema = runtimeSchema;
    this.bindRemoteLinkHint(client);
    this.bindSyncStatus();
    this.onClientCreated({ schemaKey, schema: runtimeSchema, client });
    for (const listener of [...this.clientCreatedListeners]) listener();
    return client;
  }

  getCurrentClient(): JazzClient | null {
    return this.client;
  }

  getRuntimeSchema(): WasmSchema | null {
    return this.client?.getSchema() ?? null;
  }

  protected get clientEntry(): ConnectionManagerClientInput | null {
    if (!this.client || !this.clientSchema) return null;
    return {
      schemaKey: getRuntimeSchemaCacheKey(this.clientSchema),
      schema: this.clientSchema,
      client: this.client,
    };
  }

  protected onClientCreated(_input: ConnectionManagerClientInput): void {}

  abstract ensureReady(requirement: ConnectionRequirement, signal?: AbortSignal): Promise<void>;

  abstract shouldDeferSubscriptionStart(requirement: ConnectionRequirement): boolean;

  /** True only after the application explicitly called Db.disconnect(). */
  abstract isExplicitlyOffline(): boolean;
  private readonly explicitOfflineListeners = new Set<(offline: boolean) => void>();

  /** Observe confirmed host transitions, never inferred transport failures. */
  onExplicitOfflineChange(listener: (offline: boolean) => void, signal: AbortSignal): void {
    if (signal.aborted) return;
    this.explicitOfflineListeners.add(listener);
    signal.addEventListener("abort", () => this.explicitOfflineListeners.delete(listener), {
      once: true,
    });
  }

  protected publishExplicitOfflineState(): void {
    const offline = this.isExplicitlyOffline();
    for (const listener of [...this.explicitOfflineListeners]) listener(offline);
  }

  /** Resolves when that explicit offline state is cleared. */
  abstract waitForReconnect(signal?: AbortSignal): Promise<void>;

  /**
   * Live reachability of the configured server. Only `ReadTier.LocalFirst`
   * reads with a `firstLoadRemoteWaitMs` consult it, to decide whether their
   * first load may wait (bounded by that timeout) for a remote answer.
   */
  remoteLinkState(): RemoteLinkState {
    const { config, runtimeSource } = this.host;
    if (!config.serverUrl && runtimeSource?.nativeConnection?.configured() !== true) return "none";
    if (this.isExplicitlyOffline()) return "unavailable";
    return this.transportLinkState();
  }

  /** The runtime transport's own view, once a server is configured and not explicitly offline. */
  protected transportLinkState(): RemoteLinkState {
    const state = this.getCurrentClient()?.getRuntime().remoteLinkState?.() ?? "connecting";
    // A configured server whose transport has not been requested yet is about
    // to be connected by this manager, not absent.
    return state === "none" ? "connecting" : state;
  }

  /** Observe {@link remoteLinkState} changes, including explicit disconnects. */
  onRemoteLinkStateChange(listener: (state: RemoteLinkState) => void, signal: AbortSignal): void {
    if (signal.aborted) return;
    let published = this.remoteLinkState();
    const check = () => {
      if (signal.aborted) return;
      const state = this.remoteLinkState();
      if (state === published) return;
      published = state;
      listener(state);
    };
    this.onExplicitOfflineChange(check, signal);
    this.onTransportLinkStateChange(check, signal);
  }

  /**
   * Keep the runtime's core read gate informed of {@link remoteLinkState}. The
   * core decides whether a local-first read's first load may wait;
   * this host only reports whether the server is being reached, reachable, or
   * not.
   */
  private bindRemoteLinkHint(client: JazzClient): void {
    this.remoteLinkHintBinding?.abort();
    // Test doubles and runtimes without a core read gate expose no setter.
    const runtime = client.getRuntime?.();
    if (!runtime?.setRemoteLinkHint) return;
    const binding = new AbortController();
    this.remoteLinkHintBinding = binding;
    const report = (state: RemoteLinkState) => {
      if (!binding.signal.aborted) runtime.setRemoteLinkHint?.(state);
    };
    this.onRemoteLinkStateChange(report, binding.signal);
    report(this.remoteLinkState());
  }

  protected onTransportLinkStateChange(listener: () => void, signal: AbortSignal): void {
    if (signal.aborted) return;
    const bind = () => {
      this.getCurrentClient()?.getRuntime().onRemoteLinkStateChange?.(listener, signal);
      listener();
    };
    if (this.getCurrentClient()) {
      bind();
      return;
    }
    // Lifecycle listeners can precede the first query's lazy runtime creation.
    const cancel = () => this.clientCreatedListeners.delete(created);
    const created = () => {
      cancel();
      signal.removeEventListener("abort", cancel);
      if (!signal.aborted) bind();
    };
    this.clientCreatedListeners.add(created);
    signal.addEventListener("abort", cancel, { once: true });
  }

  /** The client the sync status is about: this manager's own, or the one its source shares. */
  private get statusClient(): JazzClient | null {
    return this.client ?? this.host.runtimeSource?.sharedClient?.() ?? null;
  }

  /** Whether this Db's writes reached the server; see {@link SyncStatus}. */
  syncStatus(): SyncStatus {
    const link = this.linkStatus();
    // Without a server, local commits are never uploaded, so none wait.
    if (link.state === "local-only") return syncStatus(link);
    const runtime = this.statusClient?.getRuntime();
    return syncStatus(
      link,
      this.host.runtimeSource?.uploadStatus?.() ?? runtime?.uploadStatus?.() ?? NO_UPLOADS,
      runtime?.lastLinkFailure?.() ?? null,
    );
  }

  /**
   * Ids of `table`'s rows with a write the server has not decided yet, or
   * `null` while no runtime can tell (none created yet, or one without the
   * report): never an empty answer for "unknown".
   */
  pendingUploadRows(table: string): readonly string[] | null {
    const { runtimeSource } = this.host;
    if (runtimeSource?.pendingUploadRows) return runtimeSource.pendingUploadRows(table);
    return this.statusClient?.getRuntime()?.pendingUploadRows?.(table) ?? null;
  }

  /** The upstream connection as the app sees it, including explicit disconnects. */
  linkStatus(): LinkStatus {
    const { config, runtimeSource } = this.host;
    if (!config.serverUrl && runtimeSource?.nativeConnection?.configured() !== true) {
      return LOCAL_ONLY;
    }
    if (this.isExplicitlyOffline()) return offlineLink("disconnected");
    return this.transportLinkStatus();
  }

  /** The transport's own view, once a server is configured and not explicitly offline. */
  protected transportLinkStatus(): LinkStatus {
    const link = this.statusClient?.getRuntime().upstreamLinkStatus?.() ?? CONNECTING;
    // A configured server whose transport has not been requested yet is
    // about to be connected by this manager, not absent.
    return link.state === "local-only" ? CONNECTING : link;
  }

  /**
   * Call `listener` when {@link syncStatus} may have changed, across client
   * replacements. Listeners compare snapshots themselves.
   */
  onSyncStatusChange(listener: () => void, signal: AbortSignal): void {
    if (signal.aborted) return;
    this.syncStatusListeners.add(listener);
    signal.addEventListener(
      "abort",
      () => {
        this.syncStatusListeners.delete(listener);
        if (this.syncStatusListeners.size === 0) this.unbindSyncStatus();
      },
      { once: true },
    );
    this.onExplicitOfflineChange(listener, signal);
    this.bindSyncStatus();
  }

  protected notifySyncStatus(): void {
    for (const listener of [...this.syncStatusListeners]) listener();
  }

  /** Follow the current client's runtime while anyone listens. */
  private bindSyncStatus(): void {
    const { runtimeSource } = this.host;
    const client = this.statusClient;
    if (this.syncStatusBinding || !client || this.syncStatusListeners.size === 0) return;
    const binding = new AbortController();
    this.syncStatusBinding = binding;
    const notify = () => this.notifySyncStatus();
    if (runtimeSource?.onSyncStatusChange) runtimeSource.onSyncStatusChange(notify, binding.signal);
    else client.getRuntime().onSyncStatusChange?.(notify, binding.signal);
    // The client's arrival may already change the status (a recovered
    // pending write, a transport that is now being requested).
    this.notifySyncStatus();
  }

  private unbindSyncStatus(): void {
    this.syncStatusBinding?.abort();
    this.syncStatusBinding = null;
  }

  /**
   * Wait until every write this Db committed so far is accepted or rejected
   * by the server. Like a write's own Global wait, it stays pending through
   * outages and credential renewal and fails only once the link stops for
   * good (#3923). `signal` ends the wait; the writes are unaffected.
   */
  async waitForSync(signal?: AbortSignal): Promise<void> {
    this.requireStoredWrites();
    const runtime = this.getCurrentClient()?.getRuntime();
    if (!runtime || this.linkStatus().state === "local-only") return;
    if (!runtime.waitForPendingWrites) throw new Error("Runtime does not support waiting for sync");
    await runtime.waitForPendingWrites("global", {
      throughOutage: true,
      signal,
      sync: {},
    });
  }

  /**
   * Browser worker followers learn the namespace-wide explicit-offline state
   * during their initial handshake. Other runtimes already have a synchronous
   * state snapshot, so they deliberately return `null`: tier choice must not
   * gain an asynchronous gap after an operation has started.
   */
  initialExplicitOfflineState(): Promise<void> | null {
    return null;
  }

  openInspectorControlPort(_signal?: AbortSignal): Promise<MessagePort> {
    return Promise.reject(new Error("This runtime has no shared browser worker"));
  }
  abstract disconnect(): Promise<void>;

  abstract reconnect(): Promise<void>;

  /** Renew account credentials and synchronize the client before Db publishes them. */
  refreshAccountAuth(jwtToken: string, trustedReservedSession?: Session): void {
    const auth: AuthUpdate = { mode: "bearer", jwtToken, trustedReservedSession };
    if (this.host.runtimeSource.refreshAccountToken(jwtToken)) {
      // The account capability owns transport auth; only the JS snapshot remains.
      this.client?.acceptAuthUpdate(auth);
    } else {
      this.host.runtimeSource.assertAuthUpdateAllowed();
      this.updateAuth(auth);
    }
  }

  updateAuth(auth: AuthUpdate): void {
    if (auth.mode === "bearer") {
      if (auth.jwtToken && auth.trustedReservedSession) {
        this.client?.updateTrustedAuthToken(auth.jwtToken, auth.trustedReservedSession);
      } else {
        this.client?.updateAuthToken(auth.jwtToken);
      }
      return;
    }
    this.client?.updateCookieSession(auth.cookieSession);
  }

  abstract deleteClientStorage(): Promise<{ pendingUploads?: number } | void>;

  /**
   * Open the store without a schema if nothing used this Db yet, so that the
   * writes it holds upload before a sign-out wipes it. The Db serves no app
   * schema afterwards: only for one about to shut down. Returns whether the
   * store is a worker's, which counts its writes ({@link storePendingUploads}).
   */
  openStoreToUpload(): boolean {
    return false;
  }

  /**
   * How many of the store's writes (every tab's, in the browser) the server
   * hasn't confirmed, or `undefined` where only this client can say.
   */
  async storePendingUploads(): Promise<number | undefined> {
    return undefined;
  }

  /**
   * Whether this connection can still serve its Db: no storage reset took
   * its client away. A Db whose sign-out failed before its teardown began
   * keeps serving, and its session keeps it.
   */
  isUsable(): boolean {
    return true;
  }

  protected async shutdownClient(): Promise<void> {
    try {
      await this.client?.shutdown();
    } finally {
      this.clearClient();
    }
  }

  protected clearClient(): void {
    this.remoteLinkHintBinding?.abort();
    this.remoteLinkHintBinding = null;
    this.unbindSyncStatus();
    const hadClient = this.client !== null;
    this.client = null;
    this.clientSchema = null;
    if (hadClient) this.notifySyncStatus();
  }

  protected detachClient(): JazzClient | null {
    const client = this.client;
    this.clearClient();
    return client;
  }

  protected telemetryCollectorUrl(): string | undefined {
    return resolveTelemetryCollectorUrlFromEnv() ?? this.host.config.telemetryCollectorUrl;
  }

  private installRuntimeTelemetry(): void {
    const collectorUrl = this.telemetryCollectorUrl();
    if (!collectorUrl || this.disposeRuntimeTelemetry) return;

    this.disposeRuntimeTelemetry =
      this.host.runtimeSource.installTelemetry?.({
        config: this.host.config,
        collectorUrl,
        runtimeThread: "main",
      }) ?? null;
  }

  /**
   * Wait until every write committed so far is answered, for a graceful
   * shutdown. With `inFlightStreams`, streaming writes still sending their
   * value finish first, until that signal aborts (see `Db.letStreamsFinish`).
   */
  async waitForPendingWrites(options: { inFlightStreams?: AbortSignal } = {}): Promise<void> {
    this.requireStoredWrites();
    const runtime = this.getCurrentClient()?.getRuntime();
    if (!runtime) return;
    if (!runtime.waitForPendingWrites)
      throw new Error("Runtime does not support graceful sync shutdown");
    await runtime.waitForPendingWrites("global", { inFlightStreams: options.inFlightStreams });
  }

  async shutdown(): Promise<void> {
    this.disposeRuntimeTelemetry?.();
    this.disposeRuntimeTelemetry = null;
    await this.shutdownClient();
  }
}
