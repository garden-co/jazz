import { textAnchorsFrom, type TextAnchors } from "../runtime/text-anchors.js";
import type { WebSocketConstructor } from "../runtime/native-runtime/websocket.js";
import { clientScope } from "../runtime/client-scope.js";
import type { Encryption } from "../encryption/index.js";
import { declaresEncryption, keylessBackend, keylessEncryption } from "../encryption/node-host.js";
import { declaredEntries } from "../encryption/plain-schema.js";
import { isWhitespaceOnlySecret, WHITESPACE_BACKEND_SECRET } from "../accounts/registry-client.js";
import { backendNative } from "./backend-native.js";
import type { WasmSchema } from "../drivers/types.js";
import { serializeRuntimeSchema } from "../drivers/schema-wire.js";
import type { CompiledPermissionsMap as CompiledPermissions } from "../schema-permissions.js";
import {
  JazzClient,
  type MutationErrorEvent,
  type RejectedRow,
  type MutationErrorListenerOptions,
  type Runtime,
  type TxId,
  unreadableUpdate,
} from "../runtime/client.js";
import type { AppContext, Session } from "../runtime/context.js";
import { RuntimeSource, type RuntimeClientContext } from "../runtime/runtime-source.js";
import { Db, unmadeWriteEvent, type DbConfig } from "../runtime/db.js";
import {
  unreadableTargetDetail,
  unreadableTargetError,
} from "../runtime/native-runtime/native-error-code.js";
import { NativeRuntimeAdapter } from "../runtime/native-runtime/native-runtime-adapter.js";
import { randomNodeUuidBytes } from "../runtime/runtime-entropy.js";
import { shippedMigrations, type ClientMigrations } from "../runtime/client-migrations.js";
import { DbAccessContext } from "../runtime/db-access-context.js";
import { canonicalAuthorSubject, withCanonicalUser } from "../runtime/author-id.js";
import { authorBytesForSession } from "../runtime/author-id.js";
import type { AuthState } from "../runtime/auth-state.js";
import { mergePermissionsIntoWasmSchema } from "../schema-permissions.js";
import {
  resolveSchemaSource,
  type QuerySchemaSource,
  type SchemaSourceInput,
  type WasmSchemaSource,
} from "../schema-source.js";
import { verifiedLocalFirstRequestProof } from "./request-auth.js";
import { deterministicBytes } from "../runtime/deterministic-bytes.js";

export type BackendSchemaSource = WasmSchemaSource;
export type BackendQuerySchemaSource = QuerySchemaSource;
export type BackendSchemaInput = SchemaSourceInput;

type BackendDriver =
  | {
      type: "persistent";
      /** Directory of the server runtime's SQLite store. */
      dataPath: string;
    }
  | {
      type: "memory";
    };

type BackendContextSchemaConfig =
  | {
      /** Default app/schema source for the context. */
      app: BackendSchemaSource;
      /** Compiled row-level permissions paired with the app schema. */
      permissions: CompiledPermissions;
    }
  | {
      app?: undefined;
      permissions?: undefined;
    };

export type BackendContextConfig = Omit<AppContext, "schema" | "driver"> & {
  /** Server runtime driver mode and storage location. */
  driver: BackendDriver;
  /** @internal How the runtime opens its server socket (a backend client's credentialed one). */
  webSocket?: WebSocketConstructor;
  /**
   * The id of the published permissions bundle this backend's link is
   * pinned to (what `deploy()` returned), as createJazz pins its own. The
   * users it acts for are checked by that bundle's permissions; an unpinned
   * link can only act as itself.
   */
  bundle?: string;
} & BackendContextSchemaConfig;

/**
 * @internal A memory handle retains its node, and that node's clock, across
 * failed-transition reopen: its runtimes reuse one pooled node rather than
 * minting a new one per open.
 */
export interface BackendNodeClock {
  /** The pooled node, a random version-4 UUID. */
  node: Uint8Array;
  initialHighWater?: bigint;
  closed(highWater: bigint): void;
}

type FlushableRuntime = Runtime & { flush?: () => void };

/** The environment a backend context opens the app in when its config names none. */
export const DEFAULT_ENVIRONMENT = "dev";

/** Pre-listener mutation errors a backend context retains for its first listener. */
export const MAX_PENDING_MUTATION_ERROR_EVENTS = 256;

/**
 * Unsettled writes a backend context tracks for routing. Beyond the cap (say,
 * while the sync server is down), new writes go untracked: a rejection of
 * one is then treated as untraceable and reaches only backend-global `Db`s,
 * never another user's.
 */
export const MAX_UNSETTLED_WRITE_ROUTES = 65_536;

/**
 * How long a rejected write's route is kept for its mutation-error event when
 * a `wait()` may have claimed the rejection (and no event will come).
 */
const REJECTED_WRITE_ROUTE_GRACE_MS = 60_000;

/**
 * What a backend `Db` writes as: its explicit `Session` object (compared by
 * reference) and attribution.
 */
interface BackendWriter {
  session: Session | undefined;
  attribution: string | undefined;
}

interface BackendMutationErrorSink {
  hasMutationErrorListeners(): boolean;
  deliverMutationError(event: MutationErrorEvent): void;
  /** Whether writes made as `writer` are this facade's writes. */
  writesAs(writer: BackendWriter): boolean;
  /**
   * A facade with no per-request identity (`db()`, `asBackend()`): it also
   * receives rejections that cannot be traced to the facade that made them.
   */
  readonly backendGlobal: boolean;
}

class BackendRuntimeSource extends RuntimeSource<DbConfig> {
  override textAnchors(): TextAnchors {
    return textAnchorsFrom({
      captureTextAnchor: backendNative().captureTextAnchor,
      captureTextRange: backendNative().captureTextRange,
      resolveTextAnchor: backendNative().resolveTextAnchor,
      resolveTextRange: backendNative().resolveTextRange,
    });
  }

  private initializedSchemaJson?: string;
  private runtime?: FlushableRuntime;
  private client?: JazzClient;
  private backendSyncEnabled = false;
  private isDisconnected = false;
  private reconnectWaiters = new Set<{ resolve: () => void; reject: (error: Error) => void }>();
  private explicitOfflineListeners = new Map<
    (offline: boolean) => void,
    { signal: AbortSignal; onAbort: () => void }
  >();
  private transportTransition: Promise<void> = Promise.resolve();
  private shutdownState: "open" | "closing" | "closed" = "open";
  private shutdownPromise?: Promise<void>;
  private gracefulWait?: object;
  /**
   * Every backend `Db` facade shares this source's single runtime, so the
   * source routes each rejection to the facades that write as the identity
   * (session and attribution) that made the write, never to another
   * user's. The source holds facades only weakly: a per-request `Db` that is
   * dropped takes its listeners (and whatever they capture) with it, instead
   * of living as long as the context.
   */
  private readonly mutationErrorSinks = new Set<WeakRef<BackendMutationErrorSink>>();
  /**
   * Who made each write that is still unsettled, recorded while any facade
   * listens for rejections. An entry ends when the write is accepted, or
   * with its rejection's event. Bounded by {@link MAX_UNSETTLED_WRITE_ROUTES}.
   */
  private readonly unsettledWriters = new Map<TxId, BackendWriter>();
  /**
   * Rejections that cannot be traced to the facade that made them, while no
   * backend-global facade has a listener (for example, persisted in-flight
   * writes settled during startup replay). They drain to the first
   * backend-global facade (`db()`, `asBackend()`) that registers a listener,
   * never to a per-request one. Bounded: beyond the cap, the events are still
   * logged as unhandled but only counted, not retained.
   */
  private readonly pendingMutationErrorEvents: MutationErrorEvent[] = [];
  private droppedMutationErrorEvents = 0;

  constructor(
    private readonly config: BackendContextConfig,
    private readonly nodeIdentityScope: string,
    private readonly nodeIdentity?: Uint8Array,
    private readonly nodeClock?: BackendNodeClock,
  ) {
    super();
    this.nativeConnection = {
      configured: () => !!this.config.serverUrl,
      disconnect: () => this.disconnectTransport(),
      reconnect: () => this.reconnectTransport(),
      isExplicitlyOffline: () => this.isDisconnected,
      waitForTransportTransition: () => this.waitForTransportTransition(),
      waitForReconnect: (signal) => this.waitForReconnect(signal),
      onExplicitOfflineChange: (listener, signal) => {
        if (signal.aborted) return;
        const onAbort = () => this.explicitOfflineListeners.delete(listener);
        this.explicitOfflineListeners.set(listener, { signal, onAbort });
        signal.addEventListener("abort", onAbort, { once: true });
      },
    };
  }

  /** Whether work on this source's client needs the server now (see `JazzClient.needsServer`). */
  needsServer(): boolean {
    return this.client?.needsServer() ?? false;
  }

  /** Call `listener` whenever work starts on this source's client that needs the server. */
  onServerDemand(listener: () => void): () => void {
    if (!this.client) throw new Error("onServerDemand: the context has no client yet");
    return this.client.onServerDemand(listener);
  }

  get currentRuntime(): FlushableRuntime | undefined {
    return this.runtime;
  }

  override sharedClient(): JazzClient | undefined {
    return this.client;
  }

  encryptionFor(db: Db): Encryption | undefined {
    const { app } = this.config;
    const runtime = this.runtime;
    if (app && runtime instanceof NativeRuntimeAdapter && declaresEncryption(app)) {
      return keylessEncryption(db, resolveSchemaSource(app), runtime);
    }
  }

  admitSession(session: Session): void {
    this.assertOpen();
    const proof = verifiedLocalFirstRequestProof(session);
    if (!proof) return;
    if (proof.appId !== this.config.appId || !(this.runtime instanceof NativeRuntimeAdapter)) {
      throw new Error("Device account request proof does not match the backend runtime");
    }
    this.runtime.admitLocalFirstSession(
      session,
      proof.token,
      proof.audience ?? this.config.appId,
      proof.publishedKey,
    );
  }

  override createClient({
    config,
    schema,
    migrations,
    onAuthFailure,
  }: RuntimeClientContext<DbConfig>): JazzClient {
    this.assertOpen();
    const hasSeparatePermissionsBundle = this.config.permissions !== undefined;
    const schemaJson = serializeRuntimeSchema(schema, {
      loadedPolicyBundle: hasSeparatePermissionsBundle,
    });

    if (this.client) {
      if (this.initializedSchemaJson !== schemaJson) {
        throw new Error(
          "JazzContext is already initialized with a different schema. Create a separate context for each schema/app.",
        );
      }
      return this.client;
    }

    this.initializedSchemaJson = schemaJson;
    const env = this.config.env ?? DEFAULT_ENVIRONMENT;
    // SYSTEM provenance names this stable node. A persistent store keeps its
    // transaction counter, so it writes as that node too. A memory store
    // starts its counter over on every open, so it writes as a random node:
    // its handle's pooled one (with that node's clock), or else a fresh one
    // (transaction ids are `seq@node`).
    const systemNode =
      this.nodeIdentity ??
      deterministicBytes(`${this.config.appId}:${env}:${this.nodeIdentityScope}:node`);
    const persistent = this.config.driver.type === "persistent";
    this.runtime = new NativeRuntimeAdapter(
      backendNative().Db,
      schema,
      persistent ? systemNode : (this.nodeClock?.node.slice() ?? randomNodeUuidBytes()),
      authorBytesForSession({ issuer: "https://jazz.invalid", user_id: "backend-open" }),
      1,
      true,
      {
        ...(this.config.driver.type === "persistent"
          ? { persistentPath: this.config.driver.dataPath }
          : {}),
        readAuthorizationHost: "trusted-serving",
        backendMode: true,
        systemNode,
        webSocket: this.config.webSocket,
        slowQueryLog: {
          appId: this.config.appId,
          thresholdMs: this.config.slowQueryThresholdMs,
        },
        subscriptionBacklogRows: this.config.subscriptionBacklogRows,
        migrations,
        plainEntries: this.config.app
          ? declaredEntries(resolveSchemaSource(this.config.app))
          : undefined,
        keyless: this.config.app
          ? keylessBackend(this.config.app, this.config.appId, env)
          : undefined,
      },
    );

    if (this.nodeClock?.initialHighWater !== undefined) {
      if (!(this.runtime instanceof NativeRuntimeAdapter))
        throw new Error("Backend node clock requires the native runtime");
      this.runtime.seedForegroundTxTimeHighWater(this.nodeClock.initialHighWater);
    }
    this.client = JazzClient.connectWithRuntime(
      this.runtime,
      {
        appId: clientScope(config),
        schema,
        serverUrl: config.serverUrl,
        env: config.env,
        jwtToken: config.jwtToken,
        backendSecret: this.config.backendSecret,
        adminSecret: config.adminSecret,
        cookieSession: config.cookieSession,
      },
      { onAuthFailure },
    );
    this.client.onMutationError((event) => this.handleMutationError(event), {
      includeHandled: true,
    });
    this.client.observeCommittedWrites((txId, session, attribution) =>
      this.recordWriter(txId, { session, attribution }),
    );
    return this.client;
  }

  /**
   * @internal Register a facade that now has mutation-error listeners and
   * hand it any rejections that arrived while nobody was listening.
   */
  attachMutationErrorSink(sink: WeakRef<BackendMutationErrorSink>): void {
    this.mutationErrorSinks.add(sink);
    const target = sink.deref();
    if (!target?.backendGlobal) return;
    const dropped = this.droppedMutationErrorEvents;
    this.droppedMutationErrorEvents = 0;
    const pending = this.pendingMutationErrorEvents.splice(0);
    if (dropped > 0) {
      console.error(
        `Jazz dropped ${dropped} unhandled mutation error(s) that arrived before a listener was attached; each was logged when it arrived.`,
      );
    }
    for (const event of pending) target.deliverMutationError(event);
  }

  /** @internal A facade whose last listener was removed, or that shut down. */
  detachMutationErrorSink(sink: WeakRef<BackendMutationErrorSink>): void {
    this.mutationErrorSinks.delete(sink);
  }

  private listeningSinks(): BackendMutationErrorSink[] {
    const targets: BackendMutationErrorSink[] = [];
    for (const sink of this.mutationErrorSinks) {
      const target = sink.deref();
      if (target?.hasMutationErrorListeners()) targets.push(target);
      else this.mutationErrorSinks.delete(sink);
    }
    return targets;
  }

  private anySinkListening(): boolean {
    for (const sink of this.mutationErrorSinks) {
      if (sink.deref()?.hasMutationErrorListeners()) return true;
    }
    return false;
  }

  /**
   * Remember who made `txId` until it settles, so its rejection reaches only
   * that writer's facades. Skipped while nobody listens: such a rejection is
   * unhandled wherever it would go.
   */
  private recordWriter(txId: TxId, writer: BackendWriter): void {
    const runtime = this.runtime;
    if (!runtime || this.unsettledWriters.size >= MAX_UNSETTLED_WRITE_ROUTES) return;
    if (!this.anySinkListening()) return;
    this.unsettledWriters.set(txId, writer);
    const forget = () => {
      if (this.unsettledWriters.get(txId) === writer) this.unsettledWriters.delete(txId);
    };
    // Observe only: the rejection stays with the app's own wait or its
    // mutation-error event. Global is the authority's verdict; with no
    // server, this runtime is the authority.
    runtime
      .waitForTransaction(txId, this.config.serverUrl ? "global" : "local", { observeOnly: true })
      .then(forget, () => {
        // Usually the event follows and ends the entry. A wait that claimed
        // the rejection means no event comes, so do not keep it forever.
        const timer = setTimeout(forget, REJECTED_WRITE_ROUTE_GRACE_MS);
        (timer as { unref?: () => void }).unref?.();
      });
  }

  private handleMutationError(event: MutationErrorEvent): void {
    const txId = event.transaction.transactionId;
    const writer = this.unsettledWriters.get(txId);
    this.unsettledWriters.delete(txId);
    const refused = writer?.session && this.refusedWithEarlier(event, writer.session);
    if (!refused) return this.reportMutationError(event, writer);
    void refused.then((refusal) => this.reportMutationError(refusal, writer));
  }

  /**
   * `event` as a refusal of its own, for a user's update refused because it
   * was built on one the server refused: if they may not read the row.
   */
  private refusedWithEarlier(
    event: MutationErrorEvent,
    session: Session,
  ): Promise<MutationErrorEvent> | undefined {
    const [row] = event.rows ?? [];
    if (!row || unreadableUpdate(event.code, event.reason) !== "earlier") return undefined;
    const detail = unreadableTargetDetail(unreadableTargetError("Update", row.table))!;
    return Promise.resolve(
      this.client?.requestReadPermissionAdvice(row.table, row.id, session),
    ).then(
      (advice) => (advice === "denied" ? refusedByPermissions(event, detail) : event),
      () => event,
    );
  }

  /** @internal Hand a refusal to the facades of the `writer` that made the write, if known. */
  reportMutationError(event: MutationErrorEvent, writer: BackendWriter | undefined): void {
    const listening = this.listeningSinks();
    // A rejection a wait reported goes only to listeners that asked for
    // handled ones (the sinks filter), and is never kept or logged.
    if (event.handled) {
      const targets = writer
        ? listening.filter((target) => target.writesAs(writer))
        : listening.filter((target) => target.backendGlobal);
      for (const target of targets) target.deliverMutationError(event);
      return;
    }
    if (writer) {
      // The write's own facades, or nobody: never another user's.
      const targets = listening.filter((target) => target.writesAs(writer));
      if (targets.length === 0) console.error("Unhandled Jazz mutation error", event);
      for (const target of targets) target.deliverMutationError(event);
      return;
    }
    // Not traceable to a facade (made by an earlier process, or before any
    // listener existed): only backend-global facades may see it.
    const targets = listening.filter((target) => target.backendGlobal);
    if (targets.length === 0) {
      console.error("Unhandled Jazz mutation error", event);
      if (this.pendingMutationErrorEvents.length < MAX_PENDING_MUTATION_ERROR_EVENTS) {
        this.pendingMutationErrorEvents.push(event);
      } else {
        this.droppedMutationErrorEvents += 1;
      }
      return;
    }
    for (const target of targets) target.deliverMutationError(event);
  }

  override async waitForPendingWrites(signal?: AbortSignal): Promise<void> {
    this.assertOpen();
    // Fence every facade while the shared owner settles its existing writes.
    const attempt = {};
    this.gracefulWait = attempt;
    const release = () => {
      if (this.gracefulWait === attempt) this.gracefulWait = undefined;
    };
    signal?.addEventListener("abort", release, { once: true });
    try {
      if (signal?.aborted) throw new Error("Graceful shutdown cancelled");
      if (this.runtime instanceof NativeRuntimeAdapter) {
        await this.runtime.waitForPendingWrites("global", { signal });
      }
      // Success keeps the fence until shutdown; failure restores the live source.
    } catch (error) {
      release();
      throw error;
    } finally {
      signal?.removeEventListener("abort", release);
    }
  }

  async shutdown(): Promise<void> {
    if (this.shutdownState === "closed") return;
    if (this.shutdownPromise) return this.shutdownPromise;

    this.shutdownState = "closing";
    this.rejectReconnectWaiters(this.shutdownError());
    const client = this.client;
    const shutdown = this.enqueueTransportTransition(async () => {
      const highWater =
        this.nodeClock && this.runtime instanceof NativeRuntimeAdapter
          ? await this.runtime.quiesceForegroundTxTimeHighWater()
          : (this.nodeClock?.initialHighWater ?? 0n);
      await client?.shutdown();
      this.nodeClock?.closed(highWater);
      this.client = undefined;
      this.runtime = undefined;
      this.initializedSchemaJson = undefined;
      this.backendSyncEnabled = false;
      this.isDisconnected = false;
      this.shutdownState = "closed";
      for (const { signal, onAbort } of this.explicitOfflineListeners.values()) {
        signal.removeEventListener("abort", onAbort);
      }
      this.explicitOfflineListeners.clear();
      this.mutationErrorSinks.clear();
      this.unsettledWriters.clear();
      this.pendingMutationErrorEvents.length = 0;
      this.droppedMutationErrorEvents = 0;
    });
    this.shutdownPromise = shutdown;
    // A failed native close may have partially torn down the runtime. Keep
    // the source terminal and retain the failure rather than admitting a new
    // facade or pretending the old client can be used again.
    await shutdown;
  }

  enableBackendSync(client: JazzClient): void {
    this.assertOpen();
    if (!this.config.serverUrl) return;
    if (!this.config.backendSecret) {
      throw new Error(
        "backendSecret required for request/session-scoped sync when serverUrl is configured.",
      );
    }
    client.asBackend();
    if (this.backendSyncEnabled) return;
    this.backendSyncEnabled = true;
    if (!this.isDisconnected) this.connectBackendTransport(client);
  }

  private connectBackendTransport(client: JazzClient): void {
    if (!this.config.serverUrl) return;
    client.connectTransport(this.config.serverUrl, {
      jwt_token: undefined,
      backend_secret: this.config.backendSecret,
      backend_session: this.config.cookieSession,
      ...(this.config.bundle === undefined ? {} : { bundle: this.config.bundle }),
    });
  }

  private async disconnectTransport(): Promise<void> {
    this.assertOpen();
    await this.enqueueTransportTransition(async () => {
      await this.client?.disconnectTransport();
      this.isDisconnected = true;
      this.publishExplicitOfflineState();
    });
  }

  private async reconnectTransport(): Promise<void> {
    this.assertOpen(true);
    await this.enqueueTransportTransition(() => {
      if (this.client && this.backendSyncEnabled) this.connectBackendTransport(this.client);
      this.isDisconnected = false;
      this.publishExplicitOfflineState();
    });
    this.resolveReconnectWaiters();
  }

  private async waitForReconnect(signal?: AbortSignal): Promise<void> {
    if (signal?.aborted) return;
    this.assertOpen();
    await this.transportTransition;
    if (signal?.aborted) return;
    this.assertOpen();
    if (!this.isDisconnected) return;
    await new Promise<void>((resolve, reject) => {
      const finish = () => {
        this.reconnectWaiters.delete(waiter);
        signal?.removeEventListener("abort", onAbort);
        resolve();
      };
      const fail = (error: Error) => {
        this.reconnectWaiters.delete(waiter);
        signal?.removeEventListener("abort", onAbort);
        reject(error);
      };
      const onAbort = () => finish();
      signal?.addEventListener("abort", onAbort, { once: true });
      const waiter = { resolve: finish, reject: fail };
      this.reconnectWaiters.add(waiter);
    });
  }

  private async waitForTransportTransition(): Promise<void> {
    this.assertOpen();
    await this.transportTransition;
    this.assertOpen();
  }

  private enqueueTransportTransition(run: () => void | Promise<void>): Promise<void> {
    const transition = this.transportTransition.then(run, run);
    this.transportTransition = transition.catch(() => undefined);
    return transition;
  }

  private publishExplicitOfflineState(): void {
    for (const listener of this.explicitOfflineListeners.keys()) {
      try {
        listener(this.isDisconnected);
      } catch {
        // Observers must not turn a completed transport state change into a
        // failed transition for every scoped Db sharing this source.
      }
    }
  }

  private resolveReconnectWaiters(): void {
    const waiters = [...this.reconnectWaiters];
    this.reconnectWaiters.clear();
    for (const { resolve } of waiters) resolve();
  }

  private rejectReconnectWaiters(error: Error): void {
    const waiters = [...this.reconnectWaiters];
    this.reconnectWaiters.clear();
    for (const { reject } of waiters) reject(error);
  }

  assertOpen(allowSyncRecovery = false): void {
    if (this.shutdownState !== "open" || (this.gracefulWait && !allowSyncRecovery))
      throw this.shutdownError();
  }

  private shutdownError(): Error {
    return new Error("JazzContext is shutting down or has already shut down.");
  }
}

class BackendDb extends Db implements BackendMutationErrorSink {
  private keylessEncryption?: Encryption;

  constructor(
    config: DbConfig,
    private readonly coreSource: BackendRuntimeSource,
    private readonly client: JazzClient,
    private readonly runtimeSchema: WasmSchema,
    private readonly accessContext: DbAccessContext | null,
    scopedAuthState?: AuthState,
  ) {
    super(
      config,
      coreSource,
      scopedAuthState
        ? {
            initialState: scopedAuthState,
            lockAuthenticatedState: true,
          }
        : undefined,
    );
  }

  /** The shared backend runtime owns uploads outside Db's connection manager. */
  pendingBackendUploads(): number {
    return this.coreSource.currentRuntime?.uploadStatus?.().pending ?? 0;
  }

  override get encryption(): Encryption {
    return (this.keylessEncryption ??= this.coreSource.encryptionFor(this)) ?? super.encryption;
  }

  protected override getAccessContext(): DbAccessContext | null {
    return this.accessContext;
  }

  /** @internal */
  get backendGlobal(): boolean {
    return this.accessContext === null;
  }

  /** @internal Writes pass exactly this context's session and attribution. */
  writesAs(writer: BackendWriter): boolean {
    return (
      writer.session === this.accessContext?.writeSession &&
      writer.attribution === this.accessContext?.attribution
    );
  }

  protected override getClient(_schema: WasmSchema): JazzClient {
    this.coreSource.assertOpen();
    this.assertOpen();
    return this.client;
  }

  protected override getCurrentClient(): JazzClient {
    this.coreSource.assertOpen();
    this.assertOpen();
    return this.client;
  }

  /**
   * The backend's connection manager holds no client, so wait on this
   * `Db`'s: for the writes it makes as its session (or as the backend),
   * reporting only their rejections. With no server this runtime is the
   * authority, and writes settle when made.
   */
  protected override async waitForUpstreamSync(signal: AbortSignal): Promise<void> {
    if (!this.getConfig().serverUrl) return;
    await this.client.waitForSyncAs(this.accessContext?.writeSession ?? undefined, signal);
  }

  /** Each listener, and whether it asked for handled rejections too. */
  private readonly backendMutationErrorListeners = new Map<
    (event: MutationErrorEvent) => void,
    boolean
  >();
  private mutationErrorSinkRef: WeakRef<BackendMutationErrorSink> | undefined;

  /**
   * Attach a fallback listener for write rejections that are not handled by an
   * active {@link WriteHandle.wait} call.
   *
   * On a backend context, a listener sees rejections of writes made through
   * this `Db`, or through another `Db` of the same context built from the
   * same `Session` object (by reference) and attribution. `db()` and
   * `asBackend()` both write as the backend itself, so they share theirs.
   * Two `forSession()` `Db`s built from separate `Session` objects for the
   * same user do not. It never sees another user's rejection.
   *
   * A `Db` with no per-request identity (`db()`, `asBackend()`) also receives
   * rejections Jazz cannot trace to the `Db` that made the write: writes made
   * while no listener was attached anywhere (or beyond
   * {@link MAX_UNSETTLED_WRITE_ROUTES} unsettled writes), and in-flight writes
   * from an earlier process settled during startup replay. Those that arrive before
   * such a listener exists drain to the first one registered.
   *
   * The context holds this `Db` only weakly, so its listeners are released
   * when the `Db` is dropped, when it shuts down, or via the returned callback.
   * `context.db()` returns a new `Db` on each call, so keep a reference to the
   * `Db` you register on (for example a long-lived `const db = context.db()`);
   * a listener on a `Db` you don't keep stops firing once it is collected.
   *
   * With `{ includeHandled: true }` it also receives the rejections a wait
   * handled, marked `handled: true`, routed the same way.
   *
   * @returns an unsubscribe callback
   */
  override onMutationError(
    listener: (event: MutationErrorEvent) => void,
    options?: MutationErrorListenerOptions,
  ): () => void {
    this.assertOpen();
    const first = this.backendMutationErrorListeners.size === 0;
    this.backendMutationErrorListeners.set(listener, options?.includeHandled === true);
    if (first) {
      if (!this.mutationErrorSinkRef) {
        this.mutationErrorSinkRef = new WeakRef<BackendMutationErrorSink>(this);
        this.onShutdown(() => this.releaseMutationErrorListeners());
      }
      this.coreSource.attachMutationErrorSink(this.mutationErrorSinkRef);
    }
    return () => {
      this.backendMutationErrorListeners.delete(listener);
      if (this.backendMutationErrorListeners.size === 0) this.releaseMutationErrorListeners();
    };
  }

  /** An update refused before it was sent is reported as one the server refused. */
  protected override unmadeWrite(
    error: unknown,
    number: number,
    observed: boolean,
    row: RejectedRow | undefined,
  ): void {
    let event = unmadeWriteEvent(error, number);
    const detail = unreadableTargetDetail(error);
    if (detail !== undefined) {
      event = refusedByPermissions({ ...event, rows: row ? [row] : [] }, detail);
    }
    this.coreSource.reportMutationError(
      { ...event, handled: observed },
      {
        session: this.accessContext?.writeSession,
        attribution: this.accessContext?.attribution,
      },
    );
  }

  /** @internal */
  hasMutationErrorListeners(): boolean {
    return this.backendMutationErrorListeners.size > 0;
  }

  /** @internal */
  deliverMutationError(event: MutationErrorEvent): void {
    for (const [listener, includeHandled] of this.backendMutationErrorListeners)
      if (includeHandled || !event.handled) listener(event);
  }

  private releaseMutationErrorListeners(): void {
    this.backendMutationErrorListeners.clear();
    if (this.mutationErrorSinkRef)
      this.coreSource.detachMutationErrorSink(this.mutationErrorSinkRef);
  }
}

/** `event` in the form of a write the server's permissions refused. */
function refusedByPermissions(event: MutationErrorEvent, detail: string): MutationErrorEvent {
  const refusal = {
    code: "permission_denied",
    reason: "Write rejected by server authorization",
  };
  const { transactionId } = event.transaction;
  return {
    ...event,
    ...refusal,
    detail,
    transaction: {
      ...event.transaction,
      latestSettlement: { kind: "rejected", transactionId, ...refusal },
    },
  };
}

/** @internal Count writes at risk when closing a backend client. */
export function pendingBackendUploads(db: Db): number {
  return db instanceof BackendDb ? db.pendingBackendUploads() : db.getSyncStatus().pendingUploads;
}

function assertValidBackendConfig(config: BackendContextConfig): void {
  // Refused here, before any transport opens: a whitespace-only secret is a
  // blank environment variable, not a secret to send.
  if (isWhitespaceOnlySecret(config.backendSecret)) throw new Error(WHITESPACE_BACKEND_SECRET);
  if (config.driver.type === "memory" && !config.serverUrl) {
    throw new Error("driver.type='memory' requires serverUrl.");
  }
}

/**
 * Server-side Jazz context with lazy runtime setup.
 *
 * The first call to `db()`, `asBackend()`, or `forSession()`
 * initializes a NAPI runtime and backing client using the provided app/schema
 * source plus any compiled permissions.
 * Later calls reuse the same initialized runtime.
 */
export class JazzContext {
  private readonly config: BackendContextConfig;
  private readonly defaultSchemaInput?: BackendSchemaInput;
  private readonly nodeIdentityScope: string;
  private readonly coreSource: BackendRuntimeSource;

  constructor(
    config: BackendContextConfig,
    nodeIdentity?: Uint8Array,
    nodeClock?: BackendNodeClock,
  ) {
    assertValidBackendConfig(config);
    this.config = config;
    this.defaultSchemaInput = config.app;
    this.nodeIdentityScope =
      config.driver.type === "persistent"
        ? config.driver.dataPath
        : `memory:${Date.now()}:${Math.random()}`;
    this.coreSource = new BackendRuntimeSource(
      this.config,
      this.nodeIdentityScope,
      nodeIdentity,
      nodeClock,
    );
  }

  /** The migrations the app behind `source` ships (see {@link ClientMigrations}). */
  private shippedMigrations(source?: BackendSchemaInput): ClientMigrations | undefined {
    const selected = source ?? this.defaultSchemaInput;
    return selected ? shippedMigrations(resolveSchemaSource(selected)) : undefined;
  }

  private resolveSchema(source?: BackendSchemaInput): WasmSchema {
    const selected = source ?? this.defaultSchemaInput;
    if (!selected) {
      throw new Error(
        "No schema source provided. Pass `app` to createJazzContext or provide a schema source when calling db()/asBackend()/forSession().",
      );
    }
    const schema = resolveSchemaSource(selected);
    return this.config.permissions
      ? mergePermissionsIntoWasmSchema(schema, this.config.permissions)
      : schema;
  }

  private buildDbConfig(): DbConfig {
    return {
      appId: this.config.appId,
      driver: this.config.driver.type === "memory" ? { type: "memory" } : { type: "persistent" },
      serverUrl: this.config.serverUrl,
      env: this.config.env,
      jwtToken: this.config.jwtToken,
      adminSecret: this.config.adminSecret,
    };
  }

  private wrapDb(
    client: JazzClient,
    schema: WasmSchema,
    accessContext: DbAccessContext | null = null,
    backendScoped = false,
  ): Db {
    const session = accessContext?.writeSession;
    if (session) this.coreSource.admitSession(session);
    return new BackendDb(
      this.buildDbConfig(),
      this.coreSource,
      client,
      schema,
      accessContext,
      backendScoped
        ? {
            authMode: session?.authMode ?? "external",
            session: session ? withCanonicalUser(session) : null,
          }
        : undefined,
    );
  }

  /**
   * Get the shared Jazz client, lazily creating it on first access.
   */
  private getClient(source?: BackendSchemaInput): JazzClient {
    const schema = this.resolveSchema(source);
    return this.coreSource.createClient({
      config: this.buildDbConfig(),
      schema,
      migrations: this.shippedMigrations(source),
      onAuthFailure: () => {},
    });
  }

  private getClientAndSchema(source?: BackendSchemaInput): {
    client: JazzClient;
    schema: WasmSchema;
  } {
    const schema = this.resolveSchema(source);
    const client = this.coreSource.createClient({
      config: this.buildDbConfig(),
      schema,
      migrations: this.shippedMigrations(source),
      onAuthFailure: () => {},
    });
    return { client, schema };
  }

  /**
   * Get the shared high-level `Db` for this context with no per-request session attached.
   */
  db(source?: BackendSchemaInput): Db {
    const { client, schema } = this.getClientAndSchema(source);
    return this.wrapDb(client, schema);
  }

  /** @internal Display admitted SYSTEM provenance without passing it as policy authority. */
  openBackendAccount(session: Session): Db {
    const { client, schema } = this.getClientAndSchema();
    this.enableBackendSyncIfConfigured(client);
    return new BackendDb(this.buildDbConfig(), this.coreSource, client, schema, null, {
      authMode: "external",
      session: withCanonicalUser(session),
    });
  }

  /**
   * Get a backend-scoped `Db` authenticated with `backendSecret`.
   */
  asBackend(source?: BackendSchemaInput): Db {
    const { client, schema } = this.getClientAndSchema(source);
    this.enableBackendSyncIfConfigured(client);
    return this.wrapDb(client, schema, null, true);
  }

  /**
   * Build a backend-scoped `Db` that stamps write provenance as one issuer/subject pair
   * without evaluating permissions as that user.
   */
  withAttribution(issuer: string, subject: string, source?: BackendSchemaInput): Db {
    const { client, schema } = this.getClientAndSchema(source);
    this.enableBackendSyncIfConfigured(client);
    return this.wrapDb(
      client,
      schema,
      DbAccessContext.forAttribution(canonicalAuthorSubject(issuer, subject)),
      true,
    );
  }

  /**
   * Enable backend-authenticated sync for a scoped `Db` when this context is connected
   * to a sync server. Local-only runtimes can scope sessions without backend auth.
   */
  private enableBackendSyncIfConfigured(client: JazzClient): void {
    this.coreSource.enableBackendSync(client);
  }

  /**
   * Build a backend-scoped `Db` that stamps write provenance using the
   * principal in `session` without switching permission evaluation to it.
   */
  withAttributionForSession(session: Session, source?: BackendSchemaInput): Db {
    const { client, schema } = this.getClientAndSchema(source);
    this.enableBackendSyncIfConfigured(client);
    return this.wrapDb(
      client,
      schema,
      DbAccessContext.forAttribution(
        canonicalAuthorSubject(session.issuer, session.user_id, session.account_id),
        session,
      ),
      true,
    );
  }

  /**
   * Build a session-scoped `Db` for explicitly trusted server-side impersonation.
   * This bypasses public account admission; the backend owns every supplied claim.
   */
  forSession(session: Session, source?: BackendSchemaInput): Db {
    const { client, schema } = this.getClientAndSchema(source);
    this.enableBackendSyncIfConfigured(client);
    return this.wrapDb(client, schema, DbAccessContext.forSession(session), true);
  }

  /**
   * Whether work on any `Db` of this context needs the server now: a live
   * subscription, an open transaction, a read at the remote tier, or a
   * write the server hasn't decided yet.
   */
  needsServer(): boolean {
    return this.coreSource.needsServer();
  }

  /**
   * Call `listener`, synchronously, whenever work starts on a `Db` of this
   * context that needs the server, before it waits for the connection.
   */
  onServerDemand(listener: () => void): () => void {
    return this.coreSource.onServerDemand(listener);
  }

  /**
   * Flush the underlying runtime if initialized.
   */
  flush(): void {
    this.coreSource.currentRuntime?.flush?.();
  }

  /**
   * Shutdown the context and release runtime resources.
   */
  async shutdown(): Promise<void> {
    await this.coreSource.shutdown();
  }
}

export function createJazzContext(config: BackendContextConfig): JazzContext {
  return new JazzContext(config);
}
