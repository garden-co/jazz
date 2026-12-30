import { mintLocalFirstTokenFromSeed } from "./local-first-token.js";
import type { ClientMigrations } from "./client-migrations.js";
import type { RemoteLinkState } from "./remote-link-state.js";
import type { LinkStatus, UploadStatus } from "./sync-status.js";
import type { WasmSchema } from "../drivers/types.js";
import type { JazzClient } from "./client.js";
import type { DbConfig } from "./db.js";
import type { AuthFailureReason } from "./auth-state.js";
import type { TextAnchors } from "./text-anchors.js";
import type { Encryption } from "../encryption/index.js";

export interface RuntimeTokenOptions {
  secret: string;
  audience: string;
  ttlSeconds: number;
  nowSeconds: bigint;
}

export interface RuntimeClientContext<RuntimeConfig extends DbConfig = DbConfig> {
  config: RuntimeConfig;
  schema: WasmSchema;
  /** The migrations the app defining `schema` ships (see {@link ClientMigrations}). */
  migrations?: ClientMigrations;
  onAuthFailure: (reason: AuthFailureReason, message?: string) => void;
  /** The server admitted the client's link (again): an earlier refusal no longer holds. */
  onAuthRestored?: () => void;
  /**
   * Browser-only identity leased by the durable SharedWorker before the
   * synchronous foreground client is constructed.
   */
  foregroundNodeLease?: ForegroundNodeLease;
}

/** Internal foreground TxId lease, never exposed as application API. */
export interface ForegroundNodeLease {
  readonly node: Uint8Array;
  readonly confirmedTxTime: bigint;
  /** Atomically persists runtime high-water and makes this node reusable. */
  returnWithHighWater(highWater: bigint): Promise<void>;
  /** Permanently retires this node when clean handoff is not certain. */
  retire(): Promise<void>;
}

/** Browser-only terminal cleanup; the durable retirement outcome remains unknown. */
export interface BrowserForegroundNodeLease extends ForegroundNodeLease {
  /** Ephemeral owner identity; a successor realm cannot acknowledge this port. */
  readonly workerRealmId?: string;
  /** The caller must first disable the foreground lifetime that can mint this node's TxIds. */
  abandonAfterWorkerFailure(error: Error): void;
  /** Locally releases an erased epoch after its worker-authored reset receipt; never writes a handoff. */
  releaseAfterStorageReset(reason: Error): void;
  /** Release a dead owner's port after quiescing; its node remains non-reusable. */
  releaseAfterWorkerReplacement?(reason: Error): void;
}

export interface RuntimeTelemetryContext<RuntimeConfig extends DbConfig = DbConfig> {
  config: RuntimeConfig;
  collectorUrl: string;
  runtimeThread: "main" | "worker";
}

export interface BrowserWorkerConnection {
  /** Only a rejected initial configuration admission permits a later API call to retry. */
  canRetryInitialConfigurationAdmission?(): boolean;
  /**
   * The worker refused this connection because another tab holds the store:
   * under another sign-in to the same account (`"sign-in"`, see
   * `BROWSER_STORE_HELD_BY_ANOTHER_SIGN_IN`), or with another build's schema
   * (`"build"`, see `BROWSER_STORE_HELD_BY_ANOTHER_BUILD`). The tab tries
   * again on its own; `false` for any other refusal.
   */
  waitsForAnotherTab?(): "sign-in" | "build" | false;
  /**
   * The worker refused this connection because a newer build of the app has
   * the store open (see `BROWSER_STORE_OPEN_WITH_NEWER_BUILD`): this tab
   * reloads to pick it up. It also `waitsForAnotherTab()`, as a fallback.
   */
  isOlderThanStore?(): boolean;
  ready(): Promise<void>;
  getWorkerRealmId?(): string | undefined;
  waitForServerConnection(): Promise<void>;
  updateAuth(authJson: string, sessionClaims: Record<string, unknown>): Promise<void>;
  /**
   * `repeat`: only as this tab was offline before it joined the worker, which
   * ignores it if a tab has asked it to disconnect or reconnect since.
   */
  disconnect(options?: { repeat?: true }): Promise<void>;
  reconnect(authJson: string, sessionClaims: Record<string, unknown>): Promise<void>;
  /** Delete the store; resolves with how many unconfirmed writes it took, when the worker says. */
  deleteStorage(): Promise<{ pendingUploads?: number } | void>;
  /** How many of the store's writes (every tab's) the server hasn't confirmed, when the worker says. */
  storePendingUploads?(): Promise<number | undefined>;
  flushLocal(): Promise<void>;
  waitForPendingWrites(): Promise<void>;
  openInspectorControlPort(signal?: AbortSignal): Promise<MessagePort>;
  shutdown(): Promise<void>;
  /**
   * Close now, without waiting for the worker, and let go of every page
   * lock: the page is leaving for the back/forward cache (see `page-cache`).
   * `false` when it can't (not connected, or an operation waits on the
   * worker): it stays as it was.
   */
  leaveForPageCache?(): boolean;
  /**
   * After `leaveForPageCache`: whether the store was deleted, reset or
   * invalidated meanwhile, which the worker told only the tabs attached.
   */
  storeChangedSinceLeaving?(): boolean;
  /** Present only after an authenticated Inspector control-port attachment. */
  getAuthenticatedInspectorAttachmentPhysicalDbName?(): string | null;
}

export interface BrowserFollowerConnection {
  ready(): Promise<void>;
  flushLocal(): Promise<void>;
  waitForPendingWrites(): Promise<void>;
  waitForServerConnection(): Promise<void>;
  updateAuth(authJson: string, sessionClaims: Record<string, unknown>): void;
  detachForReconnect(): void;
  shutdown(): Promise<void>;
}

export interface BrowserWorkerConnectionContext<RuntimeConfig extends DbConfig = DbConfig> {
  config: RuntimeConfig;
  schema: WasmSchema;
  client: JazzClient;
  onAuthFailure: (reason: AuthFailureReason, message?: string) => void;
  onAuthRestored: () => void;
  /** The worker namespace's explicit offline state changed. */
  onExplicitOfflineChange?: (offline: boolean) => void;
  /** The worker's live upstream server reachability changed. */
  onRemoteLinkChange?: (state: RemoteLinkState, link?: LinkStatus) => void;
  onFailure: (error: unknown) => void;
  onStorageReset?: (resetId: number) => void;
  onStorageInvalidated?: () => void;
  /**
   * A tab of a newer build of the app (its schema history extends this
   * one's) wants the store: this tab closes its connection and reloads (see
   * `BrowserConnectionManager.yieldToNewerBuild`).
   */
  onNewerBuild?: () => void;
}

/**
 * A connection to the browser worker started before the page's runtime
 * existed: the worker admitted the tab and opens the store and its link
 * meanwhile. The connection manager adopts it for its client, or shuts it
 * down.
 */
export interface EarlyBrowserWorkerConnection<RuntimeConfig extends DbConfig = DbConfig> {
  /** The runtime schema it connected for (`getRuntimeSchemaCacheKey`). */
  readonly schemaKey: string;
  /**
   * The connection, for `context`'s client, when that client would connect
   * with exactly the request this one sent; otherwise `undefined`, and this
   * one is shut down. Adopted or refused once.
   */
  adopt(
    context: BrowserWorkerConnectionContext<RuntimeConfig>,
  ): BrowserWorkerConnection | undefined;
  /** Shut it down, unless adopted. */
  shutdown(): Promise<void>;
}

export interface BrowserFollowerConnectionContext<RuntimeConfig extends DbConfig = DbConfig> {
  config: RuntimeConfig;
  client: JazzClient;
  port: MessagePort;
  onAuthFailure: (reason: AuthFailureReason, message?: string) => void;
  onAuthRestored: () => void;
  /** The worker namespace's explicit offline state changed. */
  onExplicitOfflineChange?: (offline: boolean) => void;
  /** The worker's live upstream server reachability changed. */
  onRemoteLinkChange?: (state: RemoteLinkState, link?: LinkStatus) => void;
  onFailure: (error: unknown) => void;
  onStorageReset?: (resetId: number) => void;
  onStorageInvalidated?: () => void;
  /**
   * A tab of a newer build of the app (its schema history extends this
   * one's) wants the store: this tab closes its connection and reloads (see
   * `BrowserConnectionManager.yieldToNewerBuild`).
   */
  onNewerBuild?: () => void;
}

/**
 * Internal source for loading and wiring the native runtime.
 *
 * This keeps platform/source differences (WASM, NAPI, browser storage, React
 * Native support status) out of Db. The active database path is native-runtime backed:
 * implementations preload the runtime, then create JazzClient instances for
 * concrete schemas.
 */
export abstract class RuntimeSource<RuntimeConfig extends DbConfig = DbConfig> {
  /** Set to true when this source can host browser persistence in a dedicated worker. */
  readonly supportsBrowserWorker: boolean = false;
  /** Set to false when the runtime must receive schemas exactly as declared. */
  readonly supportsPolicyBypass: boolean = true;

  async load(config: RuntimeConfig): Promise<void> {
    await this.loadRuntime(config);
  }

  /**
   * The one client every `Db` of this source uses, where the source opens it
   * instead of each `Db`'s connection manager (a backend's).
   */
  sharedClient?(): JazzClient | undefined;

  /**
   * The uploads a `Db` of this source reports, where they aren't only those
   * of its client: a backend's include its users'.
   */
  uploadStatus?(): UploadStatus;

  /** As {@link uploadStatus}, the rows of `table` with a write not decided yet. */
  pendingUploadRows?(table: string): readonly string[] | null;

  /** Call `listener` when the link or the uploads this source reports may have changed. */
  onSyncStatusChange?(listener: () => void, signal: AbortSignal): void;

  /** Native hosts own their transport before a schema client is materialized. */
  nativeConnection?: {
    configured(): boolean;
    disconnect(): void | Promise<void>;
    reconnect(): void | Promise<void>;
    /**
     * Native hosts that share one transport between several Db facades own
     * explicit-offline state at the host, rather than on an individual facade.
     */
    isExplicitlyOffline?(): boolean;
    waitForTransportTransition?(): Promise<void>;
    waitForReconnect?(signal?: AbortSignal): Promise<void>;
    onExplicitOfflineChange?(listener: (offline: boolean) => void, signal: AbortSignal): void;
  };

  /**
   * The end-to-end encryption handle of the database this source opened,
   * for an app that declares encryption and a host that installed its runtime.
   */
  encryptionHandle(): Encryption | undefined {
    return undefined;
  }

  /** Admission-bound native sources reject updates before any public state changes. */
  assertAuthUpdateAllowed(): void {}

  /** Return true when the native host renewed its own same-identity transport. */
  refreshAccountToken(_token: string): boolean {
    return false;
  }

  /** Apply source-specific admission after the shared auth config is resolved. */
  admitConfig(_config: RuntimeConfig): void {}

  /** Shared native hosts supply the pending-write barrier for all their facades. */
  waitForPendingWrites?(signal?: AbortSignal): Promise<void>;

  /** Release runtime admission after ordinary client shutdown, including a
   * prepared source whose lazy schema client was never materialized. */
  async shutdown(): Promise<void> {}

  protected async loadRuntime(_config: RuntimeConfig): Promise<unknown> {
    return undefined;
  }

  abstract createClient(context: RuntimeClientContext<RuntimeConfig>): JazzClient;

  /**
   * Optional pre-runtime foreground identity lease for non-browser hosts.
   * Browser persistence uses the dedicated SharedWorker variant below.
   */
  async acquireForegroundNodeLease(
    _config: RuntimeConfig,
  ): Promise<ForegroundNodeLease | undefined> {
    return undefined;
  }

  acquireBrowserForegroundNodeLease(_config: RuntimeConfig): Promise<BrowserForegroundNodeLease> {
    return Promise.reject(
      new Error("Db runtime source does not support browser foreground leases"),
    );
  }

  createBrowserWorkerConnection(
    _context: BrowserWorkerConnectionContext<RuntimeConfig>,
  ): BrowserWorkerConnection {
    throw new Error("Db runtime source does not support browser worker connections");
  }

  /**
   * Connect to the browser worker for `schema` before this page's runtime
   * exists, if this source can (see {@link EarlyBrowserWorkerConnection}).
   */
  startBrowserWorkerConnection(
    _config: RuntimeConfig,
    _schema: WasmSchema,
  ): EarlyBrowserWorkerConnection<RuntimeConfig> | undefined {
    return undefined;
  }

  createBrowserFollowerConnection(
    _context: BrowserFollowerConnectionContext<RuntimeConfig>,
  ): BrowserFollowerConnection {
    throw new Error("Db runtime source does not support browser follower connections");
  }

  installTelemetry(
    _context: RuntimeTelemetryContext<RuntimeConfig>,
  ): (() => void) | null | undefined {
    return null;
  }

  /** Same on every host: minted in TypeScript by `src/local-first-auth`. */
  mintLocalFirstToken(options: RuntimeTokenOptions): string {
    return mintLocalFirstTokenFromSeed(
      options.secret,
      options.audience,
      options.ttlSeconds,
      Number(options.nowSeconds),
    );
  }

  mintAnonymousToken(_options: RuntimeTokenOptions): string {
    throw new Error("Db runtime source does not support anonymous auth");
  }

  textAnchors(): TextAnchors {
    throw new Error("Db runtime source does not support text anchors yet");
  }
}
