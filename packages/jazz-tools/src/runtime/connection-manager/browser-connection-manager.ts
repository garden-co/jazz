import { copyAccountConfigAdmission } from "../../accounts/config-capability.js";
import type { WasmSchema } from "../../drivers/types.js";
import { reportCredentialRefusal } from "../client.js";
import type { JazzClient, AuthUpdate } from "../client.js";
import { resolveClientInternalSessionSync } from "../client-session.js";
import { getTrustedReservedSession, setTrustedReservedSession } from "../db-internal-session.js";
import type {
  BrowserForegroundNodeLease,
  BrowserWorkerConnection,
  BrowserWorkerConnectionContext,
  EarlyBrowserWorkerConnection,
} from "../runtime-source.js";
import type { RemoteLinkState } from "../remote-link-state.js";
import { CONNECTED, CONNECTING, offlineLink, type LinkStatus } from "../sync-status.js";
import { reloadAfterStorageInvalidation } from "../browser-storage-invalidation.js";
import { runCleanupSteps } from "../run-cleanup-steps.js";
import {
  BrowserWorkerReplacedError,
  BrowserWorkerUnresponsiveError,
} from "../native-runtime/browser-worker-protocol.js";
import { StoreHeldByAnotherTabError } from "../store-held-by-another-tab-error.js";
import {
  ConnectionManager,
  type ConnectionManagerClientInput,
  type ConnectionRequirement,
  type DbForConnection,
} from "./types.js";
import { registerBrowserInspectorControl } from "../../dev/inspector-overlay/browser-control-registry.js";
import { assertBrowserStorageOwnerUnchanged } from "../browser-worker-config.js";
import { waitForInspectorOpening } from "../native-runtime/inspector-control-lifecycle.js";
import { isBrowserPhysicalDatabaseBusyError } from "../browser-physical-database-epoch.js";
import { toError } from "../util.js";
import { holdAcrossPageCache } from "../page-cache.js";
import {
  browserBuildId,
  newerBuildReloadAllowed,
  reloadForNewerBuild,
} from "../newer-build-reload.js";

/**
 * Whether a tab whose connection failed with `error` connects again by itself:
 * its worker stopped answering, or a worker of another deployment still held
 * the store.
 */
function recoversByItself(error: unknown): boolean {
  return (
    error instanceof BrowserWorkerUnresponsiveError || isBrowserPhysicalDatabaseBusyError(error)
  );
}

interface BrowserConnectionScope {
  readonly connection: BrowserWorkerConnection;
  readonly lease: BrowserForegroundNodeLease | undefined;
  readonly inspectorAttachment: boolean;
  resetReason: Error | null;
  leaseWorkerReplaced: boolean;
}

/**
 * Every persistent browser tab is an in-memory client of one SharedWorker
 * runtime. There are no tab roles, elections, or follower handoffs. SharedWorker
 * identity supplies the normal namespace-wide singleton, while a physical-root
 * Web Lock fences retry generations and separately loaded worker assets.
 */
export class BrowserConnectionManager extends ConnectionManager {
  private connection: BrowserWorkerConnection | null = null;
  private connectionReady: Promise<void> | null = null;
  private initialExplicitOfflineStateKnown = false;
  private connectionError: Error | null = null;
  /** The app called `disconnect()` before there was a worker to tell. */
  private disconnectUnsent = false;
  private disconnected = false;
  /** Reported by the worker that owns the upstream socket. */
  private workerRemoteLink: RemoteLinkState = "connecting";
  /** The worker's link status; absent from an older worker. */
  private workerLinkStatus: LinkStatus | null = null;
  private readonly workerRemoteLinkListeners = new Set<() => void>();
  private readonly reconnectWaiters = new Set<(error?: Error) => void>();
  private transportTransition: Promise<void> = Promise.resolve();
  private storageReset: Promise<void> | null = null;
  private storageResetError: Error | null = null;
  private connectionScope: BrowserConnectionScope | null = null;
  private unregisterInspectorControl: (() => void) | null = null;
  private browserConnectionInput: ConnectionManagerClientInput | null = null;
  /** A failed follower owns no recoverable port; reconnect must mint a new one. */
  private recoverableConnectionFailure = false;
  private workerRecoveryTimer: ReturnType<typeof setTimeout> | null = null;
  private workerRecoveryDelayMs = 250;
  private observedConfigurationAdmissionFailure: BrowserWorkerConnection | null = null;
  private configurationAdmissionRetry: Promise<BrowserWorkerConnection | null> | null = null;
  private readonly readinessByConnection = new WeakMap<BrowserWorkerConnection, Promise<void>>();
  /** Waiting for a refused connection's replacement (see `admissionRefused`). */
  private readonly replacementWaiters = new Set<() => void>();
  /** Runs out how long a refused tab waits quietly (see `admissionRefused`). */
  private heldPatienceTimer: ReturnType<typeof setTimeout> | null = null;
  /** The other tab has held the store past that patience: report it. */
  private heldTooLong = false;
  declare protected foregroundNodeLease: BrowserForegroundNodeLease | undefined;
  /**
   * The page is in the back/forward cache: it let go of its connection (and
   * its page lock) and opens a new one when it returns (see `page-cache`).
   * What needs the connection meanwhile waits for that one.
   */
  private pageAway: {
    left: BrowserWorkerConnection;
    reopened: Promise<BrowserWorkerConnection | null>;
    reopen: (connection: BrowserWorkerConnection | null) => void;
  } | null = null;
  private stopHoldingAcrossPageCache: (() => void) | null = null;
  /** This tab yields the store to a newer build of the app (see `yieldToNewerBuild`). */
  private olderBuildError: Error | null = null;
  private shutdownStarted = false;
  private shutdownFailure: {
    connection: BrowserWorkerConnection | null;
    scope: BrowserConnectionScope | null;
    reset: () => void;
    abandon: (error: Error) => void;
  } | null = null;

  constructor(
    host: DbForConnection,
    /** A lease whose acquisition already started the worker, in parallel with runtime loading. */
    private readonly earlyLease?: Promise<BrowserForegroundNodeLease>,
    /** A worker connection started before the runtime loaded: the client adopts it if it matches. */
    private earlyConnection?: EarlyBrowserWorkerConnection,
  ) {
    super(host);
  }

  async start(): Promise<void> {
    // This resolves before public Db construction returns, preserving the
    // synchronous application mutation API while leasing the TxId node before
    // the foreground runtime can exist or mint a transaction.
    this.foregroundNodeLease = await (this.earlyLease ??
      this.host.runtimeSource.acquireBrowserForegroundNodeLease(this.host.config));
  }

  /**
   * The Db takes no new work: it drains for a graceful shutdown, or its
   * teardown started. Waits for readiness end early then.
   */
  private get dbStopping(): boolean {
    return this.host.phase !== "open" || this.host.draining;
  }

  /**
   * The Db's teardown started: final (see `DbPhase`). Only then does this
   * manager stop recovering its worker connection. While the Db merely
   * drains, the connection keeps recovering: the drain's upload needs it,
   * and a failed drain leaves the Db open with a working connection.
   */
  private get dbClosing(): boolean {
    return this.host.phase !== "open";
  }

  override getClient(schema: WasmSchema): JazzClient {
    if (this.olderBuildError) throw this.olderBuildError;
    if (this.shutdownStarted) throw new Error("Browser connection manager is shut down");
    if (this.storageResetError) throw this.storageResetError;
    if (this.storageReset) throw new Error("Browser storage reset is still in progress");
    return super.getClient(schema);
  }

  protected override onClientCreated(input: ConnectionManagerClientInput): void {
    this.browserConnectionInput = input;
    this.openBrowserWorkerConnection();
    this.stopHoldingAcrossPageCache ??= holdAcrossPageCache({
      leave: () => this.leaveForPageCache(),
      return: () => this.returnFromPageCache(),
    });
  }

  /**
   * Let go of the worker connection, and with it this tab's liveness lock,
   * while the page is in the back/forward cache: the worker would count a
   * cached page as a live tab (see `page-cache`).
   * Only a connected, idle connection leaves (see `leaveForPageCache` on the
   * connection); any other stays, and the page stays as it was.
   */
  private leaveForPageCache(): void {
    const connection = this.connection;
    if (
      !connection ||
      this.pageAway ||
      this.shutdownStarted ||
      this.dbStopping ||
      this.storageReset ||
      this.recoverableConnectionFailure ||
      this.configurationAdmissionRetry ||
      // A tab the inspector attached reconnects only when asked.
      this.connectionScope?.inspectorAttachment ||
      !connection.leaveForPageCache?.()
    )
      return;
    let reopen!: (connection: BrowserWorkerConnection | null) => void;
    const reopened = new Promise<BrowserWorkerConnection | null>((resolve) => (reopen = resolve));
    this.pageAway = { left: connection, reopened, reopen };
    this.clearWorkerRecoveryTimer();
    this.unregisterInspectorControl?.();
    this.unregisterInspectorControl = null;
    this.host.clearAuthenticatedInspectorLocalReads();
    this.connection = null;
    this.connectionReady = null;
    this.initialExplicitOfflineStateKnown = false;
  }

  /**
   * Back from the back/forward cache: open a new connection to the worker.
   * The runtime kept its writes and transaction identities; the new
   * connection replays what the worker hasn't seen, as after a worker
   * failure. Unless the store was deleted, reset or invalidated meanwhile
   * (the worker told only the tabs attached then): this page's runtime
   * shows what is gone, so it reloads, as an attached tab does.
   */
  private returnFromPageCache(): void | "stop" {
    const away = this.pageAway;
    if (!away) return;
    this.pageAway = null;
    if (this.shutdownStarted || this.dbClosing || !this.browserConnectionInput) {
      away.reopen(null);
      return;
    }
    if (away.left.storeChangedSinceLeaving?.()) {
      // Never reconnected, even when the reload guard refuses (a second
      // invalidation within its window): what needs the worker fails instead.
      this.connectionError = new Error(
        "This page's store was reset while the page was in the back/forward cache: reload the page",
      );
      reloadAfterStorageInvalidation();
      away.reopen(null);
      return "stop";
    }
    try {
      away.reopen(this.openBrowserWorkerConnection());
    } catch (error) {
      away.reopen(null);
      throw error;
    }
  }

  private openBrowserWorkerConnection(): BrowserWorkerConnection {
    if (this.shutdownStarted) throw new Error("Browser connection manager is shut down");
    const input = this.browserConnectionInput;
    if (!input) throw new Error("Browser worker connection requires an initialized client");
    // An Inspector receipt authenticates one worker connection, not a durable
    // database coordinate. Replacing a failed follower must therefore revoke
    // the old receipt before the new generation can begin serving reads.
    this.host.clearAuthenticatedInspectorLocalReads();
    const workerConfig = { ...this.host.config };
    copyAccountConfigAdmission(this.host.config, workerConfig);
    setTrustedReservedSession(workerConfig, getTrustedReservedSession(this.host.config));
    let scope: BrowserConnectionScope;
    const context: BrowserWorkerConnectionContext = {
      config: workerConfig,
      schema: input.schema,
      client: input.client,
      onAuthFailure: (reason) => {
        // A tab hears of a refusal from its worker, not from its own runtime.
        reportCredentialRefusal(input.client, reason);
        this.host.markUnauthenticated(reason);
      },
      onAuthRestored: () => this.host.clearAuthError(),
      onExplicitOfflineChange: (offline) => this.setExplicitOffline(connection, offline),
      onRemoteLinkChange: (state, link) => this.setWorkerRemoteLink(connection, state, link),
      onFailure: (error) => this.observeConnectionFailure(connection, toError(error)),
      onStorageReset: (resetId) => this.beginStorageReset(scope, resetId),
      onStorageInvalidated: () => this.reloadAfterStorageInvalidation(connection),
      onNewerBuild: () => this.yieldToNewerBuild(connection),
    };
    // The first connection may already be under way (see `earlyConnection`);
    // any later one, or one for another schema, connects here.
    //
    // An early connection that isn't adopted is cancelled on its own port
    // (synchronously, in `shutdown`), and the replacement connects on a new
    // one; the worker isn't promised to read the two ports in that order.
    // Waiting for the cancel's acknowledgement would make this switch
    // asynchronous, so it doesn't. The worst case is short: the cancel is
    // still in flight when the new connect is admitted. Under the same
    // sign-in and build the two share the store, and the cancel then
    // releases only the early claim. Under another sign-in or build the
    // worker refuses the new connect as held by another tab; that is
    // `admissionRefused`, so this tab tries again on its own after
    // `workerRecoveryDelayMs` (250 ms at first), by when the cancel has
    // landed. Waits stay pending meanwhile, well within
    // `HELD_BY_ANOTHER_TAB_PATIENCE_MS`, so the app sees nothing.
    const early = this.earlyConnection;
    this.earlyConnection = undefined;
    const adopted =
      early?.schemaKey === input.schemaKey ? early.adopt(context) : void early?.shutdown();
    const connection: BrowserWorkerConnection =
      adopted ?? this.host.runtimeSource.createBrowserWorkerConnection(context);
    scope = {
      connection,
      lease: this.foregroundNodeLease,
      inspectorAttachment: workerConfig.runtimeSources?.inspectorBinding !== undefined,
      resetReason: null,
      leaseWorkerReplaced: false,
    };
    this.connectionScope = scope;
    this.connection = connection;
    this.wakeReplacementWaiters();
    this.setWorkerRemoteLink(connection, "connecting");
    this.observedConfigurationAdmissionFailure = null;
    this.unregisterInspectorControl?.();
    this.unregisterInspectorControl = registerBrowserInspectorControl(
      (signal) => connection.openInspectorControlPort(signal),
      () => this.host.config,
    );
    this.initialExplicitOfflineStateKnown = false;
    const readiness = connection.ready();
    this.readinessByConnection.set(connection, readiness);
    this.connectionReady = readiness.then(
      () => {
        // Shutdown may already own this scope while follower init finishes.
        // Keep its lease-owner evidence even after the manager detaches it.
        const realm = connection.getWorkerRealmId?.();
        scope.leaseWorkerReplaced =
          realm !== undefined &&
          scope.lease?.workerRealmId !== undefined &&
          realm !== scope.lease.workerRealmId;
        if (this.connection !== connection) return;
        const inspectorPhysicalDbName =
          connection.getAuthenticatedInspectorAttachmentPhysicalDbName?.();
        if (inspectorPhysicalDbName) {
          this.host.enableAuthenticatedInspectorLocalReads(inspectorPhysicalDbName);
        }
        // The worker sends an initial transport-state event before resolving
        // follower init. Once this resolves, this manager has an authoritative
        // namespace-wide explicit-offline snapshot.
        this.initialExplicitOfflineStateKnown = true;
        this.connectionError = null;
        this.recoverableConnectionFailure = false;
        this.clearWorkerRecoveryTimer();
        this.workerRecoveryDelayMs = 250;
        this.clearHeldPatience();
      },
      (error: unknown) => {
        this.observeConnectionFailure(connection, toError(error));
        if (this.connection !== connection) return;
        // `connectionReady` is also observed by passive readiness consumers
        // (for example the initial offline-state probe). Keep it a settled
        // notification, not a detached rejected promise. Public operations
        // call ensureReady(), which rethrows this stored error below.
      },
    );
    if (this.disconnected) {
      const ready = this.connectionReady;
      void this.enqueueTransportTransition(async () => {
        await ready;
        if (this.connection !== connection) return;
        if (this.disconnectUnsent) {
          await connection.disconnect();
          this.keepCall("disconnect");
        } else if (this.disconnected) {
          // This tab or another may have reconnected since: the worker knows.
          await connection.disconnect({ repeat: true });
        }
      }).catch(() => undefined);
    }
    return connection;
  }

  private observeConnectionFailure(connection: BrowserWorkerConnection, error: Error): void {
    if (this.shutdownFailure?.connection === connection) {
      if (error instanceof BrowserWorkerUnresponsiveError) this.shutdownFailure.abandon(error);
      return;
    }
    if (this.connection !== connection) return;
    this.connectionError = error;
    this.recoverableConnectionFailure = true;
    this.rejectReconnectWaiters(error);
    this.notifyWorkerRemoteLink();
    // A newer build has the store: this tab reloads to run it too (unless it
    // already reloaded away from this build in its session and loaded it
    // again: then it waits, as below, on every later refusal too).
    if (connection.isOlderThanStore?.()) this.yieldToNewerBuild(connection);
    const refused = this.admissionRefused(connection);
    // A refusal for another reason (an older deploy's schema) means the other
    // tab no longer holds the store: report that refusal. A retry that hit an
    // unresponsive worker says nothing about the other tab, so the held state
    // and its patience stand.
    if (refused) this.startHeldPatience();
    else if (!(error instanceof BrowserWorkerUnresponsiveError)) this.clearHeldPatience();
    // Close the failed connection's port and release its page lock now, so
    // the worker detaches it instead of counting it as a live tab until the
    // page goes away, whether or not this tab ever reconnects. Its follower
    // already failed, so this sends no request and doesn't wait for the
    // worker. A refused admission let go of both already, and the retry
    // shuts it down itself.
    if (!refused && !connection.canRetryInitialConfigurationAdmission?.())
      void connection.shutdown().catch(() => undefined);
    if (error instanceof BrowserWorkerReplacedError && this.mayRecover(connection)) {
      const now = Date.now();
      this.replacements = [...this.replacements.filter((at) => now - at < 60_000), now];
      if (this.replacements.length <= BrowserConnectionManager.REPLACEMENTS_A_MINUTE) {
        // The new worker is there already: join it now, so that what this tab
        // is asked meanwhile waits for it instead of failing.
        this.reopenFailedFollower();
        return;
      }
      // Its workers keep ending: something is wrong with them. Say so to what
      // this tab is asked, and try again now and then.
      this.workerRecoveryDelayMs = 30_000;
    }
    if (recoversByItself(error) || refused) this.scheduleWorkerRecovery(connection);
  }

  /**
   * Wait quietly for the other tab to let go for this long: following a
   * sign-up takes it moments, and an abruptly closed tab is noticed by the
   * worker as soon as the browser drops the page.
   */
  static readonly HELD_BY_ANOTHER_TAB_PATIENCE_MS = 30_000;

  /** Each time one of its tabs closes, WebKit may replace the worker. More than that is a fault. */
  static readonly REPLACEMENTS_A_MINUTE = 20;
  /** When this tab's worker was replaced within the last minute. */
  private replacements: number[] = [];

  private startHeldPatience(): void {
    if (this.heldPatienceTimer !== null || this.heldTooLong) return;
    this.heldPatienceTimer = setTimeout(() => {
      this.heldPatienceTimer = null;
      if (this.shutdownStarted || this.dbClosing) return;
      // Still waiting: the other tab is frozen in the background, or never
      // follows (another build). Say so, and fail what waits, so the app can
      // ask the user to close it; the retries go on.
      this.heldTooLong = true;
      this.wakeReplacementWaiters();
      this.notifyWorkerRemoteLink();
    }, BrowserConnectionManager.HELD_BY_ANOTHER_TAB_PATIENCE_MS);
  }

  private clearHeldPatience(): void {
    if (this.heldPatienceTimer !== null) clearTimeout(this.heldPatienceTimer);
    this.heldPatienceTimer = null;
    if (!this.heldTooLong) return;
    this.heldTooLong = false;
    this.notifyWorkerRemoteLink();
  }

  /**
   * The worker refused this tab because another tab holds this account's
   * store:
   * - under another sign-in: a guest who just signed up here, while another
   *   tab is still the guest. That tab follows the sign-up, or closes.
   * - with another build's schema: another tab still runs the build this
   *   one replaced (or the one that replaced it). That tab reloads, or
   *   closes.
   * The worker watches each tab's page lock, so this tab tries again on its
   * own, meanwhile connecting rather than stopped: its writes wait for the
   * worker in this tab, and its queries and waits go on once it joins. Past
   * `HELD_BY_ANOTHER_TAB_PATIENCE_MS` it reports `held-by-another-tab` and
   * fails those waits with a `StoreHeldByAnotherTabError`, still trying in
   * the background. Any other refused configuration (another worker asset,
   * protocol or storage format) still fails visibly.
   */
  private admissionRefused(connection: BrowserWorkerConnection | null): boolean {
    return !!connection?.waitsForAnotherTab?.();
  }

  /**
   * A newer build of the app wants the store (the worker said so), or has it
   * open (it refused this tab as older): this tab stops taking writes (they
   * fail with `olderBuildError` until it reloads), makes those it took
   * durable, closes its connection so the worker can hand the store over,
   * then reloads, through the app's `onNewerBuild` if it has one. A tab
   * that already reloaded away from this very build in its session, and
   * loaded it again (a CDN still serving it, or a rollback to it), doesn't:
   * it waits, as for a build it can't order, for the rest of the session.
   */
  private yieldToNewerBuild(connection: BrowserWorkerConnection): void {
    if (this.olderBuildError || this.shutdownStarted || this.dbStopping) return;
    const input = this.browserConnectionInput;
    if (this.connection !== connection || !input) return;
    const buildId = browserBuildId(input.schema);
    if (!newerBuildReloadAllowed(buildId)) return;
    this.olderBuildError = new Error(
      "This tab runs an older build of this app than another tab, which has its local store now: reload this tab",
    );
    // A transaction opened before commits through its client, not the Db.
    this.getCurrentClient()?.refuseWrites?.(this.olderBuildError);
    this.wakeReplacementWaiters();
    void (async () => {
      // Writes already taken reach the store before the worker hands it over.
      await connection.flushLocal().catch(() => undefined);
      await connection.shutdown().catch(() => undefined);
    })().then(() => reloadForNewerBuild(buildId));
  }

  /** The error that waits fail with past the patience, saying which other tab to reload. */
  private heldByAnotherTabError(connection: BrowserWorkerConnection, cause: unknown): Error {
    return connection.waitsForAnotherTab?.() === "build"
      ? new StoreHeldByAnotherTabError(
          "Another tab runs another build of this app (another schema) and holds this account's local store: reload the tab that runs the older build, which may be this one (reloading picks up the newest build), or close it. This tab joins once the other lets go; reloading this tab loses its unsynced writes",
          { cause },
        )
      : new StoreHeldByAnotherTabError(undefined, { cause });
  }

  /** Resolves once `failed` is no longer this tab's connection, it shuts down, or `signal` aborts. */
  private replacementOf(failed: BrowserWorkerConnection, signal?: AbortSignal): Promise<void> {
    return new Promise<void>((resolve) => {
      const check = () => {
        if (
          this.connection === failed &&
          !this.olderBuildError &&
          !this.heldTooLong &&
          !this.shutdownStarted &&
          !this.dbStopping &&
          !signal?.aborted
        )
          return;
        this.replacementWaiters.delete(check);
        signal?.removeEventListener("abort", check);
        resolve();
      };
      this.replacementWaiters.add(check);
      signal?.addEventListener("abort", check, { once: true });
      check();
    });
  }

  private wakeReplacementWaiters(): void {
    for (const check of [...this.replacementWaiters]) check();
  }

  private mayRecover(failed: BrowserWorkerConnection): boolean {
    return !(
      this.shutdownStarted ||
      this.dbClosing ||
      this.storageReset ||
      // A tab the inspector attached recovers only on an explicit call, but
      // waiting for another tab's sign-in is no failure of its own.
      (this.connectionScope?.inspectorAttachment && !this.admissionRefused(failed))
    );
  }

  private scheduleWorkerRecovery(failed: BrowserWorkerConnection): void {
    if (this.workerRecoveryTimer !== null || !this.mayRecover(failed)) return;
    const delay = this.workerRecoveryDelayMs;
    this.workerRecoveryDelayMs = Math.min(delay * 2, 30_000);
    this.workerRecoveryTimer = setTimeout(() => {
      this.workerRecoveryTimer = null;
      void this.enqueueTransportTransition(async () => {
        if (
          this.connection !== failed ||
          this.shutdownStarted ||
          this.dbClosing ||
          this.storageReset
        )
          return;
        if (this.admissionRefused(failed)) {
          await this.retryConfigurationAdmission(failed);
          await this.connectionReady;
          return;
        }
        if (!recoversByItself(this.connectionError)) return;
        // Preserve the in-memory runtime, its transaction identities, and its
        // pending durability waiters. Native transport replacement replays the
        // retained outbox through the normal sync and permission path.
        // Worker readiness is sufficient here: recovery also works offline.
        this.reopenFailedFollower();
        await this.connectionReady;
      }).catch((error: unknown) => {
        this.connectionError ??= toError(error);
        this.notifyWorkerRemoteLink();
      });
    }, delay);
  }

  private clearWorkerRecoveryTimer(): void {
    if (this.workerRecoveryTimer !== null) clearTimeout(this.workerRecoveryTimer);
    this.workerRecoveryTimer = null;
  }

  /** Whether `error` ended `connection` and this tab already joins the worker that replaced its own. */
  private joinsNewWorker(connection: BrowserWorkerConnection | null, error: unknown): boolean {
    return (
      error instanceof BrowserWorkerReplacedError &&
      this.connection !== null &&
      this.connection !== connection
    );
  }

  async ensureReady(requirement: ConnectionRequirement, signal?: AbortSignal): Promise<void> {
    if (this.olderBuildError) throw this.olderBuildError;
    if (this.dbStopping || signal?.aborted) return;
    const reset = this.storageReset;
    // Capture before yielding: callers already waiting on a rejected attempt
    // must see that rejection, even if a later API call starts a replacement.
    let connection = reset ? null : this.connection;
    const retry = connection !== null && this.observedConfigurationAdmissionFailure === connection;
    await reset;
    if (this.storageResetError) throw this.storageResetError;
    if (this.dbStopping || signal?.aborted) return;
    // Between a retry's shutdown of the refused connection and its
    // replacement there is none: wait for the replacement.
    connection ??=
      this.connection ??
      (await this.pageAway?.reopened) ??
      (await this.configurationAdmissionRetry);
    if (retry && connection) connection = await this.retryConfigurationAdmission(connection);
    if (this.dbStopping || signal?.aborted) return;
    for (;;) {
      try {
        await (connection ? this.readinessByConnection.get(connection) : this.connectionReady);
        break;
      } catch (error) {
        // A refused tab tries again by itself (see `admissionRefused`): wait
        // for the attempt that joins, as for a reconnect.
        if (connection && this.admissionRefused(connection) && !signal?.aborted) {
          if (this.heldTooLong) throw this.heldByAnotherTabError(connection, error);
          await this.replacementOf(connection, signal);
          // This tab yielded to a newer build meanwhile: it reloads.
          if (this.olderBuildError) throw this.olderBuildError;
          if (this.dbStopping || this.shutdownStarted || signal?.aborted) return;
          connection = this.connection ?? (await this.configurationAdmissionRetry);
          continue;
        }
        if (this.joinsNewWorker(connection, error)) {
          connection = this.connection;
          continue;
        }
        if (
          connection === this.connection &&
          connection?.canRetryInitialConfigurationAdmission?.()
        ) {
          this.observedConfigurationAdmissionFailure = connection;
        }
        throw error;
      }
    }
    await this.connectionReady;
    if (this.dbStopping) return;
    if (this.connectionError) throw this.connectionError;
    if (requirement !== "runtime") {
      for (;;) {
        while (this.disconnected) {
          await this.waitForReconnect(signal);
          if (this.dbStopping || signal?.aborted) return;
        }
        await this.transportTransition;
        if (!this.disconnected || this.dbStopping || signal?.aborted) break;
      }
    }
    if (this.host.config.serverUrl && requirement === "server") {
      for (;;) {
        const asked = this.connection;
        try {
          await asked?.waitForServerConnection();
          break;
        } catch (error) {
          if (!this.joinsNewWorker(asked, error)) throw error;
        }
      }
    }
  }

  private retryConfigurationAdmission(
    failed: BrowserWorkerConnection,
  ): Promise<BrowserWorkerConnection | null> {
    if (this.configurationAdmissionRetry) return this.configurationAdmissionRetry;
    if (failed !== this.connection) return Promise.resolve(this.connection);
    const retry = (async () => {
      await failed.shutdown();
      if (this.dbClosing || failed !== this.connection) return null;
      this.connection = null;
      this.connectionReady = null;
      this.connectionError = null;
      this.observedConfigurationAdmissionFailure = null;
      return this.openBrowserWorkerConnection();
    })();
    this.configurationAdmissionRetry = retry;
    void retry
      .finally(() => {
        if (this.configurationAdmissionRetry === retry) this.configurationAdmissionRetry = null;
      })
      .catch(() => undefined);
    return retry;
  }

  shouldDeferSubscriptionStart(requirement: ConnectionRequirement): boolean {
    return requirement === "server";
  }
  isExplicitlyOffline(): boolean {
    return this.disconnected;
  }
  override initialExplicitOfflineState(): Promise<void> | null {
    return this.initialExplicitOfflineStateKnown ? null : this.connectionReady;
  }
  async waitForReconnect(signal?: AbortSignal): Promise<void> {
    if (signal?.aborted) return;
    if (!this.disconnected) {
      await this.transportTransition;
      if (this.connectionError) throw this.connectionError;
      if (!this.disconnected) return;
    }
    await new Promise<void>((resolve, reject) => {
      let settled = false;
      const finish = (error?: Error) => {
        if (settled) return;
        settled = true;
        this.reconnectWaiters.delete(finish);
        signal?.removeEventListener("abort", onAbort);
        if (error) reject(error);
        else resolve();
      };
      const onAbort = () => finish();
      signal?.addEventListener("abort", onAbort, { once: true });
      this.reconnectWaiters.add(finish);
      if (signal?.aborted) finish();
      else if (this.connectionError) finish(this.connectionError);
    });
  }

  async disconnect(): Promise<void> {
    if (!this.host.config.serverUrl) {
      throw new Error("Db.disconnect() requires a configured serverUrl.");
    }
    await this.enqueueTransportTransition(() =>
      this.withReplacedWorker("disconnect", async () => {
        const connection = await this.attachedConnection();
        await connection?.disconnect();
        // Report explicit offline only after the worker confirms disconnect.
        this.keepCall("disconnect");
        this.disconnectUnsent = connection === null;
      }),
    );
  }

  async reconnect(): Promise<void> {
    if (!this.host.config.serverUrl) {
      throw new Error("Db.reconnect() requires a configured serverUrl.");
    }
    await this.enqueueTransportTransition(() =>
      this.withReplacedWorker("reconnect", async () => {
        if (this.shutdownStarted) throw new Error("Browser connection manager is shut down");
        if (this.pageAway) await this.pageAway.reopened;
        if (this.recoverableConnectionFailure) this.reopenFailedFollower();
        const connection = await this.attachedConnection();
        if (this.connectionError) throw this.connectionError;
        if (!connection) throw new Error("Browser worker connection is unavailable");
        await connection.reconnect(
          JSON.stringify(runtimeAuth(this.host.config)),
          runtimeSessionClaims(this.host.config),
        );
        this.keepCall("reconnect");
      }),
    );
    if (!this.disconnected) this.resolveReconnectWaiters();
  }

  /** The connection, once a page that is away is back and has opened one. */
  private async attachedConnection(): Promise<BrowserWorkerConnection | null> {
    do {
      await this.pageAway?.reopened;
      await this.connectionReady;
    } while (this.pageAway);
    return this.connection;
  }

  /** The app's last call decides whether this tab is offline. */
  private keepCall(call: "disconnect" | "reconnect"): void {
    this.disconnectUnsent = false;
    this.disconnected = call === "disconnect";
    this.publishExplicitOfflineState();
  }

  /**
   * Runs `toggle`, which takes the tab on- or offline as the app asked with
   * `call`, and once more with a new worker if it found that the old one is
   * gone: nobody noticed while the tab was offline. Doing either twice
   * changes nothing. If the new one is gone too, the tab joins the next one as
   * the app asked, unless another tab has chosen there by then.
   */
  private async withReplacedWorker(
    call: "disconnect" | "reconnect",
    toggle: () => Promise<void>,
  ): Promise<void> {
    try {
      await toggle();
    } catch (error) {
      if (!(error instanceof BrowserWorkerReplacedError) && !this.workerIsGone()) throw error;
      this.keepCall(call);
      this.reopenFailedFollower();
      await toggle();
    }
  }

  /** Whether the connection failed as its worker stopped answering. */
  private workerIsGone(): boolean {
    return (
      this.recoverableConnectionFailure &&
      this.connectionError instanceof BrowserWorkerUnresponsiveError &&
      !this.shutdownStarted &&
      !this.dbClosing &&
      !this.storageReset
    );
  }

  override updateAuth(auth: AuthUpdate): void {
    // The persistent root belongs to the principal that opened it. Check
    // before mutating Db config or forwarding anything to the worker, so a
    // rejected Alice -> Bob switch cannot expose Alice's local rows to Bob.
    const nextConfig = {
      ...this.host.config,
      ...(auth.mode === "bearer"
        ? { jwtToken: auth.jwtToken, cookieSession: undefined }
        : { jwtToken: undefined, cookieSession: auth.cookieSession }),
    } as DbForConnection["config"];
    setTrustedReservedSession(
      nextConfig,
      auth.mode === "bearer" ? auth.trustedReservedSession : undefined,
    );
    assertBrowserStorageOwnerUnchanged(this.host.config, nextConfig);
    super.updateAuth(auth);
    const connection = this.connection;
    if (!connection) return;
    void connection
      .updateAuth(JSON.stringify(runtimeAuth(nextConfig)), runtimeSessionClaims(nextConfig))
      .catch((error: unknown) => {
        this.observeConnectionFailure(connection, toError(error));
      });
  }

  async deleteClientStorage(): Promise<{ pendingUploads?: number } | void> {
    // A reset already in progress (e.g. another tab deleted the shared
    // storage) has detached this Db's client and connection; it is the
    // delete, so wait for it rather than reopening mid-reset.
    if (this.storageReset) return this.storageReset;
    // A Db that hasn't read or written yet has no worker connection, and
    // without one there would be nothing to delete through: open it, as the
    // direct manager opens its client, so the delete reaches the storage.
    if (!this.connection && !this.getCurrentClient()) this.getClient({});
    // Another tab may hold this account's store under another sign-in (a
    // guest signed up here and now signs out, while another tab is still the
    // guest). Wait for it to let go, as reads and writes do: it follows the
    // sign-up and sign-out, or closes. Past the patience this fails with a
    // `StoreHeldByAnotherTabError`, and the delete can be tried again: a
    // delete asked for past the patience tries to join at once, rather than
    // at the next background attempt, and fails at once if still held.
    const held = this.connection;
    if (held && this.heldTooLong && this.admissionRefused(held))
      await this.retryConfigurationAdmission(held);
    await this.ensureReady("runtime");
    if (this.storageReset) return this.storageReset;
    if (!this.connection)
      throw new Error("deleteClientStorage(): the browser worker is not connected");
    const deletion = await this.connection.deleteStorage();
    await this.storageReset;
    return deletion;
  }

  override openStoreToUpload(): boolean {
    if (!this.connection && !this.getCurrentClient() && !this.storageReset) this.getClient({});
    return true;
  }

  override async storePendingUploads(): Promise<number | undefined> {
    if (!this.connection || this.storageReset) return undefined;
    return (await this.connection.storePendingUploads?.().catch(() => undefined)) ?? undefined;
  }

  override isUsable(): boolean {
    return !this.shutdownStarted && !this.storageReset && !this.storageResetError;
  }

  override async openInspectorControlPort(signal?: AbortSignal): Promise<MessagePort> {
    await waitForInspectorOpening(this.connectionReady ?? Promise.resolve(), signal);
    if (!this.connection) throw new Error("Shared browser runtime is not connected");
    return this.connection.openInspectorControlPort(signal);
  }

  private beginStorageReset(scope: BrowserConnectionScope, resetId: number): void {
    if (
      scope.resetReason ||
      (this.connectionScope !== scope && this.shutdownFailure?.scope !== scope)
    )
      return;
    scope.resetReason = new Error(
      `Browser foreground lease released after storage reset ${resetId}`,
    );
    this.clearWorkerRecoveryTimer();
    this.host.clearAuthenticatedInspectorLocalReads();
    this.connection = null;
    this.connectionReady = null;
    this.foregroundNodeLease = undefined;
    this.initialExplicitOfflineStateKnown = false;
    const client = this.detachClient();
    const reset = runCleanupSteps([
      () => client?.discard(),
      () => scope.lease?.releaseAfterStorageReset(scope.resetReason!),
      () => {
        if (this.shutdownFailure?.scope === scope) this.shutdownFailure.reset();
      },
      () => scope.connection.shutdown(),
      async () => {
        if (this.shutdownStarted || this.connectionScope !== scope) return;
        if (scope.inspectorAttachment) {
          this.storageResetError = new Error(
            "Inspector storage was reset; a new attachment is required",
          );
          return;
        }
        const successor = await this.host.runtimeSource.acquireBrowserForegroundNodeLease(
          this.host.config,
        );
        if (this.shutdownStarted || this.connectionScope !== scope) await successor.retire();
        else this.foregroundNodeLease = successor;
      },
    ]).finally(() => {
      if (this.storageReset !== reset) return;
      this.storageReset = null;
      if (this.connectionScope === scope) this.connectionScope = null;
    });
    this.storageReset = reset;
    // A reset received by another tab has no direct promise consumer yet.
    // Retain its failure for subsequent synchronous client access/readiness.
    void reset.catch((error: unknown) => {
      this.storageResetError ??= toError(error);
    });
  }

  /**
   * A follower transport failure closes its MessagePort by design. Reusing the
   * old wrapper would only repeat its stored failure, so explicit reconnect
   * acquires a new follower against the same durable SharedWorker namespace.
   */
  private reopenFailedFollower(): void {
    if (!this.recoverableConnectionFailure) return;
    this.clearWorkerRecoveryTimer();
    this.host.clearAuthenticatedInspectorLocalReads();
    // The failed connection was shut down when its failure was observed.
    this.connection = null;
    this.connectionReady = null;
    this.connectionError = null;
    this.initialExplicitOfflineStateKnown = false;
    this.recoverableConnectionFailure = false;
    this.openBrowserWorkerConnection();
  }

  private reloadAfterStorageInvalidation(connection: BrowserWorkerConnection): void {
    if (this.connection !== connection) return;
    this.connectionError = new Error("IndexedDB storage was externally invalidated");
    reloadAfterStorageInvalidation();
  }

  override async waitForPendingWrites(): Promise<void> {
    const connection = this.connection ?? (await this.pageAway?.reopened);
    await connection?.waitForPendingWrites();
  }

  override async shutdown(): Promise<void> {
    if (this.shutdownStarted) return;
    this.shutdownStarted = true;
    this.clearWorkerRecoveryTimer();
    this.stopHoldingAcrossPageCache?.();
    this.stopHoldingAcrossPageCache = null;
    this.pageAway?.reopen(null);
    this.pageAway = null;
    if (this.heldPatienceTimer !== null) clearTimeout(this.heldPatienceTimer);
    this.heldPatienceTimer = null;
    this.wakeReplacementWaiters();
    // Started before the runtime and never adopted: nothing else holds it.
    const early = this.earlyConnection;
    this.earlyConnection = undefined;
    void early?.shutdown();
    const connection = this.connection;
    const scope = this.connectionScope;
    const admissionError = this.connectionError;
    this.connection = null;
    this.connectionReady = null;
    this.browserConnectionInput = null;
    this.initialExplicitOfflineStateKnown = false;
    this.resolveReconnectWaiters();
    const unregisterInspectorControl = this.unregisterInspectorControl;
    this.unregisterInspectorControl = null;

    const lease = this.foregroundNodeLease;
    this.foregroundNodeLease = undefined;
    const client = this.getCurrentClient();
    let workerFailure: Error | null = null;
    let flushFailed = false;
    let notifyAbandoned!: () => void;
    const abandoned = new Promise<void>((resolve) => {
      notifyAbandoned = resolve;
    });
    const abandon = (error: Error) => {
      if (workerFailure) return;
      workerFailure = error;
      // Shutdown owns this lifetime now. Disable minting before even a best-effort
      // retirement can transfer ownership; a mere reconnect never reaches here.
      try {
        this.detachClient()?.discard();
      } catch {
        // The causal worker failure remains first even if local disposal fails.
      } finally {
        lease?.abandonAfterWorkerFailure(error);
        notifyAbandoned();
      }
    };
    this.shutdownFailure = { connection, scope, abandon, reset: notifyAbandoned };
    if (admissionError instanceof BrowserWorkerUnresponsiveError) abandon(admissionError);

    try {
      await runCleanupSteps([
        () => {
          if (workerFailure) throw workerFailure;
        },
        () => unregisterInspectorControl?.(),
        () => this.storageReset ?? undefined,
        async () => {
          if (workerFailure) throw workerFailure;
          if (scope?.resetReason) return;
          // Configuration rejection is not a dead realm: skip the absent follower
          // flush, but retain the lease's ordinary clean-return semantics.
          if (admissionError) return;
          try {
            await Promise.race([
              connection?.flushLocal(),
              abandoned.then(() => {
                if (workerFailure) throw workerFailure;
              }),
            ]);
          } catch (error) {
            flushFailed = true;
            if (workerFailure) throw workerFailure;
            if (error instanceof BrowserWorkerUnresponsiveError) abandon(error);
            throw error;
          }
        },
        async () => {
          if (workerFailure) throw workerFailure;
          if (scope?.resetReason) return;
          if (!lease) return;
          let finishFailed = false;
          let finishError: unknown;
          const finish = async () => {
            try {
              const runtime = client?.getRuntime();
              if (!runtime) {
                if (flushFailed) await lease.retire();
                else await lease.returnWithHighWater(lease.confirmedTxTime);
              } else if (!runtime.quiesceForegroundTxTimeHighWater) {
                await lease.retire();
              } else {
                // Even after an ordinary flush failure, close mutation admission
                // and drain started writes before releasing this identity. A
                // failed flush cannot establish a clean durable handoff.
                const highWater = await runtime.quiesceForegroundTxTimeHighWater();
                if (scope?.resetReason) return;
                if (scope?.leaseWorkerReplaced && lease.releaseAfterWorkerReplacement) {
                  lease.releaseAfterWorkerReplacement(
                    new Error("Foreground lease owner was replaced"),
                  );
                } else if (flushFailed) await lease.retire();
                else await lease.returnWithHighWater(highWater);
              }
            } catch (error) {
              if (error === scope?.resetReason) return;
              finishFailed = true;
              finishError = workerFailure ?? error;
              // Abandonment rejects this fallback too; never replace the first
              // failure or retry an unknown clean return.
              await lease.retire().catch(() => undefined);
              throw finishError;
            }
          };
          // A causal failure may arrive while high-water capture or lease finish
          // is already in flight. Its background work cannot hold shutdown open.
          await Promise.race([
            finish(),
            abandoned.then(() => {
              if (finishFailed) throw finishError;
              if (workerFailure) throw workerFailure;
            }),
          ]);
        },
        () => {
          // The tab view is non-durable; only its worker owns persistence shutdown.
          this.detachClient()?.discard();
        },
        () => super.shutdown(),
        () => (scope?.resetReason ? undefined : connection?.shutdown()),
        () => this.storageReset ?? undefined,
        () => {
          if (workerFailure) throw workerFailure;
        },
      ]);
    } finally {
      this.shutdownFailure = null;
      if (this.connectionScope === scope) this.connectionScope = null;
    }
  }

  private resolveReconnectWaiters(): void {
    const waiters = [...this.reconnectWaiters];
    this.reconnectWaiters.clear();
    for (const settle of waiters) settle();
  }

  private rejectReconnectWaiters(error: Error): void {
    const waiters = [...this.reconnectWaiters];
    this.reconnectWaiters.clear();
    for (const settle of waiters) settle(error);
  }

  /**
   * A persistent browser namespace has one worker-owned upstream connection.
   * The initiating tab receives the RPC result too, but every attached tab
   * must make the same explicit-offline choice for its reads.
   */
  private setExplicitOffline(connection: BrowserWorkerConnection, offline: boolean): void {
    // A call the worker has not heard yet is newer than what it knows.
    if (this.connection !== connection || this.disconnectUnsent) return;
    this.disconnected = offline;
    this.publishExplicitOfflineState();
    if (!offline) this.resolveReconnectWaiters();
  }

  protected override transportLinkState(): RemoteLinkState {
    // A failed follower cannot receive the worker's answer.
    if (this.heldTooLong) return "unavailable";
    if (this.connectionError && this.admissionRefused(this.connection)) return "connecting";
    return this.connectionError ? "unavailable" : this.workerRemoteLink;
  }

  protected override onTransportLinkStateChange(listener: () => void, signal: AbortSignal): void {
    if (signal.aborted) return;
    this.workerRemoteLinkListeners.add(listener);
    signal.addEventListener("abort", () => this.workerRemoteLinkListeners.delete(listener), {
      once: true,
    });
  }

  protected override transportLinkStatus(): LinkStatus {
    // A failed follower cannot receive the worker's answer.
    if (this.heldTooLong) return offlineLink("held-by-another-tab", true);
    if (this.connectionError && this.admissionRefused(this.connection)) return CONNECTING;
    if (this.connectionError) return offlineLink("stopped");
    // This Db has a server configured, so a worker that has not dialled yet
    // (it may still wait for a credential) is about to connect, not local-only.
    if (this.workerLinkStatus) {
      return this.workerLinkStatus.state === "local-only" ? CONNECTING : this.workerLinkStatus;
    }
    switch (this.workerRemoteLink) {
      case "connected":
        return CONNECTED;
      case "unavailable":
        return offlineLink("network");
      default:
        return CONNECTING;
    }
  }

  private setWorkerRemoteLink(
    connection: BrowserWorkerConnection,
    state: RemoteLinkState,
    link: LinkStatus | null = null,
  ): void {
    if (this.connection !== connection) return;
    this.workerRemoteLink = state;
    this.workerLinkStatus = link;
    this.notifyWorkerRemoteLink();
  }

  private notifyWorkerRemoteLink(): void {
    for (const listener of [...this.workerRemoteLinkListeners]) listener();
    this.notifySyncStatus();
  }

  private enqueueTransportTransition(run: () => void | Promise<void>): Promise<void> {
    const transition = this.transportTransition.then(run, run);
    this.transportTransition = transition.catch(() => undefined);
    return transition;
  }
}

function runtimeAuth(config: DbForConnection["config"]): Record<string, unknown> {
  return {
    jwt_token: config.jwtToken ?? null,
    ...(config.jwtToken && config.localFirstFounding
      ? { local_first_founding: config.localFirstFounding }
      : {}),
    ...(config.adminSecret ? { admin_secret: config.adminSecret } : {}),
    ...(config.cookieSession ? { backend_session: config.cookieSession } : {}),
  };
}

function runtimeSessionClaims(config: DbForConnection["config"]): Record<string, unknown> {
  return (
    resolveClientInternalSessionSync({
      ...config,
      trustedReservedSession: getTrustedReservedSession(config),
    })?.claims ?? {}
  );
}
