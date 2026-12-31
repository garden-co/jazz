import { authFailureReasonOf } from "../auth-state.js";
import type {
  BrowserFollowerConnection,
  BrowserFollowerConnectionContext,
} from "../runtime-source.js";
import { BrowserWorkerTransportPump, transferableFrames } from "./browser-worker-transport.js";
import {
  BrowserWorkerReplacedError,
  BrowserWorkerUnresponsiveError,
  deserializeBrowserRelayError,
  watchWorkerLock,
  type BrowserFollowerPortEvent,
  type BrowserFollowerPortRequest,
  type BrowserWorkerLinkFate,
  type InspectorAttachmentBinding,
} from "./browser-worker-protocol.js";
import type { NativeRuntimeAdapter } from "./native-runtime-adapter.js";
import { IndexedDbPageStore } from "../indexeddb-page-store.js";
import {
  closeInspectorControlPort,
  inspectorControlAbortError,
  waitForInspectorOpening,
} from "./inspector-control-lifecycle.js";
import { toError } from "../util.js";

/** What a reply carries beyond its success (see the worker's `result`). */
type RequestReply = { pendingUploads?: number };

/** A storage deletion: how many of the store's writes it took that the server hadn't confirmed. */
export type StorageDeletion = { pendingUploads?: number };

type PendingRequest = {
  type: BrowserFollowerPortRpcRequest["type"] | "open-inspector-control";
  resolve: (reply?: RequestReply) => void;
  reject: (error: Error) => void;
};

type BrowserFollowerPortRpcRequest =
  | {
      type: "init";
      sessionClaims: Record<string, unknown>;
      inspectorBinding?: InspectorAttachmentBinding;
    }
  | { type: "wait-server" }
  | { type: "disconnect"; repeat?: true }
  | { type: "flush-local" }
  | { type: "flush-pending-writes" }
  | { type: "close"; releaseContext?: boolean }
  | { type: "prepare-storage-reset" }
  | { type: "store-pending-uploads" }
  | { type: "finish-storage-reset" }
  | { type: "abort-storage-reset" }
  | { type: "reconnect"; authJson: string; sessionClaims: Record<string, unknown> };

// Connection policy, not an operation deadline. A matching pong keeps even
// an indefinitely pending server/durability wait alive.
const DEFAULT_PROBE_TIMING: BrowserFollowerProbeTiming = Object.freeze({
  intervalMs: 30_000,
  replyMs: 30_000,
});
let probeTiming = DEFAULT_PROBE_TIMING;

export type BrowserFollowerProbeTiming = Readonly<{ intervalMs: number; replyMs: number }>;

/**
 * Scale the probe policy for real-worker liveness tests in this page realm.
 * No runtime option or worker message reaches it; pass nothing to restore.
 * Connections read it whenever they arm a watchdog.
 */
export function setBrowserFollowerProbeTimingForTest(timing?: BrowserFollowerProbeTiming): void {
  probeTiming = timing ?? DEFAULT_PROBE_TIMING;
}
const CALLBACK_SUSPENSION_SLACK_MS = 1_000;

/** Connects one tab's non-durable in-memory runtime to the elected worker. */
export class MessagePortBrowserFollowerConnection implements BrowserFollowerConnection {
  private pump: BrowserWorkerTransportPump | null = null;
  private readonly pendingFrames: Uint8Array[][] = [];
  private readonly readyPromise: Promise<void>;
  private inspectorAttachmentPhysicalDbName: string | null = null;
  private peerAuthority?: { node: Uint8Array; epoch: bigint; features: number };
  private workerRealmId?: string;
  private readonly workerWatch = new AbortController();
  private readonly pending = new Map<number, PendingRequest>();
  private nextRequestId = 1;
  private closed = false;
  private failed: Error | null = null;
  private readonly disposeQueryCoverageTrace: (() => void) | null;
  private readonly disposeLocalSettlementObserver: () => void;
  private localSettlementsPending = false;
  private resumeProbePending = false;
  /** The worker admitted this follower; until then, init RPCs carry the probes. */
  private established = false;
  private readonly connectionId = crypto.randomUUID();
  private nextProbeNonce = 1;
  private probeNonce: number | null = null;
  private watchdogTimer: number | NodeJS.Timeout | null = null;
  private watchdogEpoch = 0;
  /**
   * The parts of the worker's link fate this connection last applied;
   * `undefined` until its first one arrives (with its admission).
   */
  private appliedFailure: string | null | undefined = undefined;
  private appliedAuthFailure: string | null | undefined = undefined;

  constructor(
    private readonly runtime: NativeRuntimeAdapter,
    private readonly port: MessagePort,
    sessionClaims: Record<string, unknown>,
    private readonly dbName: string | null,
    private readonly callbacks: Pick<
      BrowserFollowerConnectionContext,
      | "onAuthFailure"
      | "onAuthRestored"
      | "onExplicitOfflineChange"
      | "onRemoteLinkChange"
      | "onFailure"
      | "onStorageReset"
      | "onStorageInvalidated"
      | "onNewerBuild"
    >,
    private readonly traceRelay = false,
    inspectorBinding?: InspectorAttachmentBinding,
  ) {
    port.addEventListener("message", this.onMessage);
    port.addEventListener("messageerror", this.onMessageError);
    port.start();
    globalThis.addEventListener?.("pageshow", this.onResume);
    globalThis.document?.addEventListener("visibilitychange", this.onVisibilityChange);
    globalThis.document?.addEventListener("resume", this.onResume);
    this.disposeLocalSettlementObserver = runtime.onLocalSettlementChange((pending) => {
      this.localSettlementsPending = pending;
      if (this.wantsWatchdog()) this.armWatchdog();
      else this.clearWatchdog();
    });
    this.disposeQueryCoverageTrace = traceRelay
      ? runtime.onQueryCoverageTrace((entry) => {
          if (this.closed) return;
          this.port.postMessage({
            type: "diagnostic-query-coverage",
            ...entry,
          } satisfies BrowserFollowerPortRequest);
        })
      : null;

    // Establish the accepted peer with this tab's claims before any runtime
    // frames can be delivered. MessagePort ordering keeps the handshake ahead
    // of the pump's first outbound frame.
    const initialized = this.request({
      type: "init",
      sessionClaims,
      ...(inspectorBinding ? { inspectorBinding } : {}),
    });
    const connected = (async () => {
      await initialized;
      const transport = await runtime.connectUpstreamPeer(this.peerAuthority);
      if (this.closed || this.failed) {
        await runtime.retirePeerTransport(transport);
        throw this.failed ?? new Error("Browser follower connection is closed");
      }
      this.pump = new BrowserWorkerTransportPump(
        runtime,
        transport,
        (frames) => {
          const copies = transferableFrames(frames);
          this.port.postMessage(
            { type: "frames", frames: copies } satisfies BrowserFollowerPortRequest,
            copies.map((frame) => frame.buffer),
          );
        },
        (error) => {
          const failure = toError(error);
          // Retirement can itself fail after the causal transport failure.
          // Preserve the first error and notify remote waiters before teardown.
          if (this.failed || this.closed) return;
          runtime.reportRemoteServerTransportError(failure);
          this.fail(failure);
        },
        traceRelay
          ? (entries) => {
              console.debug(
                "JAZZ_AUX_RELAY",
                entries.map((entry) => ({ ...entry, hop: "tab-worker" })),
              );
            }
          : undefined,
      );
      for (const frames of this.pendingFrames.splice(0)) this.pump.receive(frames);
    })();
    this.readyPromise = Promise.all([initialized, connected]).then(() => undefined);
    void this.readyPromise.then(
      () => {
        this.established = true;
        this.armWatchdog();
      },
      (error: unknown) => this.fail(toError(error)),
    );
  }

  async ready(): Promise<void> {
    await this.readyPromise;
    if (this.failed) throw this.failed;
    if (this.closed) throw new Error("Browser follower connection is closed");
  }

  /** A worker-issued receipt, not caller-supplied authority. */
  getAuthenticatedInspectorAttachmentPhysicalDbName(): string | null {
    return this.inspectorAttachmentPhysicalDbName;
  }

  async waitForServerConnection(): Promise<void> {
    await this.ready();
    await this.request({ type: "wait-server" });
  }

  async disconnect(options?: { repeat?: true }): Promise<void> {
    await this.ready();
    await this.request({ type: "disconnect", ...options });
  }

  async deleteStorage(): Promise<StorageDeletion> {
    await this.ready();
    if (!this.dbName) throw new Error("Browser storage reset requires its IndexedDB name");
    const prepared = await this.request({ type: "prepare-storage-reset" });
    try {
      await IndexedDbPageStore.destroy(this.dbName);
    } catch (error) {
      await this.request({ type: "abort-storage-reset" }).catch(() => undefined);
      throw error;
    }
    await this.request({ type: "finish-storage-reset" });
    return { pendingUploads: prepared?.pendingUploads };
  }

  async storePendingUploads(): Promise<number | undefined> {
    await this.ready();
    const answer = (await this.request({ type: "store-pending-uploads" })) as
      | { pendingUploads?: number }
      | undefined;
    return answer?.pendingUploads;
  }

  async openInspectorControlPort(signal?: AbortSignal): Promise<MessagePort> {
    await waitForInspectorOpening(this.ready(), signal);
    if (signal?.aborted) throw inspectorControlAbortError();

    const channel = new MessageChannel();
    const id = this.nextRequestId++;
    let rejectPending: (error: Error) => void = () => {};
    const promise = new Promise<void>((resolve, reject) => {
      rejectPending = reject;
      this.pending.set(id, { type: "open-inspector-control", resolve: () => resolve(), reject });
    });
    let controlClosed = false;
    const closeControl = () => {
      if (controlClosed) return;
      controlClosed = true;
      closeInspectorControlPort(channel.port1);
    };
    const onAbort = () => {
      if (!this.pending.delete(id)) return;
      closeControl();
      rejectPending(inspectorControlAbortError());
    };
    signal?.addEventListener("abort", onAbort, { once: true });
    this.armWatchdog();
    try {
      this.port.postMessage(
        {
          type: "open-inspector-control",
          id,
          port: channel.port2,
        } satisfies BrowserFollowerPortRequest,
        [channel.port2],
      );
    } catch (error) {
      channel.port2.close();
      this.fail(toError(error));
    }
    try {
      await promise;
      if (signal?.aborted) {
        closeControl();
        throw inspectorControlAbortError();
      }
      return channel.port1;
    } catch (error) {
      this.pending.delete(id);
      closeControl();
      throw error;
    } finally {
      signal?.removeEventListener("abort", onAbort);
    }
  }

  async reconnect(authJson: string, sessionClaims: Record<string, unknown>): Promise<void> {
    await this.ready();
    await this.request({ type: "reconnect", authJson, sessionClaims });
    // `reconnect` acknowledges that the worker started a new upstream attempt;
    // it does not establish that attempt. Keep the original remote failure
    // latched until the worker confirms an actual negotiated server connection.
    await this.request({ type: "wait-server" });
    this.runtime.clearRemoteServerTransportError();
  }

  updateAuth(authJson: string, sessionClaims: Record<string, unknown>): void {
    if (this.closed || this.failed) return;
    void this.ready()
      .then(() => {
        this.port.postMessage({
          type: "update-auth",
          authJson,
          sessionClaims,
        } satisfies BrowserFollowerPortRequest);
      })
      .catch((error: unknown) => this.fail(toError(error)));
  }

  async shutdown(releaseContext = false): Promise<void> {
    if (this.closed) return;
    await this.request({ type: "close", releaseContext });
    this.dispose(new Error("Browser follower connection is closed"));
  }

  /**
   * Detach from the worker now, without waiting for it: the page is leaving
   * for the back/forward cache (see `page-cache`). The worker detaches the
   * tab and sends nothing back, so Chrome has no message to evict the cached
   * page for. The runtime keeps its writes; the connection that replaces
   * this one on return replays them, as after a worker failure.
   *
   * Declines (`false`) while work waits on the worker (an operation, or a
   * write the worker hasn't settled yet): its outcome would be lost. That page keeps its connection, and with it its liveness
   * lock, while it is cached.
   */
  leaveForPageCache(): boolean {
    if (this.closed || this.failed || !this.established || this.hasPendingWork()) return false;
    try {
      // As a tab that closes: the last tab out releases the worker's hold on
      // the store, so a tab under another sign-in may open it meanwhile.
      this.port.postMessage({
        type: "close",
        releaseContext: true,
      } satisfies BrowserFollowerPortRequest);
    } catch {
      // A port that can't send is as good as closed; disposal still detaches it.
    }
    this.dispose(new Error("Browser follower connection left for the back/forward cache"));
    return true;
  }

  async waitForPendingWrites(): Promise<void> {
    await this.flushLocal();
    await this.request({ type: "flush-pending-writes" });
  }

  async flushLocal(): Promise<void> {
    await this.ready();
    await this.pump!.flush();
    const workerBarrier = this.request({ type: "flush-local" });
    await this.runtime.flushLocalSettlements();
    this.port.postMessage({ type: "flush-local-observed" } satisfies BrowserFollowerPortRequest);
    await workerBarrier;
  }

  detachForReconnect(): void {
    this.dispose(new Error("Browser follower connection is reconnecting"));
  }

  private request(request: BrowserFollowerPortRpcRequest): Promise<RequestReply | undefined> {
    if (this.failed) return Promise.reject(this.failed);
    if (this.closed) return Promise.reject(new Error("Browser follower connection is closed"));
    const id = this.nextRequestId++;
    const message = { ...request, id };
    const promise = new Promise<RequestReply | undefined>((resolve, reject) => {
      this.pending.set(id, { type: request.type, resolve, reject });
    });
    this.armWatchdog();
    try {
      this.port.postMessage(message satisfies BrowserFollowerPortRequest);
    } catch (error) {
      this.fail(toError(error));
    }
    return promise;
  }

  private clearWatchdog(): void {
    if (this.watchdogTimer !== null) clearTimeout(this.watchdogTimer);
    this.watchdogTimer = null;
    this.probeNonce = null;
    this.watchdogEpoch++;
  }

  private armWatchdog(): void {
    if (this.closed || this.failed || !this.wantsWatchdog() || this.watchdogTimer !== null) return;
    this.scheduleWatchdog(probeTiming.intervalMs, false);
  }

  private scheduleWatchdog(delay: number, awaitingReply: boolean): void {
    const epoch = ++this.watchdogEpoch;
    const deadline = Date.now() + delay;
    this.watchdogTimer = setTimeout(() => {
      if (epoch !== this.watchdogEpoch || this.closed || this.failed) return;
      this.watchdogTimer = null;
      if (!this.wantsWatchdog()) {
        this.clearWatchdog();
        return;
      }
      // A suspended page must not consume a reply grace during time in which
      // it could not dispatch messages. Fence the old reply and probe afresh.
      if (!awaitingReply || Date.now() > deadline + CALLBACK_SUSPENSION_SLACK_MS) {
        this.sendProbe();
        return;
      }
      const error = new BrowserWorkerUnresponsiveError(
        "Browser worker connection is unresponsive. Pending operation outcomes are unknown; operations were not retried.",
      );
      this.runtime.reportRemoteServerTransportError(error);
      this.fail(error);
    }, delay);
  }

  private sendProbe(): void {
    this.clearWatchdog();
    if (this.closed || this.failed || !this.wantsWatchdog()) return;
    const nonce = this.nextProbeNonce++;
    this.probeNonce = nonce;
    // Arm first so a synchronous adapter reply cannot leave an expiry behind.
    this.scheduleWatchdog(probeTiming.replyMs, true);
    try {
      this.port.postMessage({
        type: "runtime-probe",
        connectionId: this.connectionId,
        nonce,
      } satisfies BrowserFollowerPortRequest);
    } catch (error) {
      this.fail(toError(error));
    }
  }

  private readonly onResume = (): void => {
    // A worker can die while the page survives, even without an outstanding
    // control RPC. One matching pong returns an otherwise idle follower to rest.
    this.resumeProbePending = true;
    this.sendProbe();
  };

  private hasPendingWork(): boolean {
    return this.pending.size > 0 || this.localSettlementsPending || this.resumeProbePending;
  }

  /**
   * Probe the worker while work waits on it, and while the page is visible:
   * a visible tab that sits idle when the worker dies (another tab crashed
   * it) has no other cue to notice and reopen it, and the writes the dead
   * worker still held upload only once some tab does. A hidden page rests
   * and probes when it becomes visible again.
   */
  private wantsWatchdog(): boolean {
    return (
      this.hasPendingWork() ||
      (this.established && globalThis.document?.visibilityState === "visible")
    );
  }

  private readonly onVisibilityChange = (): void => {
    if (globalThis.document?.visibilityState === "visible") this.onResume();
  };

  private readonly onMessage = (event: MessageEvent<BrowserFollowerPortEvent>): void => {
    if (this.closed || this.failed) return;
    const message = event.data;
    if (message.type === "runtime-pong") {
      if (message.connectionId !== this.connectionId || message.nonce !== this.probeNonce) return;
      this.resumeProbePending = false;
      this.clearWatchdog();
      this.armWatchdog();
      return;
    }
    if (message.type === "frames") {
      if (this.pump) this.pump.receive(message.frames);
      else this.pendingFrames.push(message.frames);
      return;
    }
    if (message.type === "transport-state") {
      this.callbacks.onExplicitOfflineChange?.(message.explicitlyDisconnected);
      return;
    }
    if (message.type === "link-fate") {
      this.applyLinkFate(message.fate);
      return;
    }
    if (message.type === "mutation-error") {
      this.runtime.reportRemoteMutationError(message.event);
      return;
    }
    if (message.type === "storage-failure") {
      this.runtime.reportLocalStorageFailure(message.message);
      return;
    }
    if (message.type === "storage-reset") {
      for (const [id, pending] of this.pending) {
        if (pending.type !== "finish-storage-reset") continue;
        this.pending.delete(id);
        pending.resolve();
      }
      if (!this.wantsWatchdog()) this.clearWatchdog();
      this.port.postMessage({
        type: "storage-reset-observed",
        resetId: message.resetId,
      } satisfies BrowserFollowerPortRequest);
      this.callbacks.onStorageReset?.(message.resetId);
      return;
    }
    if (message.type === "newer-build-waiting") {
      this.callbacks.onNewerBuild?.();
      return;
    }
    if (message.type === "closed-for-newer-build") {
      // As after a worker failure: the manager opens a new connection, which
      // the worker refuses as an older build's.
      this.fail(
        new BrowserWorkerUnresponsiveError(
          "The shared worker closed this tab's connection for a newer build of the app",
        ),
      );
      return;
    }
    if (message.type === "worker-connected") {
      // The first greeting came before this follower existed.
      this.workerReplaced();
      return;
    }
    if (message.type === "worker-lock") {
      this.watchWorker(message.name);
      return;
    }
    if (message.type === "storage-invalidated") {
      this.callbacks.onStorageInvalidated?.();
      this.dispose(new Error("IndexedDB storage was externally invalidated"));
      return;
    }
    if (message.type === "relay-trace") {
      if (this.traceRelay) console.debug("JAZZ_AUX_RELAY", message.entries);
      return;
    }
    if (message.type === "error") {
      this.fail(deserializeBrowserRelayError(message.error));
      return;
    }
    if (message.type === "inspector-binding" || message.type === "inspector-query-result") return;
    const pending = this.pending.get(message.id);
    if (!pending) return;
    this.pending.delete(message.id);
    if (!this.wantsWatchdog()) this.clearWatchdog();
    if (message.error) {
      pending.reject(deserializeBrowserRelayError(message.error));
    } else {
      this.inspectorAttachmentPhysicalDbName ??= message.inspectorAttachmentPhysicalDbName ?? null;
      if (pending.type === "init") {
        this.peerAuthority = message.peerAuthority;
        this.workerRealmId = message.workerRealmId;
      }
      pending.resolve({ pendingUploads: message.pendingUploads });
    }
  };

  /**
   * Make this tab's runtime hold the worker's link fate. A fate arriving with
   * admission and one arriving later are applied alike (#4808): the upstream
   * failure fails the tab's Global and Remote waits without rejecting its
   * writes, the link status follows the worker's, and an auth refusal holds
   * until the worker's clears. Unchanged parts are not applied again.
   */
  private applyLinkFate(fate: BrowserWorkerLinkFate): void {
    const failure = fate.failure && JSON.stringify(fate.failure);
    if (fate.failure && failure !== this.appliedFailure) {
      // Keep this distinct from a fate rejection. The runtime records the
      // error before any later port teardown so active Global waits and
      // remote subscriptions wake, while Local durability stays valid.
      this.runtime.reportRemoteServerTransportError(
        deserializeBrowserRelayError(fate.failure.error),
        fate.failure.retrying,
      );
    } else if (!fate.failure && (this.appliedFailure || fate.state === "connected")) {
      // The worker's failure ended (it reconnected): Global reads work again.
      this.runtime.clearRemoteServerTransportError();
    }
    this.appliedFailure = failure;
    if (fate.authFailure !== this.appliedAuthFailure) {
      // A connection's first fate also clears what a previous connection's
      // worker refused, if this one's no longer does.
      if (fate.authFailure !== null) {
        const reason = authFailureReasonOf(fate.authFailure, fate.authFailureMessage);
        // The server's own words, where the worker had them.
        if (fate.authFailureMessage) this.callbacks.onAuthFailure(reason, fate.authFailureMessage);
        else this.callbacks.onAuthFailure(reason);
      } else {
        this.callbacks.onAuthRestored();
      }
      this.appliedAuthFailure = fate.authFailure;
    }
    this.callbacks.onRemoteLinkChange?.(fate.state, fate.link);
  }

  private readonly onMessageError = (): void => {
    this.fail(new Error("Browser follower port message error"));
  };

  getWorkerRealmId(): string | undefined {
    return this.workerRealmId;
  }

  /** Notice at once when the worker that holds this lock is gone. */
  watchWorker(lock: string): void {
    if (!this.closed) watchWorkerLock(lock, this.workerWatch.signal, () => this.workerReplaced());
  }

  /**
   * As after a worker failure: the manager connects again and replays what
   * isn't confirmed, now rather than when the next probe goes unanswered.
   */
  private workerReplaced(): void {
    this.fail(
      new BrowserWorkerReplacedError(
        "The browser replaced this tab's shared worker. Pending operation outcomes are unknown; operations were not retried.",
      ),
    );
  }

  private fail(error: Error): void {
    if (this.failed || this.closed) return;
    this.failed = error;
    // Tell the worker that this endpoint is gone so it can notify the broker,
    // which will issue a fresh channel while the leadership is still valid.
    try {
      this.port.postMessage({ type: "close" } satisfies BrowserFollowerPortRequest);
    } catch {
      // The port may already be unusable; disposal below is still required.
    }
    try {
      this.callbacks.onFailure(error);
    } finally {
      this.dispose(error);
    }
  }

  private dispose(error: Error): void {
    if (this.closed) return;
    this.closed = true;
    this.workerWatch.abort();
    this.clearWatchdog();
    globalThis.removeEventListener?.("pageshow", this.onResume);
    globalThis.document?.removeEventListener("visibilitychange", this.onVisibilityChange);
    globalThis.document?.removeEventListener("resume", this.onResume);
    this.disposeLocalSettlementObserver();
    this.port.removeEventListener("message", this.onMessage);
    this.port.removeEventListener("messageerror", this.onMessageError);
    this.disposeQueryCoverageTrace?.();
    this.pump?.close();
    this.pendingFrames.length = 0;
    this.port.close();
    for (const pending of this.pending.values()) pending.reject(error);
    this.pending.clear();
  }
}
