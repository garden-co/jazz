import { canJoinBrowserPhysicalDatabase } from "../browser-physical-database-epoch.js";
import { storeHeldByAnotherWorkerError } from "../store-held-by-another-tab-error.js";
import {
  createBrowserWorkerAssetScope,
  resolveBrowserWorkerRuntimeSources,
  resolveBrowserWorkerUrl,
  vitePrebundledBrokerWorkerUrl,
} from "../browser-worker-config.js";
import { browserRuntimeModuleUrl, bundledBrowserWorkerType } from "../browser-worker-assets.js";
import { isMetroBundle, METRO_SETUP_ERROR } from "../metro-setup-error.js";
import {
  BrowserWorkerUnresponsiveError,
  deserializeBrowserRelayError,
  type BrowserSharedWorkerConnectRequest,
  watchWorkerLock,
  type BrowserSharedWorkerConnectResponse,
  type BrowserSharedWorkerGreeting,
  type BrowserSharedWorkerAttachRequest,
  type BrowserSharedWorkerBootstrapCancelRequest,
  type BrowserSharedWorkerBootstrapLivenessRequest,
  type BrowserForegroundNodeLeaseProbeRequest,
  type BrowserForegroundNodeLeaseAcquireResponse,
  type BrowserForegroundNodeLeasePortEvent,
  type BrowserForegroundNodeLeasePortRequest,
  type BrowserFollowerPortEvent,
  type BrowserFollowerPortRequest,
  type BrowserInspectorControlEvent,
  type BrowserWorkerInitOptions,
  type BrowserDeleteStoreRequest,
  type BrowserDeleteStoreResponse,
  BROWSER_STORE_HELD_BY_ANOTHER_SIGN_IN,
  BROWSER_STORE_HELD_BY_ANOTHER_BUILD,
  BROWSER_STORE_OPEN_WITH_NEWER_BUILD,
} from "./browser-worker-protocol.js";
import type {
  BrowserForegroundNodeLease,
  BrowserWorkerConnection,
  BrowserWorkerConnectionContext,
} from "../runtime-source.js";
import { MessagePortBrowserFollowerConnection } from "./browser-follower-connection.js";
import type { NativeRuntimeAdapter } from "./native-runtime-adapter.js";
import { waitForInspectorOpening } from "./inspector-control-lifecycle.js";
import { toError } from "../util.js";
import {
  browserStoreGeneration,
  browserStoreGenerationChanged,
  renewBrowserStoreGeneration,
} from "../browser-store-generation.js";
import { describeBrokerWorkerLoadFailure } from "./broker-worker-load-failure.js";

/**
 * The only place the broker SharedWorker is constructed.
 *
 * The foreground lease and the runtime connection must attach to the same
 * SharedWorker realm, and a realm is keyed by script URL plus name. webpack 5
 * emits a separate worker chunk (with a distinct URL) for every
 * `new SharedWorker(new URL(..., import.meta.url))` expression it finds, so
 * two such expressions put the lease and the runtime in different realms and
 * the runtime never starts. Keep exactly one statically analyzable
 * construction here so every bundler emits a single broker worker chunk.
 */
function createBrokerSharedWorker(
  runtimeSources: BrowserWorkerInitOptions["runtimeSources"],
  name: string,
): SharedWorker {
  if (usesJazzResolvedWorkerUrl(runtimeSources)) {
    return new SharedWorker(resolveBrowserWorkerUrl(runtimeSources), {
      // Metro cannot build the worker from the expression below. It names
      // the worker it built by URL instead, as a classic script. A URL the
      // app sets is started as a module, and the type is not part of the
      // worker's name: under Metro, leave brokerWorkerUrl unset (documented).
      type: (appServesWorker(runtimeSources) ? null : bundledBrowserWorkerType()) ?? "module",
      name,
    });
  }
  // Under the Vite dev server's pre-bundle the literal below points nowhere
  // (Vite 6/7); the dev server resolves the worker by package instead.
  const prebundledUrl = vitePrebundledBrokerWorkerUrl(browserRuntimeModuleUrl());
  if (prebundledUrl) return new SharedWorker(prebundledUrl, { type: "module", name });
  const worker = new SharedWorker(new URL("../../worker/jazz-broker-worker.js", import.meta.url), {
    type: "module",
    name,
  });
  // Expo's Metro rewrites the expression above into a dedicated Worker, which
  // has no port to attach a lease or a runtime to.
  if (!("port" in worker)) {
    (worker as { terminate?: () => void }).terminate?.();
    throw new Error(METRO_SETUP_ERROR);
  }
  return worker;
}

function appServesWorker(runtimeSources: BrowserWorkerInitOptions["runtimeSources"]): boolean {
  return Boolean(runtimeSources?.brokerWorkerUrl || runtimeSources?.baseUrl);
}

/**
 * Whether the worker starts from the URL Jazz resolves: one the app serves,
 * or the one a bundler that can't build the worker from
 * `new SharedWorker(new URL(...))` named for it (Metro).
 *
 * A `wasmVersion` alone doesn't: the bundler's worker URL already changes
 * with its bytes, and the realm name carries the versioned asset scope
 * (`createBrowserSharedWorkerBaseName`), so tabs of another deployment never
 * share the worker.
 */
function usesJazzResolvedWorkerUrl(
  runtimeSources: BrowserWorkerInitOptions["runtimeSources"],
): boolean {
  return appServesWorker(runtimeSources) || bundledBrowserWorkerType() !== null;
}

/**
 * Fail as soon as the browser reports that the broker worker script never
 * started, naming the likely cause, instead of waiting out an admission
 * timeout that can only say the worker was silent. Calls `onFailure` at most
 * once; the returned function stops listening.
 */
function watchBrokerWorkerStart(
  worker: Pick<SharedWorker, "port"> &
    Partial<Pick<SharedWorker, "addEventListener" | "removeEventListener">>,
  runtimeSources: BrowserWorkerInitOptions["runtimeSources"],
  onFailure: (error: Error) => void,
): () => void {
  if (typeof worker.addEventListener !== "function") return () => undefined;
  let watching = true;
  const onError = () => {
    if (!watching) return;
    stop();
    void describeBrokerWorkerLoadFailure({
      workerUrl: usesJazzResolvedWorkerUrl(runtimeSources)
        ? resolveBrowserWorkerUrl(runtimeSources)
        : vitePrebundledBrokerWorkerUrl(browserRuntimeModuleUrl()),
      moduleUrl: browserRuntimeModuleUrl(),
      metro: isMetroBundle(),
    }).then(onFailure);
  };
  const stop = () => {
    watching = false;
    worker.removeEventListener?.("error", onError);
  };
  worker.addEventListener("error", onError);
  return stop;
}

export type BrowserForegroundNodeLeaseOptions = Pick<
  BrowserWorkerInitOptions,
  "runtimeSources" | "dbName" | "storageOwner"
>;

// Acquiring a lease is deliberately the first operation on a persistent
// browser root. On a cold browser profile that means starting the worker,
// acquiring the Web Lock, opening IndexedDB, checking the durable owner, and
// committing the lease receipt. This is I/O admission, not a heartbeat. Keep
// the complete probe-and-admission operation bounded so a genuinely wedged
// worker still fails visibly, but do not guess that a busy realm is dead from
// a shorter probe timeout. A realm that accepted termination explicitly says
// it is closing so the client can safely advance to another generation.
const FOREGROUND_NODE_LEASE_ADMISSION_TIMEOUT_MS = 10_000;
// A browser can end a worker with requests under way and start it again: they
// are then never answered (WebKit, when a tab of another deployment closes).
// The page asks again on a new port after these times. It doesn't give up the
// first request, as a slow device may still be opening the store for it.
const FOREGROUND_NODE_LEASE_ASK_AGAIN_MS = [3_000, 6_000];
const MAX_SHARED_WORKER_GENERATION_ATTEMPTS = 8;
/** Once the worker this page knew has ended, ask again after this long, then twice as long, and so on. */
const RUNTIME_ASK_AGAIN_MS = 1_000;
/** The lock of the last worker this page heard from, by the worker's name. */
const knownWorkerLocks = new Map<string, string>();
const MAX_FOREGROUND_NODE_LEASE_BUSY_ATTEMPTS = 8;
const FOREGROUND_NODE_LEASE_RETRY_INITIAL_DELAY_MS = 25;
const FOREGROUND_NODE_LEASE_RETRY_MAX_DELAY_MS = 250;
const RUNTIME_STARTUP_TIMEOUT_MS = 5 * 60_000;
const RUNTIME_STARTUP_CLOCK_INTERVAL_MS = 1_000;

type ForegroundNodeLeaseAttemptOutcome =
  | { type: "ready"; lease: SharedBrowserForegroundNodeLease }
  | { type: "worker-closing" }
  | { type: "busy"; message: string };

/**
 * A cancelled admission must keep its port alive until the worker retires a
 * possible late lease. A worker that is gone never says so, so a start that
 * failed doesn't keep the page from trying again. Only the number of retained
 * ports per physical worker root is bounded, for callers that keep retrying
 * a wedged open.
 */
const MAX_PENDING_FOREGROUND_LEASE_CLEANUPS = 12;
const pendingForegroundLeaseCleanups = new Map<string, number>();

/**
 * Ask a newly started worker to fetch, compile and instantiate its WASM while the lease,
 * IndexedDB admission and the page's own setup run. Only URL-addressed assets
 * are prefetched: in-memory modules are never cloned twice.
 */
function workerWasmPrefetch(
  runtimeSources: BrowserWorkerInitOptions["runtimeSources"],
): BrowserForegroundNodeLeaseProbeRequest["wasmPrefetch"] {
  if (runtimeSources?.wasmModule || runtimeSources?.wasmSource) return undefined;
  return { runtimeSources };
}

/**
 * The one physical SharedWorker realm that may own a browser persistence root.
 *
 * Authentication is intentionally not a part of this name. An explicitly
 * named IndexedDB root is durably bound to its owner at open time; putting the
 * owner in the worker name would instead make two workers race to own the same
 * root. Foreground lease acquisition happens before the complete runtime
 * configuration exists, so it must use precisely this same name.
 */
export function createBrowserSharedWorkerBaseName(
  runtimeSources: BrowserWorkerInitOptions["runtimeSources"],
  dbName: string,
): string {
  return ["jazz-runtime", dbName, createBrowserWorkerAssetScope(runtimeSources)].join(":");
}

/** How long a store delete may take before the page gives up on the worker (it tries again later). */
const DELETE_STORE_TIMEOUT_MS = 30_000;

/**
 * Delete `dbName`'s store through its broker worker, without opening it
 * (#5250). `"held"`, deleting nothing, while a tab has it open or another
 * realm owns it. Rejects when the worker fails or doesn't answer in time.
 */
export function deleteBrowserStore(
  runtimeSources: BrowserWorkerInitOptions["runtimeSources"],
  dbName: string,
): Promise<"deleted" | "held"> {
  const workerName = createBrowserSharedWorkerBaseName(runtimeSources, dbName);
  const worker = createBrokerSharedWorker(
    runtimeSources,
    `${workerName}:generation-${readWorkerGeneration(workerName)}`,
  );
  const port = worker.port;
  return new Promise<"deleted" | "held">((resolve, reject) => {
    const timer = setTimeout(() => {
      finish();
      reject(new Error("Jazz's browser worker didn't answer a store delete in time"));
    }, DELETE_STORE_TIMEOUT_MS);
    const stopWatching = watchBrokerWorkerStart(worker, runtimeSources, (error) => {
      finish();
      reject(error);
    });
    const onMessage = (event: MessageEvent<BrowserDeleteStoreResponse>) => {
      const answer = event.data;
      if (answer?.type === "delete-store-result") {
        finish();
        // A tab in the back/forward cache meanwhile must not come back to it.
        if (answer.outcome === "deleted") renewBrowserStoreGeneration(dbName);
        resolve(answer.outcome);
      } else if (answer?.type === "delete-store-error") {
        finish();
        reject(deserializeBrowserRelayError(answer.error));
      }
    };
    function finish() {
      clearTimeout(timer);
      stopWatching();
      port.removeEventListener("message", onMessage);
      port.close();
    }
    port.addEventListener("message", onMessage);
    port.start();
    // Before as well as after: a tab coming back while the delete runs must
    // not reconnect to it. A delete that deletes nothing costs it a reload.
    renewBrowserStoreGeneration(dbName);
    port.postMessage({
      type: "delete-store",
      dbName,
      ...(runtimeSources ? { runtimeSources } : {}),
    } satisfies BrowserDeleteStoreRequest);
  });
}

function foregroundLeaseCleanupKey(workerName: string, storageOwner: string): string {
  return `${workerName}\u0000${storageOwner}`;
}

/**
 * Lease-only worker connection established before a foreground schema/runtime
 * exists. Its port stays open as the durable owner's liveness witness until
 * explicit clean return or retirement.
 */
export class SharedBrowserForegroundNodeLease implements BrowserForegroundNodeLease {
  private worker: Pick<SharedWorker, "port"> | null = null;
  private port: MessagePort | null = null;
  private closed = false;
  private terminalError: Error | null = null;
  private finishPromise: Promise<void> | null = null;
  private finishWaiter: { resolve: () => void; reject: (error: Error) => void } | null = null;
  private listeningForFinish = false;
  private terminalRequestSent = false;
  private workerReplaced = false;
  private workerLock: string | undefined;
  private readonly workerWatch = new AbortController();

  private constructor(
    readonly node: Uint8Array,
    readonly confirmedTxTime: bigint,
    private readonly leaseId: string,
    readonly workerRealmId?: string,
  ) {}

  static async acquire(
    options: BrowserForegroundNodeLeaseOptions,
  ): Promise<SharedBrowserForegroundNodeLease> {
    const runtimeSources = resolveBrowserWorkerRuntimeSources(options.runtimeSources);
    const workerName = createBrowserSharedWorkerBaseName(runtimeSources, options.dbName);
    const cleanupKey = foregroundLeaseCleanupKey(workerName, options.storageOwner);
    if (
      (pendingForegroundLeaseCleanups.get(cleanupKey) ?? 0) >= MAX_PENDING_FOREGROUND_LEASE_CLEANUPS
    ) {
      throw new Error(
        "Shared browser foreground lease cancellation cleanup is still pending for this database; wait for the previous worker admission to finish",
      );
    }
    const createWorker = (name: string) => createBrokerSharedWorker(runtimeSources, name);
    // A named SharedWorker constructor can still attach to a realm after that
    // realm has acknowledged termination but before the browser has finished
    // destroying it. Probe before sending an allocation request so a realm
    // that explicitly reports it is closing can be skipped without creating
    // an orphan-risking durable operation in it.
    const admissionDeadline = Date.now() + FOREGROUND_NODE_LEASE_ADMISSION_TIMEOUT_MS;
    let generation = readWorkerGeneration(workerName);
    let busyAttempt = 0;
    let lastBusyMessage: string | null = null;
    const heldError = (busy: string) =>
      storeHeldByAnotherWorkerError(busy, () =>
        canJoinBrowserPhysicalDatabase(options.dbName, `${workerName}:generation-`),
      );
    for (
      let generationAttempt = 0;
      generationAttempt < MAX_SHARED_WORKER_GENERATION_ATTEMPTS;
      generationAttempt += 1
    ) {
      while (true) {
        const remainingAdmissionMs = admissionDeadline - Date.now();
        if (remainingAdmissionMs <= 0) {
          throw lastBusyMessage
            ? heldError(lastBusyMessage)
            : new Error("Shared browser runtime did not issue a foreground node lease");
        }
        const outcome = await this.firstAnswer(remainingAdmissionMs, (timeoutMs, answered) =>
          this.acquireFromWorkerGeneration(
            createWorker(`${workerName}:generation-${generation}`),
            options,
            cleanupKey,
            crypto.randomUUID(),
            timeoutMs,
            workerWasmPrefetch(runtimeSources),
            runtimeSources,
            answered,
          ),
        );
        if (outcome.type === "ready") {
          const { workerLock } = outcome.lease;
          if (workerLock)
            knownWorkerLocks.set(`${workerName}:generation-${generation}`, workerLock);
          return outcome.lease;
        }
        if (outcome.type === "worker-closing") {
          // Only an explicitly terminating realm sends this receipt. Idle
          // close is still cancelable by its bootstrap reservation and never
          // forces a generation jump.
          generation = advanceWorkerGeneration(workerName, generation);
          break;
        }
        lastBusyMessage = outcome.message;
        busyAttempt += 1;
        if (busyAttempt >= MAX_FOREGROUND_NODE_LEASE_BUSY_ATTEMPTS) {
          throw heldError(lastBusyMessage);
        }
        const retryDelayMs = Math.min(
          FOREGROUND_NODE_LEASE_RETRY_INITIAL_DELAY_MS * 2 ** (busyAttempt - 1),
          FOREGROUND_NODE_LEASE_RETRY_MAX_DELAY_MS,
          Math.max(0, admissionDeadline - Date.now()),
        );
        if (retryDelayMs <= 0) throw heldError(lastBusyMessage);
        await new Promise<void>((resolve) => setTimeout(resolve, retryDelayMs));
      }
    }
    throw lastBusyMessage
      ? heldError(lastBusyMessage)
      : new Error("Shared browser foreground lease worker did not answer after closing");
  }

  /** @internal A context-scoped lease port minted by Inspector control. */
  static async acquireFromPort(
    port: MessagePort,
    options: BrowserForegroundNodeLeaseOptions,
  ): Promise<SharedBrowserForegroundNodeLease> {
    const outcome = await this.acquireFromWorkerGeneration(
      { port },
      options,
      `inspector:${options.dbName}:${options.storageOwner}`,
      crypto.randomUUID(),
      FOREGROUND_NODE_LEASE_ADMISSION_TIMEOUT_MS,
    );
    if (outcome.type !== "ready") throw new Error("Inspector worker is no longer available");
    return outcome.lease;
  }

  /**
   * Ask, and ask again while no answer comes. The first answer counts; the
   * other requests are cancelled, and a lease they still get is retired.
   */
  private static firstAnswer(
    timeoutMs: number,
    ask: (timeoutMs: number, answered: AbortSignal) => Promise<ForegroundNodeLeaseAttemptOutcome>,
  ): Promise<ForegroundNodeLeaseAttemptOutcome> {
    return new Promise((resolve, reject) => {
      const answered = new AbortController();
      const askAfter = (delayMs: number) =>
        // Async, so that a worker that can't be created rejects like any failure.
        void (async () => ask(timeoutMs - delayMs, answered.signal))()
          .then(resolve, reject)
          .finally(() => {
            timers.forEach(clearTimeout);
            answered.abort();
          });
      const timers = FOREGROUND_NODE_LEASE_ASK_AGAIN_MS.filter((delay) => delay < timeoutMs).map(
        (delay) => setTimeout(askAfter, delay, delay),
      );
      askAfter(0);
    });
  }

  private static acquireFromWorkerGeneration(
    worker: Pick<SharedWorker, "port"> &
      Partial<Pick<SharedWorker, "addEventListener" | "removeEventListener">>,
    options: BrowserForegroundNodeLeaseOptions,
    cleanupKey: string,
    attemptId: string,
    timeoutMs: number,
    wasmPrefetch?: BrowserForegroundNodeLeaseProbeRequest["wasmPrefetch"],
    runtimeSources?: BrowserWorkerInitOptions["runtimeSources"],
    answered?: AbortSignal,
  ): Promise<ForegroundNodeLeaseAttemptOutcome> {
    const port = worker.port;
    return new Promise<ForegroundNodeLeaseAttemptOutcome>((resolve, reject) => {
      let cancellationRequested = false;
      let workerLock: string | undefined;
      let publicResultSettled = false;
      let leaseRequested = false;
      let cleanupRetained = false;
      let admissionTimeout: ReturnType<typeof setTimeout> | null = null;
      const timeoutError = new Error(
        "Shared browser runtime did not issue a foreground node lease",
      );
      const rejectPublic = (error: Error) => {
        if (publicResultSettled) return;
        publicResultSettled = true;
        reject(error);
      };
      const cancel = () => {
        if (publicResultSettled) return;
        cancellationRequested = true;
        if (!leaseRequested) {
          // The worker never answered the probe: it has no lease to retire.
          cleanup();
          port.close();
          rejectPublic(timeoutError);
          return;
        }
        // Do not close the port immediately. The worker might be between the
        // durable allocation and its ready reply; it must observe this cancel
        // and retire such a lease before it acknowledges. Otherwise a merely
        // slow cold open would burn one node identity per timeout.
        cleanupRetained = true;
        pendingForegroundLeaseCleanups.set(
          cleanupKey,
          (pendingForegroundLeaseCleanups.get(cleanupKey) ?? 0) + 1,
        );
        port.postMessage({ type: "cancel-foreground-node-lease" });
        // Public startup remains bounded. The open port and listeners stay
        // alive in the background until the worker observes cancellation and
        // retires any late lease; closing them here would recreate the orphan
        // race this cancellation protocol exists to prevent.
        rejectPublic(timeoutError);
      };
      const cleanup = () => {
        if (admissionTimeout) clearTimeout(admissionTimeout);
        admissionTimeout = null;
        stopWatchingStart();
        answered?.removeEventListener("abort", cancel);
        if (cleanupRetained) {
          cleanupRetained = false;
          const others = pendingForegroundLeaseCleanups.get(cleanupKey)! - 1;
          if (others > 0) pendingForegroundLeaseCleanups.set(cleanupKey, others);
          else pendingForegroundLeaseCleanups.delete(cleanupKey);
        }
        port.removeEventListener("message", onMessage);
        port.removeEventListener("messageerror", onMessageError);
      };
      const onMessage = (
        event: MessageEvent<
          BrowserForegroundNodeLeaseAcquireResponse | BrowserSharedWorkerGreeting
        >,
      ) => {
        const message = event.data;
        if (message?.type === "worker-lock") {
          workerLock = message.name;
          return;
        }
        if (message?.type === "foreground-node-lease-worker-alive") {
          if (message.attemptId !== attemptId || cancellationRequested) return;
          leaseRequested = true;
          port.postMessage({
            type: "acquire-foreground-node-lease",
            attemptId,
            dbName: options.dbName,
            storageOwner: options.storageOwner,
          });
          return;
        }
        if (message?.type === "foreground-node-lease-worker-closing") {
          if (message.attemptId !== attemptId) return;
          cleanup();
          port.close();
          publicResultSettled = true;
          resolve({ type: "worker-closing" });
          return;
        }
        if (message?.type === "foreground-node-lease-busy") {
          cleanup();
          port.close();
          publicResultSettled = true;
          resolve({ type: "busy", message: message.message });
          return;
        }
        if (message?.type === "foreground-node-lease-error") {
          cleanup();
          port.close();
          rejectPublic(deserializeBrowserRelayError(message.error));
          return;
        }
        if (message?.type === "foreground-node-lease-cancelled") {
          cleanup();
          port.close();
          rejectPublic(message.error ? deserializeBrowserRelayError(message.error) : timeoutError);
          return;
        }
        if (message?.type !== "foreground-node-lease-ready") return;
        // A cancel can race the ready message. Leave the port open until the
        // worker confirms it has retired this just-issued lease.
        if (cancellationRequested) return;
        if (!/^(0|[1-9][0-9]*)$/.test(message.confirmedTxTime)) {
          cleanup();
          rejectPublic(
            new Error("Shared browser runtime returned an invalid foreground lease high-water"),
          );
          return;
        }
        cleanup();
        const lease = new SharedBrowserForegroundNodeLease(
          message.node.slice(),
          BigInt(message.confirmedTxTime),
          message.leaseId,
          message.workerRealmId,
        );
        lease.worker = worker;
        lease.port = port;
        lease.workerLock = workerLock;
        port.addEventListener("message", lease.onGreeting);
        publicResultSettled = true;
        resolve({ type: "ready", lease });
      };
      const onMessageError = () => {
        cleanup();
        port.close();
        rejectPublic(new Error("Shared browser foreground lease port message error"));
      };
      // A worker whose script never loaded can hold no lease and will never
      // acknowledge a cancellation, so there is nothing to retain: settle at
      // once (or, after a timeout, release the retained cleanup).
      const stopWatchingStart = watchBrokerWorkerStart(worker, runtimeSources, (error) => {
        cleanup();
        port.close();
        rejectPublic(error);
      });
      port.addEventListener("message", onMessage);
      port.addEventListener("messageerror", onMessageError);
      port.start();
      admissionTimeout = setTimeout(cancel, timeoutMs);
      answered?.addEventListener("abort", cancel, { once: true });
      port.postMessage({
        type: "probe-foreground-node-lease-worker",
        attemptId,
        ...(wasmPrefetch ? { wasmPrefetch } : {}),
      } satisfies BrowserForegroundNodeLeaseProbeRequest);
    });
  }

  async returnWithHighWater(highWater: bigint): Promise<void> {
    if (this.terminalError) throw this.terminalError;
    if (highWater < 0n) throw new Error("Invalid foreground transaction high-water");
    await this.finish({
      type: "return-foreground-node-lease",
      confirmedTxTime: highWater.toString(),
    });
  }

  async retire(): Promise<void> {
    if (this.terminalError) throw this.terminalError;
    if (this.closed) return;
    await this.finish({ type: "retire-foreground-node-lease" });
  }

  abandonAfterWorkerFailure(error: Error): void {
    if (this.terminalError) return;
    this.terminalError = error;
    this.finishWaiter?.reject(error);
    this.finishWaiter = null;
    if (this.closed || !this.port) return;
    this.listenForFinish();
    // A quiesced return may already have committed. Retain its one outcome;
    // another command cannot retrospectively retire an identity already reused.
    if (this.terminalRequestSent) return;
    this.terminalRequestSent = true;
    try {
      this.port.postMessage({ type: "retire-foreground-node-lease" });
    } catch {
      this.closeFinishPort();
    }
    // Do not close after posting: WebKit can discard a queued retirement.
    // The late result only releases this background witness, not durable success.
  }

  releaseAfterStorageReset(reason: Error): void {
    this.failFinish(reason);
  }

  releaseAfterWorkerReplacement(reason: Error): void {
    // The foreground has quiesced and the fenced successor owns persistence.
    // Never return this identity as reusable through a dead predecessor port.
    this.failFinish(reason);
  }

  private failFinish(error: Error): void {
    this.terminalError ??= error;
    this.finishWaiter?.reject(this.terminalError);
    this.closeFinishPort();
  }

  private finish(message: BrowserForegroundNodeLeasePortRequest): Promise<void> {
    if (this.terminalError) return Promise.reject(this.terminalError);
    if (this.closed)
      return Promise.reject(new Error("Shared browser foreground lease is already closed"));
    if (this.finishPromise) return this.finishPromise;
    if (this.workerReplaced) {
      this.closeFinishPort();
      return Promise.resolve();
    }
    const port = this.port;
    if (!port)
      return Promise.reject(new Error("Shared browser foreground lease port is unavailable"));
    this.listenForFinish();
    this.finishPromise = new Promise<void>((resolve, reject) => {
      this.finishWaiter = { resolve, reject };
    });
    // Not before: a lock this page asks for keeps it out of the back/forward cache.
    if (this.workerLock)
      watchWorkerLock(this.workerLock, this.workerWatch.signal, () => this.releaseWithWorker());
    this.terminalRequestSent = true;
    try {
      port.postMessage(message);
    } catch (error) {
      this.failFinish(toError(error));
    }
    return this.finishPromise;
  }

  private listenForFinish(): void {
    if (this.listeningForFinish) return;
    this.listeningForFinish = true;
    this.port?.addEventListener("message", this.onFinishResult);
    this.port?.addEventListener("messageerror", this.onFinishError);
  }

  private readonly onGreeting = (event: MessageEvent<BrowserSharedWorkerGreeting>) => {
    if (event.data?.type === "worker-lock") this.workerLock = event.data.name;
    if (event.data?.type === "worker-connected") this.releaseWithWorker();
  };

  /**
   * The browser replaced the worker that issued this lease: nobody is left to
   * take it back, and a lease that is never returned isn't issued again.
   */
  private releaseWithWorker(): void {
    this.workerReplaced = true;
    if (!this.finishWaiter) return;
    this.finishWaiter.resolve();
    this.closeFinishPort();
  }

  private readonly onFinishResult = (event: MessageEvent<BrowserForegroundNodeLeasePortEvent>) => {
    const result = event.data;
    if (result?.type !== "foreground-node-lease-result") return;
    if (result.error) this.failFinish(deserializeBrowserRelayError(result.error));
    else {
      this.finishWaiter?.resolve();
      this.closeFinishPort();
    }
  };

  private readonly onFinishError = () => {
    this.failFinish(new Error("Shared browser foreground lease port message error"));
  };

  private closeFinishPort(): void {
    this.finishWaiter = null;
    this.closed = true;
    this.workerWatch.abort();
    this.port?.removeEventListener("message", this.onGreeting);
    this.port?.removeEventListener("message", this.onFinishResult);
    this.port?.removeEventListener("messageerror", this.onFinishError);
    this.worker?.port.close();
    this.port = null;
    this.worker = null;
  }
}

export class SharedBrowserWorkerConnection implements BrowserWorkerConnection {
  private worker: SharedWorker | null = null;
  private readonly readyPromise: Promise<void>;
  private initialConfigurationAdmissionRejected = false;
  /** Why the worker refused this tab for now: another tab holds the store. */
  private heldByAnotherTab: "sign-in" | "build" | false = false;
  /** The worker refused this tab because a newer build of the app has the store open. */
  private olderThanStore = false;
  private readyError: Error | null = null;
  private connection: MessagePortBrowserFollowerConnection | null = null;
  private closed = false;
  private readonly workerName: string;
  private connectedGeneration: number | null = null;
  private cancelBootstrap: (() => void) | null = null;
  /** Lets go of this connection's liveness lock (see `holdLivenessLock`). */
  private releaseLivenessLock: (() => void) | null = null;
  private readonly dbName: string;
  /** The store's incarnation when the page left for the back/forward cache. */
  private storeGenerationWhenLeft: string | null = null;

  /**
   * `runtime` may be one still being made: the worker then admits this tab,
   * opens the store and dials the server meanwhile, and attaches the
   * runtime once it exists (`attachWhenAsked`).
   */
  constructor(
    runtime: NativeRuntimeAdapter | Promise<NativeRuntimeAdapter>,
    options: BrowserWorkerInitOptions,
    fingerprint: string,
    private readonly callbacks: Pick<
      BrowserWorkerConnectionContext,
      | "onAuthFailure"
      | "onAuthRestored"
      | "onExplicitOfflineChange"
      | "onRemoteLinkChange"
      | "onFailure"
      | "onStorageReset"
      | "onStorageInvalidated"
      | "onNewerBuild"
    >,
  ) {
    // A physical database namespace has exactly one broker realm for a given
    // worker asset. The physical namespace already includes the complete
    // app/environment/auth scope, so different accounts intentionally reach
    // separate workers and caches while same-scope tabs share one realm.
    const runtimeSources = resolveBrowserWorkerRuntimeSources(options.runtimeSources);
    const workerName = createBrowserSharedWorkerBaseName(runtimeSources, options.dbName);
    this.workerName = workerName;
    this.dbName = options.dbName;
    const createWorker = (name: string) => createBrokerSharedWorker(runtimeSources, name);
    // Retain admission failures as state rather than leaving a process-wide
    // bootstrap promise rejected. The manager converts this state back into
    // the caller's `all()`/`wait()` rejection at its operation boundary; a
    // tab which has not yet installed one must never produce an ambient
    // unhandled-rejection event merely because its durable root is owned by
    // another account.
    this.readyPromise = this.connect(
      runtime,
      { ...options, runtimeSources },
      fingerprint,
      workerName,
      createWorker,
    ).then(
      () => undefined,
      (error: unknown) => {
        this.readyError = toError(error);
        this.releaseLivenessLock?.();
        callbacks.onFailure(this.readyError);
      },
    );
  }

  /**
   * Hold a Web Lock for as long as this page lives, and name it to the
   * worker: the browser releases it when the page goes away without a word
   * (closed, crashed, discarded), and the worker then detaches this tab, so
   * a tab waiting for this store under another sign-in gets in.
   *
   * Connecting doesn't wait for the grant, and the tab names the lock to the
   * worker only once it holds it (`announceLivenessLock`): a worker that
   * asked for it first would be granted it at once and drop a live tab.
   */
  private holdLivenessLock(): { name: string; granted: Promise<void> } | undefined {
    const locks = globalThis.navigator?.locks;
    if (!locks) return undefined;
    const name = `jazz-tab-alive:${crypto.randomUUID()}`;
    let release!: () => void;
    const released = new Promise<void>((resolve) => (release = resolve));
    this.releaseLivenessLock = release;
    const granted = new Promise<void>((resolve, reject) => {
      locks
        .request(name, () => {
          resolve();
          return released;
        })
        .catch(reject);
    });
    granted.catch(() => undefined);
    return { name, granted };
  }

  /** Name the held liveness lock to the worker that admitted this tab on `port`. */
  private announceLivenessLock(
    lock: { name: string; granted: Promise<void> },
    port: MessagePort,
  ): void {
    void lock.granted.then(
      () => {
        if (this.closed || this.worker?.port !== port) return;
        port.postMessage({
          type: "liveness-lock",
          name: lock.name,
        } satisfies BrowserFollowerPortRequest);
      },
      () => undefined,
    );
  }

  private async connect(
    runtime: NativeRuntimeAdapter | Promise<NativeRuntimeAdapter>,
    options: BrowserWorkerInitOptions,
    fingerprint: string,
    workerName: string,
    createWorker: (name: string) => SharedWorker,
  ): Promise<void> {
    const livenessLock = this.holdLivenessLock();
    let generation = readWorkerGeneration(workerName);
    for (let attempt = 0; attempt < MAX_SHARED_WORKER_GENERATION_ATTEMPTS; attempt += 1) {
      if (this.closed) return;
      const generationName = `${workerName}:generation-${generation}`;
      const outcome = await this.connectOnce(
        runtime,
        options,
        fingerprint,
        generationName,
        createWorker,
        livenessLock,
        // The last request waits out the whole startup budget.
        attempt + 1 < MAX_SHARED_WORKER_GENERATION_ATTEMPTS
          ? RUNTIME_ASK_AGAIN_MS * 2 ** attempt
          : null,
      );
      if (outcome.error) throw outcome.error;
      if (this.closed) return;
      if (outcome.connected) {
        this.connectedGeneration = generation;
        if (livenessLock && this.worker) this.announceLivenessLock(livenessLock, this.worker.port);
        return;
      }
      // The worker that replaced it has the same name: ask that one.
      if (outcome.askAgain) continue;
      generation = advanceWorkerGeneration(workerName, generation);
    }
    throw new Error("Shared browser runtime did not answer after its previous realm closed");
  }

  private connectOnce(
    runtime: NativeRuntimeAdapter | Promise<NativeRuntimeAdapter>,
    options: BrowserWorkerInitOptions,
    fingerprint: string,
    workerName: string,
    createWorker: (name: string) => SharedWorker,
    livenessLock: { name: string; granted: Promise<void> } | undefined,
    askAgainMs: number | null,
  ): Promise<{ connected: boolean; askAgain?: true; error?: Error }> {
    // A runtime still being made attaches once it exists (see the constructor).
    const deferred = runtime instanceof Promise ? runtime : null;
    let attached: NativeRuntimeAdapter | null = deferred ? null : (runtime as NativeRuntimeAdapter);
    const worker = createWorker(workerName);
    this.worker = worker;
    const port = worker.port;
    port.start();
    return new Promise<{ connected: boolean; askAgain?: true; error?: Error }>((resolve) => {
      let settled = false;
      let greeted = false;
      let workerLock: string | undefined;
      const workerWatch = new AbortController();
      // The browser replaced the worker: nobody is left to answer.
      const replaced = () => {
        cleanup();
        port.close();
        if (this.worker === worker) this.worker = null;
        settle({ connected: false, askAgain: true });
      };
      let cancelled = false;
      let closingLatePeer = false;
      let lastTick = Date.now();
      // A delayed alive reply is not evidence that this realm released its
      // physical database lock. Only worker-closing authorizes a generation
      // change; apply the bounded startup grace even before the first reply.
      let deadline = lastTick + RUNTIME_STARTUP_TIMEOUT_MS;
      let suspended = typeof document !== "undefined" && document.hidden;
      let bootstrapTimer: ReturnType<typeof setTimeout> | undefined;
      const settle = (outcome: { connected: boolean; askAgain?: true; error?: Error }) => {
        if (settled) return;
        settled = true;
        stopClock();
        if (this.cancelBootstrap === cancelForShutdown) this.cancelBootstrap = null;
        resolve(outcome);
      };
      const cancel = (outcome: { connected: boolean; askAgain?: true; error?: Error }) => {
        if (settled) return;
        cancelled = true;
        settle(outcome);
        // Keep the listener until the worker fences admission or publishes a
        // late peer. Public readiness/shutdown must not await this cleanup.
        if (this.worker === worker) this.worker = null;
        try {
          port.postMessage({
            type: "cancel-runtime-bootstrap",
          } satisfies BrowserSharedWorkerBootstrapCancelRequest);
        } catch {
          cleanup();
          port.close();
        }
      };
      const cancelForShutdown = () =>
        cancel({
          connected: false,
          error: new Error("Shared browser runtime connection is closed"),
        });
      this.cancelBootstrap = cancelForShutdown;
      const refreshGrace = () => {
        lastTick = Date.now();
        deadline = lastTick + RUNTIME_STARTUP_TIMEOUT_MS;
      };
      const onVisibilityChange = () => {
        const hidden = typeof document !== "undefined" && document.hidden;
        if (suspended && !hidden) refreshGrace();
        suspended = hidden;
      };
      const onPageShow = () => refreshGrace();
      const tick = () => {
        const now = Date.now();
        // A delayed task cannot distinguish a dead worker from a suspended
        // page. Give a resumed page one fresh complete admission grace.
        if (suspended || now - lastTick > RUNTIME_STARTUP_CLOCK_INTERVAL_MS * 2) refreshGrace();
        lastTick = now;
        if (now >= deadline) {
          cancel({
            connected: false,
            error: new BrowserWorkerUnresponsiveError(
              "Shared browser runtime did not finish initialization within five minutes",
            ),
          });
          return;
        }
        bootstrapTimer = setTimeout(
          tick,
          Math.min(RUNTIME_STARTUP_CLOCK_INTERVAL_MS, deadline - now),
        );
      };
      // WebKit can lose the request, port and all, with a worker it is just
      // replacing. If the new one is merely slow, it drops the first request.
      let askAgainTimer: ReturnType<typeof setTimeout> | undefined;
      const known = knownWorkerLocks.get(workerName);
      if (known && askAgainMs !== null)
        watchWorkerLock(known, workerWatch.signal, () => {
          if (greeted) return;
          askAgainTimer = setTimeout(
            () => cancel({ connected: false, askAgain: true }),
            askAgainMs,
          );
        });
      const stopClock = () => {
        clearTimeout(askAgainTimer);
        clearTimeout(bootstrapTimer);
        bootstrapTimer = undefined;
        if (typeof document !== "undefined")
          document.removeEventListener("visibilitychange", onVisibilityChange);
        if (typeof window !== "undefined") window.removeEventListener("pageshow", onPageShow);
      };
      const onMessage = (
        event: MessageEvent<BrowserSharedWorkerConnectResponse | BrowserFollowerPortEvent>,
      ) => {
        if (event.data?.type === "worker-connected") {
          clearTimeout(askAgainTimer);
          if (greeted) replaced();
          greeted = true;
          return;
        }
        if (event.data?.type === "worker-lock") {
          workerLock = event.data.name;
          knownWorkerLocks.set(workerName, workerLock);
          watchWorkerLock(workerLock, workerWatch.signal, replaced);
          return;
        }
        if (cancelled) {
          if (event.data?.type === "runtime-ready") {
            if (closingLatePeer) return;
            closingLatePeer = true;
            port.postMessage({
              type: "close",
              id: 0,
              releaseContext: true,
            } satisfies BrowserFollowerPortRequest);
            return;
          } else if (
            event.data?.type !== "runtime-bootstrap-cancelled" &&
            event.data?.type !== "runtime-error" &&
            event.data?.type !== "worker-closing" &&
            !(event.data?.type === "result" && event.data.id === 0)
          )
            return;
          cleanup();
          port.close();
          return;
        }
        // Liveness is not completed initialization. A first or repeated
        // alive reply must not restart the single startup budget.
        if (event.data?.type === "worker-alive") return;
        if (event.data?.type === "runtime-prepared") {
          if (!deferred) return;
          deferred.then(
            (made) => {
              if (settled) return;
              attached = made;
              port.postMessage({
                type: "attach-runtime",
              } satisfies BrowserSharedWorkerAttachRequest);
            },
            (error: unknown) => cancel({ connected: false, error: toError(error) }),
          );
          return;
        }
        if (event.data?.type === "runtime-error") {
          cleanup();
          port.close();
          if (this.worker === worker) this.worker = null;
          const error = deserializeBrowserRelayError(event.data.error);
          this.olderThanStore = error.message === BROWSER_STORE_OPEN_WITH_NEWER_BUILD;
          this.heldByAnotherTab =
            error.message === BROWSER_STORE_HELD_BY_ANOTHER_SIGN_IN
              ? "sign-in"
              : error.message === BROWSER_STORE_HELD_BY_ANOTHER_BUILD || this.olderThanStore
                ? "build"
                : false;
          this.initialConfigurationAdmissionRejected =
            error.message === "incompatible persistent browser configuration" ||
            this.heldByAnotherTab !== false;
          settle({ connected: false, error });
          return;
        }
        if (event.data?.type === "worker-closing") {
          cleanup();
          port.close();
          if (this.worker === worker) this.worker = null;
          settle({ connected: false });
          return;
        }
        if (event.data?.type !== "runtime-ready") return;
        // The worker attaches a deferred runtime only once asked, after it exists.
        if (!attached) return;
        const runtime = attached;
        cleanup();
        // The installed follower owns liveness from this synchronous handoff.
        if (this.cancelBootstrap === cancelForShutdown) this.cancelBootstrap = null;
        const connection = new MessagePortBrowserFollowerConnection(
          runtime,
          port,
          options.sessionClaims,
          options.dbName,
          {
            onAuthFailure: this.callbacks.onAuthFailure,
            onAuthRestored: this.callbacks.onAuthRestored,
            onExplicitOfflineChange: this.callbacks.onExplicitOfflineChange,
            onRemoteLinkChange: this.callbacks.onRemoteLinkChange,
            onFailure: this.callbacks.onFailure,
            // Each tab that hears of a reset records it, for the tabs in the
            // back/forward cache that don't (see `storeChangedSinceLeaving`).
            onStorageReset: (resetId) => {
              renewBrowserStoreGeneration(this.dbName);
              this.callbacks.onStorageReset?.(resetId);
            },
            onStorageInvalidated: () => {
              renewBrowserStoreGeneration(this.dbName);
              this.callbacks.onStorageInvalidated?.();
            },
            onNewerBuild: this.callbacks.onNewerBuild,
          },
          options.logLevel === "trace",
        );
        if (workerLock) connection.watchWorker(workerLock);
        this.connection = connection;
        void connection.ready().then(
          () => settle({ connected: true }),
          (error: unknown) => {
            port.close();
            if (this.connection === connection) this.connection = null;
            if (this.worker === worker) this.worker = null;
            settle({
              connected: false,
              error: toError(error),
            });
          },
        );
      };
      const onMessageError = () => {
        cleanup();
        port.close();
        if (this.worker === worker) this.worker = null;
        settle({
          connected: false,
          error: new Error("Shared browser runtime port message error"),
        });
      };
      const cleanup = () => {
        workerWatch.abort();
        stopClock();
        stopWatchingStart();
        port.removeEventListener("message", onMessage);
        port.removeEventListener("messageerror", onMessageError);
      };
      // A realm that never ran admits nobody and acknowledges nothing: fail
      // admission, or release a cancelled bootstrap's retained port.
      const stopWatchingStart = watchBrokerWorkerStart(worker, options.runtimeSources, (error) => {
        cleanup();
        port.close();
        if (this.worker === worker) this.worker = null;
        settle({ connected: false, error });
      });
      port.addEventListener("message", onMessage);
      port.addEventListener("messageerror", onMessageError);
      if (typeof document !== "undefined")
        document.addEventListener("visibilitychange", onVisibilityChange);
      if (typeof window !== "undefined") window.addEventListener("pageshow", onPageShow);
      bootstrapTimer = setTimeout(tick, 1_000);
      try {
        port.postMessage({
          type: "connect-runtime",
          tabId: crypto.randomUUID(),
          fingerprint,
          options,
          ...(deferred ? { attachWhenAsked: true as const } : {}),
        } satisfies BrowserSharedWorkerConnectRequest);
        // Until it attaches, the worker holds this tab's admission: it lets
        // go once it is granted the page's lock (the page went away).
        if (deferred && livenessLock) {
          void livenessLock.granted.then(
            () => {
              if (settled || attached) return;
              port.postMessage({
                type: "bootstrap-liveness-lock",
                name: livenessLock.name,
              } satisfies BrowserSharedWorkerBootstrapLivenessRequest);
            },
            () => undefined,
          );
        }
      } catch (error) {
        cleanup();
        port.close();
        if (this.worker === worker) this.worker = null;
        settle({
          connected: false,
          error: toError(error),
        });
      }
    });
  }

  getWorkerRealmId(): string | undefined {
    return this.connection?.getWorkerRealmId();
  }

  ready(): Promise<void> {
    // The constructor-owned promise always settles successfully; this is the
    // operation boundary that turns its retained admission failure back into
    // a normal caller-visible rejection.
    return this.readyPromise.then(() => {
      if (this.readyError) throw this.readyError;
    });
  }

  async waitForServerConnection(): Promise<void> {
    await this.ready();
    await this.connection?.waitForServerConnection();
  }

  async updateAuth(authJson: string, sessionClaims: Record<string, unknown>): Promise<void> {
    await this.ready();
    this.connection?.updateAuth(authJson, sessionClaims);
  }

  async disconnect(options?: { repeat?: true }): Promise<void> {
    await this.ready();
    await this.connection?.disconnect(options);
  }

  async reconnect(authJson: string, sessionClaims: Record<string, unknown>): Promise<void> {
    await this.ready();
    await this.connection?.reconnect(authJson, sessionClaims);
  }

  canRetryInitialConfigurationAdmission(): boolean {
    return this.initialConfigurationAdmissionRejected;
  }

  waitsForAnotherTab(): "sign-in" | "build" | false {
    return this.heldByAnotherTab;
  }

  isOlderThanStore(): boolean {
    return this.olderThanStore;
  }

  /**
   * The page is leaving for the back/forward cache: detach from the worker
   * and let go of the liveness lock, now, so the worker doesn't count the
   * page as a live tab while it is cached (see `page-cache`). This
   * connection is closed after; the page opens a new one when it returns.
   * Declines (`false`) unless connected and idle (see the follower's
   * `leaveForPageCache`), or without localStorage to tell, on return,
   * whether the store was reset meanwhile.
   */
  leaveForPageCache(): boolean {
    if (this.closed || this.readyError || !this.connection) return false;
    // Without localStorage a tab coming back couldn't tell a reset store:
    // it keeps its connection and its locks, as before.
    const generation = browserStoreGeneration(this.dbName);
    if (generation === null || !this.connection.leaveForPageCache()) return false;
    this.storeGenerationWhenLeft = generation;
    this.closed = true;
    this.connection = null;
    this.worker = null;
    this.releaseLivenessLock?.();
    return true;
  }

  /**
   * Whether the store was deleted, reset or invalidated (by another tab, or
   * by clearing site data) since this connection left for the back/forward
   * cache: the worker told the tabs attached then, not this one.
   */
  storeChangedSinceLeaving(): boolean {
    return browserStoreGenerationChanged(this.dbName, this.storeGenerationWhenLeft);
  }

  async shutdown(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.cancelBootstrap?.();
    try {
      await this.connection?.shutdown(true);
    } finally {
      this.connection = null;
      this.worker?.port.close();
      this.worker = null;
      this.releaseLivenessLock?.();
    }
  }

  async waitForPendingWrites(): Promise<void> {
    await this.ready();
    await this.connection?.waitForPendingWrites();
  }

  async flushLocal(): Promise<void> {
    await this.ready();
    await this.connection?.flushLocal();
  }

  async deleteStorage(): Promise<{ pendingUploads?: number } | void> {
    await this.ready();
    // Before as well as after (see `storeChangedSinceLeaving`): a tab coming
    // back mid-delete reloads rather than reconnect to what is going.
    renewBrowserStoreGeneration(this.dbName);
    try {
      return await this.connection?.deleteStorage();
    } finally {
      renewBrowserStoreGeneration(this.dbName);
    }
  }

  async storePendingUploads(): Promise<number | undefined> {
    await this.ready();
    return this.connection?.storePendingUploads();
  }

  async openInspectorControlPort(signal?: AbortSignal): Promise<MessagePort> {
    await waitForInspectorOpening(this.ready(), signal);
    if (!this.connection) throw new Error("Shared browser runtime is not connected");
    const port = await this.connection.openInspectorControlPort(signal);
    const generation = this.connectedGeneration;
    if (generation !== null) {
      installWorkerTerminationGenerationHandoff(port, this.workerName, generation);
    }
    return port;
  }
}

/** @internal Keeps an acknowledged inspector restart out of its closing realm. */
export function installWorkerTerminationGenerationHandoff(
  port: MessagePort,
  workerName: string,
  generation: number,
): void {
  port.addEventListener("message", (event: MessageEvent<BrowserInspectorControlEvent>) => {
    if (event.data?.type !== "result" || event.data.workerTerminated !== true) return;
    advanceWorkerGeneration(workerName, generation);
  });
}

function readWorkerGeneration(workerName: string): number {
  try {
    const generation = Number.parseInt(
      localStorage.getItem(workerGenerationKey(workerName)) ?? "0",
      10,
    );
    return Number.isSafeInteger(generation) && generation >= 0 ? generation : 0;
  } catch {
    return 0;
  }
}

function advanceWorkerGeneration(workerName: string, failedGeneration: number): number {
  try {
    const key = workerGenerationKey(workerName);
    const current = readWorkerGeneration(workerName);
    if (current === failedGeneration) {
      localStorage.setItem(key, String(failedGeneration + 1));
    }
    return readWorkerGeneration(workerName);
  } catch {
    return failedGeneration + 1;
  }
}

function workerGenerationKey(workerName: string): string {
  return `jazz:shared-worker-generation:${workerName}`;
}
