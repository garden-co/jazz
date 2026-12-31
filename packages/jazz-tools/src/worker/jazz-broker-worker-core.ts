import { createOpenTransactionId, type TxId } from "../runtime/client.js";
import type { WasmDb } from "jazz-wasm";
import { loadWasmModule, type WasmModule, type WasmVariant } from "../runtime/wasm-loader.js";
import { IndexedDbPageStore } from "../runtime/indexeddb-page-store.js";
import {
  acquireBrowserPhysicalDatabaseEpoch,
  BrowserPhysicalDatabaseBusyError,
  type BrowserPhysicalDatabaseEpoch,
} from "../runtime/browser-physical-database-epoch.js";
import { installWasmTelemetry, normalizeOtlpEndpoint } from "../runtime/sync-telemetry.js";
import {
  BrowserWorkerTransportPump,
  transferableFrames,
} from "../runtime/native-runtime/browser-worker-transport.js";
import {
  serializeBrowserRelayError,
  type BrowserForegroundNodeLeaseAcquireRequest,
  type BrowserForegroundNodeLeaseAcquireResponse,
  type BrowserForegroundNodeLeaseCancelRequest,
  type BrowserForegroundNodeLeaseProbeRequest,
  type BrowserForegroundNodeLeasePortEvent,
  type BrowserForegroundNodeLeasePortRequest,
  type BrowserFollowerPortEvent,
  type BrowserFollowerPortRequest,
  type BrowserInspectorControlEvent,
  type BrowserInspectorControlRequest,
  type BrowserWorkerLifecycleTrace,
  type BrowserSharedWorkerConnectRequest,
  type BrowserSharedWorkerConnectResponse,
  type BrowserSharedWorkerAttachRequest,
  type BrowserSharedWorkerBootstrapCancelRequest,
  type BrowserSharedWorkerBootstrapLivenessRequest,
  type BrowserDeleteStoreRequest,
  type BrowserDeleteStoreResponse,
  type BrowserWorkerInitOptions,
  type BrowserWorkerLinkFate,
  BROWSER_STORE_HELD_BY_ANOTHER_SIGN_IN,
  BROWSER_STORE_HELD_BY_ANOTHER_BUILD,
  BROWSER_STORE_OPEN_WITH_NEWER_BUILD,
  NEWER_BUILD_HANDOFF_MS,
} from "../runtime/native-runtime/browser-worker-protocol.js";
// Worker failures cross a MessagePort boundary, so retain enough WASM frames to
// identify the Rust call site before serializing them for the owning tab.
(Error as ErrorConstructor & { stackTraceLimit?: number }).stackTraceLimit = 50;
import { openConfig } from "../runtime/native-runtime/native-codec.js";
import {
  NativeRuntimeAdapter,
  type Transport,
} from "../runtime/native-runtime/native-runtime-adapter.js";
import { encodeSchema } from "../runtime/native-runtime/schema-codec.js";
import { getRuntimeSchemaCacheKey } from "../drivers/schema-wire.js";
import { deliverMutationErrorToAttachedPeers } from "./mutation-error-delivery.js";
import { toError } from "../runtime/util.js";
import { sameLinkStatus } from "../runtime/sync-status.js";
import { compareBuildLineage, compareRuntimeAdmission } from "./runtime-admission.js";

const DEFAULT_WASM_LOG_LEVEL = "warn";

type SharedWorkerGlobal = typeof globalThis & {
  __JAZZ_WASM_LOG_LEVEL?: BrowserWorkerInitOptions["logLevel"];
  onconnect: ((event: MessageEvent & { ports: MessagePort[] }) => void) | null;
  close(): void;
};

type TabPeer = {
  tabId: string;
  context: RuntimeContext;
  /**
   * The author of the tab's own replica, as it connected; the runtime serves
   * only its own. Anonymous tabs share one storage scope but each mints its
   * own anonymous identity, so a second anonymous tab of another identity is
   * refused (`identity_mismatch`) rather than relayed as the first one's.
   */
  author: Uint8Array;
  /** What the tab connected with, until its `init`; null for an Inspector's. */
  joinedWith: BrowserWorkerInitOptions | null;
  port: MessagePort;
  pump: BrowserWorkerTransportPump | null;
  subscriber: Transport | null;
  pendingFrames: Uint8Array[];
  flushedLocal: boolean;
  flushRequestId: number | null;
  flushPumpComplete: boolean;
  flushObserved: boolean;
  transportWaitAbort: AbortController;
  /** True only for a port transferred through authenticated Inspector control. */
  inspectorAttachment: boolean;
  /** The page lock this tab named, once the worker waits on it (`watchTabLiveness`). */
  watchedLivenessLock: string | null;
  pendingInspectorBootstraps: Set<() => void>;
  inspectorSubscriptions: Map<number, number>;
  inspectorWrites: Set<TxId>;
  onMessage: (event: MessageEvent<BrowserFollowerPortRequest>) => void;
  onMessageError: () => void;
};

function assertInspectorBinding(
  peer: TabPeer,
  binding:
    | import("../runtime/native-runtime/browser-worker-protocol.js").InspectorAttachmentBinding
    | undefined,
): void {
  const options = peer.context.options;
  if (
    !peer.inspectorAttachment ||
    !binding ||
    binding.appId !== options.appId ||
    binding.physicalDbName !== options.dbName ||
    binding.authSessionKey !== options.authSessionKey ||
    binding.storageOwner !== options.storageOwner
  ) {
    throw new Error("Inspector attachment does not match the worker account and storage scope");
  }
}

type RuntimeContext = {
  key: string;
  fingerprint: string;
  options: BrowserWorkerInitOptions;
  peers: Map<string, TabPeer>;
  admissionClaims: Set<symbol>;
  pendingAdmissionTasks: number;
  runtime: NativeRuntimeAdapter | null;
  initialize: Promise<void>;
  closing: Promise<void> | null;
  /** Handing the store to a newer build of the app (see `handOffToNewerBuild`). */
  newerBuildHandoff: Promise<void> | null;
  /**
   * The exact schemas (`getRuntimeSchemaCacheKey`) of the builds whose tabs
   * share this store: the one that opened it, and every build differing
   * only in indexes that it admitted beside it (see `admitSiblingBuild`).
   */
  buildSchemas: Set<string>;
  idleReleaseTimer: ReturnType<typeof setTimeout> | null;
  pageStore: IndexedDbPageStore | null;
  disposePageStoreInvalidation: (() => void) | null;
  disposeTelemetry: (() => void) | null;
  disposeAuxiliaryTrace: (() => void) | null;
  resetBarrier: { id: number; pending: Set<string>; resolve: () => void } | null;
  storageInvalidated: boolean;
  intentionalStorageReset: boolean;
  serverUrl: string | null;
  serverAuthJson: string;
  serverConnectionStarted: boolean;
  explicitlyDisconnected: boolean;
  /** Whether a tab has asked this worker to disconnect or reconnect. */
  transportChosen: boolean;
  transportTransition: Promise<void>;
  transportStateEpoch: number;
  transportStateWaiters: Set<() => void>;
  authFailureEpoch: number;
  /**
   * Why the server refused the worker's credential, until it accepts one
   * (a successful auth update, or the upstream connecting again).
   */
  authFailure: string | null;
  /** The server's own words on `authFailure`, where it gave them. */
  authFailureMessage: string | null;
  /**
   * The link fate last sent to this context's tabs, and the runtime error
   * its `failure` was serialized from. Each tab gets it when it attaches.
   */
  linkFate: { fate: BrowserWorkerLinkFate; error: Error | null } | null;
  /** Why writing the store to IndexedDB fails now, or null while it works. */
  storageFailure: string | null;
};

function canonicalClaimsJson(value: unknown): string {
  if (value === null || typeof value === "boolean" || typeof value === "string") {
    return JSON.stringify(value);
  }
  if (typeof value === "number") return Number.isFinite(value) ? JSON.stringify(value) : "null";
  if (Array.isArray(value)) return `[${value.map(canonicalClaimsJson).join(",")}]`;
  if (typeof value === "object" && value !== null) {
    const record = value as Record<string, unknown>;
    return `{${Object.keys(record)
      .sort()
      .map((key) => `${JSON.stringify(key)}:${canonicalClaimsJson(record[key])}`)
      .join(",")}}`;
  }
  return "null";
}

function assertWorkerSessionClaims(
  context: RuntimeContext,
  sessionClaims: Record<string, unknown>,
): void {
  if (canonicalClaimsJson(sessionClaims) !== canonicalClaimsJson(context.options.sessionClaims)) {
    throw new Error(
      "Browser tab claims differ from the persistent worker's authenticated upstream session",
    );
  }
}

/**
 * Publish one new authenticated upstream session to every attached tab only
 * after that upstream has actually admitted.  A persistent worker cannot
 * safely let one foreground connection retain the prior policy snapshot:
 * all of its local views are projections of this one upstream authority.
 */
async function publishWorkerSessionClaims(
  context: RuntimeContext,
  sessionClaims: Record<string, unknown>,
): Promise<void> {
  await Promise.all(
    [...context.peers.values()].map((attachedPeer) =>
      attachedPeer.subscriber?.updateAuthenticatedClaims?.(sessionClaims),
    ),
  );
  context.options.sessionClaims = sessionClaims;
}

/**
 * A tab joining with other claims than the worker holds (its user's changed
 * since the store opened) brings them, with its credential, for every tab,
 * as an `update-auth` does; `configureServer` keeps the principal. This
 * doesn't wait for the server: a tab joins offline too, as one opening the
 * store would.
 *
 * Another tab may have updated the worker since this one connected: then the
 * tab's credential and claims are put in place again, together.
 */
async function adoptJoiningClaims(
  { context, joinedWith }: TabPeer,
  sessionClaims: Record<string, unknown>,
): Promise<void> {
  const claims = canonicalClaimsJson(sessionClaims);
  if (
    !joinedWith ||
    claims === canonicalClaimsJson(context.options.sessionClaims) ||
    claims !== canonicalClaimsJson(joinedWith.sessionClaims)
  )
    return;
  if (context.serverAuthJson !== joinedWith.authJson) await configureServer(context, joinedWith);
  // A tab without a credential doesn't replace a sibling's.
  if (context.serverAuthJson !== joinedWith.authJson) return;
  await publishWorkerSessionClaims(context, sessionClaims);
}

type ForegroundLeaseOwner = {
  pageStore: IndexedDbPageStore;
  storageOwner: string;
  activeLeaseIds: Set<string>;
  pendingLeaseAllocations: number;
  pendingLeaseFinalizations: number;
  allocationTail: Promise<void>;
};

type PhysicalDatabaseOwner = {
  epoch: BrowserPhysicalDatabaseEpoch;
  pageStore: IndexedDbPageStore;
  storageOwner: string;
  release: Promise<void> | null;
  disposeInvalidation: (() => void) | null;
};

/**
 * Test-only scheduling/observation injected by a dedicated test worker entry.
 * The production entry never supplies this object and therefore never reads
 * any test-shaped fields from its message protocol.
 */
export type ForegroundLeaseTestHooks = {
  delayBeforeLeaseAllocation(request: BrowserForegroundNodeLeaseAcquireRequest): number | undefined;
  allocationQueued(port: MessagePort): void;
  delayAfterLeaseAllocation(request: BrowserForegroundNodeLeaseAcquireRequest): number | undefined;
  allocationCommitted(port: MessagePort, node: Uint8Array, workerRealmId: string): void;
  cancellationRetired(
    pageStore: IndexedDbPageStore,
    node: Uint8Array,
  ): Promise<"active" | "reusable" | "retired" | "missing">;
};

export type JazzBrokerWorkerOptions = {
  foregroundLeaseTestHooks?: ForegroundLeaseTestHooks;
};

const workerGlobal = globalThis as SharedWorkerGlobal;
const workerRealmId = crypto.randomUUID();
let foregroundLeaseTestHooks: ForegroundLeaseTestHooks | null = null;
const contexts = new Map<string, RuntimeContext>();
const pendingRuntimeOwnerRetirements = new Map<string, PhysicalDatabaseOwner>();
const foregroundLeaseOwners = new Map<string, ForegroundLeaseOwner>();
const physicalDatabaseOwners = new Map<string, PhysicalDatabaseOwner>();
const physicalDatabaseOwnerAdmissions = new Map<string, Promise<PhysicalDatabaseOwner>>();
const inspectorControlPorts = new Set<MessagePort>();
let wasmModulePromise: Promise<WasmModule> | null = null;
let wasmModuleSource: string | null = null;
/** The build this realm loaded: one for its whole life, as its name says. */
let wasmModuleVariant: WasmVariant | null = null;
let contextInitializationTail: Promise<void> = Promise.resolve();
let nextResetId = 1;
// A port has joined this worker but has not yet completed its first durable
// operation.  It is already a liveness claim: closing the realm in this gap
// can strand a first lease or context connection with no terminal reply.
let pendingBootstrapOperations = 0;
// `workerGlobal.close()` is necessarily deferred behind physical-owner
// release.  A new port may arrive while that release is in flight, so the
// deferred close needs an invalidatable token rather than an unconditional
// `finally(() => close())`.
let pendingWorkerClose: symbol | null = null;
// Inspector-directed termination acknowledges before calling `close()` in a
// later task so the reply can cross its MessagePort. Reject new ports in that
// acknowledgement gap: admitting them into the doomed realm can otherwise
// strand a foreground lease request with no terminal response.
let workerTerminationScheduled = false;
// The inspector-facing trace intentionally does not serialize this key. It
// is only an in-worker capability boundary that prevents a later auth scope
// from observing a prior scope's retained diagnostics for the same realm.
type WorkerLifecycleLedgerEntry = BrowserWorkerLifecycleTrace & {
  authSessionKey: string | null;
};
const workerLifecycleLedger: WorkerLifecycleLedgerEntry[] = [];
let nextWorkerLifecycleSequence = 1;
const MAX_WORKER_LIFECYCLE_ENTRIES = 128;

/**
 * Lifecycle evidence is retained at worker-realm scope, but inspection is a
 * session capability. In particular, a physical database name is not itself
 * an authorization boundary: an auth turnover can retain old entries while
 * the same root becomes relevant to a later scope. Keep the scope check
 * separate from the root check, and never serialize the internal scope key.
 *
 * @internal Exported from this worker-private module for a deterministic
 * boundary receipt; it is not part of the Jazz application API.
 */
export function filterWorkerLifecycleEntriesForInspector(
  entries: readonly WorkerLifecycleLedgerEntry[],
  authSessionKey: string,
  allowedDbNames: ReadonlySet<string>,
): BrowserWorkerLifecycleTrace[] {
  return entries
    .filter((entry) => entry.authSessionKey === authSessionKey && allowedDbNames.has(entry.dbName))
    .map(({ authSessionKey: _authSessionKey, ...entry }) => entry);
}

function recordWorkerLifecycle(
  event: BrowserWorkerLifecycleTrace["event"],
  dbName: string,
  authSessionKey: string | null,
  details: Pick<
    BrowserWorkerLifecycleTrace,
    "frameCount" | "peerActivityEpoch" | "peerProcessedActivityEpoch"
  > = {},
): void {
  const activeLeases = [...foregroundLeaseOwners.values()].reduce(
    (count, owner) => count + owner.activeLeaseIds.size,
    0,
  );
  workerLifecycleLedger.push({
    sequence: nextWorkerLifecycleSequence++,
    event,
    dbName,
    authSessionKey,
    peerCount: [...contexts.values()].reduce((count, context) => count + context.peers.size, 0),
    pendingBootstraps: pendingBootstrapOperations,
    activeLeases,
    ...details,
  });
  if (workerLifecycleLedger.length > MAX_WORKER_LIFECYCLE_ENTRIES) {
    workerLifecycleLedger.splice(0, workerLifecycleLedger.length - MAX_WORKER_LIFECYCLE_ENTRIES);
  }
}

/**
 * Open a physical root only after holding its origin-wide liveness fence.
 *
 * This deliberately lives outside `contexts`: worker assets/generations can
 * create distinct SharedWorker realms, but must never concurrently recover
 * the same durable foreground-lease pool.
 */
async function ensurePhysicalDatabaseOwner(
  dbName: string,
  storageOwner: string,
): Promise<PhysicalDatabaseOwner> {
  const existing = physicalDatabaseOwners.get(dbName);
  if (existing) {
    // A follower may arrive in the small clean-close window. Never hand it a
    // page store whose epoch is already being released; wait for the release
    // and claim a fresh physical epoch instead.
    if (existing.release) {
      await existing.release;
      return await ensurePhysicalDatabaseOwner(dbName, storageOwner);
    }
    if (existing.storageOwner !== storageOwner) {
      throw new Error(
        `IndexedDB database ${dbName} is already owned by a different Jazz browser session; choose a different driver.dbName or reset this database before changing accounts`,
      );
    }
    return existing;
  }

  const pending = physicalDatabaseOwnerAdmissions.get(dbName);
  if (pending) {
    const owner = await pending;
    if (owner.storageOwner !== storageOwner) {
      throw new Error(
        `IndexedDB database ${dbName} is already owned by a different Jazz browser session; choose a different driver.dbName or reset this database before changing accounts`,
      );
    }
    return owner;
  }

  // Publish the same-realm admission before its first await can yield. Two
  // first tabs may enter this function in adjacent worker message turns; Web
  // Locks must fence other worker realms, not make one of those local callers
  // spuriously observe this realm as a competing durable owner.
  const admission = openPhysicalDatabaseOwner(dbName, storageOwner);
  physicalDatabaseOwnerAdmissions.set(dbName, admission);
  try {
    return await admission;
  } finally {
    if (physicalDatabaseOwnerAdmissions.get(dbName) === admission) {
      physicalDatabaseOwnerAdmissions.delete(dbName);
    }
  }
}

async function openPhysicalDatabaseOwner(
  dbName: string,
  storageOwner: string,
): Promise<PhysicalDatabaseOwner> {
  const epoch = await acquireBrowserPhysicalDatabaseEpoch(dbName);
  let pageStore: IndexedDbPageStore | null = null;
  try {
    pageStore = await IndexedDbPageStore.open(dbName, { owner: storageOwner });
    await pageStore.claimBrowserWorkerEpoch(epoch.id, epoch);
    const owner: PhysicalDatabaseOwner = {
      epoch,
      pageStore,
      storageOwner,
      release: null,
      disposeInvalidation: null,
    };
    physicalDatabaseOwners.set(dbName, owner);
    // Lease-only bootstrap has no RuntimeContext listener yet. The physical
    // owner itself must release this realm's lock when another agent deletes
    // or upgrades the root underneath it.
    owner.disposeInvalidation = pageStore.onInvalidated(() =>
      releaseInvalidatedPhysicalDatabaseOwner(dbName),
    );
    return owner;
  } catch (error) {
    pageStore?.close();
    await epoch.release();
    throw error;
  }
}

async function releasePhysicalDatabaseOwner(dbName: string): Promise<void> {
  const owner = physicalDatabaseOwners.get(dbName);
  if (!owner) return;
  if (!owner.release) {
    owner.release = (async () => {
      try {
        await owner.pageStore.releaseBrowserWorkerEpoch(owner.epoch.id);
      } finally {
        owner.disposeInvalidation?.();
        owner.disposeInvalidation = null;
        owner.pageStore.close();
        await owner.epoch.release();
        if (pendingRuntimeOwnerRetirements.get(dbName) === owner) {
          pendingRuntimeOwnerRetirements.delete(dbName);
        }
        physicalDatabaseOwners.delete(dbName);
      }
    })();
  }
  await owner.release;
}

/**
 * An external IDB delete/versionchange invalidates every handle, including a
 * lease-only bootstrap that has no tab context to close. The epoch record may
 * already be gone, but `releasePhysicalDatabaseOwner` still releases the Web
 * Lock in its finally path. Clear active lease bookkeeping first: those IDs
 * belonged to the erased root and must not keep this realm artificially live.
 */
function releaseInvalidatedPhysicalDatabaseOwner(dbName: string): void {
  foregroundLeaseOwners.delete(dbName);
  void releasePhysicalDatabaseOwner(dbName)
    .catch(() => undefined)
    .finally(() => maybeCloseWorker());
}

export function installJazzBrokerWorker(options: JazzBrokerWorkerOptions = {}): void {
  foregroundLeaseTestHooks = options.foregroundLeaseTestHooks ?? null;
  const lock = `jazz-worker-alive:${workerRealmId}`;
  // Named to a tab only once held: the tab would be granted it before.
  const lockHeld = new Promise<void>((resolve) => {
    globalThis.navigator?.locks
      ?.request(lock, () => {
        resolve();
        return new Promise<void>(() => undefined);
      })
      .catch(() => undefined);
  });
  workerGlobal.onconnect = (event) => {
    const port = event.ports[0];
    if (!port) return;
    post(port, { type: "worker-connected" });
    void lockHeld.then(() => post(port, { type: "worker-lock", name: lock }));
    attachBootstrapPort(port);
  };
}

// Inspector lease ports reuse the normal allocation/cancellation protocol,
// but can only address their already authenticated worker context.
function attachBootstrapPort(
  port: MessagePort,
  scope?: Pick<BrowserWorkerInitOptions, "dbName" | "storageOwner">,
): () => void {
  // A SharedWorker can accept this port while a previous idle close is
  // awaiting IndexedDB/Web-Lock release. Treat delivery of the port as a
  // new liveness claim before any message task can run; otherwise that old
  // close can terminate this exact admission mid-flight. Do not merely
  // cancel the old close token here: the bootstrap reservation is the
  // durable fact that remains true until this port has completed its first
  // operation, failed it, or expired without starting one.
  pendingBootstrapOperations += 1;
  let bootstrapFinished = false;
  let bootstrapPortClosed = false;
  let probedLeaseAttemptId: string | null = null;
  let operationStarted = false;
  let runtimeAdmission = false;
  const parentLifetime = new AbortController();
  // A tab that connected before its runtime existed asks to attach here.
  // Until the worker watches that page's liveness lock, nothing tells it the
  // page went away (the page posts the lock's name once it is granted), so a
  // held admission expires as an idle bootstrap port does.
  let askToAttach!: () => void;
  let expireAttachHold!: (error: Error) => void;
  const attachAsked = new Promise<void>((resolve, reject) => {
    askToAttach = resolve;
    expireAttachHold = reject;
  });
  attachAsked.catch(() => undefined);
  let attachHoldTimer: ReturnType<typeof setTimeout> | undefined;
  let livenessWatched = false;
  const attachHold: AttachHold = {
    asked: attachAsked,
    prepared() {
      if (livenessWatched || bootstrapFinished) return;
      attachHoldTimer = setTimeout(
        () => expireAttachHold(new Error(BROWSER_ATTACH_HOLD_EXPIRED)),
        BOOTSTRAP_IDLE_MS,
      );
    },
  };
  // A vanished page or iframe may never deliver a close message. Probe-only
  // ports remain unclaimed; starting runtime admission or lease allocation
  // clears this timer and uses that operation's own cancellation protocol.
  const idleTimer = setTimeout(() => closeBootstrapPort(), BOOTSTRAP_IDLE_MS);
  const finishBootstrap = () => {
    if (bootstrapFinished) return;
    bootstrapFinished = true;
    clearTimeout(idleTimer);
    clearTimeout(attachHoldTimer);
    pendingBootstrapOperations -= 1;
    maybeCloseWorker();
    retireUnclaimedRuntimeOwners();
  };
  const detachBootstrapListeners = () => {
    port.removeEventListener("message", onBootstrapMessage);
    port.removeEventListener("messageerror", onBootstrapMessageError);
  };
  const closeBootstrapPort = () => {
    if (bootstrapPortClosed) return;
    bootstrapPortClosed = true;
    parentLifetime.abort();
    detachBootstrapListeners();
    finishBootstrap();
    port.close();
  };
  function onBootstrapMessage(
    messageEvent: MessageEvent<
      | BrowserSharedWorkerConnectRequest
      | BrowserSharedWorkerAttachRequest
      | BrowserSharedWorkerBootstrapLivenessRequest
      | BrowserSharedWorkerBootstrapCancelRequest
      | BrowserForegroundNodeLeaseProbeRequest
      | BrowserForegroundNodeLeaseAcquireRequest
      | BrowserForegroundNodeLeaseCancelRequest
      | BrowserDeleteStoreRequest
    >,
  ) {
    const message = messageEvent.data;
    if (message?.type === "cancel-runtime-bootstrap" && runtimeAdmission) {
      // Fence this attempt synchronously. Shared initialization is not aborted;
      // its eventual completion still owns retirement of an unclaimed context.
      parentLifetime.abort();
      post(port, { type: "runtime-bootstrap-cancelled" });
      detachBootstrapListeners();
      finishBootstrap();
      return;
    }
    if (message?.type === "attach-runtime" && runtimeAdmission) {
      clearTimeout(attachHoldTimer);
      askToAttach();
      return;
    }
    if (message?.type === "bootstrap-liveness-lock" && runtimeAdmission) {
      // The page went away before it attached: fence the admission as a
      // cancel does. Attaching (which detaches these listeners) or a cancel
      // stops the watch, which from now on replaces the hold's expiry.
      livenessWatched = true;
      clearTimeout(attachHoldTimer);
      const locks = (globalThis.navigator as Navigator | undefined)?.locks;
      locks
        ?.request(message.name, { signal: parentLifetime.signal }, () => {
          if (bootstrapFinished) return;
          parentLifetime.abort();
          detachBootstrapListeners();
          finishBootstrap();
        })
        .catch(() => undefined);
      return;
    }
    if (operationStarted) return;
    if (
      scope &&
      (message.type === "connect-runtime" ||
        (message.type === "acquire-foreground-node-lease" &&
          (message.dbName !== scope.dbName || message.storageOwner !== scope.storageOwner)))
    ) {
      post(port, {
        type: "foreground-node-lease-error",
        error: serializeBrowserRelayError(
          new Error("Inspector lease cannot select another storage scope"),
        ),
      });
      closeBootstrapPort();
      return;
    }

    if (workerTerminationScheduled) {
      // This is the inspector's acknowledged, intentionally one-way
      // termination handoff. It is deliberately narrower than
      // `pendingWorkerClose`: an ordinary idle close remains cancelable by
      // the bootstrap reservation created in `onconnect`.
      if (message?.type === "connect-runtime") {
        post(port, { type: "worker-closing" } satisfies BrowserSharedWorkerConnectResponse);
      } else if (message?.type === "delete-store") {
        // The closing realm may still own the store: delete nothing now.
        post(port, {
          type: "delete-store-result",
          outcome: "held",
        } satisfies BrowserDeleteStoreResponse);
      } else if (
        message?.type === "probe-foreground-node-lease-worker" ||
        message?.type === "acquire-foreground-node-lease"
      ) {
        post(port, {
          type: "foreground-node-lease-worker-closing",
          attemptId: message.attemptId ?? "",
        } satisfies BrowserForegroundNodeLeaseAcquireResponse);
      }
      closeBootstrapPort();
      return;
    }
    if (message?.type === "probe-foreground-node-lease-worker") {
      probedLeaseAttemptId = message.attemptId;
      post(port, {
        type: "foreground-node-lease-worker-alive",
        attemptId: message.attemptId,
      } satisfies BrowserForegroundNodeLeaseAcquireResponse);
      if (message.wasmPrefetch) prefetchWorkerWasmModule(message.wasmPrefetch.runtimeSources);
      return;
    }
    if (message?.type === "cancel-foreground-node-lease") {
      closeBootstrapPort();
      return;
    }
    if (message?.type === "delete-store") {
      if (scope) {
        closeBootstrapPort();
        return;
      }
      operationStarted = true;
      clearTimeout(idleTimer);
      recordWorkerLifecycle("delete-store", message.dbName, null);
      void deleteStoreWithoutTabs(message.dbName, message.runtimeSources)
        .then(
          (outcome) =>
            post(port, {
              type: "delete-store-result",
              outcome,
            } satisfies BrowserDeleteStoreResponse),
          (error: unknown) =>
            post(port, {
              type: "delete-store-error",
              error: serializeBrowserRelayError(toError(error)),
            } satisfies BrowserDeleteStoreResponse),
        )
        .finally(closeBootstrapPort);
      return;
    }
    if (message?.type !== "connect-runtime" && message?.type !== "acquire-foreground-node-lease") {
      return;
    }
    operationStarted = true;
    clearTimeout(idleTimer);
    if (message.type === "connect-runtime") {
      runtimeAdmission = true;
      recordWorkerLifecycle(
        "bootstrap-start",
        message.options.dbName,
        message.options.authSessionKey,
      );
      post(port, { type: "worker-alive" });
      void connectTab(
        port,
        message,
        parentLifetime.signal,
        () => {
          detachBootstrapListeners();
          finishBootstrap();
        },
        message.attachWhenAsked ? attachHold : null,
      );
    } else {
      detachBootstrapListeners();
      if (probedLeaseAttemptId !== null && message.attemptId !== probedLeaseAttemptId) {
        finishBootstrap();
        post(port, {
          type: "foreground-node-lease-error",
          error: serializeBrowserRelayError(
            new Error("Foreground node lease request did not match its worker probe"),
          ),
        } satisfies BrowserForegroundNodeLeaseAcquireResponse);
        closeBootstrapPort();
        return;
      }
      recordWorkerLifecycle("lease-request", message.dbName, null);
      void acquireForegroundNodeLease(port, message, parentLifetime.signal).finally(
        finishBootstrap,
      );
    }
  }
  function onBootstrapMessageError() {
    closeBootstrapPort();
  }
  port.addEventListener("message", onBootstrapMessage);
  port.addEventListener("messageerror", onBootstrapMessageError);
  port.start();
  return () => {
    parentLifetime.abort();
    if (!operationStarted) closeBootstrapPort();
  };
}

/**
 * Delete `dbName`'s store, which no tab has open (`delete-store`, #5250): the
 * page store, the SQLite VFS beside it and the lease pool inside it. `held`,
 * deleting nothing, while a tab of this realm has it attached or is joining
 * it (an admission or a lease in flight), or another realm (another deploy's
 * worker) owns it: the physical database lock is the fence, as for any owner.
 * An idle context, owner or lease pool this realm kept is released first.
 */
async function deleteStoreWithoutTabs(
  dbName: string,
  runtimeSources: BrowserWorkerInitOptions["runtimeSources"],
): Promise<"deleted" | "held"> {
  for (const context of [...contexts.values()]) {
    if (context.options.dbName !== dbName) continue;
    if (context.peers.size !== 0 || context.pendingAdmissionTasks !== 0) return "held";
    await releaseIdleContext(context);
  }
  const leaseOwner = foregroundLeaseOwners.get(dbName);
  if (
    [...contexts.values()].some((context) => context.options.dbName === dbName) ||
    physicalDatabaseOwnerAdmissions.has(dbName) ||
    (leaseOwner &&
      (leaseOwner.pendingLeaseAllocations > 0 || leaseOwner.pendingLeaseFinalizations > 0))
  )
    return "held";
  // Active leases without an attached runtime are a gone tab's: nothing
  // notices a crashed tab's lease port. The page asks only under its
  // exclusive per-account lock, which every browser session tab with a
  // local-first client holds before it opens the store (with clearOnSignOut
  // or without), so no tab is joining. The delete takes the lease pool with it.
  pendingRuntimeOwnerRetirements.delete(dbName);
  // Its durable epoch record goes with the store; the lock is released either way.
  await releasePhysicalDatabaseOwner(dbName).catch(() => undefined);
  if (leaseOwner) {
    foregroundLeaseOwners.delete(dbName);
    leaseOwner.pageStore.close();
  }
  let epoch: BrowserPhysicalDatabaseEpoch;
  try {
    epoch = await acquireBrowserPhysicalDatabaseEpoch(dbName);
  } catch (error) {
    if (error instanceof BrowserPhysicalDatabaseBusyError) return "held";
    throw error;
  }
  try {
    await IndexedDbPageStore.destroy(dbName);
    // The SQLite file lives in its VFS's own IndexedDB store.
    const wasmModule = await loadWorkerWasmModule(runtimeSources);
    await wasmModule.WasmDb.destroyBrowserStorage(undefined, dbName);
  } finally {
    await epoch.release();
  }
  return "deleted";
}

async function acquireForegroundNodeLease(
  port: MessagePort,
  request: BrowserForegroundNodeLeaseAcquireRequest,
  parentLifetime?: AbortSignal,
): Promise<void> {
  const testHooks = foregroundLeaseTestHooks;
  let owner: ForegroundLeaseOwner | null = null;
  let lease: Awaited<ReturnType<IndexedDbPageStore["acquireForegroundNodeLease"]>> | null = null;
  let allocationPromise: Promise<
    Awaited<ReturnType<IndexedDbPageStore["acquireForegroundNodeLease"]>>
  > | null = null;
  let cancellationRequested = false;
  let cancellationCompletion: Promise<void> | null = null;
  let settled = false;

  const cleanup = () => {
    parentLifetime?.removeEventListener("abort", onParentClose);
    port.removeEventListener("message", onMessage);
    port.removeEventListener("messageerror", onMessageError);
  };
  const finishCancellation = async (admissionError?: unknown): Promise<void> => {
    if (settled) return;
    // The allocation can finish after the client has requested cancellation.
    // Never publish that identity. If it exists, retire it durably before
    // acknowledging cancellation so the next foreground cannot accumulate
    // abandoned active lease records.
    // A lease-pool transaction may already be in flight while `lease` is
    // still null. Wait for it before acknowledging cancellation: it can
    // commit a durable identity after this message handler starts.
    // A cancel can arrive before physical-owner admission resolves. If that
    // admission rejects, there is no owner or lease to retire, but the client
    // still needs its terminal cancellation receipt to release the retained
    // cleanup port. Do not leave this as a no-op: it permanently coalesces
    // later foreground opens behind a cleanup that can never complete.
    if (!owner) {
      if (admissionError === undefined) return;
      settled = true;
      post(port, {
        type: "foreground-node-lease-cancelled",
        error: serializeBrowserRelayError(admissionError),
      } satisfies BrowserForegroundNodeLeaseAcquireResponse);
      cleanup();
      port.close();
      maybeCloseWorker();
      return;
    }
    await allocationPromise?.catch(() => undefined);
    if (settled) return;
    // During an IndexedDB open cancellation can arrive after the physical
    // owner exists but before the lease-pool transaction has started. There
    // is no identity to retire in that case, but the lease-only worker still
    // has to release its physical-root epoch before acknowledging the cancel.
    if (!lease) {
      settled = true;
      post(port, {
        type: "foreground-node-lease-cancelled",
      } satisfies BrowserForegroundNodeLeaseAcquireResponse);
      cleanup();
      port.close();
      maybeCloseWorker();
      return;
    }
    settled = true;
    try {
      await retireForegroundNodeLease(owner, lease.leaseId);
      const testLeaseState = testHooks
        ? await testHooks.cancellationRetired(owner.pageStore, lease.node)
        : undefined;
      post(port, {
        type: "foreground-node-lease-cancelled",
        ...(testLeaseState === undefined ? {} : { testLeaseState }),
      } satisfies BrowserForegroundNodeLeaseAcquireResponse);
    } catch (error) {
      // A failed retirement remains durably active and therefore fails closed;
      // do not claim that cancellation made the node reusable.
      post(port, {
        type: "foreground-node-lease-cancelled",
        error: serializeBrowserRelayError(
          new Error("Shared browser foreground lease cancellation failed", {
            cause: toError(error),
          }),
        ),
      } satisfies BrowserForegroundNodeLeaseAcquireResponse);
    } finally {
      cleanup();
      port.close();
      maybeCloseWorker();
    }
  };
  const requestCancellation = (admissionError?: unknown) => {
    if (settled) return cancellationCompletion;
    cancellationRequested = true;
    // Before an owner exists, the admission continuation calls us again after
    // it has opened the physical root. An admission rejection is the other
    // terminal continuation and must produce the same one-shot receipt.
    if ((owner || admissionError !== undefined) && !cancellationCompletion) {
      cancellationCompletion = finishCancellation(admissionError);
    }
    return cancellationCompletion;
  };
  const retire = async (): Promise<void> => {
    if (settled || !lease || !owner) return;
    settled = true;
    await retireForegroundNodeLease(owner, lease.leaseId);
  };
  const onMessage = (
    event: MessageEvent<
      BrowserForegroundNodeLeasePortRequest | BrowserForegroundNodeLeaseCancelRequest
    >,
  ) => {
    void (async () => {
      const message = event.data;
      try {
        if (message?.type === "cancel-foreground-node-lease") {
          requestCancellation();
          return;
        }
        if (!lease || !owner || settled || cancellationRequested) return;
        if (message?.type === "return-foreground-node-lease") {
          if (!/^(0|[1-9][0-9]*)$/.test(message.confirmedTxTime)) {
            throw new Error("Invalid foreground node lease high-water");
          }
          const highWater = BigInt(message.confirmedTxTime);
          if (highWater > (1n << 64n) - 1n) {
            throw new Error("Invalid foreground node lease high-water");
          }
          // Do not mark this finished until the durable returned receipt has
          // committed. A failing return must still take the durable-retire
          // path; otherwise an active lease could be silently forgotten.
          await owner.pageStore.returnForegroundNodeLease(lease.leaseId, highWater);
          settled = true;
          owner.activeLeaseIds.delete(lease.leaseId);
          post(port, {
            type: "foreground-node-lease-result",
          } satisfies BrowserForegroundNodeLeasePortEvent);
          cleanup();
          port.close();
          maybeCloseWorker();
          return;
        }
        if (message?.type === "retire-foreground-node-lease") {
          await retire();
          post(port, {
            type: "foreground-node-lease-result",
          } satisfies BrowserForegroundNodeLeasePortEvent);
          cleanup();
          port.close();
        }
      } catch (error) {
        // A failed clean handoff is indistinguishable from an interrupted
        // one. Failed retirement leaves the active record for a later worker
        // bootstrap to retire instead of making it reusable.
        await retire().catch(() => undefined);
        post(port, {
          type: "foreground-node-lease-result",
          error: serializeBrowserRelayError(error),
        } satisfies BrowserForegroundNodeLeasePortEvent);
        cleanup();
        port.close();
      }
    })();
  };
  const onMessageError = () => {
    // A dead client cannot complete clean handoff. If allocation completes
    // later, its continuation sees this flag and retires instead of publishing.
    requestCancellation();
  };
  const onParentClose = () => {
    requestCancellation();
  };
  parentLifetime?.addEventListener("abort", onParentClose, { once: true });
  if (parentLifetime?.aborted) onParentClose();
  // Install this before any awaited durable admission. It is the cancellation
  // witness for the gap that previously existed between client timeout and
  // the worker attaching its post-lease lifecycle listener.
  port.addEventListener("message", onMessage);
  port.addEventListener("messageerror", onMessageError);

  try {
    owner = foregroundLeaseOwners.get(request.dbName) ?? null;
    if (!owner) {
      const physicalOwner = await ensurePhysicalDatabaseOwner(request.dbName, request.storageOwner);
      // Another first-tab admission can have installed the in-memory owner
      // while this request awaited the shared physical-open flight. Recheck
      // before deciding whether the durable pool has no live leases: creating
      // a second owner object here would make both callers run abandoned-lease
      // recovery and let the later allocation retire the earlier live node.
      owner = foregroundLeaseOwners.get(request.dbName) ?? null;
      if (!owner) {
        owner = {
          // Lease bootstrap occurs before a foreground runtime is materialized,
          // but it still opens the physical root. Admit its exact durable owner
          // here, before the request can observe or mutate the lease pool.
          pageStore: physicalOwner.pageStore,
          storageOwner: request.storageOwner,
          activeLeaseIds: new Set(),
          pendingLeaseAllocations: 0,
          pendingLeaseFinalizations: 0,
          allocationTail: Promise.resolve(),
        };
        foregroundLeaseOwners.set(request.dbName, owner);
      }
    }
    if (owner.storageOwner !== request.storageOwner) {
      throw new Error(
        `IndexedDB database ${request.dbName} is already owned by a different Jazz browser session; choose a different driver.dbName or reset this database before changing accounts`,
      );
    }
    if (cancellationRequested) {
      await requestCancellation();
      return;
    }
    const allocated = allocateForegroundNodeLease(owner, request, port, testHooks);
    allocationPromise = (async () => {
      const allocatedLease = await allocated;
      // This is an internal browser-receipt seam. It delays only delivery of
      // an already-durable allocation so the test can cancel in the exact
      // window where a lease exists but this handler has not observed it yet.
      const delay = testHooks?.delayAfterLeaseAllocation(request);
      if (delay !== undefined) {
        if (!Number.isSafeInteger(delay) || delay < 0 || delay > 1_000) {
          throw new Error("Invalid foreground lease test delay");
        }
        testHooks?.allocationCommitted(port, allocatedLease.node.slice(), workerRealmId);
        await new Promise<void>((resolve) => setTimeout(resolve, delay));
      }
      return allocatedLease;
    })();
    lease = await allocationPromise;
    if (cancellationRequested) {
      await requestCancellation();
      return;
    }
    // Once delivered, normal graceful shutdown returns the lease after
    // closing its peer. Parent cancellation owns only pending admission.
    parentLifetime?.removeEventListener("abort", onParentClose);
    recordWorkerLifecycle("lease-admitted", request.dbName, null);
    post(port, {
      type: "foreground-node-lease-ready",
      workerRealmId,
      leaseId: lease.leaseId,
      node: lease.node,
      confirmedTxTime: lease.confirmedTxTime.toString(),
    } satisfies BrowserForegroundNodeLeaseAcquireResponse);
  } catch (error) {
    if (cancellationRequested) {
      await requestCancellation(error);
      return;
    }
    cleanup();
    if (error instanceof BrowserPhysicalDatabaseBusyError) {
      // A Web-Lock conflict means this request has not acquired a durable
      // owner or lease identity. The page may retry it on the same generation;
      // every other bootstrap error remains terminal and causal.
      post(port, {
        type: "foreground-node-lease-busy",
        message: error.message,
      } satisfies BrowserForegroundNodeLeaseAcquireResponse);
    } else {
      post(port, {
        type: "foreground-node-lease-error",
        error: serializeBrowserRelayError(error),
      } satisfies BrowserForegroundNodeLeaseAcquireResponse);
    }
    port.close();
  }
}

async function allocateForegroundNodeLease(
  owner: ForegroundLeaseOwner,
  request: BrowserForegroundNodeLeaseAcquireRequest,
  port: MessagePort,
  testHooks: ForegroundLeaseTestHooks | null,
): Promise<Awaited<ReturnType<IndexedDbPageStore["acquireForegroundNodeLease"]>>> {
  // Reservation is synchronous and precedes the queue wait. A lease request
  // is worker-owned lifecycle work from this point onward even though it has
  // not yet published an active durable identity.
  owner.pendingLeaseAllocations += 1;
  const predecessor = owner.allocationTail;
  let release!: () => void;
  owner.allocationTail = new Promise<void>((resolve) => {
    release = resolve;
  });
  await predecessor;
  try {
    const delay = testHooks?.delayBeforeLeaseAllocation(request);
    if (delay !== undefined) {
      if (!Number.isSafeInteger(delay) || delay < 0 || delay > 1_000) {
        throw new Error("Invalid foreground lease test delay");
      }
      testHooks?.allocationQueued(port);
      await new Promise<void>((resolve) => setTimeout(resolve, delay));
    }
    const lease = await owner.pageStore.acquireForegroundNodeLease(owner.activeLeaseIds.size === 0);
    // Publish the live lease before releasing the next allocation. IndexedDB
    // already serializes the durable transactions; this matching in-memory
    // order prevents a queued caller from treating the just-committed lease
    // as abandoned during first-realm recovery.
    owner.activeLeaseIds.add(lease.leaseId);
    return lease;
  } finally {
    owner.pendingLeaseAllocations -= 1;
    release();
    // On success the active ID now retains the worker. On terminal failure no
    // port can finish handoff, so this balanced decrement may release an idle
    // physical owner. Other queued reservations remain counted independently.
    maybeCloseWorker();
  }
}

async function retireForegroundNodeLease(
  owner: ForegroundLeaseOwner,
  leaseId: string,
): Promise<void> {
  // Finalization becomes worker-owned synchronously, before the active marker
  // is removed. This closes the gap where explicit worker termination could
  // otherwise race a durable retirement that had not committed yet.
  owner.pendingLeaseFinalizations += 1;
  owner.activeLeaseIds.delete(leaseId);
  try {
    await owner.pageStore.retireForegroundNodeLease(leaseId);
  } catch (error) {
    // The durable lease remains active when retirement fails. Restore its
    // in-memory marker so this realm continues to fail closed as well.
    owner.activeLeaseIds.add(leaseId);
    throw error;
  } finally {
    owner.pendingLeaseFinalizations -= 1;
    maybeCloseWorker();
  }
}

/**
 * Lease bootstraps also claim physical owners before their lease bookkeeping
 * exists. Wait for those reservations, then retire only the captured owner,
 * never a replacement or an owner adopted by another admission.
 */
function retireUnclaimedRuntimeOwners(): void {
  if (pendingBootstrapOperations !== 0) return;
  for (const [dbName, owner] of pendingRuntimeOwnerRetirements) {
    if (physicalDatabaseOwners.get(dbName) !== owner || contexts.has(dbName)) {
      pendingRuntimeOwnerRetirements.delete(dbName);
      continue;
    }
    const leaseOwner = foregroundLeaseOwners.get(dbName);
    if (
      leaseOwner &&
      (leaseOwner.activeLeaseIds.size > 0 ||
        leaseOwner.pendingLeaseAllocations > 0 ||
        leaseOwner.pendingLeaseFinalizations > 0)
    )
      continue;
    pendingRuntimeOwnerRetirements.delete(dbName);
    foregroundLeaseOwners.delete(dbName);
    void releasePhysicalDatabaseOwner(dbName).catch(() => undefined);
  }
}

/** How long a bootstrap port may sit without an operation, or a held admission without its page's liveness lock. */
const BOOTSTRAP_IDLE_MS = 30_000;
const BROWSER_ATTACH_HOLD_EXPIRED =
  "The tab did not attach to its prepared runtime in time, and its page's liveness is not watched";

/** A tab connecting before its runtime exists: the worker holds its admission until it asks to attach. */
interface AttachHold {
  /** Resolves when the tab asks to attach; rejects when the hold expires. */
  asked: Promise<void>;
  /** The worker answered `runtime-prepared`: the hold's expiry starts, unless the page's liveness is watched. */
  prepared(): void;
}

async function connectTab(
  port: MessagePort,
  message: BrowserSharedWorkerConnectRequest,
  signal: AbortSignal,
  finishBootstrap: () => void,
  /** Set when the tab connected before its runtime existed. */
  attachHold: AttachHold | null = null,
): Promise<void> {
  const claim = Symbol("runtime-admission");
  let claimedContext: RuntimeContext | undefined;
  let claimHeld = false;
  const releaseClaim = () => {
    if (!claimHeld) return;
    claimHeld = false;
    claimedContext?.admissionClaims.delete(claim);
  };
  const assertAdmission = () => {
    signal.throwIfAborted();
    if (
      claimedContext &&
      (claimedContext.closing || contexts.get(claimedContext.key) !== claimedContext)
    ) {
      throw new Error("Shared browser runtime context closed during initialization");
    }
  };
  signal.addEventListener("abort", releaseClaim, { once: true });
  try {
    assertAdmission();
    const key = runtimeKey(message.options);
    let context = contexts.get(key);
    if (context?.closing) {
      await context.closing;
      assertAdmission();
      context = contexts.get(key);
    }
    // A reused root still admits the durable owner and complete configuration.
    if (context && context.options.storageOwner !== message.options.storageOwner) {
      throw new Error(
        `IndexedDB database ${message.options.dbName} is already owned by a different Jazz browser session; choose a different driver.dbName or reset this database before changing accounts`,
      );
    }
    if (context && !workerTelemetryCompatible(context.options, message.options)) {
      throw new Error("incompatible persistent browser telemetry configuration");
    }
    let admission = context
      ? compareRuntimeAdmission(context.fingerprint, message.fingerprint, message.options.schema)
      : "admit";
    // A tab of a build differing only in indexes shares the store once the
    // store admits its schema beside its own (building its indexes, so its
    // queries never scan for want of one). If the store refuses it, the
    // builds are ordered as for any other schema.
    if (
      context &&
      admission === "admit" &&
      !context.newerBuildHandoff &&
      Object.keys(message.options.schema).length > 0 &&
      !context.buildSchemas.has(getRuntimeSchemaCacheKey(message.options.schema))
    ) {
      const shared = context;
      await shared.initialize;
      assertAdmission();
      if (shared.closing || contexts.get(key) !== shared) {
        // Released meanwhile: with no context left, this tab opens the store
        // with its own schema; another tab's new one is waited for, as for
        // any build it can't yet share.
        context = contexts.get(key);
        if (context) admission = "held-by-another-build";
      } else if (!admitSiblingBuild(shared, message.options)) {
        admission = "held-by-another-build";
      }
    }
    // A store being handed to a newer build takes no more tabs of the build
    // it leaves: they're older than the one waiting for it.
    if (context?.newerBuildHandoff && admission === "admit") {
      throw new Error(BROWSER_STORE_OPEN_WITH_NEWER_BUILD);
    }
    if (context && admission === "held-by-another-build") {
      const order = compareBuildLineage(context.options.migrations, message.options.migrations);
      if (order === "older") throw new Error(BROWSER_STORE_OPEN_WITH_NEWER_BUILD);
      if (order === "newer") {
        // A newer build takes the store: the older build's tabs let go (or
        // are closed), and this tab opens it with its own schema.
        await handOffToNewerBuild(context);
        assertAdmission();
        context = contexts.get(key);
        admission = context
          ? compareRuntimeAdmission(
              context.fingerprint,
              message.fingerprint,
              message.options.schema,
            )
          : "admit";
      }
    }
    if (admission !== "admit") {
      throw new Error(
        admission === "held-by-another-sign-in"
          ? BROWSER_STORE_HELD_BY_ANOTHER_SIGN_IN
          : admission === "held-by-another-build"
            ? BROWSER_STORE_HELD_BY_ANOTHER_BUILD
            : "incompatible persistent browser configuration",
      );
    }
    // Only an admitted tab keeps an idle context: a refused one must not
    // cancel the release that lets it in next time.
    if (context?.idleReleaseTimer) {
      clearTimeout(context.idleReleaseTimer);
      context.idleReleaseTimer = null;
    }
    if (!context) {
      context = createContext(key, message.fingerprint, message.options);
      contexts.set(key, context);
    }
    claimedContext = context;
    context.admissionClaims.add(claim);
    claimHeld = true;
    context.pendingAdmissionTasks += 1;
    await context.initialize;
    assertAdmission();
    await enqueueTransportTransition(context, () => {
      assertAdmission();
      return configureServer(context, message.options);
    });
    assertAdmission();
    if (attachHold) {
      const admitted = context;
      // The store is open and this tab admitted: dial the server now, as
      // the tab's first message would, so the link is up when the tab's
      // runtime comes. The claim stays held meanwhile, as for a connect in
      // flight: the context is not released, and another sign-in or build
      // is refused just as while this tab connects.
      await enqueueTransportTransition(admitted, () => {
        assertAdmission();
        if (!admitted.explicitlyDisconnected) ensureServerConnection(admitted);
      });
      assertAdmission();
      post(port, { type: "runtime-prepared" });
      attachHold.prepared();
      await new Promise<void>((resolve, reject) => {
        const aborted = () => reject(signal.reason);
        if (signal.aborted) return aborted();
        signal.addEventListener("abort", aborted, { once: true });
        attachHold.asked.then(
          () => {
            signal.removeEventListener("abort", aborted);
            resolve();
          },
          (error: unknown) => {
            signal.removeEventListener("abort", aborted);
            reject(error);
          },
        );
      });
      assertAdmission();
    }
    // No await between the final fence, peer publication and listener handoff.
    attachTab(context, message.tabId, port, message.options.author, message.options);
    releaseClaim();
    finishBootstrap();
    post(port, { type: "runtime-ready" });
  } catch (error) {
    finishBootstrap();
    if (!signal.aborted) {
      post(port, { type: "runtime-error", error: serializeBrowserRelayError(error) });
      port.close();
    }
  } finally {
    signal.removeEventListener("abort", releaseClaim);
    releaseClaim();
    if (claimedContext) {
      claimedContext.pendingAdmissionTasks -= 1;
      // A cancelled claim cannot retire a sibling admission or attached peer.
      // Keep the exact context alive until all async admission phases settle.
      if (
        claimedContext.pendingAdmissionTasks === 0 &&
        claimedContext.admissionClaims.size === 0 &&
        claimedContext.peers.size === 0
      ) {
        const owner = physicalDatabaseOwners.get(message.options.dbName);
        await releaseIdleContext(claimedContext);
        if (owner && physicalDatabaseOwners.get(message.options.dbName) === owner) {
          pendingRuntimeOwnerRetirements.set(message.options.dbName, owner);
        }
        retireUnclaimedRuntimeOwners();
        maybeCloseWorker();
      }
    }
  }
}

function createContext(
  key: string,
  fingerprint: string,
  options: BrowserWorkerInitOptions,
): RuntimeContext {
  const context: RuntimeContext = {
    key,
    fingerprint,
    options,
    peers: new Map(),
    admissionClaims: new Set(),
    pendingAdmissionTasks: 0,
    runtime: null,
    pageStore: null,
    disposePageStoreInvalidation: null,
    disposeTelemetry: null,
    disposeAuxiliaryTrace: null,
    resetBarrier: null,
    storageInvalidated: false,
    intentionalStorageReset: false,
    serverUrl: options.serverUrl ?? null,
    serverAuthJson: options.authJson,
    serverConnectionStarted: false,
    explicitlyDisconnected: false,
    transportChosen: false,
    transportTransition: Promise.resolve(),
    transportStateEpoch: 0,
    transportStateWaiters: new Set(),
    authFailureEpoch: 0,
    authFailure: null,
    authFailureMessage: null,
    linkFate: null,
    storageFailure: null,
    initialize: Promise.resolve(),
    closing: null,
    newerBuildHandoff: null,
    buildSchemas: new Set([getRuntimeSchemaCacheKey(options.schema)]),
    idleReleaseTimer: null,
  };
  const initializeContext = contextInitializationTail.then(() => initialize(context));
  contextInitializationTail = initializeContext.catch(() => undefined);
  context.initialize = initializeContext;
  return context;
}

async function initialize(context: RuntimeContext): Promise<void> {
  let unownedDb: WasmDb | null = null;
  try {
    const { options } = context;
    // Opening the page store is also the durable ownership-admission gate for
    // a derived physical browser root. Keep it before any configuring WASM
    // work (a lease probe may already have compiled this realm's own asset): a
    // rejected owner must not load or configure the process-wide WASM realm,
    // install telemetry, open a native database, or attach a follower.  In
    // particular, a low-level attempt to open another account's physical root
    // is an ordinary connect rejection, not a partially
    // initialized worker that can affect the rightful owner's next open.
    const physicalOwner = await ensurePhysicalDatabaseOwner(options.dbName, options.storageOwner);
    context.pageStore = physicalOwner.pageStore;
    context.disposePageStoreInvalidation = context.pageStore.onInvalidated(() =>
      handleStorageInvalidation(context),
    );
    workerGlobal.__JAZZ_WASM_LOG_LEVEL = options.logLevel ?? DEFAULT_WASM_LOG_LEVEL;
    const wasmModule = await loadWorkerWasmModule(options.runtimeSources);
    context.disposeTelemetry = installWasmTelemetry({
      wasmModule,
      collectorUrl: options.telemetryCollectorUrl,
      runtimeThread: "worker",
    });
    const node = context.pageStore.replicaNode;
    const schema = encodeSchema(options.schema);
    const proof = options.selfSignedClientProof;
    const config = openConfig(
      node,
      options.author,
      1,
      false,
      options.initialSyncFlushEvery,
      proof,
      options.migrations,
    );
    if (proof && typeof wasmModule.WasmDb.openBrowserWithSelfSignedProof !== "function") {
      throw new Error(
        "WASM runtime does not support self-signed client opens; rebuild the matching Jazz WASM artifact",
      );
    }
    const keyless = options.keyless;
    if (keyless && typeof wasmModule.WasmDb.openBrowserKeyless !== "function") {
      throw new Error(
        "WASM runtime does not support encrypted apps; rebuild the matching Jazz WASM artifact",
      );
    }
    // The keyless open seals under one app id, the one the proof's account
    // was founded under: a proof for another app's account must not open
    // this one (nor this app's rows be sealed under the proof's).
    const domain = keyless?.domain ?? options.appId;
    if (keyless && proof && (proof.founding ?? proof.appId) !== domain) {
      throw new Error(
        `The encrypted app's id (${domain}) is not the one its client proof names (${proof.founding ?? proof.appId})`,
      );
    }
    unownedDb = keyless
      ? await wasmModule.WasmDb.openBrowserKeyless(
          context.pageStore,
          schema,
          config,
          options.dbName,
          keyless.bindings,
          domain,
          keyless.environment,
          proof ?? null,
        )
      : proof
        ? await wasmModule.WasmDb.openBrowserWithSelfSignedProof(
            context.pageStore,
            schema,
            config,
            proof.token,
            proof.appId,
            proof.claimedAuthor,
            options.dbName,
            ...(proof.founding === undefined ? [] : [proof.founding]),
          )
        : await wasmModule.WasmDb.openBrowser(context.pageStore, schema, config, options.dbName);
    const runtime = NativeRuntimeAdapter.fromDb(
      unownedDb as never,
      options.schema,
      node,
      options.author,
      1,
      false,
      {
        selfSignedClientProof: proof,
        scopeIsolatedRelay: true,
        slowQueryLog: {
          appId: options.appId,
          thresholdMs: options.slowQueryThresholdMs,
          // End users see a browser's console: plan and SQL go to debug.
          consoleDetail: "summary",
        },
        subscriptionBacklogRows: options.subscriptionBacklogRows,
      },
    );
    context.runtime = runtime;
    // A new runtime starts a new link: a refusal of the old one's credential
    // is its own to report again.
    context.linkFate = null;
    context.authFailure = null;
    unownedDb = null;
    context.runtime.onAuthFailure((reason, message) => {
      context.authFailureEpoch += 1;
      context.authFailure = reason;
      context.authFailureMessage = message ?? null;
      publishLinkFate(context);
    });
    context.runtime.onStorageFailure((message) => {
      // Tabs reject their writes' local waits while it lasts: the worker
      // keeps those writes in memory and acknowledges none of them.
      context.storageFailure = message;
      broadcast(context, { type: "storage-failure", message });
    });
    context.runtime.onMutationError((event) => {
      // A mutation error is a notification for foreground runtimes that are
      // attached now. Durable reconciliation belongs to the worker's database;
      // persisting this event would instead surface an old application's toast
      // to an unrelated future tab.
      deliverMutationErrorToAttachedPeers(context.peers.values(), event, (peer, received) =>
        post(peer.port, { type: "mutation-error", event: received }),
      );
    });
    // The link's state, its failure and the auth refusal are one latched
    // value per context (#4808): a tab attaching later must learn what one
    // attached all along did, so none of it travels as a one-off event.
    const publish = () => {
      // Only the current runtime speaks for this namespace's upstream.
      if (context.runtime === runtime) publishLinkFate(context);
    };
    runtime.onRemoteLinkStateChange(publish, new AbortController().signal);
    runtime.onUpstreamLinkStatusChange(publish, new AbortController().signal);
    runtime.onServerTransportError(publish);
    // The worker's own link is what its tabs' first loads wait on: tell its
    // read gate, as a tab's connection manager tells the tab's. Untold, the
    // gate sees no server until the upstream attaches, and serves a first
    // load that reaches the worker while it dials from the worker's store
    // (an empty or stale answer, just before the link connects).
    let reportedLink: ReturnType<typeof runtime.remoteLinkState> | null = null;
    const reportLink = () => {
      if (context.runtime !== runtime) return;
      const state = runtime.remoteLinkState();
      if (state === reportedLink) return;
      reportedLink = state;
      runtime.setRemoteLinkHint(state);
    };
    runtime.onRemoteLinkStateChange(reportLink, new AbortController().signal);
    reportLink();
    if (options.logLevel === "trace") {
      context.disposeAuxiliaryTrace = context.runtime.onAuxiliaryTrace((entries) => {
        broadcast(context, {
          type: "relay-trace",
          entries: entries.map((entry) => ({ ...entry, hop: "worker-server" })),
        });
      });
    }
  } catch (error) {
    try {
      await unownedDb?.close();
    } catch {
      // The initialisation error is the actionable failure.
    }
    try {
      cleanupFailedContext(context);
    } catch {
      // Cleanup must not replace the initialisation error reported to the tab.
    }
    throw error;
  }
}

/**
 * Fetch, compile and instantiate this realm's WASM while lease admission,
 * IndexedDB and the page's setup run. The realm name already fixes its asset
 * source. Instantiation runs wasm-bindgen's start function, which only installs
 * the panic hook: this neither opens a database nor configures tracing or
 * telemetry, so owner admission still precedes every configuring WASM step in
 * `initialize`.
 */
function prefetchWorkerWasmModule(
  runtimeSources: BrowserWorkerInitOptions["runtimeSources"],
): void {
  if (wasmModulePromise || runtimeSources?.wasmModule || runtimeSources?.wasmSource) return;
  // A failed prefetch clears itself; the runtime connect then loads again.
  void loadWorkerWasmModule(runtimeSources).catch(() => undefined);
}

async function loadWorkerWasmModule(
  runtimeSources: BrowserWorkerInitOptions["runtimeSources"],
): Promise<WasmModule> {
  const variant = workerWasmVariant(runtimeSources);
  if (wasmModulePromise && wasmModuleVariant !== variant) {
    throw new Error(
      `this SharedWorker runs the ${wasmModuleVariant} WASM build, not the ${variant} one; start a worker scoped to the ${variant} build`,
    );
  }
  const source = workerWasmSource(runtimeSources);
  if (wasmModulePromise && (!source || wasmModuleSource !== source)) {
    throw new Error(
      "incompatible WASM asset source for this SharedWorker; start a worker scoped to the new asset URL",
    );
  }
  // The sources name the build (`wasmVariant`).
  const load = wasmModulePromise ?? loadWasmModule(runtimeSources);
  wasmModulePromise = load;
  wasmModuleSource = source;
  wasmModuleVariant = variant;
  try {
    return await load;
  } catch (error) {
    if (wasmModulePromise === load) {
      wasmModulePromise = null;
      wasmModuleSource = null;
      wasmModuleVariant = null;
    }
    throw error;
  }
}

/** The build a page asked this worker for: plain (no end-to-end encryption) or full. */
function workerWasmVariant(
  runtimeSources: BrowserWorkerInitOptions["runtimeSources"],
): WasmVariant {
  return runtimeSources?.wasmVariant === "plain" ? "plain" : "full";
}

function workerWasmSource(
  runtimeSources: BrowserWorkerInitOptions["runtimeSources"],
): string | null {
  // The page assigns an opaque identity before structured-cloning an in-memory
  // source into this worker. A raw worker caller without that identity is
  // deliberately unshareable: treating every supplied byte array/module as
  // the same source would silently reuse the first wasm-bindgen realm.
  if (runtimeSources?.wasmModule) {
    return runtimeSources.workerWasmAssetIdentity
      ? `module:${runtimeSources.workerWasmAssetIdentity}`
      : null;
  }
  if (runtimeSources?.wasmSource) {
    return runtimeSources.workerWasmAssetIdentity
      ? `source:${runtimeSources.workerWasmAssetIdentity}`
      : null;
  }
  return runtimeSources?.wasmUrl ?? "worker-local";
}

function cleanupFailedContext(context: RuntimeContext): void {
  const runtime = context.runtime;
  const disposePageStoreInvalidation = context.disposePageStoreInvalidation;
  const disposeTelemetry = context.disposeTelemetry;
  const disposeAuxiliaryTrace = context.disposeAuxiliaryTrace;
  context.runtime = null;
  context.pageStore = null;
  context.disposePageStoreInvalidation = null;
  context.disposeTelemetry = null;
  context.disposeAuxiliaryTrace = null;
  if (contexts.get(context.key) === context) contexts.delete(context.key);
  try {
    runtime?.discard();
  } finally {
    try {
      disposePageStoreInvalidation?.();
    } finally {
      try {
        disposeTelemetry?.();
      } finally {
        disposeAuxiliaryTrace?.();
      }
    }
  }
  maybeCloseWorker();
}

async function configureServer(
  context: RuntimeContext,
  options: BrowserWorkerInitOptions,
): Promise<void> {
  const requestedUrl = options.serverUrl ?? null;
  if (context.serverUrl === requestedUrl) {
    // A tab reopening a retained account has no credential yet. It must not
    // replace a sibling tab's working credential: a worker context belongs to
    // one storage owner (one account), so that credential authenticates the
    // same account's upstream connection, which already carries this tab's
    // local writes for that account.
    if (!carriesCredential(options.authJson) && carriesCredential(context.serverAuthJson)) return;
    context.runtime?.assertCredentialKeepsPrincipal(options.authJson);
    context.serverAuthJson = options.authJson;
    if (context.serverConnectionStarted) await requireRuntime(context).updateAuth(options.authJson);
    return;
  }
  if (context.peers.size > 0) {
    throw new Error("incompatible persistent browser server configuration");
  }
  if (context.serverConnectionStarted) {
    await requireRuntime(context).disconnect({ rejectWaiters: false });
    context.serverConnectionStarted = false;
  }
  context.serverUrl = requestedUrl;
  context.serverAuthJson = options.authJson;
}

/** Whether an upstream auth payload authenticates anything at all. */
function carriesCredential(authJson: string): boolean {
  try {
    const auth = JSON.parse(authJson) as Record<string, unknown> | null;
    return (
      !!auth &&
      (typeof auth.jwt_token === "string" ||
        typeof auth.admin_secret === "string" ||
        typeof auth.backend_secret === "string" ||
        auth.backend_session != null)
    );
  } catch {
    return false;
  }
}

function ensureServerConnection(context: RuntimeContext): void {
  const requestedUrl = context.serverUrl;
  // A worker with no server has the last word on its tabs' writes.
  if (!requestedUrl) context.runtime?.setRemoteLinkHint("none");
  if (!requestedUrl || context.explicitlyDisconnected) return;
  if (context.serverConnectionStarted) return;
  // A retained account's tabs open before the provider supplies a credential.
  // The server rejects a credential-less connection as a terminal failure
  // that ends every remote subscription, so the first credential dials.
  if (!carriesCredential(context.serverAuthJson)) return;
  requireRuntime(context).connect(requestedUrl, context.serverAuthJson);
  context.serverConnectionStarted = true;
}

/**
 * The durable worker has one upstream transport, while every MessagePort is
 * serviced independently. Serialize mutations and observations of that shared
 * transport so an older disconnect cannot complete after a newer reconnect.
 */
function enqueueTransportTransition(
  context: RuntimeContext,
  transition: () => void | Promise<void>,
): Promise<void> {
  const queued = context.transportTransition.then(transition, transition);
  context.transportTransition = queued.catch(() => undefined);
  return queued;
}

/** Tells one tab whether the store it shares is explicitly offline. */
function postTransportState(peer: TabPeer): void {
  post(peer.port, {
    type: "transport-state",
    explicitlyDisconnected: peer.context.explicitlyDisconnected,
  });
}

function publishExplicitOffline(context: RuntimeContext): void {
  context.transportStateEpoch += 1;
  broadcast(context, {
    type: "transport-state",
    explicitlyDisconnected: context.explicitlyDisconnected,
  });
  const waiters = [...context.transportStateWaiters];
  context.transportStateWaiters.clear();
  for (const wake of waiters) wake();
}

function waitForTransportStateChange(
  context: RuntimeContext,
  observedEpoch: number,
  signal?: AbortSignal,
): Promise<void> {
  if (context.transportStateEpoch !== observedEpoch || signal?.aborted) return Promise.resolve();
  return new Promise<void>((resolve) => {
    const finish = () => {
      context.transportStateWaiters.delete(finish);
      signal?.removeEventListener("abort", finish);
      resolve();
    };
    signal?.addEventListener("abort", finish, { once: true });
    context.transportStateWaiters.add(finish);
  });
}

async function waitForServerConnection(
  context: RuntimeContext,
  runtime: NativeRuntimeAdapter,
  signal?: AbortSignal,
): Promise<void> {
  for (;;) {
    if (signal?.aborted) return;
    await context.transportTransition;
    if (signal?.aborted) return;
    if (context.explicitlyDisconnected) {
      const epoch = context.transportStateEpoch;
      await waitForTransportStateChange(context, epoch, signal);
      continue;
    }
    await runtime.waitForUpstreamServerConnection();
    // A disconnect can be queued while carrier negotiation is pending. Do not
    // tell a caller that remote readiness succeeded until it observes the
    // resulting namespace state.
    if (!context.explicitlyDisconnected) return;
  }
}

function attachTab(
  context: RuntimeContext,
  tabId: string,
  port: MessagePort,
  author: Uint8Array,
  joinedWith: BrowserWorkerInitOptions | null,
  inspectorAttachment = false,
): void {
  closeTab(context, tabId);
  let peer!: TabPeer;
  const onMessage = (event: MessageEvent<BrowserFollowerPortRequest>) => {
    void handleTabMessage(peer, event.data);
  };
  const onMessageError = () => closeTab(context, tabId);
  peer = {
    tabId,
    context,
    author,
    joinedWith,
    port,
    pump: null,
    subscriber: null,
    pendingFrames: [],
    flushedLocal: false,
    flushRequestId: null,
    flushPumpComplete: false,
    flushObserved: false,
    transportWaitAbort: new AbortController(),
    inspectorAttachment,
    watchedLivenessLock: null,
    pendingInspectorBootstraps: new Set(),
    inspectorSubscriptions: new Map(),
    inspectorWrites: new Set(),
    onMessage,
    onMessageError,
  };
  context.peers.set(tabId, peer);
  port.addEventListener("message", onMessage);
  port.addEventListener("messageerror", onMessageError);
  // SharedWorker connection ports are started by `onconnect`, but inspector
  // peers arrive as freshly transferred MessageChannel ports. Starting is
  // idempotent and required before addEventListener-based delivery can begin.
  port.start();
}

/**
 * Detach the tab once the browser grants `lock`, which the tab holds for as
 * long as its page lives: it went away (closed, crashed, discarded) without
 * a `close`. Its context is then released like a closed tab's, so a tab
 * waiting for this store under another sign-in gets in. A frozen page still
 * holds its lock, and the waiting tab reports that after a while.
 */
function watchTabLiveness(peer: TabPeer, lock: string): void {
  const { context, tabId } = peer;
  const locks = (globalThis.navigator as Navigator | undefined)?.locks;
  if (!locks || peer.watchedLivenessLock !== null) return;
  peer.watchedLivenessLock = lock;
  locks
    .request(lock, { signal: peer.transportWaitAbort.signal }, () => {
      if (context.peers.get(tabId) !== peer) return;
      closeTab(context, tabId);
      if (context.peers.size === 0 && context.pendingAdmissionTasks === 0)
        scheduleIdleContextRelease(context);
    })
    // Aborted once the tab detached any other way.
    .catch(() => undefined);
}

async function handleTabMessage(peer: TabPeer, message: BrowserFollowerPortRequest): Promise<void> {
  if (peer.context.peers.get(peer.tabId) !== peer) return;
  // Answer outside runtime, storage and transport queues: a healthy worker
  // can legitimately be waiting indefinitely for an upstream acknowledgement.
  if (message.type === "liveness-lock") {
    watchTabLiveness(peer, message.name);
    return;
  }
  if (message.type === "runtime-probe") {
    post(peer.port, {
      type: "runtime-pong",
      connectionId: message.connectionId,
      nonce: message.nonce,
    });
    return;
  }
  if (message.type === "frames") {
    if (peer.context.options.logLevel === "trace") {
      recordWorkerLifecycle(
        "peer-frames",
        peer.context.options.dbName,
        peer.context.options.authSessionKey,
        { frameCount: message.frames.length },
      );
    }
    peer.flushedLocal = false;
    if (!peer.pump) {
      // The init handler may be awaiting an evaluator pass while MessagePort
      // delivery continues. Preserve ordering instead of treating those
      // already-staged follower frames as a protocol violation.
      peer.pendingFrames.push(...message.frames);
      return;
    }
    peer.pump.receive(message.frames);
    return;
  }
  if (message.type === "close") {
    const releaseWhenIdle =
      peer.context.peers.size === 1 &&
      peer.context.pendingAdmissionTasks === 0 &&
      message.releaseContext;
    // The requester owns graceful port closure. Closing this endpoint in the
    // same task as the acknowledgement can discard that queued message in
    // WebKit, leaving shutdown pending forever. Detach runtime ownership now;
    // the client closes both ends after it observes the result.
    closeTab(peer.context, peer.tabId, false);
    try {
      if (releaseWhenIdle) await releaseIdleContext(peer.context);
      // The peer is already detached, so result() would intentionally ignore it.
      // Acknowledge only after its last runtime has released the physical root:
      // an immediately linked identity may now open that root with a new auth
      // fingerprint without racing the former 50ms idle-release timer.
      if (message.id !== undefined) post(peer.port, { type: "result", id: message.id });
      if (releaseWhenIdle) scheduleIdleContextRelease(peer.context);
    } catch (error) {
      if (message.id !== undefined)
        post(peer.port, {
          type: "result",
          id: message.id,
          error: serializeBrowserRelayError(toError(error)),
        });
    }
    return;
  }
  if (message.type === "diagnostic-query-coverage") {
    recordWorkerLifecycle(
      message.stage === "attach" ? "query-attach" : "query-covered",
      peer.context.options.dbName,
      peer.context.options.authSessionKey,
      {
        peerActivityEpoch: message.peerActivityEpoch,
        peerProcessedActivityEpoch: message.peerProcessedActivityEpoch,
      },
    );
    return;
  }
  if (message.type === "storage-reset-observed") {
    observeStorageReset(peer, message.resetId);
    return;
  }
  if (message.type === "flush-local-observed") {
    peer.flushObserved = true;
    completeLocalFlush(peer);
    return;
  }
  if (message.type === "open-inspector-control") {
    attachInspectorControl(peer.context.options.authSessionKey, message.port);
    result(peer, message.id);
    return;
  }
  if (message.type === "store-pending-uploads") {
    let pendingUploads: number | undefined;
    try {
      pendingUploads = peer.context.runtime?.uploadStatus().pending;
    } catch {
      pendingUploads = undefined;
    }
    result(peer, message.id, undefined, { pendingUploads });
    return;
  }
  if (message.type === "prepare-storage-reset") {
    peer.context.intentionalStorageReset = true;
    // What the reset loses: every write of the store the server hasn't
    // confirmed, whichever tab made it, recovered ones included.
    let pendingUploads: number | undefined;
    try {
      pendingUploads = peer.context.runtime?.uploadStatus().pending;
    } catch {
      pendingUploads = undefined;
    }
    result(peer, message.id, undefined, { pendingUploads });
    return;
  }
  if (message.type === "abort-storage-reset") {
    peer.context.intentionalStorageReset = false;
    result(peer, message.id);
    return;
  }
  if (message.type === "finish-storage-reset") {
    await finalizeContextStorageReset(peer.context);
    void notifyStorageReset(peer.context);
    result(peer, message.id);
    return;
  }

  try {
    const activeRuntime = requireRuntime(peer.context);
    if (
      message.type === "inspect-query" ||
      message.type === "inspect-subscribe" ||
      message.type === "inspect-unsubscribe" ||
      message.type === "inspect-commit" ||
      message.type === "inspect-wait"
    ) {
      assertInspectorBinding(peer, message.binding);
      if (!peer.subscriber || !peer.pump || peer.context.storageInvalidated || peer.context.closing)
        throw new Error("Inspector cache reads require an active authenticated attachment");
      if (!Number.isSafeInteger(message.id) || message.id >= -1)
        throw new Error("Invalid Inspector query identifier");
      if (message.type === "inspect-commit") {
        // The attachment capability selects the storage owner. The sender
        // cannot supply an alternate author, claims, or backend attribution.
        const tx = createOpenTransactionId();
        activeRuntime.beginTransaction("mergeable", tx);
        let txId: TxId;
        try {
          for (const edit of message.edits) {
            const context = JSON.stringify({ transaction_id: tx, updated_at: edit.updatedAt });
            switch (edit.operation) {
              case "insert":
                activeRuntime.insert(edit.table, edit.values ?? {}, context, edit.rowId);
                break;
              case "update":
                activeRuntime.update(edit.table, edit.rowId, edit.values ?? {}, context);
                break;
              case "delete":
                activeRuntime.delete(edit.table, edit.rowId, context);
                break;
              default:
                throw new Error("Invalid Inspector edit operation");
            }
          }
          txId = activeRuntime.commitTransaction(tx);
        } catch (error) {
          try {
            await activeRuntime.rollbackTransaction(tx);
          } catch {
            /* Preserve the original admission/commit error. */
          }
          throw error;
        }
        peer.inspectorWrites.add(txId);
        post(peer.port, { type: "inspector-query-result", id: message.id, value: txId });
        return;
      }
      if (message.type === "inspect-wait") {
        const txId = message.txId as TxId;
        if (!peer.inspectorWrites.has(txId)) throw new Error("Unknown Inspector write");
        await activeRuntime.waitForTransaction(txId, message.tier);
        if (
          peer.context.peers.get(peer.tabId) === peer &&
          peer.context.runtime === activeRuntime &&
          !peer.context.storageInvalidated &&
          !peer.context.closing
        )
          post(peer.port, { type: "inspector-query-result", id: message.id, value: null });
        return;
      }
      if (message.type === "inspect-unsubscribe") {
        const handle = peer.inspectorSubscriptions.get(message.id);
        peer.inspectorSubscriptions.delete(message.id);
        if (handle !== undefined) activeRuntime.unsubscribe(handle);
        return;
      }
      const options = message.options;
      const current = () =>
        peer.context.peers.get(peer.tabId) === peer &&
        peer.context.runtime === activeRuntime &&
        !peer.context.storageInvalidated &&
        !peer.context.closing &&
        !!peer.subscriber;
      if (message.type === "inspect-query") {
        const value = await activeRuntime.query(message.query, undefined, "local-only", options);
        if (current()) post(peer.port, { type: "inspector-query-result", id: message.id, value });
      } else {
        if (peer.inspectorSubscriptions.has(message.id))
          throw new Error("Inspector subscription already exists");
        const handle = activeRuntime.createSubscription(
          message.query,
          undefined,
          "local-only",
          options,
        );
        peer.inspectorSubscriptions.set(message.id, handle);
        activeRuntime.executeSubscription(handle, (value) => {
          if (!current() || peer.inspectorSubscriptions.get(message.id) !== handle) return;
          post(
            peer.port,
            value instanceof Error
              ? {
                  type: "inspector-query-result",
                  id: message.id,
                  error: serializeBrowserRelayError(value),
                }
              : { type: "inspector-query-result", id: message.id, value },
          );
        });
      }
      return;
    }
    if (message.type === "inspect-binding") {
      assertInspectorBinding(peer, message.binding);
      if (message.leasePort) {
        peer.pendingInspectorBootstraps.add(
          attachBootstrapPort(message.leasePort, peer.context.options),
        );
      }
      post(peer.port, { type: "inspector-binding", id: message.id, binding: message.binding });
      return;
    }
    if (message.type === "init") {
      await enqueueTransportTransition(peer.context, async () => {
        const canPublishAdmission = () =>
          peer.context.peers.get(peer.tabId) === peer &&
          peer.context.runtime === activeRuntime &&
          !peer.context.storageInvalidated &&
          !peer.context.closing;
        if (!canPublishAdmission()) return;
        if (peer.inspectorAttachment || message.inspectorBinding)
          assertInspectorBinding(peer, message.inspectorBinding);
        if (peer.pump || peer.subscriber) throw new Error("Browser tab is already initialized");
        // Admission and installation share the auth transition queue: a rebind
        // must include this subscriber, rather than overtake its storage wait.
        await adoptJoiningClaims(peer, message.sessionClaims);
        if (!canPublishAdmission()) return;
        peer.joinedWith = null;
        assertWorkerSessionClaims(peer.context, message.sessionClaims);
        let unownedSubscriber: Transport | null = null;
        try {
          const peerAuthority = activeRuntime.createPeerAuthority();
          unownedSubscriber = await activeRuntime.acceptPeer(
            message.sessionClaims,
            peerAuthority.epoch,
            peer.author,
          );
          // Close and storage invalidation revoke publication synchronously,
          // without waiting for recovery to finish.
          if (!canPublishAdmission()) return;
          const pump = attachPeerTransport(peer, activeRuntime, unownedSubscriber);
          unownedSubscriber = null;
          recordWorkerLifecycle(
            "peer-attached",
            peer.context.options.dbName,
            peer.context.options.authSessionKey,
          );
          if (peer.pendingFrames.length > 0) {
            const pending = peer.pendingFrames.splice(0);
            pump.receive(pending);
          }
          // Once a tab has chosen, that is news to one that was offline
          // before it joined, whichever way it went.
          if (peer.context.explicitlyDisconnected || peer.context.transportChosen)
            postTransportState(peer);
          if (!peer.context.explicitlyDisconnected) ensureServerConnection(peer.context);
          if (peer.context.storageFailure !== null) {
            post(peer.port, { type: "storage-failure", message: peer.context.storageFailure });
          }
          // The tab's runtime takes the link's fate before its first reply:
          // a refusal the worker already holds fails its Global waits too.
          const latched = publishLinkFate(peer.context);
          if (latched && !latched.sent) post(peer.port, { type: "link-fate", fate: latched.fate });
          result(peer, message.id, undefined, {
            peerAuthority,
            workerRealmId,
            ...(peer.inspectorAttachment
              ? { inspectorAttachmentPhysicalDbName: peer.context.options.dbName }
              : {}),
          });
        } catch (error) {
          if (canPublishAdmission()) throw error;
        } finally {
          if (unownedSubscriber) await activeRuntime.retirePeerTransport(unownedSubscriber);
        }
      });
      return;
    }
    if (message.type === "update-auth") {
      if (!peer.subscriber) throw new Error("Browser tab is not initialized");
      let authenticationRejected = false;
      await enqueueTransportTransition(peer.context, async () => {
        // Refuse another principal's credential before storing it or
        // publishing its claims, even while explicitly disconnected (#4476).
        activeRuntime.assertCredentialKeepsPrincipal(message.authJson);
        const authFailureEpoch = peer.context.authFailureEpoch;
        try {
          if (!peer.context.explicitlyDisconnected) {
            if (peer.context.serverConnectionStarted) {
              await activeRuntime.updateAuth(message.authJson);
            } else {
              // Nothing has dialled yet: the context opened without a credential.
              peer.context.serverAuthJson = message.authJson;
              ensureServerConnection(peer.context);
            }
            await activeRuntime.waitForUpstreamServerConnection();
          }
        } catch (error) {
          // Classify inside this serialized attempt: a preceding queued
          // rejection must not mask this attempt's unrelated runtime failure.
          // Auth rejection was already broadcast to every tab; retain their
          // client links so any sibling can provide a replacement credential.
          if (peer.context.authFailureEpoch !== authFailureEpoch) {
            authenticationRejected = true;
            return;
          }
          throw error;
        }
        peer.context.serverAuthJson = message.authJson;
        await publishWorkerSessionClaims(peer.context, message.sessionClaims);
      });
      if (!authenticationRejected) {
        peer.context.authFailure = null;
        publishLinkFate(peer.context);
      }
      return;
    }
    if (message.type === "disconnect") {
      await enqueueTransportTransition(peer.context, async () => {
        if (message.repeat && peer.context.transportChosen) {
          postTransportState(peer);
          return;
        }
        const wasExplicitlyDisconnected = peer.context.explicitlyDisconnected;
        peer.context.explicitlyDisconnected = true;
        peer.context.serverConnectionStarted = false;
        try {
          await activeRuntime.disconnect({ rejectWaiters: false });
        } catch (error) {
          // Match the public Db contract: a failed explicit disconnect must
          // not silently change explicit-offline read behavior for any tab. The
          // adapter may already have detached the old carrier before reporting
          // a retirement error, so restore normal connection ownership.
          peer.context.explicitlyDisconnected = wasExplicitlyDisconnected;
          if (!wasExplicitlyDisconnected) ensureServerConnection(peer.context);
          throw error;
        }
        peer.context.transportChosen = true;
        publishExplicitOffline(peer.context);
      });
      result(peer, message.id);
      return;
    }
    if (message.type === "flush-pending-writes") {
      // Never occupy the owner queue while waiting for upstream progress.
      // Normal transport/tick messages must continue to settle these writes.
      void peer.context.runtime!.waitForPendingWrites("global").then(
        () => result(peer, message.id),
        (error) => result(peer, message.id, toError(error)),
      );
      return;
    }
    if (message.type === "flush-local") {
      if (peer.flushRequestId !== null) {
        result(peer, message.id, new Error("Browser tab already has a local flush in progress"));
        return;
      }
      peer.flushRequestId = message.id;
      peer.flushPumpComplete = false;
      peer.flushObserved = false;
      peer.pump?.drainOutboundFrames();
      // The page reports `flush-local-observed` only after every pending local
      // settlement handle has resolved. Those handles are acknowledged by the
      // durable worker after persistence, so evaluator quiescence is neither
      // necessary nor relevant to this durability barrier.
      peer.flushPumpComplete = true;
      completeLocalFlush(peer);
      return;
    }
    if (message.type === "reconnect") {
      const serverUrl = peer.context.serverUrl;
      if (!serverUrl) throw new Error("Browser runtime reconnect requires a serverUrl");
      await enqueueTransportTransition(peer.context, async () => {
        // As in configureServer, a tab without a credential never replaces a
        // sibling's; with none at all there is nothing to dial yet, and the
        // first credential-bearing update connects (see ensureServerConnection).
        const own =
          carriesCredential(message.authJson) || !carriesCredential(peer.context.serverAuthJson);
        const authJson = own ? message.authJson : peer.context.serverAuthJson;
        activeRuntime.assertCredentialKeepsPrincipal(authJson);
        const dial = carriesCredential(authJson);
        if (dial) {
          activeRuntime.connect(serverUrl, authJson);
          await activeRuntime.waitForUpstreamServerConnection();
          // The server admitted this credential.
          peer.context.authFailure = null;
          publishLinkFate(peer.context);
        }
        peer.context.serverAuthJson = authJson;
        if (own) await publishWorkerSessionClaims(peer.context, message.sessionClaims);
        peer.context.explicitlyDisconnected = false;
        peer.context.transportChosen = true;
        peer.context.serverConnectionStarted = dial;
        publishExplicitOffline(peer.context);
      });
      result(peer, message.id);
      return;
    }
    await waitForServerConnection(peer.context, activeRuntime, peer.transportWaitAbort.signal);
    if (peer.transportWaitAbort.signal.aborted) return;
    result(peer, message.id);
  } catch (error) {
    if (
      message.type === "init" &&
      (!peer.context.runtime || peer.context.storageInvalidated || peer.context.closing)
    ) {
      return;
    }
    if ("id" in message) result(peer, message.id, toError(error));
    else failPeer(peer, toError(error));
  }
}

function attachInspectorControl(authSessionKey: string, port: MessagePort): void {
  inspectorControlPorts.add(port);
  const onMessage = (event: MessageEvent<BrowserInspectorControlRequest>) => {
    const message = event.data;
    if (message.type === "close") {
      dispose();
      return;
    }
    if (message.type === "list-contexts") {
      const available = [...contexts.values()]
        .filter(
          (context) =>
            context.options.authSessionKey === authSessionKey &&
            !context.storageInvalidated &&
            context.runtime !== null,
        )
        .map((context) => ({
          workerRealmId,
          key: context.key,
          appId: context.options.appId,
          dbName: context.options.dbName,
          schema: context.options.schema,
        }));
      port.postMessage({
        type: "contexts",
        id: message.id,
        contexts: available,
      } satisfies BrowserInspectorControlEvent);
      return;
    }
    if (message.type === "lifecycle-trace") {
      // An inspector is scoped by its authenticated worker session.  Return
      // only entries for physical roots currently live under that session;
      // lifecycle diagnostics must not become a cross-account root oracle.
      const allowedDbNames = new Set(
        [...contexts.values()]
          .filter(
            (context) =>
              context.options.authSessionKey === authSessionKey &&
              !context.storageInvalidated &&
              context.runtime !== null,
          )
          .map((context) => context.options.dbName),
      );
      port.postMessage({
        type: "lifecycle-trace",
        id: message.id,
        entries: filterWorkerLifecycleEntriesForInspector(
          workerLifecycleLedger,
          authSessionKey,
          allowedDbNames,
        ),
      } satisfies BrowserInspectorControlEvent);
      return;
    }
    if (message.type === "terminate-worker") {
      if (contexts.size > 0) {
        port.postMessage({
          type: "result",
          id: message.id,
          error: serializeBrowserRelayError(new Error("Worker still has live runtime contexts")),
        } satisfies BrowserInspectorControlEvent);
        return;
      }
      if (pendingBootstrapOperations > 0) {
        port.postMessage({
          type: "result",
          id: message.id,
          error: serializeBrowserRelayError(
            new Error("Worker still has pending bootstrap operations"),
          ),
        } satisfies BrowserInspectorControlEvent);
        return;
      }
      if (hasForegroundLeaseWork()) {
        port.postMessage({
          type: "result",
          id: message.id,
          error: serializeBrowserRelayError(
            new Error("Worker still has pending or active foreground node leases"),
          ),
        } satisfies BrowserInspectorControlEvent);
        return;
      }
      workerTerminationScheduled = true;
      port.postMessage({
        type: "result",
        id: message.id,
        workerTerminated: true,
      } satisfies BrowserInspectorControlEvent);
      // Termination happens in a later task so the acknowledgement crosses the
      // MessagePort before this realm disappears. A subsequent connection's
      // bootstrap retry advances to a distinct SharedWorker generation.
      setTimeout(() => workerGlobal.close(), 0);
      return;
    }
    const context = contexts.get(message.contextKey);
    if (
      !context ||
      context.options.authSessionKey !== authSessionKey ||
      context.storageInvalidated ||
      !context.runtime
    ) {
      message.port.close();
      port.postMessage({
        type: "result",
        id: message.id,
        error: serializeBrowserRelayError(new Error("Inspector context is no longer available")),
      } satisfies BrowserInspectorControlEvent);
      return;
    }
    attachTab(context, message.tabId, message.port, context.options.author, null, true);
    port.postMessage({ type: "result", id: message.id } satisfies BrowserInspectorControlEvent);
  };
  const dispose = () => {
    port.removeEventListener("message", onMessage);
    port.removeEventListener("messageerror", dispose);
    inspectorControlPorts.delete(port);
    port.close();
    maybeCloseWorker();
  };
  port.addEventListener("message", onMessage);
  port.addEventListener("messageerror", dispose);
  port.start();
}

function result(
  peer: TabPeer,
  id: number,
  error?: Error,
  receipt?: {
    inspectorAttachmentPhysicalDbName?: string;
    peerAuthority?: { node: Uint8Array; epoch: bigint; features: number };
    workerRealmId?: string;
    pendingUploads?: number;
  },
): void {
  if (peer.context.peers.get(peer.tabId) !== peer) return;
  post(peer.port, {
    type: "result",
    id,
    ...(error ? { error: serializeBrowserRelayError(error) } : {}),
    ...receipt,
  });
}

function failPeer(peer: TabPeer, error: Error): void {
  post(peer.port, { type: "error", error: serializeBrowserRelayError(error) });
  closeTab(peer.context, peer.tabId);
}

function closeTab(context: RuntimeContext, tabId: string, closePort = true): void {
  const peer = context.peers.get(tabId);
  if (!peer) return;
  context.peers.delete(tabId);
  peer.transportWaitAbort.abort();
  for (const dispose of peer.pendingInspectorBootstraps) dispose();
  peer.pendingInspectorBootstraps.clear();
  for (const handle of peer.inspectorSubscriptions.values()) context.runtime?.unsubscribe(handle);
  peer.inspectorSubscriptions.clear();
  peer.inspectorWrites.clear();
  acknowledgeReset(context, tabId);
  peer.port.removeEventListener("message", peer.onMessage);
  peer.port.removeEventListener("messageerror", peer.onMessageError);
  detachPeerRuntime(peer);
  if (closePort) peer.port.close();
}

function detachPeerRuntime(peer: TabPeer): void {
  peer.pump?.close();
  peer.pump = null;
  // The pump exclusively owns logical closure of the WASM transport receiver
  // and defers it until an in-flight evaluator pass has unwound. Do not call
  // `free()` here: Rust futures may retain the wasm-bindgen wrapper beyond the
  // visible peer lifetime, so its registered finalizer owns physical release.
  peer.subscriber = null;
  peer.pendingFrames.length = 0;
}

/**
 * Recompute the link fate this context's tabs should hold, from its runtime's
 * link and upstream failure and the worker's auth refusal, and send it to
 * every admitted tab if it changed (`sent`). A tab being admitted is sent
 * the returned fate itself when it was not.
 */
function publishLinkFate(
  context: RuntimeContext,
): { fate: BrowserWorkerLinkFate; sent: boolean } | null {
  const runtime = context.runtime;
  if (!runtime) return null;
  const previous = context.linkFate;
  const state = runtime.remoteLinkState();
  // An upstream that admits the worker again has accepted its credential.
  if (state === "connected" && previous && previous.fate.state !== "connected")
    context.authFailure = null;
  const failure = runtime.upstreamFailure();
  const error = failure?.error ?? null;
  const fate: BrowserWorkerLinkFate = {
    state,
    link: runtime.upstreamLinkStatus(),
    // The same failure keeps its serialized form, so it compares equal.
    failure:
      failure && previous?.error === error && previous.fate.failure?.retrying === failure.retrying
        ? previous.fate.failure
        : failure && {
            error: serializeBrowserRelayError(failure.error),
            retrying: failure.retrying,
          },
    authFailure: context.authFailure,
    // Only with a refusal the server gave its words for.
    ...(context.authFailure !== null && context.authFailureMessage !== null
      ? { authFailureMessage: context.authFailureMessage }
      : {}),
  };
  if (previous && sameLinkFate(previous.fate, fate)) return { fate: previous.fate, sent: false };
  context.linkFate = { fate, error };
  for (const peer of context.peers.values()) {
    if (!peer.subscriber || !peer.pump) continue;
    post(peer.port, { type: "link-fate", fate });
  }
  return { fate, sent: true };
}

function sameLinkFate(a: BrowserWorkerLinkFate, b: BrowserWorkerLinkFate): boolean {
  return (
    a.state === b.state &&
    sameLinkStatus(a.link, b.link) &&
    a.authFailure === b.authFailure &&
    a.failure?.retrying === b.failure?.retrying &&
    a.failure?.error === b.failure?.error
  );
}

function broadcast(context: RuntimeContext, event: BrowserFollowerPortEvent): void {
  for (const peer of context.peers.values()) post(peer.port, event);
}

function requireRuntime(context: RuntimeContext): NativeRuntimeAdapter {
  if (!context.runtime) throw new Error("Shared browser runtime is closed");
  return context.runtime;
}

async function finalizeContextStorageReset(context: RuntimeContext): Promise<void> {
  context.intentionalStorageReset = false;
  for (const peer of context.peers.values()) {
    // The persistence epoch is already gone. Do not call into transport or
    // subscriber wrappers whose WASM receiver may still be unwinding the IDB
    // versionchange; abandon them with the discarded runtime instead.
    peer.pump = null;
    peer.subscriber = null;
    peer.pendingFrames.length = 0;
  }
  context.runtime?.discard();
  context.runtime = null;
  context.disposePageStoreInvalidation?.();
  context.disposePageStoreInvalidation = null;
  context.pageStore = null;
  // The SQLite file lives in its VFS's own IndexedDB store, outside the
  // page store's root the tab just destroyed.
  const wasmModule = await wasmModulePromise;
  await wasmModule?.WasmDb.destroyBrowserStorage(undefined, context.options.dbName);
  context.disposeTelemetry?.();
  context.disposeTelemetry = null;
  context.disposeAuxiliaryTrace?.();
  context.disposeAuxiliaryTrace = null;
  contexts.delete(context.key);

  // The reset deleted the physical lease pool along with the page tree. Drop
  // the worker's handle to that erased epoch before a successor asks for a
  // lease; otherwise it would try to mutate an invalidated IDB connection.
  // Existing foregrounds are being reset/discarded and their captured owners
  // may only fail closed while returning their now-retired leases.
  const leaseOwner = foregroundLeaseOwners.get(context.options.dbName);
  if (leaseOwner) {
    foregroundLeaseOwners.delete(context.options.dbName);
    leaseOwner.pageStore.close();
  }
  // `deleteStorage` invalidated the durable epoch record with the root. The
  // Web Lock must nevertheless be released so a successor can claim the new
  // physical epoch.
  await releasePhysicalDatabaseOwner(context.options.dbName).catch(() => undefined);
}

/**
 * Hand `context`'s store to a newer build of the app: tell its tabs (each
 * makes its writes durable, closes with `releaseContext` and reloads), wait
 * for them to go for at most `NEWER_BUILD_HANDOFF_MS`, close the ones that
 * haven't (a frozen or unresponsive tab: what it hadn't sent is lost), and
 * release the context. Every newer tab asking meanwhile shares one handoff.
 */
/** How long a forced handoff waits for the closed tabs' received frames to be applied. */
const FORCED_CLOSE_SETTLE_MS = 1_000;

async function handOffToNewerBuild(context: RuntimeContext): Promise<void> {
  context.newerBuildHandoff ??= (async () => {
    broadcast(context, { type: "newer-build-waiting" });
    const deadline = Date.now() + NEWER_BUILD_HANDOFF_MS;
    const stillOpen = () => contexts.get(context.key) === context;
    while (
      stillOpen() &&
      (context.peers.size > 0 || context.pendingAdmissionTasks > 0) &&
      Date.now() < deadline
    ) {
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    if (!stillOpen()) return;
    // Apply what the tabs still here already sent (bounded: their own
    // durability is theirs), as a closing tab's flush would have, then tell
    // them (those that can hear it) before closing them, a task later: a port
    // closed in the same task can drop the message. Frames still on their
    // way are lost, as a crashed tab's are.
    await Promise.race([
      Promise.all([...context.peers.values()].map((peer) => peer.pump?.settleInbound())),
      new Promise((resolve) => setTimeout(resolve, FORCED_CLOSE_SETTLE_MS)),
    ]).catch(() => undefined);
    if (!stillOpen()) return;
    broadcast(context, { type: "closed-for-newer-build" });
    await new Promise((resolve) => setTimeout(resolve, 0));
    if (!stillOpen()) return;
    closeContextPeers(context);
    // Returns early while another tab is mid-admission to this context: it
    // stays, and the newer tab's admission is refused as held by another
    // build, so it waits and tries again.
    await releaseIdleContext(context);
  })().finally(() => {
    context.newerBuildHandoff = null;
  });
  await context.newerBuildHandoff;
}

/**
 * Admit the build of `options` (a joining tab's) into `context`'s open store
 * beside the schema it opened with, when its schema differs only in indexes
 * (the admission check found the rest equal). Whether the tab may share the
 * store: `false` when the store refused it, admitting nothing.
 */
function admitSiblingBuild(context: RuntimeContext, options: BrowserWorkerInitOptions): boolean {
  if (Object.keys(options.schema).length === 0) return true;
  const key = getRuntimeSchemaCacheKey(options.schema);
  if (context.buildSchemas.has(key)) return true;
  if (!context.runtime) return false;
  try {
    context.runtime.admitSiblingBuild(options.schema, options.migrations);
  } catch (error) {
    console.warn("Jazz: this store can't share another build of the app", error);
    return false;
  }
  context.buildSchemas.add(key);
  return true;
}

async function releaseIdleContext(context: RuntimeContext): Promise<void> {
  if (contexts.get(context.key) !== context) return;
  if (context.peers.size !== 0 || context.pendingAdmissionTasks !== 0) return;
  if (!context.closing) {
    context.closing = (async () => {
      for (const peer of context.peers.values()) {
        peer.pump?.close();
        peer.pump = null;
        peer.subscriber = null;
        peer.pendingFrames.length = 0;
      }
      // The last peer's flush barrier already drained evaluator persistence.
      // Do not retain a graceful close future after every page has gone: a
      // suspended cold/query lifecycle cannot add durability at this point.
      // Revoke every old cached tree before dropping GC-retained WASM wrappers.
      // Foreground leases belong to the physical owner, not to this schema pin.
      const physicalOwner = physicalDatabaseOwners.get(context.options.dbName);
      const treeRetirement = context.pageStore?.retireTreeOwnership();
      context.runtime?.discard();
      context.runtime = null;
      context.disposePageStoreInvalidation?.();
      context.disposePageStoreInvalidation = null;
      context.pageStore = null;
      context.disposeTelemetry?.();
      context.disposeTelemetry = null;
      context.disposeAuxiliaryTrace?.();
      context.disposeAuxiliaryTrace = null;
      await treeRetirement;
      if (contexts.get(context.key) !== context) return;
      contexts.delete(context.key);
      if (physicalOwner && physicalDatabaseOwners.get(context.options.dbName) === physicalOwner) {
        pendingRuntimeOwnerRetirements.set(context.options.dbName, physicalOwner);
      }
      retireUnclaimedRuntimeOwners();
    })();
  }
  await context.closing;
}

function scheduleIdleContextRelease(context: RuntimeContext): void {
  if (context.idleReleaseTimer) clearTimeout(context.idleReleaseTimer);
  context.idleReleaseTimer = setTimeout(() => {
    context.idleReleaseTimer = null;
    if (context.peers.size !== 0 || context.pendingAdmissionTasks !== 0) return;
    void releaseIdleContext(context).then(() => {
      maybeCloseWorker();
    });
  }, 50);
}

function maybeCloseWorker(): void {
  retireUnclaimedRuntimeOwners();
  if (!workerHasLiveWork()) {
    if (pendingWorkerClose) return;
    const closeToken = Symbol("worker-idle-close");
    pendingWorkerClose = closeToken;
    const databaseNames = new Set<string>([
      ...foregroundLeaseOwners.keys(),
      ...physicalDatabaseOwners.keys(),
    ]);
    // The physical owner writes/deletes its epoch before closing the shared
    // page-store handle below. Closing lease aliases first would turn an
    // otherwise clean handoff into a stale durable epoch.
    for (const dbName of databaseNames) recordWorkerLifecycle("owner-release-start", dbName, null);
    foregroundLeaseOwners.clear();
    void Promise.all([...databaseNames].map((dbName) => releasePhysicalDatabaseOwner(dbName)))
      .catch(() => undefined)
      // Unit harnesses execute the module outside an actual worker global;
      // production SharedWorkerGlobal always supplies `close`.
      .finally(() => {
        // A new connection may have arrived while IndexedDB/Web Locks were
        // draining. Its bootstrap reservation is established synchronously
        // in `onconnect`, before it can perform its first durable operation.
        // Never close a realm that has acquired that new work.
        if (pendingWorkerClose !== closeToken) return;
        // The release completed while a new port was bootstrapping. It owns
        // the cancellation of this particular close attempt, but not the
        // worker forever: clear the stale token so a failed bootstrap can
        // schedule a fresh idle close in `finishBootstrap`.
        if (workerHasLiveWork()) {
          pendingWorkerClose = null;
          return;
        }
        for (const dbName of databaseNames) {
          recordWorkerLifecycle("owner-release-finished", dbName, null);
        }
        pendingWorkerClose = null;
        // Do not explicitly terminate an ordinarily idle realm. A browser can
        // attach a same-name SharedWorker to a realm after `close()` has been
        // requested but before it is destroyed; that port can no longer
        // receive the probe/closing receipt and waits until the foreground
        // admission timeout. The physical owner has already been released,
        // and the browser is free to reclaim a portless realm. Explicit
        // inspector termination remains a generation-bearing handoff above.
      });
  }
}

function workerHasLiveWork(): boolean {
  return (
    contexts.size > 0 ||
    inspectorControlPorts.size > 0 ||
    pendingBootstrapOperations > 0 ||
    hasForegroundLeaseWork()
  );
}

function hasForegroundLeaseWork(dbName?: string): boolean {
  return [...foregroundLeaseOwners.entries()].some(
    ([name, owner]) =>
      (dbName === undefined || name === dbName) &&
      (owner.activeLeaseIds.size > 0 ||
        owner.pendingLeaseAllocations > 0 ||
        owner.pendingLeaseFinalizations > 0),
  );
}

function closeContextPeers(context: RuntimeContext): void {
  for (const tabId of context.peers.keys()) closeTab(context, tabId);
}

function handleStorageInvalidation(context: RuntimeContext): void {
  if (context.intentionalStorageReset) {
    context.runtime?.discard();
    context.runtime = null;
    context.pageStore = null;
    return;
  }
  if (context.storageInvalidated) return;
  context.storageInvalidated = true;
  contexts.delete(context.key);
  context.disposePageStoreInvalidation?.();
  context.disposePageStoreInvalidation = null;
  context.pageStore = null;
  context.runtime?.discard();
  context.runtime = null;
  context.disposeTelemetry?.();
  context.disposeTelemetry = null;
  context.disposeAuxiliaryTrace?.();
  context.disposeAuxiliaryTrace = null;
  // Context listeners cover active runtimes; the physical-owner listener also
  // covers lease-only bootstrap. This is idempotent so either ordering safely
  // releases the erased root's epoch/lock.
  releaseInvalidatedPhysicalDatabaseOwner(context.options.dbName);
  broadcast(context, { type: "storage-invalidated" });
  setTimeout(() => closeContextPeers(context), 0);
}

async function notifyStorageReset(context: RuntimeContext): Promise<void> {
  const pending = new Set(context.peers.keys());
  if (pending.size === 0) return;
  const id = nextResetId++;
  await new Promise<void>((resolve) => {
    context.resetBarrier = { id, pending, resolve };
    broadcast(context, { type: "storage-reset", resetId: id });
  });
}

function observeStorageReset(peer: TabPeer, resetId: number): void {
  if (peer.context.resetBarrier?.id !== resetId) return;
  acknowledgeReset(peer.context, peer.tabId);
}

function acknowledgeReset(context: RuntimeContext, tabId: string): void {
  const barrier = context.resetBarrier;
  if (!barrier || !barrier.pending.delete(tabId) || barrier.pending.size !== 0) return;
  context.resetBarrier = null;
  barrier.resolve();
}

function attachPeerTransport(
  peer: TabPeer,
  activeRuntime: NativeRuntimeAdapter,
  subscriber: Transport,
): BrowserWorkerTransportPump {
  const pump = new BrowserWorkerTransportPump(
    activeRuntime,
    subscriber,
    (frames) => {
      const copies = transferableFrames(frames);
      peer.port.postMessage(
        { type: "frames", frames: copies } satisfies BrowserFollowerPortEvent,
        copies.map((frame) => frame.buffer),
      );
    },
    (error) => failPeer(peer, toError(error)),
    peer.context.options.logLevel === "trace"
      ? (entries) => {
          post(peer.port, {
            type: "relay-trace",
            entries: entries.map((entry) => ({ ...entry, hop: "worker-tab" })),
          });
        }
      : undefined,
  );
  peer.subscriber = subscriber;
  peer.pump = pump;
  return pump;
}

function completeLocalFlush(peer: TabPeer): void {
  const requestId = peer.flushRequestId;
  if (requestId === null || !peer.flushPumpComplete || !peer.flushObserved) return;
  peer.flushRequestId = null;
  peer.flushedLocal = true;
  result(peer, requestId);
}

function workerTelemetryCompatible(
  current: BrowserWorkerInitOptions,
  next: BrowserWorkerInitOptions,
): boolean {
  const currentCollector = current.telemetryCollectorUrl?.trim() || undefined;
  const nextCollector = next.telemetryCollectorUrl?.trim() || undefined;
  if (!currentCollector !== !nextCollector) return false;
  if (currentCollector && nextCollector) {
    if (
      normalizeOtlpEndpoint(currentCollector, "traces") !==
        normalizeOtlpEndpoint(nextCollector, "traces") ||
      normalizeOtlpEndpoint(currentCollector, "logs") !==
        normalizeOtlpEndpoint(nextCollector, "logs")
    ) {
      return false;
    }
  }
  return (current.logLevel ?? DEFAULT_WASM_LOG_LEVEL) === (next.logLevel ?? DEFAULT_WASM_LOG_LEVEL);
}

function runtimeKey(options: BrowserWorkerInitOptions): string {
  // One runtime/page-store owner per physical IndexedDB root. The persistent
  // owner marker covers distinct worker assets that cannot share this realm.
  return options.dbName;
}

function post(
  port: MessagePort,
  event:
    | BrowserFollowerPortEvent
    | BrowserSharedWorkerConnectResponse
    | BrowserForegroundNodeLeaseAcquireResponse
    | BrowserForegroundNodeLeasePortEvent
    | BrowserDeleteStoreResponse,
): void {
  port.postMessage(event);
}
