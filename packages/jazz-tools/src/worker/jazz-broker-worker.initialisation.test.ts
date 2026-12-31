import { setImmediate as nextTask } from "node:timers/promises";
import type { Mock } from "vitest";
import { beforeEach, describe, expect, it, vi } from "vitest";
import type { Transport } from "../runtime/native-runtime/native-runtime-adapter.js";
import type {
  BrowserForegroundNodeLeaseAcquireRequest,
  BrowserForegroundNodeLeaseAcquireResponse,
  BrowserForegroundNodeLeaseCancelRequest,
  BrowserForegroundNodeLeasePortRequest,
  BrowserForegroundNodeLeaseProbeRequest,
  BrowserInspectorControlEvent,
  BrowserInspectorControlRequest,
  BrowserFollowerPortEvent,
  BrowserFollowerPortRequest,
  BrowserSharedWorkerConnectRequest,
  BrowserSharedWorkerConnectResponse,
  BrowserWorkerInitOptions,
  BrowserWorkerLinkFate,
} from "../runtime/native-runtime/browser-worker-protocol.js";
import {
  AuthorityChangedError,
  isAuthorityChangedError,
} from "../runtime/authority-changed-error.js";
import {
  BROWSER_STORE_HELD_BY_ANOTHER_BUILD,
  BROWSER_STORE_HELD_BY_ANOTHER_SIGN_IN,
  deserializeBrowserRelayError,
  type BrowserRelayError,
} from "../runtime/native-runtime/browser-worker-protocol.js";

const mocks = vi.hoisted(() => {
  const loadWasmModule = vi.fn();
  const installWasmTelemetry = vi.fn();
  const openPageStore = vi.fn();
  const acquireBrowserPhysicalDatabaseEpoch = vi.fn();
  const openBrowser = vi.fn();
  const openBrowserWithSelfSignedProof = vi.fn();
  const openBrowserKeyless = vi.fn();
  const fromDb = vi.fn();
  const encodeSchema = vi.fn(() => new Uint8Array());
  const openConfig = vi.fn((_node: Uint8Array, ..._rest: unknown[]) => new Uint8Array());
  const telemetryDisposers: Mock[] = [];
  const pageStores: Array<{
    close: Mock;
    claimBrowserWorkerEpoch: Mock;
    retireTreeOwnership: Mock;
    releaseBrowserWorkerEpoch: Mock;
    onInvalidated: Mock;
    acquireForegroundNodeLease: Mock;
    returnForegroundNodeLease: Mock;
    retireForegroundNodeLease: Mock;
    canonicalReplicaNode: Uint8Array;
    readonly replicaNode: Uint8Array;
  }> = [];
  const browserDbs: Array<{ close: Mock }> = [];
  const runtimes: Array<Record<string, Mock>> = [];
  const createBrowserDb = () => {
    const db = {
      close: vi.fn(async () => true),
    };
    browserDbs.push(db);
    return db;
  };
  const wasmModule = {
    WasmDb: {
      openBrowser,
      openBrowserWithSelfSignedProof,
      openBrowserKeyless,
    },
  };

  return {
    loadWasmModule,
    installWasmTelemetry,
    openPageStore,
    acquireBrowserPhysicalDatabaseEpoch,
    openBrowser,
    openBrowserWithSelfSignedProof,
    openBrowserKeyless,
    fromDb,
    encodeSchema,
    openConfig,
    telemetryDisposers,
    pageStores,
    browserDbs,
    runtimes,
    createBrowserDb,
    wasmModule,
    reset() {
      loadWasmModule.mockReset().mockResolvedValue(wasmModule);
      installWasmTelemetry.mockReset().mockImplementation(() => {
        const dispose = vi.fn();
        telemetryDisposers.push(dispose);
        return dispose;
      });
      openPageStore.mockReset().mockImplementation(async () => {
        const replicaNode = new Uint8Array(16);
        // IndexedDbPageStore deliberately returns a defensive copy: production
        // callers must not be able to mutate its persisted replica identity.
        // Keep this canonical byte string independently so the boundary tests
        // below cannot pass merely because mocks share one object reference.
        replicaNode.fill(pageStores.length + 3);
        const pageStore = {
          close: vi.fn(),
          claimBrowserWorkerEpoch: vi.fn(async () => undefined),
          retireTreeOwnership: vi.fn(async () => undefined),
          releaseBrowserWorkerEpoch: vi.fn(async () => undefined),
          onInvalidated: vi.fn(() => () => undefined),
          acquireForegroundNodeLease: vi.fn(async () => ({
            leaseId: `lease-${pageStores.length}`,
            node: Uint8Array.from(replicaNode),
            confirmedTxTime: 0n,
          })),
          returnForegroundNodeLease: vi.fn(async () => undefined),
          retireForegroundNodeLease: vi.fn(async () => undefined),
          canonicalReplicaNode: replicaNode,
          get replicaNode() {
            return Uint8Array.from(replicaNode);
          },
        };
        pageStores.push(pageStore);
        return pageStore;
      });
      acquireBrowserPhysicalDatabaseEpoch.mockReset().mockImplementation(async () => ({
        id: `epoch-${pageStores.length}`,
        release: vi.fn(async () => undefined),
      }));
      openBrowser.mockReset().mockImplementation(async () => createBrowserDb());
      openBrowserWithSelfSignedProof.mockReset().mockImplementation(async () => createBrowserDb());
      openBrowserKeyless.mockReset().mockImplementation(async () => createBrowserDb());
      fromDb.mockReset().mockImplementation(() => {
        const subscriber = {
          close: vi.fn(() => true),
          setAuxiliaryTraceEnabled: vi.fn(),
          setOutboundScheduler: vi.fn(),
          clearOutboundScheduler: vi.fn(),
          recvWireFrames: vi.fn(() => []),
          sendWireFrame: vi.fn(),
        };
        const runtime = {
          discard: vi.fn(),
          onAuthFailure: vi.fn(),
          onMutationError: vi.fn(),
          onStorageFailure: vi.fn(),
          onServerTransportError: vi.fn(),
          onRemoteLinkStateChange: vi.fn(),
          remoteLinkState: vi.fn(() => "connected"),
          onUpstreamLinkStatusChange: vi.fn(),
          upstreamLinkStatus: vi.fn(() => ({ state: "connected" })),
          upstreamFailure: vi.fn((): { error: Error; retrying: boolean } | null => null),
          setRemoteLinkHint: vi.fn(),
          onPeerTransportWork: vi.fn(() => () => {}),
          progressPeerTransport: vi.fn(async () => undefined),
          retirePeerTransport: vi.fn(async (transport: Transport) => {
            transport.close();
          }),
          createPeerAuthority: vi.fn(() => ({
            node: new Uint8Array(16).fill(7),
            epoch: 1n,
            features: 2037,
          })),
          acceptPeer: vi.fn(async () => subscriber),
          connect: vi.fn(),
          disconnect: vi.fn(async () => undefined),
          updateAuth: vi.fn(async () => undefined),
          assertCredentialKeepsPrincipal: vi.fn(),
          waitForUpstreamServerConnection: vi.fn(async () => undefined),
          admitSiblingBuild: vi.fn(),
        };
        runtimes.push(runtime);
        return runtime;
      });
      encodeSchema.mockClear();
      openConfig.mockClear();
      telemetryDisposers.length = 0;
      pageStores.length = 0;
      browserDbs.length = 0;
      runtimes.length = 0;
    },
  };
});

vi.mock("../runtime/wasm-loader.js", () => ({
  loadWasmModule: mocks.loadWasmModule,
}));

vi.mock("../runtime/indexeddb-page-store.js", () => ({
  IndexedDbPageStore: { open: mocks.openPageStore },
}));

vi.mock("../runtime/browser-physical-database-epoch.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../runtime/browser-physical-database-epoch.js")>()),
  acquireBrowserPhysicalDatabaseEpoch: mocks.acquireBrowserPhysicalDatabaseEpoch,
}));

vi.mock("../runtime/sync-telemetry.js", () => ({
  installWasmTelemetry: mocks.installWasmTelemetry,
  normalizeOtlpEndpoint: (url: string, signal: "traces" | "logs") =>
    `${url.replace(/\/+$/, "").replace(/\/v1\/(?:traces|logs)$/, "")}/v1/${signal}`,
}));

vi.mock("../runtime/native-runtime/native-codec.js", () => ({
  openConfig: mocks.openConfig,
}));

vi.mock("../runtime/native-runtime/native-runtime-adapter.js", () => ({
  NativeRuntimeAdapter: { fromDb: mocks.fromDb },
}));

vi.mock("../runtime/native-runtime/schema-codec.js", () => ({
  encodeSchema: mocks.encodeSchema,
}));

type RuntimeOutcome = Extract<
  BrowserSharedWorkerConnectResponse,
  { type: "runtime-ready" | "runtime-error" | "worker-closing" }
>;

type ForegroundLeaseOutcome = Extract<
  BrowserForegroundNodeLeaseAcquireResponse,
  {
    type:
      | "foreground-node-lease-ready"
      | "foreground-node-lease-busy"
      | "foreground-node-lease-error";
  }
>;

type ForegroundLeaseProbeOutcome = Extract<
  BrowserForegroundNodeLeaseAcquireResponse,
  {
    type: "foreground-node-lease-worker-alive" | "foreground-node-lease-worker-closing";
  }
>;

type ForegroundLeaseCancellation = Extract<
  BrowserForegroundNodeLeaseAcquireResponse,
  { type: "foreground-node-lease-cancelled" }
>;

// A TestPort models the untyped MessagePort boundary used by both follower
// connections and Inspector control connections. Keep the protocol union here
// instead of narrowing control events away: an Inspector control port can emit
// `contexts`, `lifecycle-trace`, and its own `result` acknowledgement.
type TestPortEvent = BrowserFollowerPortEvent | BrowserInspectorControlEvent;
type TestPortRequest =
  | BrowserSharedWorkerConnectRequest
  | BrowserForegroundNodeLeaseProbeRequest
  | BrowserForegroundNodeLeaseAcquireRequest
  | BrowserForegroundNodeLeaseCancelRequest
  | BrowserForegroundNodeLeasePortRequest
  | BrowserFollowerPortRequest
  | BrowserInspectorControlRequest;
type TestPortResponse =
  | BrowserSharedWorkerConnectResponse
  | BrowserFollowerPortEvent
  | BrowserForegroundNodeLeaseAcquireResponse
  | BrowserInspectorControlEvent;

type WorkerGlobal = typeof globalThis & {
  onconnect: ((event: MessageEvent & { ports: MessagePort[] }) => void) | null;
  close?: Mock;
};

class TestPort {
  readonly close = vi.fn();
  readonly start = vi.fn();
  private readonly listeners = new Map<string, Set<(event: MessageEvent) => void>>();
  private readonly outcomes: RuntimeOutcome[] = [];
  private readonly outcomeWaiters: Array<(outcome: RuntimeOutcome) => void> = [];
  private readonly leaseOutcomes: ForegroundLeaseOutcome[] = [];
  private readonly leaseOutcomeWaiters: Array<(outcome: ForegroundLeaseOutcome) => void> = [];
  private readonly leaseProbeOutcomes: ForegroundLeaseProbeOutcome[] = [];
  private readonly leaseProbeOutcomeWaiters: Array<(outcome: ForegroundLeaseProbeOutcome) => void> =
    [];
  private readonly leaseCancellations: ForegroundLeaseCancellation[] = [];
  private readonly leaseCancellationWaiters: Array<(outcome: ForegroundLeaseCancellation) => void> =
    [];
  private readonly events: TestPortEvent[] = [];
  private readonly eventWaiters: Array<{
    predicate: (event: TestPortEvent) => boolean;
    resolve: (event: TestPortEvent) => void;
  }> = [];

  addEventListener(type: string, listener: (event: MessageEvent) => void): void {
    const listeners = this.listeners.get(type) ?? new Set();
    listeners.add(listener);
    this.listeners.set(type, listeners);
  }

  removeEventListener(type: string, listener: (event: MessageEvent) => void): void {
    this.listeners.get(type)?.delete(listener);
  }

  postMessage(message: TestPortResponse): void {
    if (
      message.type === "runtime-ready" ||
      message.type === "runtime-error" ||
      message.type === "worker-closing"
    ) {
      const waiter = this.outcomeWaiters.shift();
      if (waiter) waiter(message);
      else this.outcomes.push(message);
      return;
    }
    // Bootstrap liveness is intentionally not a follower event or a runtime
    // connection outcome; tests only retain the latter two protocol classes.
    if (message.type === "worker-alive" || message.type === "runtime-bootstrap-cancelled") return;
    if (
      message.type === "foreground-node-lease-worker-alive" ||
      message.type === "foreground-node-lease-worker-closing"
    ) {
      const waiter = this.leaseProbeOutcomeWaiters.shift();
      if (waiter) waiter(message);
      else this.leaseProbeOutcomes.push(message);
      return;
    }
    if (
      message.type === "foreground-node-lease-ready" ||
      message.type === "foreground-node-lease-busy" ||
      message.type === "foreground-node-lease-error"
    ) {
      const waiter = this.leaseOutcomeWaiters.shift();
      if (waiter) waiter(message);
      else this.leaseOutcomes.push(message);
      return;
    }
    if (message.type === "foreground-node-lease-cancelled") {
      const waiter = this.leaseCancellationWaiters.shift();
      if (waiter) waiter(message);
      else this.leaseCancellations.push(message);
      return;
    }
    if (message.type === "foreground-node-lease-test-allocated") {
      throw new Error(`Unexpected lease bootstrap response: ${message.type}`);
    }
    // Test ports never connect with `attachWhenAsked`; those tests use
    // `connectRuntimeChannel` instead.
    if (message.type === "runtime-prepared") {
      throw new Error(`Unexpected runtime bootstrap response: ${message.type}`);
    }
    const waiterIndex = this.eventWaiters.findIndex(({ predicate }) => predicate(message));
    if (waiterIndex >= 0) {
      this.eventWaiters.splice(waiterIndex, 1)[0]!.resolve(message);
    } else this.events.push(message);
  }

  emitMessage(message: TestPortRequest): void {
    for (const listener of this.listeners.get("message") ?? []) {
      listener({ data: message } as MessageEvent);
    }
  }

  waitForOutcome(): Promise<RuntimeOutcome> {
    const outcome = this.outcomes.shift();
    if (outcome) return Promise.resolve(outcome);
    const waiter = deferred<RuntimeOutcome>();
    this.outcomeWaiters.push(waiter.resolve);
    return waiter.promise;
  }

  waitForLeaseOutcome(): Promise<ForegroundLeaseOutcome> {
    const outcome = this.leaseOutcomes.shift();
    if (outcome) return Promise.resolve(outcome);
    const waiter = deferred<ForegroundLeaseOutcome>();
    this.leaseOutcomeWaiters.push(waiter.resolve);
    return waiter.promise;
  }

  waitForLeaseProbeOutcome(): Promise<ForegroundLeaseProbeOutcome> {
    const outcome = this.leaseProbeOutcomes.shift();
    if (outcome) return Promise.resolve(outcome);
    const waiter = deferred<ForegroundLeaseProbeOutcome>();
    this.leaseProbeOutcomeWaiters.push(waiter.resolve);
    return waiter.promise;
  }

  waitForLeaseCancellation(): Promise<ForegroundLeaseCancellation> {
    const outcome = this.leaseCancellations.shift();
    if (outcome) return Promise.resolve(outcome);
    const waiter = deferred<ForegroundLeaseCancellation>();
    this.leaseCancellationWaiters.push(waiter.resolve);
    return waiter.promise;
  }

  leaseCancellationCount(): number {
    return this.leaseCancellations.length;
  }

  hasLeaseProbeOutcome(): boolean {
    return this.leaseProbeOutcomes.length > 0;
  }

  waitForEvent(predicate: (event: TestPortEvent) => boolean): Promise<TestPortEvent> {
    const index = this.events.findIndex(predicate);
    if (index >= 0) return Promise.resolve(this.events.splice(index, 1)[0]!);
    const waiter = deferred<TestPortEvent>();
    this.eventWaiters.push({ predicate, resolve: waiter.resolve });
    return waiter.promise;
  }

  hasEvent(predicate: (event: TestPortEvent) => boolean): boolean {
    return this.events.some(predicate);
  }

  takeEvent(predicate: (event: TestPortEvent) => boolean): TestPortEvent | undefined {
    const index = this.events.findIndex(predicate);
    return index >= 0 ? this.events.splice(index, 1)[0] : undefined;
  }

  discardEvents(predicate: (event: TestPortEvent) => boolean): void {
    const kept = this.events.filter((event) => !predicate(event));
    this.events.splice(0, this.events.length, ...kept);
  }
}

class InspectorControlTestPort {
  readonly close = vi.fn();
  readonly start = vi.fn();
  readonly messages: BrowserInspectorControlEvent[] = [];
  private readonly listeners = new Set<(event: MessageEvent) => void>();

  addEventListener(type: string, listener: (event: MessageEvent) => void): void {
    if (type === "message") this.listeners.add(listener);
  }

  removeEventListener(type: string, listener: (event: MessageEvent) => void): void {
    if (type === "message") this.listeners.delete(listener);
  }

  postMessage(message: BrowserInspectorControlEvent): void {
    this.messages.push(message);
  }

  emitMessage(message: BrowserInspectorControlRequest): void {
    for (const listener of this.listeners) listener({ data: message } as MessageEvent);
  }
}

function deferred<T>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((resolvePromise, rejectPromise) => {
    resolve = resolvePromise;
    reject = rejectPromise;
  });
  return { promise, resolve, reject };
}

async function bounded<T>(promise: Promise<T>): Promise<T> {
  // This is only a failure deadline, never a delay used to infer scheduling.
  const timeout = deferred<never>();
  const timer = setTimeout(
    () => timeout.reject(new Error("Worker operation did not settle")),
    1000,
  );
  try {
    return await Promise.race([promise, timeout.promise]);
  } finally {
    clearTimeout(timer);
  }
}

function createAdmissionTransport(initialFrames: Uint8Array[] = []) {
  let closed = false;
  let claims: Record<string, unknown> = {};
  const outgoing = [...initialFrames];
  return {
    get closed() {
      return closed;
    },
    close() {
      closed = true;
      return true;
    },
    tick() {
      return 0;
    },
    recvWireFrames() {
      return outgoing.splice(0);
    },
    sendWireFrame(frame: Uint8Array) {
      outgoing.push(new TextEncoder().encode(JSON.stringify({ claims, frame: Array.from(frame) })));
    },
    async updateAuthenticatedClaims(nextClaims: Record<string, unknown>) {
      claims = nextClaims;
    },
  } satisfies Transport & { readonly closed: boolean };
}

async function followerResult(
  port: TestPort,
  message: BrowserFollowerPortRequest & { id: number },
): Promise<Extract<TestPortEvent, { type: "result" }>> {
  const response = port.waitForEvent((event) => event.type === "result" && event.id === message.id);
  port.emitMessage(message);
  return (await bounded(response)) as Extract<TestPortEvent, { type: "result" }>;
}

async function subscriberResponses(port: TestPort): Promise<unknown[]> {
  const event = await bounded(port.waitForEvent((event) => event.type === "frames"));
  if (event.type !== "frames") throw new Error("Expected subscriber frames");
  return event.frames.map((frame) => JSON.parse(new TextDecoder().decode(frame)));
}

/** Tabs present a credential upstream; only a retained account's tab opens without one. */
const TAB_AUTH = '{"jwt_token":"tab-token"}';

function options(dbName: string): BrowserWorkerInitOptions {
  return {
    schema: {},
    dbName,
    author: new Uint8Array([2]),
    initialSyncFlushEvery: 1,
    appId: "worker-initialization-test",
    storageOwner: "worker-initialization-test-owner",
    authSessionKey: "session",
    authJson: TAB_AUTH,
    sessionClaims: {},
  };
}

function connectLease(request: BrowserForegroundNodeLeaseAcquireRequest): {
  outcome: Promise<ForegroundLeaseOutcome>;
  port: TestPort;
} {
  const port = new TestPort();
  const onconnect = (globalThis as WorkerGlobal).onconnect;
  if (!onconnect) throw new Error("broker worker did not install its connect handler");
  onconnect({ ports: [port as unknown as MessagePort] } as MessageEvent & {
    ports: MessagePort[];
  });
  const outcome = port.waitForLeaseOutcome();
  port.emitMessage(request);
  return { outcome, port };
}

function connectLeaseProbe(): { port: TestPort } {
  const port = new TestPort();
  const onconnect = (globalThis as WorkerGlobal).onconnect;
  if (!onconnect) throw new Error("broker worker did not install its connect handler");
  onconnect({ ports: [port as unknown as MessagePort] } as MessageEvent & {
    ports: MessagePort[];
  });
  return { port };
}

function enabledTelemetryOptions(dbName: string): BrowserWorkerInitOptions {
  return {
    ...options(dbName),
    telemetryCollectorUrl: "http://localhost:4318",
  };
}

async function connect(
  initOptions: BrowserWorkerInitOptions,
  tabId: string,
  fingerprint = "shared-fingerprint",
): Promise<{ outcome: RuntimeOutcome; port: TestPort }> {
  const port = new TestPort();
  const outcome = port.waitForOutcome();
  const onconnect = (globalThis as WorkerGlobal).onconnect;
  if (!onconnect) throw new Error("broker worker did not install its connect handler");
  onconnect({ ports: [port as unknown as MessagePort] } as MessageEvent & {
    ports: MessagePort[];
  });
  port.emitMessage({
    type: "connect-runtime",
    tabId,
    fingerprint,
    options: initOptions,
  });
  return { outcome: await outcome, port };
}

function connectRuntimeChannel(
  initOptions: BrowserWorkerInitOptions,
  tabId: string,
  request: Pick<BrowserSharedWorkerConnectRequest, "attachWhenAsked" | "fingerprint"> = {
    fingerprint: "shared-fingerprint",
  },
) {
  const channel = new MessageChannel();
  const messages: Array<BrowserSharedWorkerConnectResponse | BrowserFollowerPortEvent> = [];
  const waiters = new Set<() => void>();
  channel.port1.addEventListener("message", (event) => {
    // Every port's first messages, which have a test of their own.
    if (event.data.type === "worker-connected" || event.data.type === "worker-lock") return;
    messages.push(event.data);
    for (const notify of waiters) notify();
  });
  channel.port1.start();
  const onconnect = (globalThis as WorkerGlobal).onconnect;
  if (!onconnect) throw new Error("broker worker did not install its connect handler");
  onconnect({ ports: [channel.port2] } as MessageEvent & { ports: MessagePort[] });
  channel.port1.postMessage({
    type: "connect-runtime",
    tabId,
    options: initOptions,
    ...request,
  } satisfies BrowserSharedWorkerConnectRequest);
  return {
    port: channel.port1,
    messages,
    async waitFor(type: string, id?: number) {
      const matches = () =>
        messages.find(
          (message) =>
            message.type === type && (id === undefined || ("id" in message && message.id === id)),
        );
      const existing = matches();
      if (existing) return existing;
      const response = deferred<BrowserSharedWorkerConnectResponse | BrowserFollowerPortEvent>();
      const notify = () => {
        const message = matches();
        if (message) response.resolve(message);
      };
      waiters.add(notify);
      try {
        return await bounded(response.promise);
      } finally {
        waiters.delete(notify);
      }
    },
    dispose() {
      channel.port1.close();
      channel.port2.close();
    },
  };
}

function authFailureFate(reason: string | null) {
  return (event: TestPortEvent) => event.type === "link-fate" && event.fate.authFailure === reason;
}

async function initializeFollower(port: TestPort, id: number): Promise<void> {
  const result = port.waitForEvent((event) => event.type === "result" && event.id === id);
  port.emitMessage({ type: "init", id, sessionClaims: {} });
  await result;
}

async function openInspector(port: TestPort, id: number): Promise<MessagePort> {
  const channel = new MessageChannel();
  const result = port.waitForEvent((event) => event.type === "result" && event.id === id);
  port.emitMessage({ type: "open-inspector-control", id, port: channel.port2 });
  await result;
  channel.port1.start();
  return channel.port1;
}

async function readLifecycle(
  port: MessagePort,
  id: number,
): Promise<Extract<BrowserInspectorControlEvent, { type: "lifecycle-trace" }>["entries"]> {
  return new Promise((resolve) => {
    const onMessage = (event: MessageEvent<BrowserInspectorControlEvent>) => {
      if (event.data.type !== "lifecycle-trace" || event.data.id !== id) return;
      port.removeEventListener("message", onMessage);
      resolve(event.data.entries);
    };
    port.addEventListener("message", onMessage);
    port.postMessage({ type: "lifecycle-trace", id } satisfies BrowserInspectorControlRequest);
  });
}

async function terminateInspector(
  port: MessagePort,
  id: number,
): Promise<Extract<BrowserInspectorControlEvent, { type: "result" }>> {
  return new Promise((resolve, reject) => {
    const onMessage = (event: MessageEvent<BrowserInspectorControlEvent>) => {
      if (event.data.type !== "result" || event.data.id !== id) return;
      port.removeEventListener("message", onMessage);
      if (event.data.error) reject(deserializeBrowserRelayError(event.data.error));
      else resolve(event.data);
    };
    port.addEventListener("message", onMessage);
    port.postMessage({ type: "terminate-worker", id } satisfies BrowserInspectorControlRequest);
  });
}

async function inspectorResult(
  port: MessagePort,
  id: number,
): Promise<Extract<BrowserInspectorControlEvent, { type: "result" }>> {
  return new Promise((resolve) => {
    const onMessage = (event: MessageEvent<BrowserInspectorControlEvent>) => {
      if (event.data.type !== "result" || event.data.id !== id) return;
      port.removeEventListener("message", onMessage);
      resolve(event.data);
    };
    port.addEventListener("message", onMessage);
    port.postMessage({ type: "terminate-worker", id } satisfies BrowserInspectorControlRequest);
  });
}

describe("broker worker context initialization", () => {
  beforeEach(async () => {
    mocks.reset();
    (globalThis as WorkerGlobal).close = vi.fn();
    vi.resetModules();
    // The worker owns process-global state, so each case must evaluate a fresh module instance.
    await import("./jazz-broker-worker.js");
  });

  it("greets each port it gets, once and before anything else, and names a lock it holds", async () => {
    for (const attemptId of ["first", "second"]) {
      const channel = new MessageChannel();
      const messages: { type: string; name?: string }[] = [];
      channel.port1.addEventListener("message", (event) => messages.push(event.data));
      channel.port1.start();
      (globalThis as WorkerGlobal).onconnect!({ ports: [channel.port2] } as MessageEvent & {
        ports: MessagePort[];
      });
      channel.port1.postMessage({ type: "probe-foreground-node-lease-worker", attemptId });
      await vi.waitFor(() => expect(messages).toHaveLength(3));
      expect(messages[0]).toEqual({ type: "worker-connected" });
      expect(messages).toContainEqual({ type: "foreground-node-lease-worker-alive", attemptId });
      const lock = messages.find((message) => message.type === "worker-lock")!.name;
      expect((await navigator.locks.query()).held!.map((held) => held.name)).toContain(lock);
      channel.port1.postMessage({ type: "cancel-foreground-node-lease" });
      channel.port1.close();
    }
  });

  it.each(["wait-server", "flush-pending-writes"] as const)(
    "answers real MessageChannel probes while %s is held",
    async (operation) => {
      const channel = new MessageChannel();
      const receive = (predicate: (event: TestPortResponse) => boolean) =>
        bounded(
          new Promise<TestPortResponse>((resolve) => {
            const listener = (event: MessageEvent<TestPortResponse>) => {
              if (!predicate(event.data)) return;
              channel.port1.removeEventListener("message", listener);
              resolve(event.data);
            };
            channel.port1.addEventListener("message", listener);
          }),
        );
      const send = (message: TestPortRequest) => channel.port1.postMessage(message);
      channel.port1.start();
      const held = deferred<void>();
      const entered = deferred<void>();
      try {
        (globalThis as WorkerGlobal).onconnect!({
          ports: [channel.port2],
        } as MessageEvent & { ports: MessagePort[] });
        const ready = receive((event) => event.type === "runtime-ready");
        send({
          type: "connect-runtime",
          tabId: "real-channel",
          fingerprint: "real-channel",
          options: { ...options(`held-${operation}`), serverUrl: "ws://server.test" },
        });
        await ready;
        const initialized = receive((event) => event.type === "result" && event.id === 1);
        send({ type: "init", id: 1, sessionClaims: {} });
        await initialized;
        const runtime = mocks.runtimes[0]!;
        const wait = vi.fn(() => {
          entered.resolve();
          return held.promise;
        });
        if (operation === "wait-server") runtime.waitForUpstreamServerConnection = wait;
        else runtime.waitForPendingWrites = wait;
        let completed = false;
        const result = receive((event) => event.type === "result" && event.id === 2).then(
          (event) => {
            completed = true;
            return event;
          },
        );
        send({ type: operation, id: 2 });
        await bounded(entered.promise);
        for (let nonce = 1; nonce <= 3; nonce++) {
          const pong = receive((event) => event.type === "runtime-pong" && event.nonce === nonce);
          send({ type: "runtime-probe", connectionId: "held-rpc", nonce });
          expect(await pong).toEqual({ type: "runtime-pong", connectionId: "held-rpc", nonce });
          expect(completed).toBe(false);
        }
        held.resolve();
        expect(await result).toEqual({ type: "result", id: 2 });
        const closed = receive((event) => event.type === "result" && event.id === 3);
        send({ type: "close", id: 3 });
        await closed;
      } finally {
        held.resolve();
        channel.port1.close();
        channel.port2.close();
      }
    },
  );

  it("retires admission completed after close without publishing frames or an init result", async () => {
    const initOptions = { ...options("close-pending-admission"), serverUrl: "ws://server.test" };
    const first = await bounded(connect(initOptions, "first"));
    const survivor = await bounded(connect(initOptions, "survivor"));
    const runtime = mocks.runtimes[0]!;
    const subscriber = createAdmissionTransport([Uint8Array.of(9)]);
    const admission = deferred<Transport>();
    const entered = deferred<void>();
    runtime.acceptPeer.mockImplementationOnce(() => {
      entered.resolve();
      return admission.promise;
    });
    try {
      first.port.emitMessage({ type: "init", id: 1, sessionClaims: {} });
      await bounded(entered.promise);
      expect(await followerResult(first.port, { type: "close", id: 2 })).not.toHaveProperty(
        "error",
      );
      admission.resolve(subscriber);
      // A following transition proves that admission and retirement have drained.
      expect(await followerResult(survivor.port, { type: "disconnect", id: 3 })).not.toHaveProperty(
        "error",
      );
      expect(subscriber.closed).toBe(true);
      expect(
        first.port.hasEvent(
          (event) =>
            event.type === "frames" ||
            event.type === "transport-state" ||
            (event.type === "result" && event.id === 1),
        ),
      ).toBe(false);
      expect(runtime.connect).not.toHaveBeenCalled();
    } finally {
      admission.resolve(subscriber);
      first.port.emitMessage({ type: "close" });
      survivor.port.emitMessage({ type: "close" });
    }
  });

  it("retires a replaced peer's pending admission without attaching to either port", async () => {
    const initOptions = options("replacement-pending-admission");
    const first = await bounded(connect(initOptions, "same-tab"));
    const control = new TestPort();
    const replacement = new TestPort();
    const runtime = mocks.runtimes[0]!;
    const subscriber = createAdmissionTransport([Uint8Array.of(9)]);
    const admission = deferred<Transport>();
    const entered = deferred<void>();
    runtime.acceptPeer.mockImplementationOnce(() => {
      entered.resolve();
      return admission.promise;
    });
    try {
      await followerResult(first.port, {
        type: "open-inspector-control",
        id: 1,
        port: control as unknown as MessagePort,
      });
      first.port.emitMessage({ type: "init", id: 2, sessionClaims: {} });
      await bounded(entered.promise);
      const attached = control.waitForEvent((event) => event.type === "result" && event.id === 3);
      control.emitMessage({
        type: "attach-context",
        id: 3,
        contextKey: initOptions.dbName,
        tabId: "same-tab",
        port: replacement as unknown as MessagePort,
      });
      await bounded(attached);
      admission.resolve(subscriber);
      await followerResult(replacement, { type: "disconnect", id: 4 });
      expect(subscriber.closed).toBe(true);
      for (const port of [first.port, replacement]) {
        expect(
          port.hasEvent(
            (event) => event.type === "frames" || (event.type === "result" && event.id === 2),
          ),
        ).toBe(false);
      }
      expect(
        await followerResult(replacement, {
          type: "init",
          id: 5,
          sessionClaims: {},
          inspectorBinding: {
            appId: initOptions.appId,
            physicalDbName: initOptions.dbName,
            authSessionKey: initOptions.authSessionKey,
            storageOwner: initOptions.storageOwner,
          },
        }),
      ).not.toHaveProperty("error");
    } finally {
      admission.resolve(subscriber);
      first.port.emitMessage({ type: "close" });
      replacement.emitMessage({ type: "close" });
      control.emitMessage({ type: "close" });
    }
  });

  it("revokes pending admission publication synchronously on storage invalidation", async () => {
    const first = await bounded(connect(options("invalidated-pending-admission"), "first"));
    const runtime = mocks.runtimes[0]!;
    const subscriber = createAdmissionTransport([Uint8Array.of(9)]);
    const admission = deferred<Transport>();
    const entered = deferred<void>();
    const retired = deferred<void>();
    const portClosed = deferred<void>();
    let invalidated = false;
    first.port.close.mockImplementation(() => portClosed.resolve());
    runtime.acceptPeer.mockImplementationOnce(() => {
      entered.resolve();
      return admission.promise;
    });
    runtime.retirePeerTransport.mockImplementationOnce(async (transport: Transport) => {
      transport.close();
      retired.resolve();
    });
    try {
      first.port.emitMessage({ type: "init", id: 1, sessionClaims: {} });
      await bounded(entered.promise);
      // Model IndexedDbPageStore invalidating all registered owners in one task.
      for (const [invalidate] of mocks.pageStores[0]!.onInvalidated.mock.calls) invalidate();
      invalidated = true;
      admission.resolve(subscriber);
      await bounded(retired.promise);
      expect(subscriber.closed).toBe(true);
      expect(
        first.port.hasEvent(
          (event) => event.type === "frames" || (event.type === "result" && event.id === 1),
        ),
      ).toBe(false);
    } finally {
      admission.resolve(subscriber);
      // Observe the real invalidation close rather than guessing its timer delay.
      if (invalidated) await bounded(portClosed.promise);
      first.port.emitMessage({ type: "close" });
    }
  });

  it("rejects a second init queued during admission and preserves pending frame order", async () => {
    const first = await bounded(connect(options("duplicate-pending-admission"), "first"));
    const runtime = mocks.runtimes[0]!;
    const subscriber = createAdmissionTransport();
    const admission = deferred<Transport>();
    const entered = deferred<void>();
    runtime.acceptPeer.mockImplementationOnce(() => {
      entered.resolve();
      return admission.promise;
    });
    try {
      const initialised = followerResult(first.port, { type: "init", id: 1, sessionClaims: {} });
      await bounded(entered.promise);
      const duplicate = followerResult(first.port, { type: "init", id: 2, sessionClaims: {} });
      first.port.emitMessage({ type: "frames", frames: [Uint8Array.of(1)] });
      first.port.emitMessage({ type: "frames", frames: [Uint8Array.of(2)] });
      admission.resolve(subscriber);
      expect(await initialised).not.toHaveProperty("error");
      expect(await duplicate).toHaveProperty("error");
      expect(await subscriberResponses(first.port)).toEqual([
        { claims: {}, frame: [1] },
        { claims: {}, frame: [2] },
      ]);
      first.port.emitMessage({ type: "frames", frames: [Uint8Array.of(3)] });
      expect(await subscriberResponses(first.port)).toEqual([{ claims: {}, frame: [3] }]);
    } finally {
      admission.resolve(subscriber);
      first.port.emitMessage({ type: "close" });
    }
  });

  it("rebinds a newly admitted subscriber when auth refresh arrives during its admission", async () => {
    const initOptions = { ...options("rebind-pending-admission"), serverUrl: "ws://server.test" };
    const owner = await bounded(connect(initOptions, "owner"));
    const joining = await bounded(connect(initOptions, "joining"));
    const runtime = mocks.runtimes[0]!;
    const subscriber = createAdmissionTransport();
    const admission = deferred<Transport>();
    const entered = deferred<void>();
    try {
      await followerResult(owner.port, { type: "init", id: 1, sessionClaims: {} });
      runtime.acceptPeer.mockImplementationOnce(() => {
        entered.resolve();
        return admission.promise;
      });
      const initialised = followerResult(joining.port, { type: "init", id: 2, sessionClaims: {} });
      await bounded(entered.promise);
      owner.port.emitMessage({
        type: "update-auth",
        authJson: "fresh",
        sessionClaims: { role: "writer" },
      });
      // Exhaust this task's microtasks while admission remains held. An auth
      // transition that overtakes init would now have published restoration.
      await bounded(nextTask());
      expect(runtime.updateAuth).not.toHaveBeenCalled();
      const rebound = vi.spyOn(subscriber, "updateAuthenticatedClaims");
      admission.resolve(subscriber);
      expect(await initialised).not.toHaveProperty("error");
      await vi.waitFor(() => expect(rebound).toHaveBeenCalledWith({ role: "writer" }));
      joining.port.emitMessage({ type: "frames", frames: [Uint8Array.of(7)] });
      expect(await subscriberResponses(joining.port)).toEqual([
        { claims: { role: "writer" }, frame: [7] },
      ]);
    } finally {
      admission.resolve(subscriber);
      owner.port.emitMessage({ type: "close" });
      joining.port.emitMessage({ type: "close" });
    }
  });

  it("keeps the transition queue usable after admission rejection", async () => {
    const first = await bounded(connect(options("rejected-pending-admission"), "first"));
    const runtime = mocks.runtimes[0]!;
    const admission = deferred<Transport>();
    const entered = deferred<void>();
    const subscriber = createAdmissionTransport();
    runtime.acceptPeer
      .mockImplementationOnce(() => {
        entered.resolve();
        return admission.promise;
      })
      .mockResolvedValueOnce(subscriber);
    try {
      const rejected = followerResult(first.port, { type: "init", id: 1, sessionClaims: {} });
      await bounded(entered.promise);
      const next = followerResult(first.port, { type: "disconnect", id: 2 });
      admission.reject(new Error("storage unavailable"));
      expect(await rejected).toHaveProperty("error");
      expect(await next).not.toHaveProperty("error");
      expect(
        await followerResult(first.port, { type: "init", id: 3, sessionClaims: {} }),
      ).not.toHaveProperty("error");
      first.port.emitMessage({ type: "frames", frames: [Uint8Array.of(4)] });
      expect(await subscriberResponses(first.port)).toEqual([{ claims: {}, frame: [4] }]);
    } finally {
      admission.resolve(subscriber);
      first.port.emitMessage({ type: "close" });
    }
  });

  it("retires a transport after pump construction fails and permits init retry", async () => {
    const first = await bounded(connect(options("failed-admission-install"), "first"));
    const runtime = mocks.runtimes[0]!;
    const failedSubscriber = createAdmissionTransport([Uint8Array.of(9)]);
    const successor = createAdmissionTransport();
    const retirement = deferred<void>();
    const retiring = deferred<void>();
    runtime.retirePeerTransport.mockImplementationOnce(async (transport: Transport) => {
      retiring.resolve();
      await retirement.promise;
      transport.close();
    });
    runtime.acceptPeer.mockResolvedValueOnce(failedSubscriber).mockResolvedValueOnce(successor);
    runtime.onPeerTransportWork.mockImplementationOnce(() => {
      throw new Error("cannot register transport pump");
    });
    try {
      first.port.emitMessage({ type: "init", id: 1, sessionClaims: {} });
      await bounded(retiring.promise);
      first.port.emitMessage({ type: "init", id: 2, sessionClaims: {} });
      await bounded(nextTask());
      expect(first.port.hasEvent((event) => event.type === "result")).toBe(false);
      retirement.resolve();
      expect(
        await bounded(
          first.port.waitForEvent((event) => event.type === "result" && event.id === 1),
        ),
      ).toHaveProperty("error");
      expect(failedSubscriber.closed).toBe(true);
      expect(first.port.hasEvent((event) => event.type === "frames")).toBe(false);
      expect(
        await bounded(
          first.port.waitForEvent((event) => event.type === "result" && event.id === 2),
        ),
      ).not.toHaveProperty("error");
      first.port.emitMessage({ type: "frames", frames: [Uint8Array.of(5)] });
      expect(await subscriberResponses(first.port)).toEqual([{ claims: {}, frame: [5] }]);
    } finally {
      retirement.resolve();
      first.port.emitMessage({ type: "close" });
    }
  });

  it("marks only control-port attached followers as Inspector peers", async () => {
    const host = await connect(options("inspector-authenticated-root"), "host-tab");
    expect(host.outcome).toEqual({ type: "runtime-ready" });
    await initializeFollower(host.port, 1);

    const control = new TestPort();
    const controlOpened = host.port.waitForEvent(
      (event) => event.type === "result" && event.id === 2,
    );
    host.port.emitMessage({
      type: "open-inspector-control",
      id: 2,
      port: control as unknown as MessagePort,
    });
    await controlOpened;

    const inspectorPeer = new TestPort();
    control.emitMessage({
      type: "attach-context",
      id: 3,
      contextKey: "inspector-authenticated-root",
      tabId: "inspector-tab",
      port: inspectorPeer as unknown as MessagePort,
    });
    const expected = options("inspector-authenticated-root");
    const binding = {
      appId: expected.appId,
      physicalDbName: expected.dbName,
      authSessionKey: expected.authSessionKey,
      storageOwner: expected.storageOwner,
    };
    const cacheRuntime = mocks.runtimes[0]!;
    cacheRuntime.query = vi.fn(async () => [{ id: "cached-row" }]);
    cacheRuntime.createSubscription = vi.fn(() => 71);
    cacheRuntime.executeSubscription = vi.fn();
    cacheRuntime.unsubscribe = vi.fn();
    const beforeInit = inspectorPeer.waitForEvent((event) => "id" in event && event.id === -2);
    inspectorPeer.emitMessage({ type: "inspect-query", id: -2, binding, query: "{}" });
    await expect(beforeInit).resolves.toMatchObject({
      error: expect.objectContaining({
        message: "Inspector cache reads require an active authenticated attachment",
      }),
    });
    expect(cacheRuntime.query).not.toHaveBeenCalled();
    // A genuine inspector port cannot authorize a changed account/author or
    // root. Both preflight and actual init must enforce the worker binding.
    let invalidId = 100;
    for (const field of Object.keys(binding) as (keyof typeof binding)[]) {
      for (const type of ["inspect-binding", "init"] as const) {
        const id = invalidId++;
        const rejected = inspectorPeer.waitForEvent((event) => "id" in event && event.id === id);
        const changed = { ...binding, [field]: binding[field] + "-other" };
        inspectorPeer.emitMessage(
          type === "init"
            ? { type, id, sessionClaims: {}, inspectorBinding: changed }
            : { type, id, binding: changed },
        );
        await expect(rejected).resolves.toMatchObject({
          error: expect.objectContaining({
            message: "Inspector attachment does not match the worker account and storage scope",
          }),
        });
      }
    }
    const checked = inspectorPeer.waitForEvent(
      (event) => event.type === "inspector-binding" && event.id === 99,
    );
    inspectorPeer.emitMessage({ type: "inspect-binding", id: 99, binding });
    await expect(checked).resolves.toMatchObject({ binding });
    // The overlay's lease uses this same worker; its lease-only port cannot
    // escape to a different root or durable owner.
    for (const field of ["dbName", "storageOwner", "connect-runtime"] as const) {
      const leasePort = new TestPort();
      const id = invalidId++;
      const leaseAttached = inspectorPeer.waitForEvent(
        (event) => event.type === "inspector-binding" && event.id === id,
      );
      inspectorPeer.emitMessage({
        type: "inspect-binding",
        id,
        binding,
        leasePort: leasePort as unknown as MessagePort,
      });
      await leaseAttached;
      const rejectedLease = leasePort.waitForLeaseOutcome();
      leasePort.emitMessage(
        field === "connect-runtime"
          ? {
              type: "connect-runtime" as const,
              tabId: "forbidden",
              fingerprint: "forbidden",
              options: expected,
            }
          : {
              type: "acquire-foreground-node-lease" as const,
              dbName: expected.dbName,
              storageOwner: expected.storageOwner,
              [field]: expected[field] + "-other",
            },
      );
      await expect(rejectedLease).resolves.toMatchObject({
        type: "foreground-node-lease-error",
        error: expect.objectContaining({
          message: "Inspector lease cannot select another storage scope",
        }),
      });
    }

    const receipt = inspectorPeer.waitForEvent(
      (event) => event.type === "result" && event.id === 4,
    );
    inspectorPeer.emitMessage({
      type: "init",
      id: 4,
      sessionClaims: {},
      inspectorBinding: binding,
    });
    await expect(receipt).resolves.toMatchObject({
      inspectorAttachmentPhysicalDbName: "inspector-authenticated-root",
    });

    const cached = inspectorPeer.waitForEvent((event) => "id" in event && event.id === -3);
    inspectorPeer.emitMessage({
      type: "inspect-query",
      id: -3,
      binding,
      query: "{}",
      options: "{}",
    });
    await expect(cached).resolves.toMatchObject({
      type: "inspector-query-result",
      value: [{ id: "cached-row" }],
    });
    expect(cacheRuntime.query).toHaveBeenCalledWith("{}", undefined, "local-only", "{}");
    inspectorPeer.emitMessage({ type: "inspect-subscribe", id: -4, binding, query: "{}" });
    await nextTask();
    expect(cacheRuntime.executeSubscription).toHaveBeenCalledWith(71, expect.any(Function));
    inspectorPeer.emitMessage({ type: "inspect-unsubscribe", id: -4, binding });
    await nextTask();
    expect(cacheRuntime.unsubscribe).toHaveBeenCalledWith(71);
    cacheRuntime.beginTransaction = vi.fn();
    cacheRuntime.update = vi.fn();
    cacheRuntime.commitTransaction = vi.fn(() => "inspector-write");
    cacheRuntime.waitForTransaction = vi.fn(async () => {});
    const committed = inspectorPeer.waitForEvent((event) => "id" in event && event.id === -6);
    inspectorPeer.emitMessage({
      type: "inspect-commit",
      id: -6,
      binding,
      edits: [
        {
          operation: "update",
          table: "todos",
          rowId: "cached-row",
          values: { done: { type: "Boolean", value: true } },
        },
      ],
    });
    await expect(committed).resolves.toMatchObject({
      type: "inspector-query-result",
      value: "inspector-write",
    });
    const nativeTransaction = cacheRuntime.beginTransaction.mock.calls[0]![1];
    expect(cacheRuntime.beginTransaction).toHaveBeenCalledWith("mergeable", nativeTransaction);
    expect(cacheRuntime.update).toHaveBeenCalledWith(
      "todos",
      "cached-row",
      { done: { type: "Boolean", value: true } },
      JSON.stringify({ transaction_id: nativeTransaction }),
    );
    expect(cacheRuntime.commitTransaction).toHaveBeenCalledWith(nativeTransaction);
    const waited = inspectorPeer.waitForEvent((event) => "id" in event && event.id === -7);
    inspectorPeer.emitMessage({
      type: "inspect-wait",
      id: -7,
      binding,
      txId: "inspector-write",
      tier: "local",
    });
    await expect(waited).resolves.toMatchObject({ type: "inspector-query-result", value: null });
    expect(cacheRuntime.waitForTransaction).toHaveBeenCalledWith("inspector-write", "local");
    cacheRuntime.waitForTransaction.mockClear();
    const foreignWrite = inspectorPeer.waitForEvent((event) => "id" in event && event.id === -8);
    inspectorPeer.emitMessage({
      type: "inspect-wait",
      id: -8,
      binding,
      txId: "another-tab-write",
      tier: "local",
    });
    await expect(foreignWrite).resolves.toMatchObject({
      error: expect.objectContaining({ message: "Unknown Inspector write" }),
    });
    expect(cacheRuntime.waitForTransaction).not.toHaveBeenCalled();

    // A regular worker connection has the same storage coordinate but cannot
    // gain the receipt merely by knowing it.
    const ordinary = await connect(options("inspector-authenticated-root"), "ordinary-tab");
    await expect(ordinary.outcome).toEqual({ type: "runtime-ready" });
    const ordinaryReceipt = ordinary.port.waitForEvent(
      (event) => event.type === "result" && event.id === 5,
    );
    ordinary.port.emitMessage({ type: "init", id: 5, sessionClaims: {} });
    await expect(ordinaryReceipt).resolves.not.toHaveProperty("inspectorAttachmentPhysicalDbName");

    cacheRuntime.query.mockClear();
    const ordinaryCache = ordinary.port.waitForEvent((event) => "id" in event && event.id === -5);
    ordinary.port.emitMessage({ type: "inspect-query", id: -5, binding, query: "{}" });
    await expect(ordinaryCache).resolves.toMatchObject({
      error: expect.objectContaining({
        message: "Inspector attachment does not match the worker account and storage scope",
      }),
    });
    expect(cacheRuntime.query).not.toHaveBeenCalled();
    cacheRuntime.beginTransaction.mockClear();
    const ordinaryWrite = ordinary.port.waitForEvent((event) => "id" in event && event.id === -9);
    ordinary.port.emitMessage({ type: "inspect-commit", id: -9, binding, edits: [] });
    await expect(ordinaryWrite).resolves.toMatchObject({
      error: expect.objectContaining({
        message: "Inspector attachment does not match the worker account and storage scope",
      }),
    });
    expect(cacheRuntime.beginTransaction).not.toHaveBeenCalled();

    // A control port remains bound to the session that opened it. Selecting a
    // context from a later/different auth session cannot reuse its authority.
    const other = await connect(
      { ...options("inspector-other-session"), authSessionKey: "other-session" },
      "other-session-tab",
    );
    await initializeFollower(other.port, 6);
    const staleAttach = control.waitForEvent((event) => event.type === "result" && event.id === 7);
    control.emitMessage({
      type: "attach-context",
      id: 7,
      contextKey: "inspector-other-session",
      tabId: "stale-inspector-tab",
      port: new TestPort() as unknown as MessagePort,
    });
    await expect(staleAttach).resolves.toMatchObject({
      error: expect.objectContaining({ message: "Inspector context is no longer available" }),
    });

    vi.useFakeTimers();
    try {
      const abandoned = new TestPort();
      const expiryPreflight = inspectorPeer.waitForEvent(
        (event) => event.type === "inspector-binding" && event.id === 198,
      );
      inspectorPeer.emitMessage({
        type: "inspect-binding",
        id: 198,
        binding,
        leasePort: abandoned as unknown as MessagePort,
      });
      await expiryPreflight;
      await vi.advanceTimersByTimeAsync(29_999);
      expect(abandoned.close).not.toHaveBeenCalled();
      await vi.advanceTimersByTimeAsync(1);
      expect(abandoned.close).toHaveBeenCalledOnce();
    } finally {
      vi.useRealTimers();
    }

    const allocatingLease = new TestPort();
    const allocationPreflight = inspectorPeer.waitForEvent(
      (event) => event.type === "inspector-binding" && event.id === 199,
    );
    inspectorPeer.emitMessage({
      type: "inspect-binding",
      id: 199,
      binding,
      leasePort: allocatingLease as unknown as MessagePort,
    });
    await allocationPreflight;
    const allocation = deferred<{ leaseId: string; node: Uint8Array; confirmedTxTime: bigint }>();
    const pageStore = mocks.pageStores[0]!;
    pageStore.acquireForegroundNodeLease.mockImplementationOnce(() => allocation.promise);
    allocatingLease.emitMessage({
      type: "acquire-foreground-node-lease",
      dbName: expected.dbName,
      storageOwner: expected.storageOwner,
    });
    await vi.waitFor(() => expect(pageStore.acquireForegroundNodeLease).toHaveBeenCalledOnce());

    const unclaimedLease = new TestPort();
    const preflight = inspectorPeer.waitForEvent(
      (event) => event.type === "inspector-binding" && event.id === 200,
    );
    inspectorPeer.emitMessage({
      type: "inspect-binding",
      id: 200,
      binding,
      leasePort: unclaimedLease as unknown as MessagePort,
    });
    await preflight;
    expect(unclaimedLease.close).not.toHaveBeenCalled();
    const closed = inspectorPeer.waitForEvent(
      (event) => event.type === "result" && event.id === 201,
    );
    inspectorPeer.emitMessage({ type: "close", id: 201 });
    await closed;
    expect(unclaimedLease.close).toHaveBeenCalledOnce();
    const cancelled = allocatingLease.waitForLeaseCancellation();
    allocation.resolve({
      leaseId: "abandoned-inspector",
      node: new Uint8Array(16),
      confirmedTxTime: 0n,
    });
    await expect(cancelled).resolves.toMatchObject({ type: "foreground-node-lease-cancelled" });
    expect(pageStore.retireForegroundNodeLease).toHaveBeenCalledWith("abandoned-inspector");
    expect(allocatingLease.close).toHaveBeenCalledOnce();
  });

  it("serializes direct inspector-control failures as bounded relay errors", async () => {
    const first = await connect(options("inspector-relay-error"), "first-tab");
    await initializeFollower(first.port, 1);
    const inspector = await openInspector(first.port, 2);
    try {
      const result = await inspectorResult(inspector, 3);
      expect(result.error).toEqual(
        expect.objectContaining({
          name: "Error",
          message: "Worker still has live runtime contexts",
        }),
      );
      expect(typeof result.error).toBe("object");
      expect(deserializeBrowserRelayError(result.error as BrowserRelayError)).toMatchObject({
        message: "Worker still has live runtime contexts",
      });
    } finally {
      inspector.close();
      first.port.emitMessage({ type: "close", id: 4, releaseContext: true });
    }
  });

  it("recovers a rejected process-wide WASM load and retains the successful replacement", async () => {
    const failedLoad = deferred<typeof mocks.wasmModule>();
    const successfulLoad = deferred<typeof mocks.wasmModule>();
    mocks.loadWasmModule
      .mockReturnValueOnce(failedLoad.promise)
      .mockReturnValueOnce(successfulLoad.promise);

    const failedConnection = connect(options("failed-wasm"), "failed-tab");
    const successfulConnection = connect(options("successful-wasm"), "successful-tab");
    failedLoad.reject(new Error("WASM load failed"));

    const failed = await failedConnection;
    expect(failed.outcome).toMatchObject({
      type: "runtime-error",
      error: { name: "Error", message: "WASM load failed", stack: expect.any(String) },
    });
    expect(failed.port.close).toHaveBeenCalledOnce();
    await vi.waitFor(() => expect(mocks.loadWasmModule).toHaveBeenCalledTimes(2));

    successfulLoad.resolve(mocks.wasmModule);
    expect((await successfulConnection).outcome).toEqual({ type: "runtime-ready" });
    expect((await connect(options("failed-wasm"), "retry-tab")).outcome).toEqual({
      type: "runtime-ready",
    });
    expect(mocks.loadWasmModule).toHaveBeenCalledTimes(2);
  });

  it("opens an encrypted app keyless under its proof's app id, and refuses a proof minted for another app", async () => {
    const keyless = { bindings: "{}", environment: "dev" };
    const proof = (appId: string) => ({
      token: "token",
      appId,
      claimedAuthor: "author",
    });
    const matching = {
      ...options("keyless-matching"),
      keyless,
      selfSignedClientProof: proof("worker-initialization-test"),
    };
    expect((await connect(matching, "matching-tab")).outcome).toEqual({ type: "runtime-ready" });
    expect(mocks.openBrowserKeyless).toHaveBeenCalledOnce();
    expect(mocks.openBrowserKeyless.mock.calls[0]!.slice(4)).toEqual([
      "{}",
      "worker-initialization-test",
      "dev",
      proof("worker-initialization-test"),
    ]);

    const mismatch = {
      ...options("keyless-mismatch"),
      keyless,
      selfSignedClientProof: proof("another-app"),
    };
    expect((await connect(mismatch, "mismatch-tab")).outcome).toMatchObject({
      type: "runtime-error",
      error: {
        message:
          "The encrypted app's id (worker-initialization-test) is not the one its client proof names (another-app)",
      },
    });
    expect(mocks.openBrowserKeyless).toHaveBeenCalledOnce();
    expect(mocks.openBrowserWithSelfSignedProof).not.toHaveBeenCalled();
  });

  it("acknowledges a lease probe before touching its durable root", async () => {
    const attemptId = "probe-before-durable-admission";
    const initOptions = options("probe-before-durable-admission");
    const { port } = connectLeaseProbe();
    const probeOutcome = port.waitForLeaseProbeOutcome();
    port.emitMessage({
      type: "probe-foreground-node-lease-worker",
      attemptId,
    });

    await expect(probeOutcome).resolves.toEqual({
      type: "foreground-node-lease-worker-alive",
      attemptId,
    });
    expect(mocks.openPageStore).not.toHaveBeenCalled();

    const leaseOutcome = port.waitForLeaseOutcome();
    port.emitMessage({
      type: "acquire-foreground-node-lease",
      attemptId,
      dbName: initOptions.dbName,
      storageOwner: initOptions.storageOwner,
    });
    await expect(leaseOutcome).resolves.toEqual(
      expect.objectContaining({ type: "foreground-node-lease-ready" }),
    );
    expect(mocks.openPageStore).toHaveBeenCalledOnce();
  });

  it("retires schema pins while keeping the leased physical owner and fences its final successor", async () => {
    const openedStores = new Set<unknown>();
    mocks.openBrowser.mockImplementation(async (pageStore: unknown) => {
      if (openedStores.has(pageStore)) throw new Error("physical owner already has a tree");
      openedStores.add(pageStore);
      (pageStore as (typeof mocks.pageStores)[number]).retireTreeOwnership.mockImplementation(
        async () => {
          openedStores.delete(pageStore);
        },
      );
      return mocks.createBrowserDb();
    });
    const unrelated = await connect(options("reclamation-unrelated-root"), "unrelated");
    await initializeFollower(unrelated.port, 1);
    const target = options("reclamation-leased-root");
    const lease = connectLease({
      type: "acquire-foreground-node-lease",
      dbName: target.dbName,
      storageOwner: target.storageOwner,
    });
    await lease.outcome;
    const first = await connect(target, "first");
    await initializeFollower(first.port, 1);
    const originalStore = mocks.pageStores[1]!;
    await followerResult(first.port, { type: "close", id: 2, releaseContext: true });
    expect(mocks.runtimes[1]?.discard).toHaveBeenCalledOnce();
    expect(originalStore.close).not.toHaveBeenCalled();
    const sameOwner = await connect(target, "same-owner", "next-schema-fingerprint");
    expect(sameOwner.outcome.type).toBe("runtime-ready");
    expect(mocks.openBrowser).toHaveBeenCalledTimes(3);
    await followerResult(sameOwner.port, { type: "close", id: 1, releaseContext: true });
    lease.port.emitMessage({ type: "retire-foreground-node-lease" });
    await vi.waitFor(() => expect(originalStore.close).toHaveBeenCalledOnce());
    expect(mocks.runtimes[1]?.discard).toHaveBeenCalledOnce();
    expect(mocks.pageStores[0]?.close).not.toHaveBeenCalled();
    const successorLease = connectLease({
      type: "acquire-foreground-node-lease",
      dbName: target.dbName,
      storageOwner: target.storageOwner,
    });
    await successorLease.outcome;
    expect(mocks.pageStores).toHaveLength(3);
    const successor = await connect(
      { ...target, author: new Uint8Array([7]) },
      "successor",
      "new-fingerprint",
    );
    expect(successor.outcome.type).toBe("runtime-ready");
    await followerResult(successor.port, { type: "close", id: 1, releaseContext: true });
    successorLease.port.emitMessage({ type: "retire-foreground-node-lease" });
    await vi.waitFor(() => expect(mocks.pageStores[2]?.close).toHaveBeenCalledOnce());
    await followerResult(unrelated.port, { type: "close", id: 2, releaseContext: true });
  });

  it("waits for revoked tree transactions before admitting a new schema on the leased store", async () => {
    const target = options("tree-generation-barrier");
    const lease = connectLease({
      type: "acquire-foreground-node-lease",
      dbName: target.dbName,
      storageOwner: target.storageOwner,
    });
    await lease.outcome;
    const first = await connect(target, "first", "old-schema");
    const retirement = deferred<void>();
    mocks.pageStores[0]!.retireTreeOwnership.mockImplementationOnce(() => retirement.promise);
    const closed = first.port.waitForEvent((event) => event.type === "result" && event.id === 1);
    first.port.emitMessage({ type: "close", id: 1, releaseContext: true });
    await vi.waitFor(() => expect(mocks.pageStores[0]?.retireTreeOwnership).toHaveBeenCalledOnce());
    const successor = connect(target, "second", "new-schema");
    await nextTask();
    expect(mocks.openBrowser).toHaveBeenCalledOnce();
    expect(mocks.pageStores[0]?.close).not.toHaveBeenCalled();
    retirement.resolve();
    await closed;
    const second = await successor;
    expect(second.outcome.type).toBe("runtime-ready");
    expect(mocks.openBrowser).toHaveBeenCalledTimes(2);
    expect(mocks.pageStores).toHaveLength(1);
    await followerResult(second.port, { type: "close", id: 1, releaseContext: true });
    lease.port.emitMessage({ type: "retire-foreground-node-lease" });
    await vi.waitFor(() => expect(mocks.pageStores[0]?.close).toHaveBeenCalledOnce());
  });

  it("retires an unleased tree on close even when another database keeps the worker alive", async () => {
    const openedStores = new Set<unknown>();
    mocks.openBrowser.mockImplementation(async (pageStore: unknown) => {
      if (openedStores.has(pageStore)) throw new Error("physical owner already has a tree");
      openedStores.add(pageStore);
      return mocks.createBrowserDb();
    });
    const unrelated = await connect(options("reclamation-keepalive-root"), "unrelated");
    const target = options("reclamation-reopened-root");
    const first = await connect(target, "first");
    await followerResult(first.port, { type: "close", id: 1, releaseContext: true });
    const second = await connect(target, "second");
    expect(second.outcome.type).toBe("runtime-ready");
    expect(mocks.pageStores[1]?.releaseBrowserWorkerEpoch).toHaveBeenCalledOnce();
    expect(mocks.pageStores[1]?.close).toHaveBeenCalledOnce();
    expect(mocks.pageStores).toHaveLength(3);
    expect(mocks.pageStores[0]?.close).not.toHaveBeenCalled();
    await followerResult(second.port, { type: "close", id: 1, releaseContext: true });
    await followerResult(unrelated.port, { type: "close", id: 1, releaseContext: true });
  });

  it("can immediately reopen an account root for a linked identity after close acknowledgement", async () => {
    const initial = options("linked-account-handoff");
    const first = await connect(initial, "identity-a", "identity-a-fingerprint");
    await initializeFollower(first.port, 1);
    const closed = first.port.waitForEvent((event) => event.type === "result" && event.id === 2);
    first.port.emitMessage({ type: "close", id: 2, releaseContext: true });
    await expect(closed).resolves.toEqual({ type: "result", id: 2 });
    const second = await connect(
      { ...initial, authSessionKey: "linked-identity-b", author: new Uint8Array([3]) },
      "identity-b",
      "identity-b-fingerprint",
    );
    expect(second.outcome.type).toBe("runtime-ready");
    expect(mocks.runtimes[0]?.discard).toHaveBeenCalledOnce();
    expect(mocks.runtimes).toHaveLength(2);
  });

  it("does not admit a lease probe after worker termination is acknowledged", async () => {
    const initOptions = options("terminate-before-successor-probe");
    const first = await connect(initOptions, "first-tab");
    await initializeFollower(first.port, 1);
    const inspector = await openInspector(first.port, 2);

    const closed = first.port.waitForEvent((event) => event.type === "result" && event.id === 3);
    first.port.emitMessage({ type: "close", id: 3, releaseContext: true });
    await closed;
    await new Promise<void>((resolve) => setTimeout(resolve, 60));
    await expect(terminateInspector(inspector, 4)).resolves.toEqual({
      type: "result",
      id: 4,
      workerTerminated: true,
    });
    await new Promise<void>((resolve) => setTimeout(resolve, 0));
    expect((globalThis as WorkerGlobal).close).toHaveBeenCalledOnce();

    const successor = connectLeaseProbe();
    const closing = successor.port.waitForLeaseProbeOutcome();
    successor.port.emitMessage({
      type: "probe-foreground-node-lease-worker",
      attemptId: "probe-after-termination-ack",
    });

    await expect(closing).resolves.toEqual({
      type: "foreground-node-lease-worker-closing",
      attemptId: "probe-after-termination-ack",
    });
    expect(successor.port.close).toHaveBeenCalledOnce();

    // The normal runtime bootstrap gets an equally explicit handoff signal.
    // It can advance its SharedWorker generation instead of waiting for a
    // doomed port's generic timeout, while ordinary idle close remains
    // cancelable through its bootstrap reservation.
    await expect(connect(initOptions, "runtime-after-termination")).resolves.toMatchObject({
      outcome: { type: "worker-closing" },
    });
    inspector.close();
  });

  it("rejects termination while preconnected lease bootstraps remain pending", async () => {
    const initOptions = options("terminate-preconnected-lease-bootstrap");
    const first = await connect(initOptions, "first-tab");
    await initializeFollower(first.port, 1);
    const inspector = await openInspector(first.port, 2);

    const closed = first.port.waitForEvent((event) => event.type === "result" && event.id === 3);
    first.port.emitMessage({ type: "close", id: 3, releaseContext: true });
    await closed;
    await new Promise<void>((resolve) => setTimeout(resolve, 60));

    // Both ports connect before termination. One has not sent its first
    // message; the other has received a liveness response but has not yet
    // requested durable allocation.
    const firstMessageAfterTermination = connectLeaseProbe();
    const acquireAfterTermination = connectLeaseProbe();
    const alive = acquireAfterTermination.port.waitForLeaseProbeOutcome();
    acquireAfterTermination.port.emitMessage({
      type: "probe-foreground-node-lease-worker",
      attemptId: "alive-before-termination",
    });
    await expect(alive).resolves.toEqual({
      type: "foreground-node-lease-worker-alive",
      attemptId: "alive-before-termination",
    });
    const durableOpenCount = mocks.openPageStore.mock.calls.length;

    await expect(terminateInspector(inspector, 4)).rejects.toThrow(
      "Worker still has pending bootstrap operations",
    );
    expect((globalThis as WorkerGlobal).close).not.toHaveBeenCalled();

    firstMessageAfterTermination.port.emitMessage({
      type: "cancel-foreground-node-lease",
    });
    acquireAfterTermination.port.emitMessage({
      type: "cancel-foreground-node-lease",
    });
    expect(firstMessageAfterTermination.port.close).toHaveBeenCalledOnce();
    expect(acquireAfterTermination.port.close).toHaveBeenCalledOnce();
    expect(mocks.openPageStore).toHaveBeenCalledTimes(durableOpenCount);
    expect(
      mocks.pageStores.some((store) => store.acquireForegroundNodeLease.mock.calls.length > 0),
    ).toBe(false);

    await terminateInspector(inspector, 5);
    await new Promise<void>((resolve) => setTimeout(resolve, 0));
    expect((globalThis as WorkerGlobal).close).toHaveBeenCalledOnce();
    inspector.close();
  });

  it("only terminates after in-flight and active foreground leases are retired", async () => {
    const initOptions = options("terminate-during-lease-admission");
    const first = await connect(initOptions, "first-tab");
    await initializeFollower(first.port, 1);
    const inspector = await openInspector(first.port, 2);

    const closed = first.port.waitForEvent((event) => event.type === "result" && event.id === 3);
    first.port.emitMessage({ type: "close", id: 3, releaseContext: true });
    await closed;
    await new Promise<void>((resolve) => setTimeout(resolve, 60));

    const pageStore = mocks.pageStores[0]!;
    const physicalOwnerAdmission = deferred<typeof pageStore>();
    mocks.openPageStore.mockImplementationOnce(() => physicalOwnerAdmission.promise);
    const leaseDbName = `${initOptions.dbName}-lease-root`;
    const lease = connectLease({
      type: "acquire-foreground-node-lease",
      dbName: leaseDbName,
      storageOwner: initOptions.storageOwner,
    });
    await vi.waitFor(() => expect(mocks.openPageStore).toHaveBeenCalledTimes(2));

    await expect(terminateInspector(inspector, 4)).rejects.toThrow(
      "Worker still has pending bootstrap operations",
    );
    expect((globalThis as WorkerGlobal).close).not.toHaveBeenCalled();

    physicalOwnerAdmission.resolve(pageStore);
    await expect(lease.outcome).resolves.toEqual(
      expect.objectContaining({ type: "foreground-node-lease-ready" }),
    );
    await expect(terminateInspector(inspector, 5)).rejects.toThrow(
      "Worker still has pending or active foreground node leases",
    );
    expect((globalThis as WorkerGlobal).close).not.toHaveBeenCalled();

    const durableRetirement = deferred<void>();
    pageStore.retireForegroundNodeLease.mockImplementationOnce(() => durableRetirement.promise);
    lease.port.emitMessage({ type: "retire-foreground-node-lease" });
    await vi.waitFor(() => expect(pageStore.retireForegroundNodeLease).toHaveBeenCalledOnce());
    await expect(terminateInspector(inspector, 6)).rejects.toThrow(
      "Worker still has pending or active foreground node leases",
    );
    expect((globalThis as WorkerGlobal).close).not.toHaveBeenCalled();

    durableRetirement.resolve();
    await vi.waitFor(() => expect(lease.port.close).toHaveBeenCalledOnce());

    await terminateInspector(inspector, 7);
    await new Promise<void>((resolve) => setTimeout(resolve, 0));
    expect((globalThis as WorkerGlobal).close).toHaveBeenCalledOnce();
    inspector.close();
  });

  it("cancels an idle worker close when a successor bootstrap arrives during physical release", async () => {
    const releasePhysicalOwner = deferred<void>();
    mocks.openPageStore.mockImplementationOnce(async () => {
      const replicaNode = new Uint8Array(16);
      replicaNode.fill(17);
      const pageStore = {
        close: vi.fn(),
        claimBrowserWorkerEpoch: vi.fn(async () => undefined),
        retireTreeOwnership: vi.fn(async () => undefined),
        releaseBrowserWorkerEpoch: vi.fn(() => releasePhysicalOwner.promise),
        onInvalidated: vi.fn(() => () => undefined),
        acquireForegroundNodeLease: vi.fn(async () => ({
          leaseId: "successor-lease",
          node: Uint8Array.from(replicaNode),
          confirmedTxTime: 0n,
        })),
        returnForegroundNodeLease: vi.fn(async () => undefined),
        retireForegroundNodeLease: vi.fn(async () => undefined),
        canonicalReplicaNode: replicaNode,
        get replicaNode() {
          return Uint8Array.from(replicaNode);
        },
      };
      mocks.pageStores.push(pageStore);
      return pageStore;
    });

    const initOptions = options("successor-during-idle-release");
    const first = await connect(initOptions, "first-tab");
    await initializeFollower(first.port, 1);
    const closed = first.port.waitForEvent((event) => event.type === "result" && event.id === 2);
    first.port.emitMessage({ type: "close", id: 2, releaseContext: true });
    await closed;

    // The idle timer has discarded the context and is now blocked on its
    // physical Web-Lock/epoch release. Start a *lease-only* successor in
    // this exact window: no RuntimeContext can yet exist, so this is a
    // direct receipt that the bootstrap reservation (rather than a context
    // map entry) fences a stale `finally(close)`.
    await new Promise<void>((resolve) => setTimeout(resolve, 60));
    await vi.waitFor(() =>
      expect(mocks.pageStores[0]?.releaseBrowserWorkerEpoch).toHaveBeenCalledOnce(),
    );
    const successor = connectLease({
      type: "acquire-foreground-node-lease",
      dbName: initOptions.dbName,
      storageOwner: initOptions.storageOwner,
    });
    expect(mocks.runtimes).toHaveLength(1);
    releasePhysicalOwner.resolve();

    await expect(successor.outcome).resolves.toEqual(
      expect.objectContaining({
        type: "foreground-node-lease-ready",
        confirmedTxTime: "0",
        node: expect.any(Uint8Array),
      }),
    );
    expect((globalThis as WorkerGlobal).close).not.toHaveBeenCalled();
  });

  it("keeps an ordinarily idle realm probeable after releasing its physical owner", async () => {
    const initOptions = options("idle-reopen-lease-handoff");
    const first = await connect(initOptions, "first-tab");
    await initializeFollower(first.port, 1);

    const closed = first.port.waitForEvent((event) => event.type === "result" && event.id === 2);
    first.port.emitMessage({ type: "close", id: 2, releaseContext: true });
    await closed;
    await new Promise<void>((resolve) => setTimeout(resolve, 60));

    // A portless realm may be reclaimed by the browser, but an explicit
    // close creates a same-name admission black hole between close request
    // and actual realm destruction. Its next lease probe must therefore be
    // answered by this still-live realm rather than waiting for a timeout.
    expect((globalThis as WorkerGlobal).close).not.toHaveBeenCalled();
    const successor = connectLeaseProbe();
    const alive = successor.port.waitForLeaseProbeOutcome();
    successor.port.emitMessage({
      type: "probe-foreground-node-lease-worker",
      attemptId: "idle-reopen-lease-probe",
    });
    await expect(alive).resolves.toEqual({
      type: "foreground-node-lease-worker-alive",
      attemptId: "idle-reopen-lease-probe",
    });

    const allocated = successor.port.waitForLeaseOutcome();
    successor.port.emitMessage({
      type: "acquire-foreground-node-lease",
      attemptId: "idle-reopen-lease-probe",
      dbName: initOptions.dbName,
      storageOwner: initOptions.storageOwner,
    });
    await expect(allocated).resolves.toEqual(
      expect.objectContaining({ type: "foreground-node-lease-ready" }),
    );
  });

  it("retries only a classified external physical-owner conflict", async () => {
    const { BrowserPhysicalDatabaseBusyError } =
      await import("../runtime/browser-physical-database-epoch.js");
    const busy = new BrowserPhysicalDatabaseBusyError("busy-lease-root");
    mocks.acquireBrowserPhysicalDatabaseEpoch.mockRejectedValueOnce(busy);
    mocks.openPageStore.mockRejectedValueOnce(new Error("bad storage"));

    const busyLease = connectLease({
      type: "acquire-foreground-node-lease",
      dbName: "busy-lease-root",
      storageOwner: "owner",
    });
    await expect(busyLease.outcome).resolves.toEqual({
      type: "foreground-node-lease-busy",
      message: busy.message,
    });
    expect(busyLease.port.close).toHaveBeenCalledOnce();

    const permanentFailure = connectLease({
      type: "acquire-foreground-node-lease",
      dbName: "terminal-lease-root",
      storageOwner: "owner",
    });
    await expect(permanentFailure.outcome).resolves.toEqual({
      type: "foreground-node-lease-error",
      error: expect.objectContaining({
        name: "Error",
        message: "bad storage",
      }),
    });
    expect(permanentFailure.port.close).toHaveBeenCalledOnce();
  });

  it("acknowledges cancelled owner-admission rejection exactly once and releases retry cleanup", async () => {
    const admission = deferred<never>();
    mocks.openPageStore.mockImplementationOnce(() => admission.promise);
    const port = connectLeaseProbe().port;
    const cancellation = port.waitForLeaseCancellation();
    port.emitMessage({
      type: "acquire-foreground-node-lease",
      dbName: "cancelled-owner-admission",
      storageOwner: "owner",
    });
    await vi.waitFor(() => expect(mocks.openPageStore).toHaveBeenCalledOnce());

    // The page can send both its timeout cancellation and a terminal port
    // error while the same physical-owner admission is still pending. Neither
    // may leave the retained cleanup port open or publish a second receipt.
    port.emitMessage({ type: "cancel-foreground-node-lease" });
    port.emitMessage({ type: "cancel-foreground-node-lease" });
    admission.reject(new Error("IndexedDB admission rejected"));

    await expect(cancellation).resolves.toMatchObject({
      type: "foreground-node-lease-cancelled",
      error: expect.objectContaining({
        name: "Error",
        message: "IndexedDB admission rejected",
      }),
    });
    await vi.waitFor(() => expect(port.close).toHaveBeenCalledOnce());
    await Promise.resolve();
    expect(port.leaseCancellationCount()).toBe(0);
    expect(port.close).toHaveBeenCalledOnce();

    // The failed owner never reached a durable lease; a fresh bootstrap must
    // not inherit an in-memory owner or reservation from the cancelled port.
    const retry = connectLease({
      type: "acquire-foreground-node-lease",
      dbName: "cancelled-owner-admission",
      storageOwner: "owner",
    });
    await expect(retry.outcome).resolves.toMatchObject({
      type: "foreground-node-lease-ready",
    });
    retry.port.emitMessage({ type: "retire-foreground-node-lease" });
    await vi.waitFor(() => expect(retry.port.close).toHaveBeenCalledOnce());
  });

  it("does not expose retained lifecycle entries across browser auth scopes", async () => {
    const firstOptions = {
      ...options("lifecycle-scope-a"),
      authSessionKey: "scope-a",
      storageOwner: "scope-a-owner",
    };
    const secondOptions = {
      ...options("lifecycle-scope-b"),
      authSessionKey: "scope-b",
      storageOwner: "scope-b-owner",
    };
    const first = await connect(firstOptions, "scope-a-tab");
    await initializeFollower(first.port, 1);
    const second = await connect(secondOptions, "scope-b-tab");
    await initializeFollower(second.port, 2);

    const firstInspector = await openInspector(first.port, 3);
    const secondInspector = await openInspector(second.port, 4);
    try {
      const firstEntries = await readLifecycle(firstInspector, 5);
      const secondEntries = await readLifecycle(secondInspector, 6);

      // Both sets remain physically retained in the one SharedWorker realm.
      // A scope-B inspector must nevertheless receive only entries that were
      // recorded under scope B; this rules out cross-account diagnostics when
      // a browser turns over to a different authenticated namespace.
      expect(firstEntries).toEqual(
        expect.arrayContaining([
          expect.objectContaining({ event: "bootstrap-start", dbName: firstOptions.dbName }),
        ]),
      );
      expect(secondEntries).toEqual(
        expect.arrayContaining([
          expect.objectContaining({ event: "bootstrap-start", dbName: secondOptions.dbName }),
        ]),
      );
      expect(secondEntries).not.toEqual(
        expect.arrayContaining([expect.objectContaining({ dbName: firstOptions.dbName })]),
      );
    } finally {
      firstInspector.postMessage({ type: "close" } satisfies BrowserInspectorControlRequest);
      secondInspector.postMessage({ type: "close" } satisfies BrowserInspectorControlRequest);
      firstInspector.close();
      secondInspector.close();
    }
  });

  it("filters same-root turnover evidence by scope and omits unscoped owner events", async () => {
    const { filterWorkerLifecycleEntriesForInspector } =
      await import("./jazz-broker-worker-core.js");
    const dbName = "retained-turnover-root";
    const entries = [
      {
        sequence: 1,
        event: "bootstrap-start" as const,
        dbName,
        authSessionKey: "scope-a",
        peerCount: 1,
        pendingBootstraps: 0,
        activeLeases: 0,
      },
      {
        sequence: 2,
        event: "bootstrap-start" as const,
        dbName,
        authSessionKey: "scope-b",
        peerCount: 1,
        pendingBootstraps: 0,
        activeLeases: 0,
      },
      {
        sequence: 3,
        event: "lease-admitted" as const,
        dbName,
        authSessionKey: null,
        peerCount: 0,
        pendingBootstraps: 0,
        activeLeases: 1,
      },
      {
        sequence: 4,
        event: "owner-release-finished" as const,
        dbName,
        authSessionKey: null,
        peerCount: 0,
        pendingBootstraps: 0,
        activeLeases: 0,
      },
    ];

    // `allowedDbNames` intentionally admits the same root for both scopes:
    // physical-root filtering alone would leak scope A's retained trace to
    // scope B after an auth turnover. Scope-less lease/owner events are also
    // deliberately diagnostic-ineligible rather than guessed-attributed.
    expect(filterWorkerLifecycleEntriesForInspector(entries, "scope-b", new Set([dbName]))).toEqual(
      [
        {
          sequence: 2,
          event: "bootstrap-start",
          dbName,
          peerCount: 1,
          pendingBootstraps: 0,
          activeLeases: 0,
        },
      ],
    );
  });

  it("starts the WASM fetch on a lease probe and reuses it for the runtime connect", async () => {
    const wasmLoad = deferred<typeof mocks.wasmModule>();
    mocks.loadWasmModule.mockReturnValueOnce(wasmLoad.promise);
    const runtimeSources = { wasmUrl: "http://vite.test/assets/jazz_wasm_bg.wasm" };
    const { port } = connectLeaseProbe();
    const probeOutcome = port.waitForLeaseProbeOutcome();
    port.emitMessage({
      type: "probe-foreground-node-lease-worker",
      attemptId: "prefetching-probe",
      wasmPrefetch: { runtimeSources },
    });

    await expect(probeOutcome).resolves.toEqual({
      type: "foreground-node-lease-worker-alive",
      attemptId: "prefetching-probe",
    });
    // The fetch is under way before any durable root is admitted.
    expect(mocks.loadWasmModule).toHaveBeenCalledExactlyOnceWith(runtimeSources);
    expect(mocks.openPageStore).not.toHaveBeenCalled();

    const connection = connect({ ...options("prefetched-wasm"), runtimeSources }, "tab");
    wasmLoad.resolve(mocks.wasmModule);
    expect((await connection).outcome).toEqual({ type: "runtime-ready" });
    expect(mocks.loadWasmModule).toHaveBeenCalledOnce();
  });

  it("lets the runtime connect reload after a failed probe prefetch", async () => {
    mocks.loadWasmModule.mockRejectedValueOnce(new Error("prefetch failed"));
    const runtimeSources = { wasmUrl: "http://vite.test/assets/jazz_wasm_bg.wasm" };
    const { port } = connectLeaseProbe();
    const probeOutcome = port.waitForLeaseProbeOutcome();
    port.emitMessage({
      type: "probe-foreground-node-lease-worker",
      attemptId: "failed-prefetch",
      wasmPrefetch: { runtimeSources },
    });
    await probeOutcome;
    await vi.waitFor(() => expect(mocks.loadWasmModule).toHaveBeenCalledOnce());

    const { outcome } = await connect(
      { ...options("after-failed-prefetch"), runtimeSources },
      "tab",
    );
    expect(outcome).toEqual({ type: "runtime-ready" });
    expect(mocks.loadWasmModule).toHaveBeenCalledTimes(2);
  });

  it("does not prefetch in-memory WASM sources on a probe", async () => {
    const { port } = connectLeaseProbe();
    const probeOutcome = port.waitForLeaseProbeOutcome();
    port.emitMessage({
      type: "probe-foreground-node-lease-worker",
      attemptId: "in-memory-probe",
      wasmPrefetch: { runtimeSources: { wasmSource: new Uint8Array([0, 97, 115, 109]) } },
    });
    await probeOutcome;
    expect(mocks.loadWasmModule).not.toHaveBeenCalled();
  });

  it("does not let a second context repoint the process-wide WASM realm at another origin", async () => {
    const firstOptions = {
      ...options("first-origin"),
      runtimeSources: { wasmUrl: "http://vite-first.test/assets/jazz_wasm_bg.wasm" },
    };
    const secondOptions = {
      ...options("second-origin"),
      runtimeSources: { wasmUrl: "http://vite-second.test/assets/jazz_wasm_bg.wasm" },
    };

    expect((await connect(firstOptions, "first-tab")).outcome).toEqual({ type: "runtime-ready" });
    expect(mocks.loadWasmModule).toHaveBeenCalledWith(firstOptions.runtimeSources);

    // Different persistent contexts can reach one long-lived SharedWorker
    // process. Its wasm-bindgen module is initialized exactly once, so a
    // later page must not silently inherit an asset URL from a Vite origin
    // which may already have been torn down.
    expect((await connect(secondOptions, "second-tab")).outcome).toMatchObject({
      type: "runtime-error",
      error: {
        name: "Error",
        message:
          "incompatible WASM asset source for this SharedWorker; start a worker scoped to the new asset URL",
      },
    });
    expect(mocks.loadWasmModule).toHaveBeenCalledTimes(1);
  });

  it("refuses, by name, a request for the other WASM build than the one its realm loaded", async () => {
    const plainOptions = {
      ...options("plain-build"),
      runtimeSources: { wasmVariant: "plain" as const },
    };
    const fullOptions = { ...options("full-build"), runtimeSources: {} };

    expect((await connect(plainOptions, "plain-tab")).outcome).toEqual({ type: "runtime-ready" });
    // The worker loads the build its sources name.
    expect(mocks.loadWasmModule).toHaveBeenCalledWith(plainOptions.runtimeSources);
    expect((await connect(fullOptions, "full-tab")).outcome).toMatchObject({
      type: "runtime-error",
      error: {
        name: "Error",
        message:
          "this SharedWorker runs the plain WASM build, not the full one; start a worker scoped to the full build",
      },
    });
    expect(mocks.loadWasmModule).toHaveBeenCalledTimes(1);
  });

  it("refuses an encrypted app's keyless open under the plain WASM build", async () => {
    // The plain build's WasmDb has no keyless open (plain-build-refusals.test.ts).
    mocks.loadWasmModule.mockResolvedValue({
      WasmDb: {
        openBrowser: mocks.openBrowser,
        openBrowserWithSelfSignedProof: mocks.openBrowserWithSelfSignedProof,
      },
    });
    const keyless = {
      ...options("plain-keyless"),
      runtimeSources: { wasmVariant: "plain" as const },
      keyless: { bindings: "{}", environment: "dev" },
    };
    expect((await connect(keyless, "keyless-tab")).outcome).toMatchObject({
      type: "runtime-error",
      error: {
        message:
          "WASM runtime does not support encrypted apps; rebuild the matching Jazz WASM artifact",
      },
    });
    expect(mocks.openBrowser).not.toHaveBeenCalled();
  });

  it("never aliases distinct supplied WASM byte arrays to the first worker realm", async () => {
    const firstOptions = {
      ...options("first-source"),
      runtimeSources: { wasmSource: new Uint8Array([0, 97, 115, 109]) },
    };
    const secondOptions = {
      ...options("second-source"),
      runtimeSources: { wasmSource: new Uint8Array([0, 97, 115, 109]) },
    };

    expect((await connect(firstOptions, "first-tab")).outcome).toEqual({ type: "runtime-ready" });
    expect((await connect(secondOptions, "second-tab")).outcome).toMatchObject({
      type: "runtime-error",
      error: {
        name: "Error",
        message:
          "incompatible WASM asset source for this SharedWorker; start a worker scoped to the new asset URL",
      },
    });
    expect(mocks.loadWasmModule).toHaveBeenCalledTimes(1);
  });

  it("evicts a context when telemetry installation fails so the same key can retry", async () => {
    mocks.installWasmTelemetry.mockImplementationOnce(() => {
      throw new Error("telemetry installation failed");
    });

    const failed = await connect(enabledTelemetryOptions("telemetry-failure"), "failed-tab");
    expect(failed.outcome).toMatchObject({
      type: "runtime-error",
      error: { name: "Error", message: "telemetry installation failed" },
    });
    expect(failed.port.close).toHaveBeenCalledOnce();
    // Durable root admission deliberately precedes all process-wide WASM and
    // telemetry work. A telemetry failure therefore closes the already
    // admitted handle before allowing a retry.
    expect(mocks.openPageStore).toHaveBeenCalledOnce();
    expect(mocks.pageStores[0]?.close).toHaveBeenCalledOnce();

    expect(
      (await connect(enabledTelemetryOptions("telemetry-failure"), "retry-tab")).outcome,
    ).toEqual({
      type: "runtime-ready",
    });
    expect(mocks.loadWasmModule).toHaveBeenCalledOnce();
    expect(mocks.installWasmTelemetry).toHaveBeenCalledTimes(2);
  });
  it("rejects telemetry endpoint reuse mismatch before attaching a tab", async () => {
    expect(
      (
        await connect(
          { ...enabledTelemetryOptions("telemetry-endpoint-reuse"), logLevel: "debug" },
          "first-tab",
        )
      ).outcome,
    ).toEqual({ type: "runtime-ready" });
    mocks.installWasmTelemetry.mockClear();

    const mismatch = await connect(
      {
        ...enabledTelemetryOptions("telemetry-endpoint-reuse"),
        telemetryCollectorUrl: "http://localhost:4319/v1/logs",
        logLevel: "debug",
      },
      "mismatch-tab",
    );
    expect(mismatch.outcome).toMatchObject({
      type: "runtime-error",
      error: {
        name: "Error",
        message: "incompatible persistent browser telemetry configuration",
      },
    });
    expect(mocks.installWasmTelemetry).not.toHaveBeenCalled();
    expect(mismatch.port.close).toHaveBeenCalledOnce();
  });

  it("rejects enabled-versus-absent telemetry reuse mismatch before attaching a tab", async () => {
    expect(
      (
        await connect(
          { ...enabledTelemetryOptions("telemetry-enabled-reuse"), logLevel: "debug" },
          "first-tab",
        )
      ).outcome,
    ).toEqual({ type: "runtime-ready" });
    mocks.installWasmTelemetry.mockClear();

    const mismatch = await connect(
      { ...options("telemetry-enabled-reuse"), logLevel: "debug" },
      "mismatch-tab",
    );
    expect(mismatch.outcome).toMatchObject({
      type: "runtime-error",
      error: {
        name: "Error",
        message: "incompatible persistent browser telemetry configuration",
      },
    });
    expect(mocks.installWasmTelemetry).not.toHaveBeenCalled();
    expect(mismatch.port.close).toHaveBeenCalledOnce();
  });

  it("rejects effective log-level reuse mismatch before attaching a tab", async () => {
    expect(
      (
        await connect(
          { ...enabledTelemetryOptions("telemetry-level-reuse"), logLevel: "debug" },
          "first-tab",
        )
      ).outcome,
    ).toEqual({ type: "runtime-ready" });
    mocks.installWasmTelemetry.mockClear();

    const mismatch = await connect(
      { ...enabledTelemetryOptions("telemetry-level-reuse"), logLevel: "trace" },
      "mismatch-tab",
    );
    expect(mismatch.outcome).toMatchObject({
      type: "runtime-error",
      error: {
        name: "Error",
        message: "incompatible persistent browser telemetry configuration",
      },
    });
    expect(mocks.installWasmTelemetry).not.toHaveBeenCalled();
    expect(mismatch.port.close).toHaveBeenCalledOnce();
  });

  it("rejects a conflicting page-store owner before WASM, telemetry, native open, or peer admission", async () => {
    // This is the exact admission oracle. If initialization moves *any* of
    // these operations before IndexedDbPageStore.open, the test fails.
    mocks.openPageStore.mockRejectedValueOnce(
      new Error(
        "IndexedDB database explicit-owner is already owned by a different Jazz browser session",
      ),
    );

    const failed = await connect(options("explicit-owner"), "blocked-tab");
    expect(failed.outcome).toMatchObject({
      type: "runtime-error",
      error: {
        name: "Error",
        message:
          "IndexedDB database explicit-owner is already owned by a different Jazz browser session",
      },
    });
    expect(failed.port.close).toHaveBeenCalledOnce();
    expect(mocks.openPageStore).toHaveBeenCalledOnce();
    expect(mocks.loadWasmModule).not.toHaveBeenCalled();
    expect(mocks.installWasmTelemetry).not.toHaveBeenCalled();
    expect(mocks.openConfig).not.toHaveBeenCalled();
    expect(mocks.openBrowser).not.toHaveBeenCalled();
    expect(mocks.openBrowserWithSelfSignedProof).not.toHaveBeenCalled();
    expect(mocks.fromDb).not.toHaveBeenCalled();
    expect(mocks.runtimes).toEqual([]);

    // `connectTab` owns and serializes this rejection to the port. Yielding a
    // turn catches a regression that instead leaves a detached promise
    // rejection after posting the operation-level error.
    await Promise.resolve();
    expect(failed.port.hasEvent((event) => event.type === "result")).toBe(false);
  });

  it("does not start WASM or telemetry when page-store opening fails and retries the same key", async () => {
    mocks.openPageStore.mockRejectedValueOnce(new Error("page-store open failed"));

    const failed = await connect(enabledTelemetryOptions("page-store-failure"), "failed-tab");
    expect(failed.outcome).toMatchObject({
      type: "runtime-error",
      error: { name: "Error", message: "page-store open failed" },
    });
    expect(mocks.loadWasmModule).not.toHaveBeenCalled();
    expect(mocks.installWasmTelemetry).not.toHaveBeenCalled();
    expect(mocks.openBrowser).not.toHaveBeenCalled();

    expect(
      (await connect(enabledTelemetryOptions("page-store-failure"), "retry-tab")).outcome,
    ).toEqual({
      type: "runtime-ready",
    });
    expect(mocks.telemetryDisposers).toHaveLength(1);
    expect(mocks.telemetryDisposers[0]).not.toHaveBeenCalled();
    expect(mocks.openPageStore).toHaveBeenCalledTimes(2);
  });

  it("passes the persisted replica node through its exact config to a normal WASM open", async () => {
    const initOptions = options("replica-node-config-normal-open");
    // The config is opaque WASM input. A distinct sentinel makes this an
    // identity check, rather than merely proving a value-shaped config opened.
    const config = Uint8Array.from([0xa1, 0xb2, 0xc3]);
    mocks.openConfig.mockReturnValueOnce(config);

    expect((await connect(initOptions, "normal-open-tab")).outcome).toEqual({
      type: "runtime-ready",
    });

    expect(mocks.openConfig.mock.calls[0]?.[0]).toEqual(mocks.pageStores[0]?.canonicalReplicaNode);
    expect(mocks.openConfig.mock.calls[0]?.[0]).not.toBe(mocks.pageStores[0]?.canonicalReplicaNode);
    expect(mocks.openConfig.mock.calls[0]?.slice(1)).toEqual([
      initOptions.author,
      1,
      false,
      initOptions.initialSyncFlushEvery,
      undefined,
      // No app migrations bundle in these options.
      undefined,
    ]);
    expect(mocks.openBrowser.mock.calls[0]?.[0]).toBe(mocks.pageStores[0]);
    expect(mocks.openBrowser.mock.calls[0]?.[2]).toBe(config);
    // Only the worker's physical-owner admission may grant relay serving.
    // It carries the exact admitted owner into the host-only WASM open.
    expect(mocks.openBrowser.mock.calls[0]?.[3]).toBe(initOptions.dbName);
    // NativeRuntimeAdapter is the final runtime boundary. It must receive the
    // persisted physical-replica identity, not a process constant or a node
    // intended for a different open attempt.
    expect(mocks.fromDb.mock.calls[0]?.[2]).toEqual(mocks.pageStores[0]?.canonicalReplicaNode);
    expect(mocks.fromDb.mock.calls[0]?.[2]).not.toBe(mocks.pageStores[0]?.canonicalReplicaNode);
  });

  it("closes the page store and telemetry when browser DB opening fails, then retries", async () => {
    const rejectedConfig = Uint8Array.from([0xd4]);
    const retryConfig = Uint8Array.from([0xe5]);
    mocks.openConfig.mockReturnValueOnce(rejectedConfig).mockReturnValueOnce(retryConfig);
    mocks.openBrowser.mockRejectedValueOnce(new Error("browser DB open failed"));

    const failed = await connect(enabledTelemetryOptions("browser-db-failure"), "failed-tab");
    expect(failed.outcome).toMatchObject({
      type: "runtime-error",
      error: { name: "Error", message: "browser DB open failed" },
    });
    expect(mocks.pageStores[0]?.close).toHaveBeenCalledOnce();
    expect(mocks.telemetryDisposers[0]).toHaveBeenCalledOnce();

    expect(
      (await connect(enabledTelemetryOptions("browser-db-failure"), "retry-tab")).outcome,
    ).toEqual({
      type: "runtime-ready",
    });
    expect(mocks.pageStores).toHaveLength(2);
    expect(mocks.pageStores[1]?.close).not.toHaveBeenCalled();
    expect(mocks.telemetryDisposers[1]).not.toHaveBeenCalled();
    expect(mocks.openBrowser).toHaveBeenCalledTimes(2);
    // A failed WASM open evicts its context and retries from a newly opened
    // page-store handle. Each attempt must derive its opaque config from that
    // attempt's admitted physical-replica identity.
    expect(mocks.openConfig.mock.calls[0]?.[0]).toEqual(mocks.pageStores[0]?.canonicalReplicaNode);
    expect(mocks.openConfig.mock.calls[1]?.[0]).toEqual(mocks.pageStores[1]?.canonicalReplicaNode);
    expect(mocks.openBrowser.mock.calls[0]?.[2]).toBe(rejectedConfig);
    expect(mocks.openBrowser.mock.calls[1]?.[2]).toBe(retryConfig);
  });

  it("carries a verified local-first proof from worker open to follower admission", async () => {
    const selfSignedClientProof = {
      token: "verified-token",
      appId: "worker-initialization-test",
      claimedAuthor: '["urn:jazz:local-first","alice"]',
    };
    const initOptions = { ...options("self-signed-worker"), selfSignedClientProof };

    expect((await connect(initOptions, "proof-tab")).outcome).toEqual({ type: "runtime-ready" });
    expect(mocks.openBrowser).not.toHaveBeenCalled();
    expect(mocks.openBrowserWithSelfSignedProof).toHaveBeenCalledWith(
      expect.anything(),
      expect.any(Uint8Array),
      expect.any(Uint8Array),
      selfSignedClientProof.token,
      selfSignedClientProof.appId,
      selfSignedClientProof.claimedAuthor,
      initOptions.dbName,
    );
    expect(mocks.fromDb.mock.calls[0]?.[2]).toEqual(mocks.pageStores[0]?.canonicalReplicaNode);
  });

  it("closes an unowned browser DB when adapter construction fails, cleans up, and retries", async () => {
    const rawDb = mocks.createBrowserDb();
    mocks.openBrowser.mockResolvedValueOnce(rawDb);
    const rejectedConfig = Uint8Array.from([0xd4]);
    const retryConfig = Uint8Array.from([0xe5]);
    mocks.openConfig.mockReturnValueOnce(rejectedConfig).mockReturnValueOnce(retryConfig);
    mocks.fromDb.mockImplementationOnce(() => {
      throw new Error("adapter construction failed");
    });

    const failed = await connect(enabledTelemetryOptions("adapter-failure"), "failed-tab");
    expect(failed.outcome).toMatchObject({
      type: "runtime-error",
      error: { name: "Error", message: "adapter construction failed" },
    });
    expect(failed.port.close).toHaveBeenCalledOnce();
    expect(rawDb.close).toHaveBeenCalledOnce();
    expect(mocks.pageStores[0]?.close).toHaveBeenCalledOnce();
    expect(mocks.telemetryDisposers[0]).toHaveBeenCalledOnce();

    expect(
      (await connect(enabledTelemetryOptions("adapter-failure"), "retry-tab")).outcome,
    ).toEqual({ type: "runtime-ready" });
    expect(rawDb.close).toHaveBeenCalledOnce();
    expect(mocks.pageStores).toHaveLength(2);
    expect(mocks.pageStores[1]?.close).not.toHaveBeenCalled();
    expect(mocks.telemetryDisposers).toHaveLength(2);
    expect(mocks.telemetryDisposers[1]).not.toHaveBeenCalled();
    expect(mocks.openBrowser).toHaveBeenCalledTimes(2);
    expect(mocks.fromDb).toHaveBeenCalledTimes(2);
    // The failed context has a different persisted node and config from its
    // retry. Verify both native opens and both adapter constructions retain
    // their own pairing rather than silently substituting a constant node.
    expect(mocks.pageStores[0]?.canonicalReplicaNode).not.toEqual(
      mocks.pageStores[1]?.canonicalReplicaNode,
    );
    expect(mocks.openBrowser.mock.calls[0]?.[2]).toBe(rejectedConfig);
    expect(mocks.openBrowser.mock.calls[1]?.[2]).toBe(retryConfig);
    expect(mocks.fromDb.mock.calls[0]?.[2]).toEqual(mocks.pageStores[0]?.canonicalReplicaNode);
    expect(mocks.fromDb.mock.calls[1]?.[2]).toEqual(mocks.pageStores[1]?.canonicalReplicaNode);
    expect(mocks.fromDb.mock.calls[0]?.[2]).not.toEqual(mocks.fromDb.mock.calls[1]?.[2]);
  });

  it("opens the store and dials for a tab connecting before its runtime, and attaches it only once asked", async () => {
    const initOptions = {
      ...options("attach-when-asked"),
      serverUrl: "ws://server.test",
      authJson: '{"jwt_token":"early"}',
    };
    const early = connectRuntimeChannel(initOptions, "early-tab", {
      fingerprint: "shared-fingerprint",
      attachWhenAsked: true,
    });
    try {
      await early.waitFor("runtime-prepared");
      const runtime = mocks.runtimes[0]!;
      expect(mocks.openBrowser).toHaveBeenCalledOnce();
      expect(runtime.connect).toHaveBeenCalledWith("ws://server.test", '{"jwt_token":"early"}');
      expect(early.messages.map((message) => message.type)).toEqual([
        "worker-alive",
        "runtime-prepared",
      ]);

      early.port.postMessage({ type: "attach-runtime" });
      await early.waitFor("runtime-ready");
      early.port.postMessage({ type: "init", id: 1, sessionClaims: {} });
      expect(await early.waitFor("result", 1)).not.toHaveProperty("error");
      expect(runtime.connect).toHaveBeenCalledOnce();
    } finally {
      early.dispose();
    }
  });

  describe("tabs of builds that differ only in indexes", () => {
    const tasks = (extra: Record<string, unknown> = {}) =>
      ({
        tasks: {
          columns: [{ name: "owner", column_type: { type: "Text" }, nullable: false }],
          ...extra,
        },
      }) as unknown as BrowserWorkerInitOptions["schema"];
    // Both builds' fingerprints carry the same index-free schema key.
    const fingerprint = JSON.stringify({ schemaHash: "index-free", dbName: "siblings" });
    const build = (schema: BrowserWorkerInitOptions["schema"], migrations?: unknown) =>
      ({
        ...options("siblings"),
        schema,
        ...(migrations ? { migrations } : {}),
      }) as BrowserWorkerInitOptions;

    it("share the store once it admits the joining build's schema beside its own", async () => {
      const older = await connect(build(tasks()), "older-tab", fingerprint);
      expect(older.outcome.type).toBe("runtime-ready");
      const runtime = mocks.runtimes[0]!;
      expect(runtime.admitSiblingBuild).not.toHaveBeenCalled();

      const lineage = { schemas: [], migrations: [] };
      const newerSchema = tasks({ composite_indexes: [["owner"]] });
      const newer = await connect(build(newerSchema, lineage), "newer-tab", fingerprint);
      expect(newer.outcome.type).toBe("runtime-ready");
      expect(runtime.admitSiblingBuild).toHaveBeenCalledExactlyOnceWith(newerSchema, lineage);
      expect(mocks.runtimes).toHaveLength(1);

      // Another tab of either build joins without admitting anything again.
      const again = await connect(
        build(tasks({ composite_indexes: [["owner"]] })),
        "third",
        fingerprint,
      );
      const same = await connect(build(tasks()), "fourth", fingerprint);
      expect([again.outcome.type, same.outcome.type]).toEqual(["runtime-ready", "runtime-ready"]);
      expect(runtime.admitSiblingBuild).toHaveBeenCalledOnce();
    });

    it("wait as another build when the store refuses the joining build", async () => {
      const older = await connect(build(tasks()), "older-tab", fingerprint);
      expect(older.outcome.type).toBe("runtime-ready");
      mocks.runtimes[0]!.admitSiblingBuild!.mockImplementationOnce(() => {
        throw new Error("another build shares this store only through an empty lens");
      });
      const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
      try {
        const newer = await connect(
          build(tasks({ composite_indexes: [["owner"]] })),
          "newer-tab",
          fingerprint,
        );
        expect(newer.outcome).toMatchObject({
          type: "runtime-error",
          error: { message: BROWSER_STORE_HELD_BY_ANOTHER_BUILD },
        });
      } finally {
        warn.mockRestore();
      }
    });
  });

  it("holds a tab's admission until it attaches, as a connect in flight, and lets go when it cancels", async () => {
    const initOptions = options("held-until-attached");
    const fingerprint = (authClass: string) =>
      JSON.stringify({ authClass, schemaHash: "same", dbName: "held-until-attached" });
    const early = connectRuntimeChannel(initOptions, "early-tab", {
      fingerprint: fingerprint("alice"),
      attachWhenAsked: true,
    });
    const other = () =>
      connectRuntimeChannel(initOptions, "other-tab", { fingerprint: fingerprint("bob") });
    let refused: ReturnType<typeof other> | undefined;
    let admitted: ReturnType<typeof other> | undefined;
    try {
      await early.waitFor("runtime-prepared");
      // Another sign-in waits, as it would for an attached tab: the context
      // is neither released nor shared.
      refused = other();
      expect(await refused.waitFor("runtime-error")).toMatchObject({
        error: { message: BROWSER_STORE_HELD_BY_ANOTHER_SIGN_IN },
      });
      expect(mocks.runtimes[0]?.discard).not.toHaveBeenCalled();

      early.port.postMessage({ type: "cancel-runtime-bootstrap" });
      await early.waitFor("runtime-bootstrap-cancelled");
      await vi.waitFor(() => expect(mocks.runtimes[0]?.discard).toHaveBeenCalledOnce());
      admitted = other();
      await admitted.waitFor("runtime-ready");
      expect(early.messages.map((message) => message.type)).not.toContain("runtime-ready");
    } finally {
      early.dispose();
      refused?.dispose();
      admitted?.dispose();
    }
  });

  it("lets go of a held admission whose page never sends its liveness lock, and admits another sign-in", async () => {
    const initOptions = options("hold-expires");
    const fingerprint = (authClass: string) =>
      JSON.stringify({ authClass, schemaHash: "same", dbName: "hold-expires" });
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    const early = connectRuntimeChannel(initOptions, "early-tab", {
      fingerprint: fingerprint("alice"),
      attachWhenAsked: true,
    });
    let admitted: ReturnType<typeof connectRuntimeChannel> | undefined;
    try {
      await early.waitFor("runtime-prepared");
      await vi.advanceTimersByTimeAsync(29_999);
      expect(early.messages.map((message) => message.type)).toEqual([
        "worker-alive",
        "runtime-prepared",
      ]);
      expect(mocks.runtimes[0]?.discard).not.toHaveBeenCalled();
      await vi.advanceTimersByTimeAsync(1);
      expect(await early.waitFor("runtime-error")).toMatchObject({
        error: { message: expect.stringContaining("did not attach to its prepared runtime") },
      });
      await vi.waitFor(() => expect(mocks.runtimes[0]?.discard).toHaveBeenCalledOnce());
      vi.useRealTimers();
      admitted = connectRuntimeChannel(initOptions, "other-tab", {
        fingerprint: fingerprint("bob"),
      });
      await admitted.waitFor("runtime-ready");
    } finally {
      vi.useRealTimers();
      early.dispose();
      admitted?.dispose();
    }
  });

  it("keeps holding an admission once its page's liveness lock is watched", async () => {
    const initOptions = options("hold-watched");
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    const early = connectRuntimeChannel(initOptions, "early-tab", {
      fingerprint: "shared-fingerprint",
      attachWhenAsked: true,
    });
    // The page holds its liveness lock for as long as it lives.
    let leavePage = () => {};
    const pageLock = new Promise<void>((held) => {
      void globalThis.navigator?.locks?.request(
        "early-tab-page",
        () =>
          new Promise<void>((leave) => {
            leavePage = leave;
            held();
          }),
      );
      if (!globalThis.navigator?.locks) held();
    });
    try {
      await pageLock;
      await early.waitFor("runtime-prepared");
      early.port.postMessage({ type: "bootstrap-liveness-lock", name: "early-tab-page" });
      await vi.advanceTimersByTimeAsync(60_000);
      expect(early.messages.map((message) => message.type)).toEqual([
        "worker-alive",
        "runtime-prepared",
      ]);
      expect(mocks.runtimes[0]?.discard).not.toHaveBeenCalled();
      vi.useRealTimers();
      early.port.postMessage({ type: "attach-runtime" });
      await early.waitFor("runtime-ready");
    } finally {
      vi.useRealTimers();
      leavePage();
      early.dispose();
    }
  });

  it("shares one successful initialization between concurrent connections for the same key", async () => {
    const browserDb = deferred<ReturnType<typeof mocks.createBrowserDb>>();
    mocks.openBrowser.mockReturnValueOnce(browserDb.promise);
    const exactStorageOwner =
      '{"version":1,"appId":"worker-initialization-test","env":"dev","auth":{"kind":"principal","authMode":"external","user":"[\\"https://issuer.example\\",\\"alice\\"]"}}';
    const initOptions = {
      ...options("concurrent-success"),
      storageOwner: exactStorageOwner,
    };

    const first = connect(initOptions, "first-tab");
    const second = connect(initOptions, "second-tab");
    await vi.waitFor(() => expect(mocks.openBrowser).toHaveBeenCalledOnce());
    browserDb.resolve(mocks.createBrowserDb());

    expect((await first).outcome).toEqual({ type: "runtime-ready" });
    expect((await second).outcome).toEqual({ type: "runtime-ready" });
    expect(mocks.loadWasmModule).toHaveBeenCalledOnce();
    expect(mocks.installWasmTelemetry).toHaveBeenCalledOnce();
    expect(mocks.openPageStore).toHaveBeenCalledOnce();
    expect(mocks.openPageStore).toHaveBeenCalledWith("concurrent-success", {
      // This exact caller-supplied marker is the durable admission boundary.
      // Mutating production wiring to `owner: undefined` or a lossy surrogate
      // makes this mock receipt fail before a worker can open WASM.
      owner: exactStorageOwner,
    });
    expect(mocks.openBrowser).toHaveBeenCalledOnce();
    expect(mocks.fromDb).toHaveBeenCalledOnce();
  });

  it("retires a lone cancelled runtime after late initialization and reopens the same physical root", async () => {
    const gate = deferred<typeof mocks.wasmModule>();
    mocks.loadWasmModule.mockReturnValueOnce(gate.promise);
    const initOptions = options("cancelled-lone-runtime");
    const first = connectRuntimeChannel(initOptions, "cancelled");
    try {
      await first.waitFor("worker-alive");
      await vi.waitFor(() => expect(mocks.loadWasmModule).toHaveBeenCalledOnce());
      first.port.postMessage({ type: "cancel-runtime-bootstrap" });
      await first.waitFor("runtime-bootstrap-cancelled");
      first.port.postMessage({ type: "cancel-runtime-bootstrap" });
      gate.resolve(mocks.wasmModule);
      await vi.waitFor(() => expect(mocks.pageStores[0]?.close).toHaveBeenCalledOnce());
      const reopened = connectRuntimeChannel(initOptions, "reopened");
      try {
        await reopened.waitFor("runtime-ready");
        reopened.port.postMessage({ type: "init", id: 1, sessionClaims: {} });
        expect(await reopened.waitFor("result", 1)).not.toHaveProperty("error");
        reopened.port.postMessage({ type: "close", id: 2, releaseContext: true });
        expect(await reopened.waitFor("result", 2)).not.toHaveProperty("error");
        expect(first.messages.map((message) => message.type)).toEqual([
          "worker-alive",
          "runtime-bootstrap-cancelled",
        ]);
        expect(mocks.runtimes[0]?.discard).toHaveBeenCalledOnce();
      } finally {
        reopened.dispose();
      }
    } finally {
      gate.resolve(mocks.wasmModule);
      first.dispose();
    }
  });

  it("preserves a sibling claim sharing initialization when another runtime admission cancels", async () => {
    const gate = deferred<typeof mocks.wasmModule>();
    mocks.loadWasmModule.mockReturnValueOnce(gate.promise);
    const initOptions = options("cancelled-sibling-runtime");
    const first = connectRuntimeChannel(initOptions, "cancelled");
    const sibling = connectRuntimeChannel(initOptions, "sibling");
    try {
      await Promise.all([first.waitFor("worker-alive"), sibling.waitFor("worker-alive")]);
      first.port.postMessage({ type: "cancel-runtime-bootstrap" });
      await first.waitFor("runtime-bootstrap-cancelled");
      gate.resolve(mocks.wasmModule);
      await sibling.waitFor("runtime-ready");
      sibling.port.postMessage({ type: "init", id: 1, sessionClaims: {} });
      expect(await sibling.waitFor("result", 1)).not.toHaveProperty("error");
      // Exercise an admitted follower operation rather than only its ready envelope.
      sibling.port.postMessage({ type: "disconnect", id: 2 });
      expect(await sibling.waitFor("result", 2)).not.toHaveProperty("error");
      expect(mocks.runtimes[0]?.discard).not.toHaveBeenCalled();
      expect(mocks.openBrowser).toHaveBeenCalledOnce();
      expect(first.messages.map((message) => message.type)).toEqual([
        "worker-alive",
        "runtime-bootstrap-cancelled",
      ]);
      sibling.port.postMessage({ type: "close", id: 3, releaseContext: true });
      await sibling.waitFor("result", 3);
    } finally {
      gate.resolve(mocks.wasmModule);
      first.dispose();
      sibling.dispose();
    }
  });

  it("fences cancellation during server configuration without releasing the established peer", async () => {
    const initOptions = {
      ...options("cancelled-configure-runtime"),
      serverUrl: "wss://example.test",
    };
    const owner = await connect(initOptions, "owner");
    await initializeFollower(owner.port, 1);
    const runtime = mocks.runtimes[0]!;
    const entered = deferred<void>();
    const configured = deferred<void>();
    runtime.updateAuth.mockImplementationOnce(() => {
      entered.resolve();
      return configured.promise;
    });
    const attempt = connectRuntimeChannel(initOptions, "cancelled");
    try {
      await bounded(entered.promise);
      attempt.port.postMessage({ type: "cancel-runtime-bootstrap" });
      await attempt.waitFor("runtime-bootstrap-cancelled");
      configured.resolve();
      // This queued transition acknowledges only after the cancelled
      // configureServer phase has settled and its publication fence has run.
      expect(await followerResult(owner.port, { type: "disconnect", id: 2 })).not.toHaveProperty(
        "error",
      );
      await nextTask();
      expect(attempt.messages.map((message) => message.type)).toEqual([
        "worker-alive",
        "runtime-bootstrap-cancelled",
      ]);
      expect(runtime.discard).not.toHaveBeenCalled();
      await followerResult(owner.port, { type: "close", id: 3, releaseContext: true });
    } finally {
      configured.resolve();
      attempt.dispose();
    }
  });

  it("cancels a reopening admission while the former physical owner is still releasing", async () => {
    const initOptions = options("cancelled-reopen-runtime");
    const owner = await connect(initOptions, "owner");
    const releaseStarted = deferred<void>();
    const released = deferred<void>();
    mocks.pageStores[0]!.releaseBrowserWorkerEpoch.mockImplementationOnce(() => {
      releaseStarted.resolve();
      return released.promise;
    });
    await followerResult(owner.port, { type: "close", id: 1, releaseContext: true });
    await bounded(releaseStarted.promise);
    const attempt = connectRuntimeChannel(initOptions, "cancelled-reopen");
    try {
      await attempt.waitFor("worker-alive");
      attempt.port.postMessage({ type: "cancel-runtime-bootstrap" });
      await attempt.waitFor("runtime-bootstrap-cancelled");
      released.resolve();
      await vi.waitFor(() => expect(mocks.pageStores[1]?.close).toHaveBeenCalledOnce());
      const successor = connectRuntimeChannel(initOptions, "successor");
      try {
        await successor.waitFor("runtime-ready");
        successor.port.postMessage({ type: "init", id: 1, sessionClaims: {} });
        expect(await successor.waitFor("result", 1)).not.toHaveProperty("error");
        expect(attempt.messages.map((message) => message.type)).toEqual([
          "worker-alive",
          "runtime-bootstrap-cancelled",
        ]);
        successor.port.postMessage({ type: "close", id: 2, releaseContext: true });
        await successor.waitFor("result", 2);
      } finally {
        successor.dispose();
      }
    } finally {
      released.resolve();
      attempt.dispose();
    }
  });

  it("retires a cancelled physical root while an unrelated runtime remains usable", async () => {
    const unrelated = await connect(options("unrelated-live-root"), "unrelated");
    await initializeFollower(unrelated.port, 1);
    const db = mocks.createBrowserDb();
    const opened = deferred<typeof db>();
    mocks.openBrowser.mockReturnValueOnce(opened.promise);
    const targetOptions = options("cancelled-independent-root");
    const cancelled = connectRuntimeChannel(targetOptions, "cancelled");
    try {
      await cancelled.waitFor("worker-alive");
      await vi.waitFor(() => expect(mocks.openBrowser).toHaveBeenCalledTimes(2));
      cancelled.port.postMessage({ type: "cancel-runtime-bootstrap" });
      await cancelled.waitFor("runtime-bootstrap-cancelled");
      opened.resolve(db);
      await vi.waitFor(() => expect(mocks.pageStores[1]?.close).toHaveBeenCalledOnce());
      expect(mocks.pageStores[0]?.close).not.toHaveBeenCalled();
      expect(mocks.runtimes[0]?.discard).not.toHaveBeenCalled();
      expect(
        await followerResult(unrelated.port, { type: "disconnect", id: 2 }),
      ).not.toHaveProperty("error");
      const reopened = connectRuntimeChannel(targetOptions, "reopened");
      try {
        await reopened.waitFor("runtime-ready");
        reopened.port.postMessage({ type: "init", id: 1, sessionClaims: {} });
        expect(await reopened.waitFor("result", 1)).not.toHaveProperty("error");
        reopened.port.postMessage({ type: "close", id: 2, releaseContext: true });
        await reopened.waitFor("result", 2);
      } finally {
        reopened.dispose();
      }
      await followerResult(unrelated.port, { type: "close", id: 3, releaseContext: true });
    } finally {
      opened.resolve(db);
      cancelled.dispose();
    }
  });

  it("expires an unclaimed production bootstrap so a cancelled root can retire beside a healthy root", async () => {
    const unrelated = await connect(options("unclaimed-bootstrap-healthy-root"), "unrelated");
    await initializeFollower(unrelated.port, 1);
    const db = mocks.createBrowserDb();
    const opened = deferred<typeof db>();
    mocks.openBrowser.mockReturnValueOnce(opened.promise);
    const targetOptions = options("unclaimed-bootstrap-cancelled-root");
    const cancelled = connectRuntimeChannel(targetOptions, "cancelled");
    let unclaimed: TestPort | undefined;
    try {
      await cancelled.waitFor("worker-alive");
      await vi.waitFor(() => expect(mocks.openBrowser).toHaveBeenCalledTimes(2));
      const pageStore = mocks.pageStores[1]!;
      vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
      // This helper only delivers ordinary production onconnect. No probe,
      // scope, or operation message ever arrives on this abandoned port.
      unclaimed = connectLeaseProbe().port;
      cancelled.port.postMessage({ type: "cancel-runtime-bootstrap" });
      await cancelled.waitFor("runtime-bootstrap-cancelled");
      opened.resolve(db);
      await nextTask();
      expect(mocks.runtimes[1]?.discard).toHaveBeenCalledOnce();
      expect(pageStore.close).not.toHaveBeenCalled();
      expect(pageStore.releaseBrowserWorkerEpoch).not.toHaveBeenCalled();

      await vi.advanceTimersByTimeAsync(29_999);
      expect(unclaimed.close).not.toHaveBeenCalled();
      expect(pageStore.close).not.toHaveBeenCalled();
      await vi.advanceTimersByTimeAsync(1);
      // Assert the resource outcome directly: the old scope-only timer leaves
      // this owner retained, rather than making the test wait for a timeout.
      expect(pageStore.close).toHaveBeenCalledOnce();
      expect(pageStore.releaseBrowserWorkerEpoch).toHaveBeenCalledOnce();
      expect(unclaimed.close).toHaveBeenCalledOnce();
      expect(mocks.pageStores[0]?.close).not.toHaveBeenCalled();
      expect(mocks.runtimes[0]?.discard).not.toHaveBeenCalled();
      vi.useRealTimers();
      expect(
        await followerResult(unrelated.port, { type: "disconnect", id: 2 }),
      ).not.toHaveProperty("error");

      const reopened = connectRuntimeChannel(targetOptions, "reopened");
      try {
        await reopened.waitFor("runtime-ready");
        reopened.port.postMessage({ type: "init", id: 1, sessionClaims: {} });
        expect(await reopened.waitFor("result", 1)).not.toHaveProperty("error");
        expect(mocks.openPageStore).toHaveBeenCalledTimes(3);
        expect(mocks.openPageStore).toHaveBeenLastCalledWith(targetOptions.dbName, {
          owner: targetOptions.storageOwner,
        });
        expect(mocks.pageStores[2]?.close).not.toHaveBeenCalled();
        expect(mocks.pageStores[0]?.close).not.toHaveBeenCalled();
        expect(
          await followerResult(unrelated.port, { type: "disconnect", id: 3 }),
        ).not.toHaveProperty("error");
      } finally {
        reopened.port.postMessage({ type: "close", id: 2, releaseContext: true });
        try {
          await reopened.waitFor("result", 2);
        } finally {
          reopened.dispose();
        }
      }
    } finally {
      opened.resolve(db);
      // Only clean up the baseline's still-unclaimed reservation after the
      // expiry assertion, using its existing cancellation protocol.
      unclaimed?.emitMessage({ type: "cancel-foreground-node-lease" });
      vi.useRealTimers();
      cancelled.dispose();
      await followerResult(unrelated.port, { type: "close", id: 4, releaseContext: true });
    }
  });

  it("preserves a cancelled root for a foreground lease bootstrap before lease bookkeeping exists", async () => {
    const unrelated = await connect(options("unrelated-lease-control-root"), "unrelated");
    await initializeFollower(unrelated.port, 1);
    const db = mocks.createBrowserDb();
    const opened = deferred<typeof db>();
    mocks.openBrowser.mockReturnValueOnce(opened.promise);
    const targetOptions = options("cancelled-pending-lease-root");
    const cancelled = connectRuntimeChannel(targetOptions, "cancelled");
    // onconnect reserves liveness before the lease's first request can create
    // a ForegroundLeaseOwner or increment pendingLeaseAllocations.
    const pendingLease = connectLeaseProbe();
    try {
      await cancelled.waitFor("worker-alive");
      await vi.waitFor(() => expect(mocks.openBrowser).toHaveBeenCalledTimes(2));
      const pageStore = mocks.pageStores[1]!;
      cancelled.port.postMessage({ type: "cancel-runtime-bootstrap" });
      await cancelled.waitFor("runtime-bootstrap-cancelled");
      opened.resolve(db);
      await vi.waitFor(() => expect(mocks.runtimes).toHaveLength(2));
      expect(mocks.runtimes[1]?.discard).toHaveBeenCalledOnce();
      expect(pageStore.close).not.toHaveBeenCalled();
      expect(pageStore.releaseBrowserWorkerEpoch).not.toHaveBeenCalled();
      pendingLease.port.emitMessage({
        type: "acquire-foreground-node-lease",
        dbName: targetOptions.dbName,
        storageOwner: targetOptions.storageOwner,
      });
      const lease = await bounded(pendingLease.port.waitForLeaseOutcome());
      expect(lease.type).toBe("foreground-node-lease-ready");
      expect(pageStore.close).not.toHaveBeenCalled();
      expect(
        await followerResult(unrelated.port, { type: "disconnect", id: 2 }),
      ).not.toHaveProperty("error");
      pendingLease.port.emitMessage({ type: "retire-foreground-node-lease" });
      await vi.waitFor(() => expect(pageStore.retireForegroundNodeLease).toHaveBeenCalledOnce());
      await followerResult(unrelated.port, { type: "close", id: 3, releaseContext: true });
      await vi.waitFor(() => expect(pageStore.close).toHaveBeenCalledOnce());
    } finally {
      opened.resolve(db);
      cancelled.dispose();
      pendingLease.port.close();
    }
  });

  it("rejects a tab whose policy claims differ from the worker upstream session", async () => {
    const initOptions = {
      ...options("single-upstream-claims"),
      sessionClaims: { role: "reader", teams: ["band-a"] },
    };
    const first = await connect(initOptions, "first-tab");
    const second = await connect(initOptions, "second-tab");
    const firstResult = first.port.waitForEvent(
      (event) => event.type === "result" && event.id === 1,
    );
    first.port.emitMessage({
      type: "init",
      id: 1,
      // Deliberately reorder keys: admission compares claim semantics rather
      // than the transport's incidental object insertion order.
      sessionClaims: { teams: ["band-a"], role: "reader" },
    });
    await firstResult;

    const secondResult = second.port.waitForEvent(
      (event) => event.type === "result" && event.id === 2,
    );
    second.port.emitMessage({
      type: "init",
      id: 2,
      sessionClaims: { role: "writer", teams: ["band-a"] },
    });
    await expect(secondResult).resolves.toMatchObject({
      type: "result",
      id: 2,
      error: {
        message:
          "Browser tab claims differ from the persistent worker's authenticated upstream session",
      },
    });
    expect(mocks.runtimes[0]?.acceptPeer).toHaveBeenCalledOnce();
  });

  describe("a tab joining after its user's claims changed", () => {
    const login = (dbName: string, token: string | null, role?: string) => ({
      ...options(dbName),
      serverUrl: "ws://server.test",
      authJson: JSON.stringify({ jwt_token: token }),
      sessionClaims: role ? { role } : {},
    });
    const init = (port: TestPort, role?: string) =>
      followerResult(port, {
        type: "init",
        id: 1,
        sessionClaims: role ? { role } : {},
      });
    async function joined(dbName: string) {
      const subscriber = createAdmissionTransport();
      const rebound = vi.spyOn(subscriber, "updateAuthenticatedClaims");
      const first = await connect(login(dbName, "first", "reader"), "first-tab");
      const runtime = mocks.runtimes[0]!;
      runtime.acceptPeer.mockResolvedValueOnce(subscriber);
      expect(await init(first.port, "reader")).not.toHaveProperty("error");
      return { first, runtime, rebound };
    }

    it("brings them for every tab, with its login", async () => {
      const { runtime, rebound } = await joined("joining-claims");
      const next = await connect(login("joining-claims", "next", "writer"), "next-tab");
      expect(await init(next.port, "writer")).not.toHaveProperty("error");
      expect(runtime.updateAuth).toHaveBeenCalledExactlyOnceWith('{"jwt_token":"next"}');
      expect(rebound).toHaveBeenCalledExactlyOnceWith({ role: "writer" });
      expect(runtime.acceptPeer.mock.lastCall?.[0]).toEqual({ role: "writer" });
    });

    it("joins while the server can't be reached", async () => {
      const { runtime } = await joined("joining-claims-offline");
      runtime.waitForUpstreamServerConnection.mockImplementation(() => new Promise(() => {}));
      const next = await connect(login("joining-claims-offline", "next", "writer"), "next-tab");
      expect(await init(next.port, "writer")).not.toHaveProperty("error");
    });

    it("puts its login and claims in place together when another tab updated in between", async () => {
      const { first, runtime, rebound } = await joined("joining-claims-race");
      const next = await connect(login("joining-claims-race", "next", "writer"), "next-tab");
      first.port.emitMessage({
        type: "update-auth",
        authJson: '{"jwt_token":"renewed"}',
        sessionClaims: { role: "owner" },
      });
      expect(await init(next.port, "writer")).not.toHaveProperty("error");
      expect(runtime.updateAuth.mock.calls).toEqual([
        ['{"jwt_token":"next"}'],
        ['{"jwt_token":"renewed"}'],
        ['{"jwt_token":"next"}'],
      ]);
      expect(rebound.mock.calls).toEqual([[{ role: "owner" }], [{ role: "writer" }]]);
      expect(runtime.acceptPeer.mock.lastCall?.[0]).toEqual({ role: "writer" });
    });

    it("changes nothing for the other tabs without a login of its own, or with another user's", async () => {
      const { runtime, rebound } = await joined("joining-claims-refused");
      const without = await connect(login("joining-claims-refused", null), "no-login-tab");
      expect(await init(without.port)).toHaveProperty("error");
      runtime.assertCredentialKeepsPrincipal.mockImplementationOnce(() => {
        throw new Error("another principal");
      });
      const other = await connect(login("joining-claims-refused", "other", "admin"), "other-tab");
      expect(other.outcome).toMatchObject({ type: "runtime-error" });
      expect(runtime.updateAuth).not.toHaveBeenCalled();
      expect(rebound).not.toHaveBeenCalled();
      expect(runtime.acceptPeer).toHaveBeenCalledOnce();
    });
  });

  it("admits each tab as its own replica's author, so the runtime can refuse another user's", async () => {
    const initOptions = options("tab-author-admission");
    const first = await connect(initOptions, "first-tab");
    const second = await connect({ ...initOptions, author: new Uint8Array([9]) }, "second-tab");
    await initializeFollower(first.port, 1);
    await initializeFollower(second.port, 2);
    const acceptPeer = mocks.runtimes[0]?.acceptPeer;
    expect(acceptPeer).toHaveBeenCalledTimes(2);
    expect(acceptPeer?.mock.calls[0]?.[2]).toEqual(new Uint8Array([2]));
    expect(acceptPeer?.mock.calls[1]?.[2]).toEqual(new Uint8Array([9]));
  });

  it("keeps every tab attached after auth rejection so a sibling can refresh the session", async () => {
    const initOptions = {
      ...options("auth-recovery-owner"),
      serverUrl: "ws://authority.example",
    };
    const first = await connect(initOptions, "first-tab");
    const second = await connect(initOptions, "second-tab");
    await initializeFollower(first.port, 1);
    await initializeFollower(second.port, 2);

    const runtime = mocks.runtimes[0]!;
    const publishAuthFailure = runtime.onAuthFailure.mock.calls[0]![0] as (reason: string) => void;
    runtime.updateAuth.mockImplementationOnce(async () => {
      publishAuthFailure("invalid");
      throw new Error("authentication rejected");
    });
    const firstFailure = first.port.waitForEvent(authFailureFate("invalid"));
    const secondFailure = second.port.waitForEvent(authFailureFate("invalid"));
    first.port.emitMessage({ type: "update-auth", authJson: "invalid", sessionClaims: {} });
    await Promise.all([firstFailure, secondFailure]);
    // Drop the fates the tabs were admitted with.
    first.port.discardEvents((event) => event.type === "link-fate");
    second.port.discardEvents((event) => event.type === "link-fate");

    expect(first.port.close).not.toHaveBeenCalled();
    expect(second.port.close).not.toHaveBeenCalled();

    runtime.updateAuth.mockResolvedValueOnce(undefined);
    const firstRestored = first.port.waitForEvent(authFailureFate(null));
    const secondRestored = second.port.waitForEvent(authFailureFate(null));
    second.port.emitMessage({ type: "update-auth", authJson: "valid", sessionClaims: {} });
    await Promise.all([firstRestored, secondRestored]);

    expect(runtime.updateAuth).toHaveBeenCalledTimes(2);
    expect(first.port.close).not.toHaveBeenCalled();
    expect(second.port.close).not.toHaveBeenCalled();
  });

  it("does not mistake an earlier queued auth rejection for a later runtime failure", async () => {
    const initOptions = { ...options("queued-auth-recovery"), serverUrl: "ws://authority.example" };
    const first = await connect(initOptions, "first-tab");
    const second = await connect(initOptions, "second-tab");
    await initializeFollower(first.port, 1);
    await initializeFollower(second.port, 2);
    const runtime = mocks.runtimes[0]!;
    const firstAttempt = deferred<void>();
    runtime.updateAuth.mockImplementationOnce(() => firstAttempt.promise);
    runtime.updateAuth.mockRejectedValueOnce(new Error("unrelated runtime failure"));
    first.port.emitMessage({ type: "update-auth", authJson: "invalid", sessionClaims: {} });
    await vi.waitFor(() => expect(runtime.updateAuth).toHaveBeenCalledTimes(1));
    const secondError = second.port.waitForEvent((event) => event.type === "error");
    second.port.emitMessage({ type: "update-auth", authJson: "replacement", sessionClaims: {} });

    const publishAuthFailure = runtime.onAuthFailure.mock.calls[0]![0] as (reason: string) => void;
    publishAuthFailure("invalid");
    firstAttempt.reject(new Error("authentication rejected"));
    await expect(secondError).resolves.toMatchObject({
      type: "error",
      error: { message: "unrelated runtime failure" },
    });
    expect(first.port.close).not.toHaveBeenCalled();
    expect(second.port.close).toHaveBeenCalledOnce();
  });

  it("rejects a second context with a different owner before it can reuse a live physical root", async () => {
    const alice = {
      ...options("shared-physical-root"),
      storageOwner: "owner:alice",
      authSessionKey: "session:alice",
    };
    const bob = {
      ...options("shared-physical-root"),
      storageOwner: "owner:bob",
      authSessionKey: "session:bob",
    };

    expect((await connect(alice, "alice-tab")).outcome).toEqual({ type: "runtime-ready" });

    // Planted positive: omitting the in-memory physical-owner comparison
    // reuses Alice's already-open page store and admits Bob without calling
    // IndexedDbPageStore.open, so this must fail before the fix.
    expect((await connect(bob, "bob-tab")).outcome).toMatchObject({
      type: "runtime-error",
      error: {
        name: "Error",
        message:
          "IndexedDB database shared-physical-root is already owned by a different Jazz browser session; choose a different driver.dbName or reset this database before changing accounts",
      },
    });
    expect(mocks.openPageStore).toHaveBeenCalledOnce();
    expect(mocks.openBrowser).toHaveBeenCalledOnce();
    expect(mocks.fromDb).toHaveBeenCalledOnce();
  });

  it("serializes cross-port disconnect and reconnect before publishing state", async () => {
    const initOptions = { ...options("serialized-transport"), serverUrl: "ws://server.test" };
    const owner = await connect(initOptions, "owner-tab");
    const editor = await connect(initOptions, "editor-tab");
    await initializeFollower(owner.port, 1);
    await initializeFollower(editor.port, 1);
    const runtime = mocks.runtimes[0]!;
    runtime.connect.mockClear();

    const disconnectGate = deferred<void>();
    runtime.disconnect.mockImplementationOnce(() => disconnectGate.promise);
    owner.port.emitMessage({ type: "disconnect", id: 2 });
    await vi.waitFor(() => expect(runtime.disconnect).toHaveBeenCalledOnce());

    editor.port.emitMessage({
      type: "reconnect",
      id: 2,
      authJson: TAB_AUTH,
      sessionClaims: {},
    });
    await Promise.resolve();
    expect(runtime.connect).not.toHaveBeenCalled();

    disconnectGate.resolve();
    await owner.port.waitForEvent((event) => event.type === "result" && event.id === 2);
    await editor.port.waitForEvent((event) => event.type === "result" && event.id === 2);
    expect(runtime.connect).toHaveBeenCalledOnce();

    for (const port of [owner.port, editor.port]) {
      expect(await port.waitForEvent((event) => event.type === "transport-state")).toMatchObject({
        explicitlyDisconnected: true,
      });
      expect(await port.waitForEvent((event) => event.type === "transport-state")).toMatchObject({
        explicitlyDisconnected: false,
      });
    }
  });

  it("refuses another principal's credential while explicitly disconnected, before storing it (#4476)", async () => {
    const initOptions = { ...options("disconnected-principal"), serverUrl: "ws://server.test" };
    const owner = await connect(initOptions, "owner-tab");
    const editor = await connect(initOptions, "editor-tab");
    await initializeFollower(owner.port, 1);
    await initializeFollower(editor.port, 1);
    const runtime = mocks.runtimes[0]!;
    owner.port.emitMessage({ type: "disconnect", id: 2 });
    await owner.port.waitForEvent((event) => event.type === "result" && event.id === 2);
    runtime.connect.mockClear();

    runtime.assertCredentialKeepsPrincipal.mockImplementationOnce(() => {
      throw Object.assign(new Error("another principal"), { reason: "identity_mismatch" });
    });
    owner.port.emitMessage({
      type: "update-auth",
      authJson: '{"jwt_token":"another-user"}',
      sessionClaims: { role: "other" },
    });
    expect(await owner.port.waitForEvent((event) => event.type === "error")).toMatchObject({
      error: { message: "another principal" },
    });

    // A sibling's reconnect without a credential of its own still dials with
    // the stored one: the refused credential was never stored.
    editor.port.emitMessage({
      type: "reconnect",
      id: 2,
      authJson: '{"jwt_token":null}',
      sessionClaims: {},
    });
    await editor.port.waitForEvent((event) => event.type === "result" && event.id === 2);
    expect(runtime.connect).toHaveBeenCalledExactlyOnceWith("ws://server.test", TAB_AUTH);
  });

  it("dials the server only once a retained account's tab supplies its first credential", async () => {
    const base = { ...options("retained-first-credential"), serverUrl: "ws://server.test" };
    // A tab reopening a retained account before its provider answers. The
    // server would reject a credential-less connection as a terminal failure
    // and end every remote subscription, so nothing may dial yet.
    const retained = await connect({ ...base, authJson: '{"jwt_token":null}' }, "retained-tab");
    await initializeFollower(retained.port, 1);
    const runtime = mocks.runtimes[0]!;
    retained.port.emitMessage({
      type: "reconnect",
      id: 2,
      authJson: '{"jwt_token":null}',
      sessionClaims: {},
    });
    await retained.port.waitForEvent((event) => event.type === "result" && event.id === 2);
    expect(runtime.connect).not.toHaveBeenCalled();

    // Revalidation binds the provider JWT: that update dials, with it.
    retained.port.emitMessage({
      type: "update-auth",
      authJson: '{"jwt_token":"revalidated"}',
      sessionClaims: { role: "editor" },
    });
    await vi.waitFor(() => expect(runtime.connect).toHaveBeenCalledOnce());
    expect(runtime.connect).toHaveBeenCalledWith("ws://server.test", '{"jwt_token":"revalidated"}');
    expect(runtime.updateAuth).not.toHaveBeenCalled();
  });

  it("keeps a sibling tab's credential when a tab joins without one, but takes any real credential", async () => {
    const base = { ...options("retained-tab-credential"), serverUrl: "ws://server.test" };
    const signedIn = await connect(
      { ...base, authJson: '{"jwt_token":"sibling"}' },
      "signed-in-tab",
    );
    await initializeFollower(signedIn.port, 1);
    const runtime = mocks.runtimes[0]!;
    await vi.waitFor(() =>
      expect(runtime.connect).toHaveBeenCalledWith("ws://server.test", '{"jwt_token":"sibling"}'),
    );
    runtime.updateAuth.mockClear();

    // A tab reopening a retained account before its provider answers.
    await connect({ ...base, authJson: '{"jwt_token":null}' }, "retained-tab");
    expect(runtime.updateAuth).not.toHaveBeenCalled();

    for (const authJson of [
      '{"jwt_token":null,"admin_secret":"admin"}',
      '{"jwt_token":null,"backend_secret":"backend"}',
      '{"jwt_token":"fresh"}',
    ]) {
      await connect({ ...base, authJson }, `credential-tab-${authJson.length}`);
      expect(runtime.updateAuth).toHaveBeenLastCalledWith(authJson);
    }
    expect(runtime.updateAuth).toHaveBeenCalledTimes(3);
  });

  it("publishes reconnected claims to every tab only after upstream admission", async () => {
    const initOptions = { ...options("reconnect-shared-claims"), serverUrl: "ws://server.test" };
    const owner = await connect(initOptions, "owner-tab");
    const editor = await connect(initOptions, "editor-tab");
    const runtime = mocks.runtimes[0]!;
    const subscriber = () => ({
      setAuxiliaryTraceEnabled: vi.fn(),
      setOutboundScheduler: vi.fn(),
      clearOutboundScheduler: vi.fn(),
      recvWireFrames: vi.fn(() => []),
      sendWireFrame: vi.fn(),
      updateAuthenticatedClaims: vi.fn(async () => undefined),
    });
    const ownerSubscriber = subscriber();
    const editorSubscriber = subscriber();
    runtime.acceptPeer
      .mockResolvedValueOnce(ownerSubscriber)
      .mockResolvedValueOnce(editorSubscriber);
    await initializeFollower(owner.port, 1);
    await initializeFollower(editor.port, 1);

    const upstreamAdmission = deferred<void>();
    runtime.connect.mockClear();
    runtime.waitForUpstreamServerConnection.mockImplementationOnce(() => upstreamAdmission.promise);
    const result = owner.port.waitForEvent((event) => event.type === "result" && event.id === 2);
    owner.port.emitMessage({
      type: "reconnect",
      id: 2,
      authJson: '{"jwt_token":"fresh"}',
      sessionClaims: { role: "writer" },
    });
    await vi.waitFor(() => expect(runtime.connect).toHaveBeenCalledOnce());
    expect(ownerSubscriber.updateAuthenticatedClaims).not.toHaveBeenCalled();
    expect(editorSubscriber.updateAuthenticatedClaims).not.toHaveBeenCalled();

    upstreamAdmission.resolve();
    await result;
    for (const attached of [ownerSubscriber, editorSubscriber]) {
      expect(attached.updateAuthenticatedClaims).toHaveBeenCalledExactlyOnceWith({
        role: "writer",
      });
    }
  });

  it("reports the settled offline state before a late follower init succeeds", async () => {
    const initOptions = { ...options("late-offline-follower"), serverUrl: "ws://server.test" };
    const owner = await connect(initOptions, "owner-tab");
    await initializeFollower(owner.port, 1);
    owner.port.emitMessage({ type: "disconnect", id: 2 });
    await owner.port.waitForEvent((event) => event.type === "result" && event.id === 2);

    const late = await connect(initOptions, "late-tab");
    const offline = late.port.waitForEvent((event) => event.type === "transport-state");
    const initialized = late.port.waitForEvent(
      (event) => event.type === "result" && event.id === 1,
    );
    late.port.emitMessage({ type: "init", id: 1, sessionClaims: {} });
    expect(await offline).toMatchObject({ explicitlyDisconnected: true });
    await initialized;
  });

  it("lets a tab that was offline before it joined repeat that only until a tab has chosen", async () => {
    const initOptions = { ...options("repeated-offline"), serverUrl: "ws://server.test" };
    const alice = await connect(initOptions, "alice-tab");
    await initializeFollower(alice.port, 1);
    const runtime = mocks.runtimes[0]!;
    const state = (port: typeof alice.port) =>
      port.waitForEvent((event) => event.type === "transport-state");
    const done = (port: typeof alice.port, id: number) =>
      port.waitForEvent((event) => event.type === "result" && event.id === id);

    // Nobody has chosen on this worker yet: the repeated call counts.
    alice.port.emitMessage({ type: "disconnect", id: 2, repeat: true });
    expect(await state(alice.port)).toMatchObject({ explicitlyDisconnected: true });
    await done(alice.port, 2);
    alice.port.emitMessage({ type: "reconnect", id: 3, authJson: TAB_AUTH, sessionClaims: {} });
    expect(await state(alice.port)).toMatchObject({ explicitlyDisconnected: false });
    await done(alice.port, 3);

    // Bob joins, and hears that the store is online again before he can ask.
    const bob = await connect(initOptions, "bob-tab");
    const told = state(bob.port);
    await initializeFollower(bob.port, 1);
    expect(await told).toMatchObject({ explicitlyDisconnected: false });
    runtime.disconnect.mockClear();
    bob.port.emitMessage({ type: "disconnect", id: 2, repeat: true });
    expect(await state(bob.port)).toMatchObject({ explicitlyDisconnected: false });
    await done(bob.port, 2);
    expect(runtime.disconnect).not.toHaveBeenCalled();

    // What he asks for now counts.
    bob.port.emitMessage({ type: "disconnect", id: 3 });
    expect(await state(alice.port)).toMatchObject({ explicitlyDisconnected: true });
    await done(bob.port, 3);
    expect(runtime.disconnect).toHaveBeenCalledOnce();
  });

  // A runtime's link callbacks, and its link state as the worker reads it.
  function linkControls(runtime: (typeof mocks.runtimes)[number]) {
    const linkChanged = runtime.onRemoteLinkStateChange.mock.calls[0]?.[0] as () => void;
    const transportError = runtime.onServerTransportError.mock.calls[0]?.[0] as (
      error: Error,
      state: { retrying: boolean },
    ) => void;
    const authFailure = runtime.onAuthFailure.mock.calls[0]?.[0] as (reason: string) => void;
    return {
      refuse(error: Error) {
        runtime.remoteLinkState.mockReturnValue("unavailable");
        runtime.upstreamLinkStatus.mockReturnValue({
          state: "offline",
          reason: "authority-changed",
          willRetry: false,
        } as never);
        runtime.upstreamFailure.mockReturnValue({ error, retrying: false });
        transportError(error, { retrying: false });
        linkChanged();
      },
      drop() {
        runtime.remoteLinkState.mockReturnValue("unavailable");
        runtime.upstreamLinkStatus.mockReturnValue({
          state: "offline",
          reason: "auth",
          willRetry: false,
        } as never);
        linkChanged();
      },
      recover() {
        runtime.remoteLinkState.mockReturnValue("connected");
        runtime.upstreamLinkStatus.mockReturnValue({ state: "connected" });
        runtime.upstreamFailure.mockReturnValue(null);
        linkChanged();
      },
      authFailure,
    };
  }

  function linkFates(port: TestPort) {
    const fates: BrowserWorkerLinkFate[] = [];
    while (port.hasEvent((candidate) => candidate.type === "link-fate")) {
      const event = port.takeEvent((candidate) => candidate.type === "link-fate");
      if (event?.type === "link-fate") fates.push(event.fate);
    }
    return fates;
  }

  it("keeps an upstream refusal as link state for tabs admitted before and after it (#4808)", async () => {
    const initOptions = { ...options("latched-refusal"), serverUrl: "ws://server.test" };
    const early = await connect(initOptions, "early-tab");
    await initializeFollower(early.port, 1);
    const late = await connect(initOptions, "late-tab");
    const link = linkControls(mocks.runtimes[0]!);
    expect(linkFates(early.port)).toEqual([
      { state: "connected", link: { state: "connected" }, failure: null, authFailure: null },
    ]);

    const refusal = new AuthorityChangedError("the server's store was recreated");
    link.refuse(refusal);
    // The tab attached now hears it live, once for one refusal.
    const [live, ...rest] = linkFates(early.port);
    expect(rest).toEqual([]);
    expect(live).toMatchObject({
      state: "unavailable",
      link: { state: "offline", reason: "authority-changed" },
      failure: {
        error: { name: "AuthorityChangedError", code: "authority_changed" },
        retrying: false,
      },
      authFailure: null,
    });
    // A tab still being admitted holds no remote waits to fail yet.
    expect(linkFates(late.port)).toEqual([]);

    // A tab admitted later gets the same fate before its init reply.
    const reply = late.port.waitForEvent((event) => event.type === "result" && event.id === 1);
    late.port.emitMessage({ type: "init", id: 1, sessionClaims: {} });
    await reply;
    const [attached] = linkFates(late.port);
    expect(attached).toEqual(live);
    // The late tab's Global waits fail with the typed error.
    expect(isAuthorityChangedError(deserializeBrowserRelayError(attached!.failure!.error))).toBe(
      true,
    );

    // Recovery (say deleteClientStorage and a fresh upstream) clears it for
    // every tab, and a tab admitted afterwards sees no stale failure.
    link.recover();
    for (const port of [early.port, late.port]) {
      expect(linkFates(port)).toEqual([
        { state: "connected", link: { state: "connected" }, failure: null, authFailure: null },
      ]);
    }
    const fresh = await connect(initOptions, "fresh-tab");
    await initializeFollower(fresh.port, 1);
    expect(linkFates(fresh.port)).toEqual([
      { state: "connected", link: { state: "connected" }, failure: null, authFailure: null },
    ]);
  });

  it("keeps an auth refusal for later tabs until the upstream connects again", async () => {
    const initOptions = { ...options("latched-auth-refusal"), serverUrl: "ws://server.test" };
    const early = await connect(initOptions, "early-tab");
    await initializeFollower(early.port, 1);
    const link = linkControls(mocks.runtimes[0]!);
    linkFates(early.port);

    link.authFailure("expired");
    link.drop();
    expect(linkFates(early.port).map((fate) => fate.authFailure)).toEqual(["expired", "expired"]);
    const late = await connect(initOptions, "late-tab");
    await initializeFollower(late.port, 1);
    expect(linkFates(late.port)).toMatchObject([{ state: "unavailable", authFailure: "expired" }]);

    // The worker reconnected (a renewed credential reached it): no tab keeps
    // a stale auth error, so an offline sign-out reads as an outage again.
    link.recover();
    for (const port of [early.port, late.port]) {
      expect(linkFates(port)).toMatchObject([{ state: "connected", authFailure: null }]);
    }
    const fresh = await connect(initOptions, "fresh-tab");
    await initializeFollower(fresh.port, 1);
    expect(linkFates(fresh.port)).toMatchObject([{ authFailure: null }]);
  });

  it("cancels a closed peer's offline server wait", async () => {
    const initOptions = { ...options("closed-offline-waiter"), serverUrl: "ws://server.test" };
    const owner = await connect(initOptions, "owner-tab");
    const editor = await connect(initOptions, "editor-tab");
    await initializeFollower(owner.port, 1);
    await initializeFollower(editor.port, 1);

    owner.port.emitMessage({ type: "disconnect", id: 2 });
    await owner.port.waitForEvent((event) => event.type === "result" && event.id === 2);

    // The waiter parks on namespace state while explicitly offline. Closing its
    // port must cancel that wait, rather than retaining it until a later peer
    // reconnects and then posting a stale result to the dead port.
    editor.port.emitMessage({ type: "wait-server", id: 2 });
    await Promise.resolve();
    const closed = editor.port.waitForEvent((event) => event.type === "result" && event.id === 3);
    editor.port.emitMessage({ type: "close", id: 3 });
    await closed;

    owner.port.emitMessage({
      type: "reconnect",
      id: 3,
      authJson: "{}",
      sessionClaims: {},
    });
    await owner.port.waitForEvent((event) => event.type === "result" && event.id === 3);
    await Promise.resolve();
    expect(editor.port.hasEvent((event) => event.type === "result" && event.id === 2)).toBe(false);
  });

  it("closes an attachment port when its context is unavailable", async () => {
    const owner = await connect(options("inspector-control"), "owner-tab");
    await initializeFollower(owner.port, 1);
    const control = new InspectorControlTestPort();
    const opened = owner.port.waitForEvent((event) => event.type === "result" && event.id === 2);
    owner.port.emitMessage({
      type: "open-inspector-control",
      id: 2,
      port: control as unknown as MessagePort,
    });
    await opened;

    const attachment = new InspectorControlTestPort();
    control.emitMessage({
      type: "attach-context",
      id: 3,
      contextKey: "missing",
      tabId: "inspector-tab",
      port: attachment as unknown as MessagePort,
    });

    expect(attachment.close).toHaveBeenCalledOnce();
    expect(control.messages).toContainEqual({
      type: "result",
      id: 3,
      error: expect.objectContaining({ message: "Inspector context is no longer available" }),
    });
  });
});
