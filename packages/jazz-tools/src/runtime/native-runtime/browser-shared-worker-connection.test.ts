import {
  heldByAnotherWorker,
  isStoreHeldByAnotherTabError,
  otherWorkerReleased,
} from "../store-held-by-another-tab-error.js";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  createBrowserSharedWorkerBaseName,
  installWorkerTerminationGenerationHandoff,
  SharedBrowserForegroundNodeLease,
  SharedBrowserWorkerConnection,
} from "./browser-shared-worker-connection.js";
import { BrowserWorkerUnresponsiveError } from "./browser-worker-protocol.js";
import { BrowserWorkerScriptLoadError } from "./broker-worker-load-failure.js";

type LeaseMessage =
  | { type: "probe-foreground-node-lease-worker"; attemptId: string }
  | {
      type: "acquire-foreground-node-lease";
      attemptId?: string;
      dbName: string;
      storageOwner: string;
    }
  | { type: "cancel-foreground-node-lease" }
  | { type: "retire-foreground-node-lease" };

class DelayedLeasePort {
  private readonly messageListeners = new Set<(event: MessageEvent) => void>();
  readonly sent: LeaseMessage[] = [];
  closed = false;

  constructor(
    private readonly readyDelayMs = 1_100,
    private readonly acknowledgeCancellation = true,
    private readonly acknowledgeProbe = true,
    private readonly probeDelayMs = 0,
    private readonly closing = false,
    private readonly busyMessage: string | null = null,
    private readonly cancellationError: string | null = null,
  ) {}

  start(): void {}

  close(): void {
    this.closed = true;
  }

  addEventListener(type: string, listener: (event: MessageEvent) => void): void {
    if (type === "message") this.messageListeners.add(listener);
  }

  removeEventListener(type: string, listener: (event: MessageEvent) => void): void {
    if (type === "message") this.messageListeners.delete(listener);
  }

  postMessage(message: LeaseMessage): void {
    this.sent.push(message);
    if (message.type === "probe-foreground-node-lease-worker") {
      if (this.acknowledgeProbe) {
        setTimeout(
          () =>
            this.emit({
              type: this.closing
                ? "foreground-node-lease-worker-closing"
                : "foreground-node-lease-worker-alive",
              attemptId: message.attemptId,
            }),
          this.probeDelayMs,
        );
      }
      return;
    }
    if (message.type === "acquire-foreground-node-lease") {
      if (this.busyMessage) {
        setTimeout(
          () => this.emit({ type: "foreground-node-lease-busy", message: this.busyMessage }),
          0,
        );
        return;
      }
      // This is intentionally just beyond the historical one-second budget.
      // Cold IDB admission is allowed to take this long before the foreground
      // has received its first durable identity.
      setTimeout(
        () =>
          this.emit({
            type: "foreground-node-lease-ready",
            leaseId: "00000000-0000-4000-8000-000000000001",
            node: new Uint8Array(16),
            confirmedTxTime: "0",
          }),
        this.readyDelayMs,
      );
      return;
    }
    if (message.type === "cancel-foreground-node-lease") {
      // Model the worker's acknowledgement only after it has dealt with an
      // allocation that races the cancellation request.
      if (this.acknowledgeCancellation) {
        setTimeout(
          () =>
            this.emit({
              type: "foreground-node-lease-cancelled",
              ...(this.cancellationError ? { error: this.cancellationError } : {}),
            }),
          0,
        );
      }
      return;
    }
    setTimeout(() => this.emit({ type: "foreground-node-lease-result" }), 0);
  }

  private emit(data: unknown): void {
    for (const listener of this.messageListeners) listener({ data } as MessageEvent);
  }

  acknowledgeCancellationNow(): void {
    this.emit({ type: "foreground-node-lease-cancelled" });
  }
}

/** The port of a worker that never answers. */
const silentPort = () => new DelayedLeasePort(0, false, false);

class ScriptedRuntimePort {
  private readonly listeners = new Map<string, Set<(event: MessageEvent) => void>>();
  closed = false;

  constructor(
    private readonly onPost: (message: { type?: string; id?: number; attemptId?: string }) => void,
  ) {}

  start(): void {}

  close(): void {
    this.closed = true;
  }

  addEventListener(type: string, listener: (event: MessageEvent) => void): void {
    const registered = this.listeners.get(type) ?? new Set();
    registered.add(listener);
    this.listeners.set(type, registered);
  }

  removeEventListener(type: string, listener: (event: MessageEvent) => void): void {
    this.listeners.get(type)?.delete(listener);
  }

  postMessage(message: { type?: string; id?: number; attemptId?: string }): void {
    this.onPost(message);
  }

  emit(message: unknown): void {
    for (const listener of this.listeners.get("message") ?? [])
      listener({ data: message } as MessageEvent);
  }

  emitMessageError(): void {
    for (const listener of this.listeners.get("messageerror") ?? [])
      listener(new MessageEvent("messageerror"));
  }
}

function runtimeBootstrapFixture(aliveDelayMs = 0, runtimeStillMade?: Promise<never>) {
  const sent: Array<{ type?: string; id?: number }> = [];
  const port = new ScriptedRuntimePort((message) => {
    sent.push(message);
    if (message.type === "connect-runtime") {
      if (aliveDelayMs === 0) port.emit({ type: "worker-alive" });
      else setTimeout(() => port.emit({ type: "worker-alive" }), aliveDelayMs);
    }
    if (message.type === "init") port.emit({ type: "result", id: message.id });
  });
  vi.stubGlobal(
    "SharedWorker",
    class {
      readonly port = port;
    },
  );
  const runtime = {
    connectUpstreamPeer: () => ({ recvWireFrames: () => [] }),
    onPeerTransportWork: () => () => undefined,
    onLocalSettlementChange: () => () => undefined,
    progressPeerTransport: async () => undefined,
    retirePeerTransport: async () => undefined,
    reportRemoteServerTransportError: vi.fn(),
    reportRemoteMutationError: vi.fn(),
    flushLocalSettlements: async () => undefined,
  } as never;
  const connectAnother = () =>
    new SharedBrowserWorkerConnection(
      runtimeStillMade ? runtimeStillMade.then(() => runtime) : runtime,
      {
        schema: {},
        dbName: "runtime-budget-controls",
        author: new Uint8Array(16),
        initialSyncFlushEvery: 1,
        appId: "app",
        storageOwner: "owner",
        authSessionKey: "scope",
        authJson: "{}",
        sessionClaims: {},
      },
      "runtime-fingerprint",
      {
        onAuthFailure: vi.fn(),
        onAuthRestored: vi.fn(),
        onExplicitOfflineChange: vi.fn(),
        onFailure: vi.fn(),
        onStorageReset: vi.fn(),
        onStorageInvalidated: vi.fn(),
      },
    );
  return { connection: connectAnother(), connectAnother, port, sent };
}

class InspectorPort {
  private readonly messageListeners = new Set<(event: MessageEvent) => void>();

  addEventListener(type: string, listener: (event: MessageEvent) => void): void {
    if (type === "message") this.messageListeners.add(listener);
  }

  emit(data: unknown): void {
    for (const listener of this.messageListeners) listener({ data } as MessageEvent);
  }
}

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

describe("browser foreground lease terminal abandonment", () => {
  async function acquireLease(retirePostError?: Error) {
    const sent: string[] = [];
    const port = new ScriptedRuntimePort((message) => {
      sent.push(message.type!);
      if (message.type === "probe-foreground-node-lease-worker") {
        port.emit({ type: "foreground-node-lease-worker-alive", attemptId: message.attemptId });
      } else if (message.type === "acquire-foreground-node-lease") {
        port.emit({
          type: "foreground-node-lease-ready",
          leaseId: "00000000-0000-4000-8000-000000000003",
          node: new Uint8Array(16),
          confirmedTxTime: "0",
        });
      } else if (message.type === "retire-foreground-node-lease" && retirePostError) {
        throw retirePostError;
      }
    });
    const close = vi.spyOn(port, "close");
    const lease = await SharedBrowserForegroundNodeLease.acquireFromPort(
      port as unknown as MessagePort,
      { dbName: "abandoned-foreground-root", storageOwner: "owner" },
    );
    return { lease, port, sent, close };
  }

  it("returns a lease at once when the browser replaced the worker that issued it", async () => {
    const before = await acquireLease();
    before.port.emit({ type: "worker-connected" });
    await expect(before.lease.returnWithHighWater(42n)).resolves.toBeUndefined();
    expect(before.sent).not.toContain("return-foreground-node-lease");
    expect(before.close).toHaveBeenCalledTimes(1);

    const during = await acquireLease();
    const returned = during.lease.returnWithHighWater(42n);
    expect(during.sent).toContain("return-foreground-node-lease");
    during.port.emit({ type: "worker-connected" });
    await expect(returned).resolves.toBeUndefined();
    expect(during.close).toHaveBeenCalledTimes(1);
  });

  it.each(["before finish", "during retirement"] as const)(
    "rejects local finish %s without awaiting a retirement receipt",
    async (phase) => {
      const { lease, port, sent, close } = await acquireLease();
      const error = new BrowserWorkerUnresponsiveError("worker realm stopped responding");
      const pending = phase === "before finish" ? undefined : lease.retire();
      const rejected = pending && expect(pending).rejects.toBe(error);
      lease.abandonAfterWorkerFailure(error);
      lease.abandonAfterWorkerFailure(new Error("duplicate must not replace the cause"));
      await rejected;
      await expect(lease.returnWithHighWater(99n)).rejects.toBe(error);
      await expect(lease.retire()).rejects.toBe(error);
      expect(sent.filter((type) => type === "retire-foreground-node-lease")).toHaveLength(1);
      expect(sent).not.toContain("return-foreground-node-lease");
      expect(close).not.toHaveBeenCalled();
      port.emit({ type: "unrelated-result" });
      expect(close).not.toHaveBeenCalled();
      port.emit({ type: "foreground-node-lease-result" });
      expect(close).toHaveBeenCalledOnce();
      port.emit({ type: "foreground-node-lease-result" });
      lease.abandonAfterWorkerFailure(new Error("late failure"));
      await expect(lease.returnWithHighWater(0n)).rejects.toBe(error);
      expect(close).toHaveBeenCalledOnce();
      expect(sent.filter((type) => type === "retire-foreground-node-lease")).toHaveLength(1);
    },
  );

  it("retains only the already-posted return when abandonment rejects its local caller", async () => {
    const { lease, port, sent, close } = await acquireLease();
    const post = vi.spyOn(port, "postMessage");
    const error = new BrowserWorkerUnresponsiveError("worker realm stopped responding");
    let outcome: unknown = "pending";
    const returned = lease.returnWithHighWater(42n).then(
      () => {
        outcome = "fulfilled";
      },
      (failure) => {
        outcome = failure;
      },
    );
    vi.useFakeTimers();
    try {
      expect(post).toHaveBeenCalledExactlyOnceWith({
        type: "return-foreground-node-lease",
        confirmedTxTime: "42",
      });
      await vi.advanceTimersByTimeAsync(0);
      expect(outcome).toBe("pending");
      lease.abandonAfterWorkerFailure(error);
      lease.abandonAfterWorkerFailure(new Error("duplicate must not replace the cause"));
      await vi.advanceTimersByTimeAsync(0);
      expect(outcome).toBe(error);
      expect(sent.filter((type) => type.endsWith("-foreground-node-lease"))).toEqual([
        "acquire-foreground-node-lease",
        "return-foreground-node-lease",
      ]);
      expect(close).not.toHaveBeenCalled();
      port.emit({ type: "unrelated-result" });
      expect(close).not.toHaveBeenCalled();

      // The original result releases the port, not the caller's unknown outcome.
      port.emit({ type: "foreground-node-lease-result" });
      await returned;
      expect(close).toHaveBeenCalledOnce();
      expect(outcome).toBe(error);
      await expect(lease.returnWithHighWater(99n)).rejects.toBe(error);
      await expect(lease.retire()).rejects.toBe(error);
      port.emit({ type: "foreground-node-lease-result" });
      expect(close).toHaveBeenCalledOnce();
      expect(post).toHaveBeenCalledOnce();
    } finally {
      // Release this actual adapter's controlled port after the observations,
      // including on the baseline's contradictory second-request assertion.
      port.emit({ type: "foreground-node-lease-result" });
      await returned;
      vi.useRealTimers();
    }
  });

  it.each(["result error", "messageerror"] as const)(
    "releases retained cleanup on a late %s without changing the causal failure",
    async (event) => {
      const { lease, port, close } = await acquireLease();
      const error = new BrowserWorkerUnresponsiveError("original worker failure");
      lease.abandonAfterWorkerFailure(error);
      if (event === "messageerror") port.emitMessageError();
      else
        port.emit({
          type: "foreground-node-lease-result",
          error: { name: "Error", message: "late durable retirement failure" },
        });
      expect(close).toHaveBeenCalledOnce();
      await expect(lease.retire()).rejects.toBe(error);
    },
  );

  it("keeps the causal failure when best-effort retirement cannot be posted", async () => {
    const { lease, sent, close } = await acquireLease(new Error("port is gone"));
    const error = new BrowserWorkerUnresponsiveError("original worker failure");
    lease.abandonAfterWorkerFailure(error);
    lease.abandonAfterWorkerFailure(error);
    await expect(lease.returnWithHighWater(0n)).rejects.toBe(error);
    await expect(lease.retire()).rejects.toBe(error);
    expect(sent.filter((type) => type === "retire-foreground-node-lease")).toHaveLength(1);
    expect(close).toHaveBeenCalledOnce();
  });

  it("releases a quiesced predecessor lease without returning its node through a dead port", async () => {
    const { lease, sent, close } = await acquireLease();
    const reason = new Error("worker owner was replaced");
    lease.releaseAfterWorkerReplacement(reason);
    expect(close).toHaveBeenCalledOnce();
    expect(sent).not.toContain("return-foreground-node-lease");
    expect(sent).not.toContain("retire-foreground-node-lease");
    await expect(lease.returnWithHighWater(42n)).rejects.toBe(reason);
    await expect(lease.retire()).rejects.toBe(reason);
  });
});

describe("browser SharedWorker realm identity", () => {
  it("advances the shared generation when inspector termination is acknowledged", async () => {
    const values = new Map<string, string>();
    vi.stubGlobal("localStorage", {
      getItem: (key: string) => values.get(key) ?? null,
      setItem: (key: string, value: string) => values.set(key, value),
    });
    const dbName = "inspector-terminated-root";
    const workerName = createBrowserSharedWorkerBaseName(undefined, dbName);
    const inspector = new InspectorPort();
    installWorkerTerminationGenerationHandoff(inspector as unknown as MessagePort, workerName, 0);

    // Ordinary inspector results never affect worker selection.
    inspector.emit({ type: "result", id: 1 });
    expect(values.size).toBe(0);
    inspector.emit({ type: "result", id: 2, workerTerminated: true });

    const leasePort = new DelayedLeasePort(0);
    const workerNames: string[] = [];
    vi.stubGlobal(
      "SharedWorker",
      class {
        readonly port = leasePort;

        constructor(_url: URL, options: { name: string }) {
          workerNames.push(options.name);
        }
      },
    );
    const lease = await SharedBrowserForegroundNodeLease.acquire({
      dbName,
      storageOwner: "owner",
    });

    expect(workerNames).toEqual([expect.stringContaining(":generation-1")]);
    await lease.retire();
  });

  it("waits through cold durable lease admission rather than treating it as a dead worker", async () => {
    const port = new DelayedLeasePort();
    vi.stubGlobal(
      "SharedWorker",
      class {
        readonly port = port;
      },
    );

    const lease = await SharedBrowserForegroundNodeLease.acquire({
      dbName: "slow-cold-root",
      storageOwner: "owner",
    });
    await expect(lease.retire()).resolves.toBeUndefined();
  }, 3_000);

  it("asks a probed worker to prefetch its URL-addressed WASM before lease admission", async () => {
    const port = new DelayedLeasePort(0);
    vi.stubGlobal(
      "SharedWorker",
      class {
        readonly port = port;
      },
    );
    const wasmUrl = "https://example.com/assets/jazz_wasm_bg.wasm";

    const lease = await SharedBrowserForegroundNodeLease.acquire({
      dbName: "prefetching-root",
      storageOwner: "owner",
      runtimeSources: { wasmUrl, wasmVersion: "build-1" },
    });

    expect(port.sent[0]).toEqual({
      type: "probe-foreground-node-lease-worker",
      attemptId: expect.any(String),
      // The worker loads the same resolved, version-pinned URL the runtime connect names.
      wasmPrefetch: {
        runtimeSources: expect.objectContaining({
          wasmUrl: `${wasmUrl}?jazz-runtime-version=build-1`,
          wasmVersion: "build-1",
        }),
      },
    });
    expect(port.sent[1]).toMatchObject({ type: "acquire-foreground-node-lease" });
    await lease.retire();
  });

  it("starts the bundler's worker when only the WASM URL is configured", async () => {
    const port = new DelayedLeasePort(0);
    const started: Array<{ url: string; name: string | undefined }> = [];
    vi.stubGlobal(
      "SharedWorker",
      class {
        readonly port = port;
        constructor(url: URL | string, options?: WorkerOptions) {
          started.push({ url: String(url), name: options?.name });
        }
      },
    );
    const runtimeSources = {
      wasmUrl: "https://example.com/assets/jazz_wasm_bg.wasm",
      wasmVersion: "build-1",
    };

    const lease = await SharedBrowserForegroundNodeLease.acquire({
      dbName: "bundled-worker-root",
      storageOwner: "owner",
      runtimeSources,
    });

    // The worker the bundler built from `new SharedWorker(new URL(...))`: no
    // bundler emits the published file at a URL Jazz could version.
    expect(started).toHaveLength(1);
    expect(started[0]!.url).toMatch(/\/worker\/jazz-broker-worker\.js$/);
    // Another deployment still gets its own realm: the name carries the version.
    expect(started[0]!.name).toContain(
      createBrowserSharedWorkerBaseName(runtimeSources, "bundled-worker-root"),
    );
    expect(started[0]!.name).toContain("jazz-runtime-version=build-1");
    await lease.retire();
  });

  it("does not ask a probed worker to prefetch an in-memory WASM source", async () => {
    const port = new DelayedLeasePort(0);
    vi.stubGlobal(
      "SharedWorker",
      class {
        readonly port = port;
      },
    );

    const lease = await SharedBrowserForegroundNodeLease.acquire({
      dbName: "in-memory-root",
      storageOwner: "owner",
      runtimeSources: { wasmSource: new Uint8Array([0, 97, 115, 109]) },
    });

    expect(port.sent[0]).toEqual({
      type: "probe-foreground-node-lease-worker",
      attemptId: expect.any(String),
    });
    await lease.retire();
  });

  it("returns the public timeout while retaining cancellation cleanup for a wedged worker", async () => {
    vi.useFakeTimers();
    const port = new DelayedLeasePort(10_001, false);
    let workerCount = 0;
    vi.stubGlobal(
      "SharedWorker",
      class {
        readonly port = ++workerCount === 1 ? port : silentPort();
      },
    );

    const acquire = SharedBrowserForegroundNodeLease.acquire({
      dbName: "timed-out-root",
      storageOwner: "owner",
    });
    // Install containment before advancing the synthetic clock. This fake
    // worker never acknowledges cancellation, so it proves public startup
    // does not hang behind background cleanup.
    const rejected = expect(acquire).rejects.toThrow("did not issue a foreground node lease");
    await vi.advanceTimersByTimeAsync(10_000);
    expect(port.sent).toEqual([
      expect.objectContaining({ type: "probe-foreground-node-lease-worker" }),
      expect.objectContaining({
        type: "acquire-foreground-node-lease",
        dbName: "timed-out-root",
        storageOwner: "owner",
      }),
      { type: "cancel-foreground-node-lease" },
    ]);
    await rejected;
    expect(port.closed).toBe(false);
    // Keep the global coalescing registry isolated for following receipts.
    port.acknowledgeCancellationNow();
    expect(port.closed).toBe(true);
  });

  it("drains retained cancellation cleanup when a late worker acknowledgement arrives", async () => {
    vi.useFakeTimers();
    const port = new DelayedLeasePort(10_001, true);
    vi.stubGlobal(
      "SharedWorker",
      class {
        readonly port = port;
      },
    );

    const acquire = SharedBrowserForegroundNodeLease.acquire({
      dbName: "late-cancellation-root",
      storageOwner: "owner",
    });
    const rejected = expect(acquire).rejects.toThrow("did not issue a foreground node lease");
    await vi.advanceTimersByTimeAsync(10_000);
    await rejected;
    expect(port.closed).toBe(false);

    await vi.runAllTimersAsync();
    expect(port.closed).toBe(true);
  });

  it("allows a new foreground after cancellation learns owner admission failed", async () => {
    vi.useFakeTimers();
    const rejectedPort = new DelayedLeasePort(
      10_001,
      true,
      true,
      0,
      false,
      null,
      "IndexedDB admission rejected",
    );
    const retryPort = new DelayedLeasePort(0);
    let workerCount = 0;
    vi.stubGlobal(
      "SharedWorker",
      class {
        // The first start asks two more times while no answer comes.
        readonly port = [rejectedPort, silentPort(), silentPort(), retryPort][workerCount++]!;
      },
    );
    const options = { dbName: "cancelled-owner-admission", storageOwner: "owner" };

    const first = SharedBrowserForegroundNodeLease.acquire(options);
    const firstRejected = expect(first).rejects.toThrow("did not issue a foreground node lease");
    await vi.advanceTimersByTimeAsync(10_000);
    await firstRejected;
    await vi.runAllTimersAsync();
    expect(rejectedPort.closed).toBe(true);

    // Receiving the terminal cancellation reply clears the per-root cleanup
    // coalescer. The next foreground gets a new port instead of a permanent
    // "cleanup is still pending" rejection.
    const retry = SharedBrowserForegroundNodeLease.acquire(options);
    await vi.runAllTimersAsync();
    const lease = await retry;
    expect(workerCount).toBe(4);
    const retired = lease.retire();
    await vi.runAllTimersAsync();
    await retired;
  });

  it("skips a closing worker generation before issuing a durable lease request", async () => {
    vi.useFakeTimers();
    const closingPort = new DelayedLeasePort(0, true, true, 0, true);
    const successorPort = new DelayedLeasePort(0, true, true);
    const workerNames: string[] = [];
    let workerCount = 0;
    vi.stubGlobal(
      "SharedWorker",
      class {
        readonly port = ++workerCount === 1 ? closingPort : successorPort;

        constructor(_url: URL, options: { name: string }) {
          workerNames.push(options.name);
        }
      },
    );

    const acquiring = SharedBrowserForegroundNodeLease.acquire({
      dbName: "closing-generation-root",
      storageOwner: "owner",
    });
    await vi.runAllTimersAsync();
    const lease = await acquiring;

    expect(closingPort.sent).toEqual([
      expect.objectContaining({ type: "probe-foreground-node-lease-worker" }),
    ]);
    expect(successorPort.sent).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ type: "probe-foreground-node-lease-worker" }),
        expect.objectContaining({ type: "acquire-foreground-node-lease" }),
      ]),
    );
    expect(workerNames[0]).toContain(":generation-0");
    expect(workerNames[1]).toContain(":generation-1");

    const retired = lease.retire();
    await vi.runAllTimersAsync();
    await retired;
  });

  it("retries a safely classified physical-owner busy lease without advancing generations", async () => {
    vi.useFakeTimers();
    const busyPort = new DelayedLeasePort(0, true, true, 0, false, "owner is releasing");
    const readyPort = new DelayedLeasePort(0);
    const workerNames: string[] = [];
    let workerCount = 0;
    vi.stubGlobal(
      "SharedWorker",
      class {
        readonly port = ++workerCount === 1 ? busyPort : readyPort;

        constructor(_url: URL, options: { name: string }) {
          workerNames.push(options.name);
        }
      },
    );

    const acquiring = SharedBrowserForegroundNodeLease.acquire({
      dbName: "busy-physical-owner-root",
      storageOwner: "owner",
    });
    await vi.runAllTimersAsync();
    const lease = await acquiring;

    expect(workerNames).toHaveLength(2);
    expect(workerNames[0]).toContain(":generation-0");
    expect(workerNames[1]).toContain(":generation-0");
    expect(busyPort.closed).toBe(true);
    expect(readyPort.closed).toBe(false);

    const retired = lease.retire();
    await vi.runAllTimersAsync();
    await retired;
  });

  it("names a worker that keeps the store, and whether it still does", async () => {
    vi.useFakeTimers();
    vi.stubGlobal(
      "SharedWorker",
      class {
        readonly port = new DelayedLeasePort(0, true, true, 0, false, "owned by another realm");
      },
    );
    let query = async () => ({ held: [{ name: "jazz:browser-physical-database:kept-root" }] });
    vi.stubGlobal("navigator", { locks: { query: () => query() } });

    const acquiring = SharedBrowserForegroundNodeLease.acquire({
      dbName: "kept-root",
      storageOwner: "owner",
    }).catch((error: unknown) => error);
    await vi.runAllTimersAsync();
    const error = await acquiring;
    expect(isStoreHeldByAnotherTabError(error)).toBe(true);
    if (!heldByAnotherWorker(error)) throw error;

    let released: boolean | undefined;
    void otherWorkerReleased(error, () => false).then((answer) => (released = answer));
    await vi.advanceTimersByTimeAsync(5_000);
    expect(released).toBeUndefined();
    // A page the browser is putting away gets no answer: that isn't a release.
    query = async () => {
      throw new DOMException("not fully active", "InvalidStateError");
    };
    await vi.advanceTimersByTimeAsync(5_000);
    expect(released).toBeUndefined();
    query = async () => ({ held: [{ name: "jazz:browser-physical-database:other-root" }] });
    await vi.advanceTimersByTimeAsync(1_000);
    expect(released).toBe(true);
  });

  it("rejects readiness when an alive runtime never finishes its five-minute startup grace", async () => {
    vi.useFakeTimers();
    const port = new ScriptedRuntimePort((message) => {
      if (message.type === "connect-runtime") port.emit({ type: "worker-alive" });
    });
    vi.stubGlobal(
      "SharedWorker",
      class {
        readonly port = port;
      },
    );
    const runtime = {
      connectUpstreamPeer: () => ({ recvWireFrames: () => [] }),
      onPeerTransportWork: () => () => undefined,
      onLocalSettlementChange: () => () => undefined,
      progressPeerTransport: async () => undefined,
      retirePeerTransport: async () => undefined,
      reportRemoteServerTransportError: vi.fn(),
      reportRemoteMutationError: vi.fn(),
      flushLocalSettlements: async () => undefined,
    };
    const callbacks = {
      onAuthFailure: vi.fn(),
      onAuthRestored: vi.fn(),
      onExplicitOfflineChange: vi.fn(),
      onFailure: vi.fn(),
      onStorageReset: vi.fn(),
      onStorageInvalidated: vi.fn(),
    };
    const connection = new SharedBrowserWorkerConnection(
      runtime as never,
      {
        schema: {},
        dbName: "runtime-startup-grace-root",
        author: new Uint8Array(16),
        initialSyncFlushEvery: 1,
        appId: "app",
        storageOwner: "owner",
        authSessionKey: "scope-a",
        authJson: "{}",
        sessionClaims: {},
      },
      "runtime-fingerprint",
      callbacks,
    );
    let outcome = "pending";
    void connection.ready().then(
      () => {
        outcome = "resolved";
      },
      () => {
        outcome = "rejected";
      },
    );

    try {
      await vi.advanceTimersByTimeAsync(5 * 60 * 1_000);
      expect(outcome).toBe("rejected");
      await expect(connection.ready()).rejects.toBeInstanceOf(BrowserWorkerUnresponsiveError);
    } finally {
      // Release the stalled baseline only after observing public readiness.
      // This terminal reply also completes retained timeout cleanup.
      port.emit({
        type: "runtime-error",
        error: { name: "Error", message: "Runtime fixture finished" },
      });
      await connection.shutdown();
    }
  });

  it("admits a healthy runtime that initializes beyond the old one-second probe", async () => {
    vi.useFakeTimers();
    const { connection, port, sent } = runtimeBootstrapFixture();
    await vi.advanceTimersByTimeAsync(1_100);
    port.emit({ type: "runtime-ready" });
    await expect(connection.ready()).resolves.toBeUndefined();
    const shutdown = connection.shutdown();
    await vi.advanceTimersByTimeAsync(0);
    // The follower has finished admission and owns normal close acknowledgement.
    port.emit({ type: "result", id: sent.find((message) => message.type === "close")?.id });
    await shutdown;
    expect(port.closed).toBe(true);
  });

  it("connects before its runtime exists and asks the worker to attach it once it does", async () => {
    let made!: () => void;
    const runtimeMade = new Promise<never>((resolve) => (made = resolve as () => void));
    const { connection, port, sent } = runtimeBootstrapFixture(0, runtimeMade);
    expect(sent.find((message) => message.type === "connect-runtime")).toMatchObject({
      attachWhenAsked: true,
    });
    port.emit({ type: "runtime-prepared" });
    await Promise.resolve();
    await Promise.resolve();
    // Nothing to attach yet: the worker holds the admission meanwhile.
    expect(sent.map((message) => message.type)).not.toContain("attach-runtime");
    made();
    await vi.waitFor(() => expect(sent.map((message) => message.type)).toContain("attach-runtime"));
    port.emit({ type: "runtime-ready" });
    await expect(connection.ready()).resolves.toBeUndefined();
    const shutdown = connection.shutdown();
    await Promise.resolve();
    port.emit({ type: "result", id: sent.find((message) => message.type === "close")?.id });
    await shutdown;
  });

  it("names its page lock to the worker only once it holds it", async () => {
    // The worker waits on the lock to notice a page that went away. Asked for
    // before the tab holds it, the worker would be granted it and drop a live
    // tab, so the tab names it only after its own grant.
    let grant!: () => void;
    const requests: Array<{ name: string; release?: Promise<unknown> }> = [];
    vi.stubGlobal("navigator", {
      locks: {
        request: (name: string, callback: () => Promise<unknown>) => {
          const request: { name: string; release?: Promise<unknown> } = { name };
          requests.push(request);
          return new Promise((resolve) => {
            grant = () => {
              request.release = callback();
              void request.release.then(resolve);
            };
          });
        },
      },
    });
    try {
      const { connection, port, sent } = runtimeBootstrapFixture();
      // The tab asks for its lock as it connects, without waiting for it.
      expect(requests).toHaveLength(1);
      expect(sent.some((message) => message.type === "connect-runtime")).toBe(true);
      port.emit({ type: "runtime-ready" });
      await expect(connection.ready()).resolves.toBeUndefined();
      const announced = () =>
        sent.filter((message) => message.type === "liveness-lock") as Array<{ name?: string }>;
      await Promise.resolve();
      expect(announced()).toEqual([]);
      grant();
      await vi.waitFor(() =>
        expect(announced()).toEqual([expect.objectContaining({ name: requests[0]!.name })]),
      );
      const shutdown = connection.shutdown();
      await Promise.resolve();
      port.emit({ type: "result", id: sent.find((message) => message.type === "close")?.id });
      await shutdown;
      // Shutting down lets go of the lock.
      await expect(requests[0]!.release).resolves.toBeUndefined();
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("lets go of its page lock and detaches at once when the page leaves for the back/forward cache", async () => {
    // Firefox caches no page that holds a Web Lock, and the worker would
    // count a cached page as a live tab.
    const requests: Array<{ name: string; release?: Promise<unknown> }> = [];
    const storage = new Map<string, string>();
    vi.stubGlobal("localStorage", {
      getItem: (key: string) => storage.get(key) ?? null,
      setItem: (key: string, value: string) => void storage.set(key, value),
    });
    vi.stubGlobal("navigator", {
      locks: {
        request: (name: string, callback: () => Promise<unknown>) => {
          const request: { name: string; release?: Promise<unknown> } = { name };
          requests.push(request);
          request.release = callback();
          return request.release;
        },
      },
    });
    try {
      const { connection, port, sent } = runtimeBootstrapFixture();
      port.emit({ type: "runtime-ready" });
      await expect(connection.ready()).resolves.toBeUndefined();
      await vi.waitFor(() =>
        expect(sent.some((message) => message.type === "liveness-lock")).toBe(true),
      );
      sent.length = 0;
      expect(connection.leaveForPageCache()).toBe(true);
      // A close that wants no reply: nothing for the worker to post to a cached page.
      expect(sent).toEqual([{ type: "close", releaseContext: true }]);
      expect(port.closed).toBe(true);
      await expect(requests[0]!.release).resolves.toBeUndefined();
      expect(connection.leaveForPageCache()).toBe(false);
      expect(connection.storeChangedSinceLeaving()).toBe(false);
      // Another tab resets the store meanwhile.
      storage.clear();
      expect(connection.storeChangedSinceLeaving()).toBe(true);
      // Closed already: shutdown waits for nothing.
      await connection.shutdown();
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("keeps its connection and its lock without localStorage to tell a reset store on return", async () => {
    vi.stubGlobal("localStorage", undefined);
    try {
      const { connection, port, sent } = runtimeBootstrapFixture();
      port.emit({ type: "runtime-ready" });
      await expect(connection.ready()).resolves.toBeUndefined();
      expect(connection.leaveForPageCache()).toBe(false);
      expect(port.closed).toBe(false);
      const shutdown = connection.shutdown();
      await Promise.resolve();
      port.emit({ type: "result", id: sent.find((message) => message.type === "close")?.id });
      await shutdown;
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("keeps a connection still being admitted when the page leaves", async () => {
    const { connection, port, sent } = runtimeBootstrapFixture();
    expect(connection.leaveForPageCache()).toBe(false);
    expect(port.closed).toBe(false);
    port.emit({ type: "runtime-ready" });
    await expect(connection.ready()).resolves.toBeUndefined();
    const shutdown = connection.shutdown();
    await Promise.resolve();
    port.emit({ type: "result", id: sent.find((message) => message.type === "close")?.id });
    await shutdown;
  });

  it("keeps runtime admission in the same realm when its alive reply is delayed", async () => {
    vi.useFakeTimers();
    const { connection, port, sent } = runtimeBootstrapFixture(1_100);
    await vi.advanceTimersByTimeAsync(1_100);
    expect(sent.filter((message) => message.type === "connect-runtime")).toHaveLength(1);
    expect(sent.filter((message) => message.type === "cancel-runtime-bootstrap")).toHaveLength(0);
    port.emit({ type: "runtime-ready" });
    await expect(connection.ready()).resolves.toBeUndefined();
    const shutdown = connection.shutdown();
    await vi.advanceTimersByTimeAsync(0);
    port.emit({ type: "result", id: sent.find((message) => message.type === "close")?.id });
    await shutdown;
    expect(port.closed).toBe(true);
  });

  it("rejects a silent runtime without opening a competing worker generation", async () => {
    vi.useFakeTimers();
    const { connection, port, sent } = runtimeBootstrapFixture(6 * 60_000);
    const rejected = expect(connection.ready()).rejects.toBeInstanceOf(
      BrowserWorkerUnresponsiveError,
    );
    await vi.advanceTimersByTimeAsync(5 * 60_000);
    await rejected;
    expect(sent.filter((message) => message.type === "connect-runtime")).toHaveLength(1);
    expect(sent.filter((message) => message.type === "cancel-runtime-bootstrap")).toHaveLength(1);
    port.emit({ type: "runtime-bootstrap-cancelled" });
    await connection.shutdown();
    expect(port.closed).toBe(true);
  });

  it("does not restart the startup budget when the first alive reply arrives late", async () => {
    vi.useFakeTimers();
    const { connection, port, sent } = runtimeBootstrapFixture(299_000);
    let outcome = "pending";
    void connection.ready().then(
      () => {
        outcome = "ready";
      },
      () => {
        outcome = "failed";
      },
    );
    await vi.advanceTimersByTimeAsync(299_000);
    expect(outcome).toBe("pending");
    await vi.advanceTimersByTimeAsync(1_000);
    expect(outcome).toBe("failed");
    await expect(connection.ready()).rejects.toBeInstanceOf(BrowserWorkerUnresponsiveError);
    expect(sent.filter((message) => message.type === "connect-runtime")).toHaveLength(1);
    expect(sent.filter((message) => message.type === "cancel-runtime-bootstrap")).toHaveLength(1);
    port.emit({ type: "runtime-bootstrap-cancelled" });
    await connection.shutdown();
    expect(port.closed).toBe(true);
  });

  it("does not let duplicate alive messages extend runtime startup", async () => {
    vi.useFakeTimers();
    const { connection, port, sent } = runtimeBootstrapFixture();
    const rejected = expect(connection.ready()).rejects.toThrow("five minutes");
    await vi.advanceTimersByTimeAsync(299_000);
    port.emit({ type: "worker-alive" });
    await vi.advanceTimersByTimeAsync(1_000);
    await rejected;
    expect(sent.filter((message) => message.type === "cancel-runtime-bootstrap")).toHaveLength(1);
    await connection.shutdown();
    expect(port.closed).toBe(false);
    port.emit({ type: "runtime-bootstrap-cancelled" });
    expect(port.closed).toBe(true);
  });

  it("settles shutdown without a cancellation ack and releases a late attached peer", async () => {
    vi.useFakeTimers();
    const { connection, port, sent } = runtimeBootstrapFixture();
    const rejected = expect(connection.ready()).rejects.toThrow("closed");
    await connection.shutdown();
    await rejected;
    await connection.shutdown();
    expect(sent.filter((message) => message.type === "cancel-runtime-bootstrap")).toHaveLength(1);
    expect(port.closed).toBe(false);
    port.emit({ type: "runtime-ready" });
    expect(sent).toContainEqual({ type: "close", id: 0, releaseContext: true });
    expect(port.closed).toBe(false);
    port.emit({ type: "result", id: 0 });
    expect(port.closed).toBe(true);
    const settledCount = sent.length;
    port.emit({ type: "runtime-ready" });
    expect(sent).toHaveLength(settledCount);
  });

  it("gives a suspended page fresh startup grace before expiring a delayed timer", async () => {
    vi.useFakeTimers();
    const { connection, port } = runtimeBootstrapFixture();
    let outcome = "pending";
    void connection.ready().then(
      () => {
        outcome = "ready";
      },
      () => {
        outcome = "failed";
      },
    );
    // Advance wall time without running scheduled tasks: the first resumed
    // task must not treat time spent asleep as evidence of worker failure.
    vi.setSystemTime(Date.now() + 10 * 60_000);
    await vi.advanceTimersByTimeAsync(1_000);
    expect(outcome).toBe("pending");
    await vi.advanceTimersByTimeAsync(299_000);
    expect(outcome).toBe("pending");
    await vi.advanceTimersByTimeAsync(1_000);
    expect(outcome).toBe("failed");
    port.emit({ type: "runtime-bootstrap-cancelled" });
    await connection.shutdown();
  });

  it("asks the new worker when the browser replaced the one it was connecting to", async () => {
    const { connection, port, sent } = runtimeBootstrapFixture();
    const asked = () => sent.filter((message) => message.type === "connect-runtime").length;
    port.emit({ type: "worker-connected" });
    expect(asked()).toBe(1);
    port.emit({ type: "worker-connected" });
    await vi.waitFor(() => expect(asked()).toBe(2));
    port.emit({ type: "worker-connected" });
    port.emit({ type: "runtime-ready" });
    await expect(connection.ready()).resolves.toBeUndefined();
    expect(asked()).toBe(2);
  });

  it("asks again, and once more, when the worker it knew ended before any answer", async () => {
    const { port, sent, connection, connectAnother } = runtimeBootstrapFixture();
    const name = `test-worker-lock-${crypto.randomUUID()}`;
    let end!: () => void;
    const ended = new Promise<void>((resolve) => (end = resolve));
    await new Promise<void>((resolve) => {
      void navigator.locks.request(name, () => {
        resolve();
        return ended;
      });
    });
    port.emit({ type: "worker-connected" });
    port.emit({ type: "worker-lock", name });
    port.emit({ type: "runtime-ready" });
    await connection.ready();
    const asked = () => sent.filter((message) => message.type === "connect-runtime").length;
    const second = connectAnother();
    expect(asked()).toBe(2);
    end();
    await vi.waitFor(() => expect(asked()).toBe(4), { timeout: 5_000 });
    port.emit({ type: "worker-connected" });
    port.emit({ type: "runtime-ready" });
    await expect(second.ready()).resolves.toBeUndefined();
    expect(asked()).toBe(4);
  });

  it("moves a runtime bootstrap out of an inspector-terminating realm", async () => {
    const dbName = "runtime-closing-root";
    const workers: Array<{ name: string; port: ScriptedRuntimePort }> = [];
    const generationStorage = new Map<string, string>();
    vi.stubGlobal("localStorage", {
      getItem: (key: string) => generationStorage.get(key) ?? null,
      setItem: (key: string, value: string) => generationStorage.set(key, value),
    });
    vi.stubGlobal(
      "SharedWorker",
      class {
        readonly port: ScriptedRuntimePort;

        constructor(_url: URL, options: { name: string }) {
          const index = workers.length;
          this.port = new ScriptedRuntimePort((message) => {
            if (message.type === "connect-runtime") {
              this.port.emit(index === 0 ? { type: "worker-closing" } : { type: "runtime-ready" });
            } else if (message.type === "init" || message.type === "close") {
              this.port.emit({ type: "result", id: message.id });
            }
          });
          workers.push({ name: options.name, port: this.port });
        }
      },
    );
    const runtime = {
      connectUpstreamPeer: () => ({ recvWireFrames: () => [] }),
      onPeerTransportWork: () => () => undefined,
      onLocalSettlementChange: () => () => undefined,
      progressPeerTransport: async () => undefined,
      retirePeerTransport: async () => undefined,
      reportRemoteServerTransportError: vi.fn(),
      reportRemoteMutationError: vi.fn(),
      flushLocalSettlements: async () => undefined,
    };
    const callbacks = {
      onAuthFailure: vi.fn(),
      onAuthRestored: vi.fn(),
      onExplicitOfflineChange: vi.fn(),
      onFailure: vi.fn(),
      onStorageReset: vi.fn(),
      onStorageInvalidated: vi.fn(),
    };

    const connection = new SharedBrowserWorkerConnection(
      runtime as never,
      {
        schema: {},
        dbName,
        author: new Uint8Array(16),
        initialSyncFlushEvery: 1,
        appId: "app",
        storageOwner: "owner",
        authSessionKey: "scope-a",
        authJson: "{}",
        sessionClaims: {},
      },
      "runtime-fingerprint",
      callbacks,
    );

    await expect(connection.ready()).resolves.toBeUndefined();
    expect(workers.map((worker) => worker.name)).toEqual([
      expect.stringContaining(":generation-0"),
      expect.stringContaining(":generation-1"),
    ]);
    expect(workers[0]?.port.closed).toBe(true);
    await connection.shutdown();
    expect(workers[1]?.port.closed).toBe(true);
  });

  it("does not advance generations when a healthy busy worker delays its probe", async () => {
    vi.useFakeTimers();
    const delayedHealthyPort = new DelayedLeasePort(0, true, true, 1_100);
    const workerNames: string[] = [];
    vi.stubGlobal(
      "SharedWorker",
      class {
        readonly port = delayedHealthyPort;

        constructor(_url: URL, options: { name: string }) {
          workerNames.push(options.name);
        }
      },
    );

    const acquiring = SharedBrowserForegroundNodeLease.acquire({
      dbName: "busy-healthy-generation-root",
      storageOwner: "owner",
    });
    await vi.advanceTimersByTimeAsync(1_100);
    await vi.runAllTimersAsync();
    const lease = await acquiring;

    expect(workerNames).toHaveLength(1);
    expect(workerNames[0]).toContain(":generation-0");
    expect(delayedHealthyPort.sent).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ type: "probe-foreground-node-lease-worker" }),
        expect.objectContaining({ type: "acquire-foreground-node-lease" }),
      ]),
    );

    const retired = lease.retire();
    await vi.runAllTimersAsync();
    await retired;
  });

  it("opens again behind a wedged cancellation cleanup, up to a limit", async () => {
    vi.useFakeTimers();
    const ports: DelayedLeasePort[] = [];
    let wedged = true;
    vi.stubGlobal(
      "SharedWorker",
      class {
        readonly port = wedged ? new DelayedLeasePort(10_001, false) : new DelayedLeasePort(0);
        constructor() {
          ports.push(this.port);
        }
      },
    );
    const options = { dbName: "wedged-cleanup-root", storageOwner: "owner" };

    // Each start asks three times. A gone worker never acknowledges a
    // cancellation, so the page may start again all the same.
    for (let start = 1; start <= 4; start += 1) {
      const failed = expect(SharedBrowserForegroundNodeLease.acquire(options)).rejects.toThrow(
        "did not issue a foreground node lease",
      );
      await vi.advanceTimersByTimeAsync(10_000);
      await failed;
      expect(ports).toHaveLength(3 * start);
    }
    await expect(SharedBrowserForegroundNodeLease.acquire(options)).rejects.toThrow(
      "cancellation cleanup is still pending",
    );
    expect(ports).toHaveLength(12);
    expect(ports.every((port) => !port.closed)).toBe(true);

    ports[0]!.acknowledgeCancellationNow();
    expect(ports[0]!.closed).toBe(true);
    wedged = false;
    const recovered = SharedBrowserForegroundNodeLease.acquire(options);
    await vi.runAllTimersAsync();
    const retired = (await recovered).retire();
    await vi.runAllTimersAsync();
    await retired;
    expect(ports).toHaveLength(13);
    for (const port of ports) port.acknowledgeCancellationNow();
  });

  it("does not let a concurrent successful admission clear another timeout cleanup", async () => {
    vi.useFakeTimers();
    const timedOutPort = new DelayedLeasePort(10_001, false);
    // This response lands at exactly the first admission's deadline, after
    // its timeout callback but before this admission's own deadline.
    const concurrentSuccessPort = new DelayedLeasePort(9_999, true);
    const retryPort = new DelayedLeasePort(0, true);
    let workerCount = 0;
    vi.stubGlobal(
      "SharedWorker",
      class {
        // Each of the two starts asks two more times while no answer comes.
        readonly port =
          ++workerCount === 1
            ? timedOutPort
            : workerCount === 2
              ? concurrentSuccessPort
              : workerCount <= 6
                ? silentPort()
                : retryPort;
      },
    );
    const options = { dbName: "concurrent-timeout-root", storageOwner: "owner" };

    const first = SharedBrowserForegroundNodeLease.acquire(options);
    const firstRejected = expect(first).rejects.toThrow("did not issue a foreground node lease");
    await vi.advanceTimersByTimeAsync(1);
    const second = SharedBrowserForegroundNodeLease.acquire(options);
    await vi.advanceTimersByTimeAsync(9_999);
    await firstRejected;
    const secondLease = await second;

    // The successful second admission did not own the first timeout's cleanup:
    // that port stays open until its worker has retired a possible late lease.
    expect(timedOutPort.closed).toBe(false);
    expect(workerCount).toBe(6);

    timedOutPort.acknowledgeCancellationNow();
    expect(timedOutPort.closed).toBe(true);
    const retried = SharedBrowserForegroundNodeLease.acquire(options);
    await vi.runAllTimersAsync();
    const retriedLease = await retried;
    expect(workerCount).toBe(7);

    const retiredSecond = secondLease.retire();
    const retiredRetry = retriedLease.retire();
    await vi.runAllTimersAsync();
    await Promise.all([retiredSecond, retiredRetry]);
  });

  it("keeps foreground leases and runtime admission in one physical realm", () => {
    const dbName = "physical-root";

    // A foreground lease is acquired before the complete runtime config is
    // assembled. Its worker identity must therefore depend only on the
    // physical root and worker assets, not on a separately supplied auth
    // scope. The IndexedDB owner marker performs that admission inside this
    // single realm.
    const leaseWorker = createBrowserSharedWorkerBaseName(undefined, dbName);
    const runtimeWorker = createBrowserSharedWorkerBaseName(undefined, dbName);

    expect(leaseWorker).toBe(runtimeWorker);
    expect(leaseWorker).toContain(dbName);
    expect(leaseWorker).not.toContain("authSessionKey");
  });

  it("keeps incompatible worker assets in separate realms", () => {
    const dbName = "physical-root";
    const current = createBrowserSharedWorkerBaseName(
      { wasmUrl: "https://assets.test/current.wasm", wasmVersion: "current" },
      dbName,
    );
    const next = createBrowserSharedWorkerBaseName(
      { wasmUrl: "https://assets.test/next.wasm", wasmVersion: "next" },
      dbName,
    );

    expect(current).not.toBe(next);
    expect(current).toContain('"protocolVersion":"jazz-shared-runtime-v3"');
  });
});

/**
 * A SharedWorker whose script never loads, as every engine reports it: the
 * port accepts messages that nothing will ever answer, and the worker object
 * fires `error` (when `failAfterMs` is not null).
 */
function stubUnloadableSharedWorker(failAfterMs: number | null | Array<number | null> = 0) {
  const ports: ScriptedRuntimePort[] = [];
  const urls: string[] = [];
  vi.stubGlobal(
    "SharedWorker",
    class extends EventTarget {
      readonly port = new ScriptedRuntimePort(() => undefined);

      constructor(url: URL | string) {
        super();
        const delay = Array.isArray(failAfterMs) ? failAfterMs[ports.length] : failAfterMs;
        ports.push(this.port);
        urls.push(String(url));
        if (delay !== null && delay !== undefined) {
          setTimeout(() => this.dispatchEvent(new Event("error")), delay);
        }
      }
    },
  );
  return { ports, urls };
}

describe("broker worker that never starts", () => {
  it.each(["every time", "the first time"])(
    "asks only once when the worker can't be created %s",
    async (when) => {
      vi.useFakeTimers();
      let created = 0;
      vi.stubGlobal(
        "SharedWorker",
        class {
          readonly port = new DelayedLeasePort(0);
          constructor() {
            created += 1;
            if (created === 1 || when === "every time") throw new Error("blocked worker URL");
          }
        },
      );
      const rejected = expect(
        SharedBrowserForegroundNodeLease.acquire({
          dbName: `uncreatable-worker-root-${when}`,
          storageOwner: "owner",
        }),
      ).rejects.toThrow("blocked worker URL");
      await vi.advanceTimersByTimeAsync(10_000);
      await rejected;
      expect(created).toBe(1);
    },
  );

  it("rejects the foreground lease as soon as the worker script fails to load", async () => {
    vi.useFakeTimers();
    const { ports } = stubUnloadableSharedWorker(5);

    const acquire = SharedBrowserForegroundNodeLease.acquire({
      dbName: "unloadable-worker-root",
      storageOwner: "owner",
    });
    const rejected = expect(acquire).rejects.toBeInstanceOf(BrowserWorkerScriptLoadError);
    // Well before the ten-second admission timeout.
    await vi.advanceTimersByTimeAsync(10);
    await rejected;
    await expect(acquire).rejects.toThrow(
      "Jazz's browser worker script did not load. Your bundler or server did not serve jazz-tools' dist/worker/jazz-broker-worker.js as JavaScript",
    );
    expect(ports).toHaveLength(1);
    expect(ports[0]!.closed).toBe(true);
  });

  it("names the configured worker URL and the HTML page the server answered with", async () => {
    vi.useFakeTimers();
    stubUnloadableSharedWorker(0);
    const fetched: string[] = [];
    vi.stubGlobal("fetch", async (url: string) => {
      fetched.push(url);
      return new Response("<!doctype html><html></html>", {
        status: 200,
        headers: { "content-type": "text/html; charset=utf-8" },
      });
    });

    const acquire = SharedBrowserForegroundNodeLease.acquire({
      dbName: "html-worker-root",
      storageOwner: "owner",
      runtimeSources: {
        brokerWorkerUrl: "https://app.example/assets/jazz-broker-worker.js",
        wasmVersion: "build-1",
      },
    });
    const rejected = expect(acquire).rejects.toThrow(
      "Jazz's browser worker script https://app.example/assets/jazz-broker-worker.js?jazz-runtime-version=build-1 did not load: the server answered with an HTML page (HTTP 200) instead of JavaScript.",
    );
    await vi.advanceTimersByTimeAsync(1);
    await rejected;
    expect(fetched).toEqual([
      "https://app.example/assets/jazz-broker-worker.js?jazz-runtime-version=build-1",
    ]);
  });

  it("releases a timed-out admission's retained cleanup once the worker reports it never started", async () => {
    vi.useFakeTimers();
    // The load failure arrives only after the admission timeout.
    const { ports } = stubUnloadableSharedWorker([10_500, null, null, 5]);
    const options = { dbName: "late-load-failure-root", storageOwner: "owner" };

    const first = SharedBrowserForegroundNodeLease.acquire(options);
    const firstRejected = expect(first).rejects.toThrow("did not issue a foreground node lease");
    await vi.advanceTimersByTimeAsync(10_000);
    await firstRejected;
    // The worker never answered the probe, so no late lease can exist:
    // nothing is left to retain.
    expect(ports.every((port) => port.closed)).toBe(true);
    const second = SharedBrowserForegroundNodeLease.acquire(options);
    const secondRejected = expect(second).rejects.toBeInstanceOf(BrowserWorkerScriptLoadError);
    await vi.advanceTimersByTimeAsync(10);
    await secondRejected;
  });

  it("rejects runtime readiness at once instead of after the five-minute startup grace", async () => {
    vi.useFakeTimers();
    const { ports } = stubUnloadableSharedWorker(5);
    const onFailure = vi.fn();
    const connection = new SharedBrowserWorkerConnection(
      {
        connectUpstreamPeer: () => ({ recvWireFrames: () => [] }),
        onPeerTransportWork: () => () => undefined,
        onLocalSettlementChange: () => () => undefined,
        progressPeerTransport: async () => undefined,
        retirePeerTransport: async () => undefined,
        reportRemoteServerTransportError: vi.fn(),
        reportRemoteMutationError: vi.fn(),
        flushLocalSettlements: async () => undefined,
      } as never,
      {
        schema: {},
        dbName: "unloadable-runtime-root",
        author: new Uint8Array(16),
        initialSyncFlushEvery: 1,
        appId: "app",
        storageOwner: "owner",
        authSessionKey: "scope",
        authJson: "{}",
        sessionClaims: {},
      },
      "runtime-fingerprint",
      {
        onAuthFailure: vi.fn(),
        onAuthRestored: vi.fn(),
        onExplicitOfflineChange: vi.fn(),
        onFailure,
        onStorageReset: vi.fn(),
        onStorageInvalidated: vi.fn(),
      },
    );

    await vi.advanceTimersByTimeAsync(10);
    await expect(connection.ready()).rejects.toBeInstanceOf(BrowserWorkerScriptLoadError);
    expect(onFailure).toHaveBeenCalledWith(expect.any(BrowserWorkerScriptLoadError));
    expect(ports[0]!.closed).toBe(true);
    await connection.shutdown();
  });

  it("releases a shut-down bootstrap's retained port once its worker reports it never started", async () => {
    vi.useFakeTimers();
    const { ports } = stubUnloadableSharedWorker(50);
    const connection = new SharedBrowserWorkerConnection(
      {
        connectUpstreamPeer: () => ({ recvWireFrames: () => [] }),
        onPeerTransportWork: () => () => undefined,
        onLocalSettlementChange: () => () => undefined,
        progressPeerTransport: async () => undefined,
        retirePeerTransport: async () => undefined,
        reportRemoteServerTransportError: vi.fn(),
        reportRemoteMutationError: vi.fn(),
        flushLocalSettlements: async () => undefined,
      } as never,
      {
        schema: {},
        dbName: "shutdown-unloadable-root",
        author: new Uint8Array(16),
        initialSyncFlushEvery: 1,
        appId: "app",
        storageOwner: "owner",
        authSessionKey: "scope",
        authJson: "{}",
        sessionClaims: {},
      },
      "runtime-fingerprint",
      {
        onAuthFailure: vi.fn(),
        onAuthRestored: vi.fn(),
        onExplicitOfflineChange: vi.fn(),
        onFailure: vi.fn(),
        onStorageReset: vi.fn(),
        onStorageInvalidated: vi.fn(),
      },
    );
    // Shutdown before the failure: the bootstrap keeps its port for an
    // acknowledgement a worker that never ran cannot send.
    await connection.shutdown();
    expect(ports[0]!.closed).toBe(false);
    await vi.advanceTimersByTimeAsync(60);
    expect(ports[0]!.closed).toBe(true);
  });

  it("keeps waiting for a worker that starts, ignoring nothing but load failures", async () => {
    vi.useFakeTimers();
    const port = new DelayedLeasePort(1_100);
    let listened = false;
    vi.stubGlobal(
      "SharedWorker",
      class extends EventTarget {
        readonly port = port;

        override addEventListener(...args: Parameters<EventTarget["addEventListener"]>): void {
          if (args[0] === "error") listened = true;
          super.addEventListener(...args);
        }
      },
    );

    const acquire = SharedBrowserForegroundNodeLease.acquire({
      dbName: "healthy-watched-root",
      storageOwner: "owner",
    });
    await vi.advanceTimersByTimeAsync(1_100);
    const lease = await acquire;
    expect(listened).toBe(true);
    const retired = lease.retire();
    await vi.runAllTimersAsync();
    await retired;
  });
});

describe("broker SharedWorker under the Vite dev server's pre-bundle", () => {
  it("constructs the worker where the dev server resolves the package, for lease and runtime alike", async () => {
    vi.resetModules();
    vi.doMock("../browser-worker-assets.js", async (importOriginal) => ({
      ...(await importOriginal<typeof import("../browser-worker-assets.js")>()),
      browserRuntimeModuleUrl: () =>
        "http://localhost:5173/node_modules/.vite/deps/chunk-7ATA2QW3.js?v=7d09ffa4",
      bundledBrowserWorkerUrl: () =>
        "http://localhost:5173/node_modules/worker/jazz-broker-worker.js",
    }));
    try {
      const connection = await import("./browser-shared-worker-connection.js");
      const urls: string[] = [];
      const names: string[] = [];
      const leasePort = new DelayedLeasePort(0);
      vi.stubGlobal(
        "SharedWorker",
        class {
          readonly port = leasePort;

          constructor(url: URL | string, options: { name: string }) {
            urls.push(String(url));
            names.push(options.name);
          }
        },
      );
      const lease = await connection.SharedBrowserForegroundNodeLease.acquire({
        dbName: "prebundled-root",
        storageOwner: "owner",
      });
      await lease.retire();
      expect(urls).toEqual([
        "http://localhost:5173/@id/jazz-tools/_worker/broker?worker_file&type=module",
      ]);

      const runtimePort = new ScriptedRuntimePort(() => undefined);
      vi.stubGlobal(
        "SharedWorker",
        class {
          readonly port = runtimePort;

          constructor(url: URL | string, options: { name: string }) {
            urls.push(String(url));
            names.push(options.name);
          }
        },
      );
      const runtime = new connection.SharedBrowserWorkerConnection(
        {
          connectUpstreamPeer: () => ({ recvWireFrames: () => [] }),
          onPeerTransportWork: () => () => undefined,
          onLocalSettlementChange: () => () => undefined,
          progressPeerTransport: async () => undefined,
          retirePeerTransport: async () => undefined,
          reportRemoteServerTransportError: vi.fn(),
          reportRemoteMutationError: vi.fn(),
          flushLocalSettlements: async () => undefined,
        } as never,
        {
          schema: {},
          dbName: "prebundled-root",
          author: new Uint8Array(16),
          initialSyncFlushEvery: 1,
          appId: "app",
          storageOwner: "owner",
          authSessionKey: "scope",
          authJson: "{}",
          sessionClaims: {},
        },
        "runtime-fingerprint",
        {
          onAuthFailure: vi.fn(),
          onAuthRestored: vi.fn(),
          onExplicitOfflineChange: vi.fn(),
          onFailure: vi.fn(),
          onStorageReset: vi.fn(),
          onStorageInvalidated: vi.fn(),
        },
      );
      await runtime.shutdown();
      // One realm: same script URL and name for the lease and the runtime.
      expect(urls).toEqual([
        "http://localhost:5173/@id/jazz-tools/_worker/broker?worker_file&type=module",
        "http://localhost:5173/@id/jazz-tools/_worker/broker?worker_file&type=module",
      ]);
      expect(names[1]).toBe(names[0]);
    } finally {
      vi.doUnmock("../browser-worker-assets.js");
      vi.resetModules();
    }
  });
});

describe("broker SharedWorker construction", () => {
  it("has exactly one bundler-visible broker worker construction site (#3801)", async () => {
    // webpack 5 emits one worker chunk, with its own URL, per
    // `new (Shared)Worker(new URL(..., import.meta.url))` expression. The
    // foreground lease and the runtime connection must share one SharedWorker
    // realm (keyed by URL + name), so a second construction site silently
    // splits them and the runtime never starts under webpack.
    const { readdir, readFile } = await import("node:fs/promises");
    const { join } = await import("node:path");
    const { fileURLToPath } = await import("node:url");
    const srcRoot = fileURLToPath(new URL("../..", import.meta.url));
    const constructionSite = /new\s+(?:Shared)?Worker\s*\(\s*new\s+URL\s*\(\s*["'`]([^"'`]+)["'`]/g;

    const sites: string[] = [];
    // Walk by hand so dot-directories are never entered: concurrent tests
    // create and delete scratch roots under src/.test-tmp, and a recursive
    // readdir racing with them fails with ENOENT.
    const pending = [srcRoot];
    while (pending.length > 0) {
      const dir = pending.pop()!;
      for (const entry of await readdir(dir, { withFileTypes: true })) {
        if (entry.name.startsWith(".")) continue;
        const path = join(dir, entry.name);
        if (entry.isDirectory()) {
          pending.push(path);
          continue;
        }
        if (!entry.isFile() || !/\.(?:ts|tsx|js|mjs)$/.test(entry.name)) continue;
        if (/\.test\.|\.spec\./.test(entry.name)) continue;
        const source = await readFile(path, "utf8");
        for (const match of source.matchAll(constructionSite)) {
          if (match[1]!.includes("jazz-broker-worker")) sites.push(path);
        }
      }
    }

    expect(sites).toEqual([expect.stringMatching(/browser-shared-worker-connection\.ts$/)]);
  });
});
