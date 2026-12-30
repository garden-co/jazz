import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { JazzClient } from "../client.js";
import { SharedBrowserForegroundNodeLease } from "../native-runtime/browser-shared-worker-connection.js";
import { NativeRuntimeAdapter } from "../native-runtime/native-runtime-adapter.js";
import {
  BROWSER_STORE_HELD_BY_ANOTHER_SIGN_IN,
  BROWSER_STORE_HELD_BY_ANOTHER_BUILD,
  BrowserWorkerUnresponsiveError,
} from "../native-runtime/browser-worker-protocol.js";
import type { BrowserWorkerConnection, BrowserWorkerConnectionContext } from "../runtime-source.js";
import { BrowserConnectionManager } from "./browser-connection-manager.js";
import { isStoreHeldByAnotherTabError } from "../store-held-by-another-tab-error.js";
import type { DbForConnection } from "./types.js";
import type { RemoteLinkState } from "../remote-link-state.js";
import type { LinkStatus } from "../sync-status.js";
import { pageCacheForTest } from "../page-cache.js";
import { browserBuildId, setNewerBuildHandler } from "../newer-build-reload.js";

function deferred() {
  let resolve!: () => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<void>((resolvePromise, rejectPromise) => {
    resolve = resolvePromise;
    reject = rejectPromise;
  });
  return { promise, resolve, reject };
}

async function foregroundLeaseFixture() {
  const messages: string[] = [];
  const leaseEvents = new EventTarget();
  const emit = (data: unknown) => leaseEvents.dispatchEvent(new MessageEvent("message", { data }));
  const finishStarted = deferred();
  let acknowledgeFinish = false;
  let liveClientAtRetirement: boolean | undefined;
  let clientLive = false;
  const port = Object.assign(leaseEvents, {
    start() {},
    close: vi.fn(),
    postMessage(message: { type: string; attemptId?: string }) {
      messages.push(message.type);
      if (message.type === "probe-foreground-node-lease-worker") {
        emit({ type: "foreground-node-lease-worker-alive", attemptId: message.attemptId });
      } else if (message.type === "acquire-foreground-node-lease") {
        emit({
          type: "foreground-node-lease-ready",
          leaseId: "00000000-0000-4000-8000-000000000002",
          node: new Uint8Array(16),
          confirmedTxTime: "0",
        });
      } else {
        if (message.type === "retire-foreground-node-lease") liveClientAtRetirement = clientLive;
        finishStarted.resolve();
        if (acknowledgeFinish) emit({ type: "foreground-node-lease-result" });
      }
    },
  });
  const lease = await SharedBrowserForegroundNodeLease.acquireFromPort(
    port as unknown as MessagePort,
    { dbName: "terminal-lease-controls", storageOwner: "owner" },
  );
  return {
    lease,
    port,
    messages,
    finishStarted,
    acknowledge: () => emit({ type: "foreground-node-lease-result" }),
    allowFinish: () => {
      acknowledgeFinish = true;
    },
    setClientLive: (live: boolean) => {
      clientLive = live;
    },
    liveClientAtRetirement: () => liveClientAtRetirement,
  };
}

async function leasedManagerFixture(
  admissionError?: Error,
  inspectorAttachment = false,
  admission?: Promise<void>,
) {
  const leaseFixture = await foregroundLeaseFixture();
  const { lease } = leaseFixture;
  const connection: BrowserWorkerConnection = {
    ready: vi.fn(
      () => admission ?? (admissionError ? Promise.reject(admissionError) : Promise.resolve()),
    ),
    waitForServerConnection: vi.fn(async () => undefined),
    waitForPendingWrites: vi.fn(async () => undefined),
    updateAuth: vi.fn(async () => undefined),
    disconnect: vi.fn(async () => undefined),
    reconnect: vi.fn(async () => undefined),
    deleteStorage: vi.fn(async () => undefined),
    flushLocal: vi.fn(async () => undefined),
    openInspectorControlPort: vi.fn(async () => ({}) as MessagePort),
    shutdown: vi.fn(async () => undefined),
  };
  const client = {
    onMutationError: vi.fn(),
    getRuntime: () => undefined,
    discard: vi.fn(() => {
      leaseFixture.setClientLive(false);
    }),
  } as unknown as JazzClient;
  let onFailure!: BrowserWorkerConnectionContext["onFailure"];
  const contexts: BrowserWorkerConnectionContext[] = [];
  const disposeTelemetry = vi.fn();
  const createClient = vi.fn(() => {
    leaseFixture.setClientLive(true);
    return client;
  });
  const createConnection = vi.fn((context: BrowserWorkerConnectionContext) => {
    contexts.push(context);
    onFailure = context.onFailure;
    return { ...connection };
  });
  const host = {
    config: {
      serverUrl: "https://example.test",
      telemetryCollectorUrl: "https://example.test/telemetry",
      runtimeSources: inspectorAttachment
        ? {
            inspectorBinding: {
              appId: "app",
              physicalDbName: "root",
              authSessionKey: "session",
              storageOwner: "owner",
            },
          }
        : undefined,
    },
    phase: "open" as DbForConnection["phase"],
    draining: false,
    runtimeSource: {
      acquireBrowserForegroundNodeLease: vi.fn(async () => lease),
      createClient,
      installTelemetry: () => disposeTelemetry,
      createBrowserWorkerConnection: createConnection,
    },
    markUnauthenticated: vi.fn(),
    clearAuthError: vi.fn(),
    onMutationError: vi.fn(),
    clearAuthenticatedInspectorLocalReads: vi.fn(),
  };
  const manager = new BrowserConnectionManager(host as unknown as DbForConnection);
  await manager.start();
  manager.getClient({});
  if (!admissionError && !admission) await manager.ensureReady("runtime");
  return {
    manager,
    host,
    ...leaseFixture,
    contexts,
    connection,
    client,
    disposeTelemetry,
    createClient,
    createConnection,
    fail: (error: Error) => onFailure(error),
  };
}

describe("BrowserConnectionManager automatic worker recovery", () => {
  it("releases the predecessor lease when shutdown starts before replacement readiness", async () => {
    vi.useFakeTimers();
    const fixture = await leasedManagerFixture();
    const admission = deferred();
    const quiesce = vi.fn(async () => 42n);
    const runtime = Object.assign(Object.create(NativeRuntimeAdapter.prototype), {
      quiesceForegroundTxTimeHighWater: quiesce,
    }) as NativeRuntimeAdapter;
    Object.defineProperty(fixture.lease, "workerRealmId", { value: "predecessor" });
    fixture.connection.getWorkerRealmId = () => "successor";
    vi.spyOn(fixture.client, "getRuntime").mockReturnValue(runtime);
    vi.mocked(fixture.connection.ready).mockImplementation(() => admission.promise);
    vi.mocked(fixture.connection.flushLocal).mockImplementation(() => admission.promise);
    const release = vi.spyOn(fixture.lease, "releaseAfterWorkerReplacement");
    const returnLease = vi.spyOn(fixture.lease, "returnWithHighWater").mockResolvedValue();
    try {
      fixture.fail(new BrowserWorkerUnresponsiveError("predecessor stopped responding"));
      await vi.advanceTimersByTimeAsync(250);
      expect(fixture.createConnection).toHaveBeenCalledTimes(2);
      fixture.host.phase = "closing";
      const shutdown = fixture.manager.shutdown();
      admission.resolve();
      await shutdown;
      expect(quiesce).toHaveBeenCalledOnce();
      expect(release).toHaveBeenCalledExactlyOnceWith(expect.any(Error));
      expect(quiesce.mock.invocationCallOrder[0]).toBeLessThan(
        release.mock.invocationCallOrder[0]!,
      );
      expect(returnLease).not.toHaveBeenCalled();
      expect(fixture.port.close).toHaveBeenCalledOnce();
    } finally {
      admission.resolve();
      fixture.allowFinish();
      fixture.host.phase = "closing";
      await fixture.manager.shutdown().catch(() => undefined);
      vi.useRealTimers();
    }
  });

  it.each(["online", "explicitly offline", "without a server"])(
    "replaces a dead follower and preserves the foreground runtime %s",
    async (mode) => {
      vi.useFakeTimers();
      const fixture = await leasedManagerFixture();
      try {
        if (mode === "explicitly offline") await fixture.manager.disconnect();
        if (mode === "without a server")
          Object.assign(fixture.host.config, { serverUrl: undefined });
        const error = new BrowserWorkerUnresponsiveError("worker stopped responding");
        const originalFailure = fixture.contexts[0]!.onFailure;
        originalFailure(error);
        originalFailure(error);
        await expect(fixture.manager.ensureReady("runtime")).rejects.toBe(error);
        await vi.advanceTimersByTimeAsync(250);
        await expect(fixture.manager.ensureReady("runtime")).resolves.toBeUndefined();
        expect(fixture.createConnection).toHaveBeenCalledTimes(2);
        expect(fixture.createClient).toHaveBeenCalledOnce();
        expect(fixture.manager.getClient({})).toBe(fixture.client);
        expect(fixture.client.discard).not.toHaveBeenCalled();
        expect(fixture.host.runtimeSource.acquireBrowserForegroundNodeLease).toHaveBeenCalledOnce();
        expect(fixture.connection.reconnect).not.toHaveBeenCalled();
        expect(fixture.connection.waitForServerConnection).not.toHaveBeenCalled();
        expect(fixture.manager.isExplicitlyOffline()).toBe(mode === "explicitly offline");
        originalFailure(error);
        await vi.advanceTimersByTimeAsync(60_000);
        expect(fixture.createConnection).toHaveBeenCalledTimes(2);
        await expect(fixture.manager.ensureReady("runtime")).resolves.toBeUndefined();
      } finally {
        fixture.allowFinish();
        fixture.host.phase = "closing";
        await fixture.manager.shutdown().catch(() => undefined);
        vi.useRealTimers();
      }
    },
  );

  it("keeps recovering the worker while the Db drains for a graceful shutdown, and stops once teardown starts", async () => {
    vi.useFakeTimers();
    const fixture = await leasedManagerFixture();
    try {
      // A sign-out waits for its writes to upload: the worker connection
      // must recover for that, and stay usable if the wait fails.
      fixture.host.draining = true;
      fixture.fail(new BrowserWorkerUnresponsiveError("worker gone mid-drain"));
      await vi.advanceTimersByTimeAsync(250);
      expect(fixture.createConnection).toHaveBeenCalledTimes(2);
      // The drain failed (offline): the Db is plainly open again.
      fixture.host.draining = false;
      await expect(fixture.manager.ensureReady("runtime")).resolves.toBeUndefined();
      expect(fixture.manager.getClient({})).toBe(fixture.client);

      // Teardown is final: a failure then is not recovered.
      fixture.host.phase = "closing";
      fixture.contexts[1]!.onFailure(new BrowserWorkerUnresponsiveError("worker gone in teardown"));
      await vi.advanceTimersByTimeAsync(60_000);
      expect(fixture.createConnection).toHaveBeenCalledTimes(2);
    } finally {
      fixture.allowFinish();
      fixture.host.phase = "closing";
      await fixture.manager.shutdown().catch(() => undefined);
      vi.useRealTimers();
    }
  });

  it("backs off when a replacement worker is also unresponsive", async () => {
    vi.useFakeTimers();
    const fixture = await leasedManagerFixture();
    try {
      vi.mocked(fixture.connection.ready).mockRejectedValueOnce(
        new BrowserWorkerUnresponsiveError("replacement unavailable"),
      );
      fixture.fail(new BrowserWorkerUnresponsiveError("initial worker gone"));
      await vi.advanceTimersByTimeAsync(250);
      expect(fixture.createConnection).toHaveBeenCalledTimes(2);
      await vi.advanceTimersByTimeAsync(499);
      expect(fixture.createConnection).toHaveBeenCalledTimes(2);
      await vi.advanceTimersByTimeAsync(1);
      expect(fixture.createConnection).toHaveBeenCalledTimes(3);
      await expect(fixture.manager.ensureReady("runtime")).resolves.toBeUndefined();
    } finally {
      fixture.allowFinish();
      fixture.host.phase = "closing";
      await fixture.manager.shutdown().catch(() => undefined);
      vi.useRealTimers();
    }
  });

  it.each([false, true])(
    "does not automatically retry a configuration failure or replace an Inspector attachment (%s)",
    async (inspector) => {
      vi.useFakeTimers();
      const fixture = await leasedManagerFixture(undefined, inspector);
      try {
        const error = inspector
          ? new BrowserWorkerUnresponsiveError("attachment gone")
          : new Error("incompatible persistent browser configuration");
        fixture.fail(error);
        await vi.advanceTimersByTimeAsync(60_000);
        expect(fixture.createConnection).toHaveBeenCalledOnce();
        await expect(fixture.manager.ensureReady("runtime")).rejects.toBe(error);
      } finally {
        fixture.allowFinish();
        fixture.host.phase = "closing";
        await fixture.manager.shutdown().catch(() => undefined);
        vi.useRealTimers();
      }
    },
  );

  describe("a local read that starts before the replacement is opened", () => {
    const outcomeOf = (read: Promise<void>) => {
      const seen: { outcome: unknown } = { outcome: "pending" };
      void read.then(
        () => (seen.outcome = "ready"),
        (error: unknown) => (seen.outcome = error),
      );
      return seen;
    };
    const withDeadWorker = async (
      run: (
        fixture: Awaited<ReturnType<typeof leasedManagerFixture>>,
        dead: BrowserWorkerUnresponsiveError,
      ) => Promise<void>,
    ) => {
      vi.useFakeTimers();
      const fixture = await leasedManagerFixture();
      const dead = new BrowserWorkerUnresponsiveError("worker gone");
      try {
        await run(fixture, dead);
      } finally {
        fixture.allowFinish();
        fixture.acknowledge();
        fixture.host.phase = "closing";
        await fixture.manager.shutdown().catch(() => undefined);
        vi.useRealTimers();
      }
    };

    it("waits for it, while other work still fails with the worker's error", () =>
      withDeadWorker(async ({ manager, fail, createConnection }, dead) => {
        fail(dead);
        const read = outcomeOf(manager.ensureReady("local-read"));
        await expect(manager.ensureReady("runtime")).rejects.toBe(dead);
        await expect(manager.ensureReady("upload")).rejects.toBe(dead);
        await expect(manager.ensureReady("server")).rejects.toBe(dead);
        await vi.advanceTimersByTimeAsync(249);
        expect(read.outcome).toBe("pending");
        await vi.advanceTimersByTimeAsync(1);
        expect(read.outcome).toBe("ready");
        expect(createConnection).toHaveBeenCalledTimes(2);
      }));

    it("fails with the replacement's error, and later reads fail at once", () =>
      withDeadWorker(async ({ manager, fail, connection, createConnection }, dead) => {
        const stillDead = new BrowserWorkerUnresponsiveError("replacement unavailable");
        vi.mocked(connection.ready).mockRejectedValueOnce(stillDead);
        fail(dead);
        const read = outcomeOf(manager.ensureReady("local-read"));
        await vi.advanceTimersByTimeAsync(250);
        expect(read.outcome).toBe(stillDead);
        await expect(manager.ensureReady("local-read")).rejects.toBe(stillDead);
        await vi.advanceTimersByTimeAsync(500);
        expect(createConnection).toHaveBeenCalledTimes(3);
        await expect(manager.ensureReady("local-read")).resolves.toBeUndefined();
      }));

    it("fails with the error that kept the replacement from opening", () =>
      withDeadWorker(async ({ manager, fail, createConnection }, dead) => {
        const cannotOpen = new Error("cannot open a worker");
        createConnection.mockImplementationOnce(() => {
          throw cannotOpen;
        });
        fail(dead);
        const read = outcomeOf(manager.ensureReady("local-read"));
        await vi.advanceTimersByTimeAsync(250);
        expect(read.outcome).toBe(cannotOpen);
      }));

    it("fails at once when no replacement is coming", () =>
      withDeadWorker(async ({ manager, fail }) => {
        const incompatible = new Error("incompatible persistent browser configuration");
        fail(incompatible);
        await expect(manager.ensureReady("local-read")).rejects.toBe(incompatible);
      }));

    it("isn't left waiting when the worker fails in the instant it became ready", async () => {
      const admission = deferred();
      const fixture = await leasedManagerFixture(undefined, false, admission.promise);
      try {
        // Its readiness, handled after the failure, calls the recovery off.
        admission.resolve();
        fixture.fail(new BrowserWorkerUnresponsiveError("worker gone"));
        await admission.promise;
        await expect(fixture.manager.ensureReady("local-read")).resolves.toBeUndefined();
      } finally {
        fixture.allowFinish();
        fixture.acknowledge();
        fixture.host.phase = "closing";
        await fixture.manager.shutdown().catch(() => undefined);
      }
    });

    it("stops waiting when it is aborted or the Db shuts down", () =>
      withDeadWorker(async ({ manager, host, fail }, dead) => {
        fail(dead);
        const abort = new AbortController();
        const aborted = outcomeOf(manager.ensureReady("local-read", abort.signal));
        const read = outcomeOf(manager.ensureReady("local-read"));
        host.phase = "closing";
        abort.abort();
        await vi.advanceTimersByTimeAsync(0);
        expect(aborted.outcome).toBe("ready");
        expect(read.outcome).toBe("pending");
        void manager.shutdown().catch(() => undefined);
        await vi.advanceTimersByTimeAsync(0);
        expect(read.outcome).toBe("ready");
      }));
  });

  it("cancels a scheduled replacement when shutdown begins", async () => {
    vi.useFakeTimers();
    const fixture = await leasedManagerFixture();
    fixture.fail(new BrowserWorkerUnresponsiveError("worker gone"));
    fixture.allowFinish();
    fixture.host.phase = "closing";
    try {
      await fixture.manager.shutdown().catch(() => undefined);
      await vi.advanceTimersByTimeAsync(60_000);
      expect(fixture.createConnection).toHaveBeenCalledOnce();
    } finally {
      fixture.acknowledge();
      vi.useRealTimers();
    }
  });
});

describe("BrowserConnectionManager acknowledged storage reset", () => {
  it.each([false, true])(
    "cancels an obsolete pending lease finish without losing an earlier flush error (%s)",
    async (flushFailed) => {
      vi.useFakeTimers();
      const fixture = await leasedManagerFixture();
      const flushError = new Error("independent flush failure");
      if (flushFailed) vi.mocked(fixture.connection.flushLocal).mockRejectedValue(flushError);
      fixture.host.phase = "closing";
      let outcome: unknown = "pending";
      const shutdown = fixture.manager.shutdown().then(
        () => {
          outcome = "fulfilled";
        },
        (error) => {
          outcome = error;
        },
      );
      try {
        await fixture.finishStarted.promise;
        const terminalMessages = fixture.messages.slice();
        fixture.contexts[0]!.onStorageReset?.(1);
        fixture.contexts[0]!.onStorageReset?.(1);
        await vi.advanceTimersByTimeAsync(0);
        expect(outcome).toBe(flushFailed ? flushError : "fulfilled");
        expect(fixture.port.close).toHaveBeenCalledOnce();
        expect(fixture.messages).toEqual(terminalMessages);
        fixture.acknowledge();
        await vi.advanceTimersByTimeAsync(0);
        expect(outcome).toBe(flushFailed ? flushError : "fulfilled");
        await expect(fixture.lease.retire()).rejects.toThrow(/reset/i);
        expect(fixture.port.close).toHaveBeenCalledOnce();
      } finally {
        fixture.acknowledge();
        await shutdown;
        vi.useRealTimers();
      }
    },
  );

  it("waits for a new lease before same-Db reuse and ignores an old reset callback", async () => {
    vi.useFakeTimers();
    const fixture = await leasedManagerFixture();
    const successor = await foregroundLeaseFixture();
    successor.allowFinish();
    const acquire = deferred();
    fixture.host.runtimeSource.acquireBrowserForegroundNodeLease.mockImplementation(async () => {
      await acquire.promise;
      return successor.lease;
    });
    fixture.contexts[0]!.onStorageReset?.(1);
    let resetFinished = false;
    const reset = fixture.manager.deleteClientStorage().then(() => {
      resetFinished = true;
    });
    try {
      await vi.advanceTimersByTimeAsync(0);
      expect(resetFinished).toBe(false);
      expect(() => fixture.manager.getClient({})).toThrow(/reset/i);
      acquire.resolve();
      await reset;
      fixture.manager.getClient({});
      await fixture.manager.ensureReady("runtime");
      const discards = vi.mocked(fixture.client.discard).mock.calls.length;
      fixture.contexts[0]!.onStorageReset?.(2);
      await vi.advanceTimersByTimeAsync(0);
      expect(fixture.client.discard).toHaveBeenCalledTimes(discards);
      await fixture.manager.shutdown();
      expect(fixture.messages).not.toContain("return-foreground-node-lease");
      expect(successor.messages).toContain("return-foreground-node-lease");
      expect(successor.port.close).toHaveBeenCalledOnce();
    } finally {
      acquire.resolve();
      fixture.allowFinish();
      fixture.acknowledge();
      successor.acknowledge();
      await reset;
      await fixture.manager.shutdown();
      vi.useRealTimers();
    }
  });

  it("retires an acquired but unpublished successor when shutdown wins", async () => {
    vi.useFakeTimers();
    const fixture = await leasedManagerFixture();
    const successor = await foregroundLeaseFixture();
    successor.allowFinish();
    const acquire = deferred();
    fixture.host.runtimeSource.acquireBrowserForegroundNodeLease.mockImplementation(async () => {
      await acquire.promise;
      return successor.lease;
    });
    fixture.contexts[0]!.onStorageReset?.(1);
    await vi.advanceTimersByTimeAsync(0);
    let outcome = "pending";
    const shutdown = fixture.manager.shutdown().then(() => {
      outcome = "fulfilled";
    });
    try {
      await vi.advanceTimersByTimeAsync(0);
      expect(outcome).toBe("pending");
      acquire.resolve();
      await vi.advanceTimersByTimeAsync(0);
      expect(outcome).toBe("fulfilled");
      expect(successor.messages).toContain("retire-foreground-node-lease");
      expect(successor.messages).not.toContain("return-foreground-node-lease");
      expect(successor.port.close).toHaveBeenCalledOnce();
      expect(fixture.messages).not.toContain("return-foreground-node-lease");
      expect(() => fixture.manager.getClient({})).toThrow("shut down");
    } finally {
      acquire.resolve();
      fixture.acknowledge();
      successor.acknowledge();
      await shutdown;
      vi.useRealTimers();
    }
  });
  it("requires a fresh Inspector attachment after an acknowledged reset", async () => {
    const fixture = await leasedManagerFixture(undefined, true);
    fixture.contexts[0]!.onStorageReset?.(1);
    await fixture.manager.deleteClientStorage();
    let resetError: unknown;
    try {
      fixture.manager.getClient({});
    } catch (error) {
      resetError = error;
    }
    expect(resetError).toBeInstanceOf(Error);
    await expect(fixture.manager.ensureReady("runtime")).rejects.toBe(resetError);
    expect(fixture.host.runtimeSource.acquireBrowserForegroundNodeLease).toHaveBeenCalledOnce();
    expect(fixture.port.close).toHaveBeenCalledOnce();
    fixture.host.phase = "closing";
    await fixture.manager.shutdown();
    expect(fixture.messages).not.toContain("return-foreground-node-lease");
  });
});

function admissionManager(
  retryable = true,
  heldByAnotherTab: boolean | "sign-in" | "build" | "older-build" = false,
  config: Record<string, unknown> = {},
) {
  let pinned = true;
  const olderBuild = heldByAnotherTab === "older-build";
  let heldBy: false | "sign-in" | "build" =
    heldByAnotherTab === true ? "sign-in" : olderBuild ? "build" : heldByAnotherTab;
  let error = new Error(
    heldBy === "sign-in"
      ? BROWSER_STORE_HELD_BY_ANOTHER_SIGN_IN
      : heldBy === "build"
        ? BROWSER_STORE_HELD_BY_ANOTHER_BUILD
        : "incompatible persistent browser configuration",
  );
  const connections: Array<
    BrowserWorkerConnection & {
      shutdown: ReturnType<typeof vi.fn>;
      deleteStorage: ReturnType<typeof vi.fn>;
    }
  > = [];
  const host = {
    config,
    phase: "open" as DbForConnection["phase"],
    draining: false,
    runtimeSource: {
      createBrowserWorkerConnection: vi.fn(() => {
        const rejected = pinned;
        const refusal = error;
        const held = heldBy;
        const connection = {
          ready: async () => {
            if (rejected) throw refusal;
          },
          canRetryInitialConfigurationAdmission: () => rejected && retryable,
          waitsForAnotherTab: () => (rejected && held) || false,
          isOlderThanStore: () => rejected && olderBuild,
          flushLocal: vi.fn(async () => undefined),
          deleteStorage: vi.fn(async () => {
            if (rejected) throw refusal;
          }),
          shutdown: vi.fn(async () => undefined),
        } as unknown as BrowserWorkerConnection & {
          shutdown: ReturnType<typeof vi.fn>;
          deleteStorage: ReturnType<typeof vi.fn>;
        };
        connections.push(connection);
        return connection;
      }),
    },
    clearAuthenticatedInspectorLocalReads: vi.fn(),
  };
  const manager = new BrowserConnectionManager(host as unknown as DbForConnection);
  (manager as unknown as { onClientCreated(input: unknown): void }).onClientCreated({
    schemaKey: "empty",
    schema: {},
    client: {} as JazzClient,
  });
  return {
    manager,
    host,
    connections,
    error,
    unpin: () => {
      pinned = false;
    },
    /** Later attempts are refused for another reason than a held store. */
    refuseOtherwise: (other: Error) => {
      error = other;
      heldBy = false;
    },
  };
}

describe("Browser configuration admission retries", () => {
  it("rejects each attempt visibly and only reattaches on a later explicit call", async () => {
    const { manager, connections, error, unpin } = admissionManager();
    const first = manager.ensureReady("runtime");
    const concurrent = manager.ensureReady("runtime");
    await expect(first).rejects.toBe(error);
    await expect(concurrent).rejects.toBe(error);
    expect(connections).toHaveLength(1);
    await expect(manager.ensureReady("runtime")).rejects.toBe(error);
    expect(connections).toHaveLength(2);
    expect(connections[0]!.shutdown).toHaveBeenCalledOnce();
    unpin();
    await Promise.resolve();
    expect(connections).toHaveLength(2);
    await expect(manager.ensureReady("runtime")).resolves.toBeUndefined();
    expect(connections).toHaveLength(3);
    expect(connections[1]!.shutdown).toHaveBeenCalledOnce();
  });

  it("tries again on its own while another sign-in to the account holds the store", async () => {
    vi.useFakeTimers();
    const { manager, host, connections, unpin } = admissionManager(true, true);
    try {
      let outcome = "pending";
      const waiting = manager.ensureReady("runtime").then(
        () => (outcome = "fulfilled"),
        (error: unknown) => (outcome = `rejected: ${String(error)}`),
      );
      await vi.advanceTimersByTimeAsync(2_000);
      // Connecting, not stopped, and the wait goes on rather than failing.
      expect(outcome).toBe("pending");
      expect(
        (manager as unknown as { transportLinkStatus(): unknown }).transportLinkStatus(),
      ).toEqual({ state: "connecting" });
      expect(connections.length).toBeGreaterThan(2);
      // The other tab follows the sign-up: the next attempt joins.
      unpin();
      await vi.advanceTimersByTimeAsync(5_000);
      await waiting;
      expect(outcome).toBe("fulfilled");
      const attempts = connections.length;
      for (const connection of connections.slice(0, -1))
        expect(connection.shutdown).toHaveBeenCalledOnce();
      await vi.advanceTimersByTimeAsync(60_000);
      expect(connections).toHaveLength(attempts);
    } finally {
      host.phase = "closing";
      await manager.shutdown().catch(() => undefined);
      vi.useRealTimers();
    }
  });

  it("waits quietly while another build's tab holds the store, reports it past its patience, and joins once that tab lets go", async () => {
    // A deploy changed the schema; a tab of the previous build still has the
    // store open. This tab once stopped for good, silently: `stopped`, not
    // retrying, until a later explicit call.
    vi.useFakeTimers();
    const { manager, host, connections, unpin } = admissionManager(true, "build");
    const status = () =>
      (manager as unknown as { transportLinkStatus(): unknown }).transportLinkStatus();
    try {
      let failure: unknown;
      const waiting = manager.ensureReady("runtime").catch((error: unknown) => {
        failure = error;
      });
      await vi.advanceTimersByTimeAsync(2_000);
      expect(failure).toBeUndefined();
      expect(status()).toEqual({ state: "connecting" });
      expect(connections.length).toBeGreaterThan(1);
      await vi.advanceTimersByTimeAsync(BrowserConnectionManager.HELD_BY_ANOTHER_TAB_PATIENCE_MS);
      await waiting;
      expect(isStoreHeldByAnotherTabError(failure)).toBe(true);
      expect((failure as Error).message).toContain("another build of this app");
      expect((failure as Error).message).toContain("reload the tab that runs the older build");
      expect(status()).toEqual({ state: "offline", reason: "held-by-another-tab", retrying: true });
      // The other tab reloads into this build: the next attempt joins.
      unpin();
      await vi.advanceTimersByTimeAsync(31_000);
      expect(status()).not.toMatchObject({ state: "offline" });
      await expect(manager.ensureReady("runtime")).resolves.toBeUndefined();
    } finally {
      host.phase = "closing";
      await manager.shutdown().catch(() => undefined);
      vi.useRealTimers();
    }
  });

  it("reports a store held past its patience and fails what waits, still trying", async () => {
    vi.useFakeTimers();
    const { manager, host, connections, unpin } = admissionManager(true, true);
    const status = () =>
      (manager as unknown as { transportLinkStatus(): unknown }).transportLinkStatus();
    try {
      const waiting = manager.ensureReady("runtime");
      const failed = expect(waiting).rejects.toSatisfy(isStoreHeldByAnotherTabError);
      await vi.advanceTimersByTimeAsync(
        BrowserConnectionManager.HELD_BY_ANOTHER_TAB_PATIENCE_MS - 1_000,
      );
      expect(status()).toEqual({ state: "connecting" });
      await vi.advanceTimersByTimeAsync(2_000);
      await failed;
      expect(status()).toEqual({ state: "offline", reason: "held-by-another-tab", retrying: true });
      // A wait started now fails at once, rather than hanging.
      await expect(manager.ensureReady("runtime")).rejects.toSatisfy(isStoreHeldByAnotherTabError);
      // It keeps trying, and joins once the other tab lets go.
      const attempts = connections.length;
      unpin();
      await vi.advanceTimersByTimeAsync(31_000);
      expect(connections.length).toBeGreaterThan(attempts);
      expect(status()).not.toMatchObject({ state: "offline" });
      await expect(manager.ensureReady("runtime")).resolves.toBeUndefined();
    } finally {
      host.phase = "closing";
      await manager.shutdown().catch(() => undefined);
      vi.useRealTimers();
    }
  });

  it("stops reporting a held store once a later attempt is refused for another reason", async () => {
    vi.useFakeTimers();
    const { manager, host, connections, refuseOtherwise } = admissionManager(true, true);
    const status = () =>
      (manager as unknown as { transportLinkStatus(): unknown }).transportLinkStatus();
    try {
      const waiting = manager.ensureReady("runtime");
      const failed = expect(waiting).rejects.toSatisfy(isStoreHeldByAnotherTabError);
      await vi.advanceTimersByTimeAsync(
        BrowserConnectionManager.HELD_BY_ANOTHER_TAB_PATIENCE_MS + 1_000,
      );
      await failed;
      expect(status()).toEqual({ state: "offline", reason: "held-by-another-tab", retrying: true });
      // The other tab let go, but this build's configuration no longer fits
      // the store (another deploy upgraded it).
      const other = new Error("incompatible persistent browser configuration");
      refuseOtherwise(other);
      const attempts = connections.length;
      await vi.advanceTimersByTimeAsync(31_000);
      expect(connections.length).toBeGreaterThan(attempts);
      expect(status()).toEqual({ state: "offline", reason: "stopped", retrying: false });
      await expect(manager.ensureReady("runtime")).rejects.toBe(other);
    } finally {
      host.phase = "closing";
      await manager.shutdown().catch(() => undefined);
      vi.useRealTimers();
    }
  });

  it("keeps reporting a held store when a retry meets an unresponsive worker", async () => {
    vi.useFakeTimers();
    const { manager, host, connections, refuseOtherwise } = admissionManager(true, true);
    const status = () =>
      (manager as unknown as { transportLinkStatus(): unknown }).transportLinkStatus();
    try {
      const failed = expect(manager.ensureReady("runtime")).rejects.toSatisfy(
        isStoreHeldByAnotherTabError,
      );
      await vi.advanceTimersByTimeAsync(
        BrowserConnectionManager.HELD_BY_ANOTHER_TAB_PATIENCE_MS + 1_000,
      );
      await failed;
      // A dead worker says nothing about whether the other tab let go.
      refuseOtherwise(new BrowserWorkerUnresponsiveError("worker stopped responding"));
      const attempts = connections.length;
      await vi.advanceTimersByTimeAsync(31_000);
      expect(connections.length).toBeGreaterThan(attempts);
      expect(status()).toEqual({ state: "offline", reason: "held-by-another-tab", retrying: true });
    } finally {
      host.phase = "closing";
      await manager.shutdown().catch(() => undefined);
      vi.useRealTimers();
    }
  });

  // #5139: a guest signed up in this tab and signs out (clearOnSignOut) while
  // another tab is still the guest and holds the store. The wipe waits for it
  // to let go, as reads and writes do, instead of failing at once.
  it("waits for another sign-in to let go of the store before deleting it", async () => {
    vi.useFakeTimers();
    const { manager, host, connections, unpin } = admissionManager(true, true);
    try {
      let outcome = "pending";
      const deleting = manager.deleteClientStorage().then(
        () => (outcome = "fulfilled"),
        (error: unknown) => (outcome = `rejected: ${String(error)}`),
      );
      await vi.advanceTimersByTimeAsync(2_000);
      expect(outcome).toBe("pending");
      expect(connections.length).toBeGreaterThan(1);
      // The other tab follows the sign-out (or closes): the delete goes through.
      unpin();
      await vi.advanceTimersByTimeAsync(5_000);
      await deleting;
      expect(outcome).toBe("fulfilled");
      for (const refused of connections.slice(0, -1))
        expect(refused.deleteStorage).not.toHaveBeenCalled();
      expect(connections.at(-1)!.deleteStorage).toHaveBeenCalledOnce();
    } finally {
      host.phase = "closing";
      await manager.shutdown().catch(() => undefined);
      vi.useRealTimers();
    }
  });

  it("fails a delete held past its patience with a StoreHeldByAnotherTabError, and deletes at once when asked again after it lets go", async () => {
    vi.useFakeTimers();
    const { manager, host, connections, unpin } = admissionManager(true, true);
    try {
      const failed = expect(manager.deleteClientStorage()).rejects.toSatisfy(
        isStoreHeldByAnotherTabError,
      );
      await vi.advanceTimersByTimeAsync(
        BrowserConnectionManager.HELD_BY_ANOTHER_TAB_PATIENCE_MS + 1_000,
      );
      await failed;
      // Still held: a new delete fails at once, with the same specific error.
      await expect(manager.deleteClientStorage()).rejects.toSatisfy(isStoreHeldByAnotherTabError);
      expect(connections.every((c) => c.deleteStorage.mock.calls.length === 0)).toBe(true);
      // The tab is still usable: the app can try again once the other tab lets go.
      expect(manager.isUsable()).toBe(true);
      // Asked again once the other tab let go, it joins at once, without
      // waiting for the next background attempt.
      unpin();
      await expect(manager.deleteClientStorage()).resolves.toBeUndefined();
      expect(connections.at(-1)!.deleteStorage).toHaveBeenCalledOnce();
    } finally {
      host.phase = "closing";
      await manager.shutdown().catch(() => undefined);
      vi.useRealTimers();
    }
  });

  it("tries again on its own with the inspector attached too", async () => {
    vi.useFakeTimers();
    const { manager, host, connections, unpin } = admissionManager(true, true, {
      runtimeSources: { inspectorBinding: {} },
    });
    try {
      const waiting = manager.ensureReady("runtime");
      await vi.advanceTimersByTimeAsync(2_000);
      expect(connections.length).toBeGreaterThan(2);
      unpin();
      await vi.advanceTimersByTimeAsync(5_000);
      await expect(waiting).resolves.toBeUndefined();
    } finally {
      host.phase = "closing";
      await manager.shutdown().catch(() => undefined);
      vi.useRealTimers();
    }
  });

  it("stops trying again on its own once it shuts down", async () => {
    vi.useFakeTimers();
    const { manager, host, connections } = admissionManager(true, true);
    try {
      const waiting = manager.ensureReady("runtime");
      await vi.advanceTimersByTimeAsync(1_000);
      host.phase = "closing";
      await manager.shutdown().catch(() => undefined);
      await expect(waiting).resolves.toBeUndefined();
      const attempts = connections.length;
      await vi.advanceTimersByTimeAsync(60_000);
      expect(connections).toHaveLength(attempts);
    } finally {
      vi.useRealTimers();
    }
  });

  it("does not retry other initial failures even with matching error text", async () => {
    const { manager, connections, error } = admissionManager(false);
    await expect(manager.ensureReady("runtime")).rejects.toBe(error);
    await expect(manager.ensureReady("runtime")).rejects.toBe(error);
    expect(connections).toHaveLength(1);
  });

  it("shares one candidate and cannot reopen while shutdown begins during retirement", async () => {
    const { manager, host, connections, error } = admissionManager();
    await expect(manager.ensureReady("runtime")).rejects.toBe(error);
    const retirement = deferred();
    connections[0]!.shutdown.mockImplementation(() => retirement.promise);
    const retry = manager.ensureReady("runtime");
    const concurrent = manager.ensureReady("runtime");
    await Promise.resolve();
    expect(connections[0]!.shutdown).toHaveBeenCalledOnce();
    host.phase = "closing";
    retirement.resolve();
    await Promise.all([retry, concurrent]);
    expect(connections).toHaveLength(1);
  });
});

describe("BrowserConnectionManager.shutdown", () => {
  it("preserves a lease persistence failure while completing fallback and remaining teardown", async () => {
    const fixture = await leasedManagerFixture();
    vi.mocked(fixture.connection.shutdown).mockRejectedValue(
      new Error("later worker close failure"),
    );
    fixture.host.phase = "closing";
    const shutdown = fixture.manager.shutdown();
    const rejected = expect(shutdown).rejects.toThrow("high-water persistence failed");
    await fixture.finishStarted.promise;
    fixture.port.dispatchEvent(
      new MessageEvent("message", {
        data: {
          type: "foreground-node-lease-result",
          error: { name: "Error", message: "high-water persistence failed" },
        },
      }),
    );
    await rejected;
    expect(fixture.client.discard).toHaveBeenCalledOnce();
    expect(fixture.disposeTelemetry).toHaveBeenCalledOnce();
    expect(fixture.connection.shutdown).toHaveBeenCalledOnce();
    expect(fixture.port.close).toHaveBeenCalledOnce();
  });

  it.each(["established follower", "initialization"] as const)(
    "abandons a latched %s failure only after disabling the foreground lifetime",
    async (phase) => {
      const error = new BrowserWorkerUnresponsiveError("worker stopped responding");
      const fixture = await leasedManagerFixture(phase === "initialization" ? error : undefined);
      if (phase === "established follower") fixture.fail(error);
      await expect(fixture.manager.ensureReady("runtime")).rejects.toBe(error);
      expect(fixture.client.discard).not.toHaveBeenCalled();
      expect(fixture.messages).not.toContain("retire-foreground-node-lease");
      fixture.host.phase = "closing";
      let outcome: unknown = "pending";
      const shutdown = fixture.manager.shutdown().then(
        () => {
          outcome = "fulfilled";
        },
        (failure) => {
          outcome = failure;
        },
      );
      vi.useFakeTimers();
      try {
        await vi.advanceTimersByTimeAsync(0);
        expect(outcome).toBe(error);
        expect(fixture.liveClientAtRetirement()).toBe(false);
        expect(fixture.connection.flushLocal).not.toHaveBeenCalled();
        // Once when its failure was observed (releasing its page lock), once
        // by teardown; a connection's shutdown is idempotent.
        expect(fixture.connection.shutdown).toHaveBeenCalledTimes(2);
        expect(fixture.disposeTelemetry).toHaveBeenCalledOnce();
        expect(fixture.messages).not.toContain("return-foreground-node-lease");
        expect(() => fixture.manager.getClient({})).toThrow("shut down");
        expect(fixture.createClient).toHaveBeenCalledOnce();
        expect(fixture.port.close).not.toHaveBeenCalled();
      } finally {
        fixture.acknowledge();
        await shutdown;
        vi.useRealTimers();
      }
    },
  );

  it("interrupts an in-flight lease finish when the shutdown connection fails", async () => {
    const fixture = await leasedManagerFixture();
    const error = new BrowserWorkerUnresponsiveError("worker died during lease cleanup");
    fixture.host.phase = "closing";
    let outcome: unknown = "pending";
    const shutdown = fixture.manager.shutdown().then(
      () => {
        outcome = "fulfilled";
      },
      (failure) => {
        outcome = failure;
      },
    );
    vi.useFakeTimers();
    try {
      await fixture.finishStarted.promise;
      expect(fixture.messages).toContain("return-foreground-node-lease");
      fixture.fail(error);
      fixture.fail(new BrowserWorkerUnresponsiveError("duplicate failure"));
      await vi.advanceTimersByTimeAsync(0);
      expect(outcome).toBe(error);
      expect(fixture.messages.filter((type) => type.endsWith("-foreground-node-lease"))).toEqual([
        "acquire-foreground-node-lease",
        "return-foreground-node-lease",
      ]);
      expect(fixture.client.discard).toHaveBeenCalledOnce();
      expect(fixture.disposeTelemetry).toHaveBeenCalledOnce();
      expect(fixture.connection.shutdown).toHaveBeenCalledOnce();
      expect(fixture.port.close).not.toHaveBeenCalled();
      await expect(fixture.lease.returnWithHighWater(0n)).rejects.toBe(error);
      await expect(fixture.lease.retire()).rejects.toBe(error);
    } finally {
      fixture.acknowledge();
      await shutdown;
      vi.useRealTimers();
    }
    expect(fixture.port.close).toHaveBeenCalledOnce();
  });

  it("keeps the same foreground lease live across an explicit follower reconnect", async () => {
    const fixture = await leasedManagerFixture();
    fixture.fail(new BrowserWorkerUnresponsiveError("replace only this follower"));
    await fixture.manager.reconnect();
    expect(fixture.createConnection).toHaveBeenCalledTimes(2);
    expect(fixture.manager.getClient({})).toBe(fixture.client);
    expect(fixture.createClient).toHaveBeenCalledOnce();
    expect(fixture.client.discard).not.toHaveBeenCalled();
    expect(fixture.messages).not.toContain("retire-foreground-node-lease");
    fixture.allowFinish();
    fixture.host.phase = "closing";
    await fixture.manager.shutdown();
    expect(fixture.messages).toContain("return-foreground-node-lease");
    expect(fixture.messages).not.toContain("retire-foreground-node-lease");
  });

  it("returns the lease normally after a configuration error even with a lifecycle error name", async () => {
    const error = new Error("incompatible persistent browser configuration");
    error.name = "BrowserWorkerUnresponsiveError";
    const fixture = await leasedManagerFixture(error);
    await expect(fixture.manager.ensureReady("runtime")).rejects.toBe(error);
    fixture.allowFinish();
    fixture.host.phase = "closing";
    await fixture.manager.shutdown();
    expect(fixture.connection.flushLocal).not.toHaveBeenCalled();
    expect(fixture.messages).toContain("return-foreground-node-lease");
    expect(fixture.messages).not.toContain("retire-foreground-node-lease");
    expect(fixture.client.discard).toHaveBeenCalledOnce();
  });

  it("awaits retirement after a responsive flush error before completing teardown", async () => {
    const fixture = await leasedManagerFixture();
    const flushError = new Error("local settlement failed");
    vi.mocked(fixture.connection.flushLocal).mockRejectedValue(flushError);
    const getRuntime = vi.spyOn(fixture.client, "getRuntime").mockImplementation(() => {
      throw new Error("foreground runtime cannot capture its high-water");
    });
    vi.mocked(fixture.connection.shutdown).mockRejectedValue(new Error("later close failure"));
    const abandon = vi.spyOn(fixture.lease, "abandonAfterWorkerFailure");
    fixture.host.phase = "closing";
    let outcome: unknown = "pending";
    const shutdown = fixture.manager.shutdown().then(
      () => {
        outcome = "fulfilled";
      },
      (failure) => {
        outcome = failure;
      },
    );
    vi.useFakeTimers();
    try {
      // Drain without awaiting shutdown: premature abandonment must fail here,
      // rather than a withheld retirement result timing out the test.
      await vi.advanceTimersByTimeAsync(0);
      expect(outcome).toBe("pending");
      expect(abandon).not.toHaveBeenCalled();
      expect(fixture.messages.filter((type) => type.endsWith("-foreground-node-lease"))).toEqual([
        "acquire-foreground-node-lease",
        "retire-foreground-node-lease",
      ]);
      expect(fixture.client.discard).not.toHaveBeenCalled();
      expect(fixture.connection.shutdown).not.toHaveBeenCalled();
      expect(fixture.disposeTelemetry).not.toHaveBeenCalled();
      expect(fixture.port.close).not.toHaveBeenCalled();

      fixture.acknowledge();
      await shutdown;
      expect(outcome).toBe(flushError);
      expect(abandon).not.toHaveBeenCalled();
      expect(fixture.port.close).toHaveBeenCalledOnce();
      expect(fixture.client.discard).toHaveBeenCalledOnce();
      expect(fixture.disposeTelemetry).toHaveBeenCalledOnce();
      expect(fixture.connection.shutdown).toHaveBeenCalledOnce();
    } finally {
      // Always release the real lease adapter after observing the held result.
      fixture.allowFinish();
      fixture.acknowledge();
      await shutdown;
      getRuntime.mockRestore();
      abandon.mockRestore();
      vi.useRealTimers();
    }
  });

  it("continues teardown after flush fails and preserves the flush error", async () => {
    const flushError = new Error("flush failed");
    const workerShutdownError = new Error("worker shutdown failed");
    const connection: BrowserWorkerConnection = {
      ready: vi.fn(async () => undefined),
      waitForServerConnection: vi.fn(async () => undefined),
      waitForPendingWrites: vi.fn(async () => undefined),
      updateAuth: vi.fn(async () => undefined),
      disconnect: vi.fn(async () => undefined),
      reconnect: vi.fn(async () => undefined),
      deleteStorage: vi.fn(async () => undefined),
      flushLocal: vi.fn(async () => {
        throw flushError;
      }),
      openInspectorControlPort: vi.fn(async () => ({}) as MessagePort),
      shutdown: vi.fn(async () => {
        throw workerShutdownError;
      }),
    };
    const client = {
      discard: vi.fn(),
    } as unknown as JazzClient;
    const disposeRuntimeTelemetry = vi.fn();
    const manager = new BrowserConnectionManager({} as DbForConnection);
    Object.assign(
      manager as unknown as {
        connection: BrowserWorkerConnection;
        client: JazzClient;
        disposeRuntimeTelemetry: () => void;
      },
      { connection, client, disposeRuntimeTelemetry },
    );

    await expect(manager.shutdown()).rejects.toBe(flushError);

    expect(client.discard).toHaveBeenCalledOnce();
    expect(disposeRuntimeTelemetry).toHaveBeenCalledOnce();
    expect(connection.shutdown).toHaveBeenCalledOnce();
  });

  it("rejects a shutdown flush failure without waiting for the silent companion lease", async () => {
    const leaseMessages: string[] = [];
    const leaseEvents = new EventTarget();
    const emitLeaseMessage = (data: unknown) =>
      leaseEvents.dispatchEvent(new MessageEvent("message", { data }));
    const leasePort = Object.assign(leaseEvents, {
      start() {},
      close: vi.fn(),
      postMessage(message: { type: string; attemptId?: string }) {
        leaseMessages.push(message.type);
        if (message.type === "probe-foreground-node-lease-worker") {
          emitLeaseMessage({
            type: "foreground-node-lease-worker-alive",
            attemptId: message.attemptId,
          });
        } else if (message.type === "acquire-foreground-node-lease") {
          emitLeaseMessage({
            type: "foreground-node-lease-ready",
            leaseId: "00000000-0000-4000-8000-000000000001",
            node: new Uint8Array(16),
            confirmedTxTime: "0",
          });
        }
        // The companion channel supplies neither a finish result nor messageerror.
      },
    });
    const lease = await SharedBrowserForegroundNodeLease.acquireFromPort(
      leasePort as unknown as MessagePort,
      { dbName: "shutdown-flush-failure", storageOwner: "owner" },
    );
    const flushError = new BrowserWorkerUnresponsiveError(
      "worker became unresponsive during shutdown flush",
    );
    const flushStarted = deferred();
    const finishFlush = deferred();
    let onFailure!: BrowserWorkerConnectionContext["onFailure"];
    const connection: BrowserWorkerConnection = {
      ready: vi.fn(async () => undefined),
      waitForServerConnection: vi.fn(async () => undefined),
      waitForPendingWrites: vi.fn(async () => undefined),
      updateAuth: vi.fn(async () => undefined),
      disconnect: vi.fn(async () => undefined),
      reconnect: vi.fn(async () => undefined),
      deleteStorage: vi.fn(async () => undefined),
      flushLocal: vi.fn(async () => {
        flushStarted.resolve();
        await finishFlush.promise;
        onFailure(flushError);
        throw flushError;
      }),
      openInspectorControlPort: vi.fn(async () => ({}) as MessagePort),
      shutdown: vi.fn(async () => undefined),
    };
    const client = {
      onMutationError: vi.fn(),
      getRuntime: () => undefined,
      discard: vi.fn(),
    } as unknown as JazzClient;
    const disposeRuntimeTelemetry = vi.fn();
    const host = {
      config: { telemetryCollectorUrl: "https://example.test/telemetry" },
      phase: "open" as DbForConnection["phase"],
      draining: false,
      runtimeSource: {
        acquireBrowserForegroundNodeLease: async () => lease,
        createClient: () => client,
        installTelemetry: () => disposeRuntimeTelemetry,
        createBrowserWorkerConnection: (context: BrowserWorkerConnectionContext) => {
          onFailure = context.onFailure;
          return connection;
        },
      },
      markUnauthenticated: vi.fn(),
      clearAuthError: vi.fn(),
      onMutationError: vi.fn(),
      clearAuthenticatedInspectorLocalReads: vi.fn(),
    };
    const manager = new BrowserConnectionManager(host as unknown as DbForConnection);
    await manager.start();
    manager.getClient({});
    await manager.ensureReady("runtime");
    expect(leasePort.close).not.toHaveBeenCalled();
    expect(leaseMessages).not.toContain("return-foreground-node-lease");
    expect(leaseMessages).not.toContain("retire-foreground-node-lease");

    host.phase = "closing";
    let outcome: { status: "pending" | "fulfilled" } | { status: "rejected"; error: unknown } = {
      status: "pending",
    };
    void manager.shutdown().then(
      () => {
        outcome = { status: "fulfilled" };
      },
      (error: unknown) => {
        outcome = { status: "rejected", error };
      },
    );
    vi.useFakeTimers();
    try {
      await flushStarted.promise;
      expect(leasePort.close).not.toHaveBeenCalled();
      expect(leaseMessages).not.toContain("retire-foreground-node-lease");
      finishFlush.resolve();
      // Drain the synchronous fixture's cleanup promises without awaiting shutdown:
      // a missing lease result must fail this assertion, not time out the test.
      await vi.advanceTimersByTimeAsync(0);

      expect(outcome).toEqual({ status: "rejected", error: flushError });
      expect("error" in outcome ? outcome.error : undefined).toBe(flushError);
      expect(manager.getCurrentClient()).toBeNull();
      expect(client.discard).toHaveBeenCalledOnce();
      expect(disposeRuntimeTelemetry).toHaveBeenCalledOnce();
      expect(connection.shutdown).toHaveBeenCalledOnce();
      expect(leaseMessages).not.toContain("return-foreground-node-lease");
    } finally {
      // Release the baseline's pending finish only after observing shutdown.
      // This fixture acknowledgement is not evidence of durable return/retirement.
      finishFlush.resolve();
      await vi.advanceTimersByTimeAsync(0);
      emitLeaseMessage({ type: "foreground-node-lease-result" });
      await vi.advanceTimersByTimeAsync(0);
      leasePort.close();
      vi.useRealTimers();
    }
  });
});

function browserAuthManagerFixture(connections: BrowserWorkerConnection[]) {
  const contexts: BrowserWorkerConnectionContext[] = [];
  const host = {
    config: {
      appId: "browser-auth-error-test",
      serverUrl: "https://example.test",
      jwtToken: "old.jwt",
    },
    phase: "open" as DbForConnection["phase"],
    draining: false,
    runtimeSource: {
      createBrowserWorkerConnection: vi.fn((context: BrowserWorkerConnectionContext) => {
        contexts.push(context);
        return connections[contexts.length - 1]!;
      }),
    },
    markUnauthenticated: vi.fn(),
    clearAuthError: vi.fn(),
    onMutationError: vi.fn(),
    clearAuthenticatedInspectorLocalReads: vi.fn(),
  };
  const manager = new BrowserConnectionManager(host as unknown as DbForConnection);
  (
    manager as unknown as {
      onClientCreated(input: {
        schemaKey: string;
        schema: Record<string, never>;
        client: JazzClient;
      }): void;
    }
  ).onClientCreated({ schemaKey: "empty", schema: {}, client: {} as JazzClient });
  return {
    manager,
    host,
    contexts,
    createConnection: host.runtimeSource.createBrowserWorkerConnection,
  };
}

describe("BrowserConnectionManager auth update failures", () => {
  it("returns undefined synchronously, latches a worker auth failure for readiness, and recovers on reconnect", async () => {
    const failure = new Error("worker auth update failed");
    const first = {
      ready: vi.fn(async () => undefined),
      waitForServerConnection: vi.fn(async () => undefined),
      updateAuth: vi.fn(async () => {
        throw failure;
      }),
      disconnect: vi.fn(async () => undefined),
      reconnect: vi.fn(async () => undefined),
      deleteStorage: vi.fn(async () => undefined),
      flushLocal: vi.fn(async () => undefined),
      waitForPendingWrites: vi.fn(async () => undefined),
      openInspectorControlPort: vi.fn(async () => ({}) as MessagePort),
      shutdown: vi.fn(async () => undefined),
    } as unknown as BrowserWorkerConnection;
    const second = {
      ready: vi.fn(async () => undefined),
      waitForServerConnection: vi.fn(async () => undefined),
      updateAuth: vi.fn(async () => undefined),
      disconnect: vi.fn(async () => undefined),
      reconnect: vi.fn(async () => undefined),
      deleteStorage: vi.fn(async () => undefined),
      flushLocal: vi.fn(async () => undefined),
      waitForPendingWrites: vi.fn(async () => undefined),
      openInspectorControlPort: vi.fn(async () => ({}) as MessagePort),
      shutdown: vi.fn(async () => undefined),
    } as unknown as BrowserWorkerConnection;
    const { manager, host, createConnection } = browserAuthManagerFixture([first, second]);
    const unhandledRejections: unknown[] = [];
    const onUnhandledRejection = (reason: unknown) => unhandledRejections.push(reason);
    process.on("unhandledRejection", onUnhandledRejection);
    try {
      expect(manager.updateAuth({ mode: "bearer", jwtToken: "new.jwt" })).toBeUndefined();
      // Node emits unhandledRejection only after the current host turn; crossing
      // it is necessary to observe an escaped promise rather than a microtask.
      const hostTurn = deferred();
      setTimeout(hostTurn.resolve, 0);
      await hostTurn.promise;

      expect(unhandledRejections).toEqual([]);
      expect(host.markUnauthenticated).not.toHaveBeenCalled();
      expect(host.clearAuthError).not.toHaveBeenCalled();
      await expect(manager.ensureReady("runtime")).rejects.toBe(failure);

      await expect(manager.reconnect()).resolves.toBeUndefined();
      expect(createConnection).toHaveBeenCalledTimes(2);
      expect(first.reconnect).not.toHaveBeenCalled();
      expect(second.reconnect).toHaveBeenCalledOnce();
      await expect(manager.ensureReady("runtime")).resolves.toBeUndefined();
    } finally {
      process.off("unhandledRejection", onUnhandledRejection);
    }
  });

  it("does not let a late auth failure from replaced connection A poison connection B or auth state", async () => {
    const firstAuth = deferred();
    const first = {
      ready: vi.fn(async () => undefined),
      waitForServerConnection: vi.fn(async () => undefined),
      updateAuth: vi.fn(() => firstAuth.promise),
      disconnect: vi.fn(async () => undefined),
      reconnect: vi.fn(async () => undefined),
      deleteStorage: vi.fn(async () => undefined),
      flushLocal: vi.fn(async () => undefined),
      waitForPendingWrites: vi.fn(async () => undefined),
      openInspectorControlPort: vi.fn(async () => ({}) as MessagePort),
      shutdown: vi.fn(async () => undefined),
    } as unknown as BrowserWorkerConnection;
    const second = {
      ready: vi.fn(async () => undefined),
      waitForServerConnection: vi.fn(async () => undefined),
      updateAuth: vi.fn(async () => undefined),
      disconnect: vi.fn(async () => undefined),
      reconnect: vi.fn(async () => undefined),
      deleteStorage: vi.fn(async () => undefined),
      flushLocal: vi.fn(async () => undefined),
      waitForPendingWrites: vi.fn(async () => undefined),
      openInspectorControlPort: vi.fn(async () => ({}) as MessagePort),
      shutdown: vi.fn(async () => undefined),
    } as unknown as BrowserWorkerConnection;
    const { manager, host, contexts, createConnection } = browserAuthManagerFixture([
      first,
      second,
    ]);
    await manager.ensureReady("runtime");
    const unhandledRejections: unknown[] = [];
    const onUnhandledRejection = (reason: unknown) => unhandledRejections.push(reason);
    process.on("unhandledRejection", onUnhandledRejection);
    try {
      expect(manager.updateAuth({ mode: "bearer", jwtToken: "new.jwt" })).toBeUndefined();
      contexts[0]!.onFailure(new Error("connection A failed"));
      await expect(manager.reconnect()).resolves.toBeUndefined();
      expect(createConnection).toHaveBeenCalledTimes(2);

      const staleFailure = new Error("stale auth update from connection A");
      firstAuth.reject(staleFailure);
      const hostTurn = deferred();
      setTimeout(hostTurn.resolve, 0);
      await hostTurn.promise;

      expect(unhandledRejections).toEqual([]);
      expect(host.markUnauthenticated).not.toHaveBeenCalled();
      expect(host.clearAuthError).not.toHaveBeenCalled();
      await expect(manager.ensureReady("runtime")).resolves.toBeUndefined();
    } finally {
      process.off("unhandledRejection", onUnhandledRejection);
    }
  });
});

describe("BrowserConnectionManager explicit transport transitions", () => {
  it("enables Inspector-local reads only from the worker attachment receipt", async () => {
    const connection = {
      ready: vi.fn(async () => undefined),
      openInspectorControlPort: vi.fn(async () => ({}) as MessagePort),
      getAuthenticatedInspectorAttachmentPhysicalDbName: vi.fn(
        () => "jazz-inspector-authenticated-root",
      ),
    } as unknown as BrowserWorkerConnection;
    const host = {
      config: { serverUrl: "https://example.test" },
      phase: "open" as DbForConnection["phase"],
      draining: false,
      runtimeSource: { createBrowserWorkerConnection: vi.fn(() => connection) },
      markUnauthenticated: vi.fn(),
      clearAuthError: vi.fn(),
      enableAuthenticatedInspectorLocalReads: vi.fn(),
      clearAuthenticatedInspectorLocalReads: vi.fn(),
    } as unknown as DbForConnection;
    const manager = new BrowserConnectionManager(host);
    (
      manager as unknown as {
        onClientCreated(input: {
          schemaKey: string;
          schema: Record<string, never>;
          client: JazzClient;
        }): void;
      }
    ).onClientCreated({ schemaKey: "empty", schema: {}, client: {} as JazzClient });

    await vi.waitFor(() =>
      expect(host.enableAuthenticatedInspectorLocalReads).toHaveBeenCalledWith(
        "jazz-inspector-authenticated-root",
      ),
    );
  });

  it("revokes an Inspector receipt when a failed follower is replaced, and requires a fresh receipt", async () => {
    const firstReady = deferred();
    const secondReady = deferred();
    const first = {
      ready: vi.fn(() => firstReady.promise),
      shutdown: vi.fn(async () => undefined),
      reconnect: vi.fn(async () => undefined),
      waitForServerConnection: vi.fn(async () => undefined),
      waitForPendingWrites: vi.fn(async () => undefined),
      openInspectorControlPort: vi.fn(async () => ({}) as MessagePort),
      getAuthenticatedInspectorAttachmentPhysicalDbName: vi.fn(() => "same-coordinate"),
    } as unknown as BrowserWorkerConnection;
    const second = {
      ready: vi.fn(() => secondReady.promise),
      reconnect: vi.fn(async () => undefined),
      waitForServerConnection: vi.fn(async () => undefined),
      waitForPendingWrites: vi.fn(async () => undefined),
      openInspectorControlPort: vi.fn(async () => ({}) as MessagePort),
      getAuthenticatedInspectorAttachmentPhysicalDbName: vi.fn(() => "same-coordinate"),
    } as unknown as BrowserWorkerConnection;
    const callbacks: Array<{ onFailure(error: unknown): void }> = [];
    const host = {
      config: { serverUrl: "https://example.test" },
      phase: "open" as DbForConnection["phase"],
      draining: false,
      runtimeSource: {
        createBrowserWorkerConnection: vi.fn((input) => {
          callbacks.push(input);
          return callbacks.length === 1 ? first : second;
        }),
      },
      markUnauthenticated: vi.fn(),
      clearAuthError: vi.fn(),
      enableAuthenticatedInspectorLocalReads: vi.fn(),
      clearAuthenticatedInspectorLocalReads: vi.fn(),
    } as unknown as DbForConnection;
    const manager = new BrowserConnectionManager(host);
    (
      manager as unknown as {
        onClientCreated(input: {
          schemaKey: string;
          schema: Record<string, never>;
          client: JazzClient;
        }): void;
      }
    ).onClientCreated({ schemaKey: "empty", schema: {}, client: {} as JazzClient });

    // The original connection fails before its init receipt resolves. Its late
    // receipt must not authorize the replacement merely because the physical
    // coordinate is identical.
    callbacks[0]?.onFailure(new Error("closed"));
    const reconnect = manager.reconnect();
    firstReady.resolve();
    await vi.waitFor(() =>
      expect(host.runtimeSource.createBrowserWorkerConnection).toHaveBeenCalledTimes(2),
    );
    expect(host.enableAuthenticatedInspectorLocalReads).not.toHaveBeenCalled();
    // Initial open, follower retirement, then the replacement opening each
    // revoke authority. In particular, removing the retirement clear makes
    // this assertion fail even though the replacement uses the same root.
    expect(host.clearAuthenticatedInspectorLocalReads).toHaveBeenCalledTimes(3);

    secondReady.resolve();
    await reconnect;
    await vi.waitFor(() =>
      expect(host.enableAuthenticatedInspectorLocalReads).toHaveBeenCalledWith("same-coordinate"),
    );
    expect(host.enableAuthenticatedInspectorLocalReads).toHaveBeenCalledTimes(1);
  });

  it("revokes an Inspector receipt before storage reset", async () => {
    const connection = {
      ready: vi.fn(async () => undefined),
      shutdown: vi.fn(async () => undefined),
      openInspectorControlPort: vi.fn(async () => ({}) as MessagePort),
      getAuthenticatedInspectorAttachmentPhysicalDbName: vi.fn(() => "authenticated-root"),
    } as unknown as BrowserWorkerConnection;
    let onStorageReset: BrowserWorkerConnectionContext["onStorageReset"];
    const host = {
      config: { serverUrl: "https://example.test" },
      phase: "open" as DbForConnection["phase"],
      draining: false,
      runtimeSource: {
        createBrowserWorkerConnection: vi.fn((input) => {
          onStorageReset = input.onStorageReset;
          return connection;
        }),
      },
      markUnauthenticated: vi.fn(),
      clearAuthError: vi.fn(),
      enableAuthenticatedInspectorLocalReads: vi.fn(),
      clearAuthenticatedInspectorLocalReads: vi.fn(),
    } as unknown as DbForConnection;
    const manager = new BrowserConnectionManager(host);
    (
      manager as unknown as {
        onClientCreated(input: {
          schemaKey: string;
          schema: Record<string, never>;
          client: JazzClient;
        }): void;
      }
    ).onClientCreated({ schemaKey: "empty", schema: {}, client: {} as JazzClient });
    await vi.waitFor(() =>
      expect(host.enableAuthenticatedInspectorLocalReads).toHaveBeenCalledOnce(),
    );

    onStorageReset?.(1);
    await vi.waitFor(() =>
      expect(host.clearAuthenticatedInspectorLocalReads).toHaveBeenCalledTimes(2),
    );
  });

  it("serializes disconnect/reconnect and releases remote readiness after the last transition", async () => {
    const disconnectGate = deferred();
    const connection = {
      disconnect: vi.fn(() => disconnectGate.promise),
      reconnect: vi.fn(async () => undefined),
      waitForServerConnection: vi.fn(async () => undefined),
      waitForPendingWrites: vi.fn(async () => undefined),
    } as unknown as BrowserWorkerConnection;
    const manager = new BrowserConnectionManager({
      config: { serverUrl: "https://example.test" },
      phase: "open" as DbForConnection["phase"],
      draining: false,
    } as DbForConnection);
    Object.assign(
      manager as unknown as {
        connection: BrowserWorkerConnection;
        connectionReady: Promise<void>;
      },
      { connection, connectionReady: Promise.resolve() },
    );

    const disconnect = manager.disconnect();
    const ready = manager.ensureReady("server");
    const reconnect = manager.reconnect();
    await Promise.resolve();
    expect(connection.reconnect).not.toHaveBeenCalled();

    disconnectGate.resolve();
    await Promise.all([disconnect, reconnect, ready]);
    expect(connection.disconnect).toHaveBeenCalledOnce();
    expect(connection.reconnect).toHaveBeenCalledOnce();
    expect(connection.waitForServerConnection).toHaveBeenCalledOnce();
    expect(manager.isExplicitlyOffline()).toBe(false);
  });

  it("does not retain explicit-offline state when disconnect fails", async () => {
    const failure = new Error("worker disconnect failed");
    const connection = {
      disconnect: vi.fn(async () => {
        throw failure;
      }),
    } as unknown as BrowserWorkerConnection;
    const manager = new BrowserConnectionManager({
      config: { serverUrl: "https://example.test" },
      phase: "open" as DbForConnection["phase"],
      draining: false,
    } as DbForConnection);
    Object.assign(
      manager as unknown as {
        connection: BrowserWorkerConnection;
        connectionReady: Promise<void>;
      },
      { connection, connectionReady: Promise.resolve() },
    );

    await expect(manager.disconnect()).rejects.toBe(failure);
    expect(manager.isExplicitlyOffline()).toBe(false);
  });

  it("lets go of a failed follower's page lock even if the tab never reconnects", async () => {
    const fixture = await leasedManagerFixture();
    try {
      expect(fixture.connection.shutdown).not.toHaveBeenCalled();
      fixture.fail(new Error("Protocol: follower port closed"));
      await Promise.resolve();
      // Shut down at once (closing its port and releasing its liveness lock),
      // with no reconnect and no replacement connection.
      expect(fixture.connection.shutdown).toHaveBeenCalledOnce();
      expect(fixture.createConnection).toHaveBeenCalledOnce();
    } finally {
      fixture.allowFinish();
      fixture.host.phase = "closing";
      await fixture.manager.shutdown().catch(() => undefined);
    }
  });

  it("reacquires a fresh follower after a terminal follower failure", async () => {
    const first = {
      ready: vi.fn(async () => undefined),
      shutdown: vi.fn(async () => undefined),
      reconnect: vi.fn(async () => undefined),
      waitForServerConnection: vi.fn(async () => undefined),
      waitForPendingWrites: vi.fn(async () => undefined),
      openInspectorControlPort: vi.fn(async () => ({}) as MessagePort),
    } as unknown as BrowserWorkerConnection;
    const second = {
      ready: vi.fn(async () => undefined),
      reconnect: vi.fn(async () => undefined),
      waitForServerConnection: vi.fn(async () => undefined),
      waitForPendingWrites: vi.fn(async () => undefined),
      openInspectorControlPort: vi.fn(async () => ({}) as MessagePort),
    } as unknown as BrowserWorkerConnection;
    const callbacks: Array<{ onFailure(error: unknown): void }> = [];
    const host = {
      config: { serverUrl: "https://example.test" },
      phase: "open" as DbForConnection["phase"],
      draining: false,
      runtimeSource: {
        createBrowserWorkerConnection: vi.fn((input) => {
          callbacks.push(input);
          return callbacks.length === 1 ? first : second;
        }),
      },
      markUnauthenticated: vi.fn(),
      clearAuthError: vi.fn(),
      clearAuthenticatedInspectorLocalReads: vi.fn(),
    } as unknown as DbForConnection;
    const manager = new BrowserConnectionManager(host);
    (
      manager as unknown as {
        onClientCreated(input: {
          schemaKey: string;
          schema: Record<string, never>;
          client: JazzClient;
        }): void;
      }
    ).onClientCreated({ schemaKey: "empty", schema: {}, client: {} as JazzClient });
    await Promise.resolve();

    const failure = new Error(
      "Protocol: maintained root occurrence sidecar length does not match root rows",
    );
    callbacks[0]?.onFailure(failure);

    await manager.reconnect();

    expect(host.runtimeSource.createBrowserWorkerConnection).toHaveBeenCalledTimes(2);
    // The failed follower is closed, so its page lock no longer keeps it attached.
    expect(first.shutdown).toHaveBeenCalledOnce();
    expect(first.reconnect).not.toHaveBeenCalled();
    expect(second.reconnect).toHaveBeenCalledOnce();
    await expect(manager.ensureReady("server")).resolves.toBeUndefined();
  });

  it("rejects remote readiness on terminal failure while explicitly offline", async () => {
    const fixture = await leasedManagerFixture();
    const failure = new Error("browser worker terminated");
    const waiterParked = deferred();
    const waitForReconnect = fixture.manager.waitForReconnect.bind(fixture.manager);
    vi.spyOn(fixture.manager, "waitForReconnect").mockImplementation((signal) => {
      waiterParked.resolve();
      return waitForReconnect(signal);
    });

    fixture.contexts[0]?.onExplicitOfflineChange?.(true);
    expect(fixture.manager.isExplicitlyOffline()).toBe(true);

    let remoteResult: unknown;
    const remoteReady = fixture.manager.ensureReady("server").then(
      () => {
        remoteResult = "resolved";
      },
      (error) => {
        remoteResult = error;
      },
    );
    await waiterParked.promise;
    fixture.fail(failure);

    await vi.waitFor(() => {
      expect(remoteResult).toBe(failure);
    });
    await remoteReady;
    expect(fixture.manager.isExplicitlyOffline()).toBe(true);

    await expect(fixture.manager.reconnect()).resolves.toBeUndefined();
    expect(fixture.manager.isExplicitlyOffline()).toBe(false);
    await expect(fixture.manager.ensureReady("server")).resolves.toBeUndefined();
  });

  it("disconnects a worker created while offline before an immediate reconnect", async () => {
    const disconnectGate = deferred();
    const connection = {
      ready: vi.fn(async () => undefined),
      disconnect: vi.fn(() => disconnectGate.promise),
      reconnect: vi.fn(async () => undefined),
      openInspectorControlPort: vi.fn(async () => ({}) as MessagePort),
    } as unknown as BrowserWorkerConnection;
    const host = {
      config: { serverUrl: "https://example.test" },
      phase: "open" as DbForConnection["phase"],
      draining: false,
      runtimeSource: {
        createBrowserWorkerConnection: vi.fn(() => connection),
      },
      markUnauthenticated: vi.fn(),
      clearAuthError: vi.fn(),
      clearAuthenticatedInspectorLocalReads: vi.fn(),
    } as unknown as DbForConnection;
    const manager = new BrowserConnectionManager(host);
    await manager.disconnect();

    (
      manager as unknown as {
        onClientCreated(input: {
          schemaKey: string;
          schema: Record<string, never>;
          client: JazzClient;
        }): void;
      }
    ).onClientCreated({ schemaKey: "empty", schema: {}, client: {} as JazzClient });
    const reconnect = manager.reconnect();
    await vi.waitFor(() => expect(connection.disconnect).toHaveBeenCalledOnce());
    expect(connection.reconnect).not.toHaveBeenCalled();

    disconnectGate.resolve();
    await reconnect;
    expect(connection.reconnect).toHaveBeenCalledOnce();
    expect(manager.isExplicitlyOffline()).toBe(false);
  });

  it("adopts explicit offline state broadcast by another tab in the worker namespace", async () => {
    const connection = {
      ready: vi.fn(async () => undefined),
      disconnect: vi.fn(async () => undefined),
      reconnect: vi.fn(async () => undefined),
      openInspectorControlPort: vi.fn(async () => ({}) as MessagePort),
    } as unknown as BrowserWorkerConnection;
    let callbacks:
      | {
          onExplicitOfflineChange?: (offline: boolean) => void;
        }
      | undefined;
    const host = {
      config: { serverUrl: "https://example.test" },
      phase: "open" as DbForConnection["phase"],
      draining: false,
      runtimeSource: {
        createBrowserWorkerConnection: vi.fn((input) => {
          callbacks = input;
          return connection;
        }),
      },
      markUnauthenticated: vi.fn(),
      clearAuthError: vi.fn(),
      clearAuthenticatedInspectorLocalReads: vi.fn(),
    } as unknown as DbForConnection;
    const manager = new BrowserConnectionManager(host);
    (
      manager as unknown as {
        onClientCreated(input: {
          schemaKey: string;
          schema: Record<string, never>;
          client: JazzClient;
        }): void;
      }
    ).onClientCreated({ schemaKey: "empty", schema: {}, client: {} as JazzClient });

    callbacks?.onExplicitOfflineChange?.(true);
    expect(manager.isExplicitlyOffline()).toBe(true);

    const reconnected = manager.waitForReconnect();
    callbacks?.onExplicitOfflineChange?.(false);
    await reconnected;
    expect(manager.isExplicitlyOffline()).toBe(false);
  });

  it("reports a worker that has not dialled yet as connecting, not local-only", () => {
    const connection = {
      ready: vi.fn(async () => undefined),
      disconnect: vi.fn(async () => undefined),
      reconnect: vi.fn(async () => undefined),
      openInspectorControlPort: vi.fn(async () => ({}) as MessagePort),
    } as unknown as BrowserWorkerConnection;
    let callbacks:
      | { onRemoteLinkChange?: (state: RemoteLinkState, link?: LinkStatus) => void }
      | undefined;
    const host = {
      config: { serverUrl: "https://example.test" },
      phase: "open" as DbForConnection["phase"],
      draining: false,
      runtimeSource: {
        createBrowserWorkerConnection: vi.fn((input) => {
          callbacks = input;
          return connection;
        }),
      },
      markUnauthenticated: vi.fn(),
      clearAuthError: vi.fn(),
      clearAuthenticatedInspectorLocalReads: vi.fn(),
    } as unknown as DbForConnection;
    const manager = new BrowserConnectionManager(host);
    (
      manager as unknown as {
        onClientCreated(input: {
          schemaKey: string;
          schema: Record<string, never>;
          client: JazzClient;
        }): void;
      }
    ).onClientCreated({ schemaKey: "empty", schema: {}, client: {} as JazzClient });

    // The worker reports local-only until its transport is requested, for
    // example while it waits for a credential.
    callbacks?.onRemoteLinkChange?.("none", { state: "local-only" });
    expect(manager.linkStatus()).toEqual({ state: "connecting" });

    callbacks?.onRemoteLinkChange?.("connected", { state: "connected" });
    expect(manager.linkStatus()).toEqual({ state: "connected" });
  });

  it("waits for worker transport state only while a follower is attaching", async () => {
    const ready = deferred();
    const connection = {
      ready: vi.fn(() => ready.promise),
      disconnect: vi.fn(async () => undefined),
      reconnect: vi.fn(async () => undefined),
      openInspectorControlPort: vi.fn(async () => ({}) as MessagePort),
    } as unknown as BrowserWorkerConnection;
    const host = {
      config: { serverUrl: "https://example.test" },
      phase: "open" as DbForConnection["phase"],
      draining: false,
      runtimeSource: {
        createBrowserWorkerConnection: vi.fn(() => connection),
      },
      markUnauthenticated: vi.fn(),
      clearAuthError: vi.fn(),
      clearAuthenticatedInspectorLocalReads: vi.fn(),
    } as unknown as DbForConnection;
    const manager = new BrowserConnectionManager(host);
    (
      manager as unknown as {
        onClientCreated(input: {
          schemaKey: string;
          schema: Record<string, never>;
          client: JazzClient;
        }): void;
      }
    ).onClientCreated({ schemaKey: "empty", schema: {}, client: {} as JazzClient });

    const initial = manager.initialExplicitOfflineState();
    expect(initial).not.toBeNull();
    ready.resolve();
    await initial;
    expect(manager.initialExplicitOfflineState()).toBeNull();
  });
});

describe("BrowserConnectionManager write readiness", () => {
  // A write's Global wait in a tab: its worker refused the sign-in (or
  // published an outage), so it has no server link to wait for. The write
  // stays queued and the wait holds, as without a worker (#3923).
  it("does not make a write's Global wait wait for the server link", async () => {
    const fixture = await leasedManagerFixture();
    const refused = new Error("session missing: not signed in");
    vi.mocked(fixture.connection.waitForServerConnection).mockRejectedValue(refused);
    try {
      await expect(fixture.manager.ensureReady("upload")).resolves.toBeUndefined();
      expect(fixture.connection.waitForServerConnection).not.toHaveBeenCalled();
      // A remote read still needs the link, and says why it has none.
      await expect(fixture.manager.ensureReady("server")).rejects.toBe(refused);
    } finally {
      fixture.allowFinish();
      fixture.host.phase = "closing";
      await fixture.manager.shutdown();
    }
  });

  it("holds a write's Global wait through an explicit disconnect", async () => {
    const fixture = await leasedManagerFixture();
    try {
      await fixture.manager.disconnect();
      let ready = false;
      const waiting = fixture.manager.ensureReady("upload").then(() => (ready = true));
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(ready).toBe(false);
      await fixture.manager.reconnect();
      await waiting;
      expect(fixture.connection.waitForServerConnection).not.toHaveBeenCalled();
    } finally {
      fixture.allowFinish();
      fixture.host.phase = "closing";
      await fixture.manager.shutdown();
    }
  });
});

// One window for these cases: the page cache listens on the first one it sees.
const page = new EventTarget();
const fire = (type: string, persisted = false) =>
  page.dispatchEvent(Object.assign(new Event(type), { persisted }));

describe("BrowserConnectionManager in the back/forward cache", () => {
  beforeEach(() => {
    vi.stubGlobal("window", page);
  });
  afterEach(() => {
    pageCacheForTest.reset();
    vi.unstubAllGlobals();
  });

  async function cachedManagerFixture(leaves = true) {
    const fixture = await leasedManagerFixture();
    const created = () =>
      fixture.createConnection.mock.results.map(
        (result) => result.value as BrowserWorkerConnection,
      );
    const first = created()[0]!;
    first.leaveForPageCache = vi.fn(() => leaves);
    const finish = async () => {
      fixture.allowFinish();
      fixture.host.phase = "closing";
      await fixture.manager.shutdown().catch(() => undefined);
    };
    return { ...fixture, created, first, finish };
  }

  it("lets go of an idle connection when the page leaves, and opens a new one, same client and lease, when it returns", async () => {
    const fixture = await cachedManagerFixture();
    try {
      fire("pagehide", true);
      expect(fixture.first.leaveForPageCache).toHaveBeenCalledOnce();
      expect(fixture.createConnection).toHaveBeenCalledOnce();
      fire("pageshow", true);
      await pageCacheForTest.returned();
      expect(fixture.createConnection).toHaveBeenCalledTimes(2);
      await expect(fixture.manager.ensureReady("runtime")).resolves.toBeUndefined();
      expect(fixture.createClient).toHaveBeenCalledOnce();
      expect(fixture.client.discard).not.toHaveBeenCalled();
      expect(fixture.host.runtimeSource.acquireBrowserForegroundNodeLease).toHaveBeenCalledOnce();
      // The parked connection closed itself; the manager doesn't shut it down again.
      expect(fixture.first.shutdown).not.toHaveBeenCalled();
    } finally {
      await fixture.finish();
    }
  });

  it("makes what needs the worker while the page is away wait for the connection it opens on return", async () => {
    const fixture = await cachedManagerFixture();
    try {
      fire("pagehide", true);
      let ready = false;
      const waiting = fixture.manager.ensureReady("runtime").then(() => (ready = true));
      const writes = fixture.manager.waitForPendingWrites();
      await Promise.resolve();
      expect(ready).toBe(false);
      fire("pageshow", true);
      await waiting;
      await writes;
      const second = fixture.created()[1]!;
      expect(second.waitForPendingWrites).toHaveBeenCalledOnce();
    } finally {
      await fixture.finish();
    }
  });

  it("reloads instead of reconnecting when the store was reset or deleted while the page was away", async () => {
    const reload = vi.fn();
    vi.stubGlobal("location", { reload });
    const fixture = await cachedManagerFixture();
    try {
      fixture.first.storeChangedSinceLeaving = vi.fn(() => true);
      fire("pagehide", true);
      fire("pageshow", true);
      await pageCacheForTest.returned();
      expect(reload).toHaveBeenCalledOnce();
      expect(fixture.createConnection).toHaveBeenCalledOnce();
    } finally {
      await fixture.finish();
    }
  });

  it("fails what needs the worker, and doesn't reconnect, when the store changed and the reload guard refuses", async () => {
    const reload = vi.fn();
    vi.stubGlobal("location", { reload });
    // The reload guard refuses: the page reloaded for an invalidation moments ago.
    vi.stubGlobal("sessionStorage", {
      getItem: () => String(Date.now()),
      setItem: () => {},
    });
    const fixture = await cachedManagerFixture();
    try {
      fixture.first.storeChangedSinceLeaving = vi.fn(() => true);
      fire("pagehide", true);
      const waiting = fixture.manager.ensureReady("runtime");
      fire("pageshow", true);
      await pageCacheForTest.returned();
      expect(reload).not.toHaveBeenCalled();
      expect(fixture.createConnection).toHaveBeenCalledOnce();
      await expect(waiting).rejects.toThrow("back/forward cache: reload the page");
    } finally {
      await fixture.finish();
    }
  });

  it("keeps a connection that can't leave, and opens none when the page returns", async () => {
    const fixture = await cachedManagerFixture(false);
    try {
      fire("pagehide", true);
      fire("pageshow", true);
      await pageCacheForTest.returned();
      expect(fixture.createConnection).toHaveBeenCalledOnce();
      await expect(fixture.manager.ensureReady("runtime")).resolves.toBeUndefined();
    } finally {
      await fixture.finish();
    }
  });

  it("stays explicitly offline across the cache", async () => {
    const fixture = await cachedManagerFixture();
    try {
      await fixture.manager.disconnect();
      fire("pagehide", true);
      fire("pageshow", true);
      await pageCacheForTest.returned();
      await fixture.manager.ensureReady("runtime");
      // The fixture's connections share their mocks: once for the first, once for the new one.
      await vi.waitFor(() => expect(fixture.created()[1]!.disconnect).toHaveBeenCalledTimes(2));
      expect(fixture.manager.isExplicitlyOffline()).toBe(true);
    } finally {
      await fixture.finish();
    }
  });

  it("opens nothing for a page that shut down while away, and lets what waited go", async () => {
    const fixture = await cachedManagerFixture();
    try {
      fire("pagehide", true);
      const waiting = fixture.manager.ensureReady("runtime");
      fixture.allowFinish();
      await fixture.manager.shutdown();
      await expect(waiting).resolves.toBeUndefined();
      fire("pageshow", true);
      await pageCacheForTest.returned();
      expect(fixture.createConnection).toHaveBeenCalledOnce();
    } finally {
      await fixture.finish();
    }
  });
});

describe("BrowserConnectionManager keeps to the app's last disconnect() or reconnect()", () => {
  beforeEach(() => {
    vi.stubGlobal("window", page);
  });
  afterEach(() => {
    pageCacheForTest.reset();
    vi.unstubAllGlobals();
  });

  /** A tab whose worker connections go online when they open, as real ones do. */
  async function tab() {
    const fixture = await leasedManagerFixture();
    const { manager } = fixture;
    const links: { online: boolean; dead: boolean }[] = [];
    const workersToCome: "dead"[] = [];
    const track = (connection: BrowserWorkerConnection) => {
      const link = { online: true, dead: workersToCome.shift() === "dead" };
      links.push(link);
      const set = (online: boolean) => async () => {
        await new Promise((resolve) => setTimeout(resolve, 1));
        if (link.dead) {
          const gone = new BrowserWorkerUnresponsiveError();
          fixture.fail(gone);
          throw gone;
        }
        link.online = online;
      };
      connection.disconnect = vi.fn(set(false));
      connection.reconnect = vi.fn(set(true));
      connection.leaveForPageCache = () => true;
      return connection;
    };
    track(fixture.createConnection.mock.results[0]!.value as BrowserWorkerConnection);
    const open = fixture.createConnection.getMockImplementation()!;
    fixture.createConnection.mockImplementation((context) => track(open(context)));
    const steps: Record<string, () => void> = {
      disconnect: () => calls.push(manager.disconnect()),
      reconnect: () => calls.push(manager.reconnect()),
      leave: () => fire("pagehide", true),
      return: () => fire("pageshow", true),
      tick: () => undefined,
      crash: () => fixture.fail(new Error("the worker is gone")),
      die: () => (links.at(-1)!.dead = true),
    };
    const calls: Promise<void>[] = [];
    return {
      manager,
      links,
      workersToCome,
      /**
       * Take `path`'s steps in order; `...` lets what they started finish, and
       * `tick` lets it get one step further.
       */
      async take(path: string) {
        for (const step of path.split(" ")) {
          if (step === "...") await new Promise((resolve) => setTimeout(resolve, 20));
          else steps[step]!();
          if (step === "tick") await Promise.resolve();
        }
        await Promise.all(calls);
        await pageCacheForTest.returned();
        await new Promise((resolve) => setTimeout(resolve, 20));
        return {
          connections: links.length,
          online: links.at(-1)!.online,
          offlineByApp: manager.isExplicitlyOffline(),
        };
      },
      async finish() {
        fixture.allowFinish();
        fixture.host.phase = "closing";
        await manager.shutdown().catch(() => undefined);
      },
    };
  }

  const online = { connections: 2, online: true, offlineByApp: false };
  const offline = { connections: 2, online: false, offlineByApp: true };

  it.each([
    // The page comes back while the app reconnects.
    ["disconnect ... leave reconnect return", online],
    ["disconnect ... leave return reconnect", online],
    ["disconnect ... leave return ... reconnect", online],
    ["leave disconnect reconnect return", online],
    ["disconnect leave return reconnect", online],
    // It comes back while the app disconnects.
    ["leave disconnect return", offline],
    ["leave return disconnect", offline],
    ["leave disconnect tick return", offline],
    ["disconnect ... leave reconnect disconnect return", offline],
    ["disconnect ... leave reconnect return disconnect", offline],
    ["disconnect ... leave return ...", offline],
    // Several quick calls.
    ["disconnect ... leave reconnect disconnect reconnect return", online],
    ["disconnect ... leave reconnect return disconnect reconnect", online],
    ["leave disconnect reconnect return disconnect", offline],
    // The worker is gone, and reconnecting starts another.
    ["disconnect ... crash reconnect", online],
    ["disconnect ... crash reconnect disconnect", offline],
    ["disconnect ... crash reconnect disconnect reconnect", online],
    // The worker is gone, and the call is what finds out.
    ["disconnect ... die reconnect", online],
    ["die disconnect", offline],
    ["disconnect ... die reconnect disconnect", offline],
    ["die disconnect reconnect", online],
  ])("%s", async (path, end) => {
    const app = await tab();
    try {
      expect(await app.take(path)).toEqual(end);
    } finally {
      await app.finish();
    }
  });

  it.each([
    ["disconnect ... die", "reconnect", true],
    ["die", "disconnect", false],
  ] as const)(
    "after %s, %s fails if the next worker is dead too, and holds once one answers",
    async (path, call, online) => {
      const app = await tab();
      try {
        await app.take(path);
        app.workersToCome.push("dead");
        await expect(app.manager[call]()).rejects.toThrow(BrowserWorkerUnresponsiveError);
        await vi.waitFor(() => expect(app.links).toHaveLength(3), 5_000);
        await vi.waitFor(() => expect(app.links[2]!.online).toBe(online));
        expect(app.manager.isExplicitlyOffline()).toBe(!online);
      } finally {
        await app.finish();
      }
    },
  );
});

describe("BrowserConnectionManager in tabs that share a worker", () => {
  beforeEach(() => {
    vi.stubGlobal("window", page);
  });
  afterEach(() => {
    pageCacheForTest.reset();
    vi.unstubAllGlobals();
  });

  const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
  type FakeWorker = {
    alive: boolean;
    offline: boolean;
    chosen: boolean;
    tabs: Set<BrowserWorkerConnectionContext>;
  };

  /**
   * A store's worker, as `jazz-broker-worker-core` treats its tabs: all are
   * offline or none, and a dead worker's successor knows nothing of it.
   * `older`: one from before a tab could repeat an earlier disconnect.
   */
  function sharedStore(older = false) {
    const start = (): FakeWorker => ({
      alive: true,
      offline: false,
      chosen: false,
      tabs: new Set(),
    });
    const store = { worker: start(), delay: 1 };
    const attach = (
      connection: BrowserWorkerConnection,
      context: BrowserWorkerConnectionContext,
      cached: boolean,
    ) => {
      if (!store.worker.alive) store.worker = start();
      const worker = store.worker;
      const answer = async () => {
        await pause(store.delay);
        if (worker.alive) return;
        const gone = new BrowserWorkerUnresponsiveError("the worker is gone");
        context.onFailure?.(gone);
        throw gone;
      };
      const choose = (offline: boolean) => {
        worker.offline = offline;
        worker.chosen = true;
        // A message to a tab takes a moment, like one from it.
        for (const tab of worker.tabs)
          setTimeout(() => tab.onExplicitOfflineChange?.(offline), store.delay);
      };
      worker.tabs.add(context);
      connection.ready = async () => {
        await pause(1);
        if (worker.offline || (worker.chosen && !older))
          context.onExplicitOfflineChange?.(worker.offline);
      };
      connection.disconnect = vi.fn(async (options?: { repeat?: true }) => {
        await answer();
        if (options?.repeat && worker.chosen && !older)
          context.onExplicitOfflineChange?.(worker.offline);
        else choose(true);
      });
      connection.reconnect = vi.fn(async () => {
        await answer();
        choose(false);
      });
      connection.leaveForPageCache = () => {
        if (cached) worker.tabs.delete(context);
        return cached;
      };
      return connection;
    };
    return {
      store,
      attach,
      /** Opens a tab; `cached`: its page is the one that leaves and returns. */
      async tab(cached = false) {
        const fixture = await leasedManagerFixture();
        attach(
          fixture.createConnection.mock.results[0]!.value as BrowserWorkerConnection,
          fixture.contexts[0]!,
          cached,
        );
        const open = fixture.createConnection.getMockImplementation()!;
        fixture.createConnection.mockImplementation((context) =>
          attach(open(context), context, cached),
        );
        return {
          ...fixture,
          offline: () => fixture.manager.isExplicitlyOffline(),
          /** The tab replaces its connection now, as its worker is gone. */
          rejoin: () => {
            fixture.contexts.at(-1)!.onFailure?.(new BrowserWorkerUnresponsiveError("gone"));
            (fixture.manager as unknown as { reopenFailedFollower(): void }).reopenFailedFollower();
          },
          noticeDeadWorker: () =>
            fixture.contexts.at(-1)!.onFailure?.(new BrowserWorkerUnresponsiveError("gone")),
          async finish() {
            fixture.allowFinish();
            fixture.host.phase = "closing";
            await fixture.manager.shutdown().catch(() => undefined);
          },
        };
      },
    };
  }

  it("stay online when one that was offline returns from the page cache after another reconnected", async () => {
    const { store, tab } = sharedStore();
    const alice = await tab();
    const bob = await tab(true);
    try {
      await alice.manager.disconnect();
      await vi.waitFor(() => expect(bob.offline()).toBe(true));
      fire("pagehide", true);
      await alice.manager.reconnect();
      fire("pageshow", true);
      await pause(40);
      expect([store.worker.offline, alice.offline(), bob.offline()]).toEqual([false, false, false]);
    } finally {
      await alice.finish();
      await bob.finish();
    }
  });

  it("stay online when one notices the dead worker only after another reconnected", async () => {
    const { store, tab } = sharedStore();
    const alice = await tab();
    const bob = await tab();
    try {
      await alice.manager.disconnect();
      await vi.waitFor(() => expect(bob.offline()).toBe(true));
      store.worker.alive = false;
      await alice.manager.reconnect();
      bob.noticeDeadWorker();
      await vi.waitFor(() => expect(bob.createConnection).toHaveBeenCalledTimes(2));
      await pause(40);
      expect([store.worker.offline, alice.offline(), bob.offline()]).toEqual([false, false, false]);
    } finally {
      await alice.finish();
      await bob.finish();
    }
  });

  it.each([0, 2, 3, 4, 5, 6, 7, 8, 10])(
    "stay online when one joins the new worker %d ms after another started to reconnect",
    async (at) => {
      const { store, tab } = sharedStore();
      const alice = await tab();
      const bob = await tab();
      try {
        await alice.manager.disconnect();
        await vi.waitFor(() => expect(bob.offline()).toBe(true));
        store.delay = 3;
        store.worker.alive = false;
        const back = alice.manager.reconnect();
        await pause(at);
        bob.rejoin();
        await back;
        await pause(40);
        expect([store.worker.offline, alice.offline(), bob.offline()]).toEqual([
          false,
          false,
          false,
        ]);
      } finally {
        await alice.finish();
        await bob.finish();
      }
    },
  );

  it("go offline when the one that returns called disconnect last", async () => {
    const { store, tab } = sharedStore();
    const alice = await tab();
    const bob = await tab(true);
    try {
      await alice.manager.disconnect();
      await vi.waitFor(() => expect(bob.offline()).toBe(true));
      fire("pagehide", true);
      await alice.manager.reconnect();
      const last = bob.manager.disconnect();
      fire("pageshow", true);
      await last;
      await pause(40);
      expect([store.worker.offline, alice.offline(), bob.offline()]).toEqual([true, true, true]);
    } finally {
      await alice.finish();
      await bob.finish();
    }
  });

  it("stay online when one joins whose disconnect failed before another reconnected", async () => {
    const { store, tab } = sharedStore();
    const alice = await tab();
    const bob = await tab();
    try {
      store.worker.alive = false;
      const open = alice.createConnection.getMockImplementation()!;
      alice.createConnection.mockImplementationOnce((context) => {
        const connection = open(context);
        store.worker.alive = false;
        return connection;
      });
      await expect(alice.manager.disconnect()).rejects.toThrow("the worker is gone");
      await bob.manager.reconnect();
      await vi.waitFor(() => expect(alice.createConnection).toHaveBeenCalledTimes(3));
      await pause(40);
      expect([store.worker.offline, alice.offline(), bob.offline()]).toEqual([false, false, false]);
    } finally {
      await alice.finish();
      await bob.finish();
    }
  });

  it("go offline when one that called disconnect before it opened joins", async () => {
    const { store, attach, tab } = sharedStore();
    const alice = await tab();
    try {
      // So the worker tells who joins that it is online.
      await alice.manager.reconnect();
      const bob = new BrowserConnectionManager({
        config: { serverUrl: "https://example.test" },
        phase: "open",
        draining: false,
        runtimeSource: {
          createBrowserWorkerConnection: (context: BrowserWorkerConnectionContext) =>
            attach({ ...alice.connection }, context, false),
        },
        markUnauthenticated: vi.fn(),
        clearAuthError: vi.fn(),
        clearAuthenticatedInspectorLocalReads: vi.fn(),
      } as unknown as DbForConnection);
      const told: boolean[] = [];
      bob.onExplicitOfflineChange((offline) => told.push(offline), new AbortController().signal);
      await bob.disconnect();
      (
        bob as unknown as {
          onClientCreated(input: { schemaKey: string; schema: object; client: JazzClient }): void;
        }
      ).onClientCreated({ schemaKey: "empty", schema: {}, client: {} as JazzClient });
      await pause(40);
      expect([store.worker.offline, alice.offline(), bob.isExplicitlyOffline()]).toEqual([
        true,
        true,
        true,
      ]);
      expect(told).not.toContain(false);
    } finally {
      await alice.finish();
    }
  });

  it("stay offline with a new worker when nobody reconnected", async () => {
    const { store, tab } = sharedStore();
    const alice = await tab();
    const bob = await tab();
    try {
      await alice.manager.disconnect();
      await vi.waitFor(() => expect(bob.offline()).toBe(true));
      store.worker.alive = false;
      alice.noticeDeadWorker();
      bob.noticeDeadWorker();
      await vi.waitFor(() => expect(store.worker.chosen).toBe(true));
      await pause(40);
      expect([store.worker.offline, alice.offline(), bob.offline()]).toEqual([true, true, true]);
    } finally {
      await alice.finish();
      await bob.finish();
    }
  });

  it("follow one tab's last call with a worker of an older release", async () => {
    const { store, tab } = sharedStore(true);
    const alice = await tab(true);
    try {
      await alice.manager.disconnect();
      fire("pagehide", true);
      const back = alice.manager.reconnect();
      fire("pageshow", true);
      await back;
      await pause(40);
      expect([store.worker.offline, alice.offline()]).toEqual([false, false]);
      await alice.manager.disconnect();
      fire("pagehide", true);
      fire("pageshow", true);
      await pause(40);
      expect([store.worker.offline, alice.offline()]).toEqual([true, true]);
    } finally {
      await alice.finish();
    }
  });

  it("tells status listeners what holds after a call that found no live worker", async () => {
    const { store, tab } = sharedStore();
    const alice = await tab();
    try {
      await alice.manager.disconnect();
      const told: boolean[] = [];
      alice.manager.onExplicitOfflineChange(
        (offline) => told.push(offline),
        new AbortController().signal,
      );
      store.worker.alive = false;
      const open = alice.createConnection.getMockImplementation()!;
      alice.createConnection.mockImplementationOnce((context) => {
        const connection = open(context);
        store.worker.alive = false;
        return connection;
      });
      await expect(alice.manager.reconnect()).rejects.toThrow("the worker is gone");
      expect(told.at(-1)).toBe(false);
    } finally {
      await alice.finish();
    }
  });

  it.each(
    (["disconnect", "reconnect"] as const).flatMap((call) =>
      (["shutdown", "reset"] as const).flatMap((event) =>
        [0, 2, 5].map((at) => [call, event, at] as const),
      ),
    ),
  )("a %s that is replacing a dead worker ends on a %s %d ms later", async (call, event, at) => {
    const { store, tab } = sharedStore();
    store.delay = 3;
    const alice = await tab();
    try {
      if (call === "reconnect") await alice.manager.disconnect();
      store.worker.alive = false;
      const before = alice.createConnection.mock.calls.length;
      const called = alice.manager[call]().catch(() => undefined);
      await vi.waitFor(() =>
        expect(alice.createConnection.mock.calls.length).toBeGreaterThan(before),
      );
      await pause(at);
      alice.allowFinish();
      let ended: Promise<unknown> = Promise.resolve();
      if (event === "shutdown") {
        alice.host.phase = "closing";
        ended = alice.manager.shutdown().catch(() => undefined);
      } else alice.contexts.at(-1)!.onStorageReset?.(1);
      await Promise.all([called, ended]);
      await pause(20);
      expect(alice.createConnection.mock.calls.length).toBe(before + 1);
    } finally {
      await alice.finish();
    }
  });
});

describe("BrowserConnectionManager and a newer build of the app", () => {
  afterEach(() => setNewerBuildHandler(undefined));

  it("stops taking writes, makes those it took durable and closes, then reloads, when a newer build wants the store", async () => {
    const fixture = await leasedManagerFixture();
    const order: string[] = [];
    const reloads = vi.fn(() => order.push("reload"));
    setNewerBuildHandler(reloads);
    vi.mocked(fixture.connection.flushLocal).mockImplementation(async () => {
      order.push("flush");
    });
    vi.mocked(fixture.connection.shutdown).mockImplementation(async () => {
      order.push("close");
    });
    try {
      fixture.contexts[0]!.onNewerBuild!();
      expect(() => fixture.manager.getClient({})).toThrow("older build of this app");
      await expect(fixture.manager.ensureReady("runtime")).rejects.toThrow(
        "older build of this app",
      );
      await vi.waitFor(() => expect(reloads).toHaveBeenCalledOnce());
      expect(order).toEqual(["flush", "close", "reload"]);
      // Told twice, it yields once.
      fixture.contexts[0]!.onNewerBuild!();
      await Promise.resolve();
      expect(reloads).toHaveBeenCalledOnce();
    } finally {
      fixture.allowFinish();
      fixture.host.phase = "closing";
      await fixture.manager.shutdown().catch(() => undefined);
    }
  });

  it("never reloads again from a build it already reloaded away from, however often it is refused as older: it waits", async () => {
    // A stale CDN, or a rollback to the previous build: reloading lands on the
    // same build, which the store's newer build keeps refusing.
    vi.useFakeTimers();
    const reloads = vi.fn();
    setNewerBuildHandler(reloads);
    vi.stubGlobal("sessionStorage", {
      getItem: () => browserBuildId({}),
      setItem: () => {},
    });
    const { manager, host, connections } = admissionManager(true, "older-build");
    try {
      let failure: unknown;
      const waiting = manager.ensureReady("runtime").catch((error: unknown) => {
        failure = error;
      });
      await vi.advanceTimersByTimeAsync(120_000);
      await waiting;
      expect(connections.length).toBeGreaterThan(5);
      expect(reloads).not.toHaveBeenCalled();
      // It waits as for a build it can't order, and reports it past the patience.
      expect(isStoreHeldByAnotherTabError(failure)).toBe(true);
      expect(() => manager.getClient({})).not.toThrow("older build of this app");
    } finally {
      vi.unstubAllGlobals();
      host.phase = "closing";
      await manager.shutdown().catch(() => undefined);
      vi.useRealTimers();
    }
  });

  it("yields and reloads when the worker refuses it as an older build than the store's", async () => {
    const reloads = vi.fn();
    setNewerBuildHandler(reloads);
    const { manager, host } = admissionManager(true, "older-build");
    try {
      await expect(manager.ensureReady("runtime")).rejects.toThrow("older build of this app");
      await vi.waitFor(() => expect(reloads).toHaveBeenCalledOnce());
    } finally {
      host.phase = "closing";
      await manager.shutdown().catch(() => undefined);
    }
  });
});
