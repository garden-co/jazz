import { afterEach, describe, expect, it, vi } from "vitest";
import { unreadableRows } from "../../encryption/unreadable.js";
import type { WasmSchema } from "../../drivers/types.js";
import { PostcardReader, PostcardWriter } from "./native-codec.js";
import {
  CLIENT_WIRE_FEATURES,
  FEATURE_HEARTBEAT,
  FEATURE_TYPED_ERROR_REASON,
  HEARTBEAT_SILENCE_MS,
  decodeWebSocketFrameBatch,
  encodeWireClientHello,
  encodeWebSocketPrelude,
  encodeWebSocketFrameBatch,
  isWireHello,
  WIRE_PROTOCOL_VERSION,
} from "./websocket.js";
import { BrowserWorkerTransportPump } from "./browser-worker-transport.js";
import {
  deserializeBrowserRelayError,
  serializeBrowserRelayError,
} from "./browser-worker-protocol.js";
import { AuthorityChangedError, isAuthorityChangedError } from "../authority-changed-error.js";
import { NativeRuntimeAdapter, type Transport } from "./native-runtime-adapter.js";
import { createUpstreamLink } from "../testing/napi-runtime-test-utils.js";
import {
  CORE_TICK_FAILED_ERROR_CODE,
  CoreTickFailedError,
  isCoreTickFailedError,
} from "../core-tick-failed-error.js";
import {
  createOpenTransactionId,
  JazzClient,
  PersistedWriteRejectedError,
  type TxId,
  type WriteReceipt,
} from "../client.js";

const previousWebSocket = globalThis.WebSocket;
const TEST_RUNTIME_AUTHOR = new TextEncoder().encode('["urn:jazz:test","runtime"]');

async function waitForServerPumpTimer(): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, 20));
}

async function waitForFakeWebSocketNegotiation(): Promise<void> {
  for (let turn = 0; turn < 6; turn += 1) await Promise.resolve();
}

async function committedTxId(receipt: WriteReceipt): Promise<TxId> {
  if (receipt.kind !== "committed") throw new Error("expected committed write receipt");
  return await receipt.txId;
}

function deferred<T>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((resolvePromise, rejectPromise) => {
    resolve = resolvePromise;
    reject = rejectPromise;
  });
  return { promise, resolve, reject };
}

describe("NativeRuntimeAdapter server transport", () => {
  afterEach(() => {
    globalThis.WebSocket = previousWebSocket;
  });

  it.each(["browser", "node"])(
    "parks a pending %s read until the core has work, without a busy loop",
    async (host) => {
      let answered = false;
      const poll = vi.fn<() => Uint8Array | null>(() => (answered ? Uint8Array.of(0, 0) : null));
      let nativeWake!: (urgency: string) => void;
      const runtime = NativeRuntimeAdapter.fromDb(
        fakeDb({
          all: () => ({ poll, cancel: () => undefined }),
          tick: () => undefined,
          setTickScheduler: (callback: (urgency: string) => void) => {
            nativeWake = callback;
          },
        }) as never,
        testSchema,
        new Uint8Array(16),
        TEST_RUNTIME_AUTHOR,
        1,
        true,
      );
      if (host === "browser") vi.stubGlobal("location", new URL("https://example.test"));
      vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
      const hostTurn = () => new Promise<void>((resolve) => setImmediate(resolve));
      try {
        const query = JSON.stringify({
          table: "todos",
          array_subqueries: [
            { column_name: "related", table: "todos", inner_column: "id", outer_column: "id" },
          ],
        });
        let rows: unknown;
        const read = runtime.query(query, null, "local-first").then((result) => {
          rows = result;
        });
        // Ten idle seconds, over many host turns: the read sleeps between
        // fallback polls instead of polling on every turn.
        for (let step = 0; step < 100; step += 1) {
          await vi.advanceTimersByTimeAsync(100);
          for (let turn = 0; turn < 20; turn += 1) await hostTurn();
        }
        const idlePolls = poll.mock.calls.length;
        expect(idlePolls).toBeLessThanOrEqual(10_000 / 50 + 20);

        // Native work wakes the read on the tick that follows, with no timer.
        answered = true;
        nativeWake("immediate");
        for (let turn = 0; turn < 5 && rows === undefined; turn += 1) await hostTurn();
        expect(rows).toEqual([]);
        await read;
      } finally {
        vi.useRealTimers();
        vi.unstubAllGlobals();
        await runtime.close();
      }
    },
  );

  // How a binding hands the host a tick its core asked for: wasm calls the
  // scheduler during the call that asked; napi's threadsafe function calls
  // it on a later turn, coalescing the requests made before it into one
  // callback, and counts every request (`tickRequests`).
  const tickDeliveries = {
    synchronous: (deliver: () => void) => deliver(),
    "on a microtask": (deliver: () => void) => queueMicrotask(deliver),
    "on a later host turn": (deliver: () => void) => setImmediate(deliver),
  };

  it.each(
    (["browser", "node"] as const).flatMap((host) =>
      (Object.keys(tickDeliveries) as (keyof typeof tickDeliveries)[]).map(
        (delivery) => [host, delivery] as const,
      ),
    ),
  )(
    "does not wake a pending %s read for the tick its own poll asks for, delivered %s",
    async (host, delivery) => {
      let nativeWake!: (urgency: string) => void;
      let requested = false;
      let requests = 0;
      const requestTick = () => {
        requests += 1;
        if (requested) return;
        requested = true;
        tickDeliveries[delivery](() => {
          requested = false;
          nativeWake("immediate");
        });
      };
      let answered = false;
      // Like a read that still owes requests: every poll asks for a tick.
      const poll = vi.fn<() => Uint8Array | null>(() => {
        if (answered) return Uint8Array.of(0, 0);
        requestTick();
        return null;
      });
      const runtime = NativeRuntimeAdapter.fromDb(
        fakeDb({
          all: () => ({ poll, cancel: () => undefined }),
          tick: () => undefined,
          setTickScheduler: (callback: (urgency: string) => void) => {
            nativeWake = callback;
          },
          ...(delivery === "synchronous" ? {} : { tickRequests: () => requests }),
        }) as never,
        testSchema,
        new Uint8Array(16),
        TEST_RUNTIME_AUTHOR,
        1,
        true,
      );
      if (host === "browser") vi.stubGlobal("location", new URL("https://example.test"));
      vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
      const hostTurn = () => new Promise<void>((resolve) => setImmediate(resolve));
      try {
        const query = JSON.stringify({
          table: "todos",
          array_subqueries: [
            { column_name: "related", table: "todos", inner_column: "id", outer_column: "id" },
          ],
        });
        let rows: unknown;
        const read = runtime.query(query, null, "local-first").then((result) => {
          rows = result;
        });
        // Host turns still run, and the read only polls on its fallback timer.
        for (let step = 0; step < 100; step += 1) {
          await vi.advanceTimersByTimeAsync(100);
          for (let turn = 0; turn < 20; turn += 1) await hostTurn();
        }
        expect(poll.mock.calls.length).toBeLessThanOrEqual(10_000 / 50 + 20);

        // Work the read didn't ask for still wakes it, with no timer.
        answered = true;
        requestTick();
        for (let turn = 0; turn < 10 && rows === undefined; turn += 1) await hostTurn();
        expect(rows).toEqual([]);
        await read;
      } finally {
        vi.useRealTimers();
        vi.unstubAllGlobals();
        await runtime.close();
      }
    },
  );

  it.each(["browser", "node"])(
    "does not wake a pending %s read for its own deadline until it passes",
    async (host) => {
      let nativeWake!: (first: Error | null, urgency: string) => void;
      const deadlineAt = 14_000;
      let answered = false;
      let requests = 0;
      // A remote read re-announces its coverage deadline on every poll, and
      // asks for the tick that sends what it owes. napi delivers both on a
      // later turn, as its threadsafe function does, and counts the tick.
      const poll = vi.fn<() => Uint8Array | null>(() => {
        if (answered) return Uint8Array.of(0, 0);
        const left = Math.max(0, deadlineAt - Date.now());
        requests += 1;
        setImmediate(() => {
          nativeWake(null, `after:${left}`);
          nativeWake(null, "immediate");
        });
        return null;
      });
      const runtime = NativeRuntimeAdapter.fromDb(
        fakeDb({
          all: () => ({ poll, cancel: () => undefined }),
          tick: () => undefined,
          setTickScheduler: (callback: (first: Error | null, urgency: string) => void) => {
            nativeWake = callback;
          },
          tickRequests: () => requests,
        }) as never,
        testSchema,
        new Uint8Array(16),
        TEST_RUNTIME_AUTHOR,
        1,
        true,
      );
      if (host === "browser") vi.stubGlobal("location", new URL("https://example.test"));
      vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date", "performance"] });
      vi.setSystemTime(0);
      const hostTurn = () => new Promise<void>((resolve) => setImmediate(resolve));
      try {
        const query = JSON.stringify({
          table: "todos",
          array_subqueries: [
            { column_name: "related", table: "todos", inner_column: "id", outer_column: "id" },
          ],
        });
        let rows: unknown;
        const read = runtime.query(query, null, "local-first").then((result) => {
          rows = result;
        });
        // Ten seconds before the deadline: fallback polls only.
        for (let step = 0; step < 100; step += 1) {
          await vi.advanceTimersByTimeAsync(100);
          for (let turn = 0; turn < 20; turn += 1) await hostTurn();
        }
        expect(poll.mock.calls.length).toBeLessThanOrEqual(10_000 / 50 + 20);

        // The deadline passing is news: the read is polled at once, without
        // waiting out its fallback timer.
        await vi.advanceTimersByTimeAsync(deadlineAt - 1 - Date.now());
        for (let turn = 0; turn < 20; turn += 1) await hostTurn();
        answered = true;
        await vi.advanceTimersByTimeAsync(1);
        for (let turn = 0; turn < 10 && rows === undefined; turn += 1) await hostTurn();
        expect(rows).toEqual([]);
        await read;
      } finally {
        vi.useRealTimers();
        vi.unstubAllGlobals();
        await runtime.close();
      }
    },
  );

  it("ends a parked pending read as soon as the runtime closes", async () => {
    const runtime = NativeRuntimeAdapter.fromDb(
      fakeDb({
        all: () => ({ poll: () => null, cancel: () => undefined }),
        tick: () => undefined,
      }) as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    try {
      const query = JSON.stringify({
        table: "todos",
        array_subqueries: [
          { column_name: "related", table: "todos", inner_column: "id", outer_column: "id" },
        ],
      });
      const read = runtime.query(query, null, "local-first");
      void read.catch(() => undefined);
      await vi.advanceTimersByTimeAsync(1_000);
      const closing = runtime.close();
      await expect(read).rejects.toThrow("cancelled by runtime shutdown");
      await closing;
    } finally {
      vi.useRealTimers();
    }
  });

  it("keeps unreadable rows from a native transaction relation snapshot", async () => {
    const omission = { table: "todos", id: "missing", column: "title", code: "key-pending" };
    const all = vi.fn((..._args: unknown[]) => ({
      poll: () => new Uint8Array([0, 0]), // Empty relation snapshot: root count and row batches.
      cancel: () => undefined,
      unreadable: () => JSON.stringify([omission]),
    }));
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () => fakeDb({ all, tick: () => undefined }),
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    try {
      const openTransactionId = runtime.beginTransaction("mergeable", createOpenTransactionId());
      const query = JSON.stringify({
        table: "todos",
        array_subqueries: [
          { column_name: "related", table: "todos", inner_column: "id", outer_column: "id" },
        ],
      });
      const rows = await runtime.query(
        query,
        null,
        "local-first",
        JSON.stringify({ transaction_id: openTransactionId }),
      );
      expect(rows).toEqual([]);
      expect(all.mock.calls[0]?.[2]).toBe(openTransactionId);
      expect(unreadableRows(rows as unknown[])).toEqual([omission]);
    } finally {
      await runtime.close();
    }
  });

  it("coalesces receive deadlines, advances earlier wakes and re-arms later peers", async () => {
    vi.useFakeTimers();
    let schedule: ((urgency: "immediate" | "deferred" | `after:${number}`) => void) | undefined;
    const deadlines = [10, 100];
    let ticks = 0;
    const start = performance.now();
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            setTickScheduler: (callback: typeof schedule) => {
              schedule = callback;
            },
            tick: () => {
              ticks += 1;
              const elapsed = performance.now() - start;
              while (deadlines.length && deadlines[0]! <= elapsed) deadlines.shift();
              if (deadlines.length) schedule?.(`after:${deadlines[0]! - elapsed}`);
            },
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    try {
      schedule?.("after:100");
      for (let i = 0; i < 100; i += 1) schedule?.("after:100");
      schedule?.("after:10");
      expect(vi.getTimerCount()).toBe(1);
      await vi.advanceTimersByTimeAsync(9);
      expect(ticks).toBe(0);
      await vi.advanceTimersByTimeAsync(1);
      expect(ticks).toBe(1);
      expect(vi.getTimerCount()).toBe(1);
      await vi.advanceTimersByTimeAsync(90);
      expect(ticks).toBe(2);
      expect(vi.getTimerCount()).toBe(0);
      schedule?.("after:100");
      await runtime.close();
      expect(vi.getTimerCount()).toBe(0);
    } finally {
      await runtime.close();
      vi.useRealTimers();
    }
  });

  it("marks external peer admission as requiring a distinct peer pass", () => {
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () => fakeDb({ tick: () => undefined }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    const peerWork: Array<boolean | undefined> = [];
    const unsubscribe = runtime.onPeerTransportWork((requiresDistinctPass) =>
      peerWork.push(requiresDistinctPass),
    );

    runtime.notifyPeerTransportActivity();

    expect(peerWork).toEqual([true]);
    unsubscribe();
  });

  it.each([
    [
      "transport mentioning a nested rejection",
      Object.assign(
        new Error("Protocol: upstream reported WriteRejected: quoted peer diagnostic"),
        {
          code: "protocol",
        },
      ),
    ],
    // Only the core code classifies a rejection; rejection-shaped text alone does not.
    ["uncoded rejection-shaped text", new Error("WriteRejected: no core code")],
    [
      "not-observed",
      Object.assign(new Error("NotObserved: transaction is not resident"), {
        code: "not_observed",
      }),
    ],
    [
      "schema",
      Object.assign(new Error("Schema: invalid authored branch value"), { code: "schema" }),
    ],
    ["cancellation", Object.assign(new Error("operation cancelled"), { name: "AbortError" })],
    ["unknown", new Error("unknown lifecycle failure")],
  ])("preserves %s lifecycle errors from native write waits", async (_kind, nativeError) => {
    const write = {
      ...fakeWrite(),
      wait: async () => {
        throw nativeError;
      },
    };
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () => fakeDb({ insert: () => write, tick: () => undefined }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    const inserted = runtime.insert(
      "todos",
      { title: { type: "Text", value: "lifecycle passthrough" } },
      null,
      "00000000-0000-0000-0000-000000000010",
    );

    await expect(runtime.waitForTransaction(await committedTxId(inserted), "local")).rejects.toBe(
      nativeError,
    );

    const admissionRuntime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            insert: () => {
              throw nativeError;
            },
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    let admissionError: unknown;
    try {
      admissionRuntime.insert(
        "todos",
        { title: { type: "Text", value: "admission passthrough" } },
        null,
        "00000000-0000-0000-0000-000000000012",
      );
    } catch (error) {
      admissionError = error;
    }
    expect(admissionError).toBe(nativeError);
  });

  it("normalizes a terminal native WriteRejected error", async () => {
    const write = {
      ...fakeWrite(),
      wait: async () => {
        throw Object.assign(new Error("WriteRejected: queued write was denied"), {
          code: "write_rejected",
        });
      },
    };
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () => fakeDb({ insert: () => write, tick: () => undefined }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    const inserted = runtime.insert(
      "todos",
      { title: { type: "Text", value: "terminal rejection" } },
      null,
      "00000000-0000-0000-0000-000000000011",
    );

    await expect(
      runtime.waitForTransaction(await committedTxId(inserted), "local"),
    ).rejects.toMatchObject({
      kind: "rejected",
      transactionId: await committedTxId(inserted),
      code: "write_rejected",
      reason: "queued write was denied",
    });
  });

  it("surfaces a native local serializable conflict as PersistedWriteRejectedError", async () => {
    const conflictedWrite = {
      ...fakeWrite(),
      wait: async () => {
        throw Object.assign(
          new Error(
            "(transaction_conflict): row visible parent changed since transaction write was staged",
          ),
          { code: "transaction_conflict" },
        );
      },
    };
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({ commitTransaction: () => conflictedWrite, tick: () => undefined }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    const openTransactionId = runtime.beginTransaction(
      "serializable",
      "00000000-0000-0000-0000-000000000013" as never,
    );
    const txId = runtime.commitTransaction(openTransactionId);

    await expect(runtime.waitForTransaction(txId, "local")).rejects.toMatchObject({
      kind: "rejected",
      transactionId: txId,
      code: "transaction_conflict",
      reason: "row visible parent changed since transaction write was staged",
    });

    const client = JazzClient.connectWithRuntime(runtime as never, {
      appId: "test-app",
      schema: {},
    });
    const error = await client.waitForSerializableTransaction(txId).then(
      () => undefined,
      (caught: unknown) => caught,
    );
    expect(error).toBeInstanceOf(PersistedWriteRejectedError);
    expect(error).toMatchObject({
      transactionId: txId,
      code: "transaction_conflict",
      reason: "row visible parent changed since transaction write was staged",
    });
  });

  it("connects the native upstream transport to the scoped websocket endpoint", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const transport = new FakeTransport([Uint8Array.from([2, 2, 3])]);
    const runtimeAuthor = new TextEncoder().encode('["urn:jazz:test","runtime-user"]');
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            connectUpstream: () => transport,
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      runtimeAuthor,
      1,
      true,
    );

    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await waitForFakeWebSocketNegotiation();
    await waitForServerPumpTimer();

    expect(sockets).toHaveLength(1);
    expect(sockets[0]!.url).toBe("ws://127.0.0.1:4200/apps/app-a/ws");
    expect(sockets[0]!.sent[0]).toEqual(encodeWebSocketPrelude("{}", runtimeAuthor));
    const helloBatch = decodeWebSocketFrameBatch(sockets[0]!.sent[1]! as Uint8Array);
    expect(helloBatch).toHaveLength(1);
    expect(isWireHello(helloBatch[0]!)).toBe(true);
    expect(decodeWebSocketFrameBatch(sockets[0]!.sent[2]! as Uint8Array)).toEqual([
      Uint8Array.from([2, 2, 3]),
    ]);
    expect(transport.closed).toBe(false);

    runtime.updateAuth(JSON.stringify({ jwt_token: "fresh.jwt" }));
    await Promise.resolve();
    await Promise.resolve();

    expect(sockets).toHaveLength(2);
    expect(sockets[0]!.closed).toBe(true);
    expect(JSON.parse(sockets[1]!.sent[0] as string)).toEqual({
      peer_identity: '["urn:jazz:test","runtime-user"]',
      auth: {
        sub: "runtime-user",
        jwt_token: "fresh.jwt",
      },
      sub: "runtime-user",
      jwt_token: "fresh.jwt",
    });

    runtime.disconnect();

    expect(sockets[1]!.closed).toBe(true);
  });

  // SPEC 8 §8.1.1: an app with an encrypted text column refuses a link that
  // did not negotiate FEATURE_ENCRYPTED_TEXT_MERGE, so a binding without
  // session context still takes the features the Hellos agreed on.
  it("gives a link without session context the features the server negotiated", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const connected: unknown[][] = [];
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            connectUpstream: (...args: unknown[]) => {
              connected.push(args);
              return new FakeTransport([]);
            },
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      new TextEncoder().encode('["urn:jazz:test","runtime-user"]'),
      1,
      true,
    );

    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await waitForFakeWebSocketNegotiation();
    await waitForServerPumpTimer();

    expect(sockets).toHaveLength(1);
    // The carrier keeps the heartbeat and typed reasons for itself.
    expect(connected).toEqual([
      [CLIENT_WIRE_FEATURES & ~FEATURE_HEARTBEAT & ~FEATURE_TYPED_ERROR_REASON],
    ]);
    runtime.disconnect();
  });

  it("reconnects an established upstream after a retryable server restart without publishing a terminal error", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const transports: FakeTransport[] = [];
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            connectUpstream: () => {
              const transport = new FakeTransport([]);
              transports.push(transport);
              return transport;
            },
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    const terminal = vi.fn();
    runtime.onServerTransportError(terminal);
    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await runtime.waitForUpstreamServerConnection();
    sockets[0]!.emitServerClose();
    await runtime.waitForUpstreamServerConnection();
    expect(sockets).toHaveLength(2);
    expect(transports).toHaveLength(2);
    expect(transports[0]!.closed).toBe(true);
    expect(terminal).not.toHaveBeenCalled();
    await runtime.close();
  });

  it("reconnects a local-first upstream whose heartbeat link went silent (R39)", async () => {
    vi.useFakeTimers();
    FakeWebSocket.serverFeatures = CLIENT_WIRE_FEATURES | FEATURE_HEARTBEAT;
    try {
      const sockets: FakeWebSocket[] = [];
      globalThis.WebSocket = class extends FakeWebSocket {
        constructor(url: string) {
          super(url);
          sockets.push(this);
        }
      } as unknown as typeof WebSocket;
      const runtime = new NativeRuntimeAdapter(
        {
          openMemory: () =>
            fakeDb({ connectUpstream: () => new FakeTransport([]), tick: () => undefined }),
          openBrowser: async () => {
            throw new Error("not used");
          },
        } as never,
        testSchema,
        new Uint8Array(16),
        TEST_RUNTIME_AUTHOR,
        1,
        true,
      );
      const terminal = vi.fn();
      runtime.onServerTransportError(terminal);
      runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
      await runtime.waitForUpstreamServerConnection();
      // The socket stays "open" but nothing arrives: no close event ever comes.
      await vi.advanceTimersByTimeAsync(HEARTBEAT_SILENCE_MS + 1_000);
      await vi.advanceTimersByTimeAsync(5_000);
      expect(sockets.length).toBeGreaterThanOrEqual(2);
      expect(sockets[0]!.closed).toBe(true);
      await runtime.waitForUpstreamServerConnection();
      expect(terminal).not.toHaveBeenCalled();
      await runtime.close();
    } finally {
      FakeWebSocket.serverFeatures = CLIENT_WIRE_FEATURES;
      vi.useRealTimers();
    }
  });

  it.each([
    [
      "a coverage timeout Error (NAPI)",
      new Error("NotObserved: Timed out waiting for query coverage"),
    ],
    ["a coverage timeout string (WASM)", "NotObserved: Timed out waiting for query coverage"],
    ["an unrelated read failure", new Error("PermissionDenied: read rejected")],
  ])(
    "keeps reconnecting after a local read's background refresh fails with %s",
    async (_case, failure) => {
      const sockets: FakeWebSocket[] = [];
      globalThis.WebSocket = class extends FakeWebSocket {
        constructor(url: string) {
          super(url);
          sockets.push(this);
        }
      } as unknown as typeof WebSocket;
      const transports: FakeTransport[] = [];
      let refreshes = 0;
      const runtime = new NativeRuntimeAdapter(
        {
          openMemory: () =>
            fakeDb({
              connectUpstream: () => {
                const transport = new FakeTransport([]);
                transports.push(transport);
                return transport;
              },
              tick: () => undefined,
              all: (_query: object, opts: { tier?: string }) => {
                if (opts.tier !== "remote") return emptyRows();
                refreshes += 1;
                return {
                  poll: () => {
                    throw failure;
                  },
                  cancel: () => undefined,
                };
              },
            }),
          openBrowser: async () => {
            throw new Error("not used");
          },
        } as never,
        testSchema,
        new Uint8Array(16),
        TEST_RUNTIME_AUTHOR,
        1,
        true,
      );
      const terminal = vi.fn();
      runtime.onServerTransportError(terminal);
      runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
      await runtime.waitForUpstreamServerConnection();
      await expect(
        runtime.query(JSON.stringify({ table: "todos" }), null, "local-first"),
      ).resolves.toEqual([]);
      for (let turn = 0; turn < 5 && refreshes === 0; turn += 1) await waitForServerPumpTimer();
      await waitForServerPumpTimer();
      expect(refreshes).toBe(1);
      expect(terminal).not.toHaveBeenCalled();
      expect(transports[0]!.closed).toBe(false);

      // The failed refresh must not have poisoned retry: a later real drop reconnects.
      sockets[0]!.emitServerClose();
      await runtime.waitForUpstreamServerConnection();
      expect(sockets).toHaveLength(2);
      expect(transports).toHaveLength(2);
      expect(terminal).not.toHaveBeenCalled();
      await runtime.close();
    },
  );

  it("retries a first connection that fails before negotiation, as a client opened offline", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
        // The first attempt fails at the network layer before any server hello.
        if (sockets.length === 1) queueMicrotask(() => this.emitServerClose());
      }
    } as unknown as typeof WebSocket;
    const transports: FakeTransport[] = [];
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            connectUpstream: () => {
              const transport = new FakeTransport([]);
              transports.push(transport);
              return transport;
            },
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    const terminal = vi.fn();
    runtime.onServerTransportError(terminal);
    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await vi.waitFor(() => expect(sockets).toHaveLength(2));
    await runtime.waitForUpstreamServerConnection();
    expect(sockets[1]!.closed).toBe(false);
    expect(transports.at(-1)!.closed).toBe(false);
    expect(terminal).not.toHaveBeenCalled();
    await runtime.close();
  });

  it("drops inbound frames a dropped connection left unpumped instead of feeding them to its reconnect", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const transports: FakeTransport[] = [];
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            connectUpstream: () => {
              const transport = new FakeTransport([]);
              transports.push(transport);
              return transport;
            },
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    const terminal = vi.fn();
    runtime.onServerTransportError(terminal);
    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await runtime.waitForUpstreamServerConnection();
    await waitForServerPumpTimer();
    expect(transports).toHaveLength(1);

    // The carrier reports the close after its message handler settles. Hold
    // this pump request so the frame is still queued when the close reaches the runtime.
    const schedule = vi
      .spyOn(runtime as unknown as { scheduleServerPump(): void }, "scheduleServerPump")
      .mockImplementationOnce(() => {});
    const staleFrame = Uint8Array.from([7, 7, 7]);
    sockets[0]!.emitMessage(encodeWebSocketFrameBatch([staleFrame]));
    await Promise.resolve();
    expect(schedule).toHaveBeenCalledOnce();
    schedule.mockRestore();
    expect(transports[0]!.received).toEqual([]);
    sockets[0]!.emitServerClose();

    await vi.waitFor(() => expect(sockets).toHaveLength(2));
    await runtime.waitForUpstreamServerConnection();
    expect(transports).toHaveLength(2);
    expect(transports[0]!.closed).toBe(true);
    // The frame belongs to the dropped connection's channel state; the
    // reconnected transport must never see it.
    expect(transports[0]!.received).toEqual([]);
    expect(transports[1]!.received).toEqual([]);
    expect(terminal).not.toHaveBeenCalled();
    await runtime.close();
  });

  it("pumps the first frame after a data frame and retry-later error retire the previous link", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const previousTransport = new FakeTransport([]);
    const successorTransport = new FakeTransport([]);
    const transports = [previousTransport, successorTransport];
    const runtime = NativeRuntimeAdapter.fromDb(
      fakeDb({ connectUpstream: () => transports.shift()!, tick: () => undefined }) as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    try {
      runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
      await runtime.waitForUpstreamServerConnection();
      const retry = new PostcardWriter();
      retry.u64(1); // WireFrame::Error
      retry.u64(6); // NotReady
      retry.u64(3); // Later
      retry.string("account registry unavailable");
      const stale = Uint8Array.of(2, 10);
      sockets[0]!.emitMessage(encodeWebSocketFrameBatch([stale, retry.finish()]));

      await vi.waitFor(() => expect(sockets).toHaveLength(2));
      await runtime.waitForUpstreamServerConnection();
      expect(previousTransport.closed).toBe(true);
      expect(previousTransport.received).toEqual([]);
      const fresh = Uint8Array.of(2, 11);
      sockets[1]!.emitMessage(encodeWebSocketFrameBatch([fresh]));
      await new Promise<void>((resolve) => setImmediate(resolve));
      expect(successorTransport.received).toEqual([fresh]);
    } finally {
      await runtime.close();
    }
  });

  it("drops outbound frames a dropped connection produced instead of sending them on its reconnect", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const transports: FakeTransport[] = [];
    const staleFrame = Uint8Array.from([9, 9, 9]);
    let dropDuringTick = false;
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            connectUpstream: () => {
              const transport = new FakeTransport([]);
              transports.push(transport);
              return transport;
            },
            tick: () => {
              if (!dropDuringTick) return;
              dropDuringTick = false;
              // The core produces a frame for the first connection's channel
              // while its socket drops underneath the tick.
              transports[0]!.auxiliaryOutgoing.push(staleFrame);
              sockets[0]!.emitServerClose();
            },
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    const terminal = vi.fn();
    runtime.onServerTransportError(terminal);
    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await runtime.waitForUpstreamServerConnection();
    await waitForServerPumpTimer();

    dropDuringTick = true;
    sockets[0]!.emitMessage(encodeWebSocketFrameBatch([Uint8Array.from([7, 7, 7])]));
    await waitForServerPumpTimer();
    await runtime.waitForUpstreamServerConnection();
    await waitForServerPumpTimer();
    expect(sockets).toHaveLength(2);

    // The frame belongs to the dropped connection's channel state; the
    // reconnected socket must never carry it.
    const sentOnReconnect = sockets[1]!.sent
      .filter((frame): frame is Uint8Array => frame instanceof Uint8Array)
      .slice(1)
      .flatMap((batch) => decodeWebSocketFrameBatch(batch));
    expect(sentOnReconnect).not.toContainEqual(staleFrame);
    expect(terminal).not.toHaveBeenCalled();
    await runtime.close();
  });

  it("turns a pump failure during a parked read into one transport error without an uncaught exception or unhandled rejection", async () => {
    globalThis.WebSocket = FakeWebSocket as unknown as typeof WebSocket;
    const pumpFailure = Object.assign(new Error("Storage: disk I/O error"), { code: "storage" });
    let failTicks = false;
    let polls = 0;
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            connectUpstream: () => new FakeTransport([]),
            tick: () => {
              if (!failTicks) return;
              // Fail only the tick the read's pump drives.
              failTicks = false;
              throw pumpFailure;
            },
            all: () => ({
              poll: () => {
                polls++;
                failTicks = true;
                return null;
              },
              cancel: () => undefined,
            }),
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    const unhandled = vi.fn();
    const uncaught = vi.fn();
    process.on("unhandledRejection", unhandled);
    process.on("uncaughtException", uncaught);
    try {
      const terminal = vi.fn();
      runtime.onServerTransportError(terminal);
      runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
      await runtime.waitForUpstreamServerConnection();

      await expect(
        runtime.query(JSON.stringify({ table: "todos" }), null, "remote"),
      ).rejects.toThrow("core tick failed: Storage: disk I/O error");
      await waitForServerPumpTimer();

      expect(polls).toBeGreaterThan(0);
      expectOneCoreTickFailure(terminal, pumpFailure);
      expect(uncaught).not.toHaveBeenCalled();
      expect(unhandled).not.toHaveBeenCalled();
    } finally {
      process.off("unhandledRejection", unhandled);
      process.off("uncaughtException", uncaught);
      await runtime.close().catch(() => undefined);
    }
  });

  it("reports a failed scheduler-woken core tick on a connected client as one terminal transport error", async () => {
    globalThis.WebSocket = FakeWebSocket as unknown as typeof WebSocket;
    const tickFailure = new Error("scheduled core tick failed");
    let schedulerCallback: ((urgency: "immediate" | "deferred") => void) | undefined;
    let failTicks = false;
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            setTickScheduler: (callback: typeof schedulerCallback) => {
              schedulerCallback = callback;
            },
            connectUpstream: () => new FakeTransport([]),
            tick: () => {
              if (!failTicks) return;
              failTicks = false;
              throw tickFailure;
            },
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    const unhandled = vi.fn();
    const uncaught = vi.fn();
    process.on("unhandledRejection", unhandled);
    process.on("uncaughtException", uncaught);
    try {
      const terminal = vi.fn();
      runtime.onServerTransportError(terminal);
      runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
      await runtime.waitForUpstreamServerConnection();

      failTicks = true;
      schedulerCallback?.("immediate");
      await new Promise<void>((resolve) => setTimeout(resolve, 0));

      expect(failTicks).toBe(false);
      expectOneCoreTickFailure(terminal, tickFailure);
      expect(uncaught).not.toHaveBeenCalled();
      expect(unhandled).not.toHaveBeenCalled();
    } finally {
      process.off("unhandledRejection", unhandled);
      process.off("uncaughtException", uncaught);
      await runtime.close().catch(() => undefined);
    }
  });

  it.each([
    { code: 6, name: "not_ready", message: "account registry unavailable" },
    { code: 4, name: "backpressure", message: "wire frame queue backpressure" },
  ])(
    "reconnects after a negotiated Core ends the link with a retry-later $name error",
    async ({ code, message }) => {
      const sockets: FakeWebSocket[] = [];
      globalThis.WebSocket = class extends FakeWebSocket {
        constructor(url: string) {
          super(url);
          sockets.push(this);
        }
      } as unknown as typeof WebSocket;
      const transports: FakeTransport[] = [];
      const runtime = new NativeRuntimeAdapter(
        {
          openMemory: () =>
            fakeDb({
              connectUpstream: () => {
                const transport = new FakeTransport([]);
                transports.push(transport);
                return transport;
              },
              tick: () => undefined,
            }),
          openBrowser: async () => {
            throw new Error("not used");
          },
        } as never,
        testSchema,
        new Uint8Array(16),
        TEST_RUNTIME_AUTHOR,
        1,
        true,
      );
      const terminal = vi.fn();
      runtime.onServerTransportError(terminal);
      runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
      await runtime.waitForUpstreamServerConnection();
      const error = new PostcardWriter();
      error.u64(1); // WireFrame::Error
      error.u64(code);
      error.u64(3); // Later
      error.string(message);
      sockets[0]!.emitMessage(encodeWebSocketFrameBatch([error.finish()]));
      // The server closes the socket once the error frame has been delivered.
      await new Promise((resolve) => setTimeout(resolve, 0));
      sockets[0]!.emitServerClose();
      await vi.waitFor(() => expect(sockets).toHaveLength(2));
      await runtime.waitForUpstreamServerConnection();
      expect(sockets).toHaveLength(2);
      expect(transports).toHaveLength(2);
      expect(transports[0]!.closed).toBe(true);
      expect(terminal).not.toHaveBeenCalled();
      await runtime.close();
    },
  );

  // R42: a server at its connection cap per user refuses a new connection
  // before its hello with `backpressure` / `later`. The link reports that
  // refusal at once, naming the cap, and keeps retrying with backoff.

  for (const wake of ["scheduler", "server pump"] as const) {
    it(`publishes a ${wake} core tick failure that ends while a reconnect replaces the connection it began on`, async () => {
      const sockets: FakeWebSocket[] = [];
      globalThis.WebSocket = class extends FakeWebSocket {
        constructor(url: string) {
          super(url);
          sockets.push(this);
        }
      } as unknown as typeof WebSocket;
      const tickFailure = Object.assign(new Error("Storage: database disk image is malformed"), {
        code: "storage",
      });
      let schedulerCallback: ((urgency: "immediate" | "deferred") => void) | undefined;
      let holdTick = false;
      let tickStarted: (() => void) | undefined;
      let failHeldTick: (() => void) | undefined;
      const runtime = new NativeRuntimeAdapter(
        {
          openMemory: () =>
            fakeDb({
              setTickScheduler: (callback: typeof schedulerCallback) => {
                schedulerCallback = callback;
              },
              connectUpstream: () => new FakeTransport([]),
              tick: () => {
                if (!holdTick) return;
                holdTick = false;
                tickStarted?.();
                return new Promise<void>((_resolve, reject) => {
                  failHeldTick = () => reject(tickFailure);
                });
              },
            }),
          openBrowser: async () => {
            throw new Error("not used");
          },
        } as never,
        testSchema,
        new Uint8Array(16),
        TEST_RUNTIME_AUTHOR,
        1,
        true,
      );
      const unhandled = vi.fn();
      const uncaught = vi.fn();
      process.on("unhandledRejection", unhandled);
      process.on("uncaughtException", uncaught);
      try {
        const terminal = vi.fn();
        runtime.onServerTransportError(terminal);
        runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
        await runtime.waitForUpstreamServerConnection();
        await waitForServerPumpTimer();

        // A tick starts on the first connection, woken by the core's
        // scheduler or by the pump an inbound frame starts...
        holdTick = true;
        const started = new Promise<void>((resolve) => {
          tickStarted = resolve;
        });
        if (wake === "scheduler") schedulerCallback?.("immediate");
        else sockets[0]!.emitMessage(encodeWebSocketFrameBatch([Uint8Array.from([7, 7, 7])]));
        await started;
        // ...the server restarts while it runs, which retires that connection...
        sockets[0]!.emitServerClose();
        await waitForServerPumpTimer();
        expect(terminal).not.toHaveBeenCalled();
        // ...and then the tick fails. The failure is the core's, not the
        // retired connection's, so it is still published.
        failHeldTick!();
        await waitForServerPumpTimer();

        expectOneCoreTickFailure(terminal, tickFailure);
        expect(uncaught).not.toHaveBeenCalled();
        expect(unhandled).not.toHaveBeenCalled();
      } finally {
        process.off("unhandledRejection", unhandled);
        process.off("uncaughtException", uncaught);
        await runtime.close().catch(() => undefined);
      }
    });
  }
  it("publishes a pre-hello backpressure refusal with the server's reason and retries", async () => {
    const sockets: FakeWebSocket[] = [];
    let refuse = true;
    const refusal =
      "websocket connection cap per user reached: this user already has 2 open connections";
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
      override send(data: Uint8Array | string): void {
        if (refuse && typeof data !== "string" && isClientHelloBatch(data)) {
          const error = new PostcardWriter();
          error.u64(1); // WireFrame::Error
          error.u64(4); // Backpressure
          error.u64(3); // Later
          error.string(refusal);
          // The server closes the socket once the error frame has been delivered.
          queueMicrotask(() => {
            this.emitMessage(encodeWebSocketFrameBatch([error.finish()]));
            setTimeout(() => this.emitServerClose(), 0);
          });
          return;
        }
        super.send(data);
      }
    } as unknown as typeof WebSocket;
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({ connectUpstream: () => new FakeTransport([]), tick: () => undefined }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    const terminal = vi.fn();
    runtime.onServerTransportError(terminal);
    try {
      runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");

      await vi.waitFor(
        () =>
          expect(runtime.upstreamLinkStatus()).toEqual({
            state: "offline",
            reason: "network",
            retrying: true,
          }),
        { timeout: 5_000 },
      );
      expect(runtime.lastLinkFailure()).toMatchObject({ kind: "network", message: refusal });

      refuse = false;
      await vi.waitFor(() => expect(runtime.upstreamLinkStatus()).toEqual({ state: "connected" }), {
        timeout: 15_000,
      });
      expect(sockets.length).toBeGreaterThan(1);
      // The refusal is reported once, as an outage that keeps retrying.
      expect(terminal).toHaveBeenCalledWith(expect.objectContaining({ message: refusal }), {
        retrying: true,
      });
      expect(terminal).not.toHaveBeenCalledWith(expect.anything(), { retrying: false });
    } finally {
      refuse = false;
      await runtime.close();
    }
  }, 30_000);

  it.each(["disconnect", "close"] as const)(
    "cancels an established-network retry on %s",
    async (action) => {
      const sockets: FakeWebSocket[] = [];
      globalThis.WebSocket = class extends FakeWebSocket {
        constructor(url: string) {
          super(url);
          sockets.push(this);
        }
      } as unknown as typeof WebSocket;
      const runtime = new NativeRuntimeAdapter(
        {
          openMemory: () =>
            fakeDb({ connectUpstream: () => new FakeTransport([]), tick: () => undefined }),
          openBrowser: async () => {
            throw new Error("not used");
          },
        } as never,
        testSchema,
        new Uint8Array(16),
        TEST_RUNTIME_AUTHOR,
        1,
        true,
      );
      const terminal = vi.fn();
      runtime.onServerTransportError(terminal);
      runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
      await runtime.waitForUpstreamServerConnection();
      sockets[0]!.emitServerClose();
      await runtime[action]();
      await new Promise((resolve) => setTimeout(resolve, 150));
      expect(sockets).toHaveLength(1);
      expect(terminal).not.toHaveBeenCalled();
      await runtime.close();
    },
  );

  it("keeps a Global wait pending through an outage longer than ten seconds (#3923)", async () => {
    vi.useFakeTimers();
    const sockets: FakeWebSocket[] = [];
    let serverDown = false;
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
        if (serverDown) queueMicrotask(() => this.emitServerClose());
      }
    } as unknown as typeof WebSocket;
    const armed = deferred<void>();
    const settlement = deferred<void>();
    const write = {
      ...fakeWrite(),
      wait: (tier: string) => {
        if (tier === "local") return Promise.resolve();
        armed.resolve();
        return settlement.promise;
      },
    };
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            insert: () => write,
            all: () => new Uint8Array([0]),
            connectUpstream: () => new FakeTransport([]),
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    const outcome = (promise: Promise<unknown>) => {
      const state: { value: unknown } = { value: "pending" };
      promise.then(
        () => (state.value = "resolved"),
        (error: unknown) => (state.value = error),
      );
      return state;
    };
    try {
      const terminal = vi.fn();
      runtime.onServerTransportError(terminal);
      runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
      await runtime.waitForUpstreamServerConnection();
      expect(runtime.remoteLinkState()).toBe("connected");
      const insertTodo = async () =>
        await committedTxId(
          runtime.insert(
            "todos",
            { title: { type: "Text", value: "pending during outage" } },
            null,
            "00000000-0000-0000-0000-000000000009",
          ),
        );
      const txId = await insertTodo();
      const beforeOutage = outcome(runtime.waitForTransaction(txId, "global"));
      await armed.promise;

      serverDown = true;
      sockets[0]!.emitServerClose();
      const readDuringOutage = runtime.query(JSON.stringify({ table: "todos" }), null, "remote");
      const readRejected = expect(readDuringOutage).rejects.toThrow("websocket closed");
      await vi.advanceTimersByTimeAsync(60_000);

      // The outage is reported once and remote reads fail, but the client
      // keeps retrying well past the former 10-attempt (~7.5 s) cutoff and
      // write waits stay pending instead of rejecting.
      await readRejected;
      expect(terminal).toHaveBeenCalledTimes(1);
      expect(terminal).toHaveBeenCalledWith(expect.any(Error), { retrying: true });
      expect(sockets.length).toBeGreaterThan(11);
      expect(runtime.remoteLinkState()).toBe("unavailable");
      expect(beforeOutage.value).toBe("pending");
      const issuedDuringOutage = outcome(runtime.waitForTransaction(txId, "global"));
      await vi.advanceTimersByTimeAsync(1_000);
      expect(issuedDuringOutage.value).toBe("pending");
      // Backoff is capped: an idle minute-long outage is not a reconnect storm.
      expect(sockets.length).toBeLessThan(40);

      serverDown = false;
      const attemptsBeforeRecovery = sockets.length;
      await vi.advanceTimersByTimeAsync(5_000);
      expect(sockets.length).toBeGreaterThan(attemptsBeforeRecovery);
      await runtime.waitForUpstreamServerConnection();
      expect(runtime.remoteLinkState()).toBe("connected");
      await expect(
        runtime.query(JSON.stringify({ table: "todos" }), null, "remote"),
      ).resolves.toEqual([]);
      expect(beforeOutage.value).toBe("pending");
      expect(issuedDuringOutage.value).toBe("pending");

      // Every wait settles once the server acknowledges the write.
      const afterRecovery = outcome(runtime.waitForTransaction(await insertTodo(), "global"));
      settlement.resolve();
      await vi.advanceTimersByTimeAsync(100);
      expect(beforeOutage.value).toBe("resolved");
      expect(issuedDuringOutage.value).toBe("resolved");
      expect(afterRecovery.value).toBe("resolved");
      expect(terminal).toHaveBeenCalledTimes(1);
    } finally {
      settlement.resolve();
      await runtime.close();
      vi.useRealTimers();
    }
  });

  it("rejects a Global wait held through an outage once the reconnect hits a terminal error", async () => {
    vi.useFakeTimers();
    const sockets: FakeWebSocket[] = [];
    let serverDown = false;
    let refuseNextConnection = false;
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
        if (serverDown) queueMicrotask(() => this.emitServerClose());
        else if (refuseNextConnection)
          queueMicrotask(() => this.emitMessage(new Uint8Array([0xff, 0xff, 0xff])));
      }
    } as unknown as typeof WebSocket;
    const settlement = deferred<void>();
    const write = {
      ...fakeWrite(),
      wait: (tier: string) => (tier === "local" ? Promise.resolve() : settlement.promise),
    };
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            insert: () => write,
            connectUpstream: () => new FakeTransport([]),
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    try {
      const terminal = vi.fn();
      runtime.onServerTransportError(terminal);
      runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
      await runtime.waitForUpstreamServerConnection();
      const txId = await committedTxId(
        runtime.insert(
          "todos",
          { title: { type: "Text", value: "held through outage" } },
          null,
          "00000000-0000-0000-0000-000000000011",
        ),
      );
      let outcome: unknown = "pending";
      void runtime.waitForTransaction(txId, "global").then(
        () => (outcome = "resolved"),
        (error: unknown) => (outcome = error),
      );

      serverDown = true;
      sockets[0]!.emitServerClose();
      await vi.advanceTimersByTimeAsync(60_000);
      expect(terminal).toHaveBeenCalledTimes(1);
      expect(outcome).toBe("pending");

      serverDown = false;
      refuseNextConnection = true;
      await vi.advanceTimersByTimeAsync(5_000);
      expect(outcome).toBeInstanceOf(Error);
      // The retrying outage turned terminal, so the app hears about it again.
      expect(terminal).toHaveBeenCalledTimes(2);
      expect(terminal).toHaveBeenLastCalledWith(expect.any(Error), { retrying: false });
    } finally {
      settlement.resolve();
      await runtime.close();
      vi.useRealTimers();
    }
  });

  it.each(["close", "abort"] as const)(
    "ends a Global wait held through an outage on %s",
    async (end) => {
      vi.useFakeTimers();
      const sockets: FakeWebSocket[] = [];
      let serverDown = false;
      globalThis.WebSocket = class extends FakeWebSocket {
        constructor(url: string) {
          super(url);
          sockets.push(this);
          if (serverDown) queueMicrotask(() => this.emitServerClose());
        }
      } as unknown as typeof WebSocket;
      const settlement = deferred<void>();
      const write = {
        ...fakeWrite(),
        wait: (tier: string) => (tier === "local" ? Promise.resolve() : settlement.promise),
      };
      const runtime = new NativeRuntimeAdapter(
        {
          openMemory: () =>
            fakeDb({
              insert: () => write,
              connectUpstream: () => new FakeTransport([]),
              tick: () => undefined,
            }),
          openBrowser: async () => {
            throw new Error("not used");
          },
        } as never,
        testSchema,
        new Uint8Array(16),
        TEST_RUNTIME_AUTHOR,
        1,
        true,
      );
      try {
        runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
        await runtime.waitForUpstreamServerConnection();
        const txId = await committedTxId(
          runtime.insert(
            "todos",
            { title: { type: "Text", value: "held then ended" } },
            null,
            "00000000-0000-0000-0000-000000000013",
          ),
        );
        const control = new AbortController();
        let outcome: unknown = "pending";
        void runtime.waitForTransaction(txId, "global", { signal: control.signal }).then(
          () => (outcome = "resolved"),
          (error: unknown) => (outcome = error),
        );
        serverDown = true;
        sockets[0]!.emitServerClose();
        await vi.advanceTimersByTimeAsync(30_000);
        expect(outcome).toBe("pending");

        const reason = new Error("caller stopped waiting");
        if (end === "close") await runtime.close();
        else control.abort(reason);
        await vi.advanceTimersByTimeAsync(10);
        if (end === "close") {
          expect(outcome).toBeInstanceOf(Error);
          expect((outcome as Error).message).toMatch(/closed/);
        } else {
          expect(outcome).toBe(reason);
        }
      } finally {
        settlement.resolve();
        await runtime.close();
        vi.useRealTimers();
      }
    },
  );

  it("keeps a tab's remote subscription open while its worker retries, and fails it once terminal", async () => {
    const nativeSubscription = {
      closed: false,
      readAll: () => [],
      close() {
        this.closed = true;
        return true;
      },
    };
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            subscribe: () => nativeSubscription,
            connectUpstream: () => new FakeTransport([]),
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    try {
      const handle = runtime.createSubscription(JSON.stringify({ table: "todos" }), null, "remote");
      const updates = vi.fn();
      runtime.executeSubscription(handle, updates);
      runtime.reportRemoteServerTransportError(new Error("websocket closed (code=1006)"), true);
      expect(nativeSubscription.closed).toBe(false);
      expect(updates).not.toHaveBeenCalledWith(expect.any(Error));
      runtime.reportRemoteServerTransportError(new Error("Protocol: bad frame"), false);
      expect(nativeSubscription.closed).toBe(true);
      expect(updates).toHaveBeenCalledWith(expect.any(Error));
    } finally {
      await runtime.close();
    }
  });

  it("ends waits and remote subscriptions held for a credential nothing renews, until auth is updated", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const settlement = deferred<void>();
    const write = {
      ...fakeWrite(),
      wait: (tier: string) => (tier === "local" ? Promise.resolve() : settlement.promise),
    };
    const nativeSubscription = {
      closed: false,
      readAll: () => [],
      close() {
        this.closed = true;
        return true;
      },
    };
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            insert: () => write,
            subscribe: () => nativeSubscription,
            connectUpstream: () => new FakeTransport([]),
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    const authFailures: string[] = [];
    try {
      // As JazzClient does when no renewer is registered.
      runtime.onAuthFailure((reason) => {
        authFailures.push(reason);
        runtime.endCredentialWait();
      });
      const transportStates: Array<{ message: string; retrying: boolean }> = [];
      runtime.onServerTransportError((error, state) =>
        transportStates.push({ message: error.message, retrying: state.retrying }),
      );
      runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
      await runtime.waitForUpstreamServerConnection();
      const insertTodo = async () =>
        await committedTxId(
          runtime.insert(
            "todos",
            { title: { type: "Text", value: "static token" } },
            null,
            "00000000-0000-0000-0000-000000000014",
          ),
        );
      const txId = await insertTodo();
      let outcome: unknown = "pending";
      void runtime.waitForTransaction(txId, "global").then(
        () => (outcome = "resolved"),
        (error: unknown) => (outcome = error),
      );
      const handle = runtime.createSubscription(JSON.stringify({ table: "todos" }), null, "remote");
      const updates = vi.fn();
      runtime.executeSubscription(handle, updates);

      const frame = new PostcardWriter();
      frame.u64(1);
      frame.u64(3);
      frame.u64(1);
      frame.string("authentication expired");
      sockets[0]!.emitMessage(encodeWebSocketFrameBatch([frame.finish()]));
      await vi.waitFor(() => expect(authFailures).toEqual(["expired"]));
      sockets[0]!.emitServerClose();
      await new Promise((resolve) => setTimeout(resolve, 50));
      // Reported as a renewable refusal, then as terminal once nothing renews it.
      expect(transportStates.map((state) => state.retrying)).toEqual([true, false]);
      expect(outcome).toBeInstanceOf(Error);
      expect(nativeSubscription.closed).toBe(true);
      expect(updates).toHaveBeenCalledWith(expect.any(Error));
      await expect(runtime.waitForTransaction(txId, "global")).rejects.toThrow(
        "authentication expired",
      );

      // A new credential reconnects, and Global waits hold again.
      await runtime.updateAuth('{"jwt_token":"next"}');
      await vi.waitFor(() => expect(sockets).toHaveLength(2));
      let next: unknown = "pending";
      void runtime.waitForTransaction(await insertTodo(), "global").then(
        () => (next = "resolved"),
        (error: unknown) => (next = error),
      );
      await new Promise((resolve) => setTimeout(resolve, 50));
      expect(next).toBe("pending");
      settlement.resolve();
      await vi.waitFor(() => expect(next).toBe("resolved"));
    } finally {
      settlement.resolve();
      await runtime.close();
    }
  });

  it("fails a remote subscription that survived an outage once the reconnect hits a terminal error", async () => {
    vi.useFakeTimers();
    const sockets: FakeWebSocket[] = [];
    let serverDown = false;
    let refuseNextConnection = false;
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
        if (serverDown) queueMicrotask(() => this.emitServerClose());
        // A frame the client cannot decode is a protocol error, which is never retried.
        else if (refuseNextConnection)
          queueMicrotask(() => this.emitMessage(new Uint8Array([0xff, 0xff, 0xff])));
      }
    } as unknown as typeof WebSocket;
    const nativeSubscription = {
      closed: false,
      readAll: () => [],
      close() {
        this.closed = true;
        return true;
      },
    };
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            subscribe: () => nativeSubscription,
            connectUpstream: () => new FakeTransport([]),
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    try {
      const terminal = vi.fn();
      runtime.onServerTransportError(terminal);
      runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
      await runtime.waitForUpstreamServerConnection();
      const handle = runtime.createSubscription(JSON.stringify({ table: "todos" }), null, "remote");
      const updates = vi.fn();
      runtime.executeSubscription(handle, updates);

      serverDown = true;
      sockets[0]!.emitServerClose();
      await vi.advanceTimersByTimeAsync(60_000);
      // The outage is reported, and the subscription waits it out.
      expect(terminal).toHaveBeenCalledTimes(1);
      expect(nativeSubscription.closed).toBe(false);
      expect(updates).not.toHaveBeenCalledWith(expect.any(Error));

      serverDown = false;
      refuseNextConnection = true;
      await vi.advanceTimersByTimeAsync(5_000);
      expect(nativeSubscription.closed).toBe(true);
      expect(updates).toHaveBeenCalledWith(expect.any(Error));
    } finally {
      await runtime.close();
      vi.useRealTimers();
    }
  });

  it("does not reject a Global wait issued once a short outage ends", async () => {
    vi.useFakeTimers();
    // Worst-case jitter: every backoff step takes its full ceiling.
    const random = vi.spyOn(Math, "random").mockReturnValue(1);
    const sockets: FakeWebSocket[] = [];
    let serverDown = false;
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
        if (serverDown) queueMicrotask(() => this.emitServerClose());
      }
    } as unknown as typeof WebSocket;
    const settlement = deferred<void>();
    const write = {
      ...fakeWrite(),
      wait: (tier: string) => (tier === "local" ? Promise.resolve() : settlement.promise),
    };
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            insert: () => write,
            connectUpstream: () => new FakeTransport([]),
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    try {
      const terminal = vi.fn();
      runtime.onServerTransportError(terminal);
      runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
      await runtime.waitForUpstreamServerConnection();

      serverDown = true;
      sockets[0]!.emitServerClose();
      await vi.advanceTimersByTimeAsync(6_500);
      serverDown = false;

      // The server is back before the 7.5 s outage report. A wait issued now
      // must follow the reconnect instead of inheriting a stale outage.
      const txId = await committedTxId(
        runtime.insert(
          "todos",
          { title: { type: "Text", value: "after short outage" } },
          null,
          "00000000-0000-0000-0000-000000000010",
        ),
      );
      let outcome: unknown = "pending";
      const wait = runtime.waitForTransaction(txId, "global").then(
        () => {
          outcome = "resolved";
        },
        (error: unknown) => {
          outcome = error;
        },
      );
      await vi.advanceTimersByTimeAsync(2_000);
      expect(runtime.remoteLinkState()).toBe("connected");
      settlement.resolve();
      await vi.advanceTimersByTimeAsync(100);
      await wait;
      expect(outcome).toBe("resolved");
      expect(terminal).not.toHaveBeenCalled();
    } finally {
      settlement.resolve();
      random.mockRestore();
      await runtime.close();
      vi.useRealTimers();
    }
  });

  it("does not resurrect the previous account transport after replacement", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({ connectUpstream: () => new FakeTransport([]), tick: () => undefined }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await runtime.waitForUpstreamServerConnection();
    sockets[0]!.emitServerClose();
    runtime.connect("ws://127.0.0.1:4200/apps/app-b/ws", "{}");
    await runtime.waitForUpstreamServerConnection();
    await new Promise((resolve) => setTimeout(resolve, 150));
    expect(sockets.map((socket) => socket.url)).toEqual([
      "ws://127.0.0.1:4200/apps/app-a/ws",
      "ws://127.0.0.1:4200/apps/app-b/ws",
    ]);
    await runtime.close();
  });

  it("holds replacement admission until predecessor raw retirement closes", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const oldTick = deferred<number>();
    let oldTickStarted = false;
    let oldRawClosed = false;
    const oldTransport = new FakeTransport([]);
    oldTransport.tick = (() => {
      oldTickStarted = true;
      return oldTick.promise;
    }) as never;
    oldTransport.close = () => {
      oldRawClosed = true;
      oldTransport.closed = true;
      return true;
    };
    const nextTransport = new FakeTransport([]);
    const admitted: FakeTransport[] = [];
    const transports = [oldTransport, nextTransport];
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            connectUpstream: () => {
              const transport = transports.shift();
              if (!transport) throw new Error("unexpected extra upstream admission");
              admitted.push(transport);
              return transport;
            },
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );

    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await runtime.waitForUpstreamServerConnection();
    const progress = runtime.progressPeerTransport();
    try {
      await vi.waitFor(() => expect(oldTickStarted).toBe(true));

      runtime.connect("ws://127.0.0.1:4200/apps/app-b/ws", "{}");
      await waitForFakeWebSocketNegotiation();

      expect(oldRawClosed).toBe(false);
      expect(sockets).toHaveLength(1);
      expect(admitted).toHaveLength(1);

      oldTick.resolve(0);
      await progress;
      await vi.waitFor(() => expect(sockets).toHaveLength(2));
      await runtime.waitForUpstreamServerConnection();

      expect(oldRawClosed).toBe(true);
      expect(sockets[1]!.url).toBe("ws://127.0.0.1:4200/apps/app-b/ws");
      expect(admitted).toHaveLength(2);
      expect(admitted[1]).toBe(nextTransport);
    } finally {
      oldTick.resolve(0);
      await progress.catch(() => undefined);
      await runtime.close();
    }
  });

  it("explicit replacement joins retirement owned by network retry", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const oldTick = deferred<number>();
    let oldTickStarted = false;
    let oldRawClosed = false;
    const oldTransport = new FakeTransport([]);
    oldTransport.tick = (() => {
      oldTickStarted = true;
      return oldTick.promise;
    }) as never;
    oldTransport.close = () => {
      oldRawClosed = true;
      oldTransport.closed = true;
      return true;
    };
    const nextTransport = new FakeTransport([]);
    const admitted: FakeTransport[] = [];
    const transports = [oldTransport, nextTransport];
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            connectUpstream: () => {
              const transport = transports.shift();
              if (!transport) throw new Error("unexpected extra upstream admission");
              admitted.push(transport);
              return transport;
            },
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );

    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await runtime.waitForUpstreamServerConnection();
    const progress = runtime.progressPeerTransport();
    try {
      await vi.waitFor(() => expect(oldTickStarted).toBe(true));

      sockets[0]!.emitServerClose();
      runtime.connect("ws://127.0.0.1:4200/apps/app-b/ws", "{}");
      await waitForServerPumpTimer();

      expect(oldRawClosed).toBe(false);
      expect(admitted).toHaveLength(1);
      expect(sockets).toHaveLength(1);

      oldTick.resolve(0);
      await progress;
      await vi.waitFor(() => expect(sockets).toHaveLength(2));
      await runtime.waitForUpstreamServerConnection();

      expect(oldRawClosed).toBe(true);
      expect(sockets[1]!.url).toBe("ws://127.0.0.1:4200/apps/app-b/ws");
      expect(admitted).toHaveLength(2);
      expect(admitted[1]).toBe(nextTransport);
    } finally {
      oldTick.resolve(0);
      await progress.catch(() => undefined);
      await runtime.close();
    }
  });

  it("retry retirement failure blocks successor admission", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const oldTick = deferred<number>();
    let oldTickStarted = false;
    let oldRawClosed = false;
    const oldTransport = new FakeTransport([]);
    oldTransport.tick = (() => {
      oldTickStarted = true;
      return oldTick.promise;
    }) as never;
    oldTransport.close = () => {
      oldRawClosed = true;
      oldTransport.closed = true;
      throw new Error("predecessor retirement failure");
    };
    const nextTransport = new FakeTransport([]);
    const admitted: FakeTransport[] = [];
    const transports = [oldTransport, nextTransport];
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            connectUpstream: () => {
              const transport = transports.shift();
              if (!transport) throw new Error("unexpected extra upstream admission");
              admitted.push(transport);
              return transport;
            },
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );

    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await runtime.waitForUpstreamServerConnection();
    const progress = runtime.progressPeerTransport();
    try {
      await vi.waitFor(() => expect(oldTickStarted).toBe(true));

      sockets[0]!.emitServerClose();
      runtime.connect("ws://127.0.0.1:4200/apps/app-b/ws", "{}");
      await waitForFakeWebSocketNegotiation();

      oldTick.resolve(0);
      await progress;
      await expect(runtime.waitForUpstreamServerConnection()).rejects.toThrow(
        "predecessor retirement failure",
      );
      await waitForServerPumpTimer();
      expect(oldRawClosed).toBe(true);
      expect(admitted).toHaveLength(1);
    } finally {
      oldTick.resolve(0);
      await progress.catch(() => undefined);
      await runtime.close();
    }
  });

  it.each(["latest replacement", "disconnect"] as const)(
    "supersedes a successor intent before predecessor retirement (%s)",
    async (action) => {
      const sockets: FakeWebSocket[] = [];
      globalThis.WebSocket = class extends FakeWebSocket {
        constructor(url: string) {
          super(url);
          sockets.push(this);
        }
      } as unknown as typeof WebSocket;
      const oldTick = deferred<number>();
      let oldTickStarted = false;
      let oldRawClosed = false;
      const oldTransport = new FakeTransport([]);
      oldTransport.tick = (() => {
        oldTickStarted = true;
        return oldTick.promise;
      }) as never;
      oldTransport.close = () => {
        oldRawClosed = true;
        oldTransport.closed = true;
        return true;
      };
      const replacementTransport = new FakeTransport([]);
      const admitted: FakeTransport[] = [];
      const transports = [oldTransport, replacementTransport];
      const runtime = new NativeRuntimeAdapter(
        {
          openMemory: () =>
            fakeDb({
              connectUpstream: () => {
                const transport = transports.shift();
                if (!transport) throw new Error("unexpected extra upstream admission");
                admitted.push(transport);
                return transport;
              },
              tick: () => undefined,
            }),
          openBrowser: async () => {
            throw new Error("not used");
          },
        } as never,
        testSchema,
        new Uint8Array(16),
        TEST_RUNTIME_AUTHOR,
        1,
        true,
      );

      runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
      await runtime.waitForUpstreamServerConnection();
      const progress = runtime.progressPeerTransport();
      let disconnect: Promise<void> | undefined;
      try {
        await vi.waitFor(() => expect(oldTickStarted).toBe(true));

        runtime.connect("ws://127.0.0.1:4200/apps/app-b/ws", "{}");
        if (action === "latest replacement") {
          runtime.connect("ws://127.0.0.1:4200/apps/app-c/ws", "{}");
        } else {
          disconnect = runtime.disconnect();
        }
        await waitForFakeWebSocketNegotiation();

        expect(oldRawClosed).toBe(false);
        expect(sockets).toHaveLength(1);
        expect(admitted).toHaveLength(1);

        oldTick.resolve(0);
        await progress;
        await disconnect;

        expect(oldRawClosed).toBe(true);
        if (action === "latest replacement") {
          await vi.waitFor(() => expect(sockets).toHaveLength(2));
          await runtime.waitForUpstreamServerConnection();
          expect(sockets[1]!.url).toBe("ws://127.0.0.1:4200/apps/app-c/ws");
          expect(admitted).toHaveLength(2);
          expect(admitted[1]).toBe(replacementTransport);
        } else {
          expect(sockets).toHaveLength(1);
          expect(admitted).toHaveLength(1);
        }
      } finally {
        oldTick.resolve(0);
        await progress.catch(() => undefined);
        await disconnect?.catch(() => undefined);
        await runtime.close();
      }
    },
  );
  it("consumes a newer replacement after superseding an active native admission", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const oldTransport = new FakeTransport([]);
    const replacementTransport = new FakeTransport([]);
    const supersededTransport = new FakeTransport([]);
    const replacementAdmissionStarted = deferred<void>();
    const admitted: FakeTransport[] = [];
    let connectCalls = 0;
    const replacementAdmission = deferred<Transport>();
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            connectUpstream: () => {
              connectCalls += 1;
              if (connectCalls === 1) {
                admitted.push(oldTransport);
                return oldTransport;
              }
              if (connectCalls === 2) {
                replacementAdmissionStarted.resolve();
                return replacementAdmission.promise.then((transport) => {
                  admitted.push(transport as FakeTransport);
                  return transport;
                });
              }
              if (connectCalls === 3) {
                admitted.push(replacementTransport);
                return replacementTransport;
              }
              throw new Error("unexpected extra upstream admission");
            },
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );

    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await runtime.waitForUpstreamServerConnection();
    runtime.connect("ws://127.0.0.1:4200/apps/app-b/ws", "{}");
    await replacementAdmissionStarted.promise;

    runtime.connect("ws://127.0.0.1:4200/apps/app-c/ws", "{}");
    replacementAdmission.resolve(supersededTransport);

    try {
      await runtime.waitForUpstreamServerConnection();

      expect(sockets.map((socket) => socket.url)).toEqual([
        "ws://127.0.0.1:4200/apps/app-a/ws",
        "ws://127.0.0.1:4200/apps/app-b/ws",
        "ws://127.0.0.1:4200/apps/app-c/ws",
      ]);
      expect(sockets[1]!.closed).toBe(true);
      expect(sockets[2]!.closed).toBe(false);
      expect(connectCalls).toBe(3);
      expect(admitted).toEqual([oldTransport, supersededTransport, replacementTransport]);
      expect(supersededTransport.closed).toBe(true);
      expect(replacementTransport.closed).toBe(false);
    } finally {
      await runtime.close();
    }
  });

  it("waits for unresolved superseded admission before successor", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const oldTransport = new FakeTransport([]);
    const replacementTransport = new FakeTransport([]);
    const supersededTransport = new FakeTransport([]);
    const replacementAdmissionStarted = deferred<void>();
    const admitted: FakeTransport[] = [];
    let connectCalls = 0;
    const replacementAdmission = deferred<Transport>();
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            connectUpstream: () => {
              connectCalls += 1;
              if (connectCalls === 1) {
                admitted.push(oldTransport);
                return oldTransport;
              }
              if (connectCalls === 2) {
                replacementAdmissionStarted.resolve();
                return replacementAdmission.promise.then((transport) => {
                  admitted.push(transport as FakeTransport);
                  return transport;
                });
              }
              if (connectCalls === 3) {
                admitted.push(replacementTransport);
                return replacementTransport;
              }
              throw new Error("unexpected extra upstream admission");
            },
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );

    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await runtime.waitForUpstreamServerConnection();
    runtime.connect("ws://127.0.0.1:4200/apps/app-b/ws", "{}");
    await replacementAdmissionStarted.promise;

    runtime.connect("ws://127.0.0.1:4200/apps/app-c/ws", "{}");
    try {
      await waitForServerPumpTimer();
      expect(connectCalls).toBe(2);
      expect(sockets).toHaveLength(2);
      replacementAdmission.resolve(supersededTransport);
      await runtime.waitForUpstreamServerConnection();

      expect(sockets.map((socket) => socket.url)).toEqual([
        "ws://127.0.0.1:4200/apps/app-a/ws",
        "ws://127.0.0.1:4200/apps/app-b/ws",
        "ws://127.0.0.1:4200/apps/app-c/ws",
      ]);
      expect(sockets[1]!.closed).toBe(true);
      expect(sockets[2]!.closed).toBe(false);
      expect(connectCalls).toBe(3);
      expect(admitted).toEqual([oldTransport, supersededTransport, replacementTransport]);
      expect(supersededTransport.closed).toBe(true);
      expect(replacementTransport.closed).toBe(false);
    } finally {
      replacementAdmission.resolve(supersededTransport);
      await runtime.close();
    }
  });

  it("waits for an admitted predecessor retirement before admitting its successor", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const oldTransport = new FakeTransport([]);
    const predecessorTransport = new FakeTransport([]);
    const successorTransport = new FakeTransport([]);
    const predecessorTick = deferred<number>();
    let predecessorTickStarted = false;
    predecessorTransport.tick = (() => {
      predecessorTickStarted = true;
      return predecessorTick.promise;
    }) as never;
    let successorScheduled = false;
    const predecessorAdmission = deferred<void>();
    const successorRequested = deferred<void>();
    let runtime!: NativeRuntimeAdapter;
    let progress: Promise<void> | undefined;
    predecessorTransport.setAuxiliaryTraceEnabled = () => {
      predecessorAdmission.resolve();
      if (successorScheduled) return;
      successorScheduled = true;
      queueMicrotask(() => {
        successorRequested.resolve();
        runtime.connect("ws://127.0.0.1:4200/apps/app-c/ws", "{}");
      });
    };
    const admitted: FakeTransport[] = [];
    const transports = [oldTransport, predecessorTransport, successorTransport];
    let connectCalls = 0;
    runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            connectUpstream: () => {
              connectCalls += 1;
              const transport = transports.shift();
              if (!transport) throw new Error("unexpected extra upstream admission");
              admitted.push(transport);
              if (connectCalls === 2) {
                queueMicrotask(() => {
                  progress = runtime.progressPeerTransport();
                });
              }
              return transport;
            },
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );

    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await runtime.waitForUpstreamServerConnection();
    runtime.connect("ws://127.0.0.1:4200/apps/app-b/ws", "{}");
    await predecessorAdmission.promise;
    await successorRequested.promise;
    try {
      await vi.waitFor(() => expect(predecessorTickStarted).toBe(true));
      await waitForFakeWebSocketNegotiation();

      expect(sockets).toHaveLength(2);
      expect(admitted).toEqual([oldTransport, predecessorTransport]);
      expect(predecessorTransport.closed).toBe(false);

      predecessorTick.resolve(0);
      await progress;
      await runtime.waitForUpstreamServerConnection();

      expect(sockets.map((socket) => socket.url)).toEqual([
        "ws://127.0.0.1:4200/apps/app-a/ws",
        "ws://127.0.0.1:4200/apps/app-b/ws",
        "ws://127.0.0.1:4200/apps/app-c/ws",
      ]);
      expect(admitted).toEqual([oldTransport, predecessorTransport, successorTransport]);
      expect(predecessorTransport.closed).toBe(true);
      expect(successorTransport.closed).toBe(false);
    } finally {
      predecessorTick.resolve(0);
      await progress?.catch(() => undefined);
      await runtime.close();
    }
  });

  it("reports predecessor retirement failure once without admitting its successor", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const oldTick = deferred<number>();
    let oldTickStarted = false;
    const retirementError = new Error("old transport retirement failed");
    let closeCalls = 0;
    const oldTransport = new FakeTransport([]);
    oldTransport.tick = (() => {
      oldTickStarted = true;
      return oldTick.promise;
    }) as never;
    oldTransport.close = () => {
      closeCalls += 1;
      throw retirementError;
    };
    const nextTransport = new FakeTransport([]);
    const admitted: FakeTransport[] = [];
    const transports = [oldTransport, nextTransport];
    const remoteSettlement = deferred<void>();
    const write = {
      ...fakeWrite(),
      wait: (tier: string) => (tier === "local" ? Promise.resolve() : remoteSettlement.promise),
    };
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            insert: () => write,
            connectUpstream: () => {
              const transport = transports.shift();
              if (!transport) throw new Error("unexpected extra upstream admission");
              admitted.push(transport);
              return transport;
            },
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    const transportErrors: Error[] = [];
    runtime.onServerTransportError((error) => transportErrors.push(error));

    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await runtime.waitForUpstreamServerConnection();
    const txId = await committedTxId(
      runtime.insert(
        "todos",
        { title: { type: "Text", value: "remote wait during retirement" } },
        null,
        "00000000-0000-0000-0000-000000000013",
      ),
    );
    const remoteWait = runtime.waitForTransaction(txId, "global");
    const progress = runtime.progressPeerTransport();
    try {
      await vi.waitFor(() => expect(oldTickStarted).toBe(true));

      runtime.connect("ws://127.0.0.1:4200/apps/app-b/ws", "{}");
      oldTick.resolve(0);
      await progress;

      expect(closeCalls).toBe(1);
      expect(transportErrors).toHaveLength(1);
      expect(transportErrors[0]?.message).toContain("old transport retirement failed");
      await expect(remoteWait).rejects.toThrow("old transport retirement failed");
      await expect(runtime.waitForTransaction(txId, "local")).resolves.toBeUndefined();
      expect(sockets).toHaveLength(1);
      expect(admitted).toHaveLength(1);
    } finally {
      oldTick.resolve(0);
      await progress.catch(() => undefined);
      remoteSettlement.resolve();
      await runtime.close();
    }
  });

  it("failed retirement continues to block later successors", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const oldTick = deferred<number>();
    let oldTickStarted = false;
    const retirementError = new Error("old transport retirement failed");
    let closeCalls = 0;
    const oldTransport = new FakeTransport([]);
    oldTransport.tick = (() => {
      oldTickStarted = true;
      return oldTick.promise;
    }) as never;
    oldTransport.close = () => {
      closeCalls += 1;
      throw retirementError;
    };
    const nextTransport = new FakeTransport([]);
    const admitted: FakeTransport[] = [];
    const transports = [oldTransport, nextTransport];
    const remoteSettlement = deferred<void>();
    const write = {
      ...fakeWrite(),
      wait: (tier: string) => (tier === "local" ? Promise.resolve() : remoteSettlement.promise),
    };
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            insert: () => write,
            connectUpstream: () => {
              const transport = transports.shift();
              if (!transport) throw new Error("unexpected extra upstream admission");
              admitted.push(transport);
              return transport;
            },
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    const transportErrors: Error[] = [];
    runtime.onServerTransportError((error) => transportErrors.push(error));

    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await runtime.waitForUpstreamServerConnection();
    const txId = await committedTxId(
      runtime.insert(
        "todos",
        { title: { type: "Text", value: "remote wait during retirement" } },
        null,
        "00000000-0000-0000-0000-000000000013",
      ),
    );
    const remoteWait = runtime.waitForTransaction(txId, "global");
    const progress = runtime.progressPeerTransport();
    try {
      await vi.waitFor(() => expect(oldTickStarted).toBe(true));

      runtime.connect("ws://127.0.0.1:4200/apps/app-b/ws", "{}");
      oldTick.resolve(0);
      await progress;

      expect(closeCalls).toBe(1);
      expect(transportErrors).toHaveLength(1);
      expect(transportErrors[0]?.message).toContain("old transport retirement failed");
      await expect(remoteWait).rejects.toThrow("old transport retirement failed");
      await expect(runtime.waitForTransaction(txId, "local")).resolves.toBeUndefined();
      expect(sockets).toHaveLength(1);
      expect(admitted).toHaveLength(1);
      await runtime.waitForUpstreamServerConnection().catch(() => undefined);
      runtime.connect("ws://127.0.0.1:4200/apps/app-c/ws", "{}");
      await expect(runtime.waitForUpstreamServerConnection()).rejects.toThrow(
        "old transport retirement failed",
      );
      expect(admitted).toHaveLength(1);
      expect(transportErrors).toHaveLength(1);
    } finally {
      oldTick.resolve(0);
      await progress.catch(() => undefined);
      remoteSettlement.resolve();
      await runtime.close();
    }
  });

  it.each([
    "none",
    "auth-refresh",
    "disconnect",
    "authority-replacement",
    "account-replacement",
  ] as const)("settles a strict remote query begun during backoff after %s", async (action) => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            all: () => new Uint8Array([0]),
            connectUpstream: () => new FakeTransport([]),
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await runtime.waitForUpstreamServerConnection();
    sockets[0]!.emitServerClose();
    // Bound the historical synchronous-spin regression so it fails this test
    // instead of freezing the test process and preventing the retry timer.
    const internal = runtime as unknown as { hasUpstream(): boolean };
    const hasUpstream = internal.hasUpstream.bind(runtime);
    const entered = deferred<void>();
    let probes = 0;
    internal.hasUpstream = () => {
      if (++probes > 1000) throw new Error("remote gate spun without yielding");
      entered.resolve();
      return hasUpstream();
    };
    const read = runtime.query(JSON.stringify({ table: "todos" }), null, "remote");
    const result =
      action === "disconnect"
        ? expect(read).rejects.toThrow("server transport disconnected")
        : action === "authority-replacement" || action === "account-replacement"
          ? expect(read).rejects.toThrow("server transport scope changed")
          : expect(read).resolves.toEqual([]);
    await entered.promise;
    if (action === "auth-refresh")
      await runtime.updateAuth(JSON.stringify({ jwt_token: "fresh.jwt" }));
    if (action === "disconnect") await runtime.disconnect();
    if (action === "authority-replacement")
      runtime.connect("ws://127.0.0.1:4200/apps/app-b/ws", "{}");
    if (action === "account-replacement")
      await runtime.updateAuth(
        JSON.stringify({
          jwt_token:
            "e30." +
            Buffer.from(JSON.stringify({ iss: "urn:jazz:test", sub: "another" })).toString(
              "base64url",
            ) +
            ".signature",
        }),
      );
    await result;
    expect(sockets).toHaveLength(action === "disconnect" ? 1 : 2);
    await runtime.close();
  });

  it.each([
    [3, 1, "authentication expired"],
    [2, 0, "malformed protocol frame"],
  ] as const)(
    "does not retry a close after terminal wire error %s",
    async (code, retry, message) => {
      const sockets: FakeWebSocket[] = [];
      globalThis.WebSocket = class extends FakeWebSocket {
        constructor(url: string) {
          super(url);
          sockets.push(this);
        }
      } as unknown as typeof WebSocket;
      const runtime = new NativeRuntimeAdapter(
        {
          openMemory: () =>
            fakeDb({ connectUpstream: () => new FakeTransport([]), tick: () => undefined }),
          openBrowser: async () => {
            throw new Error("not used");
          },
        } as never,
        testSchema,
        new Uint8Array(16),
        TEST_RUNTIME_AUTHOR,
        1,
        true,
      );
      const terminal = vi.fn();
      runtime.onServerTransportError(terminal);
      runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
      await runtime.waitForUpstreamServerConnection();
      const frame = new PostcardWriter();
      frame.u64(1);
      frame.u64(code);
      frame.u64(retry);
      frame.string(message);
      sockets[0]!.emitMessage(encodeWebSocketFrameBatch([frame.finish()]));
      await vi.waitFor(() => expect(terminal).toHaveBeenCalledTimes(1));
      sockets[0]!.emitServerClose();
      await new Promise((resolve) => setTimeout(resolve, 150));
      expect(sockets).toHaveLength(1);
      await expect(runtime.waitForUpstreamServerConnection()).rejects.toThrow(message);
      expect(terminal).toHaveBeenCalledTimes(1);
      await runtime.close();
    },
  );

  it.each([
    ["authentication expired", "pending"],
    ["account disabled", "rejected"],
    ["session revoked", "rejected"],
  ] as const)(
    "a refused credential (%s) leaves a Global wait %s (#3923)",
    async (message, expected) => {
      const sockets: FakeWebSocket[] = [];
      globalThis.WebSocket = class extends FakeWebSocket {
        constructor(url: string) {
          super(url);
          sockets.push(this);
        }
      } as unknown as typeof WebSocket;
      const settlement = deferred<void>();
      const write = {
        ...fakeWrite(),
        wait: (tier: string) => (tier === "local" ? Promise.resolve() : settlement.promise),
      };
      const runtime = new NativeRuntimeAdapter(
        {
          openMemory: () =>
            fakeDb({
              insert: () => write,
              connectUpstream: () => new FakeTransport([]),
              tick: () => undefined,
            }),
          openBrowser: async () => {
            throw new Error("not used");
          },
        } as never,
        testSchema,
        new Uint8Array(16),
        TEST_RUNTIME_AUTHOR,
        1,
        true,
      );
      try {
        const terminal = vi.fn();
        runtime.onServerTransportError(terminal);
        runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
        await runtime.waitForUpstreamServerConnection();
        const txId = await committedTxId(
          runtime.insert(
            "todos",
            { title: { type: "Text", value: "written before refusal" } },
            null,
            "00000000-0000-0000-0000-000000000012",
          ),
        );
        let outcome: unknown = "pending";
        void runtime.waitForTransaction(txId, "global").then(
          () => (outcome = "resolved"),
          () => (outcome = "rejected"),
        );
        const frame = new PostcardWriter();
        frame.u64(1);
        frame.u64(3);
        frame.u64(1);
        frame.string(message);
        sockets[0]!.emitMessage(encodeWebSocketFrameBatch([frame.finish()]));
        await vi.waitFor(() => expect(terminal).toHaveBeenCalledTimes(1));
        sockets[0]!.emitServerClose();
        await new Promise((resolve) => setTimeout(resolve, 150));
        expect(outcome).toBe(expected);
        expect(terminal).toHaveBeenCalledWith(expect.any(Error), {
          retrying: expected === "pending",
        });
      } finally {
        settlement.resolve();
        await runtime.close();
      }
    },
  );

  it("identifies a missing wire mask as a generic native-runtime artifact mismatch", () => {
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            connectUpstream: () => new FakeTransport([]),
            tick: () => undefined,
            wireFeatures: undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );

    expect(() => runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}")).toThrow(
      "native runtime binding does not expose its wire feature mask; install the matching Jazz native runtime package",
    );
  });

  it("uses the canonical credential author for websocket identity, not the raw runtime host", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({ connectUpstream: () => new FakeTransport([]), tick: () => undefined }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      new TextEncoder().encode('["https://jazz.test","local-cache"]'),
      1,
      true,
    );

    // A reserved issuer is valid only once the server verifies this signed
    // first-party credential. The raw runtime host identity must never leak
    // into that authenticated transport assertion.
    const jwt = `header.${btoa(
      JSON.stringify({ iss: "urn:jazz:local-first", sub: "provider-subject" }),
    )}.signature`;
    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", JSON.stringify({ jwt_token: jwt }));
    await waitForFakeWebSocketNegotiation();

    expect(JSON.parse(sockets[0]!.sent[0] as string)).toMatchObject({
      peer_identity: '["urn:jazz:local-first","provider-subject"]',
      auth: { jwt_token: jwt, sub: "provider-subject" },
    });
    runtime.disconnect();
  });

  it("routes auxiliary frames and drains their output without semantic delivery", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const transport = new FakeTransport([]);
    transport.auxiliaryConsumedFirstByte = 99;
    transport.auxiliaryOutgoing.push(Uint8Array.from([88]));
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            connectUpstream: () => transport,
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );

    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await runtime.waitForUpstreamServerConnection();
    sockets[0]!.emitMessage(encodeWebSocketFrameBatch([Uint8Array.from([99, 1])]));
    await waitForServerPumpTimer();

    expect(transport.received).toEqual([]);
    expect(
      sockets[0]!.sent.some(
        (batch) =>
          batch instanceof Uint8Array &&
          decodeWebSocketFrameBatch(batch).some((frame) => frame[0] === 88),
      ),
    ).toBe(true);
    runtime.disconnect();
  });

  it("marks server carrier ingress as requiring a distinct peer pass", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const transport = new FakeTransport([]);
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            connectUpstream: () => transport,
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );

    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await runtime.waitForUpstreamServerConnection();
    const peerWork: Array<boolean | undefined> = [];
    const unsubscribe = runtime.onPeerTransportWork((requiresDistinctPass) =>
      peerWork.push(requiresDistinctPass),
    );

    sockets[0]!.emitMessage(encodeWebSocketFrameBatch([Uint8Array.from([2, 42])]));
    await vi.waitFor(() => expect(transport.received).toHaveLength(1));

    expect(peerWork).toContain(true);
    unsubscribe();
    await runtime.close();
  });

  it("does not emit the fake server hello before the client prelude and hello", async () => {
    const socket = new FakeWebSocket("ws://127.0.0.1:4200/apps/app-a/ws");
    const received: Uint8Array[] = [];
    socket.addEventListener("message", (event) => received.push(event.data as Uint8Array));

    socket.send(encodeWebSocketFrameBatch([Uint8Array.from([2, 42])]));
    await Promise.resolve();
    expect(received).toEqual([]);

    socket.send(encodeWebSocketPrelude("{}", new Uint8Array(16)));
    await Promise.resolve();
    expect(received).toEqual([]);

    socket.send(encodeWebSocketFrameBatch([encodeWireClientHello()]));
    await Promise.resolve();

    expect(received).toHaveLength(1);
    expect(isWireHello(decodeWebSocketFrameBatch(received[0]!)[0]!)).toBe(true);
  });

  it("settles an existing remote wait when a websocket frame arrives without a native callback", async () => {
    let settle!: () => void;
    const settlement = new Promise<void>((resolve) => {
      settle = resolve;
    });
    let transportTicks = 0;
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const transport = new FakeTransport([]);
    transport.tick = () => {
      transportTicks += 1;
      if (transportTicks >= 2) settle();
      return 0;
    };
    const write = {
      txId: "00000000000070008000000000000007",
      payload: new Uint8Array(),
      rowId: new Uint8Array(16),
      wait: vi.fn(() => settlement),
      writeState: () => ({}),
    };
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            insert: () => write,
            connectUpstream: () => transport,
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );

    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await runtime.waitForUpstreamServerConnection();
    transportTicks = 0;

    const inserted = runtime.insert(
      "todos",
      { title: { type: "Text", value: "pump delayed fate" } },
      null,
      "00000000-0000-0000-0000-000000000007",
    );

    const wait = runtime.waitForTransaction(await committedTxId(inserted), "global");
    await Promise.resolve();
    await Promise.resolve();
    expect(transportTicks).toBe(1);

    sockets[0]!.emitMessage(encodeWebSocketFrameBatch([Uint8Array.from([2, 42])]));
    await wait;

    expect(transportTicks).toBeGreaterThanOrEqual(2);
    expect(write.wait).toHaveBeenCalledExactlyOnceWith("global");
  });

  it("does not spin a Global wait on inbound frames the pump cannot route yet", async () => {
    let settle!: () => void;
    const settlement = new Promise<void>((resolve) => {
      settle = resolve;
    });
    globalThis.WebSocket = FakeWebSocket as unknown as typeof WebSocket;
    const write = {
      txId: "00000000000070008000000000000008",
      payload: new Uint8Array(),
      rowId: new Uint8Array(16),
      wait: vi.fn(() => settlement),
      writeState: () => ({}),
    };
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            insert: () => write,
            connectUpstream: () => new FakeTransport([]),
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await runtime.waitForUpstreamServerConnection();

    const inserted = runtime.insert(
      "todos",
      { title: { type: "Text", value: "fate behind a busy pump" } },
      null,
      "00000000-0000-0000-0000-000000000008",
    );
    // A frame arrived while the pump is suspended elsewhere; only its next,
    // timer-scheduled pass can route it.
    const internals = runtime as unknown as {
      serverPumpRunning: boolean;
      pendingInboundServerFrames: Uint8Array[];
      startServerPump(): void;
    };
    internals.serverPumpRunning = true;
    internals.pendingInboundServerFrames.push(Uint8Array.from([2, 42]));
    let passes = 0;
    const startServerPump = internals.startServerPump.bind(runtime);
    internals.startServerPump = () => {
      passes += 1;
      // Without a yield to the host, the timer below never runs: end the
      // spin here so the assertion reports it instead of the heap filling.
      if (passes > 1_000) settle();
      startServerPump();
    };

    const wait = runtime.waitForTransaction(await committedTxId(inserted), "global");
    await waitForServerPumpTimer();
    settle();
    await wait;

    expect(passes).toBeLessThan(10);
  });

  it("rejects active concurrent Global waits and subscriptions for a relayed terminal error without inventing a rejection", async () => {
    const remoteSettlement = new Promise<void>(() => {});
    const localSubscription = {
      closed: false,
      readAll: () => [],
      close() {
        this.closed = true;
        return true;
      },
    };
    const otherRemoteSubscription = {
      closed: false,
      readAll: () => [],
      close() {
        this.closed = true;
        return true;
      },
    };
    const globalSubscription = {
      closed: false,
      readAll: () => [],
      close() {
        this.closed = true;
        return true;
      },
    };
    const subscriptions = [localSubscription, otherRemoteSubscription, globalSubscription];
    let nativeMutationError: ((event: unknown) => void) | undefined;
    const write = {
      txId: "00000000000070008000000000000008",
      payload: new Uint8Array(),
      rowId: new Uint8Array(16),
      wait: (tier: string) => (tier === "local" ? Promise.resolve() : remoteSettlement),
      writeState: () => ({}),
    };
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            insert: () => write,
            subscribe: () => subscriptions.shift()!,
            onMutationError: (callback: (event: unknown) => void) => {
              nativeMutationError = callback;
            },
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    const mutationErrors = vi.fn();
    runtime.onMutationError(mutationErrors);
    expect(nativeMutationError).toBeTypeOf("function");
    const authoritativeRejection = {
      code: "permission_denied",
      reason: "authority rejected the mutation",
      transaction: {
        transactionId: "00000000000070008000000000000008",
        kind: "mergeable",
        sealed: true,
        latestSettlement: {
          kind: "rejected",
          transactionId: "00000000000070008000000000000008",
          code: "permission_denied",
          reason: "authority rejected the mutation",
        },
      },
    };
    nativeMutationError?.(authoritativeRejection);
    expect(mutationErrors).toHaveBeenCalledWith(authoritativeRejection);
    mutationErrors.mockClear();

    const inserted = runtime.insert(
      "todos",
      { title: { type: "Text", value: "still locally durable" } },
      null,
      "00000000-0000-0000-0000-000000000008",
    );
    const txId = await committedTxId(inserted);
    await expect(runtime.waitForTransaction(txId, "local")).resolves.toBeUndefined();

    const localHandle = runtime.createSubscription(
      JSON.stringify({ table: "todos" }),
      null,
      "local-first",
    );
    const otherRemoteHandle = runtime.createSubscription(
      JSON.stringify({ table: "todos" }),
      null,
      "remote",
    );
    const globalHandle = runtime.createSubscription(
      JSON.stringify({ table: "todos" }),
      null,
      "remote",
    );
    const localUpdates = vi.fn();
    const otherRemoteUpdates = vi.fn();
    const globalUpdates = vi.fn();
    runtime.executeSubscription(localHandle, localUpdates);
    runtime.executeSubscription(otherRemoteHandle, otherRemoteUpdates);
    runtime.executeSubscription(globalHandle, globalUpdates);
    const otherRemoteWait = runtime.waitForTransaction(txId, "global");
    const globalWait = runtime.waitForTransaction(txId, "global");
    await Promise.resolve();

    runtime.reportRemoteServerTransportError(new Error("Protocol: terminal upstream failure"));

    await expect(otherRemoteWait).rejects.toThrow("Protocol: terminal upstream failure");
    await expect(globalWait).rejects.toThrow("Protocol: terminal upstream failure");
    expect(localSubscription.closed).toBe(false);
    expect(localUpdates).not.toHaveBeenCalled();
    expect(otherRemoteSubscription.closed).toBe(true);
    expect(globalSubscription.closed).toBe(true);
    for (const updates of [otherRemoteUpdates, globalUpdates]) {
      expect(updates).toHaveBeenCalledWith(expect.any(Error));
      const firstUpdate = updates.mock.calls[0];
      if (!firstUpdate) throw new Error("terminal transport error did not wake subscription");
      expect((firstUpdate[0] as Error).message).toBe("Protocol: terminal upstream failure");
    }
    // Unlike the authoritative rejection above, a transport failure has no
    // fate and must not use the mutation-rejection callback path.
    expect(mutationErrors).not.toHaveBeenCalled();
  });

  it("fails a tab's Global wait with the typed error its worker relays as link fate (#4808)", async () => {
    const write = {
      ...fakeWrite(),
      wait: (tier: string) => (tier === "local" ? Promise.resolve() : new Promise<void>(() => {})),
    };
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () => fakeDb({ insert: () => write, tick: () => undefined }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    try {
      const inserted = runtime.insert(
        "todos",
        { title: { type: "Text", value: "kept for a later upload" } },
        null,
        "00000000-0000-0000-0000-000000000009",
      );
      const txId = await committedTxId(inserted);
      // What a tab's follower applies from the worker's latched link fate.
      const relayed = deserializeBrowserRelayError(
        serializeBrowserRelayError(new AuthorityChangedError("the server's store was recreated")),
      );
      runtime.reportRemoteServerTransportError(relayed, false);

      const global = runtime.waitForTransaction(txId, "global");
      await expect(global).rejects.toSatisfy(isAuthorityChangedError);
      await expect(runtime.waitForTransaction(txId, "local")).resolves.toBeUndefined();
      expect(runtime.upstreamFailure()).toEqual({ error: relayed, retrying: false });

      runtime.clearRemoteServerTransportError();
      expect(runtime.upstreamFailure()).toBeNull();
    } finally {
      await runtime.close();
    }
  });

  it("delivers a terminal error to armed concurrent Global waits before reconnect clears transport state", async () => {
    const remoteSettlement = deferred<void>();
    const remoteWaitsArmed = deferred<void>();
    let remoteWaits = 0;
    const write = {
      txId: "00000000000070008000000000000009",
      payload: new Uint8Array(),
      rowId: new Uint8Array(16),
      wait: (tier: string) => {
        if (tier === "local") return Promise.resolve();
        remoteWaits += 1;
        if (remoteWaits === 2) remoteWaitsArmed.resolve();
        return remoteSettlement.promise;
      },
      writeState: () => ({}),
    };
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            insert: () => write,
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    const inserted = runtime.insert(
      "todos",
      { title: { type: "Text", value: "terminal beats reconnect clear" } },
      null,
      "00000000-0000-0000-0000-000000000009",
    );
    const txId = await committedTxId(inserted);
    const otherRemoteWait = runtime.waitForTransaction(txId, "global");
    const globalWait = runtime.waitForTransaction(txId, "global");

    // This event barrier proves both remote waits reached the terminal waiter
    // registration point before the failure and replacement race begins.
    await remoteWaitsArmed.promise;
    expect(
      (runtime as unknown as { serverTransportErrorWaiters: unknown[] })
        .serverTransportErrorWaiters,
    ).toHaveLength(2);

    runtime.reportRemoteServerTransportError(new Error("Protocol: terminal before reconnect"));
    const replacement = runtime.disconnect({ rejectWaiters: false });
    remoteSettlement.resolve();
    await replacement;

    await expect(otherRemoteWait).rejects.toThrow("Protocol: terminal before reconnect");
    await expect(globalWait).rejects.toThrow("Protocol: terminal before reconnect");
  });

  it("settles an existing remote wait without a native write-state callback", async () => {
    let settle!: () => void;
    const settlement = new Promise<void>((resolve) => {
      settle = resolve;
    });
    let transportTicks = 0;
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const transport = new FakeTransport([]);
    transport.tick = () => {
      transportTicks += 1;
      if (transportTicks >= 2) settle();
      return 0;
    };
    const write = {
      txId: "00000000000070008000000000000007",
      payload: new Uint8Array(),
      rowId: new Uint8Array(16),
      wait: vi.fn(() => settlement),
      writeState: () => ({}),
      nextWriteStateChange: () => new Promise<void>(() => {}),
    };
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            insert: () => write,
            connectUpstream: () => transport,
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );

    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await runtime.waitForUpstreamServerConnection();
    transportTicks = 0;

    const inserted = runtime.insert(
      "todos",
      { title: { type: "Text", value: "pump delayed fate" } },
      null,
      "00000000-0000-0000-0000-000000000007",
    );

    const wait = runtime.waitForTransaction(await committedTxId(inserted), "global");
    await Promise.resolve();
    await Promise.resolve();
    expect(transportTicks).toBe(1);

    sockets[0]!.emitMessage(encodeWebSocketFrameBatch([Uint8Array.from([2, 42])]));
    await wait;

    expect(transportTicks).toBeGreaterThanOrEqual(2);
    expect(write.wait).toHaveBeenCalledExactlyOnceWith("global");
  });

  it("uses the binding scheduler to drive native db ticks outside server pumps", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const transport = new FakeTransport([Uint8Array.from([7])]);
    let schedulerCallback: ((urgency: "immediate" | "deferred") => void) | undefined;
    let dbTicks = 0;
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () => ({
          connectUpstream: () => transport,
          createUpstreamLink,
          wireFeatures: () => CLIENT_WIRE_FEATURES,
          setTickScheduler: (callback: (urgency: "immediate" | "deferred") => void) => {
            schedulerCallback = callback;
          },
          tick: () => {
            dbTicks += 1;
            transport.tick();
          },
        }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );

    expect(schedulerCallback).toBeTypeOf("function");

    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await runtime.waitForUpstreamServerConnection();

    expect(transport.tickCount).toBeGreaterThan(0);
    const initialDbTicks = dbTicks;
    expect(initialDbTicks).toBeGreaterThan(0);

    schedulerCallback?.("immediate");
    await Promise.resolve();

    expect(transport.tickCount).toBeGreaterThan(1);
    expect(dbTicks).toBe(initialDbTicks + 1);
  });

  it("serializes asynchronous db ticks and preserves a wake received while suspended", async () => {
    let schedulerCallback: ((urgency: "immediate" | "deferred") => void) | undefined;
    let releaseFirstTick!: () => void;
    let dbTicks = 0;
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            setTickScheduler: (callback: (urgency: "immediate" | "deferred") => void) => {
              schedulerCallback = callback;
            },
            tick: () => {
              dbTicks += 1;
              if (dbTicks === 1) {
                return new Promise<void>((resolve) => {
                  releaseFirstTick = resolve;
                });
              }
            },
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );

    schedulerCallback?.("immediate");
    await Promise.resolve();
    expect(dbTicks).toBe(1);

    schedulerCallback?.("immediate");
    await Promise.resolve();
    expect(dbTicks).toBe(1);

    releaseFirstTick();
    await new Promise<void>((resolve) => setTimeout(resolve, 0));
    await new Promise<void>((resolve) => setTimeout(resolve, 0));
    expect(dbTicks).toBe(2);
    runtime.close();
  });

  it("admits a peer as its own replica's identity, which the engine checks against the store's", async () => {
    const declared: Uint8Array[] = [];
    const transport = new FakeTransport([]);
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            acceptSubscriber: (identity: Uint8Array) => {
              declared.push(identity);
              return transport;
            },
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    const other = new Uint8Array([9]);
    await runtime.acceptPeer({}, undefined, other);
    await runtime.acceptPeer();
    expect(declared).toEqual([other, TEST_RUNTIME_AUTHOR]);
    await runtime.close();
  });

  it("admits a peer only after a suspended owner-wide evaluator pass exits", async () => {
    let releaseTick!: () => void;
    let accepted = 0;
    const transport = new FakeTransport([]);
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            tick: () =>
              new Promise<void>((resolve) => {
                releaseTick = resolve;
              }),
            acceptSubscriber: () => {
              accepted += 1;
              return transport;
            },
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );

    const progress = runtime.progressPeerTransport();
    await Promise.resolve();
    const admission = runtime.acceptPeer();
    await Promise.resolve();
    expect(accepted).toBe(0);

    releaseTick();
    await progress;
    expect(await admission).toBe(transport);
    expect(accepted).toBe(1);
    await runtime.close();
  });

  // This is a binding scheduler test: a real storage future cannot reliably
  // force the one-microtask gap between an idle check and synchronous admission.
  it("does not yield between an idle check and peer admission when a tick is queued", async () => {
    let schedule!: (urgency: "immediate" | "deferred") => void;
    let releaseTick!: () => void;
    let tickHoldingNode = false;
    const transport = new FakeTransport([]);
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            setTickScheduler: (callback: typeof schedule) => {
              schedule = callback;
            },
            tick: () => {
              tickHoldingNode = true;
              return new Promise<void>((resolve) => {
                releaseTick = () => {
                  tickHoldingNode = false;
                  resolve();
                };
              });
            },
            acceptSubscriber: () => {
              if (tickHoldingNode) throw new Error("admission reentered a suspended tick");
              return transport;
            },
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );

    schedule("immediate");
    const admission = runtime.acceptPeer();
    try {
      await expect(admission).resolves.toBe(transport);
    } finally {
      releaseTick?.();
      await runtime.close();
    }
  });

  // Deferred binding operations pin ownership races that real IndexedDB timing
  // cannot reliably arrange. The browser restart receipt covers the real I/O.
  it("waits for a real tick and defers retirement while subscriber admission is suspended", async () => {
    const storage = deferred<Transport>();
    const finishTick = deferred<void>();
    const transport = new FakeTransport([]);
    let admitting = true;
    let ticks = 0;
    let retired = false;
    const oldTransport = new FakeTransport([]);
    oldTransport.close = () => {
      if (admitting) throw new Error("retirement reentered subscriber recovery");
      retired = true;
      return true;
    };
    const runtime = NativeRuntimeAdapter.fromDb(
      fakeDb({
        acceptSubscriber: async () => {
          try {
            return await storage.promise;
          } finally {
            admitting = false;
          }
        },
        tick: async () => {
          if (admitting) throw new Error("tick reentered subscriber recovery");
          ticks++;
          await finishTick.promise;
        },
      }) as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    const admission = runtime.acceptPeer();
    let progressed = false;
    const progress = runtime.progressPeerTransport().then(() => {
      progressed = true;
    });
    const retirement = runtime.retirePeerTransport(oldTransport);
    try {
      await Promise.resolve();
      expect(progressed).toBe(false);
      expect(retired).toBe(false);
      storage.resolve(transport);
      await admission;
      await retirement;
      expect(retired).toBe(true);
      await vi.waitFor(() => expect(ticks).toBeGreaterThan(0));
      expect(progressed).toBe(false);
      finishTick.resolve();
      await progress;
    } finally {
      storage.resolve(transport);
      finishTick.resolve();
      await Promise.allSettled([admission, progress, retirement]);
      await runtime.close();
    }
  });

  it("releases queued admission and preserves a tick wake after recovery and retirement fail", async () => {
    const storage = deferred<Transport>();
    const readError = new Error("page read failed");
    const retirementError = new Error("old transport retirement failed");
    const transport = new FakeTransport([]);
    const oldTransport = new FakeTransport([]);
    oldTransport.close = () => {
      throw retirementError;
    };
    let schedule!: (urgency: "immediate" | "deferred") => void;
    let firstAdmission = true;
    let recovering = true;
    let ticks = 0;
    const runtime = NativeRuntimeAdapter.fromDb(
      fakeDb({
        setTickScheduler: (callback: typeof schedule) => {
          schedule = callback;
        },
        acceptSubscriber: async () => {
          if (firstAdmission) {
            firstAdmission = false;
            try {
              return await storage.promise;
            } finally {
              recovering = false;
            }
          }
          if (recovering) throw new Error("second admission reentered recovery");
          return transport;
        },
        tick: () => {
          if (recovering) throw new Error("scheduled tick reentered recovery");
          ticks++;
        },
      }) as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    const failedAdmission = expect(runtime.acceptPeer()).rejects.toBe(readError);
    const nextAdmission = runtime.acceptPeer();
    const retirement = expect(runtime.retirePeerTransport(oldTransport)).rejects.toBe(
      retirementError,
    );
    schedule("immediate");
    try {
      storage.reject(readError);
      await failedAdmission;
      await retirement;
      await expect(nextAdmission).resolves.toBe(transport);
      await vi.waitFor(() => expect(ticks).toBeGreaterThan(0));
    } finally {
      storage.reject(readError);
      await Promise.allSettled([failedAdmission, nextAdmission, retirement]);
      await runtime.close();
    }
  });

  it("closes a late subscriber before disposing its owner and rejects queued admission", async () => {
    const storage = deferred<Transport>();
    const transport = new FakeTransport([]);
    let recovering = true;
    let subscriberClosed = false;
    let ownerClosed = false;
    transport.close = () => {
      if (recovering || ownerClosed) throw new Error("subscriber retired outside owner lifetime");
      subscriberClosed = true;
      return true;
    };
    const admit = vi.fn(async () => {
      try {
        return await storage.promise;
      } finally {
        recovering = false;
      }
    });
    const runtime = NativeRuntimeAdapter.fromDb(
      fakeDb({
        acceptSubscriber: admit,
        tick: () => {
          throw new Error("closing owner must not start a queued tick");
        },
        close: () => {
          if (recovering || !subscriberClosed) throw new Error("owner disposed before subscriber");
          ownerClosed = true;
        },
      }) as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    const admission = expect(runtime.acceptPeer()).rejects.toBeInstanceOf(Error);
    const queued = expect(runtime.acceptPeer()).rejects.toBeInstanceOf(Error);
    const progress = runtime.progressPeerTransport();
    const closing = runtime.close();
    try {
      await Promise.resolve();
      expect(ownerClosed).toBe(false);
      storage.resolve(transport);
      await Promise.all([admission, queued, progress, closing]);
      expect(subscriberClosed).toBe(true);
      expect(ownerClosed).toBe(true);
      expect(admit).toHaveBeenCalledOnce();
    } finally {
      storage.resolve(transport);
      await Promise.allSettled([admission, queued, progress, closing]);
    }
  });

  it("rejects admission queued behind a tick when owner closure wins", async () => {
    const finishTick = deferred<void>();
    const admit = vi.fn(() => new FakeTransport([]));
    const runtime = NativeRuntimeAdapter.fromDb(
      fakeDb({
        acceptSubscriber: admit,
        tick: () => finishTick.promise,
      }) as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    const progress = runtime.progressPeerTransport();
    const admission = expect(runtime.acceptPeer()).rejects.toBeInstanceOf(Error);
    const closing = runtime.close();
    try {
      finishTick.resolve();
      await Promise.all([progress, admission, closing]);
      expect(admit).not.toHaveBeenCalled();
    } finally {
      finishTick.resolve();
      await Promise.allSettled([progress, admission, closing]);
    }
  });

  it("yields to the host event loop when every core tick schedules more work", async () => {
    let schedulerCallback: ((urgency: "immediate" | "deferred") => void) | undefined;
    let dbTicks = 0;
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            setTickScheduler: (callback: (urgency: "immediate" | "deferred") => void) => {
              schedulerCallback = callback;
            },
            tick: () => {
              dbTicks += 1;
              schedulerCallback?.("immediate");
            },
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );

    const hostTask = new Promise<void>((resolve) => setTimeout(resolve, 0));
    schedulerCallback?.("immediate");
    await hostTask;

    expect(dbTicks).toBeGreaterThan(0);
    expect(dbTicks).toBeLessThanOrEqual(4);
    runtime.close();
  });

  it("yields recurring deferred core work with an attached peer pump to the host task", async () => {
    let schedulerCallback: ((urgency: "immediate" | "deferred") => void) | undefined;
    let dbTicks = 0;
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            setTickScheduler: (callback: typeof schedulerCallback) => {
              schedulerCallback = callback;
            },
            tick: () => {
              dbTicks += 1;
              // Bound a broken implementation without relying on a timeout that
              // cannot fire while microtasks starve the host task queue.
              if (dbTicks < 64) schedulerCallback?.("deferred");
            },
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    const errors: unknown[] = [];
    const hostTask = new Promise<void>((resolve) => setTimeout(resolve, 0));
    const pump = new BrowserWorkerTransportPump(
      runtime,
      new FakeTransport([]),
      () => undefined,
      (error) => errors.push(error),
    );
    try {
      schedulerCallback?.("deferred");
      await hostTask;
      expect(errors).toEqual([]);
      expect(dbTicks).toBeGreaterThan(0);
      expect(dbTicks).toBeLessThanOrEqual(4);
    } finally {
      pump.close();
      await runtime.close();
    }
  });

  it("expires silent auxiliary ingress and closes its carrier while a core tick is held", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    let deadline: number | undefined;
    let retired = false;
    let hold = false;
    const blocked = deferred<void>();
    const transport = Object.assign(new FakeTransport([]), {
      routeAuxiliaryWireFrame: () => {
        deadline = performance.now() + 20;
        return undefined;
      },
      auxiliaryReceiveTimeoutMs: () =>
        deadline === undefined ? undefined : Math.max(0, deadline - performance.now()),
      expireAuxiliaryReceive: () => {
        if (deadline !== undefined && performance.now() >= deadline) {
          retired = true;
          deadline = undefined;
          throw new Error("incomplete channel message expired");
        }
      },
    });
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            connectUpstream: () => transport,
            tick: () => (hold ? blocked.promise : undefined),
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    const terminal = vi.fn();
    runtime.onServerTransportError(terminal);
    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await runtime.waitForUpstreamServerConnection();
    hold = true;
    const held = runtime.progressPeerTransport();
    try {
      sockets[0]!.emitMessage(encodeWebSocketFrameBatch([Uint8Array.from([17, 1])]));
      await vi.waitFor(() => expect(retired).toBe(true));
      expect(sockets[0]!.closed).toBe(true);
      expect(terminal).toHaveBeenCalledOnce();
      expect(String(terminal.mock.calls[0]?.[0])).toContain("expired");
      expect(transport.closed).toBe(false); // semantic retirement waits; core expiry does not
    } finally {
      hold = false;
      blocked.resolve();
      await held;
      await runtime.close();
    }
    expect(transport.closed).toBe(true);
  });

  it("stages an already-arrived websocket frame group before one native transport tick", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const transport = new FakeTransport([]);
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            connectUpstream: () => transport,
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );

    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await runtime.waitForUpstreamServerConnection();
    transport.tickCount = 0;

    const frames = [Uint8Array.from([2]), Uint8Array.from([2, 42]), Uint8Array.from([2, 43])];
    sockets[0]!.emitMessage(encodeWebSocketFrameBatch(frames));
    await Promise.resolve();
    await waitForServerPumpTimer();
    expect(transport.receivedBatches).toEqual([frames]);
    expect(transport.received).toEqual(frames);
    expect(transport.tickCount).toBe(1);
  });

  it("discards a suspended transport tick after reconnect", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    let releaseFirstTick!: () => void;
    const first = new FakeTransport([Uint8Array.from([2, 99])]);
    first.tick = (() =>
      new Promise<number>((resolve) => {
        releaseFirstTick = () => resolve(0);
      })) as never;
    const second = new FakeTransport([]);
    const transports = [first, second];
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            connectUpstream: () => transports.shift()!,
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );

    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await vi.waitFor(() => expect(releaseFirstTick).toBeTypeOf("function"));
    runtime.updateAuth(JSON.stringify({ jwt_token: "replacement.jwt" }));
    await waitForFakeWebSocketNegotiation();
    releaseFirstTick();
    await runtime.waitForUpstreamServerConnection();
    await Promise.resolve();
    await Promise.resolve();

    expect(sockets).toHaveLength(2);
    expect(sockets[0]!.closed).toBe(true);
    expect(
      sockets[1]!.sent
        .filter((frame): frame is Uint8Array => frame instanceof Uint8Array)
        .flatMap((batch) => decodeWebSocketFrameBatch(batch)),
    ).not.toContainEqual(Uint8Array.from([2, 99]));
    runtime.close();
  });

  it("coalesces separate websocket messages that arrive before the server pump timer", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const transport = new FakeTransport([]);
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            connectUpstream: () => transport,
            tick: () => undefined,
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );

    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await runtime.waitForUpstreamServerConnection();
    transport.tickCount = 0;

    const first = Uint8Array.from([2, 10]);
    const second = Uint8Array.from([2, 11]);
    sockets[0]!.emitMessage(encodeWebSocketFrameBatch([first]));
    sockets[0]!.emitMessage(encodeWebSocketFrameBatch([second]));
    await Promise.resolve();
    await waitForServerPumpTimer();

    expect(transport.receivedBatches).toEqual([[first, second]]);
    expect(transport.received).toEqual([first, second]);
    expect(transport.tickCount).toBe(1);
  });

  it("pumps websocket messages on separate host turns promptly and in order", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const transport = new FakeTransport([]);
    const runtime = NativeRuntimeAdapter.fromDb(
      fakeDb({ connectUpstream: () => transport, tick: () => undefined }) as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "performance"] });
    try {
      runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
      await runtime.waitForUpstreamServerConnection();
      const batches = [[Uint8Array.of(2, 10)], [Uint8Array.of(2, 11)], [Uint8Array.of(2, 12)]];
      const ticks = transport.tickCount;
      for (const [index, batch] of batches.entries()) {
        sockets[0]!.emitMessage(encodeWebSocketFrameBatch(batch));
        await new Promise<void>((resolve) => setImmediate(resolve));
        expect(transport.receivedBatches).toEqual(batches.slice(0, index + 1));
        expect(transport.tickCount).toBe(ticks + index + 1);
      }
    } finally {
      await runtime.close();
      vi.useRealTimers();
    }
  });

  it("drives incoming server work promptly and stops ticking when idle", async () => {
    const sockets: FakeWebSocket[] = [];
    globalThis.WebSocket = class extends FakeWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    } as unknown as typeof WebSocket;
    const transport = new FakeTransport([]);
    const runtime = NativeRuntimeAdapter.fromDb(
      fakeDb({ connectUpstream: () => transport, tick: () => transport.tick() }) as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    try {
      runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
      await runtime.waitForUpstreamServerConnection();
      const incoming = Uint8Array.of(2, 10);
      sockets[0]!.emitMessage(encodeWebSocketFrameBatch([incoming]));
      await new Promise<void>((resolve) => setImmediate(resolve));
      expect.soft(transport.received).toEqual([incoming]);

      const ticks = transport.tickCount;
      await vi.advanceTimersByTimeAsync(64);
      expect(transport.tickCount).toBe(ticks);
    } finally {
      await runtime.close();
      vi.useRealTimers();
    }
  });

  it("runs another server pass when work is scheduled during an active pass", async () => {
    globalThis.WebSocket = FakeWebSocket as unknown as typeof WebSocket;
    const transport = new FakeTransport([]);
    let tickCount = 0;
    let releaseFirstTick!: () => void;
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: () =>
          fakeDb({
            connectUpstream: () => transport,
            tick: () => {
              tickCount += 1;
              if (tickCount !== 1) return undefined;
              return new Promise<void>((resolve) => {
                releaseFirstTick = resolve;
              });
            },
          }),
        openBrowser: async () => {
          throw new Error("not used");
        },
      } as never,
      testSchema,
      new Uint8Array(16),
      TEST_RUNTIME_AUTHOR,
      1,
      true,
    );

    runtime.connect("ws://127.0.0.1:4200/apps/app-a/ws", "{}");
    await vi.waitFor(() => expect(releaseFirstTick).toBeTypeOf("function"));
    // A mutation or peer pass can discover server work while the previous
    // server pass is suspended in storage. That wakeup must not be dropped.
    (runtime as unknown as { scheduleServerPump(): void }).scheduleServerPump();
    releaseFirstTick();

    await vi.waitFor(() => expect(tickCount).toBeGreaterThanOrEqual(2));
    await runtime.close();
  });
});

const testSchema = {
  todos: {
    columns: [{ name: "title", column_type: { type: "Text" }, nullable: false }],
  },
} satisfies WasmSchema;
class FakeTransport implements Transport {
  closed = false;
  readonly received: Uint8Array[] = [];
  readonly receivedBatches: Uint8Array[][] = [];
  tickCount = 0;
  auxiliaryConsumedFirstByte: number | undefined;
  readonly auxiliaryOutgoing: Uint8Array[] = [];

  constructor(private readonly outgoing: Uint8Array[]) {}

  close(): boolean {
    this.closed = true;
    return true;
  }

  recvWireFrames(): unknown[] {
    return this.outgoing.splice(0);
  }

  sendWireFrame(frame: Uint8Array): void {
    this.received.push(frame);
  }

  sendWireFrames(frames: readonly Uint8Array[]): void {
    const batch = [...frames];
    this.receivedBatches.push(batch);
    this.received.push(...batch);
  }

  routeAuxiliaryWireFrame(frame: Uint8Array): Uint8Array | undefined {
    return frame[0] === this.auxiliaryConsumedFirstByte ? undefined : frame;
  }

  recvAuxiliaryWireFrames(): unknown[] {
    return this.auxiliaryOutgoing.splice(0);
  }

  setAuxiliaryTraceEnabled(_enabled: boolean): void {}

  tick(): number {
    this.tickCount += 1;
    return 0;
  }
}

class FakeWebSocket {
  /** What the fake server's hello advertises. */
  static serverFeatures = CLIENT_WIRE_FEATURES;
  binaryType: "arraybuffer" | "blob" = "arraybuffer";
  readonly readyState = 1;
  readonly sent: Array<Uint8Array | string> = [];
  private readonly closeListeners: Array<(event: { data: unknown }) => void> = [];
  private readonly messageListeners: Array<(event: { data: unknown }) => void> = [];
  closed = false;

  private sawClientPrelude = false;
  private serverHelloScheduled = false;

  constructor(readonly url: string) {}

  send(data: Uint8Array | string): void {
    this.sent.push(data);
    if (typeof data === "string") {
      this.sawClientPrelude = isClientPrelude(data);
      return;
    }
    if (!this.sawClientPrelude || this.serverHelloScheduled) return;
    if (!isClientHelloBatch(data)) return;
    this.serverHelloScheduled = true;
    queueMicrotask(() => {
      if (!this.closed)
        this.emitMessage(
          encodeWebSocketFrameBatch([encodeWireServerHello(1n, FakeWebSocket.serverFeatures)]),
        );
    });
  }

  close(): void {
    this.closed = true;
  }

  addEventListener(type: string, listener: (event: { data: unknown }) => void): void {
    if (type === "message") this.messageListeners.push(listener);
    if (type === "close") this.closeListeners.push(listener);
  }

  emitServerClose(): void {
    this.closed = true;
    for (const listener of this.closeListeners)
      listener({ code: 1012, reason: "server shutting down" } as never);
  }

  emitMessage(data: Uint8Array): void {
    for (const listener of this.messageListeners) listener({ data });
  }
}

function encodeWireServerHello(
  epoch: bigint = 1n,
  features: number = CLIENT_WIRE_FEATURES,
): Uint8Array {
  const writer = new PostcardWriter();
  writer.u64(0); // WireFrame::Hello
  writer.u64(WIRE_PROTOCOL_VERSION);
  writer.u64(WIRE_PROTOCOL_VERSION);
  writer.u64(features);
  writer.u64(1); // WirePeerRole::Core
  writer.some((authority) => {
    authority.bytes(Uint8Array.from({ length: 16 }, () => 0x5e));
    authority.u64(epoch);
  });
  return writer.finish();
}

function isClientPrelude(data: string): boolean {
  try {
    const prelude = JSON.parse(data) as { peer_identity?: unknown; auth?: unknown };
    return (
      typeof prelude.peer_identity === "string" &&
      prelude.auth !== null &&
      typeof prelude.auth === "object"
    );
  } catch {
    return false;
  }
}

function isClientHelloBatch(data: Uint8Array): boolean {
  try {
    const frames = decodeWebSocketFrameBatch(data);
    if (frames.length !== 1 || !isWireHello(frames[0]!)) return false;
    const hello = new PostcardReader(frames[0]!);
    hello.u64(); // WireFrame::Hello
    hello.u64(); // min_protocol_version
    hello.u64(); // max_protocol_version
    hello.u64(); // features
    return hello.u64() === 0; // WirePeerRole::Client
  } catch {
    return false;
  }
}
function emptyRows(): Uint8Array {
  const writer = new PostcardWriter();
  writer.vec(() => undefined, 0);
  return writer.finish();
}

/** `terminal` heard exactly one terminal core tick failure, caused by `cause`. */
function expectOneCoreTickFailure(terminal: ReturnType<typeof vi.fn>, cause: Error): void {
  expect(terminal).toHaveBeenCalledTimes(1);
  const [error, state] = terminal.mock.calls[0]!;
  expect(state).toEqual({ retrying: false });
  expect(error).toBeInstanceOf(CoreTickFailedError);
  expect(error).toMatchObject({
    name: "CoreTickFailedError",
    code: CORE_TICK_FAILED_ERROR_CODE,
    message: `core tick failed: ${cause.message}`,
    cause,
  });
  expect(isCoreTickFailedError(error)).toBe(true);
}

function fakeDb<T extends object>(
  db: T,
): T & { setTickScheduler(callback: (urgency: "immediate" | "deferred") => void): void } {
  type FakeOpenBatch = {
    kind: "mergeable" | "serializable";
    author?: Uint8Array;
  };
  const implementation = db as T & {
    connectUpstream?(...args: unknown[]): Transport;
    tick?(): void | Promise<void>;
  };
  const openBatches = new Map<string, FakeOpenBatch>();
  const requireOpenBatch = (openTransactionId: string): void => {
    const batch = openBatches.get(openTransactionId);
    if (!batch) throw new Error(`unknown batch ${openTransactionId}`);
  };
  let upstream: Transport | undefined;
  const result: Record<string, unknown> = {
    createUpstreamLink,
    setTickScheduler: () => undefined,
    onMutationError: () => undefined,
    // The production binding advertises its compiled capability mask. Keep
    // this transport fixture honest about the same handshake boundary.
    wireFeatures: () => CLIENT_WIRE_FEATURES,
    beginTransaction: (
      openTransactionId: string,
      kind: FakeOpenBatch["kind"],
      author?: Uint8Array,
    ) => {
      openBatches.set(openTransactionId, { kind, author });
    },
    insert: (_table: string, _cells: Uint8Array, options?: { rowId?: Uint8Array }) => ({
      ...fakeWrite(),
      rowId: options?.rowId ?? new Uint8Array(16),
    }),
    insertInTransaction: (
      openTransactionId: string,
      _table: string,
      _cells: Uint8Array,
      options?: { rowId?: Uint8Array },
    ) => (requireOpenBatch(openTransactionId), options?.rowId ?? new Uint8Array(16)),
    restore: () => fakeWrite(),
    restoreInTransaction: (openTransactionId: string) => requireOpenBatch(openTransactionId),
    update: () => fakeWrite(),
    updateInTransaction: (openTransactionId: string) => requireOpenBatch(openTransactionId),
    upsert: () => fakeWrite(),
    upsertInTransaction: (openTransactionId: string) => requireOpenBatch(openTransactionId),
    delete: () => fakeWrite(),
    deleteInTransaction: (openTransactionId: string) => requireOpenBatch(openTransactionId),
    commitTransaction: (openTransactionId: string) => {
      const batch = openBatches.get(openTransactionId);
      if (!batch) throw new Error(`unknown batch ${openTransactionId}`);
      openBatches.delete(openTransactionId);
      return fakeWrite();
    },
    rollbackTransaction: (openTransactionId: string) => {
      const batch = openBatches.get(openTransactionId);
      if (!batch) throw new Error(`unknown batch ${openTransactionId}`);
      openBatches.delete(openTransactionId);
    },
    ...db,
  };
  if (implementation.connectUpstream) {
    result.connectUpstream = (...args: unknown[]) => {
      upstream = implementation.connectUpstream!(...args);
      return upstream;
    };
  }
  if (implementation.tick) {
    result.tick = async () => {
      await implementation.tick!();
      await upstream?.tick();
    };
  }
  return result as T & {
    setTickScheduler(callback: (urgency: "immediate" | "deferred") => void): void;
  };
}

function fakeWrite() {
  return {
    txId: "00000000000070008000000000000001",
    payload: new Uint8Array(0),
    rowId: new Uint8Array(16),
    wait: async () => undefined,
    writeState: () => ({}),
  };
}
