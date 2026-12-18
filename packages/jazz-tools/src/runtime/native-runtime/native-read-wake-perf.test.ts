import { afterEach, describe, expect, it, vi } from "vitest";
import type { WasmSchema } from "../../drivers/types.js";
import { NativeRuntimeAdapter } from "./native-runtime-adapter.js";

const TEST_AUTHOR = new TextEncoder().encode('["urn:jazz:test","perf"]');

const schema: WasmSchema = {
  items: {
    columns: [{ name: "title", column_type: { type: "Text" }, nullable: false }],
  },
};

function makeFakeDb(overrides: Record<string, unknown> = {}) {
  return {
    all: () => Uint8Array.of(0, 0),
    subscribe: () => ({ close: () => undefined }),
    tick: () => undefined,
    close: () => undefined,
    setTickScheduler: () => undefined,
    ...overrides,
  };
}

describe("NativeRuntimeAdapter pending read wakeups", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("completes a pending read immediately on a work wake without an extra setImmediate", async () => {
    let answered = false;
    let tickCount = 0;
    let tickCallback!: (urgency: string) => void;
    let pollCalls = 0;

    const runtime = NativeRuntimeAdapter.fromDb(
      makeFakeDb({
        all: () => {
          // Mimic a native read whose start requests a tick to send its
          // outbound coverage request.
          tickCount += 1;
          return {
            poll: () => {
              pollCalls += 1;
              if (!answered) {
                tickCount += 1;
                return null;
              }
              return Uint8Array.of(0, 0);
            },
            cancel: () => undefined,
          };
        },
        tickRequests: () => tickCount,
        setTickScheduler: (cb: (urgency: string) => void) => {
          tickCallback = cb;
        },
      }) as never,
      schema,
      new Uint8Array(16),
      TEST_AUTHOR,
      1,
      true,
    );

    const flushMicrotasks = async () => {
      for (let i = 0; i < 10; i += 1) await Promise.resolve();
    };

    const immediateSpy = vi.spyOn(globalThis, "setImmediate");
    try {
      const query = JSON.stringify({ table: "items", conditions: [], array_subqueries: [] });
      const read = runtime.query(query, null, "local-first");

      // Let the initial poll + park settle.
      await flushMicrotasks();
      expect(pollCalls).toBe(1);

      // A delayed tick callback covering ONLY the ticks requested by db.all()
      // and the first poll() must NOT spuriously wake the read.
      tickCallback("immediate");
      await flushMicrotasks();
      expect(pollCalls).toBe(1);
      expect(immediateSpy).not.toHaveBeenCalled();

      // Now genuine non-read native work arrives and answers the read.
      answered = true;
      tickCount += 1;
      tickCallback("immediate");
      await expect(read).resolves.toEqual([]);
      // Answered on the immediate post-wake poll without paying a hostTurn().
      expect(immediateSpy).not.toHaveBeenCalled();
    } finally {
      immediateSpy.mockRestore();
      await runtime.close();
    }
  });

  it("still yields a hostTurn when a work wake leaves a pending read unanswered", async () => {
    let answered = false;
    let tickCount = 0;
    let tickCallback!: (urgency: string) => void;
    let pollCalls = 0;

    const runtime = NativeRuntimeAdapter.fromDb(
      makeFakeDb({
        all: () => ({
          poll: () => {
            pollCalls += 1;
            return answered ? Uint8Array.of(0, 0) : null;
          },
          cancel: () => undefined,
        }),
        tickRequests: () => tickCount,
        setTickScheduler: (cb: (urgency: string) => void) => {
          tickCallback = cb;
        },
      }) as never,
      schema,
      new Uint8Array(16),
      TEST_AUTHOR,
      1,
      true,
    );

    const flushMicrotasks = async () => {
      for (let i = 0; i < 10; i += 1) await Promise.resolve();
    };

    const immediateSpy = vi.spyOn(globalThis, "setImmediate");
    try {
      const query = JSON.stringify({ table: "items", conditions: [], array_subqueries: [] });
      const read = runtime.query(query, null, "local-first");

      await flushMicrotasks();
      expect(pollCalls).toBe(1);

      // Unrelated native work wakes the read while it is still unanswered:
      // it polls once immediately, gets null, and yields a hostTurn().
      tickCount += 1;
      tickCallback("immediate");
      await flushMicrotasks();
      expect(immediateSpy).toHaveBeenCalled();

      // Answering during/after the hostTurn resolves the read cleanly.
      answered = true;
      await expect(read).resolves.toEqual([]);
    } finally {
      immediateSpy.mockRestore();
      await runtime.close();
    }
  });
});
