import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { memoryPrivateStore, servePrivateStore } from "./private-store.js";

beforeEach(() => vi.useFakeTimers());
afterEach(() => vi.useRealTimers());

function target() {
  let wake: ((urgency: string) => void) | null = null;
  const requests: string[] = [];
  return {
    request(id: string) {
      requests.push(JSON.stringify({ id, op: "openScope", scope: "alice" }));
      wake?.("immediate");
    },
    signal(urgency: string) {
      wake?.(urgency);
    },
    takeStoreRequests: vi.fn(() => requests.splice(0)),
    replyStore: vi.fn(() => true),
    setStoreWake(callback: typeof wake) {
      wake = callback;
    },
  };
}

it("takes a standalone startup request on its wake, then stays idle", async () => {
  const runtime = target();
  runtime.request("1");
  const store = servePrivateStore(runtime, memoryPrivateStore());
  await vi.advanceTimersByTimeAsync(0);
  expect(runtime.replyStore).toHaveBeenCalledExactlyOnceWith("1", true, '"1"');
  expect(vi.getTimerCount()).toBe(0);
  runtime.takeStoreRequests.mockClear();
  await vi.advanceTimersByTimeAsync(10_000);
  expect(runtime.takeStoreRequests).not.toHaveBeenCalled();
  store.stop();
});

it("cancels a running request and its deadline", async () => {
  const runtime = target();
  const openScope = vi.fn(() => new Promise<bigint>(() => {}));
  const store = servePrivateStore(runtime, { ...memoryPrivateStore(), openScope });
  runtime.request("1");
  await vi.advanceTimersByTimeAsync(0);
  expect(openScope).toHaveBeenCalledOnce();
  store.stop({ cancelPending: true });
  await vi.advanceTimersByTimeAsync(30_000);
  expect(runtime.replyStore).not.toHaveBeenCalled();
  expect(vi.getTimerCount()).toBe(0);
});

it("refuses a hung request at its deadline with periodic ticks disabled", async () => {
  const runtime = target();
  const openScope = vi.fn(() => new Promise<bigint>(() => {}));
  const store = servePrivateStore(runtime, { ...memoryPrivateStore(), openScope });
  runtime.request("1");
  await vi.advanceTimersByTimeAsync(29_999);
  expect(runtime.replyStore).not.toHaveBeenCalled();
  expect(runtime.takeStoreRequests).toHaveBeenCalledOnce();
  await vi.advanceTimersByTimeAsync(1);
  expect(runtime.replyStore).toHaveBeenCalledExactlyOnceWith(
    "1",
    false,
    "the private store did not answer `openScope` in time",
  );
  expect(vi.getTimerCount()).toBe(0);
  store.stop();
});

it("drives a pending Rust deadline once and cancels a superseded timer", async () => {
  const runtime = target();
  const store = servePrivateStore(runtime, memoryPrivateStore());
  await vi.advanceTimersByTimeAsync(0);
  runtime.takeStoreRequests.mockClear();
  runtime.signal("after:100");
  runtime.signal("cancel");
  runtime.signal("after:2000");
  await vi.advanceTimersByTimeAsync(1999);
  expect(runtime.takeStoreRequests).not.toHaveBeenCalled();
  await vi.advanceTimersByTimeAsync(1);
  expect(runtime.takeStoreRequests).toHaveBeenCalledOnce();
  expect(vi.getTimerCount()).toBe(0);
  store.stop();
});

it("serves store wakes without advertising encryption state wakes on a store-only host", async () => {
  const runtime = { ...target(), supportsEncryptionStateWake: false };
  const serving = servePrivateStore(runtime, memoryPrivateStore());
  try {
    expect(serving.onStateChange).toBeUndefined();
    runtime.request("1");
    await vi.advanceTimersByTimeAsync(0);
    expect(runtime.replyStore).toHaveBeenCalledExactlyOnceWith("1", true, '"1"');
    expect(vi.getTimerCount()).toBe(0);
  } finally {
    serving.stop();
  }
});

it("clears the host's store wake when serving stops", () => {
  const runtime = target();
  const setWake = vi.spyOn(runtime, "setStoreWake");
  const serving = servePrivateStore(runtime, memoryPrivateStore());
  serving.stop();
  expect(setWake.mock.calls).toEqual([[expect.any(Function)], [null]]);
});

it("fails at once the requests of a taken batch whose texts and bytes are not paired", async () => {
  const request = (id: string) => JSON.stringify({ id, op: "openScope", scope: "alice" });
  let taken: unknown[] = [];
  const runtime = {
    ...target(),
    takeStoreRequestsWithBytes: vi.fn(() => taken.splice(0) as (string | Uint8Array | null)[]),
    replyStoreWithBytes: vi.fn(() => true),
  };
  const openScope = vi.fn(memoryPrivateStore().openScope);
  const serving = servePrivateStore(runtime, { ...memoryPrivateStore(), openScope });
  try {
    await vi.advanceTimersByTimeAsync(0);
    // Taken on the host's wake, as the runtime asks: nothing throws, and
    // each request found is failed with the reason, not left to time out.
    for (const [id, batch, reason] of [
      ["1", [request("1")], /returned 1 items; expected a request text/],
      ["2", [request("2"), "not bytes"], /returned string where bytes or null belong, at 1/],
      ["3", [new Uint8Array(1), request("3")], /returned a non-text request at 0/],
    ] as const) {
      taken = [...batch];
      runtime.signal("immediate");
      await vi.advanceTimersByTimeAsync(0);
      expect(runtime.replyStore).toHaveBeenLastCalledWith(id, false, expect.stringMatching(reason));
    }
    expect(runtime.replyStore).toHaveBeenCalledTimes(3);
    expect(openScope).not.toHaveBeenCalled();
    expect(vi.getTimerCount()).toBe(0);
    await vi.advanceTimersByTimeAsync(30_000);
    expect(runtime.replyStore).toHaveBeenCalledTimes(3);

    taken = [request("4"), null];
    runtime.signal("immediate");
    await vi.advanceTimersByTimeAsync(0);
    expect(openScope).toHaveBeenCalledOnce();
    expect(runtime.replyStoreWithBytes).toHaveBeenCalledExactlyOnceWith(
      "4",
      true,
      expect.any(String),
      [],
    );
  } finally {
    serving.stop();
  }
});
