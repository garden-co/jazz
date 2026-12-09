import { afterEach, describe, expect, it, vi } from "vitest";
import {
  AbortControllerFallback,
  AbortSignalFallback,
  installHermesGlobals,
  structuredCloneFallback,
} from "./hermes-globals.js";

describe("installHermesGlobals", () => {
  it("installs structuredClone, AbortController and AbortSignal where the engine lacks them", () => {
    // NitroUI's Hermes: none of the three.
    const scope = {} as typeof globalThis;
    installHermesGlobals(scope);
    expect(scope.structuredClone).toBe(structuredCloneFallback);
    expect(scope.AbortController).toBe(AbortControllerFallback);
    expect(scope.AbortSignal).toBe(AbortSignalFallback);
  });

  it("leaves the engine's own versions alone", () => {
    const scope = {
      structuredClone: globalThis.structuredClone,
      AbortController: globalThis.AbortController,
      AbortSignal: globalThis.AbortSignal,
    } as typeof globalThis;
    installHermesGlobals(scope);
    expect(scope.structuredClone).toBe(globalThis.structuredClone);
    expect(scope.AbortController).toBe(globalThis.AbortController);
    expect(scope.AbortSignal).toBe(globalThis.AbortSignal);
  });
});

describe("structuredCloneFallback", () => {
  it("clones what the platform's structuredClone clones, the same way", () => {
    const shared = { id: "shared" };
    const buffer = new Uint8Array([1, 2, 3, 4]).buffer;
    const value = {
      text: "hé",
      number: 1.5,
      big: 12n,
      none: null,
      missing: undefined,
      list: [1, , "three", shared],
      nested: { shared, date: new Date(1_700_000_000_000), pattern: /a+b/gi },
      map: new Map<unknown, unknown>([["k", shared]]),
      set: new Set([1, "two"]),
      bytes: new Uint8Array(buffer, 1, 2),
      words: new Uint16Array(buffer),
      view: new DataView(buffer, 2),
      error: Object.assign(new TypeError("bad"), { cause: shared }),
      boxed: Object(5),
      custom: Object.assign(new Error("odd"), { name: "toString" }),
    };
    const clone = structuredCloneFallback(value);
    expect(clone).toEqual(structuredClone(value));
    expect(clone).not.toBe(value);
    expect(clone.nested.date).not.toBe(value.nested.date);
    // Shared references stay shared, also through views on one buffer.
    expect(clone.list[3]).toBe(clone.nested.shared);
    expect(clone.map.get("k")).toBe(clone.nested.shared);
    expect(clone.bytes.buffer).toBe(clone.words.buffer);
    expect(clone.bytes.buffer).not.toBe(buffer);
    expect([...clone.bytes]).toEqual([2, 3]);
    expect(1 in clone.list).toBe(false);
    expect(clone.error).toBeInstanceOf(TypeError);
    expect(Object.getPrototypeOf(clone.custom)).toBe(Error.prototype);
  });

  it("keeps cycles", () => {
    const value: { self?: unknown; items: unknown[] } = { items: [] };
    value.self = value;
    value.items.push(value);
    const clone = structuredCloneFallback(value);
    expect(clone.self).toBe(clone);
    expect(clone.items[0]).toBe(clone);
    expect(clone).not.toBe(value);
  });

  it("drops prototypes, like the platform", () => {
    class Row {
      constructor(public title: string) {}
      get upper() {
        return this.title.toUpperCase();
      }
    }
    const clone = structuredCloneFallback(new Row("a"));
    expect(Object.getPrototypeOf(clone)).toBe(Object.prototype);
    expect(clone).toEqual(structuredClone(new Row("a")));
  });

  it("throws a DataCloneError for functions and symbols", () => {
    expect(() => structuredCloneFallback({ run() {} })).toThrow(
      expect.objectContaining({ name: "DataCloneError" }),
    );
    expect(() => structuredCloneFallback([Symbol("s")])).toThrow(
      expect.objectContaining({ name: "DataCloneError" }),
    );
  });
});

describe("AbortControllerFallback", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it("aborts once, with an AbortError by default, telling onabort and each listener", () => {
    const controller = new AbortControllerFallback();
    const { signal } = controller;
    const seen: string[] = [];
    signal.onabort = (event) => seen.push(`onabort:${event.type}`);
    const listener = () => seen.push("listener");
    signal.addEventListener("abort", listener);
    signal.addEventListener("abort", listener);
    signal.addEventListener("abort", {
      handleEvent: () => seen.push("object"),
    });
    expect(signal.aborted).toBe(false);
    expect(() => signal.throwIfAborted()).not.toThrow();

    controller.abort();
    controller.abort("again");
    expect(seen).toEqual(["onabort:abort", "listener", "object"]);
    expect(signal.aborted).toBe(true);
    expect(signal.reason).toMatchObject({ name: "AbortError" });
    expect(() => signal.throwIfAborted()).toThrow(signal.reason as Error);
  });

  it("keeps the reason it was given", () => {
    const controller = new AbortControllerFallback();
    const reason = new Error("closed");
    controller.abort(reason);
    expect(controller.signal.reason).toBe(reason);
    expect(() => controller.signal.throwIfAborted()).toThrow(reason);
  });

  it("removes listeners, by hand, after `once`, or when their `signal` aborts", () => {
    const controller = new AbortControllerFallback();
    const removeWith = new AbortControllerFallback();
    const removed = vi.fn();
    const once = vi.fn();
    const untilRemoved = vi.fn();
    controller.signal.addEventListener("abort", removed);
    controller.signal.removeEventListener("abort", removed);
    controller.signal.addEventListener("abort", once, { once: true });
    controller.signal.addEventListener("abort", untilRemoved, {
      signal: removeWith.signal,
    });
    removeWith.abort();
    controller.abort();
    controller.signal.dispatchEvent({ type: "abort" });
    expect(removed).not.toHaveBeenCalled();
    expect(once).toHaveBeenCalledTimes(1);
    expect(untilRemoved).not.toHaveBeenCalled();
  });

  it("keeps aborting when a listener throws", () => {
    const errors = vi.spyOn(console, "error").mockImplementation(() => {});
    const controller = new AbortControllerFallback();
    const after = vi.fn();
    controller.signal.addEventListener("abort", () => {
      throw new Error("listener failed");
    });
    controller.signal.addEventListener("abort", after);
    controller.abort();
    expect(after).toHaveBeenCalledTimes(1);
    expect(errors).toHaveBeenCalledWith(expect.objectContaining({ message: "listener failed" }));
    errors.mockRestore();
  });

  it("has AbortSignal.abort, timeout and any", () => {
    vi.useFakeTimers();
    expect(AbortSignalFallback.abort("why").reason).toBe("why");

    const timeout = AbortSignalFallback.timeout(50);
    vi.advanceTimersByTime(49);
    expect(timeout.aborted).toBe(false);
    vi.advanceTimersByTime(1);
    expect(timeout.reason).toMatchObject({ name: "TimeoutError" });

    const first = new AbortControllerFallback();
    const second = new AbortControllerFallback();
    const any = AbortSignalFallback.any([first.signal, second.signal]);
    second.abort("second");
    first.abort("first");
    expect(any.reason).toBe("second");
    expect(AbortSignalFallback.any([AbortSignalFallback.abort("now")]).reason).toBe("now");
  });

  it("can't be constructed as a bare AbortSignal", () => {
    expect(() => new AbortSignalFallback()).toThrow(TypeError);
  });
});
