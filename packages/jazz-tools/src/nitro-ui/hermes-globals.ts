/**
 * NitroUI runs apps in its own Hermes build, without React Native. Its
 * runtime supplies only a few web globals (`console`, `performance`, timers,
 * `requestAnimationFrame`, `queueMicrotask`, `URL`), while Jazz's client uses
 * `structuredClone`, `AbortController` and `AbortSignal`, some of them while
 * an app's generated schema module loads. This module installs plain-JS
 * versions of whichever of those are missing; where the engine has one,
 * nothing changes.
 *
 * It installs no `crypto`: Jazz takes its randomness from the native relay
 * (see `installNativeRuntimeEntropy`) and never shims a CSPRNG.
 *
 * `jazz-nitro-ui/bundler` imports this module first in the app's entry, so it
 * runs before any module that needs these globals. Apps that don't use that
 * plugin import `jazz-tools/nitro-ui/globals` as the first line of their entry.
 */

type Scope = typeof globalThis & Record<string, unknown>;

/** Installs the globals Jazz needs into `scope` where they are missing. */
export function installHermesGlobals(scope: typeof globalThis = globalThis): void {
  const target = scope as Scope;
  if (typeof target.structuredClone !== "function") {
    define(target, "structuredClone", structuredCloneFallback);
  }
  if (typeof target.AbortController !== "function" || typeof target.AbortSignal !== "function") {
    define(target, "AbortSignal", AbortSignalFallback);
    define(target, "AbortController", AbortControllerFallback);
  }
}

function define(scope: Scope, name: string, value: unknown): void {
  Object.defineProperty(scope, name, {
    configurable: true,
    writable: true,
    value,
  });
}

// structuredClone ------------------------------------------------------------

/**
 * The structured clone algorithm for the values Jazz clones: primitives,
 * arrays, plain objects, `Date`, `RegExp`, `Map`, `Set`, `ArrayBuffer`, typed
 * arrays, `DataView`, `Error` and boxed primitives, with shared and circular
 * references preserved. Like the platform's, it drops prototypes (class
 * instances become plain objects) and throws a `DataCloneError` for functions
 * and symbols. `transfer` is accepted but buffers are copied, not detached.
 */
export function structuredCloneFallback<T>(value: T, _options?: { transfer?: unknown[] }): T {
  return cloneValue(value, new Map()) as T;
}

function cloneValue(value: unknown, seen: Map<object, unknown>): unknown {
  if (typeof value === "function" || typeof value === "symbol") {
    throw dataCloneError(`${String(value)} could not be cloned.`);
  }
  if (typeof value !== "object" || value === null) return value;

  const known = seen.get(value);
  if (known !== undefined) return known;
  const remember = <V>(clone: V): V => {
    seen.set(value, clone);
    return clone;
  };

  if (Array.isArray(value)) {
    const clone = remember(new Array<unknown>(value.length));
    for (let index = 0; index < value.length; index += 1) {
      if (index in value) clone[index] = cloneValue(value[index], seen);
    }
    return clone;
  }
  if (value instanceof Date) return remember(new Date(value.getTime()));
  if (value instanceof RegExp) return remember(new RegExp(value.source, value.flags));
  if (value instanceof Map) {
    const clone = remember(new Map<unknown, unknown>());
    for (const [key, entry] of value) clone.set(cloneValue(key, seen), cloneValue(entry, seen));
    return clone;
  }
  if (value instanceof Set) {
    const clone = remember(new Set<unknown>());
    for (const entry of value) clone.add(cloneValue(entry, seen));
    return clone;
  }
  if (value instanceof ArrayBuffer) return remember(value.slice(0));
  if (ArrayBuffer.isView(value)) {
    const buffer = cloneValue(value.buffer, seen) as ArrayBuffer;
    if (value instanceof DataView) {
      return remember(new DataView(buffer, value.byteOffset, value.byteLength));
    }
    const View = value.constructor as new (
      buffer: ArrayBuffer,
      byteOffset: number,
      length: number,
    ) => ArrayBufferView;
    const length = (value as unknown as { length: number }).length;
    return remember(new View(buffer, value.byteOffset, length));
  }
  if (value instanceof Error) {
    // As the platform does: the standard error types keep their type, any
    // other error becomes a plain Error.
    const ErrorType = Object.prototype.hasOwnProperty.call(ERROR_TYPES, value.name)
      ? ERROR_TYPES[value.name]!
      : Error;
    const clone = remember(new ErrorType(value.message));
    if (value.stack !== undefined) clone.stack = value.stack;
    if ("cause" in value) {
      Object.defineProperty(clone, "cause", {
        configurable: true,
        writable: true,
        value: cloneValue(value.cause, seen),
      });
    }
    return clone;
  }
  if (value instanceof Boolean || value instanceof Number || value instanceof String) {
    return remember(Object(value.valueOf()));
  }

  const clone = remember({} as Record<string, unknown>);
  for (const key of Object.keys(value)) {
    clone[key] = cloneValue((value as Record<string, unknown>)[key], seen);
  }
  return clone;
}

const ERROR_TYPES: Record<string, ErrorConstructor> = {
  EvalError,
  RangeError,
  ReferenceError,
  SyntaxError,
  TypeError,
  URIError,
};

function dataCloneError(message: string): Error {
  const error = new Error(message);
  error.name = "DataCloneError";
  return error;
}

// AbortController and AbortSignal --------------------------------------------

type AbortListener =
  | ((event: AbortEventLike) => void)
  | { handleEvent(event: AbortEventLike): void };
type AbortEventLike = { type: "abort"; target: AbortSignalFallback };
type SignalState = {
  aborted: boolean;
  reason: unknown;
  listeners: Array<{ listener: AbortListener; once: boolean }>;
};

const states = new WeakMap<object, SignalState>();
const CONSTRUCT = Symbol("jazz.abortSignal");

function stateOf(signal: object): SignalState {
  const state = states.get(signal);
  if (!state) throw new TypeError("Illegal invocation");
  return state;
}

/** The DOM's `AbortSignal`, for an engine that lacks one. */
export class AbortSignalFallback {
  onabort: ((event: AbortEventLike) => void) | null = null;

  constructor(token?: symbol) {
    if (token !== CONSTRUCT) throw new TypeError("Illegal constructor");
    states.set(this, { aborted: false, reason: undefined, listeners: [] });
  }

  get aborted(): boolean {
    return stateOf(this).aborted;
  }

  get reason(): unknown {
    return stateOf(this).reason;
  }

  throwIfAborted(): void {
    const state = stateOf(this);
    if (state.aborted) throw state.reason;
  }

  addEventListener(
    type: string,
    listener: AbortListener | null,
    options?: boolean | { once?: boolean; signal?: AbortSignalFallback },
  ): void {
    if (type !== "abort" || listener == null) return;
    const state = stateOf(this);
    if (state.listeners.some((entry) => entry.listener === listener)) return;
    const once = typeof options === "object" && options !== null && options.once === true;
    const removeWith = typeof options === "object" && options !== null ? options.signal : undefined;
    if (removeWith?.aborted) return;
    state.listeners.push({ listener, once });
    removeWith?.addEventListener("abort", () => this.removeEventListener(type, listener), {
      once: true,
    });
  }

  removeEventListener(type: string, listener: AbortListener | null): void {
    if (type !== "abort" || listener == null) return;
    const state = stateOf(this);
    state.listeners = state.listeners.filter((entry) => entry.listener !== listener);
  }

  dispatchEvent(event: { type: string }): boolean {
    if (event.type !== "abort") return true;
    const abortEvent: AbortEventLike = { type: "abort", target: this };
    const state = stateOf(this);
    const listeners = state.listeners.slice();
    state.listeners = state.listeners.filter((entry) => !entry.once);
    if (typeof this.onabort === "function") invoke(this.onabort, abortEvent);
    for (const { listener } of listeners) invoke(listener, abortEvent);
    return true;
  }

  static abort(reason?: unknown): AbortSignalFallback {
    const signal = new AbortSignalFallback(CONSTRUCT);
    abortSignal(signal, reason);
    return signal;
  }

  static timeout(milliseconds: number): AbortSignalFallback {
    const signal = new AbortSignalFallback(CONSTRUCT);
    setTimeout(() => {
      abortSignal(signal, namedError("TimeoutError", "The operation timed out."));
    }, milliseconds);
    return signal;
  }

  static any(signals: Iterable<AbortSignalFallback>): AbortSignalFallback {
    const combined = new AbortSignalFallback(CONSTRUCT);
    const sources = [...signals];
    const alreadyAborted = sources.find((source) => source.aborted);
    if (alreadyAborted) {
      abortSignal(combined, alreadyAborted.reason);
      return combined;
    }
    for (const source of sources) {
      source.addEventListener("abort", () => abortSignal(combined, source.reason), { once: true });
    }
    return combined;
  }
}

/** The DOM's `AbortController`, for an engine that lacks one. */
export class AbortControllerFallback {
  readonly signal = new AbortSignalFallback(CONSTRUCT);

  abort(reason?: unknown): void {
    abortSignal(this.signal, reason);
  }
}

function abortSignal(signal: AbortSignalFallback, reason: unknown): void {
  const state = stateOf(signal);
  if (state.aborted) return;
  state.aborted = true;
  state.reason =
    reason === undefined ? namedError("AbortError", "This operation was aborted") : reason;
  signal.dispatchEvent({ type: "abort" });
}

function invoke(listener: AbortListener, event: AbortEventLike): void {
  // As with a DOM event, one listener's error doesn't stop the others or the
  // abort itself.
  try {
    if (typeof listener === "function") listener.call(event.target, event);
    else listener.handleEvent(event);
  } catch (error) {
    console.error(error);
  }
}

function namedError(name: string, message: string): Error {
  const error = new Error(message);
  error.name = name;
  return error;
}
