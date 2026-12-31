import type { ClientMigrations } from "../client-migrations.js";
import type { WasmSchema, Value } from "../../drivers/types.js";
import type { RuntimeSourcesConfig } from "../context.js";
import type { MutationErrorEvent } from "../client.js";
import type { RemoteLinkState } from "../remote-link-state.js";
import type { LinkStatus } from "../sync-status.js";
import type { NativeSelfSignedClientProof } from "./native-codec.js";
import {
  UNSUPPORTED_STORAGE_CODECS_ERROR_CODE,
  UnsupportedStorageCodecsError,
} from "../unsupported-storage-codecs-error.js";

/** Local lifecycle classification, never inferred from a relayed error's name or message. */
export class BrowserWorkerUnresponsiveError extends Error {
  override readonly name = "BrowserWorkerUnresponsiveError";
}

/** Certain, unlike silence: the worker this tab used is gone (see `BrowserSharedWorkerGreeting`). */
export class BrowserWorkerReplacedError extends BrowserWorkerUnresponsiveError {}

/**
 * Structured-clone-safe Error representation used across browser worker
 * MessagePorts. Error's own fields are not consistently enumerable or retained
 * by every browser, so the relay pins them explicitly.
 */
export interface BrowserRelayError {
  name: string;
  message: string;
  stack?: string;
  /** Stable causal code when the originating error exposes a bounded string code. */
  code?: string;
  /**
   * Codec families of an `unsupported_storage_codecs` refusal: formats the
   * build requires that the store lacks (`missing`) and formats the store
   * declares that the build does not read (`unknown`). Present together, and
   * only with that code.
   */
  missing?: string[];
  unknown?: string[];
  cause?: unknown;
}

/**
 * Why a worker refuses a tab whose configuration differs from the open
 * store's only in who is signed in to its account: a guest who signed up in
 * that tab (and kept the account) while another tab is still the guest. The
 * tab tries again on its own until that tab follows the sign-up or closes.
 */
export const BROWSER_STORE_HELD_BY_ANOTHER_SIGN_IN =
  "this account's store is open under another sign-in in another tab";

/**
 * Why a worker refuses a tab whose configuration differs from the open
 * store's only in its schema: another tab runs another build of the app
 * (deployed before or after this one) and opened the store with its schema.
 * The tab tries again on its own until that tab reloads or closes.
 */
export const BROWSER_STORE_HELD_BY_ANOTHER_BUILD =
  "this account's store is open with another build's schema in another tab";

/**
 * Why a worker refuses a tab of an older build of the app: the store is open
 * with a newer build's schema (whose history extends this tab's). The tab
 * reloads to pick up the newer build.
 */
export const BROWSER_STORE_OPEN_WITH_NEWER_BUILD =
  "this account's store is open with a newer build of this app in another tab";

/** How long the worker waits for older builds' tabs to let go of the store before it closes them. */
export const NEWER_BUILD_HANDOFF_MS = 5_000;

/** The relay error envelope is deliberately small enough for a MessagePort. */
export const BROWSER_RELAY_ERROR_MAX_CAUSE_DEPTH = 32;
export const BROWSER_RELAY_ERROR_MAX_TOTAL_CHARS = 64 * 1024;
export const BROWSER_RELAY_ERROR_MAX_CODE_CHARS = 128;
/** Bounds on each codec list of a relayed storage-format refusal. */
const BROWSER_RELAY_ERROR_MAX_CODECS = 64;
const BROWSER_RELAY_ERROR_MAX_CODEC_CHARS = 128;

const BROWSER_RELAY_ERROR_MAX_NAME_CHARS = 256;
const BROWSER_RELAY_ERROR_MAX_MESSAGE_CHARS = 8 * 1024;
const BROWSER_RELAY_ERROR_MAX_STACK_CHARS = 16 * 1024;
const BROWSER_RELAY_ERROR_MAX_OPAQUE_CAUSE_CHARS = 2 * 1024;
const BROWSER_RELAY_ERROR_PROTOCOL_VIOLATION = "browser_relay_error_protocol_violation";

export function serializeBrowserRelayError(error: unknown): BrowserRelayError {
  const budget = { remaining: BROWSER_RELAY_ERROR_MAX_TOTAL_CHARS };
  const root = serializeBrowserRelayErrorNode(error, budget);
  let source: unknown = error;
  let target = root;
  const seen = new WeakSet<object>();

  for (let depth = 0; depth < BROWSER_RELAY_ERROR_MAX_CAUSE_DEPTH; depth += 1) {
    if (source && typeof source === "object") {
      if (seen.has(source)) break;
      seen.add(source);
    }
    const cause = readErrorProperty(source, "cause");
    if (cause === undefined) break;
    if (!isBrowserRelayErrorLike(cause)) {
      const opaqueCause = serializeOpaqueBrowserRelayCause(cause, budget);
      if (opaqueCause !== undefined) target.cause = opaqueCause;
      break;
    }
    if (depth + 1 > BROWSER_RELAY_ERROR_MAX_CAUSE_DEPTH || budget.remaining === 0) break;
    if (seen.has(cause)) break;
    const nested = serializeBrowserRelayErrorNode(cause, budget);
    target.cause = nested;
    target = nested;
    source = cause;
  }
  return root;
}

export function deserializeBrowserRelayError(serialized: BrowserRelayError): Error {
  const budget = { remaining: BROWSER_RELAY_ERROR_MAX_TOTAL_CHARS };
  const root = deserializeBrowserRelayErrorNode(serialized, budget);
  if (root === null) return browserRelayErrorProtocolViolation();

  let source: unknown = readErrorProperty(serialized, "cause");
  let target = root;
  const seen = new WeakSet<object>();
  if (serialized && typeof serialized === "object") seen.add(serialized);

  for (let depth = 0; source !== undefined; depth += 1) {
    if (depth >= BROWSER_RELAY_ERROR_MAX_CAUSE_DEPTH) return browserRelayErrorProtocolViolation();
    if (!isBrowserRelayErrorLike(source)) {
      const opaqueCause = deserializeOpaqueBrowserRelayCause(source, budget);
      if (opaqueCause === INVALID_BROWSER_RELAY_CAUSE) return browserRelayErrorProtocolViolation();
      attachBrowserRelayCause(target, opaqueCause);
      break;
    }
    if (seen.has(source)) return browserRelayErrorProtocolViolation();
    seen.add(source);
    const nested = deserializeBrowserRelayErrorNode(source, budget);
    if (nested === null) return browserRelayErrorProtocolViolation();
    attachBrowserRelayCause(target, nested);
    target = nested;
    source = readErrorProperty(source, "cause");
  }
  return root;
}

function serializeBrowserRelayErrorNode(
  value: unknown,
  budget: { remaining: number },
): BrowserRelayError {
  const stack = readErrorString(value, "stack");
  const code = validBrowserRelayCode(readErrorProperty(value, "code"));
  const serialized: BrowserRelayError = {
    name: consumeBrowserRelayString(
      readErrorString(value, "name") ?? "Error",
      BROWSER_RELAY_ERROR_MAX_NAME_CHARS,
      budget,
    ),
    message: consumeBrowserRelayString(
      readErrorString(value, "message") ?? safeErrorMessage(value),
      BROWSER_RELAY_ERROR_MAX_MESSAGE_CHARS,
      budget,
    ),
    ...(stack === undefined
      ? {}
      : {
          stack: consumeBrowserRelayString(stack, BROWSER_RELAY_ERROR_MAX_STACK_CHARS, budget),
        }),
  };
  // Codes are compatibility values, never diagnostic fragments. Decide only
  // after consuming earlier fields: otherwise a later code can be sliced to
  // the empty string and make our own envelope fail inbound validation.
  if (code !== undefined && code.length <= budget.remaining) {
    serialized.code = consumeBrowserRelayString(code, BROWSER_RELAY_ERROR_MAX_CODE_CHARS, budget);
  }
  // A storage-format refusal keeps its codec lists so the page can rebuild the
  // typed error. Both lists travel whole or not at all; the code alone still
  // identifies the refusal.
  if (serialized.code === UNSUPPORTED_STORAGE_CODECS_ERROR_CODE) {
    const missing = validBrowserRelayCodecs(readErrorProperty(value, "missing"));
    const unknown = validBrowserRelayCodecs(readErrorProperty(value, "unknown"));
    if (
      missing !== undefined &&
      unknown !== undefined &&
      codecsLength(missing) + codecsLength(unknown) <= budget.remaining
    ) {
      budget.remaining -= codecsLength(missing) + codecsLength(unknown);
      serialized.missing = [...missing];
      serialized.unknown = [...unknown];
    }
  }
  return serialized;
}

function deserializeBrowserRelayErrorNode(
  value: unknown,
  budget: { remaining: number },
): Error | null {
  if (!isBrowserRelayErrorLike(value)) return null;
  const name = readErrorProperty(value, "name");
  const message = readErrorProperty(value, "message");
  const stack = readErrorProperty(value, "stack");
  const code = readErrorProperty(value, "code");
  const validCode = validBrowserRelayCode(code);
  const rawMissing = readErrorProperty(value, "missing");
  const rawUnknown = readErrorProperty(value, "unknown");
  const missing = validBrowserRelayCodecs(rawMissing);
  const unknown = validBrowserRelayCodecs(rawUnknown);
  const hasCodecs = rawMissing !== undefined || rawUnknown !== undefined;
  if (
    typeof name !== "string" ||
    typeof message !== "string" ||
    (stack !== undefined && typeof stack !== "string") ||
    (code !== undefined && validCode === undefined) ||
    (hasCodecs &&
      (validCode !== UNSUPPORTED_STORAGE_CODECS_ERROR_CODE ||
        missing === undefined ||
        unknown === undefined)) ||
    name.length > BROWSER_RELAY_ERROR_MAX_NAME_CHARS ||
    message.length > BROWSER_RELAY_ERROR_MAX_MESSAGE_CHARS ||
    (typeof stack === "string" && stack.length > BROWSER_RELAY_ERROR_MAX_STACK_CHARS) ||
    name.length +
      message.length +
      (typeof stack === "string" ? stack.length : 0) +
      (typeof code === "string" ? code.length : 0) +
      (missing === undefined ? 0 : codecsLength(missing)) +
      (unknown === undefined ? 0 : codecsLength(unknown)) >
      budget.remaining
  ) {
    return null;
  }
  const relayedMessage = consumeBrowserRelayString(
    message,
    BROWSER_RELAY_ERROR_MAX_MESSAGE_CHARS,
    budget,
  );
  const relayedName = consumeBrowserRelayString(name, BROWSER_RELAY_ERROR_MAX_NAME_CHARS, budget);
  let error: Error;
  if (missing !== undefined && unknown !== undefined) {
    // Class identity does not cross the MessagePort: rebuild the typed
    // refusal from its stable code and codec lists. Its name and code are the
    // class's own.
    budget.remaining -= codecsLength(missing) + codecsLength(unknown);
    error = new UnsupportedStorageCodecsError([...missing], [...unknown], relayedMessage);
  } else {
    error = new Error(relayedMessage);
    error.name = relayedName;
  }
  if (stack !== undefined) {
    error.stack = consumeBrowserRelayString(stack, BROWSER_RELAY_ERROR_MAX_STACK_CHARS, budget);
  }
  if (validCode !== undefined) {
    const relayedCode = consumeBrowserRelayString(
      validCode,
      BROWSER_RELAY_ERROR_MAX_CODE_CHARS,
      budget,
    );
    if (!(error instanceof UnsupportedStorageCodecsError)) {
      Object.defineProperty(error, "code", {
        configurable: true,
        enumerable: true,
        value: relayedCode,
        writable: true,
      });
    }
  }
  return error;
}

function isBrowserRelayErrorLike(value: unknown): value is Record<string, unknown> {
  return (
    value !== null &&
    typeof value === "object" &&
    typeof readErrorProperty(value, "message") === "string"
  );
}

function validBrowserRelayCode(value: unknown): string | undefined {
  return typeof value === "string" &&
    value.length > 0 &&
    value.length <= BROWSER_RELAY_ERROR_MAX_CODE_CHARS
    ? value
    : undefined;
}

function validBrowserRelayCodecs(value: unknown): readonly string[] | undefined {
  return Array.isArray(value) &&
    value.length <= BROWSER_RELAY_ERROR_MAX_CODECS &&
    value.every(
      (codec) =>
        typeof codec === "string" &&
        codec.length > 0 &&
        codec.length <= BROWSER_RELAY_ERROR_MAX_CODEC_CHARS,
    )
    ? (value as readonly string[])
    : undefined;
}

function codecsLength(codecs: readonly string[]): number {
  return codecs.reduce((total, codec) => total + codec.length, 0);
}

function readErrorProperty(value: unknown, property: string): unknown {
  if (value === null || (typeof value !== "object" && typeof value !== "function"))
    return undefined;
  try {
    return (value as Record<string, unknown>)[property];
  } catch {
    return undefined;
  }
}

function readErrorString(value: unknown, property: string): string | undefined {
  const candidate = readErrorProperty(value, property);
  return typeof candidate === "string" ? candidate : undefined;
}

function safeErrorMessage(value: unknown): string {
  try {
    return String(value);
  } catch {
    return "Unstringifiable relay error";
  }
}

function consumeBrowserRelayString(
  value: string,
  perFieldLimit: number,
  budget: { remaining: number },
): string {
  const allowed = Math.min(value.length, perFieldLimit, budget.remaining);
  budget.remaining -= allowed;
  return value.slice(0, allowed);
}

function serializeOpaqueBrowserRelayCause(
  cause: unknown,
  budget: { remaining: number },
): string | number | boolean | null | undefined {
  if (cause === null || typeof cause === "boolean" || typeof cause === "number") return cause;
  if (typeof cause === "string") {
    return consumeBrowserRelayString(cause, BROWSER_RELAY_ERROR_MAX_OPAQUE_CAUSE_CHARS, budget);
  }
  if (cause === undefined) return undefined;
  return consumeBrowserRelayString(
    "[non-error relay cause omitted]",
    BROWSER_RELAY_ERROR_MAX_OPAQUE_CAUSE_CHARS,
    budget,
  );
}

const INVALID_BROWSER_RELAY_CAUSE = Symbol("invalid browser relay cause");

function deserializeOpaqueBrowserRelayCause(
  cause: unknown,
  budget: { remaining: number },
): string | number | boolean | null | undefined | typeof INVALID_BROWSER_RELAY_CAUSE {
  if (cause === null || typeof cause === "boolean" || typeof cause === "number") return cause;
  if (typeof cause === "string") {
    if (
      cause.length > BROWSER_RELAY_ERROR_MAX_OPAQUE_CAUSE_CHARS ||
      cause.length > budget.remaining
    ) {
      return INVALID_BROWSER_RELAY_CAUSE;
    }
    return consumeBrowserRelayString(cause, BROWSER_RELAY_ERROR_MAX_OPAQUE_CAUSE_CHARS, budget);
  }
  return cause === undefined ? undefined : INVALID_BROWSER_RELAY_CAUSE;
}

function attachBrowserRelayCause(error: Error, cause: unknown): void {
  if (cause === undefined) return;
  Object.defineProperty(error, "cause", {
    configurable: true,
    enumerable: false,
    value: cause,
    writable: true,
  });
}

function browserRelayErrorProtocolViolation(): Error {
  const error = new Error("Invalid browser relay error payload");
  error.name = "BrowserRelayErrorProtocolError";
  Object.defineProperty(error, "code", {
    configurable: true,
    enumerable: true,
    value: BROWSER_RELAY_ERROR_PROTOCOL_VIOLATION,
    writable: true,
  });
  return error;
}

export interface BrowserWorkerInitOptions {
  runtimeSources?: RuntimeSourcesConfig;
  schema: WasmSchema;
  dbName: string;
  author: Uint8Array;
  selfSignedClientProof?: NativeSelfSignedClientProof;
  initialSyncFlushEvery: number;
  /** The app's versions and migrations: see {@link ClientMigrations}. */
  migrations?: ClientMigrations;
  appId: string;
  /** Slow-query log threshold for the worker's store; 0 turns the log off. */
  slowQueryThresholdMs?: number;
  /** Subscription backlog limit for the worker's store, in changed rows. */
  subscriptionBacklogRows?: number;
  /** Non-secret logical owner pinned to an explicitly selected physical IDB root. */
  storageOwner: string;
  authSessionKey: string;
  serverUrl?: string;
  authJson: string;
  sessionClaims: Record<string, unknown>;
  logLevel?: "error" | "warn" | "info" | "debug" | "trace";
  telemetryCollectorUrl?: string;
  /**
   * For an app that declares encryption: its compiled bindings and
   * environment, from which the worker builds keyless hooks. The worker keeps
   * sealed rows and holds no keys. `domain`: the app id its rows are sealed
   * under (the one the tab's account was founded under), when it isn't the
   * worker's `appId`.
   */
  keyless?: { bindings: string; environment: string; domain?: string };
}

export interface BrowserSharedWorkerConnectRequest {
  type: "connect-runtime";
  tabId: string;
  fingerprint: string;
  options: BrowserWorkerInitOptions;
  /**
   * The tab connects before its own runtime exists: the worker admits it,
   * opens the store and dials the server as for any connect, answers
   * `runtime-prepared`, and holds the admission until the tab sends
   * `attach-runtime` (or cancels, or its page goes away).
   */
  attachWhenAsked?: true;
}

/** The tab's runtime exists: attach it to the admission the worker holds for it. */
export interface BrowserSharedWorkerAttachRequest {
  type: "attach-runtime";
}

/**
 * The Web Lock a tab connecting before its runtime exists holds for as long
 * as its page lives: the worker drops the admission it holds for the tab
 * once it is granted the lock (the page went away).
 */
export interface BrowserSharedWorkerBootstrapLivenessRequest {
  type: "bootstrap-liveness-lock";
  name: string;
}

/** Cancel only this port's runtime admission, never shared initialization. */
export interface BrowserSharedWorkerBootstrapCancelRequest {
  type: "cancel-runtime-bootstrap";
}

/**
 * Liveness handshake sent before a foreground lease request. The worker must
 * acknowledge this without touching durable state; only then may the client
 * send the allocation request on the same port.
 */
export interface BrowserForegroundNodeLeaseProbeRequest {
  type: "probe-foreground-node-lease-worker";
  attemptId: string;
  /** Start loading this realm's WASM now; the later runtime connect reuses it. */
  wasmPrefetch?: { runtimeSources?: RuntimeSourcesConfig };
}

/** Lease-only bootstrap that runs before the foreground schema is known. */
export interface BrowserForegroundNodeLeaseAcquireRequest {
  type: "acquire-foreground-node-lease";
  /** Correlates this durable operation with its preceding liveness probe. */
  attemptId?: string;
  dbName: string;
  /** Exact durable owner that must admit the physical root before lease issue. */
  storageOwner: string;
  /** @internal Browser-only scheduling seam for the real worker receipt. */
  testDelayBeforeLeaseAllocationMs?: number;
  /** @internal Browser-only scheduling seam for the real worker receipt. */
  testDelayAfterLeaseAllocationMs?: number;
}

/** Cancel a lease bootstrap that has not been handed to a foreground yet. */
export interface BrowserForegroundNodeLeaseCancelRequest {
  type: "cancel-foreground-node-lease";
}

export type BrowserForegroundNodeLeaseAcquireResponse =
  | {
      type: "foreground-node-lease-worker-alive";
      attemptId: string;
    }
  | {
      /** The named realm accepted termination and must not admit durable work. */
      type: "foreground-node-lease-worker-closing";
      attemptId: string;
    }
  /** A different realm still owns the physical root; retrying is safe. */
  | { type: "foreground-node-lease-busy"; message: string }
  | {
      type: "foreground-node-lease-ready";
      workerRealmId?: string;
      leaseId: string;
      node: Uint8Array;
      /** Canonical decimal u64: never a lossy JS number. */
      confirmedTxTime: string;
    }
  /** @internal Emitted only by a capability-bearing browser test worker. */
  | {
      type: "foreground-node-lease-test-allocated";
      node: Uint8Array;
      /** @internal Test-worker realm marker, never shipped in production. */
      workerRealmId: string;
    }
  | { type: "foreground-node-lease-error"; error: BrowserRelayError }
  /**
   * The worker observed cancellation and either had no lease to clean up or
   * durably retired the lease that finished concurrently with cancellation.
   */
  | {
      type: "foreground-node-lease-cancelled";
      error?: BrowserRelayError;
      /** @internal Test-only durable state; absent from ordinary worker replies. */
      testLeaseState?: "active" | "reusable" | "retired" | "missing";
    };

export type BrowserForegroundNodeLeasePortRequest =
  | { type: "return-foreground-node-lease"; confirmedTxTime: string }
  | { type: "retire-foreground-node-lease" };

export type BrowserForegroundNodeLeasePortEvent = {
  type: "foreground-node-lease-result";
  error?: BrowserRelayError;
};

/**
 * Delete a store no tab has open, without opening it (#5250): what a
 * `clearOnSignOut` wipe uses once the account is signed out and can't be
 * opened again. The worker answers `held`, deleting nothing, while a tab of
 * this realm has the store attached, or another realm owns it.
 */
export interface BrowserDeleteStoreRequest {
  type: "delete-store";
  dbName: string;
  runtimeSources?: RuntimeSourcesConfig;
}

export type BrowserDeleteStoreResponse =
  | { type: "delete-store-result"; outcome: "deleted" | "held" }
  | { type: "delete-store-error"; error: BrowserRelayError };

/**
 * What the worker says to every page port it gets, before anything else and
 * unasked. WebKit may replace a shared worker whose page stays open (after
 * another tab closed) without telling the page. Either sign is certain:
 * - the new, empty worker mostly gets the page's port, and greets it again;
 * - if it doesn't, the browser still lets go of the old worker's own lock,
 *   which that worker holds, and names here, for as long as it lives.
 */
export type BrowserSharedWorkerGreeting =
  | { type: "worker-connected" }
  | { type: "worker-lock"; name: string };

/** Calls `gone` once the worker that named this lock has ended, unless `signal` aborts first. */
export function watchWorkerLock(name: string, signal: AbortSignal, gone: () => void): void {
  globalThis.navigator?.locks
    ?.request(name, { mode: "shared", signal }, () => {
      if (!signal.aborted) gone();
    })
    .catch(() => undefined);
}

export type BrowserSharedWorkerConnectResponse =
  | BrowserSharedWorkerGreeting
  | { type: "worker-alive" }
  | { type: "runtime-ready" }
  /** Admitted, store open, server dialled: waiting for `attach-runtime`. */
  | { type: "runtime-prepared" }
  /** The admission is fenced; the client may release its retained port. */
  | { type: "runtime-bootstrap-cancelled" }
  | { type: "runtime-error"; error: BrowserRelayError }
  /** The realm has acknowledged inspector-directed termination. */
  | { type: "worker-closing" };

/** Exact non-secret scope of a worker-minted diagnostic attachment. */
export interface InspectorAttachmentBinding {
  appId: string;
  physicalDbName: string;
  // Canonical encodings include account, registry, issuer, subject and auth mode.
  authSessionKey: string;
  storageOwner: string;
}

export type InspectorStagedEdit = {
  operation: "insert" | "update" | "delete";
  table: string;
  rowId: string;
  values?: Record<string, Value>;
  updatedAt?: number;
};

export type BrowserFollowerPortRequest =
  /** Connection liveness only; never acknowledges an operation's outcome. */
  | { type: "runtime-probe"; connectionId: string; nonce: number }
  /**
   * A Web Lock the tab now holds for as long as its page lives. The worker
   * waits on it and detaches the tab once the browser grants it: the page
   * went away (closed, crashed, discarded) without saying so. Sent only once
   * the tab holds it, so the worker's request always queues behind the tab.
   */
  | { type: "liveness-lock"; name: string }
  | {
      type: "inspect-commit";
      id: number;
      binding: InspectorAttachmentBinding;
      edits: InspectorStagedEdit[];
    }
  | {
      type: "inspect-wait";
      id: number;
      binding: InspectorAttachmentBinding;
      txId: string;
      tier: string;
    }
  | {
      type: "inspect-query" | "inspect-subscribe";
      id: number;
      binding: InspectorAttachmentBinding;
      query: string;
      options?: string | null;
    }
  | { type: "inspect-unsubscribe"; id: number; binding: InspectorAttachmentBinding }
  | {
      type: "init";
      id: number;
      sessionClaims: Record<string, unknown>;
      inspectorBinding?: InspectorAttachmentBinding;
    }
  | {
      type: "inspect-binding";
      id: number;
      binding: InspectorAttachmentBinding;
      leasePort?: MessagePort;
    }
  | { type: "frames"; frames: Uint8Array[] }
  /** @internal Trace-only redacted query-coverage progress from a foreground tab. */
  | {
      type: "diagnostic-query-coverage";
      stage: "attach" | "covered";
      peerActivityEpoch: number;
      peerProcessedActivityEpoch: number;
    }
  | { type: "update-auth"; authJson: string; sessionClaims: Record<string, unknown> }
  | { type: "wait-server"; id: number }
  /**
   * `repeat`: the tab was offline before it joined this worker. Another tab
   * may have reconnected since, so it counts only while no tab has asked this
   * worker to disconnect or reconnect; the worker answers with a
   * `transport-state` either way.
   */
  | { type: "disconnect"; id: number; repeat?: true }
  | { type: "flush-local"; id: number }
  | { type: "flush-pending-writes"; id: number }
  | { type: "flush-local-observed" }
  | { type: "prepare-storage-reset"; id: number }
  /** The store's writes the server hasn't confirmed, every tab's: answers `{ pendingUploads }`. */
  | { type: "store-pending-uploads"; id: number }
  | { type: "finish-storage-reset"; id: number }
  | { type: "abort-storage-reset"; id: number }
  | { type: "storage-reset-observed"; resetId: number }
  | { type: "open-inspector-control"; id: number; port: MessagePort }
  | {
      type: "reconnect";
      id: number;
      authJson: string;
      sessionClaims: Record<string, unknown>;
    }
  | { type: "close"; id?: number; releaseContext?: boolean };

export interface BrowserInspectorContext {
  workerRealmId: string;
  key: string;
  appId: string;
  dbName: string;
  schema: WasmSchema;
}

/**
 * Bounded, redacted lifecycle evidence for diagnosing browser-worker stalls.
 * It deliberately carries no query text, row data, credentials, or wire
 * frames: ordering and counters are enough to establish handoff progress.
 */
export type BrowserWorkerLifecycleTrace = {
  sequence: number;
  event:
    | "bootstrap-start"
    | "lease-request"
    | "lease-admitted"
    | "peer-attached"
    | "peer-frames"
    | "query-attach"
    | "query-covered"
    | "owner-release-start"
    | "owner-release-finished"
    | "delete-store";
  dbName: string;
  peerCount: number;
  pendingBootstraps: number;
  activeLeases: number;
  frameCount?: number;
  peerActivityEpoch?: number;
  peerProcessedActivityEpoch?: number;
};

/**
 * Redacted flight-recorder entry for a browser chunk relay. Hashes and
 * locators are short fingerprints; no retrieval capability is exposed.
 */
type BrowserRelayTrace = {
  hop: "tab-worker" | "worker-tab" | "worker-server";
  event: string;
  role: "upstream" | "subscriber";
  connection: string;
  requestId: string;
  remainingHops: number;
  objectHash: string;
  locatorFingerprint: string;
  response?: "found" | "unavailable" | "retryable";
  storageError?: "unavailable" | "locator-conflict" | "integrity" | "backend";
};

export type BrowserInspectorControlRequest =
  | { type: "list-contexts"; id: number }
  | { type: "lifecycle-trace"; id: number }
  | { type: "terminate-worker"; id: number }
  | {
      type: "attach-context";
      id: number;
      contextKey: string;
      tabId: string;
      port: MessagePort;
    }
  | { type: "close" };

export type BrowserInspectorControlEvent =
  | { type: "contexts"; id: number; contexts: BrowserInspectorContext[] }
  | { type: "lifecycle-trace"; id: number; entries: BrowserWorkerLifecycleTrace[] }
  | {
      type: "result";
      id: number;
      error?: BrowserRelayError;
      /** The acknowledged realm is closing; future opens must use its successor. */
      workerTerminated?: true;
    };

/**
 * What a SharedWorker's upstream link means for the tabs relaying through it.
 * It is state, not a stream of events: a tab applies it the same way whether
 * it arrived when the tab attached or later.
 */
export type BrowserWorkerLinkFate = {
  /**
   * Live reachability of the worker's upstream server. Tabs use it to decide
   * whether a local-first read's first load may wait for a remote answer.
   */
  state: RemoteLinkState;
  /** The upstream link as the tabs report it in their sync status. */
  link: LinkStatus;
  /**
   * The upstream failure remote waits fail on now (an `authority_changed`
   * refusal, say), or null while there is none. This is deliberately not a
   * mutation rejection: writes stay pending, and the tab only fails its
   * Global and Remote waits and remote subscriptions. While `retrying`, the
   * worker keeps reconnecting through it, so writes' Global waits and remote
   * subscriptions wait for it (#3923).
   */
  failure: { error: BrowserRelayError; retrying: boolean } | null;
  /**
   * Why the server refused the worker's credential, until it accepts one.
   * Tabs stay attached meanwhile, so any of them can supply a new one.
   */
  authFailure: string | null;
  /** The server's own words on `authFailure`, where it gave them. */
  authFailureMessage?: string | null;
};

export type BrowserFollowerPortEvent =
  | { type: "inspector-query-result"; id: number; value?: unknown; error?: BrowserRelayError }
  | { type: "runtime-pong"; connectionId: string; nonce: number }
  | { type: "inspector-binding"; id: number; binding: InspectorAttachmentBinding }
  | { type: "frames"; frames: Uint8Array[] }
  /**
   * Explicit offline is a property of the durable SharedWorker namespace: it
   * owns the one upstream server connection shared by all attached tabs.
   */
  | { type: "transport-state"; explicitlyDisconnected: boolean }
  /**
   * The worker's upstream link, as one latched value: sent to each tab when
   * it attaches and again whenever any part changes, so a tab that attaches
   * late learns the same as one attached all along.
   */
  | { type: "link-fate"; fate: BrowserWorkerLinkFate }
  | {
      type: "result";
      id: number;
      error?: BrowserRelayError;
      /** Present only on an init reply for a worker-authenticated Inspector peer. */
      inspectorAttachmentPhysicalDbName?: string;
      peerAuthority?: { node: Uint8Array; epoch: bigint; features: number };
      /** Present on init replies; identifies the worker owning the durable root. */
      workerRealmId?: string;
      /**
       * Present on a `prepare-storage-reset` reply: how many of the store's
       * writes, of any tab, the server hasn't confirmed (the reset loses them).
       */
      pendingUploads?: number;
    }
  | { type: "mutation-error"; event: MutationErrorEvent }
  /**
   * The worker could not write its store to IndexedDB (storage full, most
   * often): `message` says why, or `null` once a write succeeds again.
   * Meanwhile it keeps the tab's writes in memory and acknowledges none, so
   * the tab rejects their `local` waits.
   */
  | { type: "storage-failure"; message: string | null }
  | { type: "storage-reset"; resetId: number }
  | { type: "storage-invalidated" }
  /**
   * A tab of a newer build (its schema history extends this store's) wants
   * the store: make this tab's writes durable, close, and reload. The worker
   * closes the tabs that haven't let go after `NEWER_BUILD_HANDOFF_MS`.
   */
  | { type: "newer-build-waiting" }
  /**
   * This tab didn't let go of the store within `NEWER_BUILD_HANDOFF_MS`: the
   * worker closes it now, and the newer build takes the store. The tab treats
   * its connection as gone (and reconnects: as an older build, it reloads,
   * or waits).
   */
  | { type: "closed-for-newer-build" }
  | BrowserSharedWorkerGreeting
  | { type: "relay-trace"; entries: BrowserRelayTrace[] }
  | { type: "error"; error: BrowserRelayError };
