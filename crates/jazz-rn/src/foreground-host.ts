import { NATIVE_RELAY_ABI, NATIVE_RELAY_ABI_V1 } from "./native-relay-abi.js";

/**
 * The host-neutral half of the native foreground relay: the versioned JSI
 * factory contract and its byte codecs. It imports nothing from React Native,
 * so every Hermes host that installs the shared C++ foreground HostObject
 * (React Native through `jazz-rn/relay`, NitroUI through `jazz-nitro-ui`) uses
 * the same validation and codecs.
 *
 * Versioned private global installed by the native JSI bridge.
 *
 * This is an implementation detail: applications keep using
 * `jazz-tools/react-native` or `jazz-tools/nitro-ui`; they neither construct
 * nor retain a foreground engine directly. A string key lets native C++ install a JSI HostObject in the
 * current JavaScript runtime without a second JavaScript/WASM loader.
 */
const NATIVE_FOREGROUND_RUNTIME_GLOBAL = "__jazzNativeForegroundRuntimeV1";

export interface NativeRelayAbiRange {
  minimum: number;
  maximum: number;
}

export { NATIVE_RELAY_ABI, NATIVE_RELAY_ABI_V1 };

/**
 * The embedded relay's version probe. React Native reaches it through the
 * `JazzRelay` TurboModule; NitroUI through a Nitro HybridObject. Either way it
 * is the only native call made before the foreground factory is trusted.
 */
export interface NativeRelayProbe {
  getAbiVersion(): number;
}

function requireNativeRelay<Probe extends NativeRelayProbe>(
  probe: Probe | null | undefined,
  unavailableMessage: string,
): Probe {
  if (probe == null) throw new Error(unavailableMessage);
  return probe;
}

export type NativeForegroundRuntimeFactory = {
  /** Must match the enclosing native relay ABI before a runtime is opened. */
  readonly abiVersion: number;
  /** OS entropy and shared Rust signing; neither opens a database. */
  /** @internal Logical account setup, used only by the opaque-handle adapter. */
  beginAccountSession?(requestJson: string): Uint8Array;
  attachAccountSchema?(capability: Uint8Array, schemaJson: string): Uint8Array;
  releaseAccountSession?(capability: Uint8Array): void;
  refreshAccountSession?(capability: Uint8Array, requestJson: string): void;
  /** @internal Synchronous OS-protected account preference transaction. */
  withAccountStoreLock?(callback: () => void): void;
  accountSecret?(): Uint8Array;
  mintLocalFirstToken?(
    seed: Uint8Array,
    audience: string,
    ttlSeconds: number,
    nowSeconds: number,
    /** The composite token, for an identity whose key its backend holds. */
    composite?: boolean,
  ): string;
  /** Stateless text anchors and ranges: a JSON request in, JSON out. */
  textAnchors?(requestJson: string): string;
  /**
   * Create one memory-only foreground runtime for an already admitted scope.
   * The returned JSI HostObject is consumed only by Jazz's internal native
   * adapter; its database method contract is intentionally not duplicated in
   * this package.
   */
  openAttached(capability: Uint8Array): NativeForegroundRuntime;
};

/**
 * Private, byte-oriented handle for one native in-memory foreground `Db`.
 *
 * The command and response bytes are postcard values owned by the shared Rust
 * relay ABI. This is deliberately not a React-Native-shaped row/query API:
 * `jazz-tools` is the sole adapter that will map its existing `NativeDb`
 * contract onto these commands.
 */
export type NativeForegroundRuntime = {
  /** Additive capability; absent on native builds predating snapshot capture. */
  readonly supportsSnapshotCapture?: boolean;
  /** Whether store requests wake the scheduler, including during encryption open. */
  readonly supportsStoreWake?: boolean;
  /** Additive capability; absent on native builds with only store wakes. */
  readonly supportsEncryptionStateWake?: boolean;
  execute(command: Uint8Array): Uint8Array;
  tick(): void;
  /** Native typed liveness; unexpected native failures still throw. */
  isClosed?(): boolean;
  /**
   * Private wake registration used by jazz-tools' normal NativeRuntimeAdapter.
   * The native HostObject coalesces owner-thread wakes onto the current JSI
   * runtime; this is not an application callback API.
   */
  setTickScheduler?(callback: (urgency: string) => void): void;
  /** @internal Bounded Android acceptance diagnostic; disabled by default. */
  setWakeTrace?(enabled: boolean): void;
  close(): boolean;
};

/**
 * Shared foreground NativeDb command vocabulary. Query bytes are the
 * canonical postcard query bytes from `jazz-tools`' existing codec, never a
 * React-Native-shaped query object. The first read slice intentionally fixes
 * `ReadOpts` to the regular local-first defaults; callers must not silently
 * reinterpret remote tiers, views, or relation terminal operations.
 */
export type NativeForegroundPermissionAdviceAction =
  | { type: "insert"; table: string; cells: Uint8Array }
  | { type: "read" | "delete"; table: string; rowId: Uint8Array }
  | { type: "update"; table: string; rowId: Uint8Array; patch: Uint8Array };

export type NativeForegroundCommand =
  | { type: "permissionAdvice"; action: NativeForegroundPermissionAdviceAction }
  | "probe"
  | "tick"
  | {
      type: "all";
      query: Uint8Array;
      optionsJson: string;
      transaction?: number;
    }
  | { type: "localCurrentRow"; table: string; rowId: Uint8Array }
  | { type: "captureSnapshot" }
  | {
      type: "subscribe";
      query: Uint8Array;
      optionsJson: string;
    }
  | { type: "drainSubscription"; subscription: number }
  | { type: "unsubscribe"; subscription: number }
  | "close"
  | { type: "poll"; operation: number }
  | { type: "cancel"; operation: number }
  | { type: "beginTransaction"; kind: NativeForegroundTransactionKind }
  | {
      type: "insert";
      transaction: number;
      table: string;
      cells: Uint8Array;
      rowId?: Uint8Array;
    }
  | {
      type: "update";
      transaction: number;
      table: string;
      rowId: Uint8Array;
      patch: Uint8Array;
    }
  | {
      type: "upsert";
      transaction: number;
      table: string;
      rowId: Uint8Array;
      cells: Uint8Array;
    }
  | { type: "delete"; transaction: number; table: string; rowId: Uint8Array }
  | { type: "commitTransaction"; transaction: number }
  | { type: "rollbackTransaction"; transaction: number }
  | { type: "waitForTransaction"; txId: Uint8Array; tier: string; observeOnly?: boolean }
  | { type: "waitForPendingWrites"; tier: string }
  | { type: "disconnectNativeUpstream" }
  | { type: "reconnectNativeUpstream" }
  | { type: "nativeConnectionStatus" }
  | {
      type: "directMutation";
      mutation: "insert" | "update" | "upsert" | "delete" | "restore";
      table: string;
      rowId?: Uint8Array;
      cells: Uint8Array;
      optionsJson: string;
    }
  | {
      type: "stageMutation";
      transaction: number;
      mutation: "insert" | "update" | "upsert" | "delete" | "restore";
      table: string;
      rowId?: Uint8Array;
      cells: Uint8Array;
      optionsJson: string;
    }
  | { type: "nativeSessionMetadata" }
  | { type: "writeState"; txId: Uint8Array }
  | { type: "drainMutationErrors" }
  /** Mutation errors and the current credential refusal, drained after a tick. */
  | { type: "drainTickEvents" }
  /** The slow-query report due now, naming the app (append-only command). */
  | { type: "takeSlowQueryReport"; app?: string }
  /** Report query runs of at least `ms` milliseconds; 0 turns the log off. */
  | { type: "setSlowQueryThresholdMs"; ms: number }
  /** Commits still waiting for the server's verdict (append-only command). */
  | { type: "pendingUploadCount" }
  /** The upload status: pending, since when, refusals (append-only command). */
  | { type: "uploadStatus" }
  /** Delete the scope's local store (ABI 6). */
  | { type: "deleteStore" }
  /** Ids of `table`'s rows with a write the server has not decided yet (append-only command). */
  | { type: "pendingUploadRows"; table: string }
  /** Uploads of large values under way, and the few that finished last (append-only command). */
  | { type: "transfers" }
  /** The uploads whose progress changed since the last drain; the first starts watching (append-only). */
  | { type: "drainTransfers" }
  /** How much of a large value the foreground holds (append-only command). */
  | { type: "downloadProgress"; table: string; rowId: Uint8Array; column: string }
  /** Keep `columns` of `query`'s rows on this device, in the scope's store (append-only command). */
  | { type: "keepOffline"; query: Uint8Array; columns: string[] }
  /** Stop keeping a keep current; what it fetched stays (append-only command). */
  | { type: "releaseOffline"; id: number }
  /** How much of what a keep covers is held, answered with `progress` (append-only command). */
  | { type: "keptProgress"; id: number }
  | { type: "encryptionOpen" }
  | { type: "takeStoreRequests" }
  | { type: "replyStore"; id: string; ok: boolean; payload: string }
  | { type: "encryptionCall"; op: string; argsJson: string }
  | { type: "takeEncryptionReports" }
  | {
      type: "beginStreamingMutation";
      mutation: "insert" | "update" | "upsert";
      table: string;
      rowId: Uint8Array;
      cells: Uint8Array;
      column: string;
      optionsJson: string;
    }
  | { type: "pushStreamingMutation"; upload: number; chunk: Uint8Array }
  | { type: "finishStreamingMutation" | "abortStreamingMutation"; upload: number }
  | {
      type: "updateLargeValues";
      table: string;
      rowId: Uint8Array;
      patch: Uint8Array;
      descriptorsJson: string;
      updatedAtMs?: number;
    }
  | {
      /** Append-only (tag 47): an older native build answers it with an error. */
      type: "updateLargeValuesWithOptions";
      table: string;
      rowId: Uint8Array;
      patch: Uint8Array;
      descriptorsJson: string;
      optionsJson: string;
    };
/** The existing core transaction semantics selected by the foreground codec. */
export type NativeForegroundTransactionKind = "mergeable" | "serializable";

export type NativeForegroundResponse =
  | {
      type: "nativeSessionMetadata";
      node: Uint8Array;
      registryAuthority: string;
      accountId: string | null;
      issuer: string;
      userId: string;
    }
  | {
      type: "nativeConnectionStatus";
      configured: boolean;
      explicitlyOffline: boolean;
      connected: boolean;
      /** The upstream refused the scope's credential, with its reason. */
      authRejected: string | null;
    }
  | { type: "probe"; abiVersion: number }
  | { type: "ticked" }
  | {
      type: "rows";
      rows: Uint8Array;
      /**
       * A one-shot read's rows left out because the encryption runtime could
       * not open them, as a JSON array of `{ table, id, column, code }`;
       * absent when it left none out.
       */
      unreadable?: string;
      /**
       * A read as of a past time: the authority position it was answered at
       * (a hybrid-clock timestamp). Absent for other reads.
       */
      answeredAt?: number;
    }
  | { type: "subscribed"; subscription: number }
  | { type: "subscriptionEvents"; events: NativeForegroundSubscriptionEvent[] }
  | { type: "unsubscribed"; closed: boolean }
  | { type: "closed"; closed: boolean }
  | { type: "pending"; operation: number }
  | {
      type: "operationError";
      reason: string;
      /** The stable core `ErrorCode` string when a core error caused the failure. */
      code?: string;
      /** The stable core `Reason` name when the core error has one. */
      reasonName?: string;
      space?: { scopeId: string; identifier: string };
    }
  | { type: "cancelled"; cancelled: boolean }
  | { type: "transactionOpened"; transaction: number }
  | { type: "inserted"; rowId: Uint8Array }
  | { type: "mutationStaged" }
  | { type: "transactionCommitted"; txId: Uint8Array }
  | { type: "transactionRolledBack"; rolledBack: boolean }
  | { type: "transactionSettled"; txId: Uint8Array }
  | { type: "writeState"; stateJson: string }
  | { type: "mutationErrors"; eventsJson: string }
  | {
      type: "tickEvents";
      eventsJson: string;
      /**
       * The upstream's current refusal of the scope's credential. Each refusal
       * has a new `sequence`, even when its reason repeats.
       */
      authRejection: { sequence: number; reason: string } | null;
      /**
       * The upstream's current connection failure other than a refused
       * credential, and whether the native socket is still retrying it. Each
       * failure has a new `sequence`.
       */
      upstreamFailure: {
        sequence: number;
        reason: string;
        retrying: boolean;
        /** The core's error code when the relay refused its upstream (ABI 6). */
        code: string | null;
      } | null;
    }
  | { type: "streamingMutationOpened"; upload: number }
  | { type: "streamingMutationPushed" }
  | { type: "streamingMutationAborted"; aborted: boolean }
  | { type: "mutationCommitted"; txId: Uint8Array; rowId: Uint8Array }
  | { type: "permissionAdvice"; advice: "allowed" | "denied" | "unknown" }
  /** One line per slow query shape; empty between reports. */
  | { type: "slowQueryReport"; lines: string[] }
  | { type: "slowQueryThresholdSet" }
  | { type: "pendingUploadCount"; count: number }
  | { type: "uploadStatus"; statusJson: string }
  | { type: "storeDeleted"; pendingUploads: number }
  /** Row ids, 16 bytes each, sorted. */
  | { type: "pendingUploadRows"; rows: Uint8Array[] }
  | { type: "encryptionOpen"; ready: boolean }
  | { type: "storeRequests"; requests: string[] }
  | { type: "storeReply"; accepted: boolean }
  | { type: "encryptionResult"; json: string }
  | { type: "encryptionReports"; reports: string[] }
  /** A JSON array of `{ txId, totalBytes, doneBytes, state }`. */
  | { type: "transfers"; transfersJson: string }
  /** `{ totalBytes, doneBytes, state }`, or `null`. */
  | { type: "progress"; progressJson: string }
  /** The keep's id, the same for an equal keep made before. */
  | { type: "keptOffline"; id: number }
  | { type: "releasedOffline" };

export type NativeForegroundSubscriptionEvent =
  | {
      type: "delta";
      reset: boolean;
      settled: boolean;
      tier: string;
      delta: Uint8Array;
      terminalOperations?: unknown[];
      /**
       * The rows the result leaves out because the encryption runtime could
       * not open them, as a JSON array of `{ table, id, column, code }`. Set
       * on a delta that changed the list, which it replaces, and on a reset
       * that leaves rows out; absent when the list is unchanged (on a reset:
       * none left out).
       */
      unreadable?: string;
    }
  | { type: "rejected"; reason: string }
  | { type: "closed" };

function foregroundRuntimeInstallationError(): Error {
  return new Error(
    "Jazz native foreground runtime installation failed: the native build did not install a compatible JSI foreground engine. Install a matching native development or release build.",
  );
}

/**
 * The app's native build links a Jazz relay of another ABI than this
 * JavaScript bundle speaks: a JS bundle and a native build from different
 * Jazz versions (an OTA update over an older binary, a stale dev build).
 * `code` is stable and is what hosts match (jazz-tools turns it into its
 * public `NativeRelayVersionMismatchError`); the message names both
 * versions. Not exported: the relay module's surface stays exact.
 */
class NativeRelayAbiMismatchError extends Error {
  readonly code = "native-relay-abi-mismatch" as const;
  constructor(
    readonly nativeAbi: number,
    readonly javascriptAbi: { readonly minimum: number; readonly maximum: number },
  ) {
    super(
      `Jazz native relay ABI ${nativeAbi} is incompatible with JavaScript ABI ${javascriptAbi.minimum}..=${javascriptAbi.maximum}; install a matching native development or release build.`,
    );
    this.name = "NativeRelayAbiMismatchError";
  }
}

export function requireCompatibleRelay<Probe extends NativeRelayProbe>(
  probe: Probe | null | undefined,
  unavailableMessage: string,
): Probe {
  const relay = requireNativeRelay(probe, unavailableMessage);
  const nativeAbi = relay.getAbiVersion();
  if (nativeAbi < NATIVE_RELAY_ABI.minimum || nativeAbi > NATIVE_RELAY_ABI.maximum) {
    throw new NativeRelayAbiMismatchError(nativeAbi, NATIVE_RELAY_ABI);
  }
  return relay;
}

/**
 * Install and retrieve the private JSI foreground-runtime factory.
 *
 * It verifies the embedded relay before looking at the global: an OTA bundle
 * must not attach an old factory merely because a stale global survives a
 * bridge reload. The factory receives only the platform-issued opaque
 * capability, never path/schema/claims/identity/token configuration.
 *
 * @internal Hosts wrap this with their own probe: `jazz-rn/relay` passes the
 * `JazzRelay` TurboModule, `jazz-nitro-ui` its Nitro HybridObject.
 */
export function installForegroundRuntimeFactory(
  probe: NativeRelayProbe | null | undefined,
  unavailableMessage: string,
): NativeForegroundRuntimeFactory {
  const relay = requireCompatibleRelay(probe, unavailableMessage);
  // The host installs this factory into exactly the current JSI runtime (React
  // Native's TurboModuleWithJSIBindings lifecycle while resolving
  // NativeJazzRelay; NitroUI when its module object is created). A new runtime
  // has a new global object; deleting the factory and trying to reconstruct it
  // through an ordinary module call discards the runtime binding the host
  // deliberately provided.
  const descriptor = Object.getOwnPropertyDescriptor(globalThis, NATIVE_FOREGROUND_RUNTIME_GLOBAL);
  const factory = descriptor?.value;
  if (
    !factory ||
    typeof factory !== "object" ||
    (factory as { abiVersion?: unknown }).abiVersion !== relay.getAbiVersion() ||
    typeof (factory as { openAttached?: unknown }).openAttached !== "function"
  ) {
    throw foregroundRuntimeInstallationError();
  }
  const installed = factory as NativeForegroundRuntimeFactory;
  return {
    abiVersion: installed.abiVersion,
    beginAccountSession: installed.beginAccountSession?.bind(installed),
    attachAccountSchema: installed.attachAccountSchema?.bind(installed),
    releaseAccountSession: installed.releaseAccountSession?.bind(installed),
    refreshAccountSession: installed.refreshAccountSession?.bind(installed),
    withAccountStoreLock: installed.withAccountStoreLock?.bind(installed),
    accountSecret:
      typeof installed.accountSecret === "function"
        ? installed.accountSecret.bind(installed)
        : undefined,
    mintLocalFirstToken:
      typeof installed.mintLocalFirstToken === "function"
        ? installed.mintLocalFirstToken.bind(installed)
        : undefined,
    textAnchors:
      typeof installed.textAnchors === "function"
        ? installed.textAnchors.bind(installed)
        : undefined,
    openAttached(capability: Uint8Array): NativeForegroundRuntime {
      // This is not the authorization check--the native host still validates
      // capability admission and copies its bytes before queuing work. It does
      // keep malformed JavaScript input from reaching the JSI command bridge.
      if (!(capability instanceof Uint8Array) || capability.byteLength !== 32) {
        throw new Error("Jazz native foreground runtime requires a 32-byte admitted capability");
      }
      // A relay store written in a storage format this build does not read
      // is thrown unchanged as an Error with `code` "unsupported_storage_codecs",
      // the stable code every platform uses for that refusal.
      const foreground = installed.openAttached(capability) as Partial<NativeForegroundRuntime>;
      if (
        !foreground ||
        typeof foreground.execute !== "function" ||
        typeof foreground.tick !== "function" ||
        typeof foreground.close !== "function"
      ) {
        throw foregroundRuntimeInstallationError();
      }
      const setWakeTrace =
        typeof foreground.setWakeTrace === "function"
          ? (enabled: boolean): void => {
              if (typeof enabled !== "boolean") {
                throw new Error("Jazz native foreground wake trace requires a boolean");
              }
              foreground.setWakeTrace!(enabled);
            }
          : undefined;
      return {
        supportsSnapshotCapture: foreground.supportsSnapshotCapture === true,
        supportsStoreWake: foreground.supportsStoreWake === true,
        supportsEncryptionStateWake: foreground.supportsEncryptionStateWake === true,
        isClosed:
          typeof foreground.isClosed === "function" ? () => foreground.isClosed!() : undefined,
        execute(command: Uint8Array): Uint8Array {
          if (!(command instanceof Uint8Array)) {
            throw new Error("Jazz native foreground command requires a Uint8Array");
          }
          const response = foreground.execute!(command);
          if (!(response instanceof Uint8Array)) {
            throw foregroundRuntimeInstallationError();
          }
          return response;
        },
        tick(): void {
          foreground.tick!();
        },
        setTickScheduler(callback: (urgency: string) => void): void {
          if (typeof foreground.setTickScheduler !== "function") {
            throw foregroundRuntimeInstallationError();
          }
          foreground.setTickScheduler(callback);
        },
        setWakeTrace,
        close(): boolean {
          return foreground.close!();
        },
      };
    },
  };
}

/** Encode one foreground NativeDb command without exposing a row/object ABI. */
export function encodeNativeForegroundCommand(command: NativeForegroundCommand): Uint8Array {
  if (command === "probe") return Uint8Array.of(0);
  if (command === "tick") return Uint8Array.of(1);
  if (command === "close") return Uint8Array.of(6);
  if (command.type === "disconnectNativeUpstream") return Uint8Array.of(19);
  if (command.type === "reconnectNativeUpstream") return Uint8Array.of(20);
  if (command.type === "nativeConnectionStatus") return Uint8Array.of(21);
  if (command.type === "nativeSessionMetadata") return Uint8Array.of(22);
  if (command.type === "drainMutationErrors") return Uint8Array.of(24);
  if (command.type === "captureSnapshot") return Uint8Array.of(34);
  if (command.type === "drainTickEvents") return Uint8Array.of(35);
  if (command.type === "pendingUploadCount") return Uint8Array.of(38);
  if (command.type === "uploadStatus") return Uint8Array.of(39);
  if (command.type === "deleteStore") return Uint8Array.of(40);
  if (command.type === "pendingUploadRows") {
    return concatForegroundBytes(Uint8Array.of(41), encodeForegroundString(command.table));
  }
  if (command.type === "transfers") return Uint8Array.of(48);
  if (command.type === "drainTransfers") return Uint8Array.of(49);
  if (command.type === "downloadProgress") {
    return concatForegroundBytes(
      Uint8Array.of(50),
      encodeForegroundString(command.table),
      encodeForegroundId(command.rowId, "row id"),
      encodeForegroundString(command.column),
    );
  }
  if (command.type === "keepOffline") {
    return concatForegroundBytes(
      Uint8Array.of(51),
      encodeForegroundBytes(command.query),
      encodeForegroundU64(command.columns.length),
      ...command.columns.map(encodeForegroundString),
    );
  }
  if (command.type === "releaseOffline") {
    return concatForegroundBytes(Uint8Array.of(52), encodeForegroundI64(command.id));
  }
  if (command.type === "keptProgress") {
    return concatForegroundBytes(Uint8Array.of(53), encodeForegroundI64(command.id));
  }
  if (command.type === "encryptionOpen") return Uint8Array.of(42);
  if (command.type === "takeStoreRequests") return Uint8Array.of(43);
  if (command.type === "replyStore") {
    return concatForegroundBytes(
      Uint8Array.of(44),
      encodeForegroundString(command.id),
      Uint8Array.of(command.ok ? 1 : 0),
      encodeForegroundString(command.payload),
    );
  }
  if (command.type === "encryptionCall") {
    return concatForegroundBytes(
      Uint8Array.of(45),
      encodeForegroundString(command.op),
      encodeForegroundString(command.argsJson),
    );
  }
  if (command.type === "takeEncryptionReports") return Uint8Array.of(46);
  if (command.type === "takeSlowQueryReport") {
    return concatForegroundBytes(
      Uint8Array.of(36),
      command.app === undefined
        ? Uint8Array.of(0)
        : concatForegroundBytes(Uint8Array.of(1), encodeForegroundString(command.app)),
    );
  }
  if (command.type === "setSlowQueryThresholdMs") {
    return concatForegroundBytes(Uint8Array.of(37), encodeForegroundU64(command.ms));
  }
  if (command.type === "waitForPendingWrites") {
    return concatForegroundBytes(Uint8Array.of(33), encodeForegroundString(command.tier));
  }
  if (command.type === "permissionAdvice") {
    const action = command.action;
    const tag = { insert: 0, read: 1, update: 2, delete: 3 }[action.type];
    const target =
      action.type === "insert"
        ? encodeForegroundBytes(action.cells)
        : concatForegroundBytes(
            encodeForegroundId(action.rowId, "row id"),
            ...(action.type === "update" ? [encodeForegroundBytes(action.patch)] : []),
          );
    return concatForegroundBytes(
      Uint8Array.of(32, tag),
      encodeForegroundString(action.table),
      target,
    );
  }
  if (command.type === "all") {
    return concatForegroundBytes(
      Uint8Array.of(2),
      encodeForegroundBytes(command.query),
      encodeForegroundString(command.optionsJson),
      command.transaction === undefined
        ? Uint8Array.of(0)
        : concatForegroundBytes(Uint8Array.of(1), encodeForegroundU64(command.transaction)),
    );
  }
  if (command.type === "subscribe") {
    return concatForegroundBytes(
      Uint8Array.of(3),
      encodeForegroundBytes(command.query),
      encodeForegroundString(command.optionsJson),
    );
  }
  if (command.type === "drainSubscription") {
    return concatForegroundBytes(Uint8Array.of(4), encodeForegroundU64(command.subscription));
  }
  if (command.type === "unsubscribe") {
    return concatForegroundBytes(Uint8Array.of(5), encodeForegroundU64(command.subscription));
  }
  if (command.type === "poll") {
    return concatForegroundBytes(Uint8Array.of(7), encodeForegroundU64(command.operation));
  }
  if (command.type === "cancel") {
    return concatForegroundBytes(Uint8Array.of(8), encodeForegroundU64(command.operation));
  }
  if (command.type === "beginTransaction") {
    if (command.kind !== "mergeable" && command.kind !== "serializable") {
      throw new Error("Jazz native foreground transaction kind must be mergeable or serializable");
    }
    return Uint8Array.of(9, command.kind === "mergeable" ? 0 : 1);
  }
  if (command.type === "insert") {
    return concatForegroundBytes(
      Uint8Array.of(10),
      encodeForegroundU64(command.transaction),
      encodeForegroundString(command.table),
      encodeForegroundBytes(command.cells),
      command.rowId === undefined
        ? Uint8Array.of(0)
        : concatForegroundBytes(Uint8Array.of(1), encodeForegroundId(command.rowId, "row id")),
    );
  }
  if (command.type === "update") {
    return concatForegroundBytes(
      Uint8Array.of(11),
      encodeForegroundU64(command.transaction),
      encodeForegroundString(command.table),
      encodeForegroundId(command.rowId, "row id"),
      encodeForegroundBytes(command.patch),
    );
  }
  if (command.type === "upsert") {
    return concatForegroundBytes(
      Uint8Array.of(12),
      encodeForegroundU64(command.transaction),
      encodeForegroundString(command.table),
      encodeForegroundId(command.rowId, "row id"),
      encodeForegroundBytes(command.cells),
    );
  }
  if (command.type === "delete") {
    return concatForegroundBytes(
      Uint8Array.of(13),
      encodeForegroundU64(command.transaction),
      encodeForegroundString(command.table),
      encodeForegroundId(command.rowId, "row id"),
    );
  }
  if (command.type === "commitTransaction") {
    return concatForegroundBytes(Uint8Array.of(14), encodeForegroundU64(command.transaction));
  }
  if (command.type === "rollbackTransaction") {
    return concatForegroundBytes(Uint8Array.of(15), encodeForegroundU64(command.transaction));
  }
  if (command.type === "waitForTransaction") {
    return concatForegroundBytes(
      Uint8Array.of(17),
      encodeForegroundId(command.txId, "transaction id"),
      encodeForegroundString(command.tier),
      Uint8Array.of(command.observeOnly ? 1 : 0),
    );
  }
  if (command.type === "stageMutation" || command.type === "directMutation") {
    const kinds = ["insert", "update", "upsert", "delete", "restore"];
    const kind = kinds.indexOf(command.mutation);
    if (kind < 0) throw new Error("Invalid foreground mutation kind");
    return concatForegroundBytes(
      Uint8Array.of(command.type === "directMutation" ? 31 : 18),
      command.type === "directMutation"
        ? new Uint8Array()
        : encodeForegroundU64(command.transaction),
      Uint8Array.of(kind),
      encodeForegroundString(command.table),
      command.rowId === undefined
        ? Uint8Array.of(0)
        : concatForegroundBytes(Uint8Array.of(1), encodeForegroundId(command.rowId, "row id")),
      encodeForegroundBytes(command.cells),
      encodeForegroundString(command.optionsJson),
    );
  }
  if (command.type === "writeState") {
    return concatForegroundBytes(Uint8Array.of(23), encodeForegroundId(command.txId, "txId"));
  }
  if (command.type === "beginStreamingMutation") {
    const kind = ["insert", "update", "upsert"].indexOf(command.mutation);
    if (kind < 0) throw new Error("Invalid streaming mutation kind");
    return concatForegroundBytes(
      Uint8Array.of(25, kind),
      encodeForegroundString(command.table),
      encodeForegroundId(command.rowId, "row id"),
      encodeForegroundBytes(command.cells),
      encodeForegroundString(command.column),
      encodeForegroundString(command.optionsJson),
    );
  }
  if (command.type === "pushStreamingMutation") {
    return concatForegroundBytes(
      Uint8Array.of(26),
      encodeForegroundU64(command.upload),
      encodeForegroundBytes(command.chunk),
    );
  }
  if (command.type === "finishStreamingMutation" || command.type === "abortStreamingMutation") {
    return concatForegroundBytes(
      Uint8Array.of(command.type === "finishStreamingMutation" ? 27 : 28),
      encodeForegroundU64(command.upload),
    );
  }
  if (command.type === "localCurrentRow") {
    return concatForegroundBytes(
      Uint8Array.of(29),
      encodeForegroundString(command.table),
      encodeForegroundId(command.rowId, "row id"),
    );
  }
  if (command.type === "updateLargeValues") {
    return concatForegroundBytes(
      Uint8Array.of(30),
      encodeForegroundString(command.table),
      encodeForegroundId(command.rowId, "row id"),
      encodeForegroundBytes(command.patch),
      encodeForegroundString(command.descriptorsJson),
      command.updatedAtMs === undefined
        ? Uint8Array.of(0)
        : concatForegroundBytes(Uint8Array.of(1), encodeForegroundU64(command.updatedAtMs)),
    );
  }
  if (command.type === "updateLargeValuesWithOptions") {
    return concatForegroundBytes(
      Uint8Array.of(47),
      encodeForegroundString(command.table),
      encodeForegroundId(command.rowId, "row id"),
      encodeForegroundBytes(command.patch),
      encodeForegroundString(command.descriptorsJson),
      encodeForegroundString(command.optionsJson),
    );
  }
  throw new Error("Unsupported native foreground command");
}
/** Decode the first vertical-slice foreground NativeDb response vocabulary. */
export function decodeNativeForegroundResponse(bytes: Uint8Array): NativeForegroundResponse {
  if (!(bytes instanceof Uint8Array) || bytes.length === 0) {
    throw new Error("Jazz native foreground returned an empty or malformed command response");
  }
  const tag = bytes[0]!;
  if (tag === 0) {
    const abiVersion = decodePostcardU16(bytes.subarray(1));
    if (abiVersion === null) {
      throw new Error("Jazz native foreground returned a malformed probe response");
    }
    return { type: "probe", abiVersion };
  }
  if (tag === 1 && bytes.length === 1) return { type: "ticked" };
  if (tag === 2)
    return {
      type: "rows",
      rows: decodeForegroundBytes(bytes.subarray(1), "rows"),
    };
  if (tag === 3)
    return {
      type: "subscribed",
      subscription: decodeForegroundU64(bytes.subarray(1), "subscription"),
    };
  if (tag === 4)
    return {
      type: "subscriptionEvents",
      events: decodeForegroundSubscriptionEvents(bytes.subarray(1)),
    };
  if (tag === 5 && bytes.length === 2 && (bytes[1] === 0 || bytes[1] === 1)) {
    return { type: "unsubscribed", closed: bytes[1] === 1 };
  }
  if (tag === 6 && bytes.length === 2 && (bytes[1] === 0 || bytes[1] === 1)) {
    return { type: "closed", closed: bytes[1] === 1 };
  }
  if (tag === 7)
    return {
      type: "pending",
      operation: decodeForegroundU64(bytes.subarray(1), "pending operation"),
    };
  if (tag === 8)
    return {
      type: "operationError",
      reason: decodeForegroundString(bytes.subarray(1), "operation error"),
    };
  if (tag === 9 && bytes.length === 2 && (bytes[1] === 0 || bytes[1] === 1)) {
    return { type: "cancelled", cancelled: bytes[1] === 1 };
  }
  if (tag === 10)
    return {
      type: "transactionOpened",
      transaction: decodeForegroundU64(bytes.subarray(1), "transaction"),
    };
  if (tag === 11)
    return {
      type: "inserted",
      rowId: decodeForegroundId(bytes.subarray(1), "inserted row id"),
    };
  if (tag === 12 && bytes.length === 1) return { type: "mutationStaged" };
  if (tag === 13)
    return {
      type: "transactionCommitted",
      txId: decodeForegroundId(bytes.subarray(1), "committed txId"),
    };
  if (tag === 15)
    return {
      type: "transactionSettled",
      txId: decodeForegroundId(bytes.subarray(1), "settled txId"),
    };
  if (tag === 17) {
    // Postcard node bytes, registry string, account option, exact principal.
    if (bytes.length < 19) throw new Error("Malformed native session metadata");
    const node = bytes.slice(1, 17);
    let registryEnd = 17;
    while (registryEnd < bytes.length && (bytes[registryEnd]! & 0x80) !== 0) registryEnd++;
    if (registryEnd >= bytes.length) throw new Error("Malformed native session registry");
    const registryLength = decodeForegroundU64(
      bytes.subarray(17, registryEnd + 1),
      "registry length",
    );
    const registryAuthority = decodeForegroundUtf8(
      bytes,
      registryEnd + 1,
      registryLength,
      "registry",
    );
    const accountOffset = registryEnd + 1 + registryLength;
    const present = bytes[accountOffset];
    if (present !== 0 && present !== 1) throw new Error("Malformed native session account");
    const start = accountOffset + (present === 1 ? 17 : 1);
    if (bytes.length <= start) throw new Error("Malformed native session metadata");
    const hex =
      present === 1
        ? Array.from(bytes.subarray(accountOffset + 1, accountOffset + 17), (byte) =>
            byte.toString(16).padStart(2, "0"),
          ).join("")
        : null;
    const accountId =
      hex === null
        ? null
        : `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
    let end = start;
    while (end < bytes.length && (bytes[end]! & 0x80) !== 0) end++;
    if (end >= bytes.length) throw new Error("Malformed native session metadata");
    const length = decodeForegroundU64(bytes.subarray(start, end + 1), "issuer length");
    const next = end + 1 + length;
    if (next > bytes.length) throw new Error("Malformed native session metadata");
    return {
      type: "nativeSessionMetadata",
      node,
      registryAuthority,
      accountId,
      issuer: decodeForegroundUtf8(bytes, end + 1, length, "issuer"),
      userId: decodeForegroundString(bytes.subarray(next), "user id"),
    };
  }

  if (tag === 18)
    return {
      type: "writeState",
      stateJson: decodeForegroundString(bytes.subarray(1), "write state"),
    };
  if (tag === 19)
    return {
      type: "mutationErrors",
      eventsJson: decodeForegroundString(bytes.subarray(1), "mutation errors"),
    };
  if (tag === 20)
    return {
      type: "streamingMutationOpened",
      upload: decodeForegroundU64(bytes.subarray(1), "upload"),
    };
  if (tag === 21 && bytes.length === 1) return { type: "streamingMutationPushed" };
  if (tag === 23 && bytes.length === 33)
    return { type: "mutationCommitted", txId: bytes.slice(1, 17), rowId: bytes.slice(17) };
  if (tag === 24 && bytes.length === 2 && bytes[1]! <= 2)
    return {
      type: "permissionAdvice",
      advice: (["allowed", "denied", "unknown"] as const)[bytes[1]!]!,
    };
  if (tag === 22 && bytes.length === 2 && (bytes[1] === 0 || bytes[1] === 1))
    return { type: "streamingMutationAborted", aborted: bytes[1] === 1 };
  if (tag === 39) {
    const [code, a] = decodeForegroundPrefixedString(bytes, 1, "error code");
    const [reasonName, b] = decodeForegroundPrefixedString(bytes, a, "error reason name");
    const [reason, c] = decodeForegroundPrefixedString(bytes, b, "operation error");
    const [scopeId, d] = decodeForegroundPrefixedString(bytes, c, "space scope");
    const identifier = decodeForegroundString(bytes.subarray(d), "space identifier");
    return { type: "operationError", code, reasonName, reason, space: { scopeId, identifier } };
  }
  if (tag === 25) {
    // CodedOperationError: postcard code string, optional reason name, then
    // the reason string.
    const [code, afterCode] = decodeForegroundPrefixedString(bytes, 1, "error code");
    const option = bytes[afterCode];
    let reasonName: string | undefined;
    let next = afterCode + 1;
    if (option === 1) {
      [reasonName, next] = decodeForegroundPrefixedString(bytes, next, "error reason name");
    } else if (option !== 0) {
      throw new Error("Malformed native operation error reason name");
    }
    const reason = decodeForegroundString(bytes.subarray(next), "operation error");
    return reasonName === undefined
      ? { type: "operationError", code, reason }
      : { type: "operationError", code, reasonName, reason };
  }
  if (tag === 26) {
    // TickEvents: postcard events string, then `Option<NativeAuthRejection>`
    // (0, or 1, the sequence varint and the reason string), then
    // `Option<NativeUpstreamFailure>` (the same, then a retrying bool and,
    // since ABI 6, an `Option<String>` error code).
    const [eventsJson, afterEvents] = decodeForegroundPrefixedString(bytes, 1, "tick events");
    const readSequenced = (offset: number, label: string): [number, string, number] | null => {
      const option = bytes[offset];
      if (option === 0) return null;
      if (option !== 1) throw new Error(`Malformed native operation ${label}`);
      let sequenceEnd = offset + 1;
      while (sequenceEnd < bytes.length && (bytes[sequenceEnd]! & 0x80) !== 0) sequenceEnd++;
      const sequence = decodeForegroundU64(
        bytes.subarray(offset + 1, sequenceEnd + 1),
        `${label} sequence`,
      );
      const [reason, next] = decodeForegroundPrefixedString(bytes, sequenceEnd + 1, label);
      return [sequence, reason, next];
    };
    const rejection = readSequenced(afterEvents, "auth rejection");
    const afterRejection = rejection ? rejection[2] : afterEvents + 1;
    const failure = readSequenced(afterRejection, "upstream failure");
    const retrying = failure ? bytes[failure[2]] : undefined;
    let code: string | null = null;
    let end = afterRejection + 1;
    if (failure) {
      const option = bytes[failure[2] + 1];
      if (option === 1) {
        const [value, next] = decodeForegroundPrefixedString(
          bytes,
          failure[2] + 2,
          "upstream failure code",
        );
        code = value;
        end = next;
      } else if (option === 0) {
        end = failure[2] + 2;
      } else {
        throw new Error("Malformed native operation tick events");
      }
    }
    if (end !== bytes.length || (failure && retrying !== 0 && retrying !== 1))
      throw new Error("Malformed native operation tick events");
    return {
      type: "tickEvents",
      eventsJson,
      authRejection: rejection ? { sequence: rejection[0], reason: rejection[1] } : null,
      upstreamFailure: failure
        ? { sequence: failure[0], reason: failure[1], retrying: retrying === 1, code }
        : null,
    };
  }
  if (tag === 27) {
    const lines = JSON.parse(decodeForegroundString(bytes.subarray(1), "slow query report"));
    if (!Array.isArray(lines) || !lines.every((line) => typeof line === "string"))
      throw new Error("Malformed native slow query report");
    return { type: "slowQueryReport", lines };
  }
  if (tag === 28 && bytes.length === 1) return { type: "slowQueryThresholdSet" };
  if (tag === 29) {
    return {
      type: "pendingUploadCount",
      count: decodeForegroundU64(bytes.subarray(1), "pending upload count"),
    };
  }
  if (tag === 30) {
    return {
      type: "uploadStatus",
      statusJson: decodeForegroundString(bytes.subarray(1), "upload status"),
    };
  }
  if (tag === 31) {
    return {
      type: "storeDeleted",
      pendingUploads: decodeForegroundU64(bytes.subarray(1), "deleted store's pending uploads"),
    };
  }
  if (tag === 32) {
    return {
      type: "pendingUploadRows",
      rows: decodeForegroundIds(bytes.subarray(1), "pending upload rows"),
    };
  }
  if (tag === 33 && bytes.length === 2 && (bytes[1] === 0 || bytes[1] === 1)) {
    return { type: "encryptionOpen", ready: bytes[1] === 1 };
  }
  if (tag === 34) {
    return { type: "storeRequests", requests: decodeForegroundStrings(bytes, "store requests") };
  }
  if (tag === 35 && bytes.length === 2 && (bytes[1] === 0 || bytes[1] === 1)) {
    return { type: "storeReply", accepted: bytes[1] === 1 };
  }
  if (tag === 36) {
    return {
      type: "encryptionResult",
      json: decodeForegroundString(bytes.subarray(1), "encryption result"),
    };
  }
  if (tag === 37) {
    return {
      type: "encryptionReports",
      reports: decodeForegroundStrings(bytes, "encryption reports"),
    };
  }
  if (tag === 41) {
    return {
      type: "transfers",
      transfersJson: decodeForegroundString(bytes.subarray(1), "transfers"),
    };
  }
  if (tag === 42) {
    return {
      type: "progress",
      progressJson: decodeForegroundString(bytes.subarray(1), "progress"),
    };
  }
  if (tag === 43) {
    return { type: "keptOffline", id: decodeForegroundI64(bytes.subarray(1), "keep id") };
  }
  if (tag === 44 && bytes.length === 1) return { type: "releasedOffline" };
  if (tag === 38) {
    // ReportedRows: the rows, then the rows left out as JSON.
    let lengthEnd = 1;
    while (lengthEnd < bytes.length && (bytes[lengthEnd]! & 0x80) !== 0) lengthEnd++;
    if (lengthEnd >= bytes.length)
      throw new Error("Jazz native foreground returned malformed reported rows");
    const length = decodeForegroundU64(bytes.subarray(1, lengthEnd + 1), "reported rows length");
    const rowsEnd = lengthEnd + 1 + length;
    if (rowsEnd > bytes.length)
      throw new Error("Jazz native foreground returned malformed reported rows");
    const unreadable = decodeForegroundString(bytes.subarray(rowsEnd), "unreadable rows");
    assertUnreadableJson(unreadable);
    return { type: "rows", rows: bytes.slice(lengthEnd + 1, rowsEnd), unreadable };
  }
  if (tag === 40) {
    // PastRows: the position it was answered at, the rows, then the rows
    // left out as JSON.
    let positionEnd = 1;
    while (positionEnd < bytes.length && (bytes[positionEnd]! & 0x80) !== 0) positionEnd++;
    if (positionEnd >= bytes.length)
      throw new Error("Jazz native foreground returned malformed past rows");
    const answeredAt = decodeForegroundU64(bytes.subarray(1, positionEnd + 1), "answered position");
    let lengthEnd = positionEnd + 1;
    while (lengthEnd < bytes.length && (bytes[lengthEnd]! & 0x80) !== 0) lengthEnd++;
    if (lengthEnd >= bytes.length)
      throw new Error("Jazz native foreground returned malformed past rows");
    const length = decodeForegroundU64(
      bytes.subarray(positionEnd + 1, lengthEnd + 1),
      "past rows length",
    );
    const rowsEnd = lengthEnd + 1 + length;
    if (rowsEnd > bytes.length)
      throw new Error("Jazz native foreground returned malformed past rows");
    const unreadable = decodeForegroundString(bytes.subarray(rowsEnd), "unreadable rows");
    assertUnreadableJson(unreadable);
    return {
      type: "rows",
      rows: bytes.slice(lengthEnd + 1, rowsEnd),
      ...(unreadable === "[]" ? {} : { unreadable }),
      answeredAt,
    };
  }
  if (
    tag === 16 &&
    bytes.length >= 5 &&
    bytes.subarray(1, 5).every((value) => value === 0 || value === 1) &&
    (bytes[4] === 1 || bytes.length === 5)
  ) {
    // Three flags, then postcard `Option<String>`: 0, or 1 and the string.
    return {
      type: "nativeConnectionStatus",
      configured: bytes[1] === 1,
      explicitlyOffline: bytes[2] === 1,
      connected: bytes[3] === 1,
      authRejected:
        bytes[4] === 1 ? decodeForegroundString(bytes.subarray(5), "auth rejection") : null,
    };
  }
  if (tag === 14 && bytes.length === 2 && (bytes[1] === 0 || bytes[1] === 1)) {
    return { type: "transactionRolledBack", rolledBack: bytes[1] === 1 };
  }
  throw new Error("Jazz native foreground returned an unknown or malformed command response");
}

function encodeForegroundU64(value: number): Uint8Array {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new Error("Jazz native foreground handle must be a non-negative safe integer");
  }
  const bytes: number[] = [];
  let remaining = value;
  do {
    let byte = remaining % 128;
    remaining = Math.floor(remaining / 128);
    if (remaining > 0) byte |= 0x80;
    bytes.push(byte);
  } while (remaining > 0);
  return Uint8Array.from(bytes);
}

/** A postcard `i64`: a zigzag varint. */
function encodeForegroundI64(value: number): Uint8Array {
  if (!Number.isSafeInteger(value)) {
    throw new Error("Jazz native foreground id must be a safe integer");
  }
  return encodeForegroundU64(value >= 0 ? value * 2 : -value * 2 - 1);
}

function decodeForegroundI64(bytes: Uint8Array, label: string): number {
  const zigzag = decodeForegroundU64(bytes, label);
  return zigzag % 2 === 0 ? zigzag / 2 : -(zigzag + 1) / 2;
}

function encodeForegroundBytes(value: Uint8Array): Uint8Array {
  if (!(value instanceof Uint8Array))
    throw new Error("Jazz native foreground command requires Uint8Array bytes");
  return concatForegroundBytes(encodeForegroundU64(value.byteLength), value);
}

function encodeForegroundId(value: Uint8Array, label: string): Uint8Array {
  if (!(value instanceof Uint8Array) || value.byteLength !== 16) {
    throw new Error(`Jazz native foreground ${label} must be a 16-byte Uint8Array`);
  }
  return value;
}

function decodeForegroundId(bytes: Uint8Array, label: string): Uint8Array {
  if (bytes.byteLength !== 16)
    throw new Error(`Jazz native foreground returned malformed ${label}`);
  return bytes.slice();
}

function encodeForegroundString(value: string): Uint8Array {
  if (typeof value !== "string") throw new Error("Jazz native foreground table must be a string");
  // React Native's configured TS lib does not promise TextEncoder. This is
  // the inverse of the strict URI-based UTF-8 decoder below and keeps the
  // command codec dependency-free in Hermes.
  const encoded = encodeURIComponent(value);
  const bytes: number[] = [];
  for (let index = 0; index < encoded.length; index += 1) {
    if (encoded[index] === "%") {
      const hex = encoded.slice(index + 1, index + 3);
      if (hex.length !== 2) throw new Error("Jazz native foreground table is malformed UTF-8");
      bytes.push(Number.parseInt(hex, 16));
      index += 2;
    } else {
      bytes.push(encoded.charCodeAt(index));
    }
  }
  return encodeForegroundBytes(Uint8Array.from(bytes));
}

function concatForegroundBytes(...parts: Uint8Array[]): Uint8Array {
  const result = new Uint8Array(parts.reduce((length, part) => length + part.byteLength, 0));
  let offset = 0;
  for (const part of parts) {
    result.set(part, offset);
    offset += part.byteLength;
  }
  return result;
}

function decodeForegroundU64(bytes: Uint8Array, label: string): number {
  let value = 0;
  let multiplier = 1;
  for (let index = 0; index < bytes.length && index < 10; index += 1) {
    const byte = bytes[index]!;
    value += (byte & 0x7f) * multiplier;
    if ((byte & 0x80) === 0) {
      // A handle occupies the whole response payload. Postcard varints must
      // stop at their first terminator and use the shortest representation.
      if (
        index + 1 === bytes.length &&
        (index === 0 || (byte & 0x7f) !== 0) &&
        Number.isSafeInteger(value)
      )
        return value;
      break;
    }
    multiplier *= 128;
  }
  throw new Error(`Jazz native foreground returned malformed ${label}`);
}

function decodeForegroundBytes(bytes: Uint8Array, label: string): Uint8Array {
  let length = 0;
  let multiplier = 1;
  for (let index = 0; index < bytes.length && index < 10; index += 1) {
    const byte = bytes[index]!;
    length += (byte & 0x7f) * multiplier;
    if ((byte & 0x80) === 0) {
      const body = bytes.subarray(index + 1);
      if (body.byteLength === length) return body;
      break;
    }
    multiplier *= 128;
  }
  throw new Error(`Jazz native foreground returned malformed ${label}`);
}

/** A postcard `Vec<[u8; 16]>`: a count, then 16 bytes per id. */
function decodeForegroundIds(bytes: Uint8Array, label: string): Uint8Array[] {
  let count = 0;
  let multiplier = 1;
  for (let index = 0; index < bytes.length && index < 10; index += 1) {
    const byte = bytes[index]!;
    count += (byte & 0x7f) * multiplier;
    if ((byte & 0x80) === 0) {
      const body = bytes.subarray(index + 1);
      if (!Number.isSafeInteger(count) || body.byteLength !== count * 16) break;
      return Array.from({ length: count }, (_, n) => body.subarray(n * 16, n * 16 + 16));
    }
    multiplier *= 128;
  }
  throw new Error(`Jazz native foreground returned malformed ${label}`);
}

/** A postcard length-prefixed string at `start`, and the offset after it. */
function decodeForegroundPrefixedString(
  bytes: Uint8Array,
  start: number,
  label: string,
): [string, number] {
  let lengthEnd = start;
  while (lengthEnd < bytes.length && (bytes[lengthEnd]! & 0x80) !== 0) lengthEnd++;
  if (lengthEnd >= bytes.length) throw new Error(`Malformed native operation ${label}`);
  const length = decodeForegroundU64(bytes.subarray(start, lengthEnd + 1), `${label} length`);
  const next = lengthEnd + 1 + length;
  if (next > bytes.length) throw new Error(`Malformed native operation ${label}`);
  return [decodeForegroundUtf8(bytes, lengthEnd + 1, length, label), next];
}

function decodeForegroundString(bytes: Uint8Array, label: string): string {
  const encoded = decodeForegroundBytes(bytes, label);
  return decodeForegroundUtf8(encoded, 0, encoded.byteLength, label);
}

/** A postcard vector of length-prefixed strings, following the command tag. */
function decodeForegroundStrings(bytes: Uint8Array, label: string): string[] {
  let end = 1;
  while (end < bytes.length && (bytes[end]! & 0x80) !== 0) end++;
  const count = decodeForegroundU64(bytes.subarray(1, end + 1), `${label} count`);
  let offset = end + 1;
  if (count > bytes.length - offset) throw new Error(`Malformed native operation ${label}`);
  const strings: string[] = [];
  for (let i = 0; i < count; i++) {
    const [value, next] = decodeForegroundPrefixedString(bytes, offset, label);
    strings.push(value);
    offset = next;
  }
  if (offset !== bytes.length) throw new Error(`Malformed native operation ${label}`);
  return strings;
}

function decodeForegroundSubscriptionEvents(
  bytes: Uint8Array,
): NativeForegroundSubscriptionEvent[] {
  // This slice intentionally exposes the encoded event envelope only through
  // this module. `jazz-tools` will consume the normal binding delta bytes;
  // malformed/unknown events fail closed instead of becoming an empty update.
  let offset = 0;
  const readVarint = (): number => {
    let value = 0;
    let multiplier = 1;
    for (let index = 0; index < 10; index += 1) {
      const byte = bytes[offset++];
      if (byte === undefined)
        throw new Error("Jazz native foreground returned truncated subscription events");
      value += (byte & 0x7f) * multiplier;
      if ((byte & 0x80) === 0 && Number.isSafeInteger(value)) return value;
      multiplier *= 128;
    }
    throw new Error("Jazz native foreground returned malformed subscription events");
  };
  const count = readVarint();
  const events: NativeForegroundSubscriptionEvent[] = [];
  for (let index = 0; index < count; index += 1) {
    const tag = readVarint();
    if (tag === 0 || tag === 3 || tag === 4) {
      const reset = bytes[offset++];
      const settled = bytes[offset++];
      if ((reset !== 0 && reset !== 1) || (settled !== 0 && settled !== 1))
        throw new Error("Jazz native foreground returned malformed delta flags");
      const tierLength = readVarint();
      const tier = decodeForegroundUtf8(bytes, offset, tierLength, "tier");
      offset += tierLength;
      const deltaLength = readVarint();
      const delta = bytes.slice(offset, offset + deltaLength);
      offset += deltaLength;
      if (delta.byteLength !== deltaLength)
        throw new Error("Jazz native foreground returned truncated subscription delta");
      let terminalOperations: unknown[] | undefined;
      if (tag === 3) {
        const length = readVarint();
        const json = decodeForegroundUtf8(bytes, offset, length, "terminal operations");
        offset += length;
        const parsed: unknown = JSON.parse(json);
        if (!Array.isArray(parsed))
          throw new Error("Jazz native foreground returned malformed terminal operations");
        terminalOperations = parsed;
      }
      let unreadable: string | undefined;
      if (tag === 4) {
        const length = readVarint();
        unreadable = decodeForegroundUtf8(bytes, offset, length, "unreadable rows");
        offset += length;
        assertUnreadableJson(unreadable);
      }
      events.push({
        type: "delta",
        reset: reset === 1,
        settled: settled === 1,
        tier,
        delta,
        ...(terminalOperations === undefined ? {} : { terminalOperations }),
        ...(unreadable === undefined ? {} : { unreadable }),
      });
    } else if (tag === 1) {
      const length = readVarint();
      const reason = decodeForegroundUtf8(bytes, offset, length, "rejection");
      offset += length;
      events.push({ type: "rejected", reason });
    } else if (tag === 2) events.push({ type: "closed" });
    else throw new Error("Jazz native foreground returned unknown subscription event");
  }
  if (offset !== bytes.length)
    throw new Error("Jazz native foreground returned trailing subscription bytes");
  return events;
}

/** Fail closed on a list of unreadable rows that is not a JSON array. */
function assertUnreadableJson(json: string): void {
  let parsed: unknown;
  try {
    parsed = JSON.parse(json);
  } catch {
    parsed = undefined;
  }
  if (!Array.isArray(parsed))
    throw new Error("Jazz native foreground returned malformed unreadable rows");
}

// Bounded so `fromCharCode.apply` stays well under engine argument limits.
const ASCII_DECODE_CHUNK = 8192;

function decodeForegroundUtf8(
  bytes: Uint8Array,
  start: number,
  length: number,
  label: string,
): string {
  const slice = bytes.subarray(start, start + length);
  if (slice.byteLength !== length)
    throw new Error(`Jazz native foreground returned truncated ${label}`);
  // Terminal operations arrive as JSON number arrays, so these payloads are
  // almost always ASCII. ASCII is valid UTF-8 and maps byte-for-code-unit, so
  // skip the per-byte `%xx` round trip below (#3369).
  let ascii = true;
  for (let index = 0; index < slice.length; index += 1) {
    if (slice[index]! >= 0x80) {
      ascii = false;
      break;
    }
  }
  if (ascii) {
    let text = "";
    for (let offset = 0; offset < slice.length; offset += ASCII_DECODE_CHUNK) {
      text += String.fromCharCode.apply(
        null,
        slice.subarray(offset, offset + ASCII_DECODE_CHUNK) as unknown as number[],
      );
    }
    return text;
  }
  // React Native's configured TS lib deliberately does not promise
  // `TextDecoder`; `decodeURIComponent` is available in Hermes and gives us a
  // strict UTF-8 decode without adding a platform polyfill to this tiny ABI.
  let escaped = "";
  for (const byte of slice) escaped += `%${byte.toString(16).padStart(2, "0")}`;
  try {
    return decodeURIComponent(escaped);
  } catch {
    throw new Error(`Jazz native foreground returned malformed UTF-8 ${label}`);
  }
}

function decodePostcardU16(bytes: Uint8Array): number | null {
  let value = 0;
  for (let index = 0; index < bytes.length && index < 3; index += 1) {
    const byte = bytes[index]!;
    value |= (byte & 0x7f) << (index * 7);
    if ((byte & 0x80) === 0) {
      return value <= 0xffff && index + 1 === bytes.length ? value : null;
    }
  }
  return null;
}
